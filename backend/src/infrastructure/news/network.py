"""SSRF policy and HTTPX transport with validated numeric-IP TCP connections.

HTTP origin stays unchanged: Host and TLS certificate/SNI use the original
hostname. DNS is checked at each request and again at each physical connect;
the checked numeric address is passed to the network backend, never its name.
Proxies, Unix sockets and caller-controlled transport extensions are excluded.
"""

import asyncio
import ipaddress
import socket
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable
from typing import Protocol, cast

import httpcore
import httpx

from src.infrastructure.news.errors import NewsFetchError, UnsafeSourceURL


class DNSResolver(Protocol):
    """Резолвер возвращает все A/AAAA кандидаты, а не только первый безопасный."""

    async def resolve(self, host: str, port: int) -> tuple[str, ...]: ...


class SystemDNSResolver:
    """Асинхронный DNS через event loop; не блокирует worker."""

    async def resolve(self, host: str, port: int) -> tuple[str, ...]:
        """Разрешить hostname в TCP-адреса без установления соединения."""
        try:
            records = await asyncio.get_running_loop().getaddrinfo(
                host,
                port,
                type=socket.SOCK_STREAM,
            )
        except OSError as error:
            raise NewsFetchError("dns_failure", retryable=True) from error
        return tuple(dict.fromkeys(str(record[4][0]) for record in records))


class URLPolicy:
    """Разрешены только публичные IP; любой private A/AAAA отклоняет hostname."""

    _LOCAL_SUFFIXES = (".localhost", ".local", ".internal", ".lan", ".home")
    _TRANSITION_NETWORKS = (
        ipaddress.ip_network("64:ff9b::/96"),
        ipaddress.ip_network("64:ff9b:1::/48"),
    )

    def __init__(self, resolver: DNSResolver) -> None:
        self._resolver = resolver

    def check_url(self, value: str | httpx.URL) -> httpx.URL:
        """Проверить схему, authority и локальные имена до DNS/HTTP."""
        try:
            if isinstance(value, str) and any(ord(char) < 33 or ord(char) == 127 for char in value):
                raise UnsafeSourceURL
            url = httpx.URL(value)
            host = url.raw_host.decode("ascii").rstrip(".").lower()
            if (
                url.scheme not in ("http", "https")
                or not host
                or url.userinfo
                or host == "localhost"
                or host.endswith(self._LOCAL_SUFFIXES)
                or "%" in host
            ):
                raise UnsafeSourceURL
            return url.copy_with(fragment=None)
        except (httpx.InvalidURL, UnicodeError, ValueError) as error:
            raise UnsafeSourceURL from error

    @staticmethod
    def _public_address(value: str) -> str:
        try:
            address = ipaddress.ip_address(value)
        except ValueError as error:
            raise UnsafeSourceURL from error
        if not address.is_global or address.is_multicast or address.is_reserved:
            raise UnsafeSourceURL
        if isinstance(address, ipaddress.IPv6Address) and (
            address.ipv4_mapped is not None
            or address.sixtofour is not None
            or address.teredo is not None
            or any(address in network for network in URLPolicy._TRANSITION_NETWORKS)
        ):
            raise UnsafeSourceURL
        return str(address)

    async def addresses(self, host: str, port: int) -> tuple[str, ...]:
        """Проверить все DNS-ответы; соединение использует только эти literals."""
        try:
            ipaddress.ip_address(host)
        except ValueError:
            candidates = await self._resolver.resolve(host, port)
        else:
            candidates = (host,)
        if not candidates:
            raise NewsFetchError("dns_empty", retryable=True)
        return tuple(self._public_address(candidate) for candidate in candidates)

    async def validate(self, value: str | httpx.URL) -> httpx.URL:
        """Проверить каждый request/redirect, включая повторное DNS-разрешение."""
        url = self.check_url(value)
        await self.addresses(
            url.raw_host.decode("ascii"), url.port or (443 if url.scheme == "https" else 80)
        )
        return url


class PinnedNetworkBackend(httpcore.AsyncNetworkBackend):
    """Вторичная DNS-проверка непосредственно перед numeric-IP connect."""

    def __init__(self, policy: URLPolicy, backend: httpcore.AsyncNetworkBackend) -> None:
        self._policy = policy
        self._backend = backend
        self._streams: list[httpcore.AsyncNetworkStream] = []

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,  # noqa: ASYNC109 - public httpcore backend signature.
        local_address: str | None = None,
        socket_options: Iterable[httpcore.SOCKET_OPTION] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        """Не передавать исходный hostname нижнему DNS/сокетному слою."""
        addresses = await self._policy.addresses(host, port)
        stream = await self._backend.connect_tcp(
            addresses[0],
            port,
            timeout=timeout,
            local_address=local_address,
            socket_options=socket_options,
        )
        self._streams.append(stream)
        return stream

    async def aclose(self) -> None:
        """Закрыть raw TCP даже при cancellation во время TLS handshake."""
        for stream in self._streams:
            await stream.aclose()
        self._streams.clear()

    async def sleep(self, seconds: float) -> None:
        await asyncio.sleep(seconds)


_CORE_ERRORS = (
    httpcore.NetworkError,
    httpcore.ProtocolError,
    httpcore.TimeoutException,
    httpcore.ProxyError,
    httpcore.UnsupportedProtocol,
)


class _CoreStream(Protocol):
    def __aiter__(self) -> AsyncIterator[bytes]: ...
    async def aclose(self) -> None: ...


class _ResponseStream(httpx.AsyncByteStream):
    def __init__(self, stream: _CoreStream, close: Callable[[], Awaitable[None]]) -> None:
        self._stream = stream
        self._close = close

    async def __aiter__(self) -> AsyncIterator[bytes]:
        try:
            async for chunk in self._stream:
                yield chunk
        except _CORE_ERRORS as error:
            raise NewsFetchError("response_interrupted", retryable=True) from error

    async def aclose(self) -> None:
        try:
            await self._stream.aclose()
        finally:
            await self._close()


class SafeHTTPTransport(httpx.AsyncBaseTransport):
    """Публичные transport/backend API httpx/httpcore; TLS verify включён."""

    def __init__(
        self,
        policy: URLPolicy,
        *,
        max_connections: int,
        network_backend: httpcore.AsyncNetworkBackend | None = None,
    ) -> None:
        self._policy = policy
        self._backend = network_backend if network_backend is not None else httpcore.AnyIOBackend()
        self._ssl_context = httpcore.default_ssl_context()
        self._slots = asyncio.Semaphore(max_connections)
        self._pools: dict[httpcore.AsyncConnectionPool, PinnedNetworkBackend] = {}
        self._closed = False

    async def _close_pool(self, pool: httpcore.AsyncConnectionPool) -> None:
        backend = self._pools.pop(pool, None)
        if backend is None:
            return
        try:
            await pool.aclose()
        finally:
            try:
                await backend.aclose()
            finally:
                self._slots.release()

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        """Выполнить GET с неизменными Host/TLS SNI и фиксированным destination IP."""
        if self._closed:
            raise NewsFetchError("fetcher_closed")
        core_request = httpcore.Request(
            method=request.method,
            url=httpcore.URL(
                scheme=request.url.raw_scheme,
                host=request.url.raw_host,
                port=request.url.port,
                target=request.url.raw_path,
            ),
            headers=request.headers.raw,
            content=request.stream,
            extensions={"timeout": request.extensions.get("timeout", {})},
        )
        await self._slots.acquire()
        if self._closed:
            self._slots.release()
            raise NewsFetchError("fetcher_closed")
        backend = PinnedNetworkBackend(self._policy, self._backend)
        # Отдельный pool не оставляет orphan NEW connection после отмены и
        # позволяет закрыть этот запрос, не прерывая соседние загрузки.
        pool = httpcore.AsyncConnectionPool(
            network_backend=backend,
            max_connections=1,
            max_keepalive_connections=0,
            ssl_context=self._ssl_context,
            retries=0,
            http2=False,
        )
        self._pools[pool] = backend
        try:
            response = await pool.handle_async_request(core_request)
        except BaseException as error:
            await self._close_pool(pool)
            if isinstance(error, _CORE_ERRORS):
                raise NewsFetchError("network_failure", retryable=True) from error
            raise
        return httpx.Response(
            response.status,
            headers=response.headers,
            stream=_ResponseStream(
                cast(_CoreStream, response.stream), lambda: self._close_pool(pool)
            ),
            extensions=response.extensions,
            request=request,
        )

    async def aclose(self) -> None:
        """Закрыть активные запросы при остановке владельца fetcher."""
        self._closed = True
        for pool in tuple(self._pools):
            await self._close_pool(pool)
