"""Bounded conditional HTTP fetching with redirects, retries and source circuits."""

import asyncio
import logging
import math
import random
import time
import zlib
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC
from email.utils import parsedate_to_datetime

import httpcore
import httpx

from src.core.clock import UtcNow, system_utc_now
from src.domain.context import ContextSource
from src.domain.context.fetch import FetchedDocument
from src.infrastructure.news.credentials import OriginCredential
from src.infrastructure.news.errors import NewsFetchError
from src.infrastructure.news.models import FetchPolicy
from src.infrastructure.news.network import (
    DNSResolver,
    SafeHTTPTransport,
    SystemDNSResolver,
    URLPolicy,
)

logger = logging.getLogger(__name__)


@dataclass
class _Circuit:
    failures: int = 0
    opened_at: float = 0
    probing: bool = False


class NewsFetcher:
    """Один lifecycle-managed fetcher на worker, без прокси и неявных credentials.

    Worst case одного вызова ограничен max_attempts*min(source timeout, policy
    timeout) + (max_attempts-1)*max_retry_delay. Закрытие пула — через aclose().
    """

    _REDIRECTS = frozenset({301, 302, 303, 307, 308})

    def __init__(
        self,
        policy: FetchPolicy,
        *,
        resolver: DNSResolver | None = None,
        network_backend: httpcore.AsyncNetworkBackend | None = None,
        utc_now: UtcNow = system_utc_now,
        monotonic: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        random_value: Callable[[], float] = random.random,
    ) -> None:
        self.policy = policy
        self._urls = URLPolicy(resolver if resolver is not None else SystemDNSResolver())
        self._transport = SafeHTTPTransport(
            self._urls,
            max_connections=policy.max_connections,
            network_backend=network_backend,
        )
        self._utc_now, self._monotonic = utc_now, monotonic
        self._sleep, self._random = sleep, random_value
        self._circuits: dict[str, _Circuit] = {}
        self._hosts: dict[str, asyncio.Semaphore] = {}

    async def aclose(self) -> None:
        """Освободить соединения при завершении worker/теста."""
        await self._transport.aclose()

    async def fetch(
        self,
        source: ContextSource,
        *,
        accept: str = "*/*",
        allowed_hosts: frozenset[str] | None = None,
        credential: OriginCredential | None = None,
    ) -> FetchedDocument:
        """Получить полностью проверенный ответ; metadata БД обновляет вызывающий код."""
        key = str(source.id) if source.id is not None else source.name
        circuit = self._circuits.setdefault(key, _Circuit())
        if circuit.failures >= self.policy.circuit_failure_threshold:
            if (
                circuit.probing
                or self._monotonic() - circuit.opened_at < self.policy.circuit_cooldown_seconds
            ):
                raise NewsFetchError("circuit_open")
            circuit.probing = True
        try:
            for attempt in range(self.policy.max_attempts):
                try:
                    async with asyncio.timeout(
                        min(source.timeout_seconds, self.policy.max_timeout_seconds)
                    ):
                        result = await self._attempt(source, accept, allowed_hosts, credential)
                except TimeoutError:
                    failure = NewsFetchError("deadline_exceeded", retryable=True)
                except NewsFetchError as error:
                    failure = error
                else:
                    circuit.failures = 0
                    circuit.probing = False
                    return result
                if not failure.retryable or attempt + 1 == self.policy.max_attempts:
                    raise failure
                delay = self._retry_delay(attempt, failure)
                logger.warning(
                    "🔄 Context fetch retry (source_id=%s, attempt=%s, reason=%s)",
                    source.id,
                    attempt + 1,
                    failure.code,
                )
                await self._sleep(delay)
        except NewsFetchError:
            circuit.failures += 1
            circuit.opened_at = self._monotonic()
            raise
        finally:
            circuit.probing = False
        raise AssertionError("Fetch attempts must return or raise.")

    def _retry_delay(self, attempt: int, error: NewsFetchError) -> float:
        cap = self.policy.max_retry_delay_seconds
        if error.retry_after is not None:
            if error.retry_after > cap:
                raise NewsFetchError("retry_after_exceeds_budget", retry_after=error.retry_after)
            return error.retry_after
        return float(
            min(
                cap,
                self.policy.backoff_seconds
                * 2**attempt
                * (1 + self.policy.jitter_fraction * self._random()),
            )
        )

    def _retry_after(self, value: str | None) -> float | None:
        if value is None:
            return None
        try:
            seconds = float(value)
        except ValueError:
            try:
                date = parsedate_to_datetime(value)
                seconds = (
                    date.replace(tzinfo=date.tzinfo or UTC) - self._utc_now()
                ).total_seconds()
            except (ValueError, TypeError, OverflowError):
                return None
        return max(0, seconds) if math.isfinite(seconds) else None

    async def _attempt(
        self,
        source: ContextSource,
        accept: str,
        allowed_hosts: frozenset[str] | None,
        credential: OriginCredential | None = None,
    ) -> FetchedDocument:
        url = self._urls.check_url(source.url)
        initial_origin = (url.scheme, url.raw_host, url.port)
        timeout = min(source.timeout_seconds, self.policy.max_timeout_seconds)
        for redirect in range(self.policy.max_redirects + 1):
            credential_headers = credential.headers(url) if credential is not None else {}
            host = url.raw_host.decode("ascii").rstrip(".").lower()
            if allowed_hosts is not None and host not in allowed_hosts:
                raise NewsFetchError("html_host_not_approved")
            url = await self._urls.validate(url)
            headers = {
                "Accept": accept,
                "Accept-Encoding": "gzip",
                "User-Agent": "BKS-Context/0.1",
            }
            headers.update(credential_headers)
            if (url.scheme, url.raw_host, url.port) == initial_origin:
                if source.etag:
                    headers["If-None-Match"] = source.etag
                if source.last_modified:
                    headers["If-Modified-Since"] = source.last_modified
            request = httpx.Request(
                "GET",
                url,
                headers=headers,
                extensions={
                    "timeout": dict.fromkeys(("connect", "read", "write", "pool"), timeout),
                },
            )
            semaphore = self._hosts.setdefault(
                host, asyncio.Semaphore(self.policy.per_host_concurrency)
            )
            async with semaphore:
                response = await self._transport.handle_async_request(request)
                try:
                    if response.status_code in self._REDIRECTS:
                        location = response.headers.get("location")
                        if not location or redirect == self.policy.max_redirects:
                            raise NewsFetchError("redirect_limit")
                        target = self._urls.check_url(url.join(location))
                        if url.scheme == "https" and target.scheme != "https":
                            raise NewsFetchError("https_downgrade")
                        url = target
                        continue
                    if response.status_code not in (200, 204, 304):
                        retryable = (
                            response.status_code == 429
                            or response.status_code >= 500
                            or response.status_code == 206
                        )
                        raise NewsFetchError(
                            f"http_{response.status_code}",
                            retryable=retryable,
                            retry_after=self._retry_after(response.headers.get("retry-after")),
                        )
                    body = await self._read_body(response) if response.status_code == 200 else b""
                    return FetchedDocument(
                        url=str(url),
                        body=body,
                        status_code=response.status_code,
                        fetched_at=self._utc_now(),
                        etag=response.headers.get(
                            "etag", source.etag if response.status_code == 304 else None
                        ),
                        last_modified=response.headers.get(
                            "last-modified",
                            source.last_modified if response.status_code == 304 else None,
                        ),
                    )
                finally:
                    await response.aclose()
        raise AssertionError("Redirect loop must return or raise.")

    async def _read_body(self, response: httpx.Response) -> bytes:
        cap = self.policy.max_response_bytes
        length_header = response.headers.get("content-length")
        try:
            expected = int(length_header) if length_header is not None else None
        except ValueError as error:
            raise NewsFetchError("invalid_content_length") from error
        if expected is not None and (expected < 0 or expected > cap):
            raise NewsFetchError("response_too_large")
        encoding = response.headers.get("content-encoding", "identity").lower()
        if encoding not in ("identity", "gzip", "deflate"):
            raise NewsFetchError("unsupported_encoding")
        decoder = (
            zlib.decompressobj(31 if encoding == "gzip" else 15) if encoding != "identity" else None
        )
        body = bytearray()
        received = 0
        try:
            async for chunk in response.aiter_raw(chunk_size=65536):
                received += len(chunk)
                if received > cap:
                    raise NewsFetchError("response_too_large")
                decoded = decoder.decompress(chunk, cap - len(body) + 1) if decoder else chunk
                if len(body) + len(decoded) > cap:
                    raise NewsFetchError("response_too_large")
                body.extend(decoded)
        except zlib.error as error:
            raise NewsFetchError("invalid_compression") from error
        if (expected is not None and received != expected) or (
            decoder is not None and not decoder.eof
        ):
            raise NewsFetchError("response_interrupted", retryable=True)
        if decoder is not None and decoder.unused_data:
            raise NewsFetchError("invalid_compression")
        return bytes(body)
