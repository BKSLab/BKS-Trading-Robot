"""Mainnet account reads with a transport-level GET/path/origin allowlist.

This transport deliberately cannot be used for order commands. The guard also
protects callers that reach the underlying HTTP client directly. Exchange error
messages, request URLs, headers and response bodies never enter exceptions.
"""

import asyncio
from collections.abc import Mapping
from typing import Any

import httpx

from src.infrastructure.bybit.auth import BybitRequestSigner
from src.infrastructure.bybit.errors import BybitApiError

MAINNET_REST_ORIGIN = "https://api.bybit.com"
READ_ONLY_PATHS = frozenset(
    {
        "/v5/market/time",
        "/v5/user/query-api",
        "/v5/account/info",
        "/v5/account/wallet-balance",
        "/v5/account/fee-rate",
        "/v5/order/realtime",
        "/v5/order/history",
        "/v5/execution/list",
    }
)
_ERROR_TYPES = frozenset(
    {
        "read_only_violation",
        "transport_error",
        "http_error",
        "redirect_rejected",
        "invalid_response",
        "api_error",
    }
)


class ReadOnlyBybitError(BybitApiError):
    """Safe exception: only a fixed error category and numeric exchange code."""

    def __init__(self, error_type: str, *, ret_code: int | None = None) -> None:
        self.error_type = error_type if error_type in _ERROR_TYPES else "transport_error"
        code = ret_code if type(ret_code) is int else None
        detail = self.error_type
        if code is not None:
            detail += f" (retCode={code})"
        super().__init__(detail, ret_code=code)


class _GetOnlyTransport(httpx.AsyncBaseTransport):
    def __init__(self, delegate: httpx.AsyncBaseTransport) -> None:
        self._delegate = delegate

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        url = request.url
        if (
            request.method != "GET"
            or url.scheme != "https"
            or url.host != "api.bybit.com"
            or url.port not in (None, 443)
            or url.username
            or url.password
            or url.fragment
            or url.path not in READ_ONLY_PATHS
            or url.raw_path.split(b"?", 1)[0] != url.path.encode("ascii")
        ):
            raise ReadOnlyBybitError("read_only_violation")
        try:
            response = await self._delegate.handle_async_request(request)
        except ReadOnlyBybitError:
            raise
        except Exception:
            raise ReadOnlyBybitError("transport_error") from None
        if 300 <= response.status_code < 400:
            await response.aclose()
            raise ReadOnlyBybitError("redirect_rejected")
        return response

    async def aclose(self) -> None:
        await self._delegate.aclose()


class ReadOnlyBybitHttpClient:
    """Fixed mainnet origin, bounded requests and sanitized envelope errors."""

    def __init__(
        self,
        *,
        timeout_seconds: float = 10.0,
        max_concurrency: int = 4,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        if not 0 < timeout_seconds <= 30 or not 1 <= max_concurrency <= 16:
            raise ValueError("Invalid bounded read-only transport configuration")
        self._timeout_seconds = timeout_seconds
        self._semaphore = asyncio.Semaphore(max_concurrency)
        self._http = httpx.AsyncClient(
            base_url=MAINNET_REST_ORIGIN,
            timeout=timeout_seconds,
            transport=_GetOnlyTransport(
                transport
                if transport is not None
                else httpx.AsyncHTTPTransport(
                    limits=httpx.Limits(max_connections=max_concurrency), trust_env=False
                )
            ),
            follow_redirects=False,
            trust_env=False,
        )

    async def aclose(self) -> None:
        try:
            await self._http.aclose()
        except Exception:
            raise ReadOnlyBybitError("transport_error") from None

    async def get(
        self, path: str, params: Mapping[str, str | int | None] | None = None
    ) -> dict[str, Any]:
        return await self._get(path, params or {}, signer=None)

    async def get_signed(
        self,
        path: str,
        params: Mapping[str, str | int | None],
        signer: BybitRequestSigner,
    ) -> dict[str, Any]:
        return await self._get(path, params, signer=signer)

    async def post_signed(self, *_args: Any, **_kwargs: Any) -> dict[str, Any]:
        """Reject command adapters before signing or making any network call."""
        raise ReadOnlyBybitError("read_only_violation")

    async def _get(
        self,
        path: str,
        params: Mapping[str, str | int | None],
        *,
        signer: BybitRequestSigner | None,
    ) -> dict[str, Any]:
        # Check the literal adapter path before creating signed headers. Absolute
        # URLs and encoded path variants are rejected even for the same origin.
        if path not in READ_ONLY_PATHS:
            raise ReadOnlyBybitError("read_only_violation")
        query = httpx.QueryParams(
            {key: str(value) for key, value in params.items() if value is not None}
        )
        headers = signer.rest_headers(query_string=str(query)) if signer is not None else {}
        try:
            async with self._semaphore, asyncio.timeout(self._timeout_seconds):
                response = await self._http.get(path, params=query, headers=headers)
        except ReadOnlyBybitError:
            raise
        except Exception:
            raise ReadOnlyBybitError("transport_error") from None
        if response.status_code != 200:
            raise ReadOnlyBybitError("http_error")
        try:
            payload = response.json()
        except (ValueError, UnicodeError):
            raise ReadOnlyBybitError("invalid_response") from None
        if not isinstance(payload, dict) or type(payload.get("retCode")) is not int:
            raise ReadOnlyBybitError("invalid_response")
        if payload["retCode"] != 0:
            raise ReadOnlyBybitError("api_error", ret_code=payload["retCode"])
        result = payload.get("result")
        if not isinstance(result, dict):
            raise ReadOnlyBybitError("invalid_response")
        return result
