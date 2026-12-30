"""Shared HTTP transport for Bybit V5 REST adapters.

One `httpx.AsyncClient` per process (created via `for_environment`) is shared
by all adapters; this wrapper owns the response-envelope handling: HTTP
status, `retCode` validation and mapping to the error hierarchy, so concrete
clients never parse the envelope themselves.
"""

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable, Mapping
from contextlib import suppress
from datetime import UTC, datetime
from functools import partial
from typing import Any

import httpx

from src.core.metrics import MetricsRegistry
from src.core.settings import EnvironmentConfig
from src.infrastructure.bybit.auth import BybitRequestSigner, serialize_json_body
from src.infrastructure.bybit.errors import (
    AuthError,
    BybitApiError,
    RateLimited,
    TransportError,
    ValidationError,
)
from src.services.ports.bybit import BeforeOrderSend
from src.services.time_sync import VerifiedExchangeClock

logger = logging.getLogger(__name__)

# Verified against the official docs (ADR-0002 §4/§6).
_RET_CODE_RATE_LIMITED = 10006
_RET_CODES_AUTH = {10003, 10004, 10005}
_RET_CODES_VALIDATION = {10001, 10002}


def _retry_after_seconds(response: httpx.Response) -> float | None:
    """Retry delay from `Retry-After` or `X-Bapi-Limit-Reset-Timestamp`."""
    retry_after = response.headers.get("retry-after")
    if retry_after is not None:
        try:
            return max(0.0, float(retry_after))
        except ValueError:
            pass
    reset_ms = response.headers.get("x-bapi-limit-reset-timestamp")
    if reset_ms is not None:
        try:
            delay = int(reset_ms) / 1000 - time.time()
            return max(0.0, delay)
        except ValueError:
            pass
    return None


class BybitHttpClient:
    """Low-level GET/POST with Bybit envelope validation and error mapping."""

    def __init__(
        self,
        http_client: httpx.AsyncClient,
        *,
        metrics: MetricsRegistry | None = None,
        max_concurrency: int = 1,
    ) -> None:
        self._http = http_client
        self._metrics = metrics
        if max_concurrency < 1:
            raise ValueError("A positive HTTP concurrency limit is required.")
        self._request_slots = asyncio.Semaphore(max_concurrency)
        self.exchange_clock = VerifiedExchangeClock(self._exchange_time_source)

    async def _exchange_time_source(self) -> datetime:
        """Fresh same-environment time; a unique public query avoids cached CDN responses."""
        response = await self._request(
            "GET",
            "/v5/market/time",
            params={"clock_probe": str(time.monotonic_ns())},
            headers={"Cache-Control": "no-cache", "Pragma": "no-cache"},
        )
        result = self._unwrap("/v5/market/time", response)
        return datetime.fromtimestamp(int(result["timeNano"]) / 1_000_000_000, UTC)

    async def synchronized_server_time(self) -> datetime:
        """TimeSyncGuard samples before reading the same effective clock as private signers."""
        return (await self.exchange_clock.synchronize(force=True)).server_time

    @classmethod
    def for_environment(
        cls,
        environment: EnvironmentConfig,
        *,
        timeout_seconds: float,
        max_concurrency: int,
        metrics: MetricsRegistry | None = None,
    ) -> "BybitHttpClient":
        """Create the single process-wide client for one environment."""
        http_client = httpx.AsyncClient(
            base_url=environment.rest_base_url,
            timeout=httpx.Timeout(timeout_seconds),
            limits=httpx.Limits(
                max_connections=max_concurrency,
                max_keepalive_connections=max_concurrency,
            ),
        )
        return cls(http_client, metrics=metrics, max_concurrency=max_concurrency)

    async def aclose(self) -> None:
        await self._http.aclose()

    @property
    def base_url(self) -> str:
        """Configured REST destination, for environment validation before signing."""
        return str(self._http.base_url)

    async def get(self, path: str, params: dict[str, str | int]) -> dict[str, Any]:
        """GET with envelope validation; returns the `result` object."""
        response = await self._request("GET", path, params=params)
        return self._unwrap(path, response)

    async def get_signed(
        self,
        path: str,
        params: dict[str, str | int | None],
        signer: BybitRequestSigner,
    ) -> dict[str, Any]:
        """Signed private GET; returns the `result` object (T2.2, spec §3).

        The signature input is the exact query string sent on the wire: the
        same `httpx.QueryParams` object is used for signing and for the
        request, so they cannot diverge. `None` values are dropped, letting
        callers pass optional filters compactly.
        """
        query = httpx.QueryParams(
            {key: str(value) for key, value in params.items() if value is not None}
        )
        await signer.synchronize()
        headers = signer.rest_headers(query_string=str(query))
        response = await self._request("GET", path, params=query, headers=headers)
        return self._unwrap(path, response)

    async def post_signed(
        self,
        path: str,
        payload: Mapping[str, Any],
        signer: BybitRequestSigner,
        *,
        before_request: BeforeOrderSend | None = None,
    ) -> dict[str, Any]:
        """Signed private POST; the body is sent byte-identical to the signed one."""
        body = serialize_json_body(payload)
        await signer.synchronize()

        def headers() -> dict[str, str]:
            return {
                **signer.rest_headers(json_body=body),
                "Content-Type": "application/json",
            }

        async def guarded_start() -> Callable[[], None] | None:
            assert before_request is not None
            observe_post = before_request()
            if isinstance(observe_post, Awaitable):
                observe_post = await observe_post
            return partial(observe_post, signer.uses_verified_clock) if observe_post else None

        response = await self._request(
            "POST",
            path,
            content=body,
            headers_factory=headers,
            before_request=guarded_start if before_request is not None else None,
        )
        return self._unwrap(path, response)

    async def _request(
        self,
        method: str,
        path: str,
        params: httpx.QueryParams | dict[str, str | int] | None = None,
        content: str | None = None,
        headers: dict[str, str] | None = None,
        *,
        headers_factory: Callable[[], dict[str, str]] | None = None,
        before_request: Callable[[], Awaitable[Callable[[], None] | None]] | None = None,
    ) -> httpx.Response:
        started = time.monotonic()
        labels = self._metric_labels(path)
        async with self._request_slots:
            on_start = await before_request() if before_request is not None else None
            if headers_factory is not None:
                headers = headers_factory()
            if on_start is not None:
                # Optional observation must not block or alter the guarded HTTP request.
                with suppress(Exception):
                    on_start()
            try:
                response = await self._http.request(
                    method, path, params=params, content=content, headers=headers
                )
            except httpx.TransportError as error:
                self._record_failure(path)
                endpoint = labels["endpoint"]
                logger.warning(
                    "Bybit REST transport failed (method=%s, endpoint=%s, error_type=%s)",
                    method if method in {"GET", "POST"} else "other",
                    endpoint,
                    type(error).__name__,
                )
                raise TransportError(
                    f"Bybit REST {endpoint} transport error ({type(error).__name__})"
                ) from None
            finally:
                if self._metrics is not None:
                    duration = time.monotonic() - started
                    self._metrics.set_gauge("bybit_rest_request_duration_seconds", duration, labels)
                    self._metrics.inc_counter("bybit_rest_requests_total", labels=labels)
        if response.status_code == 429:
            self._record_failure(path, throttled=True)
            raise RateLimited(
                f"Bybit REST {path} returned HTTP 429",
                retry_after=_retry_after_seconds(response),
            )
        if response.status_code in (401, 403):
            self._record_failure(path)
            raise AuthError(f"Bybit REST {path} rejected credentials (HTTP {response.status_code})")
        if response.status_code != 200:
            self._record_failure(path)
            raise BybitApiError(f"Bybit REST {path} returned HTTP {response.status_code}")
        return response

    def _unwrap(self, path: str, response: httpx.Response) -> dict[str, Any]:
        try:
            return self._decode(path, response)
        except BybitApiError as error:
            self._record_failure(path, throttled=isinstance(error, RateLimited))
            raise

    @staticmethod
    def _metric_labels(path: str) -> dict[str, str]:
        # Bounded fixed adapter paths only; never retain query strings, tokens or user URLs.
        known = {
            "/v5/market/time",
            "/v5/market/instruments-info",
            "/v5/market/tickers",
            "/v5/market/orderbook",
            "/v5/market/kline",
            "/v5/market/recent-trade",
            "/v5/account/wallet-balance",
            "/v5/account/fee-rate",
            "/v5/order/create",
            "/v5/order/cancel",
            "/v5/order/amend",
            "/v5/order/realtime",
            "/v5/order/history",
            "/v5/execution/list",
        }
        return {"endpoint": path if path in known else "other"}

    def _record_failure(self, path: str, *, throttled: bool = False) -> None:
        if self._metrics is not None:
            self._metrics.inc_counter("bybit_rest_failures_total", labels=self._metric_labels(path))
            if throttled:
                self._metrics.inc_counter(
                    "bybit_rest_throttled_total", labels=self._metric_labels(path)
                )

    def _decode(self, path: str, response: httpx.Response) -> dict[str, Any]:
        try:
            payload = response.json()
        except ValueError as error:
            raise BybitApiError(f"Bybit REST {path} returned a non-JSON body") from error
        if not isinstance(payload, dict):
            raise BybitApiError(f"Bybit REST {path} returned a malformed payload")
        ret_code = payload.get("retCode")
        if ret_code != 0:
            self._raise_for_ret_code(path, ret_code, str(payload.get("retMsg", "")), response)
        result = payload.get("result")
        if not isinstance(result, dict):
            raise BybitApiError(f"Bybit REST {path} payload has no 'result' object")
        return result

    def _raise_for_ret_code(
        self, path: str, ret_code: object, ret_msg: str, response: httpx.Response
    ) -> None:
        # Signature failures may echo the signed input, including the API key.
        # Keep only a bounded numeric code across API/audit/log boundaries.
        code = ret_code if type(ret_code) is int else None
        detail = f"Bybit REST {path} error retCode={code}"
        if ret_code == _RET_CODE_RATE_LIMITED:
            raise RateLimited(detail, ret_code=code, retry_after=_retry_after_seconds(response))
        if ret_code in _RET_CODES_AUTH:
            raise AuthError(detail, ret_code=code)
        if ret_code in _RET_CODES_VALIDATION:
            raise ValidationError(detail, ret_code=code)
        raise BybitApiError(detail, ret_code=code)
