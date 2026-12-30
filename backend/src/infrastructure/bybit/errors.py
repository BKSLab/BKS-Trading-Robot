"""Bybit API error hierarchy.

Every error maps to an HTTP status via the shared `AppError` machinery in
`src/exceptions/base.py` (handlers in `main.py`), so routers never touch
Bybit-specific types. `retry_after` (seconds) is populated for rate limits
from `Retry-After` / `X-Bapi-Limit-Reset-Timestamp` when present.
"""

from src.exceptions import InfrastructureError


class BybitApiError(InfrastructureError):
    """Base for Bybit adapter failures (non-zero retCode, bad payload)."""

    def __init__(
        self,
        detail: str,
        *,
        ret_code: int | None = None,
        retry_after: float | None = None,
    ):
        super().__init__(detail)
        self.ret_code = ret_code
        self.retry_after = retry_after


class AuthError(BybitApiError):
    """API key/signature rejected by the exchange (10003/10004/10005, 401/403)."""

    status_code = 502


class RateLimited(BybitApiError):
    """Rate limit hit: HTTP 429 or retCode 10006. Back off before retrying."""

    status_code = 429

    def __init__(
        self,
        detail: str = "Bybit rate limit exceeded",
        *,
        ret_code: int | None = None,
        retry_after: float | None = None,
    ):
        super().__init__(detail, ret_code=ret_code, retry_after=retry_after)


class ValidationError(BybitApiError):
    """Bybit rejected the request parameters (10001/10002 and relatives)."""

    status_code = 502


class TransportError(BybitApiError):
    """Network-level failure (DNS, timeouts, connection reset)."""

    status_code = 502
