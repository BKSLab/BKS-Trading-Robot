"""Bybit V5 request authentication (T2.1; spec §3, verified rules in ADR-0002 §3–4).

REST: `sign = HMAC-SHA256(secret, timestamp + api_key + recv_window + payload)`,
where payload is the **exact** query string for GET and the **exact** serialized
JSON body for POST. Private WS: `sign = HMAC-SHA256(secret, "GET/realtime" + expires)`.

The signed string and the bytes actually sent must be identical, so POST bodies
are serialized once via `serialize_json_body` and sent verbatim. Keys and
signatures are never logged (spec §3, §8.8).
"""

import hashlib
import hmac
import json
from collections.abc import Mapping
from datetime import datetime
from typing import Any

from src.core.clock import UtcNow, system_utc_now
from src.services.time_sync import VerifiedExchangeClock

# Bybit default receive window (ADR-0002 §4); overridable per signer.
DEFAULT_RECV_WINDOW_MS = 5000
# Validity window for a private-WS auth token: short-lived, re-signed on every
# reconnect. Bybit tolerates up to 24h; a small window limits replay surface.
WS_AUTH_EXPIRES_IN_MS = 10_000


def _hmac_sha256_hex(secret: str, payload: str) -> str:
    return hmac.new(secret.encode("utf-8"), payload.encode("utf-8"), hashlib.sha256).hexdigest()


def serialize_json_body(payload: Mapping[str, Any]) -> str:
    """Exact JSON body for POST: compact separators, no whitespace.

    The returned string is both the signature input and the literal request
    body — callers must send it byte-identical.
    """
    return json.dumps(payload, separators=(",", ":"))


class BybitRequestSigner:
    """Builds `X-BAPI-*` headers (private REST) and auth args (private WS)."""

    def __init__(
        self,
        api_key: str,
        api_secret: str,
        *,
        recv_window_ms: int = DEFAULT_RECV_WINDOW_MS,
        utc_now: UtcNow = system_utc_now,
        clock: VerifiedExchangeClock | None = None,
    ) -> None:
        self._api_key = api_key
        self._api_secret = api_secret
        self._recv_window_ms = recv_window_ms
        self._utc_now = utc_now
        self._clock = clock

    @property
    def uses_verified_clock(self) -> bool:
        return self._clock is not None

    async def synchronize(self) -> None:
        """Refresh the optional verified clock before creating REST/WS authentication."""
        if self._clock is not None:
            await self._clock.synchronize()

    def _now(self) -> datetime:
        return self._clock.now() if self._clock is not None else self._utc_now()

    def rest_headers(self, *, query_string: str = "", json_body: str = "") -> dict[str, str]:
        """`X-BAPI-*` headers for one private REST request.

        GET signs the exact query string, POST the exact JSON body; passing
        both would silently sign the wrong payload, so it is rejected.
        """
        if query_string and json_body:
            raise ValueError(
                "rest_headers: pass query_string for GET or json_body for POST, not both"
            )
        timestamp_ms = int(self._now().timestamp() * 1000)
        to_sign = f"{timestamp_ms}{self._api_key}{self._recv_window_ms}{query_string or json_body}"
        return {
            "X-BAPI-API-KEY": self._api_key,
            "X-BAPI-TIMESTAMP": str(timestamp_ms),
            "X-BAPI-RECV-WINDOW": str(self._recv_window_ms),
            "X-BAPI-SIGN": _hmac_sha256_hex(self._api_secret, to_sign),
        }

    def ws_auth_args(self, *, expires_in_ms: int = WS_AUTH_EXPIRES_IN_MS) -> tuple[str, int, str]:
        """`(api_key, expires, sign)` for `{"op": "auth", "args": [...]}` (ADR-0002 §3)."""
        expires = int(self._now().timestamp() * 1000) + expires_in_ms
        sign = _hmac_sha256_hex(self._api_secret, f"GET/realtime{expires}")
        return self._api_key, expires, sign
