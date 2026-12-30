"""Time synchronization guard against the Bybit server clock (T2.1; spec §3).

Bybit rejects private requests whose timestamp falls outside
`[server_time - recv_window; server_time + 1000)` (ADR-0002 §4). Before any
trading operation the guard compares the local clock with `/v5/market/time`;
on fetch failure or excessive drift it fails closed with `TimeSyncError`,
which the RiskManager (T2.6) treats as a block on new orders.
"""

import asyncio
import math
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from src.core.clock import UtcNow, system_utc_now
from src.exceptions import InfrastructureError

# Protocol rule (ADR-0002 §4): timestamp < server_time + 1000 ms.
MAX_FUTURE_DRIFT_MS = 1000


class TimeSyncError(InfrastructureError):
    """Clock drift beyond the exchange window or server time unavailable."""

    status_code = 503

    def __init__(self, detail: str, *, reason: str = "unavailable") -> None:
        super().__init__(detail)
        self.reason = reason


@dataclass(frozen=True)
class TimeSyncStatus:
    """Result of a successful synchronization check."""

    checked_at: datetime
    server_time: datetime
    # Signed difference `local - server` in milliseconds.
    drift_ms: int


ServerTimeSource = Callable[[], Awaitable[datetime]]


@dataclass(frozen=True)
class VerifiedClockStatus:
    """One bounded exchange-time observation; no change to the host or journal clock."""

    checked_at: datetime
    server_time: datetime
    offset_ms: int
    rtt_ms: int


@dataclass(frozen=True)
class _ClockSample:
    status: VerifiedClockStatus
    server_at_response: datetime
    local_at_response: datetime
    monotonic_at_response: float


class VerifiedExchangeClock:
    """A short-lived exchange clock anchored to monotonic time after verified public GET.

    The raw wall-clock offset is bounded independently from Bybit's asymmetric
    request window. A missing, expired or uncertain observation grants no signing
    permission. A valid sample remains available during an in-flight refresh.
    A failed refresh invalidates it.
    """

    def __init__(
        self,
        source: ServerTimeSource,
        *,
        utc_now: UtcNow = system_utc_now,
        monotonic: Callable[[], float] = time.monotonic,
        ttl_seconds: float = 30,
        max_offset_ms: int = 30_000,
        max_rtt_ms: int = 1000,
        max_wall_step_ms: int = 250,
    ) -> None:
        if (
            not math.isfinite(ttl_seconds)
            or not 0 < ttl_seconds <= 60
            or not 0 < max_offset_ms <= 30_000
            or not 0 < max_rtt_ms < 2 * MAX_FUTURE_DRIFT_MS
            or not 0 < max_wall_step_ms < MAX_FUTURE_DRIFT_MS
        ):
            raise ValueError(
                "Exchange clock requires bounded TTL, offset, RTT and wall-step limits."
            )
        self._source, self._utc_now, self._monotonic = source, utc_now, monotonic
        self._ttl, self._max_offset = ttl_seconds, max_offset_ms
        self._max_rtt, self._max_wall_step = max_rtt_ms, max_wall_step_ms
        self._sample: _ClockSample | None = None
        self._lock = asyncio.Lock()

    def _current(self) -> tuple[_ClockSample, float]:
        sample = self._sample
        if sample is None:
            raise TimeSyncError(
                "Exchange clock is not verified; signing is blocked.",
                reason="refresh_in_progress" if self._lock.locked() else "sample_missing",
            )
        elapsed = self._monotonic() - sample.monotonic_at_response
        if not math.isfinite(elapsed) or not 0 <= elapsed < self._ttl:
            raise TimeSyncError(
                "Exchange clock verification expired; signing is blocked.", reason="sample_expired"
            )
        wall_elapsed = (self._utc_now() - sample.local_at_response).total_seconds()
        if abs(wall_elapsed - elapsed) * 1000 > self._max_wall_step:
            raise TimeSyncError(
                "Host clock changed after verification; signing is blocked.",
                reason="wall_clock_step",
            )
        return sample, elapsed

    def now(self) -> datetime:
        """Effective signing time; no stale/raw wall-clock fallback."""
        sample, elapsed = self._current()
        return sample.server_at_response + timedelta(seconds=elapsed)

    def lower_bound_now(self) -> datetime:
        """Conservative exchange time for closed-bar cutoffs, without RTT/2 extrapolation."""
        sample, elapsed = self._current()
        return sample.status.server_time + timedelta(seconds=elapsed)

    async def synchronize(
        self, *, force: bool = False, refresh_before_seconds: float = 0
    ) -> VerifiedClockStatus:
        if not force:
            try:
                sample, elapsed = self._current()
                if elapsed + refresh_before_seconds < self._ttl:
                    return sample.status
            except TimeSyncError:
                pass
        async with self._lock:
            try:
                sample, elapsed = self._current()
                if not force and elapsed + refresh_before_seconds < self._ttl:
                    return sample.status
            except TimeSyncError:
                self._sample = None
            try:
                self._sample = await self._observe()
            except (Exception, asyncio.CancelledError):
                self._sample = None
                raise
            return self._sample.status

    async def _observe(self) -> _ClockSample:
        before, started = self._utc_now(), self._monotonic()
        try:
            server = await self._source()
        except Exception as error:
            raise TimeSyncError(
                "Exchange clock source is unavailable; signing is blocked.",
                reason="source_unavailable",
            ) from error
        finished, after = self._monotonic(), self._utc_now()
        elapsed = finished - started
        if (
            not math.isfinite(elapsed)
            or elapsed < 0
            or elapsed * 1000 > self._max_rtt
            or not isinstance(server, datetime)
            or server.tzinfo is None
            or server.utcoffset() is None
        ):
            raise TimeSyncError(
                "Exchange clock observation is invalid or too uncertain.",
                reason="uncertain_sample",
            )
        if abs((after - before).total_seconds() - elapsed) * 1000 > self._max_wall_step:
            raise TimeSyncError(
                "Host clock changed while verifying exchange time.", reason="wall_clock_step"
            )
        server = server.astimezone(UTC)
        offset_ms = (server - (before + (after - before) / 2)).total_seconds() * 1000
        if abs(offset_ms) > self._max_offset:
            raise TimeSyncError(
                "Exchange clock offset exceeds the configured safety bound.",
                reason="offset_limit",
            )
        status = VerifiedClockStatus(
            checked_at=after,
            server_time=server,
            offset_ms=int(offset_ms),
            rtt_ms=round(elapsed * 1000),
        )
        return _ClockSample(status, server + timedelta(seconds=elapsed / 2), after, finished)


class TimeSyncGuard:
    """Verifies the local clock against the exchange server time (fail-closed)."""

    def __init__(
        self,
        server_time_source: ServerTimeSource,
        *,
        utc_now: UtcNow = system_utc_now,
        recv_window_ms: int = 5000,
        max_future_drift_ms: int = MAX_FUTURE_DRIFT_MS,
    ) -> None:
        self._server_time_source = server_time_source
        self._utc_now = utc_now
        self._recv_window_ms = recv_window_ms
        self._max_future_drift_ms = max_future_drift_ms

    async def verify(self, *, signing_clock: VerifiedExchangeClock | None = None) -> TimeSyncStatus:
        """Return the sync status or raise `TimeSyncError` (fail-closed)."""
        if signing_clock is not None:
            # Compare the signer's current time with the conservative exchange bound.
            # Both reads enforce the sample TTL and the host clock step limit.
            server_time = signing_clock.lower_bound_now()
        else:
            try:
                server_time = await self._server_time_source()
            except Exception as error:
                raise TimeSyncError(
                    "Bybit server time is unavailable; trading operations are blocked"
                ) from error
        local_now = self._utc_now()
        drift_ms = int((local_now - server_time).total_seconds() * 1000)
        if drift_ms < -self._recv_window_ms:
            raise TimeSyncError(
                f"Local clock lags the Bybit server by {-drift_ms} ms "
                f"(allowed lag: {self._recv_window_ms} ms); trading operations are blocked"
            )
        if drift_ms >= self._max_future_drift_ms:
            raise TimeSyncError(
                f"Local clock is ahead of the Bybit server by {drift_ms} ms "
                f"(allowed: < {self._max_future_drift_ms} ms); trading operations are blocked"
            )
        return TimeSyncStatus(checked_at=local_now, server_time=server_time, drift_ms=drift_ms)
