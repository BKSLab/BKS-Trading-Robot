"""TimeSyncGuard tests (T2.1): fail-closed clock control for trading operations."""

import asyncio
from datetime import UTC, datetime, timedelta

import pytest
from src.services.time_sync import TimeSyncError, TimeSyncGuard, VerifiedExchangeClock

LOCAL_NOW = datetime(2026, 10, 12, 12, 0, 0, tzinfo=UTC)


def _guard(server_time: datetime, *, recv_window_ms: int = 5000) -> TimeSyncGuard:
    async def source() -> datetime:
        return server_time

    return TimeSyncGuard(source, utc_now=lambda: LOCAL_NOW, recv_window_ms=recv_window_ms)


async def test_in_sync_clock_returns_status_with_zero_drift() -> None:
    status = await _guard(LOCAL_NOW).verify()

    assert status.drift_ms == 0
    assert status.server_time == LOCAL_NOW
    assert status.checked_at == LOCAL_NOW


async def test_lag_within_recv_window_is_accepted() -> None:
    server_time = LOCAL_NOW + timedelta(milliseconds=4999)

    status = await _guard(server_time).verify()

    assert status.drift_ms == -4999


async def test_lag_beyond_recv_window_fails_closed() -> None:
    server_time = LOCAL_NOW + timedelta(milliseconds=5001)

    with pytest.raises(TimeSyncError, match="lags"):
        await _guard(server_time).verify()


async def test_lag_boundary_equals_recv_window_is_accepted() -> None:
    # Protocol rule: server_time - recv_window <= timestamp.
    server_time = LOCAL_NOW + timedelta(milliseconds=5000)

    status = await _guard(server_time).verify()

    assert status.drift_ms == -5000


async def test_lead_beyond_protocol_bound_fails_closed() -> None:
    # Protocol rule: timestamp < server_time + 1000 ms.
    server_time = LOCAL_NOW - timedelta(milliseconds=1000)

    with pytest.raises(TimeSyncError, match="ahead"):
        await _guard(server_time).verify()


async def test_small_lead_is_accepted() -> None:
    server_time = LOCAL_NOW - timedelta(milliseconds=999)

    status = await _guard(server_time).verify()

    assert status.drift_ms == 999


async def test_unavailable_server_time_fails_closed() -> None:
    async def broken_source() -> datetime:
        raise ConnectionError("exchange unreachable")

    guard = TimeSyncGuard(broken_source, utc_now=lambda: LOCAL_NOW)

    with pytest.raises(TimeSyncError, match="unavailable"):
        await guard.verify()


class _ClockSource:
    def __init__(self, *, lag_ms=1900, rtt_ms=400):
        self.wall = LOCAL_NOW
        self.monotonic = 100.0
        self.lag_ms, self.rtt_ms = lag_ms, rtt_ms
        self.calls = 0
        self.fail = False
        self.jump_ms = 0

    def advance(self, seconds):
        self.wall += timedelta(seconds=seconds)
        self.monotonic += seconds

    async def source(self):
        self.calls += 1
        if self.fail:
            raise ConnectionError("injected unavailable public time")
        before = self.wall
        await asyncio.sleep(0)
        self.advance(self.rtt_ms / 1000)
        self.wall += timedelta(milliseconds=self.jump_ms)
        return before + timedelta(milliseconds=self.rtt_ms / 2 - self.lag_ms)

    def clock(self):
        return VerifiedExchangeClock(
            self.source, utc_now=lambda: self.wall, monotonic=lambda: self.monotonic
        )


async def test_guard_reuses_only_verified_unexpired_signing_sample():
    source = _ClockSource()
    clock = source.clock()
    guard = TimeSyncGuard(source.source, utc_now=clock.now)
    with pytest.raises(TimeSyncError, match="not verified"):
        await guard.verify(signing_clock=clock)
    await clock.synchronize()
    source.advance(29)
    assert (await guard.verify(signing_clock=clock)).drift_ms == 200
    source.advance(1)
    with pytest.raises(TimeSyncError, match="expired"):
        await guard.verify(signing_clock=clock)
    assert source.calls == 1


async def test_verified_clock_corrects_raw_lead_and_guard_checks_the_same_effective_time():
    source = _ClockSource()
    clock = source.clock()
    with pytest.raises(TimeSyncError, match="not verified"):
        clock.now()

    async def synchronized_server_time():
        return (await clock.synchronize(force=True)).server_time

    guard = TimeSyncGuard(synchronized_server_time, utc_now=clock.now)
    status = await guard.verify()
    assert status.drift_ms == 200 < 1000
    assert (source.wall - clock.now()).total_seconds() == pytest.approx(1.9)
    source.advance(5)
    assert (source.wall - clock.now()).total_seconds() == pytest.approx(1.9)


async def test_clock_ttl_failure_does_not_reuse_a_previous_sample():
    source = _ClockSource()
    clock = source.clock()
    await clock.synchronize()
    source.advance(30)
    with pytest.raises(TimeSyncError, match="expired"):
        clock.now()
    source.fail = True
    with pytest.raises(TimeSyncError, match="unavailable"):
        await clock.synchronize()
    with pytest.raises(TimeSyncError, match="not verified"):
        clock.now()


@pytest.mark.parametrize(
    ("outcome", "failure"),
    [
        ("refreshed", None),
        ("expired", "uncertain_sample"),
        ("wall_step", "wall_clock_step"),
        ("unavailable", "source_unavailable"),
    ],
)
async def test_pending_refresh_only_uses_a_still_verified_sample(outcome, failure):
    source = _ClockSource()
    started, release = asyncio.Event(), asyncio.Event()

    async def blocked_refresh():
        if source.calls:
            started.set()
            await release.wait()
        return await source.source()

    clock = VerifiedExchangeClock(
        blocked_refresh, utc_now=lambda: source.wall, monotonic=lambda: source.monotonic
    )
    first = await clock.synchronize()
    source.advance(29.5)
    refresh = asyncio.create_task(clock.synchronize(refresh_before_seconds=10))
    try:
        await started.wait()
        assert clock.lower_bound_now() == first.server_time + timedelta(seconds=29.5)
        assert (source.wall - clock.now()).total_seconds() == pytest.approx(1.9)
        if outcome == "expired":
            source.advance(1.1)
            with pytest.raises(TimeSyncError, match="expired"):
                clock.now()
        elif outcome == "wall_step":
            source.wall += timedelta(milliseconds=251)
            with pytest.raises(TimeSyncError, match="changed after"):
                clock.now()
        elif outcome == "unavailable":
            source.fail = True
    finally:
        release.set()
    if failure:
        with pytest.raises(TimeSyncError) as error:
            await refresh
        assert error.value.reason == failure
        with pytest.raises(TimeSyncError, match="not verified"):
            clock.now()
    else:
        assert (await refresh).checked_at > first.checked_at


@pytest.mark.parametrize("lag_ms,rtt_ms", [(30_001, 400), (-30_001, 400), (1900, 1001)])
async def test_excessive_offset_or_uncertainty_never_certifies_signing(lag_ms, rtt_ms):
    source = _ClockSource(lag_ms=lag_ms, rtt_ms=rtt_ms)
    clock = source.clock()
    with pytest.raises(TimeSyncError):
        await clock.synchronize()
    with pytest.raises(TimeSyncError, match="not verified"):
        clock.now()


async def test_clock_rejects_wall_step_during_or_after_verification():
    source = _ClockSource()
    clock = source.clock()
    source.jump_ms = 251
    with pytest.raises(TimeSyncError, match="changed while"):
        await clock.synchronize()
    source.jump_ms = 0
    await clock.synchronize()
    source.wall += timedelta(milliseconds=251)
    with pytest.raises(TimeSyncError, match="changed after"):
        clock.now()


async def test_concurrent_private_requests_share_one_fresh_calibration():
    source = _ClockSource()
    clock = source.clock()
    statuses = await asyncio.gather(*(clock.synchronize() for _ in range(10)))
    assert source.calls == 1 and statuses.count(statuses[0]) == 10


async def test_closed_bar_lower_bound_does_not_cross_minute_with_the_signing_estimate():
    source = _ClockSource(lag_ms=3000, rtt_ms=400)
    source.wall = LOCAL_NOW + timedelta(minutes=1, seconds=2, milliseconds=700)
    clock = source.clock()
    status = await clock.synchronize()
    assert status.offset_ms == -3000
    assert status.rtt_ms == 400
    # The RTT midpoint estimate may cross a minute while the observed lower bound has not.
    assert clock.now() == LOCAL_NOW + timedelta(minutes=1, milliseconds=100)
    assert clock.lower_bound_now() == LOCAL_NOW + timedelta(seconds=59, milliseconds=900)
    assert clock.now().replace(second=0, microsecond=0) == LOCAL_NOW + timedelta(minutes=1)
    assert clock.lower_bound_now().replace(second=0, microsecond=0) == LOCAL_NOW
    source.advance(0.1)
    assert clock.lower_bound_now() == LOCAL_NOW + timedelta(minutes=1)
    assert clock.now() == LOCAL_NOW + timedelta(minutes=1, milliseconds=200)


async def test_closed_bar_lower_bound_never_falls_back_after_missing_expired_or_failed_clock():
    source = _ClockSource(lag_ms=3000)
    clock = source.clock()
    with pytest.raises(TimeSyncError, match="not verified"):
        clock.lower_bound_now()
    status = await clock.synchronize()
    assert clock.lower_bound_now() == status.server_time
    source.advance(30)
    with pytest.raises(TimeSyncError, match="expired"):
        clock.lower_bound_now()
    source.fail = True
    with pytest.raises(TimeSyncError, match="unavailable"):
        await clock.synchronize()
    with pytest.raises(TimeSyncError, match="not verified"):
        clock.lower_bound_now()


async def test_closed_bar_lower_bound_retains_the_verified_clock_wall_step_guard():
    source = _ClockSource()
    clock = source.clock()
    await clock.synchronize()
    source.wall += timedelta(milliseconds=251)
    with pytest.raises(TimeSyncError, match="changed after"):
        clock.lower_bound_now()
