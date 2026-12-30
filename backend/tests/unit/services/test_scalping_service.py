"""Cached read-only scalp facts and the separate signal-bound IOC request contract."""

import asyncio
from datetime import timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from src.core.autopilot_settings import AutopilotSettings
from src.core.scalping_settings import ScalpSettings
from src.domain.market.orderbook import StaleOrderBookError
from src.domain.scalp_replay import ScalpReplayInputs
from src.domain.scalping import evaluate_scalp
from src.domain.trading.enums import OrderSide, OrderType, TimeInForce
from src.domain.trading.models import FeeRate
from src.exceptions import InfrastructureError
from src.services import scalping
from src.services.time_sync import VerifiedExchangeClock
from tests.unit.domain import test_scalping as facts


def policy(mode="scalp_demo"):
    return AutopilotSettings(
        _env_file=None,
        enabled=True,
        symbol=facts.SYMBOL,
        signal_mode=mode,
        interval_seconds=5,
        poll_seconds=1,
        entry_timeout_seconds=10,
        max_hold_seconds=180,
        max_price_deviation_percent=Decimal("0.05"),
        scalp=ScalpSettings(_env_file=None),
    )


def fee(**changes):
    return FeeRate(
        symbol=facts.SYMBOL,
        environment="demo",
        maker_fee_rate="0.001",
        taker_fee_rate="0.001",
    ).model_copy(update=changes)


@pytest.fixture
def signal_service():
    clock = [facts.NOW]
    market = Mock()
    market.book_snapshot.side_effect = lambda symbol: facts.book(clock[0])
    market.trades.side_effect = lambda symbol: facts.trades(clock[0])
    market.flow_window_continuous.return_value = None
    gateway = Mock()

    async def history(*args):
        shift = clock[0].replace(second=0, microsecond=0) - facts.NOW.replace(second=0)
        return [
            bar.model_copy(update={"open_time": bar.open_time + shift}) for bar in facts.candles()
        ]

    gateway.candles = AsyncMock(side_effect=history)
    instruments = Mock()
    instruments.get = AsyncMock(return_value=facts.instrument())
    fees = AsyncMock(return_value=fee())
    service = scalping.ScalpSignalService(
        market,
        gateway,
        instruments,
        fees,
        utc_now=lambda: clock[0],
        history_utc_now=lambda: clock[0],
    )
    return SimpleNamespace(
        service=service,
        market=market,
        gateway=gateway,
        instruments=instruments,
        fees=fees,
        clock=clock,
    )


async def test_history_uses_minute_buckets_and_fees_use_a_rolling_sixty_second_cache(
    signal_service,
):
    env = signal_service
    for offset, history_calls, fee_calls in [
        (0, 1, 1),
        (5, 1, 1),
        (45, 2, 1),
        (59, 2, 1),
        (60, 2, 2),
    ]:
        env.clock[0] = facts.NOW + timedelta(seconds=offset)
        assert (await env.service.evaluate(facts.SYMBOL, policy())).action == "buy"
        assert env.gateway.candles.await_count == history_calls
        assert env.fees.await_count == fee_calls
    assert env.instruments.get.await_count == 5
    assert env.market.book_snapshot.call_count == env.market.trades.call_count == 5


@pytest.mark.parametrize("missing", [None, -1, 10])
async def test_incomplete_history_is_retried_within_the_same_minute(signal_service, missing):
    env = signal_service
    valid = facts.candles()
    incomplete = valid.copy()
    if missing is None:
        incomplete.clear()
    else:
        incomplete.pop(missing)
    env.gateway.candles.side_effect = [incomplete, valid]
    assert (await env.service.evaluate(facts.SYMBOL, policy())).action == "no_trade"
    env.clock[0] += timedelta(seconds=5)
    assert (await env.service.evaluate(facts.SYMBOL, policy())).action == "buy"
    assert (await env.service.evaluate(facts.SYMBOL, policy())).action == "buy"
    assert env.gateway.candles.await_count == 2


async def test_service_refreshes_shared_verified_clock_on_startup_and_expiry(signal_service):
    env = signal_service
    source = AsyncMock(side_effect=lambda: env.clock[0])
    clock = VerifiedExchangeClock(
        source, utc_now=lambda: env.clock[0], monotonic=lambda: env.clock[0].timestamp()
    )
    service = scalping.ScalpSignalService(
        env.market,
        env.gateway,
        env.instruments,
        env.fees,
        utc_now=lambda: env.clock[0],
        history_utc_now=clock.lower_bound_now,
        refresh_history_clock=clock.synchronize,
    )
    assert (await service.evaluate(facts.SYMBOL, policy())).action == "buy"
    env.clock[0] += timedelta(seconds=31)
    await asyncio.gather(
        service.evaluate(facts.SYMBOL, policy()), service.evaluate(facts.SYMBOL, policy())
    )
    assert source.await_count == 2


async def test_optional_capture_uses_same_runtime_inputs_and_marks_flow_gap(signal_service):
    env = signal_service
    traded = facts.trades()
    env.market.trades.side_effect = None
    env.market.trades.return_value = traded
    env.market.flow_window_continuous.return_value = False
    service = scalping.ScalpSignalService(
        env.market,
        env.gateway,
        env.instruments,
        env.fees,
        utc_now=lambda: env.clock[0],
        history_utc_now=lambda: env.clock[0],
        capture_replay=True,
    )
    observation = await service.evaluate(facts.SYMBOL, policy())
    traded.clear()
    assert observation.replay_inputs is not None
    inputs = ScalpReplayInputs.model_validate_json(observation.replay_inputs)
    assert inputs.trades
    assert inputs.flow_continuity is False
    assert "scalp_flow_continuity_unavailable" in observation.reason_codes
    assert inputs.evaluate().model_dump(mode="json") == observation.model_dump(mode="json")


async def test_live_book_is_read_after_all_potentially_slow_reads(signal_service):
    env = signal_service
    trace = []

    async def history(*args):
        trace.append("history")
        env.clock[0] += timedelta(seconds=4)
        return facts.candles()

    async def fees(symbol):
        trace.append("fees")
        env.clock[0] += timedelta(seconds=3)
        return fee()

    async def instrument(symbol):
        trace.append("instrument")
        env.clock[0] += timedelta(seconds=2)
        return facts.instrument()

    def book(symbol):
        trace.append("book")
        return facts.book(env.clock[0])

    env.gateway.candles.side_effect = history
    env.fees.side_effect = fees
    env.instruments.get.side_effect = instrument
    env.market.book_snapshot.side_effect = book
    result = await env.service.evaluate(facts.SYMBOL, policy())
    assert trace == ["history", "fees", "instrument", "book"]
    assert result.action == "buy"
    assert result.as_of == facts.NOW + timedelta(seconds=9)
    assert result.features["book_received_at"] == result.as_of.isoformat()


async def test_fee_ttl_is_checked_again_after_slow_history(signal_service):
    env = signal_service
    await env.service.evaluate(facts.SYMBOL, policy())
    env.clock[0] = facts.NOW + timedelta(seconds=45)

    async def slow_history(*args):
        env.clock[0] += timedelta(seconds=16)
        return [
            bar.model_copy(update={"open_time": bar.open_time + timedelta(minutes=1)})
            for bar in facts.candles()
        ]

    env.gateway.candles.side_effect = slow_history
    await env.service.evaluate(facts.SYMBOL, policy())
    assert env.fees.await_count == 2


async def test_rest_history_confirms_only_finished_minutes_without_padding(
    signal_service, monkeypatch
):
    env = signal_service
    history = [bar.model_copy(update={"is_closed": False}) for bar in facts.candles()]
    current = history[-1].model_copy(update={"open_time": facts.NOW.replace(second=0)})
    future = current.model_copy(
        update={"open_time": current.open_time + timedelta(minutes=1), "is_closed": True}
    )
    five_minutes = history[-1].model_copy(update={"interval": "5"})
    env.gateway.candles.side_effect = None
    env.gateway.candles.return_value = [*history, current, future, five_minutes]
    evaluator = Mock(wraps=evaluate_scalp)
    monkeypatch.setattr(scalping, "evaluate_scalp", evaluator)
    result = await env.service.evaluate(facts.SYMBOL, policy())
    assert result.action == "buy"
    selected = evaluator.call_args.kwargs["candles"]
    assert len(selected) == 30 and all(bar.is_closed and bar.interval == "1" for bar in selected)
    assert selected[-1].open_time == facts.NOW.replace(second=0) - timedelta(minutes=1)
    end = facts.NOW.replace(second=0, microsecond=0)
    env.gateway.candles.assert_awaited_once_with(
        facts.SYMBOL,
        "1",
        int((end - timedelta(minutes=60)).timestamp() * 1000),
        int(end.timestamp() * 1000),
    )


@pytest.mark.parametrize(
    "first_fee",
    [
        None,
        {"maker_fee_rate": "0.001", "taker_fee_rate": "0.001"},
        fee(taker_fee_rate=Decimal("-0.001")),
        fee(symbol="BTCUSDT"),
        fee(environment="live"),
        fee(environment=None),
    ],
)
async def test_missing_invalid_or_wrong_scope_fee_fails_closed_without_poisoning_cache(
    signal_service, first_fee
):
    env = signal_service
    env.fees.side_effect = [first_fee, fee()]
    rejected = await env.service.evaluate(facts.SYMBOL, policy())
    assert rejected.action == "no_trade" and rejected.proposed_trade is None
    expected = (
        "scalp_fee_scope_invalid"
        if isinstance(first_fee, FeeRate)
        and (first_fee.symbol != facts.SYMBOL or first_fee.environment != "demo")
        else "scalp_fee_unavailable"
    )
    assert rejected.reason_codes == [expected]
    env.market.book_snapshot.assert_not_called()
    env.instruments.get.assert_not_awaited()
    assert (await env.service.evaluate(facts.SYMBOL, policy())).action == "buy"
    assert env.fees.await_count == 2
    assert env.gateway.candles.await_count == 1


@pytest.mark.parametrize("failure", [InfrastructureError, OSError])
async def test_failed_fee_read_is_safe_and_retried_without_falling_back_to_expired_cache(
    signal_service, failure
):
    env = signal_service
    await env.service.evaluate(facts.SYMBOL, policy())
    env.clock[0] += timedelta(seconds=60)
    env.fees.side_effect = [failure("private-upstream-fixture"), fee()]
    result = await env.service.evaluate(facts.SYMBOL, policy())
    assert result.action == "no_trade" and result.reason_codes == ["scalp_fee_unavailable"]
    assert "private-upstream-fixture" not in result.model_dump_json()
    assert (await env.service.evaluate(facts.SYMBOL, policy())).action == "buy"
    assert env.fees.await_count == 3


async def test_unexpected_fee_programming_error_is_not_hidden(signal_service):
    signal_service.fees.side_effect = RuntimeError("fixture programming error")
    with pytest.raises(RuntimeError, match="programming error"):
        await signal_service.service.evaluate(facts.SYMBOL, policy())


async def test_stale_live_book_returns_market_unavailable_without_a_proposal(signal_service):
    signal_service.market.book_snapshot.side_effect = StaleOrderBookError("fixture stale book")
    result = await signal_service.service.evaluate(facts.SYMBOL, policy())
    assert result.action == "no_trade" and result.reason_codes == ["market_unavailable"]
    assert result.proposed_trade is None
    signal_service.market.trades.assert_not_called()


def test_scalp_entry_is_ioc_bound_to_original_signal_and_exact_deadline_without_llm_identity():
    evaluation = evaluate_scalp(**facts.inputs())
    request = scalping.scalp_entry_request("scalp-signal-fixture", evaluation, policy())
    assert request.symbol == facts.SYMBOL
    assert request.side == OrderSide.BUY and request.order_type == OrderType.LIMIT
    assert request.time_in_force == TimeInForce.IOC
    assert request.qty == evaluation.proposed_trade.base_quantity
    assert request.price == evaluation.proposed_trade.entry_price
    guard = request.admission_guard
    assert guard.source == "scalp_v1" and guard.signal_id == "scalp-signal-fixture"
    assert guard.llm_run_id is None
    assert guard.valid_until == evaluation.valid_until == facts.NOW + timedelta(seconds=10)
    assert guard.max_market_age_seconds == 3
    assert guard.stop_loss == evaluation.proposed_trade.stop_loss
    assert guard.take_profit == evaluation.proposed_trade.take_profit


def test_shadow_and_no_trade_cannot_create_an_entry_request():
    evaluation = evaluate_scalp(**facts.inputs())
    with pytest.raises(ValueError, match="DEMO scalp BUY"):
        scalping.scalp_entry_request("shadow-fixture", evaluation, policy("scalp_shadow"))
    rejected = evaluate_scalp(**facts.inputs(trades=[]))
    with pytest.raises(ValueError, match="DEMO scalp BUY"):
        scalping.scalp_entry_request("rejected-fixture", rejected, policy())


def with_fact_timeout(env, seconds):
    return scalping.ScalpSignalService(
        env.market,
        env.gateway,
        env.instruments,
        env.fees,
        utc_now=lambda: env.clock[0],
        history_utc_now=lambda: env.clock[0],
        fact_timeout_seconds=seconds,
    )


@pytest.mark.parametrize("seconds", [0, -1, float("nan"), float("inf"), 10.01, True, "3"])
def test_fact_fetch_timeout_is_positive_finite_and_bounded(signal_service, seconds):
    with pytest.raises(ValueError, match="Fact fetch timeout"):
        with_fact_timeout(signal_service, seconds)


@pytest.mark.parametrize("failure", [InfrastructureError, OSError])
async def test_history_transient_failure_can_recover_in_the_same_minute(signal_service, failure):
    env = signal_service
    env.gateway.candles.side_effect = [failure("private-history-fixture"), facts.candles()]
    rejected = await env.service.evaluate(facts.SYMBOL, policy())
    assert rejected.action == "no_trade" and rejected.proposed_trade is None
    assert rejected.reason_codes == ["scalp_history_unavailable"]
    assert "private-history-fixture" not in rejected.model_dump_json()
    env.fees.assert_not_awaited()
    env.instruments.get.assert_not_awaited()
    env.market.book_snapshot.assert_not_called()
    recovered = await env.service.evaluate(facts.SYMBOL, policy())
    assert recovered.action == "buy"
    assert env.gateway.candles.await_count == 2


async def test_failed_history_refresh_does_not_fall_back_to_still_recent_cached_bars(
    signal_service,
):
    env = signal_service
    await env.service.evaluate(facts.SYMBOL, policy())
    # The previous bucket's latest close is only 60s old, but a failed refresh is not success.
    env.clock[0] += timedelta(seconds=45)
    env.gateway.candles.side_effect = InfrastructureError("history temporarily unavailable")
    result = await env.service.evaluate(facts.SYMBOL, policy())
    assert result.action == "no_trade" and result.reason_codes == ["scalp_history_unavailable"]
    assert env.gateway.candles.await_count == 2
    assert env.market.book_snapshot.call_count == 1


@pytest.mark.parametrize("getter", ["history", "fee", "instrument"])
async def test_blocked_fact_get_is_cancelled_without_buy_or_caching_an_incomplete_response(
    signal_service, getter
):
    env = signal_service
    service = with_fact_timeout(env, 0.01)
    cancelled = asyncio.Event()

    async def blocked(*args):
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()

    target = {"history": env.gateway.candles, "fee": env.fees, "instrument": env.instruments.get}[
        getter
    ]
    target.side_effect = blocked
    rejected = await asyncio.wait_for(service.evaluate(facts.SYMBOL, policy()), timeout=0.5)
    assert cancelled.is_set()
    assert rejected.action == "no_trade" and rejected.proposed_trade is None
    assert rejected.reason_codes == ["scalp_facts_timeout"]
    env.market.book_snapshot.assert_not_called()
    if getter == "history":
        env.fees.assert_not_awaited()
        env.instruments.get.assert_not_awaited()
    target.side_effect = None
    target.return_value = {
        "history": facts.candles(),
        "fee": fee(),
        "instrument": facts.instrument(),
    }[getter]
    recovered = await service.evaluate(facts.SYMBOL, policy())
    assert recovered.action == "buy"
    assert target.await_count == 2  # The cancelled result was never accepted as a cache entry.


async def test_all_awaited_facts_share_one_total_deadline(signal_service):
    env = signal_service
    service = with_fact_timeout(env, 0.03)

    async def history(*args):
        await asyncio.sleep(0.02)
        return facts.candles()

    async def fees(symbol):
        await asyncio.sleep(0.02)
        return fee()

    env.gateway.candles.side_effect = history
    env.fees.side_effect = fees
    rejected = await asyncio.wait_for(service.evaluate(facts.SYMBOL, policy()), timeout=0.5)
    assert rejected.action == "no_trade" and rejected.reason_codes == ["scalp_facts_timeout"]
    env.market.book_snapshot.assert_not_called()


@pytest.mark.parametrize("failure", [InfrastructureError, OSError])
async def test_instrument_transient_failure_skips_the_poll_and_then_recovers(
    signal_service, failure
):
    env = signal_service
    env.instruments.get.side_effect = [failure("private-instrument-fixture"), facts.instrument()]
    rejected = await env.service.evaluate(facts.SYMBOL, policy())
    assert rejected.action == "no_trade" and rejected.proposed_trade is None
    assert rejected.reason_codes == ["scalp_instrument_unavailable"]
    assert "private-instrument-fixture" not in rejected.model_dump_json()
    env.market.book_snapshot.assert_not_called()
    assert (await env.service.evaluate(facts.SYMBOL, policy())).action == "buy"
    assert env.instruments.get.await_count == 2
    assert env.gateway.candles.await_count == env.fees.await_count == 1


@pytest.mark.parametrize("getter", ["history", "fee", "instrument"])
async def test_native_getter_timeout_has_the_timeout_reason_instead_of_oserror_reason(
    signal_service, getter
):
    env = signal_service
    target = {"history": env.gateway.candles, "fee": env.fees, "instrument": env.instruments.get}[
        getter
    ]
    target.side_effect = TimeoutError("private-timeout-fixture")
    rejected = await env.service.evaluate(facts.SYMBOL, policy())
    assert rejected.action == "no_trade" and rejected.reason_codes == ["scalp_facts_timeout"]
    assert "private-timeout-fixture" not in rejected.model_dump_json()


@pytest.mark.parametrize("getter", ["history", "instrument"])
async def test_fact_fetch_programming_errors_still_propagate(signal_service, getter):
    env = signal_service
    target = {"history": env.gateway.candles, "instrument": env.instruments.get}[getter]
    target.side_effect = RuntimeError("fixture programming error")
    with pytest.raises(RuntimeError, match="programming error"):
        await env.service.evaluate(facts.SYMBOL, policy())


def with_history_clock(env, history_clock):
    return scalping.ScalpSignalService(
        env.market,
        env.gateway,
        env.instruments,
        env.fees,
        utc_now=lambda: env.clock[0],
        history_utc_now=history_clock,
    )


def test_history_clock_is_required_without_an_implicit_host_fallback(signal_service):
    env = signal_service
    with pytest.raises(TypeError, match="history_utc_now"):
        scalping.ScalpSignalService(
            env.market,
            env.gateway,
            env.instruments,
            env.fees,
            utc_now=lambda: env.clock[0],
        )


async def test_exchange_minute_boundary_rejects_unfinished_bar_and_refreshes_within_host_minute(
    signal_service,
):
    env = signal_service
    host = facts.NOW.replace(second=1)
    env.clock[0] = host
    exchange = [host - timedelta(seconds=3)]  # host12:00:01, exchange11:59:58
    service = with_history_clock(env, lambda: exchange[0])
    history = facts.candles()
    older = history[0].model_copy(update={"open_time": history[0].open_time - timedelta(minutes=1)})
    env.gateway.candles.side_effect = None
    env.gateway.candles.return_value = [
        bar.model_copy(update={"is_closed": False}) for bar in [older, *history]
    ]
    first = await service.evaluate(facts.SYMBOL, policy())
    assert first.action == "no_trade" and "scalp_no_signal" in first.reason_codes
    assert first.features["candle_count"] == 30
    assert (
        first.features["signal_bar_open_time"]
        == (host.replace(second=0) - timedelta(minutes=2)).isoformat()
    )
    first_end = int(exchange[0].replace(second=0).timestamp() * 1000)
    assert env.gateway.candles.call_args.args[-1] == first_end
    # The exchange, rather than the unchanged host minute, advances the history cache key.
    exchange[0] = host.replace(second=0)
    second = await service.evaluate(facts.SYMBOL, policy())
    assert second.action == "buy" and second.strategy == "impulse"
    assert second.features["signal_bar_open_time"] == history[-1].open_time.isoformat()
    assert second.features["signal_bar_closed_at"] == exchange[0].isoformat()
    assert second.as_of == host and second.valid_until == host + timedelta(seconds=10)
    assert env.gateway.candles.await_count == 2
    assert env.gateway.candles.call_args.args[-1] == int(exchange[0].timestamp() * 1000)
    assert env.fees.await_count == 1


@pytest.mark.parametrize("failure", [InfrastructureError, OSError])
async def test_unavailable_verified_clock_blocks_every_get_and_can_recover(signal_service, failure):
    env = signal_service
    history_clock = Mock(side_effect=failure("private-clock-fixture"))
    service = with_history_clock(env, history_clock)
    rejected = await service.evaluate(facts.SYMBOL, policy())
    assert rejected.action == "no_trade" and rejected.proposed_trade is None
    assert rejected.reason_codes == ["scalp_exchange_clock_unavailable"]
    assert "private-clock-fixture" not in rejected.model_dump_json()
    env.gateway.candles.assert_not_awaited()
    env.fees.assert_not_awaited()
    env.instruments.get.assert_not_awaited()
    env.market.book_snapshot.assert_not_called()
    history_clock.side_effect = None
    history_clock.return_value = facts.NOW
    assert (await service.evaluate(facts.SYMBOL, policy())).action == "buy"
    assert env.gateway.candles.await_count == 1


async def test_verified_clock_is_checked_even_when_history_and_fees_are_cached(signal_service):
    env = signal_service
    history_clock = Mock(return_value=facts.NOW)
    service = with_history_clock(env, history_clock)
    assert (await service.evaluate(facts.SYMBOL, policy())).action == "buy"
    history_clock.side_effect = InfrastructureError("verification expired")
    rejected = await service.evaluate(facts.SYMBOL, policy())
    assert rejected.action == "no_trade" and rejected.reason_codes == [
        "scalp_exchange_clock_unavailable"
    ]
    assert history_clock.call_count == 2
    assert env.gateway.candles.await_count == env.fees.await_count == 1
    assert env.market.book_snapshot.call_count == 1


async def test_history_clock_programming_error_is_not_hidden(signal_service):
    service = with_history_clock(signal_service, Mock(side_effect=RuntimeError("clock fault")))
    with pytest.raises(RuntimeError, match="clock fault"):
        await service.evaluate(facts.SYMBOL, policy())


@pytest.mark.parametrize("invalid", [None, "2030-01-20T12:00:00Z", facts.NOW.replace(tzinfo=None)])
async def test_invalid_verified_clock_timestamp_is_a_programming_fault(signal_service, invalid):
    env = signal_service
    service = with_history_clock(env, lambda: invalid)
    with pytest.raises(ValueError, match="timezone-aware datetime"):
        await service.evaluate(facts.SYMBOL, policy())
    env.gateway.candles.assert_not_awaited()
