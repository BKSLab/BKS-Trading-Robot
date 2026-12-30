"""Reference indicators and deterministic five-strategy candle evaluations."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from pydantic import ValidationError
from src.domain.market.models import BookLevel, Candle, OrderBook, PublicTrade
from src.domain.strategies.candles import (
    CANDLE_IDS,
    CandleParameters,
    evaluate_candle,
    evaluate_candles,
)
from src.domain.strategies.contracts import StrategyContext, StrategyStatus
from src.domain.strategies.indicators import atr, ema, rolling_vwap, rsi, rvol
from src.domain.trading.enums import OrderSide

START = datetime(2026, 12, 31, 22, 38, tzinfo=UTC)
HIGHER_START = START.replace(minute=35)
PAIR = "ETHUSDT"
D = Decimal


def _bar(
    index: int,
    close: str | Decimal = "100",
    *,
    open_: str | None = None,
    high: str | None = None,
    low: str | None = None,
    volume: str = "1",
    interval: int = 1,
) -> Candle:
    price = D(close)
    return Candle(
        symbol=PAIR,
        interval=str(interval),
        open_time=(START if interval == 1 else HIGHER_START) + timedelta(minutes=index * interval),
        open=D(open_) if open_ is not None else price,
        high=D(high) if high is not None else price + D("0.20"),
        low=D(low) if low is not None else price - D("0.20"),
        close=price,
        volume=D(volume),
        turnover=price * D(volume),
        is_closed=True,
    )


def _context(
    candles: tuple[Candle, ...],
    *,
    higher: tuple[Candle, ...] = (),
    side: OrderSide | None = OrderSide.BUY,
    as_of: datetime | None = None,
) -> StrategyContext:
    now = as_of or candles[-1].open_time + timedelta(minutes=1)
    price = candles[-1].close
    book = OrderBook(
        symbol=PAIR,
        bids=[BookLevel(price=price - D("0.01"), qty=D(5))],
        asks=[BookLevel(price=price + D("0.01"), qty=D(5))],
        exchange_time=now,
        received_at=now,
    )
    trades = (
        ()
        if side is None
        else (
            PublicTrade(
                trade_id="example",
                symbol=PAIR,
                price=price,
                qty=D(5),
                side=side,
                exchange_time=now - timedelta(seconds=1),
                observed_at=now,
            ),
        )
    )
    return StrategyContext(
        symbol=PAIR,
        as_of=now,
        candles_1m=candles,
        candles_5m=higher,
        book=book,
        trades=trades,
        tick_size=D("0.01"),
        book_continuous=True,
        trade_continuous=True,
    )


def test_decimal_indicators_match_reference_values() -> None:
    assert ema((D(1), D(2), D(3), D(4)), 3) == (None, None, D(2), D(3))
    candles = (
        _bar(0, "10", high="11", low="9"),
        _bar(1, "12", high="13", low="11"),
        _bar(2, "13", high="14", low="10"),
    )
    assert atr(candles, 2) == (None, D("2.5"), D("3.25"))
    assert rsi((D(10), D(12), D(10), D(12)), 2) == (None, None, D(50), D(75))
    assert rsi((D(10), D(10), D(10)), 2)[-1] == D(50)
    assert rsi((D(10), D(11), D(12)), 2)[-1] == D(100)
    assert rsi((D(12), D(11), D(10)), 2)[-1] == D(0)
    assert rvol((D(1), D(3), D(6), D(9)), 2) == (None, None, D(3), D(2))
    assert rvol((D(0), D(0), D(4)), 2) == (None, None, None)


def test_vwap_uses_turnover_and_recovers_after_a_missing_value_leaves_the_window() -> None:
    candles = (
        _bar(0).model_copy(update={"turnover": None}),
        _bar(1, volume="2").model_copy(update={"turnover": D(190)}),
        _bar(2).model_copy(update={"turnover": D(125)}),
        _bar(3, volume="0").model_copy(update={"turnover": None}),
    )
    assert rolling_vwap(candles, 2) == (None, None, D(105), D(125))
    assert rolling_vwap((_bar(0, volume="0"), _bar(1, volume="0")), 2) == (None, None)
    assert rolling_vwap(()) == atr(()) == rsi(()) == rvol(()) == ema((), 9) == ()


@pytest.mark.parametrize(
    "updates",
    [
        {"ema_fast": 21},
        {"rolling_vwap_bars": 0},
        {"trade_window_seconds": 0},
        {"pullback_min_retracement_atr": D(2)},
        {"max_retest_wait_bars": 500},
    ],
)
def test_invalid_strategy_parameters_fail_validation(updates: dict[str, int | Decimal]) -> None:
    with pytest.raises(ValidationError):
        CandleParameters(**updates)


def _range_pre_breakout() -> tuple[Candle, ...]:
    return tuple(_bar(i) for i in range(80))


def _range_with_breakout() -> tuple[Candle, ...]:
    return (
        *_range_pre_breakout(),
        _bar(80, "100.60", open_="100.02", high="100.65", low="99.95", volume="2"),
    )


def _with_touch() -> tuple[Candle, ...]:
    return (*_range_with_breakout(), _bar(81, "100.34", high="100.40", low="100.18"))


def test_range_breakout_excludes_signal_candle_from_range_and_relative_volume() -> None:
    context = _context(_range_with_breakout())
    p = CandleParameters()
    result = evaluate_candle(context, p, "range_breakout")
    assert result.status is StrategyStatus.READY
    assert result.features["range_high"] == D("100.20")
    assert result.features["rvol"] == D(2)
    assert result.proposed_entry == D("100.61")
    assert result.expires_at == datetime(2027, 1, 1, 0, 0, tzinfo=UTC)
    assert tuple(item.strategy_id for item in evaluate_candles(context, p)) == CANDLE_IDS
    assert evaluate_candles(context, p) == evaluate_candles(context, p)


def test_range_breakout_blocks_reused_window_and_missing_tape() -> None:
    pattern = _range_with_breakout()
    p = CandleParameters()
    no_tape = evaluate_candle(_context(pattern, side=None), p, "range_breakout")
    assert no_tape.status is StrategyStatus.REJECTED
    assert "NO_TRADES" in no_tape.reason_codes
    later = (*pattern, _bar(81, "100.85", open_="100.4", high="100.9", low="100.25", volume="2"))
    repeated = evaluate_candle(_context(later), p, "range_breakout")
    assert repeated.status is StrategyStatus.REJECTED
    assert "REPEATED_RANGE_BREAKOUT" in repeated.reason_codes
    assert repeated.setup_id == no_tape.setup_id


def test_provisional_or_missing_candle_prevents_evaluation() -> None:
    p = CandleParameters()
    candles = _range_with_breakout()
    open_candle = candles[:-1] + (candles[-1].model_copy(update={"is_closed": False}),)
    result = evaluate_candles(_context(open_candle), p)
    assert all(item.reason_codes == ("CANDLE_NOT_CLOSED",) for item in result)
    assert all(item.status is StrategyStatus.REJECTED for item in result)
    no_previous_candle = candles[:-2] + candles[-1:]
    gap = evaluate_candle(_context(no_previous_candle), p, "range_breakout")
    assert gap.reason_codes == ("CANDLE_GAP_1M",)


def test_retest_has_ordered_transitions_and_one_stable_setup() -> None:
    after_confirm = (
        *_with_touch(),
        _bar(82, "100.50", high="100.55", low="100.25", open_="100.35"),
    )
    p = CandleParameters()
    states = [
        evaluate_candle(_context(candles), p, "breakout_retest")
        for candles in (_range_pre_breakout(), _range_with_breakout(), _with_touch(), after_confirm)
    ]
    assert [state.reason_codes[0] for state in states] == [
        "WAIT_BREAKOUT",
        "BREAKOUT_SEEN",
        "RETEST_TOUCHED",
        "RETEST_CONFIRMED",
    ]
    assert [state.status for state in states] == [
        StrategyStatus.NOT_APPLICABLE,
        StrategyStatus.CANDIDATE,
        StrategyStatus.CANDIDATE,
        StrategyStatus.READY,
    ]
    assert states[1].setup_id == states[2].setup_id == states[3].setup_id
    assert states[3].features["retest_started_at"] == "2027-01-01T00:00:00+00:00"
    assert evaluate_candle(_context(after_confirm), p, "breakout_retest") == states[3]


def test_retest_keeps_confirmation_window_after_missing_tape() -> None:
    p = CandleParameters()
    first = (*_with_touch(), _bar(82, "100.50", high="100.55", low="100.25", open_="100.35"))
    candidate = evaluate_candle(_context(first, side=None), p, "breakout_retest")
    later = (*first, _bar(83, "100.57", high="100.62", low="100.27", open_="100.28"))
    confirmed = evaluate_candle(_context(later), p, "breakout_retest")
    assert candidate.status is StrategyStatus.CANDIDATE
    assert "NO_TRADES" in candidate.reason_codes
    assert confirmed.status is StrategyStatus.READY
    assert candidate.setup_id == confirmed.setup_id


def test_retest_expires_both_waits_and_detects_invalidated_level() -> None:
    p = CandleParameters()
    untouched = _range_with_breakout() + tuple(
        _bar(i, "100.52", high="100.55", low="100.45") for i in range(81, 89)
    )
    unconfirmed = _with_touch() + tuple(
        _bar(i, "100.33", high="100.42", low="100.25") for i in range(82, 85)
    )
    broken = (*_range_with_breakout(), _bar(81, "99.95", low="99.82", high="100.44"))
    for candles in (untouched, unconfirmed):
        expired = evaluate_candle(_context(candles), p, "breakout_retest")
        assert expired.status is StrategyStatus.EXPIRED
        assert "RETEST_EXPIRED" in expired.reason_codes
    rejected = evaluate_candle(_context(broken), p, "breakout_retest")
    assert rejected.status is StrategyStatus.REJECTED
    assert "CLOSED_BELOW_BREAKOUT_LEVEL" in rejected.reason_codes


def test_microtrend_needs_recovery_but_absent_tape_is_soft_confirmation() -> None:
    history = tuple(
        _bar(i, price, high=str(price + D("0.08")), low=str(price - D("0.08")))
        for i in range(100)
        for price in (D(100) + D("0.01") * i,)
    )
    candles = (*history, _bar(100, "101.075", open_="101.00", high="101.10", low="100.98"))
    p = CandleParameters()
    ready = evaluate_candle(_context(candles, side=None), p, "microtrend")
    assert ready.status is StrategyStatus.READY
    assert "TRADE_CONFIRMATION_UNAVAILABLE" in ready.reason_codes
    rejected = evaluate_candle(_context(candles, side=OrderSide.SELL), p, "microtrend")
    assert rejected.status is StrategyStatus.REJECTED
    assert "SELL_PRESSURE" in rejected.reason_codes


def test_pullback_accepts_rvol_or_tape_after_multitimeframe_recovery() -> None:
    history = tuple(_bar(i, D(100) + D("0.02") * i) for i in range(100))
    correction = (
        _bar(100, "102.00", high="102.39", low="101.82"),
        _bar(101, "101.88", high="102.08", low="101.77"),
        _bar(102, "101.83", high="101.92", low="101.72"),
        _bar(103, "101.85", high="101.94", low="101.72"),
    )
    signal = _bar(104, "101.99", open_="101.86", high="102.09", low="101.84", volume="0.8")
    candles = history + correction + (signal,)
    higher = tuple(_bar(i, D(100) + D("0.04") * i, interval=5) for i in range(-80, 21))
    p = CandleParameters()
    tape = evaluate_candle(_context(candles, higher=higher), p, "pullback")
    assert tape.status is StrategyStatus.READY
    assert tape.features["rvol"] == D("0.8")
    stale = evaluate_candle(_context(candles, higher=higher[:-1]), p, "pullback")
    assert stale.reason_codes == ("STALE_5M_CANDLE",)
    absent = evaluate_candle(_context(candles, higher=higher, side=None), p, "pullback")
    assert "VOLUME_OR_TRADE_FLOW_NOT_CONFIRMED" in absent.reason_codes
    volume_only = candles[:-1] + (signal.model_copy(update={"volume": D(1)}),)
    assert (
        evaluate_candle(_context(volume_only, higher=higher, side=None), p, "pullback").status
        is StrategyStatus.READY
    )


def test_vwap_needs_oversold_recovery_with_room_above_entry() -> None:
    history = tuple(_bar(i) for i in range(240))
    drop = (
        _bar(240, "99.77", open_="100", high="100.10", low="99.67"),
        _bar(241, "99.54", open_="99.75", high="99.76", low="99.43"),
    )
    recovery = _bar(242, "99.78", open_="99.56", high="99.82", low="99.51")
    p = CandleParameters()
    no_recovery = evaluate_candle(_context(history + drop), p, "vwap_reversion")
    ready = evaluate_candle(_context(history + drop + (recovery,)), p, "vwap_reversion")
    assert no_recovery.status is StrategyStatus.REJECTED
    assert "RECOVERY_NOT_CONFIRMED" in no_recovery.reason_codes
    assert ready.status is StrategyStatus.READY
    assert ready.proposed_entry < ready.proposed_target < ready.features["rolling_vwap"]


def test_vwap_refuses_sustained_fall_even_when_far_below_vwap() -> None:
    candles = tuple(_bar(i, D(100) - D("0.03") * i) for i in range(245))
    result = evaluate_candle(_context(candles), CandleParameters(), "vwap_reversion")
    assert result.status is StrategyStatus.NOT_APPLICABLE
    assert result.reason_codes == ("NOT_NEUTRAL_REGIME",)
    assert result.features["dev_atr"] < D("-0.8")
