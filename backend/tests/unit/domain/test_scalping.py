"""Numerical hypotheses, chronology and exact fee/precision admission, without I/O."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal, localcontext

import pytest
from pydantic import ValidationError
from src.core.scalping_settings import ScalpSettings
from src.domain.market.models import (
    BookLevel,
    Candle,
    Instrument,
    InstrumentStatus,
    OrderBook,
    PublicTrade,
)
from src.domain.scalp_replay import ScalpReplayInputs
from src.domain.scalping import ScalpEvaluation, ScalpProposal, evaluate_scalp
from src.domain.trading.enums import OrderSide

NOW = datetime(2030, 1, 20, 12, 0, 15, tzinfo=UTC)
SYMBOL = "ETHUSDT"


def candles():
    start = NOW.replace(second=0) - timedelta(minutes=30)
    result = [
        Candle(
            symbol=SYMBOL,
            interval="1",
            open_time=start + timedelta(minutes=index),
            open="100",
            high="100.02",
            low="99.98",
            close="100",
            volume="100",
            is_closed=True,
        )
        for index in range(30)
    ]
    result[-1] = result[-1].model_copy(
        update={
            "open": Decimal("100"),
            "high": Decimal("100.21"),
            "low": Decimal("99.99"),
            "close": Decimal("100.20"),
            "volume": Decimal(150),
        }
    )
    return result


def book(now=NOW, ask=Decimal("100.20"), quantity=Decimal(20)):
    return OrderBook(
        symbol=SYMBOL,
        bids=[
            BookLevel(price=ask - Decimal("0.01") * (index + 1), qty=quantity) for index in range(5)
        ],
        asks=[BookLevel(price=ask + Decimal("0.01") * index, qty=quantity) for index in range(5)],
        exchange_time=now - timedelta(milliseconds=100),
        received_at=now,
    )


def trades(now=NOW):
    return [
        PublicTrade(
            trade_id=str(index),
            symbol=SYMBOL,
            price="100",
            qty="1",
            side=OrderSide.BUY if index in {1, 2, 3} else OrderSide.SELL,
            exchange_time=now - timedelta(seconds=age),
            observed_at=now - timedelta(seconds=age, milliseconds=-50),
        )
        for index, age in enumerate([31, 25, 20, 15, 10, 1])
    ]


def instrument(**changes):
    return Instrument(
        symbol=SYMBOL,
        base_coin="ETH",
        quote_coin="USDT",
        tick_size="0.01",
        min_order_qty="0.00001",
        min_order_amt="5",
        base_precision=5,
        quote_precision=8,
        status=InstrumentStatus.TRADING,
    ).model_copy(update=changes)


def inputs(**changes):
    return dict(
        {
            "symbol": SYMBOL,
            "candles": candles(),
            "book": book(),
            "trades": trades(),
            "instrument": instrument(),
            "maker_fee": Decimal("0.001"),
            "taker_fee": Decimal("0.001"),
            "now": NOW,
            "notional": Decimal(8),
            "settings": ScalpSettings(_env_file=None),
        },
        **changes,
    )


def evaluate(**changes):
    return evaluate_scalp(**inputs(**changes))


def test_impulse_uses_closed_breakout_prior_volume_and_wilder_atr_without_mutation():
    history = candles()
    frozen = [bar.model_dump() for bar in history]
    result = evaluate(candles=list(reversed(history)))
    assert result.action == "buy" and result.strategy == "impulse"
    assert result.reason_codes == []
    assert result.features["impulse"] is True and result.features["rebound"] is False
    assert result.features["candle_predicates"] == {
        "green": True,
        "impulse_breakout_previous5_high": True,
        "impulse_above_ema20": True,
        "impulse_volume_threshold": True,
        "rebound_prior_decline": False,
        "rebound_breakout_previous_high": True,
        "rebound_volume_threshold": True,
    }
    assert result.features["candle_thresholds"]["impulse_volume_multiple"] == Decimal("1.5")
    assert result.features["prior20_volume_mean"] == 100
    assert result.features["volume_multiple"] == Decimal("1.5")
    assert result.features["signal_bar_open"] == history[-1].open
    assert result.features["signal_bar_high"] == history[-1].high
    assert result.features["signal_bar_low"] == history[-1].low
    assert result.features["signal_bar_close"] == history[-1].close
    assert result.features["previous5_high"] == Decimal("100.02")
    assert "impulse_breakout_bars" not in result.features
    assert "impulse_breakout_high" not in result.features
    with localcontext() as context:
        context.prec = 80
        assert result.features["atr14"] == (Decimal("0.04") * 13 + Decimal("0.22")) / 14
        assert result.features["ema20"] == 100 + Decimal(2) / 21 * Decimal("0.2")
        assert result.features["signal_body_ratio"] == Decimal("0.20") / Decimal("0.22")
        assert result.features["signal_close_location"] == Decimal("0.21") / Decimal("0.22")
    assert result.features["flow_buy_ratio"] == Decimal("0.6")
    assert result.features["signal_bar_open_time"] == history[-1].open_time.isoformat()
    assert result.features["signal_bar_closed_at"] == NOW.replace(second=0).isoformat()
    assert result.valid_until == NOW + timedelta(seconds=10)
    assert [bar.model_dump() for bar in history] == frozen


def test_missing_candle_history_keeps_predicates_unknown():
    result = evaluate(candles=[])
    assert result.action == "no_trade" and result.proposed_trade is None
    assert "scalp_candle_history_insufficient" in result.reason_codes
    assert set(result.features["candle_predicates"].values()) == {None}
    assert result.features["funnel_v1"]["data_available"] is False


def test_three_bar_impulse_uses_the_prior_closed_window_and_retains_legacy_high():
    history = candles()
    history[-5] = history[-5].model_copy(update={"high": Decimal("100.25")})
    baseline = evaluate(candles=history)
    settings = ScalpSettings(_env_file=None, impulse_breakout_bars=3)
    result = evaluate(candles=history, settings=settings)
    assert baseline.action == "no_trade" and "scalp_no_signal" in baseline.reason_codes
    assert result.action == "buy" and result.strategy == "impulse"
    assert result.features["impulse_breakout_bars"] == 3
    assert result.features["impulse_breakout_high"] == Decimal("100.02")
    assert (
        result.features["previous5_high"]
        == baseline.features["previous5_high"]
        == Decimal("100.25")
    )
    assert result.features["candle_predicates"]["impulse_breakout_previous_window_high"] is True
    assert result.features["candle_predicates"]["impulse_breakout_previous5_high"] is False
    assert result.features["rebound"] == baseline.features["rebound"]
    for key in ("atr14", "prior5_change_bps", "volume_multiple"):
        assert result.features[key] == baseline.features[key]

    history[-4] = history[-4].model_copy(update={"high": history[-1].close})
    equality = evaluate(candles=history, settings=settings)
    assert equality.action == "no_trade"
    assert equality.features["candle_predicates"]["impulse_breakout_previous_window_high"] is False


def test_custom_breakout_with_no_history_reports_only_the_configured_window():
    settings = ScalpSettings(_env_file=None, impulse_breakout_bars=3)
    result = evaluate(candles=[], settings=settings)
    assert result.action == "no_trade" and result.proposed_trade is None
    assert result.features["impulse_breakout_bars"] == 3
    assert result.features["impulse_breakout_high"] is None
    assert set(result.features["candle_predicates"].values()) == {None}


def test_legacy_replay_uses_five_bars_even_with_a_shorter_process_setting(monkeypatch):
    history = candles()
    history[-5] = history[-5].model_copy(update={"high": Decimal("100.25")})
    baseline = ScalpSettings(_env_file=None, impulse_breakout_bars=5)
    expected = evaluate(candles=history, settings=baseline).model_dump_json()
    replay_values = inputs(candles=history)
    del replay_values["settings"]
    legacy = baseline.model_dump(mode="json")
    del legacy["impulse_breakout_bars"]
    replay = ScalpReplayInputs(
        **replay_values, scalp=legacy, verified_history_cutoff=NOW.replace(second=0)
    )
    monkeypatch.setenv("SCALP_IMPULSE_BREAKOUT_BARS", "3")
    assert replay.evaluate().model_dump_json() == expected
    assert replay.evaluate(impulse_breakout_bars=5).model_dump_json() == expected
    alternative = replay.evaluate(impulse_breakout_bars=3)
    assert alternative.action == "buy"
    recorded_three = replay.model_copy(update={"scalp": {**legacy, "impulse_breakout_bars": 3}})
    assert recorded_three.evaluate().model_dump_json() == alternative.model_dump_json()
    assert "impulse_breakout_bars" not in replay.scalp
    del legacy["ttl_seconds"]
    incomplete = replay.model_copy(update={"scalp": legacy})
    with pytest.raises(ValueError, match="requires all settings"):
        incomplete.evaluate()


@pytest.mark.parametrize("bars", [1, 6])
def test_impulse_breakout_window_stays_within_the_supported_history(bars):
    with pytest.raises(ValidationError):
        ScalpSettings(_env_file=None, impulse_breakout_bars=bars)


def test_zero_range_signal_candle_records_unknown_shape_without_division_error():
    history = candles()
    history[-1] = history[-1].model_copy(
        update=dict.fromkeys(("open", "high", "low", "close"), Decimal("100.20"))
    )
    result = evaluate(candles=history)
    assert result.action == "no_trade" and "scalp_no_signal" in result.reason_codes
    assert result.features["signal_body_ratio"] is None
    assert result.features["signal_close_location"] is None
    assert result.features["signal_bar_close"] == Decimal("100.20")


def test_rebound_is_prior_five_close_to_close_decline_and_current_reversal():
    history = candles()
    for index, close in zip(
        range(24, 29), map(Decimal, ("99.9", "99.8", "99.7", "99.6", "99.5")), strict=True
    ):
        opening = Decimal("99.6") if index == 24 else history[index - 1].close
        history[index] = history[index].model_copy(
            update={
                "open": opening,
                "close": close,
                "high": max(opening, close) + Decimal("0.01"),
                "low": min(opening, close) - Decimal("0.01"),
            }
        )
    history[-1] = history[-1].model_copy(
        update={
            "open": Decimal("99.5"),
            "high": Decimal("99.71"),
            "low": Decimal("99.49"),
            "close": Decimal("99.7"),
            "volume": Decimal(120),
        }
    )
    result = evaluate(candles=history, book=book(ask=Decimal("99.7")))
    assert result.action == "buy" and result.strategy == "rebound"
    assert result.features["prior5_change_bps"] == -50
    assert result.features["rebound"] is True and result.features["impulse"] is False
    # The first prior bar's open would give only a 10bp decline and is not the agreed reference.
    assert history[-2].close / history[-6].open - 1 > Decimal("-0.003")


@pytest.mark.parametrize("kind", ["short", "gap", "future", "unclosed", "scope", "ohlc"])
def test_invalid_candle_history_fails_closed_with_other_diagnostics(kind):
    history = candles()
    expected = {
        "short": "scalp_candle_history_insufficient",
        "gap": "scalp_candle_gap",
        "future": "scalp_candle_future",
        "unclosed": "scalp_candle_not_closed",
        "scope": "scalp_candle_scope_invalid",
        "ohlc": "scalp_candle_values_invalid",
    }[kind]
    if kind == "short":
        history.pop(0)
    elif kind == "gap":
        history.insert(
            0,
            history[0].model_copy(
                update={"open_time": history[0].open_time - timedelta(minutes=1)}
            ),
        )
        history.pop(10)
    elif kind == "future":
        history.append(history[-1].model_copy(update={"open_time": NOW.replace(second=0)}))
    else:
        change = {
            "unclosed": {"is_closed": False},
            "scope": {"symbol": "BTCUSDT"},
            "ohlc": {"high": Decimal("99")},
        }[kind]
        history[-1] = history[-1].model_copy(update=change)
    result = evaluate(candles=history)
    assert result.action == "no_trade" and result.proposed_trade is None
    assert expected in result.reason_codes
    assert result.features["atr_bps"] is None
    assert result.features["flow_trade_count"] == 5
    assert result.features["spread_bps"] > 0


def test_candle_freshness_caps_signal_lifetime_but_book_age_does_not():
    now = NOW + timedelta(seconds=55)  # Latest close is 70s old, leaving only five seconds.
    result = evaluate(now=now, book=book(now), trades=trades(now))
    assert result.action == "buy"
    assert result.valid_until == now + timedelta(seconds=5)
    now += timedelta(seconds=6)
    result = evaluate(now=now, book=book(now), trades=trades(now))
    assert result.action == "no_trade"
    assert "scalp_candle_stale" in result.reason_codes


@pytest.mark.parametrize(
    ("field", "value", "reason"),
    [
        ("exchange_time", None, "scalp_book_source_time_missing"),
        ("exchange_time", NOW - timedelta(seconds=4), "scalp_book_stale"),
        ("received_at", NOW - timedelta(seconds=4), "scalp_book_stale"),
        ("exchange_time", NOW + timedelta(microseconds=1), "scalp_book_future"),
        ("received_at", NOW + timedelta(microseconds=1), "scalp_book_future"),
        ("symbol", "BTCUSDT", "scalp_book_scope_invalid"),
    ],
)
def test_book_requires_both_fresh_known_timestamps_and_scope(field, value, reason):
    result = evaluate(book=book().model_copy(update={field: value}))
    assert result.action == "no_trade" and reason in result.reason_codes
    assert result.features["impulse"] is True


@pytest.mark.parametrize("kind", ["crossed", "spread", "depth", "liquidity", "imbalance"])
def test_book_geometry_liquidity_and_pressure_are_independent_gates(kind):
    snapshot = book()
    if kind == "crossed":
        snapshot = snapshot.model_copy(
            update={
                "asks": [
                    level.model_copy(update={"price": level.price - Decimal("0.02")})
                    for level in snapshot.asks
                ]
            }
        )
    elif kind == "spread":
        snapshot = snapshot.model_copy(
            update={
                "bids": [
                    level.model_copy(update={"price": level.price - Decimal("0.05")})
                    for level in snapshot.bids
                ]
            }
        )
    elif kind == "depth":
        snapshot = snapshot.model_copy(update={"bids": snapshot.bids[:4]})
    elif kind == "liquidity":
        snapshot = book(quantity=Decimal("0.1"))
    else:
        snapshot = snapshot.model_copy(
            update={
                "bids": [level.model_copy(update={"qty": Decimal(10)}) for level in snapshot.bids]
            }
        )
    reason = {
        "crossed": "scalp_book_crossed",
        "spread": "scalp_spread_too_wide",
        "depth": "scalp_book_depth_insufficient",
        "liquidity": "scalp_book_liquidity_insufficient",
        "imbalance": "scalp_book_sell_pressure",
    }[kind]
    result = evaluate(book=snapshot)
    assert result.action == "no_trade" and reason in result.reason_codes


def test_missing_flow_returns_all_unavailable_flow_reasons():
    result = evaluate(trades=[])
    assert result.action == "no_trade"
    assert {
        "scalp_flow_window_incomplete",
        "scalp_flow_trades_insufficient",
        "scalp_flow_buy_pressure_insufficient",
    } <= set(result.reason_codes)
    assert result.features["flow_buy_ratio"] is None


def test_five_recent_trades_do_not_prove_coverage_of_the_full_window():
    result = evaluate(trades=trades()[1:])
    assert result.action == "no_trade"
    assert result.features["flow_trade_count"] == 5
    assert "scalp_flow_window_incomplete" in result.reason_codes


def test_flow_is_quote_notional_weighted_rather_than_a_buy_trade_count():
    tape = [
        trade.model_copy(
            update={"qty": Decimal("0.01") if trade.side == OrderSide.BUY else Decimal(1)}
        )
        for trade in trades()
    ]
    result = evaluate(trades=tape)
    assert result.action == "no_trade"
    assert result.features["flow_buy_ratio"] < Decimal("0.02")
    assert "scalp_flow_buy_pressure_insufficient" in result.reason_codes


@pytest.mark.parametrize("future_field", ["exchange_time", "observed_at"])
def test_future_trade_cannot_contribute_to_flow(future_field):
    tape = trades()
    tape.append(
        tape[1].model_copy(
            update={
                "trade_id": "future",
                "qty": Decimal(10000),
                future_field: NOW + timedelta(microseconds=1),
            }
        )
    )
    result = evaluate(trades=tape)
    assert result.action == "no_trade" and "scalp_flow_future" in result.reason_codes
    assert result.features["flow_buy_ratio"] == Decimal("0.6")


def test_duplicate_execution_cannot_inflate_flow():
    tape = trades()
    result = evaluate(trades=[*tape, tape[1]])
    assert result.action == "no_trade" and "scalp_flow_duplicate" in result.reason_codes
    assert result.features["flow_trade_count"] == 5


def test_high_atr_is_rejected_instead_of_silently_capping_risk():
    history = [
        bar.model_copy(update={"high": Decimal("100.3"), "low": Decimal("99.7")})
        for bar in candles()
    ]
    history[-1] = history[-1].model_copy(
        update={"close": Decimal("100.7"), "high": Decimal("100.8")}
    )
    result = evaluate(candles=history, book=book(ask=Decimal("100.7")))
    assert result.features["atr_bps"] > 40
    assert result.action == "no_trade" and "scalp_atr_too_high" in result.reason_codes


def test_fees_use_taker_both_ways_and_exact_base_fee_with_sell_precision():
    result = evaluate(maker_fee=Decimal("0.02"))
    proposal = result.proposed_trade
    assert result.action == "buy" and proposal is not None
    f = result.features
    assert f["buy_fee_base"] == proposal.base_quantity * Decimal("0.001")
    assert f["sellable_base_quantity"] % Decimal("0.00001") == 0
    assert Decimal(0) <= f["retained_dust_base"] < Decimal("0.00001")
    assert f["target_cash_quote"] == f["sellable_base_quantity"] * f["target_exit_price"] * Decimal(
        "0.999"
    )
    assert (
        f["target_nav_quote"]
        == f["unspent_quote"]
        + f["target_cash_quote"]
        + f["retained_dust_base"] * f["target_exit_price"]
    )
    with localcontext() as context:
        context.prec = 80
        assert f["net_target_bps"] == (f["target_nav_quote"] - 8) / f["entry_cost_quote"] * 10000
    assert evaluate(maker_fee=Decimal(0)).features["net_target_bps"] == f["net_target_bps"]


def test_retained_dust_is_an_asset_not_a_cash_loss():
    result = evaluate(instrument=instrument(base_precision=3))
    assert result.action == "buy"
    f = result.features
    assert f["target_cash_quote"] < 8
    assert f["retained_dust_base"] > 0
    assert f["target_nav_quote"] > 8
    assert f["net_target_bps"] >= 8


def test_real_taker_cost_can_reject_a_gross_target_that_looks_large_enough():
    result = evaluate(maker_fee=Decimal(0), taker_fee=Decimal("0.002"))
    assert result.action == "no_trade" and "scalp_net_target_insufficient" in result.reason_codes
    assert result.features["gross_target_bps"] >= 35
    assert result.features["net_target_bps"] < 8


@pytest.mark.parametrize(
    "fee", [Decimal("NaN"), Decimal("Infinity"), Decimal("-0.001"), Decimal(1)]
)
def test_invalid_fee_never_produces_an_order(fee):
    result = evaluate(taker_fee=fee)
    assert result.action == "no_trade" and "scalp_fee_rates_invalid" in result.reason_codes


@pytest.mark.parametrize("kind", ["quantity", "notional"])
def test_entry_minimum_is_not_enough_when_net_sell_at_stop_is_below_minimum(kind):
    accepted = evaluate()
    assert accepted.proposed_trade is not None
    changes = (
        {"min_order_qty": accepted.proposed_trade.base_quantity}
        if kind == "quantity"
        else {"min_order_amt": accepted.features["entry_cost_quote"] * Decimal("0.9995")}
    )
    result = evaluate(instrument=instrument(**changes))
    assert result.action == "no_trade"
    assert "scalp_exit_below_minimum" in result.reason_codes
    assert "scalp_entry_below_minimum" not in result.reason_codes


def test_tick_rounding_cannot_expand_target_or_stop_beyond_policy_geometry():
    result = evaluate(instrument=instrument(tick_size=Decimal(1)))
    assert result.action == "no_trade" and "scalp_price_geometry_invalid" in result.reason_codes
    accepted = evaluate()
    proposal = accepted.proposed_trade
    assert proposal is not None
    assert all(
        price % Decimal("0.01") == 0
        for price in (proposal.entry_price, proposal.stop_loss, proposal.take_profit)
    )
    assert proposal.entry_price == Decimal("100.22")
    assert proposal.base_quantity % Decimal("0.00001") == 0
    assert proposal.quote_notional <= 8


def test_output_is_frozen_strict_and_has_no_expected_profit_claim():
    result = evaluate()
    with pytest.raises(ValidationError):
        result.action = "no_trade"
    with pytest.raises(ValidationError):
        ScalpEvaluation(**(result.model_dump() | {"execution_allowed": True}))
    assert "expected_profit" not in result.features
    assert isinstance(result.model_dump(mode="json")["proposed_trade"]["entry_price"], str)
    with pytest.raises(ValidationError):
        ScalpProposal(
            quote_notional=8, entry_price=100, stop_loss=101, take_profit=102, base_quantity="0.08"
        )
