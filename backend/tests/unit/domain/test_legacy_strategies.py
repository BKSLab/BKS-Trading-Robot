"""Parity between the two legacy signals and the shared strategy contract."""

from datetime import timedelta
from decimal import Decimal

import pytest
from src.core.scalping_settings import ScalpSettings
from src.domain.market.models import Candle
from src.domain.scalping import ScalpEvaluation, evaluate_scalp
from src.domain.strategies.contracts import LegacyStrategyId, StrategyContext, StrategyStatus
from src.domain.strategies.legacy import evaluate_legacy, project_legacy
from tests.unit.domain import test_scalping as market


def _rebound_candles(*, both: bool = False) -> tuple[Candle, ...]:
    candles = market.candles()
    for index, close in zip(range(24, 29), ["99.9", "99.8", "99.7", "99.6", "99.5"], strict=True):
        opening = Decimal("99.6") if index == 24 else candles[index - 1].close
        end = Decimal(close)
        candles[index] = candles[index].model_copy(
            update={
                "open": opening,
                "close": end,
                "high": max(opening, end) + Decimal("0.01"),
                "low": min(opening, end) - Decimal("0.01"),
            }
        )
    close = Decimal("100.13" if both else "99.70")
    candles[-1] = candles[-1].model_copy(
        update={
            "open": Decimal("99.50"),
            "high": close + Decimal("0.01"),
            "low": Decimal("99.49"),
            "close": close,
            "volume": Decimal(150 if both else 120),
        }
    )
    return tuple(candles)


def _context(candles: tuple[Candle, ...]) -> StrategyContext:
    return StrategyContext(
        symbol=market.SYMBOL,
        as_of=market.NOW,
        candles_1m=candles,
        book=market.book(ask=candles[-1].close),
        trades=tuple(market.trades()),
        instrument=market.instrument(),
        maker_fee=Decimal("0.001"),
        taker_fee=Decimal("0.001"),
        notional=Decimal(8),
        book_continuous=True,
        trade_continuous=True,
    )


def _original(
    context: StrategyContext, policy: ScalpSettings, strategy_id: LegacyStrategyId
) -> ScalpEvaluation:
    return evaluate_scalp(
        **market.inputs(
            symbol=context.symbol,
            candles=context.candles_1m,
            book=context.book,
            trades=context.trades,
            instrument=context.instrument,
            maker_fee=context.maker_fee,
            taker_fee=context.taker_fee,
            now=context.as_of,
            notional=context.notional,
            settings=policy,
            flow_continuity=context.trade_continuous,
            preferred_strategy=strategy_id,
        )
    )


@pytest.mark.parametrize("strategy_id", ["impulse", "rebound"])
def test_common_evaluation_matches_original_buy(strategy_id: LegacyStrategyId) -> None:
    context = _context(tuple(market.candles()) if strategy_id == "impulse" else _rebound_candles())
    policy = ScalpSettings(_env_file=None)
    original = _original(context, policy, strategy_id)
    original_trade = original.proposed_trade
    result = evaluate_legacy(context, policy, strategy_id)

    assert original.action == "buy" and original_trade is not None
    assert result == project_legacy(original, context.symbol, strategy_id)
    assert result.status is StrategyStatus.READY
    assert result.version == "scalp_v1"
    assert result.reason_codes == tuple(original.reason_codes)
    assert result.expires_at == original.valid_until
    assert result.proposed_entry == original_trade.entry_price
    assert result.proposed_stop == original_trade.stop_loss
    assert result.proposed_target == original_trade.take_profit
    assert (
        result.setup_id
        == f"{context.symbol}:{strategy_id}:{context.candles_1m[-1].open_time.isoformat()}"
    )
    assert result.features["proposal_base_quantity"] == original_trade.base_quantity
    assert result.features["proposal_quote_notional"] == original_trade.quote_notional
    assert result.features["funnel_v1.cost_geometry"] is True
    assert result.features["candle_predicates.green"] is True


def test_selecting_a_strategy_cannot_relabel_the_other_buy() -> None:
    context = _context(tuple(market.candles()))
    policy = ScalpSettings(_env_file=None)
    result = evaluate_legacy(context, policy, "rebound")
    assert result.status is StrategyStatus.NOT_APPLICABLE
    assert result.reason_codes == ("scalp_strategy_not_selected",)
    assert result.setup_id is result.proposed_entry is None
    assert result.features["impulse"] is True and result.features["rebound"] is False


def test_requested_strategy_breaks_original_preference_tie() -> None:
    context = _context(_rebound_candles(both=True))
    policy = ScalpSettings(_env_file=None)
    impulse = evaluate_legacy(context, policy, "impulse")
    rebound = evaluate_legacy(context, policy, "rebound")
    assert impulse.status is rebound.status is StrategyStatus.READY
    assert impulse.features["rebound"] is rebound.features["impulse"] is True
    assert impulse.proposed_entry == rebound.proposed_entry
    assert impulse.setup_id != rebound.setup_id


@pytest.mark.parametrize("defect", ["tape", "cost", "time"])
def test_legacy_rejection_reasons_and_signal_age_are_preserved(defect: str) -> None:
    context = _context(tuple(market.candles()))
    policy = ScalpSettings(_env_file=None)
    expected_reason = "scalp_flow_continuity_unavailable"
    if defect == "tape":
        context = context.model_copy(update={"trade_continuous": False})
    elif defect == "cost":
        expected_reason = "scalp_net_target_insufficient"
        context = context.model_copy(update={"taker_fee": Decimal("0.002")})
    else:
        expected_reason = "scalp_signal_expired"
        context = context.model_copy(update={"as_of": context.as_of + timedelta(seconds=90)})
    original = _original(context, policy, "impulse")
    result = evaluate_legacy(context, policy, "impulse")
    assert expected_reason in result.reason_codes
    assert result.reason_codes == tuple(original.reason_codes)
    assert result.status is (
        StrategyStatus.EXPIRED if defect == "time" else StrategyStatus.REJECTED
    )
    assert result.expires_at == original.valid_until
    assert result.setup_id and result.proposed_entry is None


def test_legacy_caps_history_at_sixty_and_accepts_a_separate_in_progress_minute() -> None:
    candles = tuple(market.candles())
    older = tuple(
        candles[0].model_copy(
            update={
                "open_time": candles[0].open_time - timedelta(minutes=offset),
            }
        )
        for offset in range(35, 0, -1)
    )
    closed = (*older, *candles)
    provisional = candles[-1].model_copy(
        update={
            "open_time": candles[-1].open_time + timedelta(minutes=1),
            "is_closed": False,
        }
    )
    context = _context(candles).model_copy(
        update={
            "candles_1m": (provisional, *reversed(closed)),
        }
    )
    policy = ScalpSettings(_env_file=None)
    original_context = context.model_copy(update={"candles_1m": closed[-60:]})
    original = _original(original_context, policy, "impulse")
    result = evaluate_legacy(context, policy, "impulse")
    assert result.status is StrategyStatus.READY
    assert result.features["candle_count"] == 60
    assert result == project_legacy(original, context.symbol, "impulse")


def test_legacy_reports_warmup_and_missing_required_inputs() -> None:
    context = _context(tuple(market.candles()))
    policy = ScalpSettings(_env_file=None)
    short = context.model_copy(update={"candles_1m": context.candles_1m[-29:]})
    warmup = evaluate_legacy(short, policy, "impulse")
    assert warmup.status is StrategyStatus.WARMUP
    assert warmup.reason_codes == ("scalp_candle_history_insufficient",)
    missing = evaluate_legacy(
        context.model_copy(update={"instrument": None, "maker_fee": None}), policy, "impulse"
    )
    assert missing.status is StrategyStatus.REJECTED
    assert missing.version == "scalp_v1"
    assert missing.reason_codes == ("scalp_instrument_unavailable", "scalp_fee_unavailable")
