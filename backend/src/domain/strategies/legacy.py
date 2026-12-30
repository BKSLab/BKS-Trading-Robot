"""Expose the existing impulse and rebound evaluator through the strategy contract."""

from datetime import timedelta
from decimal import Decimal
from math import isfinite

from src.core.scalping_settings import ScalpSettings
from src.domain.scalping import ScalpEvaluation, evaluate_scalp
from src.domain.strategies.contracts import (
    FeatureValue,
    LegacyStrategyId,
    StrategyContext,
    StrategyEvaluation,
    StrategyStatus,
)

LEGACY_VERSION = "scalp_v1"
_HISTORY_BARS = 60
_MINUTE = timedelta(minutes=1)
_INVALID_CANDLES = frozenset(
    {
        "scalp_candle_scope_invalid",
        "scalp_candle_not_closed",
        "scalp_candle_future",
        "scalp_candle_alignment_invalid",
        "scalp_candle_gap",
        "scalp_candle_values_invalid",
    }
)


def _features(evaluation: ScalpEvaluation) -> dict[str, FeatureValue]:
    """Keep the old scalar diagnostics, including nested predicates and thresholds."""
    result: dict[str, FeatureValue] = {}
    for key, value in evaluation.features.items():
        fields = (
            [(f"{key}.{name}", leaf) for name, leaf in value.items()]
            if isinstance(value, dict)
            else [(key, value)]
        )
        for field, leaf in fields:
            if (
                leaf is None
                or isinstance(leaf, str | int)
                or (isinstance(leaf, Decimal) and leaf.is_finite())
            ):
                result[field] = leaf
            elif isinstance(leaf, float) and isfinite(leaf):
                result[field] = Decimal(str(leaf))
    return result


def project_legacy(
    evaluation: ScalpEvaluation, symbol: str, strategy_id: LegacyStrategyId
) -> StrategyEvaluation:
    """Project one legacy result without re-running signal or execution logic."""
    features = _features(evaluation)
    reasons = tuple(evaluation.reason_codes)
    selected = evaluation.strategy == strategy_id
    pattern = selected or features.get(strategy_id) is True
    proposal = None
    if selected and evaluation.action == "buy":
        status = StrategyStatus.READY
        proposal = evaluation.proposed_trade
    elif evaluation.strategy is not None and (not pattern or evaluation.action == "buy"):
        status = StrategyStatus.NOT_APPLICABLE
        reasons += ("scalp_strategy_not_selected",)
    elif "scalp_signal_expired" in reasons:
        status = StrategyStatus.EXPIRED
    elif _INVALID_CANDLES.intersection(reasons):
        status = StrategyStatus.REJECTED
    elif (
        "scalp_candle_history_insufficient" in reasons
        or "scalp_volume_baseline_unavailable" in reasons
    ):
        status = StrategyStatus.WARMUP
    elif "scalp_no_signal" in reasons and not pattern:
        status = StrategyStatus.NOT_APPLICABLE
    else:
        status = StrategyStatus.REJECTED

    signal_bar = features.get("signal_bar_open_time")
    setup_id = (
        f"{symbol}:{strategy_id}:{signal_bar}" if pattern and isinstance(signal_bar, str) else None
    )
    if proposal is not None:
        features.update(
            proposal_quote_notional=proposal.quote_notional,
            proposal_base_quantity=proposal.base_quantity,
        )
    return StrategyEvaluation(
        strategy_id=strategy_id,
        version=LEGACY_VERSION,
        symbol=symbol,
        evaluated_at=evaluation.as_of,
        status=status,
        reason_codes=reasons,
        features=features,
        setup_id=setup_id,
        proposed_entry=None if proposal is None else proposal.entry_price,
        proposed_stop=None if proposal is None else proposal.stop_loss,
        proposed_target=None if proposal is None else proposal.take_profit,
        expires_at=evaluation.valid_until,
    )


def evaluate_legacy(
    context: StrategyContext, policy: ScalpSettings, strategy_id: LegacyStrategyId
) -> StrategyEvaluation:
    """Evaluate a single legacy strategy with its original market and cost checks."""
    book, instrument = context.book, context.instrument
    maker_fee, taker_fee, notional = context.maker_fee, context.taker_fee, context.notional
    if (
        book is None
        or instrument is None
        or maker_fee is None
        or taker_fee is None
        or notional is None
    ):
        reasons = []
        if book is None:
            reasons.append("market_unavailable")
        if instrument is None:
            reasons.append("scalp_instrument_unavailable")
        if maker_fee is None or taker_fee is None:
            reasons.append("scalp_fee_unavailable")
        if notional is None:
            reasons.append("scalp_notional_unavailable")
        return StrategyEvaluation(
            strategy_id=strategy_id,
            version=LEGACY_VERSION,
            symbol=context.symbol,
            evaluated_at=context.as_of,
            status=StrategyStatus.REJECTED,
            reason_codes=tuple(reasons),
        )

    # An in-progress minute can accompany the closed history. Older unconfirmed
    # bars and future rows marked closed are still rejected by legacy validation.
    candles = sorted(
        (
            bar
            for bar in context.candles_1m
            if bar.is_closed or bar.open_time + _MINUTE <= context.as_of
        ),
        key=lambda bar: bar.open_time,
    )[-_HISTORY_BARS:]
    evaluation = evaluate_scalp(
        symbol=context.symbol,
        candles=candles,
        book=book,
        trades=context.trades if context.legacy_trades is None else context.legacy_trades,
        instrument=instrument,
        maker_fee=maker_fee,
        taker_fee=taker_fee,
        now=context.as_of,
        notional=notional,
        settings=policy,
        flow_continuity=(
            context.trade_continuous
            if context.legacy_trades is None
            else context.legacy_trade_continuous
        ),
        preferred_strategy=strategy_id,
    )
    return project_legacy(evaluation, context.symbol, strategy_id)
