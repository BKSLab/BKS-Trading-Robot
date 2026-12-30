"""Evaluate one immutable market observation using the same rules in online and replay."""

from datetime import timedelta

from src.core.scalping_settings import ScalpSettings
from src.core.strategy_settings import StrategyResearchSettings
from src.core.strategy_settings import strategy_configuration_hash as strategy_configuration_hash
from src.domain.strategies.candles import CANDLE_IDS, evaluate_candles
from src.domain.strategies.contracts import (
    LEGACY_STRATEGY_IDS,
    StrategyContext,
    StrategyEvaluation,
    StrategyStatus,
    TradingStrategyId,
)
from src.domain.strategies.legacy import evaluate_legacy
from src.domain.strategies.orderbook_imbalance import evaluate_orderbook
from src.domain.strategies.quality import gate_ready


def evaluate_snapshot(
    context: StrategyContext,
    policy: StrategyResearchSettings,
    *,
    orderbook_only: bool,
    selected: tuple[TradingStrategyId, ...] = (),
    legacy_policy: ScalpSettings | None = None,
) -> tuple[StrategyEvaluation, ...]:
    """Journal every applicable strategy and apply shared cost and selection checks."""
    policy = policy.for_symbol(context.symbol)
    raw: tuple[StrategyEvaluation, ...]
    if orderbook_only:
        if "orderbook_imbalance" not in policy.active:
            return ()
        raw = (evaluate_orderbook(context, policy.orderbook),)
    else:
        raw = (
            evaluate_candles(context, policy.candle)
            if set(policy.active).intersection(CANDLE_IDS)
            else ()
        )
        if policy.observe_legacy and legacy_policy is not None:
            raw += tuple(
                evaluate_legacy(context, legacy_policy, key) for key in LEGACY_STRATEGY_IDS
            )

    outcomes = []
    for row in raw:
        legacy = row.strategy_id in LEGACY_STRATEGY_IDS
        if not legacy and row.strategy_id not in policy.active:
            continue
        accepted = (
            row
            if legacy
            else gate_ready(
                context,
                row,
                max_book_age=timedelta(
                    milliseconds=(
                        policy.orderbook.max_book_age_ms
                        if orderbook_only
                        else policy.max_book_age_ms
                    )
                ),
                max_spread_bps=policy.max_spread_bps,
                slippage_bps=policy.slippage_bps_per_side,
                min_net_bps=policy.min_net_bps,
            )
        )
        if (
            accepted.status is StrategyStatus.READY
            and not policy.shadow_all_pairs
            and row.strategy_id not in selected
        ):
            accepted = _reject(accepted, "NOT_SELECTED")
        outcomes.append(accepted)
    ready = {row.strategy_id for row in outcomes if row.status is StrategyStatus.READY}
    if "vwap_reversion" in ready and ready.intersection({"microtrend", "pullback"}):
        return tuple(
            _reject(row, "CONFLICTING_REGIME") if row.strategy_id in ready else row
            for row in outcomes
        )
    return tuple(outcomes)


def _reject(row: StrategyEvaluation, reason: str) -> StrategyEvaluation:
    return row.model_copy(
        update={
            "status": StrategyStatus.REJECTED,
            "reason_codes": (*row.reason_codes, reason),
        }
    )
