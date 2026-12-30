"""Bind individual strategies to their versioned parameters without runtime dependencies."""

from collections.abc import Callable
from dataclasses import dataclass
from functools import partial

from src.core.scalping_settings import ScalpSettings
from src.domain.strategies.candles import CANDLE_IDS, CandleParameters, evaluate_candle
from src.domain.strategies.contracts import (
    LEGACY_STRATEGY_IDS,
    StrategyContext,
    StrategyEvaluation,
    TradingStrategyId,
)
from src.domain.strategies.legacy import evaluate_legacy
from src.domain.strategies.orderbook_imbalance import OrderbookParameters, evaluate_orderbook


@dataclass(frozen=True)
class DeterministicStrategy:
    """One reusable strategy with a stable ID and a pure `evaluate` entry point."""

    strategy_id: TradingStrategyId
    version: str
    evaluate: Callable[[StrategyContext], StrategyEvaluation]


def build_registry(
    candle: CandleParameters,
    orderbook: OrderbookParameters,
    legacy: ScalpSettings,
) -> dict[TradingStrategyId, DeterministicStrategy]:
    """Build all eight strategies without attaching market, model, or execution clients."""
    result: dict[TradingStrategyId, DeterministicStrategy] = {
        name: DeterministicStrategy(
            name,
            "1.0",
            partial(
                evaluate_candle,
                parameters=candle,
                strategy_id=name,
            ),
        )
        for name in CANDLE_IDS
    }
    for name in LEGACY_STRATEGY_IDS:
        result[name] = DeterministicStrategy(
            name,
            "scalp_v1",
            partial(
                evaluate_legacy,
                policy=legacy,
                strategy_id=name,
            ),
        )
    result["orderbook_imbalance"] = DeterministicStrategy(
        "orderbook_imbalance",
        "1.0",
        partial(evaluate_orderbook, parameters=orderbook),
    )
    return result
