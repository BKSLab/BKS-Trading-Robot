"""Translate a journaled strategy signal into the existing DEMO IOC order format."""

from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal, localcontext
from typing import Protocol

from src.core.autopilot_settings import AutopilotSettings
from src.core.strategy_settings import StrategyResearchSettings
from src.domain.market.models import InstrumentStatus
from src.domain.scalping import ScalpProposal
from src.domain.strategies.contracts import (
    STRATEGY_IDS,
    StrategyContext,
    StrategyEvaluation,
    StrategyStatus,
    TradingStrategyId,
)
from src.domain.strategies.orderbook_imbalance import WINDOW
from src.domain.trading.enums import OrderSide, OrderType, TimeInForce
from src.domain.trading.models import OrderAdmissionGuard, SpotOrderRequest


@dataclass(frozen=True, slots=True)
class JournaledStrategySignal:
    context: StrategyContext
    evaluation: StrategyEvaluation
    signal_at: datetime
    config_hash: str
    replay: dict[str, object]
    published_at: datetime | None = None
    journal_committed_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class StrategySignalWake:
    at: datetime
    monotonic_ns: int


class StrategySignalReader(Protocol):
    def __call__(
        self,
        symbol: str,
        strategy: TradingStrategyId,
        *,
        wake: StrategySignalWake | None = None,
    ) -> JournaledStrategySignal | None: ...


def trade_geometry(
    evaluation: StrategyEvaluation, tick: Decimal
) -> tuple[Decimal, Decimal, Decimal] | None:
    """Apply price increments without assuming a fill above the original signal ceiling."""
    entry, stop, target = (
        evaluation.proposed_entry,
        evaluation.proposed_stop,
        evaluation.proposed_target,
    )
    if tick <= 0 or entry is None or stop is None or target is None:
        return None
    with localcontext() as arithmetic:
        arithmetic.prec = 48
        entry = (entry / tick).to_integral_value(rounding=ROUND_CEILING) * tick
        stop = (stop / tick).to_integral_value(rounding=ROUND_FLOOR) * tick
        target = (target / tick).to_integral_value(rounding=ROUND_FLOOR) * tick
    return (entry, stop, target) if 0 < stop < entry < target else None


def strategy_entry_request(
    iteration_id: str,
    signal: JournaledStrategySignal,
    policy: AutopilotSettings,
    research: StrategyResearchSettings,
    now: datetime,
    *,
    window_end: datetime | None = None,
) -> tuple[ScalpProposal, SpotOrderRequest] | str:
    """Size a fresh, journaled proposal under both its own limits and the shared risk policy."""
    context, evaluation = signal.context, signal.evaluation
    expires, instrument = evaluation.expires_at, context.instrument
    if expires is not None and window_end is not None:
        expires = min(expires, window_end)
    if (
        not policy.all_strategy_demo
        or policy.signal_mode != "scalp_demo"
        or signal.config_hash != policy.strategy_config_hash
        or evaluation.strategy_id not in STRATEGY_IDS
        or evaluation.symbol != policy.symbol
        or context.symbol != policy.symbol
        or evaluation.status is not StrategyStatus.READY
        or not evaluation.setup_id
        or expires is None
        or not signal.signal_at <= evaluation.evaluated_at <= now < expires
    ):
        return "strategy_signal_ineligible_or_expired"
    if (
        instrument is None
        or instrument.symbol != policy.symbol
        or instrument.status is not InstrumentStatus.TRADING
        or instrument.quote_coin != "USDT"
        or not 0 <= instrument.base_precision <= 18
        or context.tick_size != instrument.tick_size
    ):
        return "strategy_instrument_unverified"
    geometry = trade_geometry(evaluation, instrument.tick_size)
    if geometry is None:
        return "strategy_invalid_rounded_geometry"
    entry, stop, target = geometry
    with localcontext() as arithmetic:
        arithmetic.prec = 48
        step = Decimal(1).scaleb(-instrument.base_precision)
        cap = min(policy.max_entry_notional, policy.target_notional)
        if instrument.max_order_amt is not None:
            cap = min(cap, instrument.max_order_amt)
        size = cap / entry
        if instrument.max_order_qty is not None:
            size = min(size, instrument.max_order_qty)
        qty = (size / step).to_integral_value(rounding=ROUND_FLOOR) * step
        spent = qty * entry
    if qty <= 0 or qty < instrument.min_order_qty or spent < instrument.min_order_amt:
        return "strategy_order_below_minimum"
    proposal = ScalpProposal(
        entry_price=entry,
        stop_loss=stop,
        take_profit=target,
        base_quantity=qty,
        quote_notional=spent,
    )
    research = research.for_symbol(context.symbol)
    book_max_age_ms = (
        research.orderbook.max_book_age_ms
        if evaluation.strategy_id == "orderbook_imbalance"
        else research.max_book_age_ms
    )
    guard = OrderAdmissionGuard(
        source="scalp_v1",
        signal_id=iteration_id,
        valid_until=expires,
        flow_window_start=evaluation.evaluated_at
        - (
            WINDOW
            if evaluation.strategy_id == "orderbook_imbalance"
            else timedelta(seconds=research.candle.trade_window_seconds)
        ),
        entry_price=entry,
        stop_loss=stop,
        take_profit=target,
        max_price_deviation_percent=policy.max_price_deviation_percent,
        max_market_age_seconds=min(policy.scalp.max_book_age_seconds, book_max_age_ms / 1000),
        max_spread_bps=min(policy.scalp.max_spread_bps, research.max_spread_bps),
        min_net_target_bps=max(policy.scalp.min_net_target_bps, research.min_net_bps),
        exit_slippage_bps=max(policy.scalp.exit_slippage_bps, research.slippage_bps_per_side),
    )
    return proposal, SpotOrderRequest(
        symbol=policy.symbol,
        side=OrderSide.BUY,
        order_type=OrderType.LIMIT,
        time_in_force=TimeInForce.IOC,
        qty=qty,
        price=entry,
        admission_guard=guard,
    )
