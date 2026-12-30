"""Shared checks for prices, trade flow and round-trip economics."""

from datetime import timedelta
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal, localcontext

from src.domain.market.freshness import order_book_ages
from src.domain.strategies.contracts import StrategyContext, StrategyEvaluation, StrategyStatus
from src.domain.trading.enums import OrderSide

_BPS = Decimal(10_000)


def trade_imbalance(context: StrategyContext, seconds: int) -> Decimal | None:
    """Calculate signed aggressor quote turnover from a continuous observed window."""
    if not context.trade_continuous:
        return None
    exchange_as_of = context.exchange_as_of or context.as_of
    cutoff = exchange_as_of - timedelta(seconds=seconds)
    seen: set[str] = set()
    buys = sells = Decimal(0)
    for trade in context.trades:
        if (
            trade.trade_id in seen
            or trade.symbol != context.symbol
            or not cutoff < trade.exchange_time <= exchange_as_of
            or trade.observed_at > context.as_of
            or trade.price <= 0
            or trade.qty <= 0
        ):
            continue
        seen.add(trade.trade_id)
        quote = trade.price * trade.qty
        if trade.side is OrderSide.BUY:
            buys += quote
        else:
            sells += quote
    return (buys - sells) / (buys + sells) if buys + sells > 0 else None


def gate_ready(
    context: StrategyContext,
    decision: StrategyEvaluation,
    *,
    max_book_age: timedelta,
    max_spread_bps: Decimal,
    slippage_bps: Decimal,
    min_net_bps: Decimal,
) -> StrategyEvaluation:
    """Require executable-side prices and full estimated costs for technical readiness."""
    if decision.status is not StrategyStatus.READY:
        return decision
    if decision.expires_at is None or decision.expires_at <= context.as_of:
        return decision.model_copy(
            update={
                "status": StrategyStatus.EXPIRED,
                "reason_codes": ("SIGNAL_EXPIRED",),
            }
        )

    def reject(code: str, stage: str | None = None, **features: Decimal) -> StrategyEvaluation:
        return decision.model_copy(
            update={
                "status": StrategyStatus.REJECTED,
                "reason_codes": (*decision.reason_codes, code),
                "features": {**decision.features, **features, "rejected_stage": stage},
            }
        )

    if context.reference_stale:
        return reject("STALE_REFERENCE_DATA")
    if context.news_context_stale:
        return reject("STALE_NEWS_CONTEXT")
    if context.news_shock:
        return reject("NEWS_SHOCK")
    microstructure = "microstructure_confirmed"
    cost = "cost_gate_passed"
    if not context.trade_continuous:
        return reject("TRADE_STREAM_UNVERIFIED", microstructure)
    book = context.book
    if book is None or book.symbol != context.symbol or not context.book_continuous:
        return reject("BOOK_UNVERIFIED", microstructure)
    ages = order_book_ages(
        book, local_now=context.as_of, exchange_now=context.exchange_as_of or context.as_of
    )
    if any(
        not timedelta(0) <= age <= max_book_age
        for age in (ages.exchange_age, ages.receive_age)
        if age is not None
    ):
        return reject("BOOK_STALE", microstructure)
    bid, ask = book.best_bid, book.best_ask
    if bid is None or ask is None or not 0 < bid.price < ask.price or min(bid.qty, ask.qty) <= 0:
        return reject("INVALID_BOOK", microstructure)
    entry, stop, target = decision.proposed_entry, decision.proposed_stop, decision.proposed_target
    fee, tick = context.taker_fee, context.tick_size

    with localcontext() as arithmetic:
        arithmetic.prec = 48
        spread = (ask.price - bid.price) * 2 * _BPS / (ask.price + bid.price)
        if spread > max_spread_bps:
            return reject("SPREAD_TOO_WIDE", microstructure, spread_bps=spread)
        if fee is None or tick is None or not (0 <= fee < 1 and tick > 0):
            return reject("INSTRUMENT_OR_FEES_UNAVAILABLE", cost, spread_bps=spread)
        if entry is None or stop is None or target is None or not 0 < stop < entry < target:
            return reject("INVALID_PROPOSAL", cost, spread_bps=spread)
        slip = slippage_bps / _BPS
        paid = (max(entry, ask.price) * (1 + slip) / tick).to_integral_value(ROUND_CEILING) * tick
        received = (target * (1 - slip) / tick).to_integral_value(ROUND_FLOOR) * tick
        # Entry starts on the ask and target represents an executable bid. Spread is included.
        net = (received / paid * (1 - fee) ** 2 - 1) * _BPS
        features = {"spread_bps": spread, "projected_net_bps": net, "modeled_entry": paid}
        if net <= min_net_bps:
            return reject("NO_EDGE_AFTER_COSTS", cost, **features)
    return decision.model_copy(
        update={
            "features": {
                **decision.features,
                **features,
                "book_clock_synced": book.exchange_time is not None,
            },
        }
    )
