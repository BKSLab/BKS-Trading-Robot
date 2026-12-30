"""Event-time order book pressure over reconstructed L2 and aggressor trades."""

from bisect import bisect_right
from datetime import datetime, timedelta
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal, localcontext

from pydantic import BaseModel, ConfigDict, Field

from src.domain.market.models import OrderBook, PublicTrade
from src.domain.strategies.contracts import (
    FeatureValue,
    StrategyContext,
    StrategyEvaluation,
    StrategyStatus,
)
from src.domain.trading.enums import OrderSide

WINDOW = timedelta(seconds=5)
_SAMPLE = timedelta(milliseconds=200)
_SAMPLE_COUNT = WINDOW // _SAMPLE
_DEPTH = 10
_ZERO = Decimal(0)
_BPS = Decimal(10_000)
_MILLISECOND = timedelta(milliseconds=1)


class OrderbookParameters(BaseModel):
    """Shadow hypotheses. Price distances use basis points and tape uses quote units."""

    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=False)

    min_latest_imbalance: Decimal = Field(default=Decimal("0.25"), ge=0, le=1)
    sample_imbalance_threshold: Decimal = Field(default=Decimal("0.20"), ge=0, le=1)
    min_persistence: Decimal = Field(default=Decimal("0.70"), ge=0, le=1)
    min_valid_samples: int = Field(default=20, ge=20, le=_SAMPLE_COUNT)
    min_trade_imbalance: Decimal = Field(default=Decimal("0.20"), ge=0, le=1)
    min_trade_notional_5s: Decimal = Field(default=Decimal(100), gt=0)
    require_positive_ofi: bool = False
    max_cancel_to_trade_ratio: Decimal | None = Field(default=None, gt=0)
    max_entry_chase_bps: Decimal = Field(default=Decimal(10), gt=0)
    max_book_age_ms: int = Field(default=500, gt=0, le=500)
    max_trade_age_ms: int = Field(default=2000, gt=0, le=5000)
    signal_ttl_ms: int = Field(default=2000, gt=0, le=2000)
    stop_lookback_seconds: int = Field(default=30, ge=30, le=60)
    stop_buffer_ticks: int = Field(default=1, gt=0)
    target_bps: Decimal = Field(default=Decimal(35), gt=0)
    time_stop_seconds: int = Field(default=60, ge=30, le=180)


def book_event_time(book: OrderBook) -> datetime:
    return book.exchange_time or book.received_at


def _valid_top(book: OrderBook) -> bool:
    if not book.bids or not book.asks:
        return False
    bid, ask = book.bids[0], book.asks[0]
    return 0 < bid.price < ask.price and bid.qty > 0 and ask.qty > 0


def _imbalance(book: OrderBook) -> Decimal | None:
    if not _valid_top(book):
        return None
    bids, asks = book.bids[:_DEPTH], book.asks[:_DEPTH]
    if any(level.price <= 0 or level.qty <= 0 for level in (*bids, *asks)):
        return None
    bid = sum((level.price * level.qty for level in bids), _ZERO)
    ask = sum((level.price * level.qty for level in asks), _ZERO)
    return (bid - ask) / (bid + ask)


def _top_levels(book: OrderBook) -> tuple[Decimal, Decimal, Decimal, Decimal]:
    return book.bids[0].price, book.bids[0].qty, book.asks[0].price, book.asks[0].qty


def _ofi_event(previous: OrderBook, current: OrderBook) -> Decimal:
    old_bid, old_bid_qty, old_ask, old_ask_qty = _top_levels(previous)
    bid, bid_qty, ask, ask_qty = _top_levels(current)
    bid_change = (bid_qty if bid >= old_bid else _ZERO) - (old_bid_qty if bid <= old_bid else _ZERO)
    ask_change = (ask_qty if ask <= old_ask else _ZERO) - (old_ask_qty if ask >= old_ask else _ZERO)
    return bid_change - ask_change


def _bid_reduction(previous: OrderBook, current: OrderBook) -> Decimal:
    # Bid prices below the current observable range can have moved out of depth.
    new_bids = {level.price: level.qty for level in current.bids}
    observed_floor = current.bids[-1].price
    return sum(
        (
            level.price * max(_ZERO, level.qty - new_bids.get(level.price, _ZERO))
            for level in previous.bids[:_DEPTH]
            if level.price >= observed_floor
        ),
        _ZERO,
    )


def _tape(context: StrategyContext) -> tuple[Decimal, Decimal, PublicTrade | None]:
    exchange_as_of = context.exchange_as_of or context.as_of
    cutoff = exchange_as_of - WINDOW
    buys = sells = _ZERO
    newest: PublicTrade | None = None
    seen: set[str] = set()
    for trade in sorted(context.trades, key=lambda item: (item.observed_at, item.exchange_time)):
        if (
            trade.symbol != context.symbol
            or not cutoff < trade.exchange_time <= exchange_as_of
            or trade.observed_at > context.as_of
            or trade.trade_id in seen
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
        if newest is None or trade.exchange_time > newest.exchange_time:
            newest = trade
    return buys, sells, newest


def _sample_clock(as_of: datetime) -> datetime:
    return as_of.replace(microsecond=as_of.microsecond // 200_000 * 200_000)


def _propose(
    latest: OrderBook,
    history: list[OrderBook],
    tick: Decimal,
    parameters: OrderbookParameters,
) -> tuple[Decimal, Decimal, Decimal]:
    entry = (latest.asks[0].price / tick).to_integral_value(ROUND_CEILING) * tick
    low = min(book.bids[0].price for book in history if _valid_top(book))
    stop = (low / tick).to_integral_value(ROUND_FLOOR) * tick - parameters.stop_buffer_ticks * tick
    target_price = entry * (1 + parameters.target_bps / _BPS)
    target = (target_price / tick).to_integral_value(ROUND_FLOOR) * tick
    return entry, stop, target


def evaluate_orderbook(
    context: StrategyContext, parameters: OrderbookParameters
) -> StrategyEvaluation:
    """Read only observations available by `as_of`; evaluate on a fixed UTC sample grid."""
    with localcontext() as arithmetic:
        arithmetic.prec = 48
        return _evaluate(context, parameters)


def _evaluate(context: StrategyContext, parameters: OrderbookParameters) -> StrategyEvaluation:
    features: dict[str, FeatureValue] = {}
    exchange_as_of = context.exchange_as_of or context.as_of
    offset = exchange_as_of - context.as_of

    def book_time(book: OrderBook) -> datetime:
        return book.exchange_time or (book.received_at + offset)

    def result(status: StrategyStatus, *reasons: str) -> StrategyEvaluation:
        return StrategyEvaluation(
            strategy_id="orderbook_imbalance",
            symbol=context.symbol,
            evaluated_at=context.as_of,
            status=status,
            reason_codes=reasons,
            features=features,
        )

    if context.reference_stale:
        return result(StrategyStatus.REJECTED, "STALE_REFERENCE_DATA")
    if context.news_context_stale:
        return result(StrategyStatus.REJECTED, "STALE_NEWS_CONTEXT")

    books = sorted(
        (
            book
            for book in context.books
            if book.symbol == context.symbol
            and book_time(book) <= exchange_as_of
            and book.received_at <= context.as_of
        ),
        key=lambda book: (book_time(book), book.received_at, book.update_id or 0),
    )
    if not books:
        return result(StrategyStatus.WARMUP, "INSUFFICIENT_HISTORY")
    if not context.book_continuous:
        return result(StrategyStatus.REJECTED, "BOOK_UNVERIFIED")

    latest = books[-1]
    latest_imbalance = _imbalance(latest)
    if latest_imbalance is None:
        return result(StrategyStatus.REJECTED, "INVALID_BOOK")
    max_age = timedelta(milliseconds=parameters.max_book_age_ms)
    age = exchange_as_of - book_time(latest)
    receive_age = context.as_of - latest.received_at
    features.update(
        {
            "i10": latest_imbalance,
            "book_clock_synced": (
                latest.exchange_time is not None
                and (
                    context.exchange_as_of is not None
                    or timedelta(0) <= age - receive_age <= max_age
                )
            ),
            "book_age_basis": "exchange" if latest.exchange_time is not None else "received",
            "book_age_ms": age // _MILLISECOND,
            "book_receive_age_ms": receive_age // _MILLISECOND,
            "spread_bps": latest.spread_bps,
        }
    )
    if max(age, receive_age) > max_age:
        return result(StrategyStatus.REJECTED, "BOOK_STALE")

    slot = _sample_clock(exchange_as_of)
    samples: list[Decimal] = []
    times = [book_time(book) for book in books]
    for i in range(_SAMPLE_COUNT):
        sample_at = slot - i * _SAMPLE
        index = bisect_right(times, sample_at) - 1
        if index < 0 or sample_at - times[index] > max_age:
            continue
        value = _imbalance(books[index])
        if value is not None:
            samples.append(value)
    features["valid_samples"] = len(samples)
    persistence = (
        Decimal(sum(value >= parameters.sample_imbalance_threshold for value in samples))
        / len(samples)
        if samples
        else None
    )
    features["persistence"] = persistence
    cutoff = exchange_as_of - WINDOW
    baseline = bisect_right(times, cutoff) - 1
    if (
        baseline < 0
        or cutoff - times[baseline] > max_age
        or _imbalance(books[baseline]) is None
        or persistence is None
        or len(samples) < parameters.min_valid_samples
    ):
        return result(StrategyStatus.WARMUP, "INSUFFICIENT_HISTORY")

    start_bid, _, start_ask, _ = _top_levels(books[baseline])
    end_bid, _, end_ask, _ = _top_levels(latest)
    mid_move = ((end_bid + end_ask) / (start_bid + start_ask) - 1) * _BPS
    features["mid_move_5s_bps"] = mid_move
    if not context.trade_continuous:
        return result(StrategyStatus.REJECTED, "TRADE_UNVERIFIED")

    buy, sell, newest = _tape(context)
    total = buy + sell
    features.update({"buy_notional_5s": buy, "sell_notional_5s": sell, "trade_notional_5s": total})
    if newest is None:
        return result(StrategyStatus.REJECTED, "NO_TRADES")
    tape_imbalance = (buy - sell) / total
    trade_age = exchange_as_of - newest.exchange_time
    features.update({"ti5": tape_imbalance, "trade_age_ms": trade_age // _MILLISECOND})
    if trade_age > timedelta(milliseconds=parameters.max_trade_age_ms):
        return result(StrategyStatus.REJECTED, "TRADE_STALE")

    ofi = _ZERO
    bid_reduction = _ZERO
    sizes: list[Decimal] = []
    previous: OrderBook | None = None
    ofi_continuous = True
    for book in books[baseline:]:
        if not _valid_top(book):
            previous = None
            ofi_continuous = False
            continue
        _, bid_qty, _, ask_qty = _top_levels(book)
        if book_time(book) > cutoff:
            sizes.append(bid_qty + ask_qty)
        if previous is not None:
            ofi += _ofi_event(previous, book)
            bid_reduction += _bid_reduction(previous, book)
        previous = book
    ofi_normalized = ofi * len(sizes) / sum(sizes, _ZERO) if sizes and ofi_continuous else None
    # L2 size reductions include executions and cancellations; their causes are unobserved.
    cancel_ratio = bid_reduction / total
    features.update({"ofi_norm": ofi_normalized, "cancel_to_trade_ratio": cancel_ratio})

    reasons = tuple(
        code
        for condition, code in (
            (latest_imbalance < parameters.min_latest_imbalance, "LOW_BOOK_IMBALANCE"),
            (persistence < parameters.min_persistence, "LOW_BOOK_PERSISTENCE"),
            (tape_imbalance < parameters.min_trade_imbalance, "LOW_TRADE_IMBALANCE"),
            (total < parameters.min_trade_notional_5s, "LOW_TRADE_NOTIONAL"),
            (
                parameters.require_positive_ofi and (ofi_normalized is None or ofi_normalized <= 0),
                "OFI_NOT_POSITIVE",
            ),
            (
                parameters.max_cancel_to_trade_ratio is not None
                and cancel_ratio > parameters.max_cancel_to_trade_ratio,
                "EXCESS_BID_REDUCTION",
            ),
            (mid_move < 0, "MID_PRICE_DECLINE"),
            (mid_move >= parameters.max_entry_chase_bps, "ENTRY_CHASE"),
        )
        if condition
    )
    if reasons:
        return result(StrategyStatus.REJECTED, *reasons)

    stop_cutoff = exchange_as_of - timedelta(seconds=parameters.stop_lookback_seconds)
    stop_baseline = bisect_right(times, stop_cutoff) - 1
    if (
        stop_baseline < 0
        or stop_cutoff - times[stop_baseline] > max_age
        or _imbalance(books[stop_baseline]) is None
    ):
        return result(StrategyStatus.WARMUP, "INSUFFICIENT_STOP_HISTORY")
    if context.tick_size is None or context.tick_size <= 0:
        features["rejected_stage"] = "cost_gate_passed"
        return result(StrategyStatus.REJECTED, "INSTRUMENT_OR_FEES_UNAVAILABLE")

    entry, stop, target = _propose(latest, books[stop_baseline:], context.tick_size, parameters)
    if not 0 < stop < entry < target:
        features["rejected_stage"] = "cost_gate_passed"
        return result(StrategyStatus.REJECTED, "INVALID_PROPOSAL")

    setup_id = (
        f"orderbook_imbalance:{context.symbol}:{book_event_time(latest).isoformat()}:"
        f"{latest.update_id}:{latest.sequence}"
    )
    expires_at = latest.received_at + timedelta(milliseconds=parameters.signal_ttl_ms)
    if expires_at <= context.as_of:
        return result(StrategyStatus.EXPIRED, "SIGNAL_EXPIRED").model_copy(
            update={
                "setup_id": setup_id,
                "expires_at": expires_at,
            }
        )
    features["time_stop_seconds"] = parameters.time_stop_seconds
    return StrategyEvaluation(
        strategy_id="orderbook_imbalance",
        symbol=context.symbol,
        evaluated_at=context.as_of,
        status=StrategyStatus.READY,
        reason_codes=("BOOK_PRESSURE_CONFIRMED",),
        features=features,
        setup_id=setup_id,
        proposed_entry=entry,
        proposed_stop=stop,
        proposed_target=target,
        expires_at=expires_at,
    )
