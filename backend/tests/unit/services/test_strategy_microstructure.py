from datetime import UTC, datetime, timedelta
from decimal import Decimal

from pydantic import BaseModel
from src.domain.events import EventChannel, EventSource, PlatformEvent
from src.domain.market.models import (
    BookLevel,
    ConnectionState,
    ConnectionStatus,
    OrderBookUpdate,
    PublicTrade,
)
from src.domain.market.orderbook import LocalOrderBook
from src.domain.strategies.contracts import StrategyContext, StrategyEvaluation, StrategyStatus
from src.domain.strategies.orderbook_imbalance import OrderbookParameters, evaluate_orderbook
from src.domain.trading.enums import OrderSide
from src.services.strategy_microstructure import (
    StrategyMicrostructureCollector,
    StrategyMicrostructureWindow,
)
from src.services.time_sync import TimeSyncError

_NOW = datetime(2026, 12, 29, tzinfo=UTC)
_SYMBOL = "BTCUSDT"


def _at(ms: int) -> datetime:
    return _NOW + timedelta(milliseconds=ms)


def _event(channel: EventChannel, payload: BaseModel, ms: int) -> PlatformEvent[BaseModel]:
    return PlatformEvent[BaseModel](
        type=channel,
        event_id=f"{channel.value}-{ms}",
        source=EventSource.BYBIT,
        timestamp_utc=_at(ms),
        payload=payload,
    )


def _status(collector: StrategyMicrostructureCollector, state: ConnectionState, ms: int) -> None:
    collector.observe(
        _event(
            EventChannel.SYSTEM_STATUS,
            ConnectionStatus(
                component="bybit.ws.public",
                state=state,
                last_message_at=_at(ms),
            ),
            ms,
        )
    )


def _trade(
    collector: StrategyMicrostructureCollector,
    trade_id: str,
    ms: int,
    received: int,
) -> None:
    collector.observe(
        _event(
            EventChannel.MARKET_TRADE,
            PublicTrade(
                trade_id=trade_id,
                symbol=_SYMBOL,
                side=OrderSide.BUY,
                price=Decimal(100),
                qty=Decimal(5),
                exchange_time=_at(ms),
                observed_at=_at(received),
            ),
            received,
        )
    )


def _update(book: LocalOrderBook, update_id: int, ms: int, *, snapshot: bool) -> None:
    bid = BookLevel(price=Decimal("100"), qty=Decimal(3 if snapshot else 0))
    book.apply(
        OrderBookUpdate(
            symbol=_SYMBOL,
            is_snapshot=snapshot,
            bids=[bid, BookLevel(price=Decimal(99), qty=Decimal(3))],
            asks=[BookLevel(price=Decimal("100.02"), qty=Decimal(1))],
            update_id=update_id,
            sequence=update_id * 123,
            exchange_time=_at(ms),
            received_at=_at(ms),
        )
    )


def test_reconstructed_book_preserves_delta_removal_and_clears_on_update_gap() -> None:
    collector = StrategyMicrostructureCollector((_SYMBOL,))
    _status(collector, ConnectionState.CONNECTED, -40_000)
    reconstructed = LocalOrderBook(_SYMBOL)
    _update(reconstructed, 100, -500, snapshot=True)
    collector.observe(_event(EventChannel.MARKET_ORDERBOOK, reconstructed.snapshot(), -500))
    _update(reconstructed, 101, -400, snapshot=False)
    collector.observe(_event(EventChannel.MARKET_ORDERBOOK, reconstructed.snapshot(), -400))

    books = collector.snapshot(_SYMBOL, _NOW).books
    assert [book.bids[0].price for book in books] == [100, 99]
    assert len(books) == 2  # A nonconsecutive cross-sequence is not a gap.

    _update(reconstructed, 302, -200, snapshot=True)
    recovered = reconstructed.snapshot()
    collector.observe(_event(EventChannel.MARKET_ORDERBOOK, recovered, -200))
    collector.observe(_event(EventChannel.MARKET_ORDERBOOK, books[-1], -100))
    assert collector.snapshot(_SYMBOL, _NOW).books == (recovered,)

    _update(reconstructed, 303, -100, snapshot=True)
    explicit_snapshot = reconstructed.snapshot().model_copy(update={"is_snapshot": True})
    collector.observe(_event(EventChannel.MARKET_ORDERBOOK, explicit_snapshot, -100))
    assert collector.snapshot(_SYMBOL, _NOW).books == (explicit_snapshot,)


def test_bridge_and_disconnect_fence_previous_books_and_tape() -> None:
    collector = StrategyMicrostructureCollector((_SYMBOL,))
    _status(collector, ConnectionState.CONNECTED, -20_000)
    reconstructed = LocalOrderBook(_SYMBOL)
    _update(reconstructed, 100, -6_000, snapshot=True)
    previous = reconstructed.snapshot()
    collector.observe(_event(EventChannel.MARKET_ORDERBOOK, previous, -6_000))
    _trade(collector, "stale", -3_500, -3_500)
    collector.mark_bridge_gap("listener_overflow", at=_at(-3_000))
    collector.observe(_event(EventChannel.MARKET_ORDERBOOK, previous, -2_000))
    _trade(collector, "late", -3_500, -2_000)

    window = collector.snapshot(_SYMBOL, _NOW)
    assert not window.books and not window.book_continuous
    assert not window.trades and not window.trade_continuous

    _status(collector, ConnectionState.DISCONNECTED, -2_000)
    _trade(collector, "disconnected", -1_500, -1_500)
    _status(collector, ConnectionState.CONNECTED, -1_000)
    _update(reconstructed, 101, -500, snapshot=True)
    recovered = reconstructed.snapshot()
    collector.observe(_event(EventChannel.MARKET_ORDERBOOK, recovered, -500))
    _trade(collector, "fresh", -500, -500)
    window = collector.snapshot(_SYMBOL, _NOW)
    assert window.books == (recovered,) and window.book_continuous
    assert [trade.trade_id for trade in window.trades] == ["fresh"]
    assert not window.trade_continuous


def test_verified_clock_accepts_real_offset_and_fences_clock_loss() -> None:
    local = _NOW
    exchange_available = True

    def exchange_now() -> datetime:
        if not exchange_available:
            raise TimeSyncError("unavailable")
        return local + timedelta(milliseconds=670)

    collector = StrategyMicrostructureCollector(
        (_SYMBOL,), utc_now=lambda: local, exchange_now=exchange_now
    )
    _status(collector, ConnectionState.CONNECTED, -40_000)
    reconstructed = LocalOrderBook(_SYMBOL)
    _update(reconstructed, 100, -100, snapshot=True)
    fresh = reconstructed.snapshot().model_copy(update={"exchange_time": _at(530)})
    collector.observe(_event(EventChannel.MARKET_ORDERBOOK, fresh, -100))
    _trade(collector, "real-offset", 500, -100)
    _trade(collector, "invalid-future", 1200, -100)

    assert not collector.snapshot(_SYMBOL, _NOW).books
    window = collector.snapshot(_SYMBOL, _NOW, exchange_as_of=exchange_now())
    assert window.books == (fresh,)
    assert window.book_continuous and window.trade_continuous
    assert [trade.trade_id for trade in window.trades] == ["real-offset"]

    exchange_available = False
    local = _at(100)
    _trade(collector, "clock-lost", 700, 100)
    assert not collector.snapshot(_SYMBOL, local, exchange_as_of=_at(770)).books

    exchange_available = True
    local = _at(200)
    _trade(collector, "before-new-fence", 790, 180)
    _trade(collector, "after-new-fence", 890, 240)
    local = _at(300)
    window = collector.snapshot(_SYMBOL, local, exchange_as_of=exchange_now())
    assert [trade.trade_id for trade in window.trades] == ["after-new-fence"]
    assert not window.trade_continuous


def test_public_tape_is_ordered_deduplicated_and_overflow_fails_closed() -> None:
    collector = StrategyMicrostructureCollector((_SYMBOL,), max_trades=2)
    _status(collector, ConnectionState.CONNECTED, -20_000)
    _trade(collector, "one", -1_000, -1_000)
    _trade(collector, "two", -1_100, -900)
    _trade(collector, "two", -1_100, -800)
    before_drop = collector.snapshot(_SYMBOL, _NOW)
    assert [trade.trade_id for trade in before_drop.trades] == ["two", "one"]
    assert before_drop.trade_continuous

    _trade(collector, "three", -500, -500)
    assert not collector.snapshot(_SYMBOL, _NOW).trade_continuous
    assert collector.snapshot(_SYMBOL, _at(4_000)).trade_continuous


def test_longer_candle_tape_window_does_not_change_five_second_microstructure_capture() -> None:
    interval = timedelta(seconds=30)
    collector = StrategyMicrostructureCollector((_SYMBOL,), trade_window=interval)
    _status(collector, ConnectionState.CONNECTED, -40_000)
    _trade(collector, "earlier", -20_000, -20_000)
    _trade(collector, "recent", -500, -500)

    short = collector.snapshot(_SYMBOL, _NOW)
    long = collector.snapshot(_SYMBOL, _NOW, trade_window=interval)
    assert [trade.trade_id for trade in short.trades] == ["recent"]
    assert [trade.trade_id for trade in long.trades] == ["earlier", "recent"]
    assert short.trade_continuous and long.trade_continuous


def test_capture_round_trip_replays_the_same_evaluation() -> None:
    collector = StrategyMicrostructureCollector((_SYMBOL,))
    _status(collector, ConnectionState.CONNECTED, -40_000)
    reconstructed = LocalOrderBook(_SYMBOL)
    _update(reconstructed, 100, -30_000, snapshot=True)
    collector.observe(_event(EventChannel.MARKET_ORDERBOOK, reconstructed.snapshot(), -30_000))
    for update_id, millis in enumerate(range(-5000, 1, 200), 101):
        _update(reconstructed, update_id, millis, snapshot=False)
        collector.observe(_event(EventChannel.MARKET_ORDERBOOK, reconstructed.snapshot(), millis))
    _trade(collector, "known", -100, -100)
    _trade(collector, "future", -100, 100)
    capture = collector.snapshot(_SYMBOL, _NOW)
    replay = StrategyMicrostructureWindow.model_validate_json(capture.model_dump_json())
    assert capture == replay
    assert [trade.trade_id for trade in capture.trades] == ["known"]

    def evaluate(window: StrategyMicrostructureWindow) -> StrategyEvaluation:
        context = StrategyContext(
            symbol=window.symbol,
            as_of=window.as_of,
            book=window.book,
            books=window.books,
            trades=window.trades,
            book_continuous=window.book_continuous,
            trade_continuous=window.trade_continuous,
            tick_size=Decimal("0.01"),
        )
        return evaluate_orderbook(context, OrderbookParameters())

    live = evaluate(capture)
    assert live.status is StrategyStatus.READY
    assert live == evaluate(replay)
