"""Unit tests for the MarketStatePipeline (T1.6 fan-out + T1.9 fault paths)."""

import asyncio
import contextlib
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest
from src.domain.events import EventChannel, EventSource, PlatformEvent
from src.domain.market.models import (
    BookLevel,
    Candle,
    ConnectionState,
    ConnectionStatus,
    OrderBook,
    OrderBookUpdate,
    PublicTrade,
    Ticker,
)
from src.domain.market.orderbook import StaleOrderBookError
from src.infrastructure.streaming.broadcaster import Broadcaster
from src.infrastructure.streaming.envelope_codec import parse_platform_event
from src.infrastructure.streaming.notify_bridge import NotifyPublisher
from src.services.market_state import MarketStateCache
from src.services.runtime_market import RuntimeMarketFeed
from src.services.stream_metrics import StreamMetricsTracker
from src.workers.market_state_pipeline import MarketStatePipeline

_NOW = datetime(2026, 11, 6, tzinfo=UTC)


class _AutoClock:
    """Строго возрастающие часы: между вызовами всегда полный throttle-интервал."""

    def __init__(self) -> None:
        self._now = 0.0

    def __call__(self) -> float:
        self._now += 1.0
        return self._now


def _ticker(symbol: str) -> Ticker:
    return Ticker(
        symbol=symbol,
        last_price=Decimal("65000.10"),
        bid1_price=Decimal("65000.00"),
        ask1_price=Decimal("65000.20"),
        high_price_24h=Decimal("66000"),
        low_price_24h=Decimal("64000"),
        volume_24h=Decimal("100"),
        turnover_24h=Decimal("6500000"),
        price_change_24h=Decimal("0.01"),
        observed_at=_NOW,
    )


def _trade(symbol: str, trade_id: str) -> PublicTrade:
    return PublicTrade(
        trade_id=trade_id,
        symbol=symbol,
        price=Decimal("65000.10"),
        qty=Decimal("0.01"),
        side="Buy",
        exchange_time=_NOW,
        observed_at=_NOW,
    )


def _candle(symbol: str) -> Candle:
    return Candle(
        symbol=symbol,
        interval="1",
        open_time=_NOW,
        open=Decimal("1"),
        high=Decimal("2"),
        low=Decimal("1"),
        close=Decimal("2"),
        volume=Decimal("10"),
        turnover=Decimal("20"),
        is_closed=True,
    )


def _book_update(symbol: str, update_id: int, *, is_snapshot: bool) -> OrderBookUpdate:
    return OrderBookUpdate(
        symbol=symbol,
        is_snapshot=is_snapshot,
        bids=[BookLevel(price=Decimal("99"), qty=Decimal("1"))],
        asks=[BookLevel(price=Decimal("101"), qty=Decimal("2"))],
        update_id=update_id,
        sequence=None,
        exchange_time=None,
        received_at=_NOW,
    )


def _event(payload: Any) -> PlatformEvent[Any]:
    channel = {
        Ticker: EventChannel.MARKET_TICKER,
        PublicTrade: EventChannel.MARKET_TRADE,
        Candle: EventChannel.MARKET_KLINE,
        OrderBookUpdate: EventChannel.MARKET_ORDERBOOK,
    }[type(payload)]
    return PlatformEvent(
        type=channel,
        event_id=f"evt-{id(payload)}",
        timestamp_utc=_NOW,
        source=EventSource.BYBIT,
        payload=payload,
    )


def _pipeline(
    events: asyncio.Queue,
    *,
    status_provider: Any = None,
    persister_events: asyncio.Queue | None = None,
    status_interval: float = 3600.0,
) -> tuple[MarketStatePipeline, MarketStateCache, Broadcaster, Any]:
    cache = MarketStateCache(["BTCUSDT"])
    broadcaster = Broadcaster(
        quotes_throttle_per_second=3.0,
        subscriber_queue_maxsize=100,
        clock=_AutoClock(),  # строгий рост: throttle не мешает fan-out тестам
    )
    subscriber = broadcaster.subscribe("test-ui")
    pipeline = MarketStatePipeline(
        events,
        cache,
        broadcaster,
        persister_events=persister_events,
        status_provider=status_provider,
        status_interval_seconds=status_interval,
        utc_now=lambda: _NOW,
    )
    return pipeline, cache, broadcaster, subscriber


async def _wait_until(predicate: Any, timeout: float = 3.0) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not predicate():
        if loop.time() > deadline:
            pytest.fail("condition not reached within timeout")
        await asyncio.sleep(0.01)


async def _drain(queue: asyncio.Queue) -> list:
    items = []
    while True:
        try:
            items.append(queue.get_nowait())
        except asyncio.QueueEmpty:
            return items


async def test_ticker_event_updates_cache_and_broadcasts() -> None:
    events: asyncio.Queue = asyncio.Queue()
    pipeline, cache, _, subscriber = _pipeline(events)
    event = _event(_ticker("BTCUSDT"))
    await events.put(event)

    task = asyncio.create_task(pipeline.run())
    await _wait_until(lambda: cache.ticker("BTCUSDT") is not None)
    received = await _drain(subscriber.queue)
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task

    assert received == [event]


async def test_orderbook_delta_broadcast_as_book_snapshot() -> None:
    events: asyncio.Queue = asyncio.Queue()
    persister_events: asyncio.Queue = asyncio.Queue()
    pipeline, cache, _, subscriber = _pipeline(events, persister_events=persister_events)
    snapshot_event = _event(_book_update("BTCUSDT", 100, is_snapshot=True))
    delta_event = _event(_book_update("BTCUSDT", 101, is_snapshot=False))
    await events.put(snapshot_event)
    await events.put(delta_event)

    task = asyncio.create_task(pipeline.run())
    await _wait_until(lambda: subscriber.queue.qsize() >= 2)
    received = await _drain(subscriber.queue)
    forwarded = await _drain(persister_events)
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task

    # Подписчикам уходит снимок книги (контракт order_book), не сырая дельта.
    assert all(item.type == EventChannel.MARKET_ORDERBOOK for item in received)
    assert all(isinstance(item.payload, OrderBook) for item in received)
    assert received[-1].payload.update_id == 101
    # Persister'у — сырые обновления.
    assert forwarded == [snapshot_event, delta_event]
    assert cache.book_snapshot("BTCUSDT").update_id == 101


async def test_stale_book_not_broadcast_but_forwarded_to_persister() -> None:
    events: asyncio.Queue = asyncio.Queue()
    persister_events: asyncio.Queue = asyncio.Queue()
    pipeline, _, _, subscriber = _pipeline(events, persister_events=persister_events)
    delta_before_snapshot = _event(_book_update("BTCUSDT", 5, is_snapshot=False))
    await events.put(delta_before_snapshot)

    task = asyncio.create_task(pipeline.run())
    await _wait_until(lambda: persister_events.qsize() >= 1)
    await _wait_until(lambda: events.empty())
    received = await _drain(subscriber.queue)
    forwarded = await _drain(persister_events)
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task

    assert received == []  # неживой книге подписчикам нечего слать
    assert forwarded == [delta_before_snapshot]


async def test_status_changes_and_unchanged_heartbeats_are_published() -> None:
    events: asyncio.Queue = asyncio.Queue()
    disconnected = ConnectionStatus(component="bybit.ws.public", state=ConnectionState.DISCONNECTED)
    connected = ConnectionStatus(component="bybit.ws.public", state=ConnectionState.CONNECTED)
    current = {"status": disconnected}
    pipeline, cache, _, subscriber = _pipeline(
        events,
        status_provider=lambda: current["status"],
        status_interval=0.05,
    )

    task = asyncio.create_task(pipeline.run())
    await _wait_until(lambda: subscriber.queue.qsize() >= 1)
    current["status"] = connected
    await _wait_until(lambda: subscriber.queue.qsize() >= 2)
    await asyncio.sleep(0.15)  # late listeners also need an unchanged heartbeat
    received = await _drain(subscriber.queue)
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task

    assert len(received) >= 3
    assert all(item.type == EventChannel.SYSTEM_STATUS for item in received)
    assert received[0].payload.state == ConnectionState.DISCONNECTED
    assert received[-1].payload.state == ConnectionState.CONNECTED
    assert cache.connection_statuses()["bybit.ws.public"].state == ConnectionState.CONNECTED


async def test_busy_market_queue_still_publishes_health_through_bridge_codec() -> None:
    events: asyncio.Queue = asyncio.Queue()
    clock = [_NOW]
    cache = MarketStateCache(["BTCUSDT"])
    broadcaster = Broadcaster(quotes_throttle_per_second=3.0)
    metrics = StreamMetricsTracker(
        ["BTCUSDT"], stale_after=timedelta(seconds=60), utc_now=lambda: clock[0]
    )
    feed = RuntimeMarketFeed(
        ["BTCUSDT"], stale_after=timedelta(seconds=60), utc_now=lambda: clock[0]
    )
    publisher = NotifyPublisher(None, channel="unused")
    statuses = []
    ticker_event = _event(_ticker("BTCUSDT"))
    status = ConnectionStatus(
        component="bybit.ws.public", state=ConnectionState.CONNECTED, last_message_at=_NOW
    )

    def relay(event):
        encoded = publisher._serialize(event)
        assert encoded is not None
        decoded = parse_platform_event(encoded)
        metrics.observe(decoded)
        feed.observe(decoded)
        if event.type == EventChannel.SYSTEM_STATUS:
            statuses.append(decoded.payload)
        else:
            # Continuous market activity: queue.get never reaches an idle timeout.
            events.put_nowait(ticker_event)

    pipeline = MarketStatePipeline(
        events,
        cache,
        broadcaster,
        status_provider=lambda: status,
        status_interval_seconds=0.02,
        extra_sinks=(relay,),
        utc_now=lambda: clock[0],
    )
    events.put_nowait(_event(_book_update("BTCUSDT", 100, is_snapshot=True)))
    events.put_nowait(ticker_event)
    task = asyncio.create_task(pipeline.run())
    try:
        await _wait_until(lambda: len(statuses) >= 2)
        assert not events.empty()
        view = metrics.view()
        assert view.bybit_ws_connected == 1
        assert view.market_orderbook_stale == {"BTCUSDT": 0}
        assert not feed.cache.is_stale("BTCUSDT")
        assert statuses[0].last_message_at == statuses[1].last_message_at == _NOW
        clock[0] += timedelta(seconds=1)
        status.state = ConnectionState.DISCONNECTED
        await _wait_until(lambda: statuses[-1].state == ConnectionState.DISCONNECTED)
        assert metrics.view().bybit_ws_connected == 0
        assert metrics.view().market_orderbook_stale == {"BTCUSDT": 1}
        assert feed.cache.is_stale("BTCUSDT")
    finally:
        await pipeline.stop()
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


async def test_published_status_is_a_snapshot_of_mutable_worker_state() -> None:
    status = ConnectionStatus(
        component="bybit.ws.public", state=ConnectionState.CONNECTED, last_message_at=_NOW
    )
    pipeline, _, _, subscriber = _pipeline(asyncio.Queue(), status_provider=lambda: status)
    pipeline._publish_status_if_changed()
    status.last_message_at = _NOW + timedelta(seconds=1)
    pipeline._publish_status_if_changed()
    received = await _drain(subscriber.queue)
    assert len(received) == 2
    assert received[0].payload.last_message_at == _NOW
    assert received[1].payload.last_message_at == _NOW + timedelta(seconds=1)


async def test_persister_queue_overflow_drops_oldest_without_blocking() -> None:
    events: asyncio.Queue = asyncio.Queue()
    persister_events: asyncio.Queue = asyncio.Queue(maxsize=1)
    pipeline, _, _, _ = _pipeline(events, persister_events=persister_events)
    for _ in range(5):
        await events.put(_event(_candle("BTCUSDT")))

    task = asyncio.create_task(pipeline.run())
    await _wait_until(lambda: events.empty())  # consumer не блокируется
    forwarded = await _drain(persister_events)
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task

    assert len(forwarded) == 1  # drop-oldest: осталось только последнее


async def test_disconnect_status_marks_books_stale_and_snapshot_heals() -> None:
    """T1.9: разрыв потока помечает книги stale; снапшот их восстанавливает."""
    events: asyncio.Queue = asyncio.Queue()
    connected = ConnectionStatus(component="bybit.ws.public", state=ConnectionState.CONNECTED)
    disconnected = ConnectionStatus(component="bybit.ws.public", state=ConnectionState.DISCONNECTED)
    current = {"status": connected}
    pipeline, cache, _, subscriber = _pipeline(
        events, status_provider=lambda: current["status"], status_interval=0.05
    )
    await events.put(_event(_book_update("BTCUSDT", 100, is_snapshot=True)))

    task = asyncio.create_task(pipeline.run())
    await _wait_until(lambda: not cache.book_is_stale("BTCUSDT"))
    # Ждём первую публикацию CONNECTED, потом рвём — иначе гонка:
    # pipeline может увидеть только DISCONNECTED. Первая публикация —
    # это всегда CONNECTED (начальный статус теста).
    await _wait_until(lambda: pipeline._last_status is not None)
    current["status"] = disconnected
    await _wait_until(lambda: cache.book_is_stale("BTCUSDT"))
    with pytest.raises(StaleOrderBookError):
        cache.book_snapshot("BTCUSDT")
    await events.put(_event(_book_update("BTCUSDT", 1, is_snapshot=True)))
    await _wait_until(lambda: not cache.book_is_stale("BTCUSDT"))
    received = await _drain(subscriber.queue)
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task

    statuses = [event for event in received if event.type == EventChannel.SYSTEM_STATUS]
    assert [event.payload.state for event in statuses] == [
        ConnectionState.CONNECTED,
        ConnectionState.DISCONNECTED,
    ]
    assert cache.book_snapshot("BTCUSDT").update_id == 1


async def test_system_status_reaches_extra_sinks() -> None:
    """system.status идёт в extra_sinks вместе с рыночными событиями (T1.9).

    Backend-процесс узнаёт о разрыве/восстановлении потока через bridge —
    на этом строится метрика bybit_ws_connected.
    """
    events: asyncio.Queue = asyncio.Queue()
    sink_events: list = []
    disconnected = ConnectionStatus(component="bybit.ws.public", state=ConnectionState.DISCONNECTED)
    current = {"status": disconnected}
    pipeline, _, _, _ = _pipeline(
        events,
        status_provider=lambda: current["status"],
        status_interval=0.05,
    )
    pipeline._extra_sinks = (sink_events.append,)

    task = asyncio.create_task(pipeline.run())
    await _wait_until(lambda: len(sink_events) >= 1)
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task

    assert all(event.type == EventChannel.SYSTEM_STATUS for event in sink_events)
