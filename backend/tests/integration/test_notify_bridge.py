"""Integration tests for the LISTEN/NOTIFY bridge (T1.8) on real PostgreSQL.

Roundtrip publisher -> NOTIFY -> listener, обрезка стакана до топ-уровней,
пропуск oversized payload, вытеснение котировок при переполнении очереди
(приоритетные каналы сохраняются).
"""

import asyncio
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import asyncpg
import pytest
from sqlalchemy.ext.asyncio import create_async_engine
from src.domain.events import EventChannel, EventSource, PlatformEvent
from src.domain.market.models import (
    BookLevel,
    ConnectionState,
    ConnectionStatus,
    OrderBook,
    Ticker,
)
from src.infrastructure.streaming.envelope_codec import parse_platform_event
from src.infrastructure.streaming.notify_bridge import NotifyListener, NotifyPublisher

_NOW = datetime(2026, 11, 6, 12, 0, 0, tzinfo=UTC)
_CHANNEL = "bks_events_test"


def _ticker(symbol: str = "BTCUSDT") -> PlatformEvent[Ticker]:
    return PlatformEvent(
        type=EventChannel.MARKET_TICKER,
        event_id="evt-ticker",
        timestamp_utc=_NOW,
        source=EventSource.BYBIT,
        payload=Ticker(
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
        ),
    )


def _book(levels: int) -> PlatformEvent[OrderBook]:
    bids = [BookLevel(price=Decimal(99 - i), qty=Decimal(1)) for i in range(levels)]
    asks = [BookLevel(price=Decimal(101 + i), qty=Decimal(1)) for i in range(levels)]
    return PlatformEvent(
        type=EventChannel.MARKET_ORDERBOOK,
        event_id="evt-book",
        timestamp_utc=_NOW,
        source=EventSource.BYBIT,
        payload=OrderBook(
            symbol="BTCUSDT",
            bids=bids,
            asks=asks,
            update_id=1,
            sequence=None,
            exchange_time=None,
            received_at=_NOW,
        ),
    )


def _status(event_id: str) -> PlatformEvent[ConnectionStatus]:
    return PlatformEvent(
        type=EventChannel.SYSTEM_STATUS,
        event_id=event_id,
        timestamp_utc=_NOW,
        source=EventSource.SYSTEM,
        payload=ConnectionStatus(component="bybit.ws.public", state=ConnectionState.CONNECTED),
    )


async def _roundtrip(
    postgres_url: str, publisher_kwargs: dict, events: list, expect_ids: list[str]
) -> list[PlatformEvent[Any]]:
    """Опубликовать события и собрать с listener'а ожидаемые event_id."""
    engine = create_async_engine(postgres_url)
    publisher = NotifyPublisher(engine, channel=_CHANNEL, **publisher_kwargs)
    listener = NotifyListener(
        postgres_url.replace("postgresql+asyncpg", "postgresql"), channel=_CHANNEL
    )
    listener_task = asyncio.create_task(listener.run())
    received: dict[str, PlatformEvent[Any]] = {}
    try:
        await asyncio.wait_for(listener.connected.wait(), timeout=10)
        writer = asyncio.create_task(publisher.run())
        for event in events:
            publisher.publish(event)
        deadline = asyncio.get_running_loop().time() + 10
        while set(expect_ids) - set(received):
            if asyncio.get_running_loop().time() > deadline:
                pytest.fail(f"not received: {set(expect_ids) - set(received)}")
            try:
                raw = await asyncio.wait_for(listener.events.get(), timeout=1)
            except TimeoutError:
                continue
            parsed = parse_platform_event(raw)
            received[parsed.event_id] = parsed
        await publisher.stop()
        await asyncio.wait_for(writer, timeout=5)
    finally:
        await listener.stop()
        listener_task.cancel()
        with __import__("contextlib").suppress(asyncio.CancelledError):
            await listener_task
        await engine.dispose()
    return [received[event_id] for event_id in expect_ids]


async def test_notify_roundtrip_delivers_envelope(postgres_url: str) -> None:
    ticker, status = _ticker(), _status("evt-status")
    received = await _roundtrip(
        postgres_url,
        publisher_kwargs={"orderbook_levels": 20},
        events=[ticker, status],
        expect_ids=["evt-ticker", "evt-status"],
    )

    assert received[0].type == EventChannel.MARKET_TICKER
    assert received[0].payload.symbol == "BTCUSDT"
    assert received[1].type == EventChannel.SYSTEM_STATUS
    assert received[1].payload.state == ConnectionState.CONNECTED


async def test_notify_trims_orderbook_to_top_levels(postgres_url: str) -> None:
    received = await _roundtrip(
        postgres_url,
        publisher_kwargs={"orderbook_levels": 20},
        events=[_book(levels=50)],
        expect_ids=["evt-book"],
    )

    book = received[0].payload
    assert isinstance(book, OrderBook)
    assert len(book.bids) == 20 and len(book.asks) == 20
    assert book.bids[0].price == Decimal("99")  # топ уровней сохранён


async def test_notify_skips_oversized_payload(postgres_url: str) -> None:
    engine = create_async_engine(postgres_url)
    publisher = NotifyPublisher(
        engine,
        channel=_CHANNEL,
        orderbook_levels=20,
        max_payload_bytes=200,  # любой envelope не влезет
    )
    writer = asyncio.create_task(publisher.run())
    publisher.publish(_ticker())
    await asyncio.sleep(0.5)
    await publisher.stop()
    await asyncio.wait_for(writer, timeout=5)
    await engine.dispose()

    assert publisher.metrics.published == 0
    assert publisher.metrics.payload_too_large == 1


async def test_notify_queue_overflow_drops_quotes_keeps_priority(postgres_url: str) -> None:
    engine = create_async_engine(postgres_url)
    publisher = NotifyPublisher(engine, channel=_CHANNEL, queue_maxsize=3, orderbook_levels=20)
    for _ in range(3):
        publisher.publish(_ticker())
    publisher.publish(_status("evt-status-1"))
    # Переполнение: вытеснится старейший тикер, system.status останется.
    assert len(publisher._pending) == 3
    assert publisher.metrics.queue_overflows == 1
    remaining_types = [item[0] for item in publisher._pending]
    assert EventChannel.SYSTEM_STATUS.value in remaining_types
    assert remaining_types.count(EventChannel.MARKET_TICKER.value) == 2
    await engine.dispose()


async def test_notify_reconnects_after_own_listener_backend_is_terminated(
    postgres_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    dsn = postgres_url.replace("postgresql+asyncpg", "postgresql")
    connect = asyncpg.connect
    connections: asyncio.Queue[asyncpg.Connection] = asyncio.Queue()
    gaps: list[str] = []

    async def tracked_connect(*args: Any, **kwargs: Any) -> asyncpg.Connection:
        connection = await connect(*args, **kwargs)
        connections.put_nowait(connection)
        return connection

    admin = await connect(dsn)
    monkeypatch.setattr(asyncpg, "connect", tracked_connect)
    listener = NotifyListener(dsn, channel=_CHANNEL, on_gap=gaps.append)
    task = asyncio.create_task(listener.run())
    try:
        async with asyncio.timeout(8):
            first = await connections.get()
            await listener.connected.wait()
            assert await admin.fetchval("SELECT pg_terminate_backend($1)", first.get_server_pid())
            second = await connections.get()
            await listener.connected.wait()
            assert second.get_server_pid() != first.get_server_pid()
            await admin.execute("SELECT pg_notify($1, $2)", _CHANNEL, _ticker().model_dump_json())
            parsed = parse_platform_event(await listener.events.get())
        assert parsed.event_id == "evt-ticker"
        assert gaps[:3] == ["listener_connected", "listener_disconnected", "listener_connected"]
    finally:
        await listener.stop()
        await asyncio.wait_for(task, timeout=5)
        await admin.close()
    assert not listener.connected.is_set()
