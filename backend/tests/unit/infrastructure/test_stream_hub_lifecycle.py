"""Starting the application hub must start its database notification reader."""

import asyncio
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

from src.domain.events import EventChannel, EventSource, PlatformEvent
from src.domain.market.models import ConnectionState, ConnectionStatus
from src.infrastructure.streaming import notify_bridge
from src.infrastructure.streaming.broadcaster import Broadcaster
from src.infrastructure.streaming.hub import StreamHub
from src.infrastructure.streaming.notify_bridge import NotifyListener
from src.services.runtime_market import RuntimeMarketFeed

NOW = datetime(2026, 10, 16, 15, tzinfo=UTC)


async def test_hub_owns_notify_reader_and_delivers_private_health_to_runtime(monkeypatch):
    callbacks = []
    connection = SimpleNamespace(
        add_listener=AsyncMock(side_effect=lambda channel, callback: callbacks.append(callback)),
        add_termination_listener=Mock(),
        remove_termination_listener=Mock(),
        is_closed=Mock(return_value=False),
        close=AsyncMock(),
    )
    connect = AsyncMock(return_value=connection)
    monkeypatch.setattr(notify_bridge.asyncpg, "connect", connect)
    listener = NotifyListener("postgresql://unused", channel="test_notifications")
    feed = RuntimeMarketFeed(("BTCUSDT",), stale_after=timedelta(seconds=60), utc_now=lambda: NOW)
    broadcaster = Broadcaster(quotes_throttle_per_second=1)
    subscriber = broadcaster.subscribe("health-test")
    hub = StreamHub(broadcaster, SimpleNamespace(), listener=listener, observer=feed.observe)
    await hub.start()
    await hub.start()
    try:
        async with asyncio.timeout(1):
            await listener.connected.wait()
        assert connect.await_count == 1
        event = PlatformEvent(
            type=EventChannel.SYSTEM_STATUS,
            event_id="private-heartbeat",
            timestamp_utc=NOW,
            source=EventSource.SYSTEM,
            environment="demo",
            payload=ConnectionStatus(
                component="bybit.ws.private", state=ConnectionState.CONNECTED, last_message_at=NOW
            ),
        )
        callbacks[0](connection, 1, "test_notifications", event.model_dump_json())
        async with asyncio.timeout(1):
            received = await subscriber.queue.get()
        assert received.environment == "demo"
        assert feed.private_last_heartbeat_at("demo") == NOW
        assert feed.private_last_heartbeat_at("live") is None
        tasks = [hub._relay_task, hub._listener_task]
    finally:
        await hub.stop()
    assert all(task.done() for task in tasks)
    assert hub._relay_task is hub._listener_task is None
    connection.close.assert_awaited_once()
    await hub.stop()


async def test_preview_hub_without_listener_needs_no_background_tasks():
    hub = StreamHub(Broadcaster(quotes_throttle_per_second=1), SimpleNamespace())
    await hub.start()
    assert hub._relay_task is hub._listener_task is None
    await hub.stop()
