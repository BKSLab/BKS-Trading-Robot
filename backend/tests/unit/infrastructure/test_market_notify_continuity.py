"""Loss markers cannot be evicted by either side of the bounded bridge."""

import asyncio
from contextlib import asynccontextmanager
from datetime import timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from src.domain.events import EventChannel, EventSource, PlatformEvent
from src.domain.market.models import PublicTrade
from src.domain.market.orderbook import StaleOrderBookError
from src.infrastructure.streaming import notify_bridge
from src.infrastructure.streaming.broadcaster import Broadcaster
from src.infrastructure.streaming.envelope_codec import parse_platform_event
from src.infrastructure.streaming.hub import StreamHub
from src.infrastructure.streaming.notify_bridge import NotifyListener, NotifyPublisher
from src.services.runtime_market import RuntimeMarketFeed
from tests.unit.domain import test_scalping as facts


def trade_event(trade: PublicTrade) -> PlatformEvent[PublicTrade]:
    return PlatformEvent(
        type=EventChannel.MARKET_TRADE,
        event_id=trade.trade_id,
        timestamp_utc=trade.observed_at,
        source=EventSource.BYBIT,
        payload=trade,
    )


class CapturedNotify:
    def __init__(self) -> None:
        self.frames: list[str] = []

    @asynccontextmanager
    async def begin(self):
        yield self

    async def execute(self, statement, params):
        self.frames.append(params["payload"])


async def test_public_sell_eviction_cannot_turn_partial_tape_into_scalp_buy():
    clock = [facts.NOW - timedelta(seconds=32)]
    feed = RuntimeMarketFeed(
        [facts.SYMBOL],
        stale_after=timedelta(seconds=120),
        utc_now=lambda: clock[0],
    )
    clock[0] = facts.NOW
    tape = facts.trades()
    discarded = tape[-1].model_copy(update={"trade_id": "large-sell", "qty": Decimal("100")})
    kept = tape[1].model_copy(update={"trade_id": "fresh-buy"})
    assert facts.evaluate(trades=[*tape, discarded]).action == "no_trade"
    assert facts.evaluate().action == "buy"
    for trade in tape:
        feed.observe(trade_event(trade))
    assert feed.cache.flow_window_continuous(facts.SYMBOL, clock[0] - timedelta(seconds=30))

    bridge = CapturedNotify()
    writer = NotifyPublisher(bridge, channel="unused", queue_maxsize=1)
    writer.publish(trade_event(discarded))
    writer.publish(trade_event(kept))
    await writer._flush(writer._take_batch())
    assert writer.metrics.queue_overflows == 1
    assert len(bridge.frames) == 2

    reader = NotifyListener("unused", channel="unused", on_gap=feed.mark_bridge_gap)
    for frame in bridge.frames:
        reader._enqueue(frame)
    feed.observe(parse_platform_event(reader.events.get_nowait()))
    assert reader.events.empty()
    assert feed.bridge_gap_counts == {"publisher_overflow": 1}
    assert feed.cache.trades(facts.SYMBOL) == ()
    assert not feed.cache.flow_window_continuous(facts.SYMBOL, clock[0] - timedelta(seconds=30))

    # Even the original well-shaped numbers cannot override the negative proof of continuity.
    blocked = facts.evaluate(
        flow_continuity=feed.cache.flow_window_continuous(
            facts.SYMBOL, clock[0] - timedelta(seconds=30)
        )
    )
    assert blocked.action == "no_trade"
    assert "scalp_flow_continuity_unavailable" in blocked.reason_codes
    assert blocked.features["flow_window_covered"] is False

    clock[0] += timedelta(seconds=32)
    for trade in facts.trades(clock[0]):
        feed.observe(trade_event(trade))
    fresh = facts.evaluate(
        now=clock[0],
        book=facts.book(clock[0]),
        trades=feed.cache.trades(facts.SYMBOL),
        flow_continuity=feed.cache.flow_window_continuous(
            facts.SYMBOL, clock[0] - timedelta(seconds=30)
        ),
    )
    assert fresh.action == "buy"
    assert fresh.features["flow_buy_ratio"] == Decimal("0.6")


async def test_oversized_and_listener_loss_are_reported_with_no_free_event_slots():
    bridge = CapturedNotify()
    writer = NotifyPublisher(bridge, channel="unused", max_payload_bytes=50)
    writer.publish(trade_event(facts.trades()[0]))
    assert len(writer._pending) == 0
    await writer._flush(writer._take_batch())
    assert len(bridge.frames) == 1

    gaps: list[str] = []
    listener = NotifyListener("unused", channel="unused", queue_maxsize=1, on_gap=gaps.append)
    listener._enqueue("old")
    listener._enqueue(bridge.frames[0])
    listener._enqueue("latest")

    assert listener.queue_overflows == 1
    assert listener.events.get_nowait() == "latest"
    assert gaps == ["publisher_oversize", "listener_overflow"]


async def test_registered_termination_before_listen_ready_retries_without_marking_connected(
    monkeypatch,
):
    def connection():
        return SimpleNamespace(
            add_termination_listener=Mock(),
            remove_termination_listener=Mock(),
            add_listener=AsyncMock(),
            is_closed=Mock(return_value=False),
            close=AsyncMock(),
        )

    first, second = connection(), connection()

    async def close_during_listen(*args):
        first.is_closed.return_value = True
        first.add_termination_listener.call_args.args[0](first)

    first.add_listener.side_effect = close_during_listen
    connect = AsyncMock(side_effect=[first, second])
    monkeypatch.setattr(notify_bridge.asyncpg, "connect", connect)
    monkeypatch.setattr(notify_bridge, "_RECONNECT_INITIAL_SECONDS", 0.001)
    gaps: list[str] = []
    listener = NotifyListener("unused", channel="unused", on_gap=gaps.append)
    task = asyncio.create_task(listener.run())
    try:
        async with asyncio.timeout(1):
            await listener.connected.wait()
        assert connect.await_count == 2
        assert gaps == ["listener_connected"]
        first.remove_termination_listener.assert_called_once()
        first.close.assert_awaited_once()
    finally:
        await listener.stop()
        await asyncio.wait_for(task, timeout=1)
    assert not listener.connected.is_set()
    second.remove_termination_listener.assert_called_once()
    second.close.assert_awaited_once()


def test_bounded_trade_buffer_detects_in_window_eviction_with_out_of_order_anchor():
    clock = [facts.NOW - timedelta(seconds=33)]
    feed = RuntimeMarketFeed(
        [facts.SYMBOL],
        stale_after=timedelta(seconds=120),
        max_trades=2,
        utc_now=lambda: clock[0],
    )
    clock[0] = facts.NOW
    template = facts.trades()[0]
    for key, age in enumerate([8, 31, 1]):
        stamp = clock[0] - timedelta(seconds=age)
        trade = template.model_copy(
            update={
                "trade_id": str(key),
                "exchange_time": stamp,
                "observed_at": clock[0],
            }
        )
        feed.observe(trade_event(trade))
    assert [trade.trade_id for trade in feed.cache.trades(facts.SYMBOL)] == ["2", "1"]
    assert not feed.cache.flow_window_continuous(facts.SYMBOL, clock[0] - timedelta(seconds=30))


async def test_malformed_bridge_frame_invalidates_book_until_a_new_snapshot():
    clock = [facts.NOW]
    feed = RuntimeMarketFeed(
        [facts.SYMBOL], stale_after=timedelta(seconds=30), utc_now=lambda: clock[0]
    )
    listener = NotifyListener("unused", channel="unused", on_gap=feed.mark_bridge_gap)
    broadcaster = Broadcaster(quotes_throttle_per_second=100)
    watch = broadcaster.subscribe("malformed-test")
    hub = StreamHub(broadcaster, SimpleNamespace(), listener=listener, observer=feed.observe)
    relay = asyncio.create_task(hub._relay())

    def book_event(stamp):
        return PlatformEvent(
            type=EventChannel.MARKET_ORDERBOOK,
            event_id=stamp.isoformat(),
            timestamp_utc=stamp,
            source=EventSource.BYBIT,
            payload=facts.book(stamp),
        )

    try:
        old = book_event(clock[0])
        feed.observe(old)
        assert feed.cache.book_snapshot(facts.SYMBOL).received_at == facts.NOW
        clock[0] += timedelta(seconds=1)
        listener._enqueue('{"payload": "broken"}')
        listener._enqueue(old.model_dump_json())
        await asyncio.wait_for(watch.queue.get(), timeout=1)
        assert feed.bridge_gap_counts == {"malformed": 1}
        with pytest.raises(StaleOrderBookError):
            feed.cache.book_snapshot(facts.SYMBOL)
        clock[0] += timedelta(seconds=1)
        feed.observe(book_event(clock[0]))
        assert feed.cache.book_snapshot(facts.SYMBOL).received_at == clock[0]
    finally:
        relay.cancel()
        with pytest.raises(asyncio.CancelledError):
            await relay
