"""Unit tests for the in-memory event Broadcaster (T1.6).

Покрытие приёмки: несколько подписчиков получают одинаковый поток; throttle
котировок соблюдается (детерминированный замер на управляемых часах + замер
на реальном времени); приоритетные каналы не throttl'ятся; отставший
подписчик не блокирует остальных.
"""

import asyncio
import time
from datetime import UTC, datetime
from typing import Any

from pydantic import BaseModel
from src.domain.events import EventChannel, EventSource, PlatformEvent
from src.domain.market.models import ConnectionState, ConnectionStatus
from src.infrastructure.streaming.broadcaster import Broadcaster

_NOW = datetime(2026, 11, 6, tzinfo=UTC)


class _Quote(BaseModel):
    """Минимальный котировочный payload с символом."""

    symbol: str


def _event(
    channel: EventChannel, *, symbol: str = "BTCUSDT", event_id: str = "evt"
) -> PlatformEvent[Any]:
    payload: BaseModel
    if channel == EventChannel.SYSTEM_STATUS:
        payload = ConnectionStatus(
            component="bybit.ws.public", state=ConnectionState.CONNECTED
        )
    else:
        payload = _Quote(symbol=symbol)
    return PlatformEvent(
        type=channel,
        event_id=event_id,
        timestamp_utc=_NOW,
        source=EventSource.BYBIT,
        payload=payload,
    )


class FakeClock:
    """Управляемые монотонные часы для детерминированного throttle."""

    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def _broadcaster(
    clock: FakeClock | None = None, *, throttle: float = 2.0, maxsize: int = 100
) -> Broadcaster:
    return Broadcaster(
        quotes_throttle_per_second=throttle,
        subscriber_queue_maxsize=maxsize,
        clock=clock or time.monotonic,
    )


def test_fanout_delivers_identical_stream_to_all_subscribers() -> None:
    broadcaster = _broadcaster()
    first = broadcaster.subscribe("ui-1")
    second = broadcaster.subscribe("ui-2")
    events = [_event(EventChannel.SYSTEM_STATUS, event_id=f"e-{i}") for i in range(5)]

    for event in events:
        broadcaster.publish(event)

    for subscriber in (first, second):
        received = [subscriber.queue.get_nowait() for _ in range(5)]
        assert [item.event_id for item in received] == [e.event_id for e in events]


def test_quotes_throttled_per_symbol_and_channel() -> None:
    clock = FakeClock()
    broadcaster = _broadcaster(clock, throttle=2.0)  # минимальный интервал 0.5 с
    subscriber = broadcaster.subscribe("ui")

    broadcaster.publish(_event(EventChannel.MARKET_TICKER, symbol="BTCUSDT"))
    broadcaster.publish(_event(EventChannel.MARKET_TICKER, symbol="BTCUSDT"))
    clock.advance(0.2)
    broadcaster.publish(_event(EventChannel.MARKET_TICKER, symbol="BTCUSDT"))
    clock.advance(0.4)  # t=0.6: интервал от первого события >= 0.5
    broadcaster.publish(_event(EventChannel.MARKET_TICKER, symbol="BTCUSDT"))
    broadcaster.publish(_event(EventChannel.MARKET_KLINE, symbol="BTCUSDT"))  # свой бюджет
    broadcaster.publish(_event(EventChannel.MARKET_TICKER, symbol="ETHUSDT"))  # свой символ

    received = [subscriber.queue.get_nowait() for _ in range(subscriber.queue.qsize())]
    channels = [(item.type, _Quote.model_validate(item.payload).symbol) for item in received]
    assert channels == [
        (EventChannel.MARKET_TICKER, "BTCUSDT"),
        (EventChannel.MARKET_TICKER, "BTCUSDT"),
        (EventChannel.MARKET_KLINE, "BTCUSDT"),
        (EventChannel.MARKET_TICKER, "ETHUSDT"),
    ]
    assert broadcaster.metrics.quotes_throttled == 2


def test_priority_channels_are_not_throttled() -> None:
    clock = FakeClock()
    broadcaster = _broadcaster(clock, throttle=2.0)
    subscriber = broadcaster.subscribe("ui")

    for _ in range(10):
        broadcaster.publish(_event(EventChannel.SYSTEM_STATUS))

    assert subscriber.queue.qsize() == 10
    assert broadcaster.metrics.quotes_throttled == 0


def test_slow_subscriber_does_not_block_others() -> None:
    broadcaster = _broadcaster(maxsize=10)
    slow = broadcaster.subscribe("slow-ui")
    # Симулируем отставшего подписчика: узкая очередь без читателя.
    slow.queue = asyncio.Queue(maxsize=1)
    healthy = broadcaster.subscribe("healthy-ui")

    for index in range(3):
        broadcaster.publish(_event(EventChannel.SYSTEM_STATUS, event_id=f"s-{index}"))

    assert slow.queue.qsize() == 1  # остальное отброшено со счётчиком
    assert healthy.queue.qsize() == 3
    assert broadcaster.metrics.subscriber_drops == 2


def test_unsubscribe_stops_delivery() -> None:
    broadcaster = _broadcaster()
    subscriber = broadcaster.subscribe("ui")

    broadcaster.unsubscribe(subscriber)
    broadcaster.publish(_event(EventChannel.SYSTEM_STATUS))

    assert subscriber.queue.empty()
    assert broadcaster.subscriber_count == 0


def test_publish_without_subscribers_is_noop() -> None:
    broadcaster = _broadcaster()

    broadcaster.publish(_event(EventChannel.MARKET_TICKER))

    assert broadcaster.metrics.published == 1
    assert broadcaster.metrics.subscriber_drops == 0


async def test_throttle_holds_measured_rate_on_real_clock() -> None:
    """Замер приёмки: частая публикация котировок не пробивает throttle."""
    rate = 5.0  # 3/с по умолчанию в settings; тут 5/с для быстрого теста
    min_interval = 1.0 / rate
    broadcaster = Broadcaster(
        quotes_throttle_per_second=rate, subscriber_queue_maxsize=100
    )
    subscriber = broadcaster.subscribe("ui")

    broadcaster.publish(_event(EventChannel.MARKET_TICKER, event_id="q-0"))
    for index in range(1, 4):
        await asyncio.sleep(0.02)
        broadcaster.publish(_event(EventChannel.MARKET_TICKER, event_id=f"q-{index}"))
    await asyncio.sleep(min_interval * 1.2)
    broadcaster.publish(_event(EventChannel.MARKET_TICKER, event_id="q-4"))

    first = await asyncio.wait_for(subscriber.queue.get(), timeout=1)
    second = await asyncio.wait_for(subscriber.queue.get(), timeout=1)
    assert first.event_id == "q-0"
    assert second.event_id == "q-4"
    assert subscriber.queue.empty()  # промежуточные тики отброшены
