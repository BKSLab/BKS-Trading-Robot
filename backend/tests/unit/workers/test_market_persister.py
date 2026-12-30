"""Unit tests for the market data persister (WS consumer + bounded write queue)."""

import asyncio
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from unittest.mock import AsyncMock

import pytest
from src.domain.events import EventChannel, EventSource, PlatformEvent
from src.domain.market.models import (
    BookLevel,
    Candle,
    OrderBookUpdate,
)
from src.services.ports.market_data import (
    CandleRepository,
    OrderBookMetricsRepository,
)
from src.workers.market_persister import MarketDataPersister

_NOW = datetime(2026, 11, 6, tzinfo=UTC)


def _candle(symbol: str, open_ms: int, *, is_closed: bool) -> Candle:
    return Candle(
        symbol=symbol,
        interval="1",
        open_time=datetime.fromtimestamp(open_ms / 1000, tz=UTC),
        open=Decimal("1"),
        high=Decimal("2"),
        low=Decimal("1"),
        close=Decimal("2"),
        volume=Decimal("10"),
        turnover=Decimal("20"),
        is_closed=is_closed,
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
    channel = (
        EventChannel.MARKET_KLINE
        if isinstance(payload, Candle)
        else EventChannel.MARKET_ORDERBOOK
    )
    return PlatformEvent(
        type=channel,
        event_id="evt-1",
        timestamp_utc=_NOW,
        source=EventSource.BYBIT,
        payload=payload,
    )


class _SessionContext:
    """Session context; blocks on входе только когда передан gate."""

    def __init__(self, gate: asyncio.Event | None) -> None:
        self._gate = gate

    async def __aenter__(self) -> object:
        if self._gate is not None:
            await self._gate.wait()
        return object()

    async def __aexit__(self, *args: object) -> bool:
        return False


class _SessionFactory:
    def __init__(self, gate: asyncio.Event | None = None) -> None:
        self._gate = gate
        self.calls = 0

    def __call__(self) -> _SessionContext:
        self.calls += 1
        return _SessionContext(self._gate)


def _persister(
    events: asyncio.Queue,
    session_factory: _SessionFactory,
    *,
    candle_repo: AsyncMock,
    metrics_repo: AsyncMock,
    write_queue_maxsize: int = 10,
    metrics_min_interval: float = 3600.0,
) -> MarketDataPersister:
    return MarketDataPersister(
        events,
        session_factory,  # type: ignore[arg-type]
        candle_repository=lambda session: candle_repo,
        metrics_repository=lambda session: metrics_repo,
        symbols=("BTCUSDT",),
        write_queue_maxsize=write_queue_maxsize,
        write_batch_size=10,
        flush_interval_seconds=0.05,
        metrics_min_interval_seconds=metrics_min_interval,
        imbalance_depth=5,
        cleanup_interval_seconds=3600.0,
        utc_now=lambda: _NOW,
    )


async def _wait_until(predicate: Any, timeout: float = 3.0) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not predicate():
        if loop.time() > deadline:
            pytest.fail("condition not reached within timeout")
        await asyncio.sleep(0.01)


async def test_persister_writes_closed_kline_to_repository() -> None:
    events: asyncio.Queue = asyncio.Queue()
    factory = _SessionFactory()
    candle_repo = AsyncMock(spec=CandleRepository)
    candle_repo.save_candles.return_value = 1
    metrics_repo = AsyncMock(spec=OrderBookMetricsRepository)
    persister = _persister(events, factory, candle_repo=candle_repo, metrics_repo=metrics_repo)
    candle = _candle("BTCUSDT", 1_700_000_000_000, is_closed=True)
    await events.put(_event(candle))

    task = asyncio.create_task(persister.run())
    await _wait_until(lambda: candle_repo.save_candles.await_count >= 1)
    await persister.stop()
    await task

    candle_repo.save_candles.assert_awaited_once_with([candle])
    assert persister.metrics.candles_written == 1
    assert persister.metrics.batches_flushed == 1


async def test_persister_ignores_unclosed_kline() -> None:
    events: asyncio.Queue = asyncio.Queue()
    factory = _SessionFactory()
    candle_repo = AsyncMock(spec=CandleRepository)
    metrics_repo = AsyncMock(spec=OrderBookMetricsRepository)
    persister = _persister(events, factory, candle_repo=candle_repo, metrics_repo=metrics_repo)
    await events.put(_event(_candle("BTCUSDT", 1_700_000_000_000, is_closed=False)))

    task = asyncio.create_task(persister.run())
    await _wait_until(lambda: persister.write_queue.empty() and events.empty())
    await persister.stop()
    await task

    candle_repo.save_candles.assert_not_awaited()


async def test_persister_throttles_orderbook_metrics_to_one_per_interval() -> None:
    events: asyncio.Queue = asyncio.Queue()
    factory = _SessionFactory()
    candle_repo = AsyncMock(spec=CandleRepository)
    metrics_repo = AsyncMock(spec=OrderBookMetricsRepository)
    metrics_repo.save_metrics.return_value = 1
    persister = _persister(events, factory, candle_repo=candle_repo, metrics_repo=metrics_repo)
    await events.put(_event(_book_update("BTCUSDT", 100, is_snapshot=True)))
    await events.put(_event(_book_update("BTCUSDT", 101, is_snapshot=False)))

    task = asyncio.create_task(persister.run())
    await _wait_until(lambda: persister.metrics.batches_flushed >= 1)
    await persister.stop()
    await task

    # Оба апдейта применены к книге, но метрики записаны только по первому.
    metrics_repo.save_metrics.assert_awaited_once()
    saved = metrics_repo.save_metrics.await_args.args[0]
    assert len(saved) == 1
    assert saved[0].symbol == "BTCUSDT"
    assert saved[0].mid_price == Decimal("100")


async def test_persister_orderbook_metrics_not_written_while_book_stale() -> None:
    events: asyncio.Queue = asyncio.Queue()
    factory = _SessionFactory()
    candle_repo = AsyncMock(spec=CandleRepository)
    metrics_repo = AsyncMock(spec=OrderBookMetricsRepository)
    persister = _persister(events, factory, candle_repo=candle_repo, metrics_repo=metrics_repo)
    # Дельта до снапшота: книга stale, метрик быть не должно.
    await events.put(_event(_book_update("BTCUSDT", 5, is_snapshot=False)))

    task = asyncio.create_task(persister.run())
    await _wait_until(lambda: events.empty())
    await persister.stop()
    await task

    metrics_repo.save_metrics.assert_not_awaited()


async def test_persister_write_queue_overflow_does_not_block_consumer() -> None:
    events: asyncio.Queue = asyncio.Queue()
    gate = asyncio.Event()  # писатель встанет на входе в сессию
    factory = _SessionFactory(gate)
    candle_repo = AsyncMock(spec=CandleRepository)
    candle_repo.save_candles.return_value = 1
    metrics_repo = AsyncMock(spec=OrderBookMetricsRepository)
    persister = _persister(
        events,
        factory,
        candle_repo=candle_repo,
        metrics_repo=metrics_repo,
        write_queue_maxsize=1,
    )
    for index in range(5):
        await events.put(_event(_candle("BTCUSDT", 1_700_000_000_000 + index, is_closed=True)))

    task = asyncio.create_task(persister.run())
    # Consumer должен разобрать все события, несмотря на заблокированного писателя.
    await _wait_until(lambda: events.empty() and persister.metrics.queue_overflows >= 1)
    overflows = persister.metrics.queue_overflows
    gate.set()
    await _wait_until(lambda: persister.metrics.candles_written >= 1)
    await persister.stop()
    await task

    assert overflows >= 1
    assert persister.metrics.candles_written >= 1
