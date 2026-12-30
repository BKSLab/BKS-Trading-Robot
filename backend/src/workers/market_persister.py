"""Потоковая запись рыночных данных из WS в БД (T1.5).

Consumer читает события из входной очереди (в stream worker её наполняет
MarketStatePipeline, T1.6) и делает только дешёвую работу: закрытые свечи
(kline с confirm=True) и метрики стакана кладутся в отдельную bounded-очередь
записи, писатель сливает её в БД батчами. Так запись в БД никогда не блокирует
обработку WS: при переполнении очереди сбрасывается самое старое событие
(счётчик overflow + предупреждение, как в ws_public).

Метрики стакана строятся по локальным книгам `LocalOrderBook` (T1.4) и пишутся
с throttle не чаще одного раза за интервал на символ — это агрегаты, а не тики.
Retention-очистка orderbook_metrics выполняется писателем периодически.
"""

import asyncio
import contextlib
import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.core.clock import UtcNow, system_utc_now
from src.domain.events import EventChannel, PlatformEvent
from src.domain.market.models import Candle, OrderBookMetrics
from src.domain.market.orderbook import (
    LocalOrderBook,
    OrderBookGapError,
    StaleOrderBookError,
)
from src.exceptions import RepositoryError
from src.services.ports.market_data import (
    CandleRepository as CandleRepositoryPort,
)
from src.services.ports.market_data import (
    OrderBookMetricsRepository as OrderBookMetricsRepositoryPort,
)

logger = logging.getLogger(__name__)

CandleRepositoryFactory = Callable[[AsyncSession], CandleRepositoryPort]
OrderBookMetricsRepositoryFactory = Callable[[AsyncSession], OrderBookMetricsRepositoryPort]


@dataclass
class PersisterMetrics:
    """In-process counters; Prometheus export comes with the metrics layer."""

    candles_written: int = 0
    metrics_written: int = 0
    batches_flushed: int = 0
    queue_overflows: int = 0
    write_errors: int = 0
    retention_cleanups: int = 0


class MarketDataPersister:
    """Consumer закрытых свечей и метрик стакана -> bounded-очередь -> БД."""

    def __init__(
        self,
        events: "asyncio.Queue[PlatformEvent[Any]]",
        session_factory: async_sessionmaker[AsyncSession],
        *,
        candle_repository: CandleRepositoryFactory,
        metrics_repository: OrderBookMetricsRepositoryFactory,
        symbols: tuple[str, ...] = (),
        write_queue_maxsize: int = 1000,
        write_batch_size: int = 100,
        flush_interval_seconds: float = 1.0,
        metrics_min_interval_seconds: float = 1.0,
        imbalance_depth: int = 5,
        metrics_retention: timedelta = timedelta(days=7),
        cleanup_interval_seconds: float = 3600.0,
        utc_now: UtcNow = system_utc_now,
    ) -> None:
        self._events = events
        self._session_factory = session_factory
        self._candle_repository = candle_repository
        self._metrics_repository = metrics_repository
        self._books = {symbol: LocalOrderBook(symbol) for symbol in symbols}
        self._write_batch_size = write_batch_size
        self._flush_interval = flush_interval_seconds
        self._metrics_min_interval = metrics_min_interval_seconds
        self._imbalance_depth = imbalance_depth
        self._metrics_retention = metrics_retention
        self._cleanup_interval = cleanup_interval_seconds
        self._utc_now = utc_now
        self._queue: asyncio.Queue[Candle | OrderBookMetrics] = asyncio.Queue(
            maxsize=write_queue_maxsize
        )
        self._last_metric_at: dict[str, float] = {}
        self._last_cleanup = self._utc_now()
        self.metrics = PersisterMetrics()
        self._stopping = False
        self._tasks: list[asyncio.Task[None]] = []

    @property
    def write_queue(self) -> "asyncio.Queue[Candle | OrderBookMetrics]":
        """Producer side of the bounded write queue (for tests/monitoring)."""
        return self._queue

    async def run(self) -> None:
        """Запустить consumer и писателя; завершается по stop()."""
        self._stopping = False
        self._tasks = [
            asyncio.create_task(self._consume_events(), name="persister-consume"),
            asyncio.create_task(self._write_loop(), name="persister-write"),
        ]
        try:
            await asyncio.gather(*self._tasks)
        except asyncio.CancelledError:
            # Штатная отмена дочерних задач из stop(); внешняя отмена
            # без stop() должна прервать run() как обычно.
            if not self._stopping:
                raise
        except Exception:
            logger.exception("❌ Market data persister task failed")
            raise

    async def stop(self) -> None:
        """Остановить consumer и писателя, слив остаток очереди в БД."""
        self._stopping = True
        for task in self._tasks:
            task.cancel()
        for task in self._tasks:
            with contextlib.suppress(asyncio.CancelledError):
                await task
        await self._flush_remaining()

    # Блок consumer'а событий WS

    async def _consume_events(self) -> None:
        while not self._stopping:
            event = await self._events.get()
            try:
                self._handle_event(event)
            except Exception:
                logger.exception("❌ Persister: failed to handle event %s", event.type)

    def _handle_event(self, event: PlatformEvent[Any]) -> None:
        if event.type == EventChannel.MARKET_KLINE and isinstance(event.payload, Candle):
            if event.payload.is_closed:
                self._enqueue(event.payload)
        elif event.type == EventChannel.MARKET_ORDERBOOK:
            self._handle_orderbook_update(event)

    def _handle_orderbook_update(self, event: PlatformEvent[Any]) -> None:
        update = event.payload
        book = self._books.get(update.symbol)
        if book is None:
            return  # символ вне отслеживаемого набора
        try:
            book.apply(update)
        except (StaleOrderBookError, OrderBookGapError) as error:
            # Штатная ситуация: ждём снапшота, книга восстановится сама (T1.4).
            logger.warning("⚠️ Persister: order book %s (%s)", update.symbol, error)
            return
        if not self._metrics_throttle_allows(update.symbol):
            return
        try:
            snapshot = book.snapshot()
        except StaleOrderBookError:
            return
        self._enqueue(
            OrderBookMetrics.from_order_book(snapshot, depth=self._imbalance_depth)
        )

    def _metrics_throttle_allows(self, symbol: str) -> bool:
        """True не чаще одного раза за metrics_min_interval на символ."""
        now = self._utc_now()
        last = self._last_metric_at.get(symbol)
        if last is not None and (now.timestamp() - last) < self._metrics_min_interval:
            return False
        self._last_metric_at[symbol] = now.timestamp()
        return True

    def _enqueue(self, item: Candle | OrderBookMetrics) -> None:
        if self._queue.full():
            with contextlib.suppress(asyncio.QueueEmpty):  # race guard
                self._queue.get_nowait()
            self.metrics.queue_overflows += 1
            logger.warning("⚠️ Persister write queue full; dropped the oldest item")
        self._queue.put_nowait(item)

    # Блок писателя в БД

    async def _write_loop(self) -> None:
        while not self._stopping:
            try:
                first = await asyncio.wait_for(self._queue.get(), timeout=self._flush_interval)
            except TimeoutError:
                continue
            batch = [first]
            while len(batch) < self._write_batch_size:
                try:
                    batch.append(self._queue.get_nowait())
                except asyncio.QueueEmpty:
                    break
            await self._flush(batch)
            await self._maybe_cleanup_retention()

    async def _flush(self, batch: list[Candle | OrderBookMetrics]) -> None:
        candles = [item for item in batch if isinstance(item, Candle)]
        metrics = [item for item in batch if isinstance(item, OrderBookMetrics)]
        try:
            async with self._session_factory() as session:
                if candles:
                    written = await self._candle_repository(session).save_candles(candles)
                    self.metrics.candles_written += written
                if metrics:
                    written = await self._metrics_repository(session).save_metrics(metrics)
                    self.metrics.metrics_written += written
        except RepositoryError:
            self.metrics.write_errors += 1
            logger.error("❌ Persister: batch flush failed; items lost for this batch")
            return
        self.metrics.batches_flushed += 1
        logger.info(
            "💾 Persister flushed batch: candles=%s metrics=%s",
            len(candles),
            len(metrics),
        )

    async def _flush_remaining(self) -> None:
        """Финальный слив остатка очереди при остановке."""
        batch: list[Candle | OrderBookMetrics] = []
        while True:
            try:
                batch.append(self._queue.get_nowait())
            except asyncio.QueueEmpty:
                break
        if batch:
            await self._flush(batch)

    async def _maybe_cleanup_retention(self) -> None:
        """Периодическая retention-очистка метрик стакана (T1.5, OPEN_QUESTIONS п.4)."""
        now = self._utc_now()
        if (now - self._last_cleanup).total_seconds() < self._cleanup_interval:
            return
        self._last_cleanup = now
        cutoff = now - self._metrics_retention
        try:
            async with self._session_factory() as session:
                deleted = await self._metrics_repository(session).delete_older_than(cutoff)
        except RepositoryError:
            logger.error("❌ Persister: retention cleanup failed")
            return
        self.metrics.retention_cleanups += 1
        logger.info(
            "🧹 Persister retention: removed %s orderbook_metrics rows older than %s",
            deleted,
            cutoff,
        )
