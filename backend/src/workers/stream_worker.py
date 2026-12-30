"""Market data stream worker process: `python -m src.workers.stream_worker`.

Separate process (docker-compose service `market-stream-worker`) owning the
public Bybit WS connection, so the API process never runs trading-adjacent
long-lived loops (spec §2).

Поток данных (T1.6):
    worker.events (bounded)
        -> MarketStatePipeline: кэш состояния + Broadcaster (fan-out
           подписчикам, throttle котировок, system.status по изменению)
        -> очередь MarketDataPersister (T1.5): запись закрытых свечей и
           метрик стакана в БД батчами, отдельная bounded-очередь записи.

Восстановление состояния (тикер/стакан из REST, свечи из БД) стартует
отдельной задачей и не блокирует приём WS; до восстановления кэш stale.
"""

import asyncio
import logging
from datetime import timedelta
from typing import Any

import httpx

from src.core.logging import setup_logging
from src.core.settings import Settings, get_settings
from src.db.session import async_session_factory, engine
from src.domain.events import PlatformEvent
from src.infrastructure.bybit.client import BybitHttpClient
from src.infrastructure.bybit.rest import BybitRestClient
from src.infrastructure.bybit.ws_public import PublicStreamWorker
from src.infrastructure.persistence.repositories.market_data import (
    CandleRepository,
    OrderBookMetricsRepository,
)
from src.infrastructure.streaming.broadcaster import Broadcaster
from src.infrastructure.streaming.notify_bridge import NotifyPublisher
from src.services.market_state import MarketStateCache, MarketStateRestore
from src.workers.market_persister import MarketDataPersister
from src.workers.market_state_pipeline import MarketStatePipeline

logger = logging.getLogger(__name__)


def build_persister(
    settings: Settings, events: "asyncio.Queue[PlatformEvent[Any]]"
) -> MarketDataPersister:
    """Собрать persister с лимитами из настроек (composition root воркера)."""
    market_data = settings.market_data
    return MarketDataPersister(
        events,
        async_session_factory,
        candle_repository=CandleRepository,
        metrics_repository=OrderBookMetricsRepository,
        symbols=settings.bybit.bybit_tracked_symbols,
        write_queue_maxsize=market_data.market_data_write_queue_maxsize,
        write_batch_size=market_data.market_data_write_batch_size,
        flush_interval_seconds=market_data.market_data_write_flush_interval_seconds,
        metrics_min_interval_seconds=(
            market_data.market_data_orderbook_metrics_min_interval_seconds
        ),
        imbalance_depth=market_data.market_data_orderbook_metrics_imbalance_depth,
        metrics_retention=timedelta(
            days=market_data.market_data_orderbook_metrics_retention_days
        ),
        cleanup_interval_seconds=(
            market_data.market_data_orderbook_metrics_cleanup_interval_seconds
        ),
    )


def build_broadcaster(settings: Settings) -> Broadcaster:
    """Собрать broadcaster с throttle котировок из настроек."""
    streaming = settings.streaming
    return Broadcaster(
        quotes_throttle_per_second=streaming.streaming_quotes_throttle_per_second,
        subscriber_queue_maxsize=streaming.streaming_subscriber_queue_maxsize,
    )


async def main() -> None:
    setup_logging()
    settings = get_settings()
    # Public streams come from the mainnet address even in demo (ADR-0002).
    worker = PublicStreamWorker(
        settings.bybit.environment.ws_public_url,
        settings.bybit.bybit_tracked_symbols,
        queue_maxsize=settings.bybit.bybit_ws_queue_maxsize,
        ping_interval_seconds=settings.bybit.bybit_ws_ping_interval_seconds,
        watchdog_timeout_seconds=settings.bybit.bybit_ws_watchdog_timeout_seconds,
    )
    persister_events: asyncio.Queue[PlatformEvent[Any]] = asyncio.Queue(
        maxsize=settings.bybit.bybit_ws_queue_maxsize
    )
    persister = build_persister(settings, persister_events)
    cache = MarketStateCache(
        settings.bybit.bybit_tracked_symbols,
        max_trades=settings.market_data.market_data_recent_trades_maxlen,
    )
    broadcaster = build_broadcaster(settings)
    publisher = NotifyPublisher(
        engine,
        channel=settings.streaming.streaming_notify_channel,
        queue_maxsize=settings.streaming.streaming_notify_queue_maxsize,
        orderbook_levels=settings.streaming.streaming_notify_orderbook_levels,
    )
    pipeline = MarketStatePipeline(
        worker.events,
        cache,
        broadcaster,
        persister_events=persister_events,
        status_provider=lambda: worker.status,
        status_interval_seconds=settings.streaming.streaming_status_interval_seconds,
        extra_sinks=(publisher.publish,),
    )

    http = httpx.AsyncClient(
        base_url=settings.bybit.environment.rest_base_url,
        timeout=settings.bybit.bybit_http_timeout_seconds,
    )
    restore = MarketStateRestore(
        BybitRestClient(
            BybitHttpClient(http),
            max_kline_pages=settings.bybit.bybit_klines_max_pages,
        ),
        async_session_factory,
        CandleRepository,
        candle_limit=settings.market_data.market_data_restore_candles_limit,
    )
    restore_task = asyncio.create_task(
        restore.restore(cache, settings.bybit.bybit_tracked_symbols)
    )

    logger.info(
        "📡 Market stream worker starting (mode=%s, symbols=%s)",
        settings.bybit.trading_mode,
        ",".join(settings.bybit.bybit_tracked_symbols),
    )
    try:
        await asyncio.gather(worker.run(), persister.run(), pipeline.run(), publisher.run())
    except KeyboardInterrupt:  # pragma: no cover - process shutdown
        logger.info("🛑 Market stream worker shutting down")
    finally:
        restore_task.cancel()
        publisher_task_cancel = asyncio.create_task(_stop_publisher(publisher))
        await persister.stop()
        await worker.stop()
        await publisher_task_cancel
        await http.aclose()


async def _stop_publisher(publisher: NotifyPublisher) -> None:
    """Мягкая остановка писателя bridge с финальным сливом очереди."""
    await publisher.stop()


if __name__ == "__main__":
    asyncio.run(main())
