"""Private stream worker process: `python -m src.workers.private_stream_worker`.

Отдельный процесс (docker-compose сервис `private-stream-worker`), владеющий
приватным Bybit WS-подключением: `order.spot` / `execution.spot` / `wallet`
(T2.3, spec §5.2–5.3, ADR-0002 §3). Торговых действий здесь нет — только
чтение потока, durable-журналирование и сверка.

Поток данных:

    PrivateStreamWorker.events (bounded, backpressure)
        -> PrivateStreamProcessor: durable-журнал private_stream_events
           (вставка ДО обработки, уникальный ключ события), затем обработка
           в торговый журнал (fills дедуплицируются по execId, заявки —
           upsert по orderLinkId) и mark_processed.

Восстановление (fault-приёмка T2.3):

- повторная доставка события: `record_event` ON CONFLICT DO NOTHING →
  повтор целиком пропускается; даже при гонке идемпотентность закрывают
  уникальный `exec_id` в `fills` и upsert `exchange_orders`;
- рестарт между приёмом и обработкой: на старте `recover_pending()`
  докручивает строки `processed_at IS NULL`;
- обрыв → reconnect → `on_resync`: REST-сверка `open_orders` +
  `executions(since=now-lookback)` по всем отслеживаемым символам;
  пропущенные fills поднимаются теми же идемпотентными записями.

В paper-режиме у платформы нет биржевого счёта: процесс логирует это и
завершается (сервис docker-compose при этом не падает, restart: unless-stopped
не крутит его вхолостую — main возвращается до запуска циклов).
"""

import asyncio
import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Any, cast

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.core.clock import UtcNow, system_utc_now
from src.core.logging import setup_logging
from src.core.settings import Settings, TradingMode, get_settings
from src.db.session import async_session_factory, engine
from src.domain.common import TradingEnvironment
from src.exceptions import NotFoundError
from src.infrastructure.bybit.auth import BybitRequestSigner
from src.infrastructure.bybit.client import BybitHttpClient
from src.infrastructure.bybit.errors import BybitApiError
from src.infrastructure.bybit.mappers import map_exchange_order, map_fill
from src.infrastructure.bybit.orders import BybitOrderClient
from src.infrastructure.bybit.private_clients import execution_signer
from src.infrastructure.bybit.ws_private import (
    PrivateStreamMessage,
    PrivateStreamWorker,
    event_dedup_key,
)
from src.infrastructure.persistence.repositories.private_stream import (
    PrivateStreamEventRepository,
)
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from src.infrastructure.streaming.notify_bridge import NotifyPublisher
from src.services.ports.trading import (
    PrivateStreamEventLog as PrivateStreamEventLogPort,
)
from src.services.ports.trading import (
    TradingJournalRepository as TradingJournalRepositoryPort,
)
from src.services.private_stream_health import PrivateStreamHealthRelay
from src.services.time_sync import VerifiedExchangeClock
from src.services.trading.lifecycle import OrderLifecycleService

logger = logging.getLogger(__name__)

EventLogFactory = Callable[[AsyncSession], PrivateStreamEventLogPort]
JournalFactory = Callable[[AsyncSession], TradingJournalRepositoryPort]


@dataclass
class ProcessorMetrics:
    """In-process counters; Prometheus export comes with the metrics layer."""

    events_processed: int = 0
    duplicates_skipped: int = 0
    bad_events: int = 0
    write_errors: int = 0
    unknown_orders_skipped: int = 0
    recovered: int = 0
    reconciles: int = 0
    reconcile_errors: int = 0


class PrivateStreamProcessor:
    """Durable-журнал + идемпотентная обработка событий приватного потока.

    Никаких торговых действий: только запись в журнал. Событие фиксируется
    в `private_stream_events` до обработки; `processed_at` ставится после, так
    что рестарт между этими шагами восстанавливается `recover_pending()`.
    """

    def __init__(
        self,
        events: "asyncio.Queue[PrivateStreamMessage]",
        session_factory: async_sessionmaker[AsyncSession],
        *,
        event_log: EventLogFactory,
        journal: JournalFactory,
        environment: TradingEnvironment | None = None,
        utc_now: UtcNow = system_utc_now,
    ) -> None:
        self._events = events
        self._session_factory = session_factory
        self._event_log = event_log
        self._journal = journal
        self._environment = environment
        self._utc_now = utc_now
        self.metrics = ProcessorMetrics()
        self._stopping = False

    async def run(self) -> None:
        """Читать очередь worker'а и обрабатывать события до stop()."""
        while not self._stopping:
            message = await self._events.get()
            await self.process_message(message)

    async def stop(self) -> None:
        """Остановить consumer (очередь после stop() не читается)."""
        self._stopping = True

    async def process_message(self, message: PrivateStreamMessage) -> None:
        """Journal-first обработка одного конверта события (спека §5.3)."""
        for item in message.data:
            key = event_dedup_key(message.topic, item, message.exchange_time)
            if key is None:
                self.metrics.bad_events += 1
                logger.warning(
                    "⚠️ Private stream: %s event without dedup key dropped", message.topic
                )
                continue
            async with self._session_factory() as session:
                inserted = await self._event_log(session).record_event(
                    event_key=key,
                    topic=message.topic,
                    payload=item,
                    received_at=message.received_at,
                )
                if not inserted:
                    # Уже журналировали (повторная доставка/рестарт/сверка):
                    # состояние не меняем — повторная обработка невозможна.
                    self.metrics.duplicates_skipped += 1
                    continue
                await self._process_item(session, message.topic, item, message.received_at)
                await self._event_log(session).mark_processed(key, processed_at=self._utc_now())
                self.metrics.events_processed += 1

    async def recover_pending(self, *, limit: int = 500) -> int:
        """Докрутить события, полученные до рестарта (processed_at IS NULL).

        Идемпотентность повторной обработки закрыта dedup-ключами журнала,
        уникальным exec_id в fills и upsert exchange_orders: докрутка может
        наложиться на live-поток и на повторную сверку без эффекта.
        """
        async with self._session_factory() as session:
            pending = await self._event_log(session).pending_events(limit=limit)
        for event in pending:
            async with self._session_factory() as session:
                await self._process_item(session, event.topic, event.payload, event.received_at)
                await self._event_log(session).mark_processed(
                    event.event_key, processed_at=self._utc_now()
                )
                self.metrics.recovered += 1
        if pending:
            logger.info("🩹 Private stream: recovered %s pending events", len(pending))
        return len(pending)

    async def reconcile(
        self,
        *,
        order_client: BybitOrderClient,
        since_ms: int | None,
        symbols: tuple[str, ...],
    ) -> None:
        """REST-сверка после обрыва: open orders + executions за окно (§5.3).

        Теми же идемпотентными записями, что и live-поток: повторные сверки
        и наложение на догоняющий WS не меняют состояние дважды.
        """
        self.metrics.reconciles += 1
        for symbol in symbols:
            try:
                orders = await order_client.open_orders(symbol)
                fills = await order_client.executions(symbol, since_ms)
            except BybitApiError as error:
                self.metrics.reconcile_errors += 1
                logger.error(
                    "❌ Reconcile %s failed (%s); continuing with next symbol", symbol, error
                )
                continue
            async with self._session_factory() as session:
                journal = self._journal(session)
                lifecycle = OrderLifecycleService(
                    journal, environment=self._environment, utc_now=self._utc_now
                )
                for order in orders:
                    try:
                        await lifecycle.apply_observation(order.order_link_id, order)
                    except NotFoundError:
                        self.metrics.unknown_orders_skipped += 1
                for fill in fills:
                    if fill.order_link_id is None:
                        continue
                    try:
                        await lifecycle.apply_observation(fill.order_link_id, fills=[fill])
                    except NotFoundError:
                        self.metrics.unknown_orders_skipped += 1
        logger.info("🔁 Private stream: reconciled symbols=%s", ",".join(symbols))

    # Блок обработки одного элемента

    async def _process_item(
        self,
        session: AsyncSession,
        topic: str,
        item: dict[str, Any],
        received_at: datetime,
    ) -> None:
        """Записать элемент события в торговый журнал (идемпотентно)."""
        journal = self._journal(session)
        lifecycle = OrderLifecycleService(
            journal, environment=self._environment, utc_now=self._utc_now
        )
        try:
            if topic == "execution":
                fill = map_fill(item, observed_at=received_at)
                if fill.order_link_id is not None:
                    try:
                        await lifecycle.apply_observation(fill.order_link_id, fills=[fill])
                    except NotFoundError:
                        self.metrics.unknown_orders_skipped += 1
            elif topic == "order":
                order = map_exchange_order(item)
                try:
                    await lifecycle.apply_observation(order.order_link_id, order)
                except NotFoundError:
                    self.metrics.unknown_orders_skipped += 1
                    logger.info(
                        "📭 Private stream: order %s without platform intent skipped",
                        order.order_id,
                    )
            # wallet: таблицы балансов в MVP нет — событие журналируется raw,
            # балансы сверяются с REST по запросу (spec §5.2 «сверять с REST»).
        except (BybitApiError, ValueError, KeyError):
            # Битый payload: raw остаётся в журнале, повторная обработка
            # бессмысленна — mark_processed всё равно будет поставлен.
            self.metrics.write_errors += 1
            logger.exception("⚠️ Private stream: failed to process %s event", topic)


def _signer_for(
    settings: Settings, *, clock: VerifiedExchangeClock | None = None
) -> BybitRequestSigner:
    """Ключи и подпись строго окружения, заданного trading_mode (ADR-0002)."""
    return execution_signer(settings.bybit, clock=clock)


async def main() -> None:
    setup_logging()
    settings = get_settings()
    if settings.bybit.trading_mode == TradingMode.PAPER:
        # Paper-режим не имеет биржевого счёта: приватного потока нет.
        logger.info("📡 Private stream worker: paper mode, nothing to do")
        return

    http = BybitHttpClient.for_environment(
        settings.bybit.environment,
        timeout_seconds=settings.bybit.bybit_http_timeout_seconds,
        max_concurrency=settings.bybit.bybit_http_max_concurrency,
    )
    signer = _signer_for(settings, clock=http.exchange_clock)
    order_client = BybitOrderClient(
        http, signer, max_pages=settings.bybit.bybit_private_rest_max_pages
    )
    symbols = settings.bybit.bybit_tracked_symbols
    lookback_ms = settings.bybit.bybit_private_reconcile_lookback_seconds * 1000

    processor: PrivateStreamProcessor  # resync вызывается после присваивания

    async def resync() -> None:
        """Сверка после каждого (пере)подключения: окно = lookback назад."""
        since_ms = int(system_utc_now().timestamp() * 1000) - lookback_ms
        await processor.reconcile(order_client=order_client, since_ms=since_ms, symbols=symbols)

    worker = PrivateStreamWorker(
        settings.bybit.environment.ws_private_url,
        signer,
        queue_maxsize=settings.bybit.bybit_ws_queue_maxsize,
        ping_interval_seconds=settings.bybit.bybit_ws_ping_interval_seconds,
        watchdog_timeout_seconds=settings.bybit.bybit_ws_watchdog_timeout_seconds,
        on_resync=resync,
    )
    processor = PrivateStreamProcessor(
        worker.events,
        async_session_factory,
        event_log=PrivateStreamEventRepository,
        journal=TradingJournalRepository,
        environment=cast(TradingEnvironment, settings.bybit.trading_mode.value),
    )

    logger.info(
        "📡 Private stream worker starting (mode=%s, symbols=%s)",
        settings.bybit.trading_mode,
        ",".join(symbols),
    )
    # Рестарт между приёмом и обработкой: сначала докрутка durable-журнала.
    await processor.recover_pending()
    publisher = NotifyPublisher(
        engine,
        channel=settings.streaming.streaming_notify_channel,
        queue_maxsize=settings.streaming.streaming_notify_queue_maxsize,
        orderbook_levels=settings.streaming.streaming_notify_orderbook_levels,
        track_market_continuity=False,
    )
    health_relay = PrivateStreamHealthRelay(
        lambda: worker.status,
        publisher.publish,
        environment=cast(TradingEnvironment, settings.bybit.trading_mode.value),
        interval_seconds=settings.streaming.streaming_status_interval_seconds,
    )
    try:
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(worker.run())
            tasks.create_task(processor.run())
            tasks.create_task(publisher.run())
            tasks.create_task(health_relay.run())
    except KeyboardInterrupt:  # pragma: no cover - process shutdown
        logger.info("🛑 Private stream worker shutting down")
    finally:
        await processor.stop()
        await worker.stop()
        await publisher.stop()
        await http.aclose()
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
