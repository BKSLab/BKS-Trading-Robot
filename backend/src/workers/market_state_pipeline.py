"""Pipeline оперативного состояния рынка (T1.6): WS -> cache -> broadcaster.

Единственный читатель `worker.events`: каждое событие применяется к
`MarketStateCache` (тикер, книга, сделки, свечи) и публикуется в `Broadcaster`
подписчикам. Для market.orderbook подписчикам уходит не сырая дельта, а
снимок локальной книги — payload соответствует контракту order_book.

Сырое событие дополнительно пересылается в очередь persister'а (T1.5) —
bounded, с политикой drop-oldest при переполнении, так что запись в БД не
блокирует обработку WS. Разрыв потока (смерть задачи) останавливает весь
worker через gather — это осознанно: потребители не должны молча отставать.

Исходящие события (включая system.status) стравливаются в broadcaster и
в `extra_sinks` — синхронные callback'и без блокировки (например,
NotifyPublisher bridge в backend-процесс, T1.8; трекер M1-метрик слушает
ту же ретрансляцию, T1.9).

По независимому от рыночного трафика расписанию pipeline публикует статус WS
через `status_provider`. Повторный heartbeat нужен и поздним LISTEN-подписчикам;
его last_message_at остаётся настоящим временем последнего сообщения WS.
"""

import asyncio
import contextlib
import logging
from collections.abc import Callable, Sequence
from typing import Any

from src.core.clock import UtcNow, system_utc_now
from src.domain.events import EventChannel, PlatformEvent
from src.domain.market.models import ConnectionState, ConnectionStatus, OrderBookUpdate
from src.domain.market.orderbook import StaleOrderBookError
from src.infrastructure.streaming.broadcaster import Broadcaster, build_status_event
from src.services.market_state import MarketStateCache

logger = logging.getLogger(__name__)

StatusProvider = Callable[[], ConnectionStatus | None]


class MarketStatePipeline:
    """Consumer WS-событий: обновляет кэш состояния и публикует fan-out."""

    def __init__(
        self,
        events: "asyncio.Queue[PlatformEvent[Any]]",
        cache: MarketStateCache,
        broadcaster: Broadcaster,
        *,
        persister_events: "asyncio.Queue[PlatformEvent[Any]] | None" = None,
        status_provider: StatusProvider | None = None,
        status_interval_seconds: float = 5.0,
        extra_sinks: Sequence[Callable[[PlatformEvent[Any]], None]] = (),
        utc_now: UtcNow = system_utc_now,
    ) -> None:
        self._events = events
        self._cache = cache
        self._broadcaster = broadcaster
        self._persister_events = persister_events
        self._status_provider = status_provider
        self._status_interval = status_interval_seconds
        self._extra_sinks = extra_sinks
        self._utc_now = utc_now
        self._last_status: ConnectionStatus | None = None
        self._stopping = False

    async def run(self) -> None:
        """Читать события; status deadline не сбрасывается активной очередью."""
        self._stopping = False
        loop = asyncio.get_running_loop()
        next_status_at = loop.time()
        while not self._stopping:
            if loop.time() >= next_status_at:
                self._publish_status_if_changed(heartbeat=True)
                next_status_at = loop.time() + self._status_interval
            try:
                event = await asyncio.wait_for(
                    self._events.get(), timeout=max(0.0, next_status_at - loop.time())
                )
            except TimeoutError:
                continue
            self._handle_event(event)

    async def stop(self) -> None:
        """Мягкий флаг остановки (основной механизм — отмена задачи)."""
        self._stopping = True

    # Блок обработки событий

    def _handle_event(self, event: PlatformEvent[Any]) -> None:
        """Применить событие к кэшу и опубликовать подписчикам."""
        self._cache.apply_event(event)
        outbound = self._outbound_event(event)
        if outbound is not None:
            self._publish_outbound(outbound)
        self._forward_to_persister(event)

    def _publish_outbound(self, event: PlatformEvent[Any]) -> None:
        """Событие подписчикам broadcaster'а и в extra_sinks (bridge и др.)."""
        self._broadcaster.publish(event)
        for sink in self._extra_sinks:
            sink(event)

    def _outbound_event(self, event: PlatformEvent[Any]) -> PlatformEvent[Any] | None:
        """Событие для подписчиков: дельта стакана заменяется снимком книги.

        None — событие подписчикам не отправляется (книга неживая, некуда
        публиковать снимок; persister'у сырое событие уходит в любом случае).
        """
        if event.type != EventChannel.MARKET_ORDERBOOK:
            return event
        symbol = getattr(event.payload, "symbol", None)
        if not isinstance(symbol, str):
            return event
        try:
            snapshot = self._cache.book_snapshot(symbol)
        except (StaleOrderBookError, KeyError):
            # Книга неживая (нет снапшота / разрыв): восстановит следующий
            # снапшот (движок T1.4), подписчикам сейчас нечего слать.
            return None
        if isinstance(event.payload, OrderBookUpdate) and event.payload.is_snapshot:
            snapshot = snapshot.model_copy(update={"is_snapshot": True})
        return event.model_copy(update={"payload": snapshot})

    def _forward_to_persister(self, event: PlatformEvent[Any]) -> None:
        """Переслать сырое событие persister'у; при переполнении — drop oldest."""
        queue = self._persister_events
        if queue is None:
            return
        if queue.full():
            with contextlib.suppress(asyncio.QueueEmpty):  # race guard
                queue.get_nowait()
            logger.warning(
                "⚠️ Market state pipeline: очередь записи переполнена, старейшее событие отброшено"
            )
        queue.put_nowait(event)

    # Блок статусов подключения

    def _publish_status_if_changed(self, *, heartbeat: bool = False) -> None:
        """Опубликовать изменённый статус или плановый heartbeat без нового WS времени."""
        if self._status_provider is None:
            return
        status = self._status_provider()
        if status is None:
            return
        # The worker mutates last_message_at in place. Published events and the
        # previous version must retain the facts observed at their own creation.
        status = status.model_copy(deep=True)
        self._cache.update_connection(status)
        if status.state != ConnectionState.CONNECTED:
            # Разрыв/просадка потока: книги нельзя считать живыми, пока
            # следующий снапшот после переподписки их не восстановит (T1.9).
            self._cache.mark_books_stale()
        if status == self._last_status and not heartbeat:
            return
        self._last_status = status
        self._publish_outbound(build_status_event(status, utc_now=self._utc_now))
        logger.info(
            "📶 System status: %s -> %s",
            status.component,
            status.state.value,
        )
