"""In-memory fan-out событий по envelope PlatformEvent (T0.7) — broadcaster.

Каждый подписчик получает собственную bounded-очередь: один поток Bybit
обслуживает сколько угодно подписчиков (UI, алерты, логгеры) без отдельных
подключений к бирже. Котировочные каналы (market.ticker/kline/orderbook/trade)
проходят throttle 2–5/с на пару — параметр settings; события system.status и
будущие торговые/системные каналы throttle не проходят (приоритет).

Отставший подписатель не тормозит остальных: его переполненная очередь
получает drop конкретного события со счётчиком, соединение сохраняется.

Межпроцессная доставка в HTTP-процесс (T1.8): broadcaster живёт в stream
worker; backend-процесс получит события через отдельный bridge (кандидат —
Postgres LISTEN/NOTIFY, в стеке без новых зависимостей). Redis не вводится
(мастер-план).
"""

import asyncio
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any
from uuid import uuid4

from src.core.clock import UtcNow, system_utc_now
from src.domain.events import EventChannel, EventSource, PlatformEvent
from src.domain.market.models import ConnectionStatus

logger = logging.getLogger(__name__)

# Котировочные каналы: throttle per (канал, символ). Остальные каналы
# (system.status, account.balance, order.updated, execution.created, risk.alert,
# news.item, context.updated, decision.created) — приоритетные, без throttle.
_QUOTE_CHANNELS = frozenset(
    {
        EventChannel.MARKET_TICKER,
        EventChannel.MARKET_KLINE,
        EventChannel.MARKET_ORDERBOOK,
        EventChannel.MARKET_TRADE,
    }
)


@dataclass
class BroadcasterMetrics:
    """In-process counters; Prometheus export comes with the metrics layer."""

    published: int = 0
    quotes_throttled: int = 0
    subscriber_drops: int = 0


@dataclass
class Subscriber:
    """Одна подписка: именованная bounded-очередь событий."""

    name: str
    queue: "asyncio.Queue[PlatformEvent[Any]]"


class Broadcaster:
    """Pub/sub в памяти: publish -> fan-out по очередям подписчиков."""

    def __init__(
        self,
        *,
        quotes_throttle_per_second: float,
        subscriber_queue_maxsize: int = 1000,
        clock: Callable[[], float] = time.monotonic,
        utc_now: UtcNow = system_utc_now,
    ) -> None:
        if quotes_throttle_per_second <= 0:
            raise ValueError("quotes_throttle_per_second must be positive.")
        self._min_interval = 1.0 / quotes_throttle_per_second
        self._subscriber_queue_maxsize = subscriber_queue_maxsize
        self._clock = clock
        self._utc_now = utc_now
        self._subscribers: list[Subscriber] = []
        self._last_quote_at: dict[tuple[str, str], float] = {}
        self.metrics = BroadcasterMetrics()

    @property
    def subscriber_count(self) -> int:
        """Число активных подписчиков."""
        return len(self._subscribers)

    def subscribe(self, name: str) -> Subscriber:
        """Подписать очередь; читать события из subscriber.queue."""
        subscriber = Subscriber(
            name=name,
            queue=asyncio.Queue(maxsize=self._subscriber_queue_maxsize),
        )
        self._subscribers.append(subscriber)
        logger.info(
            "👥 Broadcaster: подписчик %s подключён (всего %s)",
            name,
            len(self._subscribers),
        )
        return subscriber

    def unsubscribe(self, subscriber: Subscriber) -> None:
        """Отсоединить подписчика; его очередь больше не наполняется."""
        if subscriber in self._subscribers:
            self._subscribers.remove(subscriber)
            logger.info("👋 Broadcaster: подписчик %s отключён", subscriber.name)

    def publish(self, event: PlatformEvent[Any]) -> None:
        """Fan-out события всем подписчикам; никогда не блокирует.

        Котировочные каналы проходят throttle per (канал, символ): лишние
        события отбрасываются со счётчиком (подписчикам нужна свежая цена,
        а не весь поток тиков). Для переполненной очереди подписчика событие
        пропускается (drop + счётчик), остальные подписчики не затрагиваются.
        """
        if not self._throttle_allows(event):
            self.metrics.quotes_throttled += 1
            return
        self.metrics.published += 1
        for subscriber in list(self._subscribers):
            if subscriber.queue.full():
                self.metrics.subscriber_drops += 1
                logger.warning(
                    "⚠️ Broadcaster: очередь подписчика %s переполнена, событие %s отброшено",
                    subscriber.name,
                    event.type.value,
                )
                continue
            subscriber.queue.put_nowait(event)

    # Блок приватных методов

    def _throttle_allows(self, event: PlatformEvent[Any]) -> bool:
        """True, если событие проходит throttle; приоритетные каналы — всегда."""
        if event.type not in _QUOTE_CHANNELS:
            return True
        key = (event.type.value, _event_symbol(event))
        now = self._clock()
        last = self._last_quote_at.get(key)
        if last is not None and (now - last) < self._min_interval:
            return False
        self._last_quote_at[key] = now
        return True


def _event_symbol(event: PlatformEvent[Any]) -> str:
    """Символ пары из payload; у котировочных каналов он всегда есть."""
    symbol = getattr(event.payload, "symbol", None)
    return symbol if isinstance(symbol, str) else ""


def build_status_event(
    status: ConnectionStatus, *, utc_now: UtcNow = system_utc_now
) -> PlatformEvent[Any]:
    """Обернуть ConnectionStatus в system.status envelope (источник system)."""
    return PlatformEvent(
        type=EventChannel.SYSTEM_STATUS,
        event_id=uuid4().hex,
        timestamp_utc=utc_now(),
        source=EventSource.SYSTEM,
        payload=status,
    )
