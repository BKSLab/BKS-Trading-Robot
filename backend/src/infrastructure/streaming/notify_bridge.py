"""Bridge worker -> backend через Postgres LISTEN/NOTIFY (ADR-0003, T1.8).

Worker публикует envelope PlatformEvent JSON в канал NOTIFY; backend слушает
и раздаёт локальным подписчикам. Ограничения Postgres учтены:

- payload NOTIFY ограничен ~8KB: стакан обрезается до топ-N уровней
  (настройка `STREAMING_NOTIFY_ORDERBOOK_LEVELS`), события, которые и после
  этого не влезают, пропускаются со счётчиком и предупреждением (молча
  терять нельзя, но и канал ломать нельзя) — UI догружает полную глубину
  через REST orderbook;
- NOTIFY доставляется только на commit: писатель шлёт батчем в одной
  транзакции (`engine.begin`);
- слушатель переподключается с backoff и не блокирует старт backend-процесса
  без PostgreSQL (паттерн main.py lifespan).
"""

import asyncio
import contextlib
import logging
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any
from uuid import uuid4

import asyncpg
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncEngine

from src.domain.events import EventChannel, PlatformEvent
from src.domain.market.models import OrderBook

logger = logging.getLogger(__name__)

# Запас под служебные поля envelope (~8KB лимит NOTIFY).
_MAX_PAYLOAD_BYTES = 7500

# Каналы, которые нельзя терять даже при переполнении очереди.
_PRIORITY_CHANNELS = frozenset(
    {
        EventChannel.SYSTEM_STATUS,
        EventChannel.RISK_ALERT,
        EventChannel.ORDER_UPDATED,
        EventChannel.EXECUTION_CREATED,
        EventChannel.ACCOUNT_BALANCE,
    }
)
_PRIORITY_CHANNEL_VALUES = frozenset(channel.value for channel in _PRIORITY_CHANNELS)

_RECONNECT_INITIAL_SECONDS = 1.0
_RECONNECT_MAX_SECONDS = 30.0
_MARKET_GAP_PREFIX = "bks-market-gap-v1:"
_PUBLISHER_GAPS = frozenset(
    {
        "publisher_started",
        "publisher_overflow",
        "publisher_oversize",
        "publisher_flush_failed",
    }
)


@dataclass
class NotifyPublisherMetrics:
    """In-process counters; Prometheus export comes with the metrics layer."""

    published: int = 0
    queue_overflows: int = 0
    payload_too_large: int = 0


class NotifyPublisher:
    """Пишущая сторона bridge: события -> NOTIFY (батчами, в отдельной задаче)."""

    def __init__(
        self,
        engine: AsyncEngine,
        *,
        channel: str,
        queue_maxsize: int = 5000,
        orderbook_levels: int = 20,
        max_payload_bytes: int = _MAX_PAYLOAD_BYTES,
        track_market_continuity: bool = True,
    ) -> None:
        self._engine = engine
        self._channel = channel
        self._orderbook_levels = orderbook_levels
        self._max_payload_bytes = max_payload_bytes
        self._maxsize = queue_maxsize
        self._pending: deque[tuple[str, str]] = deque()
        self._wakeup = asyncio.Event()
        self.metrics = NotifyPublisherMetrics()
        self._stopping = False
        self._track_market_continuity = track_market_continuity
        self._market_gaps: set[str] = set()

    def publish(self, event: PlatformEvent[Any]) -> None:
        """Принять событие в очередь; никогда не блокирует (drop-oldest).

        При переполнении сначала вытесняется старейшее котировочное событие;
        при отсутствии таковых — старейшее любое (очередь 5000+, ситуация
        экстремальная и считается метрикой).
        """
        payload = self._serialize(event)
        if payload is None:
            self._mark_gap("publisher_oversize")
            self._wakeup.set()
            return
        if len(self._pending) >= self._maxsize:
            self._drop_oldest_quote()
            self._mark_gap("publisher_overflow")
            self.metrics.queue_overflows += 1
            logger.warning("⚠️ Notify publisher: очередь переполнена, событие вытеснено")
        self._pending.append((event.type.value, payload))
        self._wakeup.set()

    async def run(self) -> None:
        """Слить очередь в NOTIFY батчами; завершается по stop()."""
        self._stopping = False
        self._mark_gap("publisher_started")
        while not self._stopping or self._pending or self._market_gaps:
            self._wakeup.clear()
            if self._pending or self._market_gaps:
                try:
                    await self._flush(self._take_batch())
                except (SQLAlchemyError, OSError) as error:
                    if not self._track_market_continuity or self._stopping:
                        raise
                    # The failed batch cannot prove delivery. Reset before the next batch
                    # without replaying notifications from a possibly committed transaction.
                    self._mark_gap("publisher_flush_failed")
                    logger.warning("Market notify delivery failed (%s)", type(error).__name__)
                    await asyncio.sleep(_RECONNECT_INITIAL_SECONDS)
                continue
            try:
                await asyncio.wait_for(self._wakeup.wait(), timeout=0.5)
            except TimeoutError:
                continue

    def _mark_gap(self, reason: str) -> None:
        if self._track_market_continuity:
            self._market_gaps.add(reason)

    async def stop(self) -> None:
        """Остановить писатель после финального слива."""
        self._stopping = True
        self._wakeup.set()

    # Блок приватных методов

    def _take_batch(self, size: int = 100) -> list[tuple[str, str]]:
        """Забрать до `size` событий из очереди."""
        batch = list(self._pending)[:size]
        for _ in batch:
            self._pending.popleft()
        return batch

    def _drop_oldest_quote(self) -> None:
        """Вытеснить старейшее котировочное событие; иначе старейшее любое."""
        for item in self._pending:
            if item[0] not in _PRIORITY_CHANNEL_VALUES:
                self._pending.remove(item)
                return
        self._pending.popleft()

    def _serialize(self, event: PlatformEvent[Any]) -> str | None:
        """Envelope -> JSON; стакан обрезается, oversized пропускается со счётчиком."""
        outbound = event
        if isinstance(event.payload, OrderBook):
            outbound = event.model_copy(
                update={
                    "payload": event.payload.model_copy(
                        update={
                            "bids": event.payload.bids[: self._orderbook_levels],
                            "asks": event.payload.asks[: self._orderbook_levels],
                        }
                    )
                }
            )
        payload = outbound.model_dump_json()
        if len(payload.encode("utf-8")) > self._max_payload_bytes:
            self.metrics.payload_too_large += 1
            logger.warning(
                "⚠️ Notify publisher: payload %s больше лимита NOTIFY, событие пропущено",
                event.type.value,
            )
            return None
        self.metrics.published += 1
        return payload

    async def _flush(self, batch: list[tuple[str, str]]) -> None:
        """Один батч NOTIFY в одной транзакции (доставка только на commit)."""
        gaps = sorted(self._market_gaps)
        self._market_gaps.clear()
        async with self._engine.begin() as connection:
            # Gap markers use a reserved transport frame outside the bounded event deque.
            # Send them first so buffered observations cannot bridge a known loss.
            frames = [f"{_MARKET_GAP_PREFIX}{reason}:{uuid4().hex}" for reason in gaps] + [
                payload for _, payload in batch
            ]
            for payload in frames:
                await connection.execute(
                    text("SELECT pg_notify(:channel, :payload)"),
                    {"channel": self._channel, "payload": payload},
                )


class NotifyListener:
    """Слушающая сторона bridge: LISTEN на канал, raw payload -> очередь.

    Переподключение с backoff; события доступны как строки JSON из очереди
    `events` — разбор до PlatformEvent делает StreamHub (backend-процесс).
    """

    def __init__(
        self,
        dsn: str,
        *,
        channel: str,
        queue_maxsize: int = 10_000,
        on_gap: Callable[[str], None] | None = None,
    ) -> None:
        self._dsn = dsn
        self._channel = channel
        self.events: asyncio.Queue[str] = asyncio.Queue(maxsize=queue_maxsize)
        self.connected = asyncio.Event()
        self._stop_requested = asyncio.Event()
        self._interrupt: asyncio.Event | None = None
        self._on_gap = on_gap
        self.queue_overflows = 0

    async def run(self) -> None:
        """Слушать канал до stop(); разрывы переживаются с backoff."""
        self._stop_requested.clear()
        backoff = _RECONNECT_INITIAL_SECONDS
        while not self._stop_requested.is_set():
            connection: asyncpg.Connection | None = None
            try:
                connection = await asyncpg.connect(self._dsn, timeout=5)
                if await self._listen(connection):
                    backoff = _RECONNECT_INITIAL_SECONDS
            except asyncio.CancelledError:
                raise
            except Exception as error:
                if not self._stop_requested.is_set():
                    logger.warning(
                        "Notify listener disconnected (%s), retry in %.1fs",
                        type(error).__name__,
                        backoff,
                    )
            finally:
                if connection is not None:
                    with contextlib.suppress(Exception):
                        await connection.close(timeout=3)
            if self._stop_requested.is_set():
                break
            try:
                await asyncio.wait_for(self._stop_requested.wait(), timeout=backoff)
            except TimeoutError:
                backoff = min(backoff * 2, _RECONNECT_MAX_SECONDS)
        logger.info("🔌 Notify listener остановлен")

    async def stop(self) -> None:
        """Остановить слушателя (текущее соединение закроется из finally)."""
        self._stop_requested.set()
        if self._interrupt is not None:
            self._interrupt.set()

    def mark_gap(self, reason: str) -> None:
        if self._on_gap is not None:
            self._on_gap(reason)

    async def _listen(self, connection: asyncpg.Connection) -> bool:
        """Подписаться на канал и копить payload в очередь."""
        interrupted = asyncio.Event()
        self._interrupt = interrupted

        def disconnected() -> None:
            if self.connected.is_set():
                self.connected.clear()
                self.mark_gap("listener_disconnected")

        def on_termination(_connection: asyncpg.Connection) -> None:
            if self._interrupt is interrupted:
                disconnected()
                interrupted.set()

        def on_notify(_conn: Any, _pid: int, _channel: str, payload: str) -> None:
            if (
                self._interrupt is interrupted
                and self.connected.is_set()
                and not connection.is_closed()
            ):
                self._enqueue(payload)

        connection.add_termination_listener(on_termination)
        try:
            if self._stop_requested.is_set() or connection.is_closed():
                return False
            await connection.add_listener(self._channel, on_notify)
            if interrupted.is_set() or connection.is_closed():
                return False
            self.mark_gap("listener_connected")
            self.connected.set()
            logger.info("Notify listener subscribed to %s", self._channel)
            await interrupted.wait()
            return True
        finally:
            self._interrupt = None
            connection.remove_termination_listener(on_termination)
            disconnected()

    def _enqueue(self, payload: str) -> None:
        """Callback asyncpg: положить payload, не блокируя протокол."""
        if payload.startswith(_MARKET_GAP_PREFIX):
            reason, separator, _ = payload.removeprefix(_MARKET_GAP_PREFIX).partition(":")
            self.mark_gap(reason if separator and reason in _PUBLISHER_GAPS else "malformed")
            return
        if self.events.full():
            with contextlib.suppress(asyncio.QueueEmpty):
                self.events.get_nowait()
            self.queue_overflows += 1
            self.mark_gap("listener_overflow")
            logger.warning("⚠️ Notify listener: очередь переполнена, старейшее событие отброшено")
        self.events.put_nowait(payload)
