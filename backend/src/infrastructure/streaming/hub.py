"""StreamHub backend-процесса (T1.8): локальный fan-out для WS /api/v1/stream.

Собирается в lifespan: слушает bridge (NotifyListener, ADR-0003), разбирает
envelope и публикует в локальный Broadcaster (реюз T1.6 без изменения
контракта). WS-обработчики подписываются на очереди Broadcaster'а. Snapshot
для нового подключения собирается через StreamSnapshotProvider (ADR-0004).

Hub не держит сессий БД и не блокирует ресурсы: сессии открываются коротко
внутри snapshot-провайдера, asyncpg-соединение принадлежит слушателю.
Опциональный `observer` получает каждое разобранное событие после fan-out —
так M1-метрики (T1.9) наблюдают поток без отдельного подключения.
"""

import asyncio
import contextlib
import logging
from collections.abc import Callable
from typing import Any

from src.domain.events import PlatformEvent
from src.infrastructure.streaming.broadcaster import Broadcaster
from src.infrastructure.streaming.envelope_codec import parse_platform_event
from src.infrastructure.streaming.notify_bridge import NotifyListener
from src.services.stream_snapshot import SnapshotBundle, StreamSnapshotProvider

logger = logging.getLogger(__name__)


class StreamHub:
    """Точка входа streaming-слоя backend-процесса: relay + snapshot + fan-out."""

    def __init__(
        self,
        broadcaster: Broadcaster,
        snapshot_provider: StreamSnapshotProvider,
        listener: NotifyListener | None = None,
        observer: Callable[[PlatformEvent[Any]], None] | None = None,
    ) -> None:
        self.broadcaster = broadcaster
        self._snapshot_provider = snapshot_provider
        self._listener = listener
        self._observer = observer
        self._relay_task: asyncio.Task[None] | None = None
        self._listener_task: asyncio.Task[None] | None = None

    async def start(self) -> None:
        """Запустить relay bridge -> broadcaster (без слушателя — fan-out только)."""
        if self._listener is None or self._relay_task is not None:
            return
        self._listener_task = asyncio.create_task(
            self._listener.run(), name="stream-hub-notify-listener"
        )
        self._relay_task = asyncio.create_task(self._relay(), name="stream-hub-relay")
        logger.info("🚀 StreamHub запущен (relay bridge -> broadcaster)")

    async def stop(self) -> None:
        """Остановить relay и слушателя."""
        if self._listener is not None:
            await self._listener.stop()
        tasks = [task for task in (self._relay_task, self._listener_task) if task is not None]
        for task in tasks:
            task.cancel()
        for task in tasks:
            with contextlib.suppress(asyncio.CancelledError):
                await task
        self._relay_task = self._listener_task = None

    async def build_snapshot(self, symbols: list[str]) -> SnapshotBundle:
        """Собрать snapshot состояния для нового WS-подключения."""
        return await self._snapshot_provider.build(symbols)

    async def _relay(self) -> None:
        """Перекачка: NOTIFY payload -> PlatformEvent -> локальный broadcaster."""
        assert self._listener is not None
        while True:
            raw = await self._listener.events.get()
            try:
                event = parse_platform_event(raw)
            except ValueError:
                logger.warning("⚠️ StreamHub: нераспарсимое событие bridge, пропущено")
                self._listener.mark_gap("malformed")
                continue
            self.broadcaster.publish(event)
            if self._observer is not None:
                self._observer(event)
