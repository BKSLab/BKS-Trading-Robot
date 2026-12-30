"""Публикация настоящего private WS heartbeat в межпроцессный bridge (T2.10)."""

import asyncio
from collections.abc import Callable
from typing import Any
from uuid import uuid4

from src.core.clock import UtcNow, system_utc_now
from src.domain.common import TradingEnvironment
from src.domain.events import EventChannel, EventSource, PlatformEvent
from src.domain.market.models import ConnectionStatus


class PrivateStreamHealthRelay:
    """Периодический status; время публикации не заменяет last_message_at."""

    def __init__(
        self,
        status_provider: Callable[[], ConnectionStatus],
        publish: Callable[[PlatformEvent[Any]], None],
        *,
        environment: TradingEnvironment,
        interval_seconds: float,
        utc_now: UtcNow = system_utc_now,
    ) -> None:
        if interval_seconds <= 0:
            raise ValueError("interval_seconds must be positive.")
        self._status_provider = status_provider
        self._publish = publish
        self._environment = environment
        self._interval = interval_seconds
        self._utc_now = utc_now

    def publish_once(self) -> None:
        """Копировать текущий статус, не продлевая heartbeat молчащего WS."""
        self._publish(PlatformEvent(
            type=EventChannel.SYSTEM_STATUS,
            event_id=uuid4().hex,
            timestamp_utc=self._utc_now(),
            source=EventSource.SYSTEM,
            environment=self._environment,
            payload=self._status_provider().model_copy(deep=True),
        ))

    async def run(self) -> None:
        """Публиковать до отмены управляющим TaskGroup процесса."""
        while True:
            self.publish_once()
            await asyncio.sleep(self._interval)
