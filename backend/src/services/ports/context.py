"""Adapter boundary for a future context ingestion worker."""

from collections.abc import Sequence
from datetime import datetime
from typing import Protocol

from pydantic import BaseModel

from src.domain.context import ContextJob, ContextRawItem, ContextSource
from src.domain.context.fetch import FetchBatch
from src.domain.events import PlatformEvent


class SourceAdapter(Protocol):
    """Получение сырых элементов; расписание и нормализация вне адаптера."""

    async def fetch(self, source: ContextSource, since: datetime | None = None) -> FetchBatch:
        """Получить bounded batch; since передаётся специализированному адаптеру."""
        ...


class ContextRepository(Protocol):
    """Короткая unit of work для registry, ingestion и журнала scheduler."""

    async def list_sources(self) -> list[ContextSource]: ...

    async def get_source(
        self, source_id: int, *, for_update: bool = False
    ) -> ContextSource | None: ...

    async def latest_job(self, source_id: int) -> ContextJob | None: ...

    async def running_jobs(self) -> list[ContextJob]: ...

    async def lock_running_job(self, job_id: int) -> bool: ...

    async def save_job(self, job: ContextJob, *, commit: bool = True) -> ContextJob: ...

    async def save_source_health(self, source: ContextSource, *, commit: bool = True) -> None: ...

    async def append_raw_items(
        self, items: Sequence[ContextRawItem], *, commit: bool = True
    ) -> None: ...

    async def publish_status(
        self, event: PlatformEvent[BaseModel], *, commit: bool = True
    ) -> None: ...


class SchedulerLease(Protocol):
    """Процессный lease на отдельном PostgreSQL соединении."""

    async def acquire(self) -> bool: ...

    async def verify(self) -> bool: ...

    async def close(self) -> None: ...
