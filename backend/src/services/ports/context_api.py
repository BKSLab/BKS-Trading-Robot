"""Storage and validation ports for private context administration."""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Literal, Protocol

from sqlalchemy.ext.asyncio import AsyncSession

from src.domain.context import ContextSnapshot, ContextSource
from src.domain.context.pipeline import (
    ContextEventView,
    ContextHealth,
    ContextTrend,
    ContextUpdate,
    ContextWindow,
)


@dataclass(frozen=True)
class SourceCheckResult:
    checked_at: datetime
    status: Literal["healthy", "degraded", "unavailable"]
    http_status: int | None = None
    item_count: int = 0
    error_code: str | None = None


class SourceAccessPolicy(Protocol):
    async def validate(self, source: ContextSource) -> None: ...


class ContextAdminRepository(Protocol):
    async def list_sources(self, limit: int, offset: int) -> list[ContextSource]: ...

    async def get_source(self, source_id: int) -> ContextSource | None: ...

    async def create_source(
        self, source: ContextSource, *, actor: str, now: datetime
    ) -> ContextSource: ...

    async def update_source(
        self,
        source: ContextSource,
        *,
        expected_updated_at: datetime | None,
        expected_config: dict[str, Any],
        actor: str,
        changed_fields: list[str],
        now: datetime,
    ) -> ContextSource: ...

    async def begin_check(
        self,
        source_id: int,
        *,
        actor: str,
        now: datetime,
        cooldown: timedelta,
    ) -> ContextSource: ...

    async def finish_check(
        self, source: ContextSource, result: SourceCheckResult, *, actor: str
    ) -> None: ...


ContextAdminRepositoryFactory = Callable[[AsyncSession], ContextAdminRepository]


class ContextQueries(Protocol):
    async def list_events(
        self,
        *,
        symbol: str | None,
        since: datetime | None,
        as_of: datetime,
        limit: int,
        offset: int,
    ) -> list[ContextEventView]: ...

    async def list_trends(
        self,
        *,
        symbol: str | None,
        window: ContextWindow,
        as_of: datetime,
    ) -> list[ContextTrend]: ...

    async def latest_snapshot(
        self, *, symbols: tuple[str, ...], as_of: datetime
    ) -> ContextSnapshot | None: ...

    async def get_snapshot(self, snapshot_id: int) -> ContextSnapshot | None: ...

    async def list_snapshots(
        self,
        *,
        from_time: datetime | None,
        to_time: datetime | None,
        limit: int,
        offset: int,
    ) -> list[ContextSnapshot]: ...

    async def source_health(self, as_of: datetime) -> ContextHealth: ...

    async def list_updates(self, after_id: int, limit: int) -> list[ContextUpdate]: ...
