"""Normalization/snapshot persistence boundary; SQL stays in infrastructure."""

from collections.abc import Awaitable, Callable
from datetime import datetime
from typing import Protocol

from pydantic import BaseModel, ConfigDict, Field

from src.domain.common import UtcDatetime
from src.domain.context import (
    ContextJob,
    ContextMetricSample,
    ContextRawItem,
    ContextSnapshot,
    ContextSource,
)
from src.domain.context.pipeline import ContextEventView, ContextUpdate, NormalizedItem


class ContextProjectionObservation(BaseModel):
    """A measured pass; wall time identifies it, monotonic elapsed measures duration."""

    model_config = ConfigDict(frozen=True, extra="forbid")
    started_at: UtcDatetime
    finished_at: UtcDatetime
    duration_seconds: float = Field(ge=0, allow_inf_nan=False)
    succeeded: bool


ProjectionObserver = Callable[[ContextProjectionObservation], Awaitable[None]]


class ContextPipelineRepository(Protocol):
    async def read_consistent(self) -> None: ...
    async def lock_normalization(self) -> None: ...
    async def pending_raw(self, limit: int) -> list[ContextRawItem]: ...
    async def sources(self) -> list[ContextSource]: ...
    async def find_event(
        self,
        item: NormalizedItem,
        window_start: datetime,
    ) -> ContextEventView | None: ...
    async def project_item(self, item: NormalizedItem) -> int | None: ...
    async def mark_raw(self, raw_id: int, error: str | None) -> None: ...
    async def commit(self) -> None: ...
    async def events_as_of(
        self,
        as_of: datetime,
        *,
        limit: int,
        since: datetime | None = None,
        symbol: str | None = None,
        offset: int = 0,
    ) -> list[ContextEventView]: ...
    async def metrics_as_of(self, as_of: datetime, *, limit: int) -> list[ContextMetricSample]: ...
    async def jobs_as_of(self, as_of: datetime) -> list[ContextJob]: ...
    async def raw_health(self, as_of: datetime) -> tuple[int, int]: ...
    async def save_snapshot(self, snapshot: ContextSnapshot) -> ContextSnapshot: ...
    async def latest_snapshot(
        self,
        *,
        symbols: tuple[str, ...],
        as_of: datetime,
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
    async def list_updates(self, after_id: int, limit: int) -> list[ContextUpdate]: ...
