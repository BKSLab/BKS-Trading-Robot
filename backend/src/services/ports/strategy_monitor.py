"""Storage boundary for read-only strategy diagnostics."""

from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Protocol

from sqlalchemy.ext.asyncio import AsyncSession


@dataclass(frozen=True, slots=True)
class StrategyEvaluationRow:
    id: int
    strategy_id: str
    symbol: str
    evaluated_at: datetime
    status: str
    event_key: str
    config_hash: str
    data_source: str
    shadow_all_pairs: bool
    evaluation: dict[str, object]
    provenance: dict[str, object]


@dataclass(slots=True)
class StrategyMetricCounts:
    strategy_id: str
    symbol: str
    evaluation_count: int
    candidate_count: int
    ready_count: int
    signal_count: int
    trades_count: int
    stages: dict[str, tuple[int, int]]
    blocked_by_reason: dict[str, int] = field(default_factory=dict)
    stage_main_reasons: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class StrategyMetricSample:
    strategy_id: str
    symbol: str
    id: int
    evaluated_at: datetime
    provenance: dict[str, object]


class StrategyMonitorRepository(Protocol):
    async def latest(
        self,
        pairs: Sequence[tuple[str, str]],
        *,
        config_hash: str | None,
        through: datetime,
    ) -> Sequence[StrategyEvaluationRow]: ...

    async def history(
        self,
        *,
        limit: int,
        symbol: str | None,
        strategy_id: str | None,
        status: str | None,
        before_id: int | None,
    ) -> Sequence[StrategyEvaluationRow]: ...

    async def tail(self, *, after_id: int, limit: int) -> Sequence[StrategyEvaluationRow]: ...

    async def metric_counts(
        self,
        *,
        since: datetime,
        through: datetime,
        symbol: str | None,
        strategy_id: str | None,
        stages: tuple[str, ...],
        positive_codes: tuple[str, ...],
    ) -> list[StrategyMetricCounts]: ...

    async def metric_sample(
        self,
        *,
        since: datetime,
        through: datetime,
        symbol: str | None,
        strategy_id: str | None,
        limit: int,
    ) -> list[StrategyMetricSample]: ...

    async def latest_id(self) -> int: ...


StrategyMonitorRepositoryFactory = Callable[[AsyncSession], StrategyMonitorRepository]
