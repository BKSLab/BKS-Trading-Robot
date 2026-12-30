"""Decision persistence boundary; this port cannot create or dispatch orders."""

from collections.abc import Callable
from typing import Protocol

from sqlalchemy.ext.asyncio import AsyncSession

from src.domain.common import TradingEnvironment
from src.domain.decisions import Decision, Signal


class DecisionRepository(Protocol):
    async def by_analysis(self, analysis_run_id: str) -> tuple[Signal, Decision] | None: ...

    async def get(self, decision_id: str) -> tuple[Signal, Decision] | None: ...

    async def list(self, limit: int, offset: int) -> list[Decision]: ...

    async def save(self, signal: Signal, decision: Decision, *, actor: str) -> None: ...


DecisionRepositoryFactory = Callable[[AsyncSession, TradingEnvironment], DecisionRepository]
