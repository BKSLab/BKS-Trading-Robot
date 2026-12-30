"""Storage boundary for DEMO control and a durable, versioned iteration journal."""

from collections.abc import Callable
from datetime import datetime
from typing import Protocol

from sqlalchemy.ext.asyncio import AsyncSession

from src.domain.autopilot import (
    AutopilotControl,
    AutopilotEnvironment,
    AutopilotIteration,
    AutopilotIterationStatus,
)
from src.exceptions import AppError


class AutopilotConflictError(AppError):
    """Stale version, replaced identity or unfinished previous work."""

    status_code = 409


class AutopilotRepository(Protocol):
    async def get_control(self) -> AutopilotControl | None: ...

    async def start(
        self,
        control: AutopilotControl,
        *,
        expected_version: int | None = None,
        pause_entries: bool | None = None,
        now: datetime | None = None,
    ) -> AutopilotControl: ...

    async def update_control(
        self,
        control: AutopilotControl,
        *,
        expected_version: int,
        pause_entries: bool | None = None,
        now: datetime | None = None,
    ) -> AutopilotControl: ...

    async def get_or_create_iteration(
        self, iteration: AutopilotIteration
    ) -> tuple[AutopilotIteration, bool]: ...

    async def get_iteration(self, iteration_id: str) -> AutopilotIteration | None: ...

    async def update_iteration(
        self,
        iteration: AutopilotIteration,
        *,
        expected_version: int,
        expected_status: AutopilotIterationStatus | None = None,
    ) -> AutopilotIteration: ...

    async def list_iterations(
        self, limit: int = 50, offset: int = 0, *, run_id: str | None = None
    ) -> list[AutopilotIteration]: ...

    async def list_nonterminal_iterations(self, limit: int = 100) -> list[AutopilotIteration]: ...

    async def has_scalp_observation(self, symbol: str, strategy: str, bar: str) -> bool: ...

    async def has_strategy_setup(self, symbol: str, strategy: str, setup_id: str) -> bool: ...

    async def count_completed_since(
        self, started_at: datetime, *, run_id: str | None = None, symbol: str | None = None
    ) -> int: ...

    async def last_completed_at(self, run_id: str, symbol: str) -> datetime | None: ...


AutopilotRepositoryFactory = Callable[[AsyncSession, AutopilotEnvironment], AutopilotRepository]
