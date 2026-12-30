"""Mock analysis and journal boundaries; there is no execution gateway here."""

from collections.abc import Callable, Mapping
from datetime import datetime
from typing import Any, Protocol

from sqlalchemy.ext.asyncio import AsyncSession

from src.domain.analysis import AnalysisInput, AnalysisRun
from src.domain.common import TradingEnvironment
from src.domain.context import ContextSnapshot


class LLMAnalysisPort(Protocol):
    async def analyze(self, context: AnalysisInput) -> Mapping[str, Any] | None: ...


class PromptContextProvider(Protocol):
    async def get_context(
        self, symbol: str, as_of: datetime, *, snapshot_id: int | None = None
    ) -> ContextSnapshot | None: ...


class AnalysisRepository(Protocol):
    async def lock_input(self, input_hash: str, version: str) -> None: ...

    async def by_input(self, input_hash: str, version: str) -> AnalysisRun | None: ...

    async def get(self, analysis_run_id: str) -> AnalysisRun | None: ...

    async def list(self, limit: int, offset: int) -> list[AnalysisRun]: ...

    async def save(self, run: AnalysisRun) -> None: ...

    async def commit(self) -> None: ...


AnalysisRepositoryFactory = Callable[[AsyncSession, TradingEnvironment], AnalysisRepository]
