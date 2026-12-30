"""Read-only dependencies for assembling an auditable LLM input."""

from datetime import datetime
from typing import Protocol

from src.domain.context import ContextSnapshot
from src.domain.market.models import Instrument
from src.domain.trading.models import AssetBalance


class LlmSnapshotReader(Protocol):
    async def get_snapshot(self, snapshot_id: int) -> ContextSnapshot | None: ...


class LlmInstrumentReader(Protocol):
    async def get(self, symbol: str) -> Instrument: ...


class LlmAccountReader(Protocol):
    @property
    def reconciliation_healthy(self) -> bool: ...

    def balances(self) -> tuple[list[AssetBalance], datetime | None, bool]: ...

    def public_health(self) -> tuple[datetime | None, datetime | None]: ...
