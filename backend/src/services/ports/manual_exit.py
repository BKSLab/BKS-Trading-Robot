"""Explicit paper/demo exits: durable allocation and confirmed execution facts."""

from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from typing import Protocol, runtime_checkable

from sqlalchemy.ext.asyncio import AsyncSession

from src.domain.trading.dust import DustSnapshot
from src.domain.trading.models import (
    Fill,
    OrderIntent,
    ProtectionStatus,
    SpotOrderRequest,
    TradeCycle,
)
from src.services.ports.runtime import TradingJournalFactory
from src.services.ports.trading import OrderJournal


@dataclass(frozen=True)
class ExitCommand:
    command_id: str
    cycle_ids: list[str]
    errors: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class ExitAllocation:
    intent_id: str
    cycle_id: str
    command_id: str
    requested_qty: Decimal
    active: bool
    quantity_step: Decimal | None = None


@dataclass(frozen=True)
class ExitFacts:
    cycle: TradeCycle
    entry_fills: list[Fill]
    recorded_exit_fills: list[Fill]
    entries: list[OrderJournal]
    exits: list[OrderJournal]
    allocations: list[ExitAllocation]
    protection: list[ProtectionStatus]


class ManualExitRepository(Protocol):
    async def begin_command(
        self,
        command_id: str,
        *,
        limit: int,
        actor: str,
        now: datetime,
        cycle_id: str | None = None,
    ) -> ExitCommand: ...

    async def command_intent(self, command_id: str, cycle_id: str) -> OrderJournal | None: ...

    async def record_error(
        self, command_id: str, cycle_id: str, reason: str, now: datetime
    ) -> None: ...

    async def facts(self, cycle_id: str, *, lock: bool = False) -> ExitFacts | None: ...

    async def conflict(
        self,
        facts: ExitFacts,
        *,
        own_intent_id: str | None = None,
        own_order_link_id: str | None = None,
        dust_only: bool = False,
    ) -> str | None: ...

    async def projection_candidates(self, limit: int) -> list[str]: ...

    async def dust_candidates(self, limit: int) -> list[str]: ...

    async def save_projection(
        self, facts: ExitFacts, cycle: TradeCycle, inactive: list[str], now: datetime
    ) -> None: ...


ManualExitRepositoryFactory = Callable[[AsyncSession], ManualExitRepository]
ExitJournalFactory = Callable[[str, str, Decimal | None], TradingJournalFactory]


@runtime_checkable
class ManualExitQueueGuard(Protocol):
    async def may_dispatch(self, intent: OrderIntent) -> bool: ...


@runtime_checkable
class OwnedExitRiskProof(Protocol):
    async def proves_owned_exit(self, request: SpotOrderRequest) -> bool:
        """Certify a SELL against its owned terminal entry and explicit command/allocation."""
        ...


class DustAllowanceProvider(Protocol):
    async def snapshot(
        self, *, exclude_order_link_id: str | None = None, since: datetime | None = None
    ) -> DustSnapshot: ...


class ExitProjector(Protocol):
    async def project(self) -> int: ...
