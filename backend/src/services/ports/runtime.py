"""Trading runtime dependencies; concrete adapters are composed outside services."""

from collections.abc import Awaitable, Callable
from datetime import datetime
from decimal import Decimal
from typing import Any, Protocol, runtime_checkable

from sqlalchemy.ext.asyncio import AsyncSession

from src.domain.common import TradingEnvironment
from src.domain.events import PlatformEvent
from src.domain.trading.models import ExchangeOrder, Fill, OrderIntent, TradeCycle
from src.services.ports.trading import OrderJournal, TradingJournalRepository


class TradingRuntimeLease(Protocol):
    async def acquire(self) -> bool: ...

    async def verify(self) -> bool: ...

    async def close(self) -> None: ...


@runtime_checkable
class GatewayAvailability(Protocol):
    """Optional fail-closed health for an adapter whose durable commit became ambiguous."""

    @property
    def is_available(self) -> bool: ...


@runtime_checkable
class PaperExecutionDriver(Protocol):
    """Optional paper matching/event capabilities of a trading gateway."""

    async def match_orders(self, symbol: str) -> list[Fill]: ...

    def drain_events(self) -> list[PlatformEvent[Any]]: ...


class TradingApiRepository(Protocol):
    async def entries_paused(self) -> bool: ...

    async def has_previous_paper_attempt(self) -> bool: ...

    async def has_restorable_paper_state(self) -> bool: ...

    async def order(self, identifier: str) -> OrderJournal | None: ...

    async def orders(
        self, limit: int, offset: int
    ) -> list[tuple[OrderIntent, ExchangeOrder | None, Decimal]]: ...

    async def executions(self, limit: int, offset: int) -> list[Fill]: ...

    async def trades(self, limit: int, offset: int) -> list[TradeCycle]: ...

    async def queued(self, limit: int = 20) -> list[OrderIntent]: ...

    async def claim(
        self,
        intent_id: str,
        now: datetime,
        *,
        after_claim: Callable[[], Awaitable[None]] | None = None,
    ) -> bool: ...

    async def reject_before_claim(
        self,
        intent_id: str,
        *,
        reason: str,
        detail: str,
        now: datetime,
        retryable: bool,
    ) -> bool: ...

    async def finish(self, intent_id: str) -> None: ...

    async def cancel_queued(self, intent_id: str) -> bool: ...


TradingApiRepositoryFactory = Callable[[AsyncSession, TradingEnvironment], TradingApiRepository]
TradingJournalFactory = Callable[[AsyncSession], TradingJournalRepository]
