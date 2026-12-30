"""Single-owner paper gateway: commit every account mutation before returning it."""

import asyncio
from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import datetime
from decimal import Decimal
from typing import Any, TypeVar

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.core.clock import UtcNow, system_utc_now
from src.domain.events import PlatformEvent
from src.domain.market.models import Instrument
from src.domain.trading.enums import OrderFilter
from src.domain.trading.models import (
    AssetBalance,
    ExchangeOrder,
    FeeRate,
    Fill,
    SpotOrderRequest,
    SubmissionAck,
)
from src.exceptions import DomainValidationError
from src.infrastructure.paper.execution_simulator import (
    PaperExecutionConfig,
    PaperExecutionSimulator,
)
from src.infrastructure.paper.state import PaperStateUnavailableError
from src.infrastructure.persistence.repositories.paper import PaperStateRepository
from src.infrastructure.persistence.repositories.trading_api import TradingApiRepository
from src.services.market_state import MarketStateCache

ResultT = TypeVar("ResultT")


async def _state_work(operation: Callable[[], ResultT]) -> ResultT:
    """Finish offloaded state access before cancellation can release its lock."""
    task = asyncio.create_task(asyncio.to_thread(operation))
    cancelled = False
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            cancelled = True
    result = task.result()
    if cancelled:
        raise asyncio.CancelledError
    return result


class DurablePaperExecutionGateway:
    """Serialize account operations and persist exact state before ACK/fill delivery.

    A process must own the runtime lease before creating this gateway. Revision
    compare-and-swap also rejects an outdated writer. A failed/ambiguous commit
    freezes this instance until a cold restore reads the authoritative database.
    """

    environment = "paper"

    def __init__(
        self,
        simulator: PaperExecutionSimulator,
        sessions: async_sessionmaker[AsyncSession],
        revision: int,
        *,
        utc_now: UtcNow,
    ) -> None:
        self._simulator = simulator
        self._sessions = sessions
        self._revision = revision
        self._utc_now = utc_now
        self._lock = asyncio.Lock()
        self._frozen = False

    @property
    def is_available(self) -> bool:
        """Expose observed persistence health without reading uncommitted memory."""
        return not self._frozen

    @classmethod
    async def create(
        cls,
        sessions: async_sessionmaker[AsyncSession],
        market_state: MarketStateCache,
        instruments: Sequence[Instrument],
        initial_balances: Mapping[str, Decimal],
        *,
        config: PaperExecutionConfig,
        utc_now: UtcNow = system_utc_now,
    ) -> "DurablePaperExecutionGateway":
        """Restore the committed account or durably initialize its first session.

        Legacy attempts without a snapshot block initialization; historical
        balances and reservations must never be guessed or silently reseeded.
        """
        async with sessions() as session:
            stored = await PaperStateRepository(session).load()
            if (
                stored is None
                and await TradingApiRepository(session, "paper").has_previous_paper_attempt()
            ):
                raise PaperStateUnavailableError(
                    "Previous paper execution has no restorable account snapshot."
                )
        simulator = PaperExecutionSimulator(
            market_state,
            instruments,
            initial_balances if stored is None else {},
            config=config,
            utc_now=utc_now,
        )
        if stored is None:
            async with sessions() as session:
                revision = await PaperStateRepository(session).save(
                    await asyncio.to_thread(simulator.snapshot),
                    expected_revision=None,
                    now=utc_now(),
                )
        else:
            await asyncio.to_thread(simulator.restore_snapshot, stored.snapshot)
            revision = stored.revision
        return cls(simulator, sessions, revision, utc_now=utc_now)

    def _require_available(self) -> None:
        if self._frozen:
            raise PaperStateUnavailableError("Paper persistence failed; cold restore required.")

    async def _mutate(self, operation: Callable[[], Awaitable[ResultT]]) -> ResultT:
        async with self._lock:
            self._require_available()
            try:
                before = await _state_work(self._simulator.snapshot)
            except PaperStateUnavailableError:
                self._frozen = True
                raise
            try:
                result = await operation()
                after = await _state_work(self._simulator.snapshot)
                if after != before:
                    async with self._sessions() as session:
                        self._revision = await PaperStateRepository(session).save(
                            after, expected_revision=self._revision, now=self._utc_now()
                        )
                return result
            except BaseException as error:
                if not isinstance(error, DomainValidationError):
                    # Commit errors can mean "committed, ACK lost"; reads from the
                    # rolled-back memory would falsely claim the order never existed.
                    self._frozen = True
                await _state_work(lambda: self._simulator.restore_snapshot(before))
                raise

    async def submit(self, order: SpotOrderRequest) -> SubmissionAck:
        """Persist submission, reservation and immediate fills before returning ACK."""
        return await self._mutate(lambda: self._simulator.submit(order))

    async def amend(
        self,
        *,
        order_link_id: str,
        symbol: str,
        qty: Decimal | None = None,
        price: Decimal | None = None,
    ) -> SubmissionAck:
        """Persist changed terms and reserves before returning their ACK."""
        return await self._mutate(
            lambda: self._simulator.amend(
                order_link_id=order_link_id, symbol=symbol, qty=qty, price=price
            )
        )

    async def cancel(
        self,
        order_id: str | None,
        order_link_id: str | None,
        symbol: str,
        *,
        order_filter: OrderFilter = OrderFilter.ORDER,
    ) -> SubmissionAck:
        """Persist cancellation and reserve release before confirming them."""
        return await self._mutate(
            lambda: self._simulator.cancel(
                order_id, order_link_id, symbol, order_filter=order_filter
            )
        )

    async def match_orders(self, symbol: str) -> list[Fill]:
        """Persist matched fills and shared consumed liquidity before delivery."""
        return await self._mutate(lambda: self._simulator.match_orders(symbol))

    async def open_orders(self, symbol: str) -> list[ExchangeOrder]:
        """Read only committed open orders."""
        async with self._lock:
            self._require_available()
            return await self._simulator.open_orders(symbol)

    async def order_history(
        self, symbol: str, *, limit: int = 50, cursor: str | None = None
    ) -> tuple[list[ExchangeOrder], str | None]:
        """Read committed terminal orders with stable cursors."""
        async with self._lock:
            self._require_available()
            return await self._simulator.order_history(symbol, limit=limit, cursor=cursor)

    async def executions(self, symbol: str, since_ms: int | None = None) -> list[Fill]:
        """Read committed fills with stable exec_id for reconciliation."""
        async with self._lock:
            self._require_available()
            return await self._simulator.executions(symbol, since_ms)

    async def balances(self) -> list[AssetBalance]:
        """Read committed free/locked amounts; ambiguous persistence blocks reads."""
        async with self._lock:
            self._require_available()
            return await self._simulator.balances()

    async def fee_rate(self, symbol: str) -> FeeRate:
        """Return the unchanged, verified account execution configuration."""
        async with self._lock:
            self._require_available()
            return await self._simulator.fee_rate(symbol)

    def last_heartbeat_at(self) -> datetime:
        """Local liveness is available only while persistence remains certain."""
        self._require_available()
        return self._utc_now()

    def drain_events(self) -> list[PlatformEvent[Any]]:
        """Deliver committed event IDs at least once; REST/fills repair replay gaps.

        While a commit is in flight, leave its event buffer untouched. A restart
        may replay saved IDs; consumers must deduplicate as with private WS.
        """
        self._require_available()
        return [] if self._lock.locked() else self._simulator.drain_events()
