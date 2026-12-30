"""Explicit paper/demo close commands and execution-based cycle accounting."""

import hashlib
import logging
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import ROUND_DOWN, Decimal, localcontext
from time import monotonic_ns
from typing import Literal, cast

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.core.clock import UtcNow, system_utc_now
from src.domain.common import TradingEnvironment
from src.domain.market.models import Instrument
from src.domain.risk.risk_manager import retryable_pre_submission_rejection
from src.domain.trading.dust import (
    BoundedDustPolicy,
    DustAllowance,
    DustSnapshot,
    residual_dust_reason,
)
from src.domain.trading.enums import InternalOrderStatus, OrderSide, OrderType, TradeCycleStatus
from src.domain.trading.models import Fill, SpotOrderRequest
from src.exceptions import AppError, DomainValidationError, RiskCheckRejected
from src.services.instrument_service import InstrumentService
from src.services.market_state import MarketStateCache
from src.services.ports.manual_exit import (
    ExitFacts,
    ExitJournalFactory,
    ManualExitRepositoryFactory,
)
from src.services.ports.trading import OrderJournal
from src.services.runtime import TradingRuntime, confirmed_order_status

_FINAL = {InternalOrderStatus.FILLED, InternalOrderStatus.CANCELED, InternalOrderStatus.REJECTED}
logger = logging.getLogger(__name__)


def manual_exit_command_id(environment: TradingEnvironment, key: str) -> str:
    """Keep historical paper keys stable; demo commands have their own namespace."""
    if environment not in ("paper", "demo") or not key.strip():
        raise DomainValidationError("Manual exit requires paper/demo and a non-empty key.")
    return hashlib.sha256(f"{environment}-manual-exit-v1:{key.strip()}".encode()).hexdigest()


def exit_quantity(remaining: Decimal, step: Decimal | None) -> Decimal:
    """Never increase owned exposure to satisfy an exchange quantity increment."""
    if step is None:
        return remaining
    if step <= 0 or not step.is_finite():
        raise DomainValidationError("Manual exit quantity step is invalid.")
    with localcontext() as context:
        context.prec = 80
        return (remaining / step).to_integral_value(rounding=ROUND_DOWN) * step


def _complete(journal: OrderJournal, *, entry: bool = False) -> bool:
    if journal.order is None or journal.order.status not in _FINAL:
        return False
    status = journal.intent.status
    if status not in _FINAL and not (entry and status == InternalOrderStatus.UNPROTECTED):
        return False
    confirmed = sum((fill.qty for fill in journal.fills), Decimal(0))
    if confirmed != journal.order.filled_qty:
        return False
    _, complete = confirmed_order_status(journal.intent, journal.order, confirmed)
    if entry and status == InternalOrderStatus.UNPROTECTED:
        complete = complete and confirmed >= journal.order.qty > 0
    return complete


def quote_fee(fill: Fill) -> Decimal:
    """Quote reporting value; base fees are also accounted through net quantity."""
    if fill.fee == 0:
        return Decimal(0)
    if fill.fee_asset == "USDT":
        return fill.fee
    if fill.symbol.endswith("USDT") and fill.fee_asset == fill.symbol.removesuffix("USDT"):
        return fill.fee * fill.price
    raise DomainValidationError("Manual exit fee currency is not supported.")


@dataclass(frozen=True)
class ExitAccounting:
    remaining: Decimal
    consumed: Decimal
    cash_in: Decimal
    cash_out: Decimal
    fees: Decimal
    exit_fills: list[Fill]
    entries_complete: bool
    exits_complete: bool


def account_exit(facts: ExitFacts) -> ExitAccounting:
    """Use only allocated facts; cash flow does not subtract a base BUY fee twice."""
    cycle = facts.cycle
    environment = cycle.environment
    if (
        environment not in ("paper", "demo")
        or cycle.side != OrderSide.BUY
        or not cycle.symbol.endswith("USDT")
    ):
        raise DomainValidationError("Only owned paper/demo BUY cycles can be closed.")
    entries = {fill.exec_id: fill for fill in facts.entry_fills}
    if not entries or set(entries) != set(cycle.entry_fill_ids) or not facts.entries:
        raise DomainValidationError("Entry executions are incomplete.")
    if len(facts.entries) != 1 or (
        cycle.trade_cycle_id != f"tc-{facts.entries[0].intent.order_link_id}"
        or facts.entries[0].intent.environment != environment
        or facts.entries[0].intent.request.side != OrderSide.BUY
        or any(
            fill.order_link_id != facts.entries[0].intent.order_link_id for fill in entries.values()
        )
    ):
        raise DomainValidationError("Cycle has no proven platform entry association.")
    if any(
        journal.intent.environment != environment
        or journal.intent.request.symbol != cycle.symbol
        or (journal.order is not None and journal.order.environment != environment)
        for journal in [*facts.entries, *facts.exits]
    ) or any(status.environment != environment for status in facts.protection):
        raise DomainValidationError("Cycle facts belong to another execution environment.")
    journal_entries = {fill.exec_id for entry in facts.entries for fill in entry.fills}
    entries_complete = set(entries) == journal_entries and all(
        _complete(entry, entry=True) for entry in facts.entries
    )
    exits = {fill.exec_id: fill for entry in facts.exits for fill in entry.fills}
    allocations = {item.intent_id: item for item in facts.allocations}
    if len(allocations) != len(facts.allocations) or any(
        item.cycle_id != cycle.trade_cycle_id for item in facts.allocations
    ):
        raise DomainValidationError("Exit allocations are inconsistent.")
    for journal in facts.exits:
        allocation = allocations.get(journal.intent.intent_id)
        if (
            allocation is None
            or allocation.requested_qty != journal.intent.request.qty
            or journal.intent.request.side != OrderSide.SELL
            or any(fill.order_link_id != journal.intent.order_link_id for fill in journal.fills)
        ):
            raise DomainValidationError("Exit executions have no matching cycle allocation.")
    if not set(cycle.exit_fill_ids) <= set(exits) or set(entries) & set(exits):
        raise DomainValidationError("Exit executions have no explicit cycle allocation.")
    if {fill.exec_id for fill in facts.recorded_exit_fills} != set(cycle.exit_fill_ids):
        raise DomainValidationError("Recorded exit executions are incomplete.")
    for expected_side, fills in (
        (OrderSide.BUY, entries.values()),
        (OrderSide.SELL, exits.values()),
    ):
        if any(
            fill.environment != environment
            or fill.symbol != cycle.symbol
            or fill.side != expected_side
            or fill.qty <= 0
            or fill.price <= 0
            for fill in fills
        ):
            raise DomainValidationError("Cycle execution identity is inconsistent.")
    base = cycle.symbol.removesuffix("USDT")
    received = sum(
        (fill.qty - (fill.fee if fill.fee_asset == base else 0) for fill in entries.values()),
        Decimal(0),
    )
    consumed = sum(
        (fill.qty + (fill.fee if fill.fee_asset == base else 0) for fill in exits.values()),
        Decimal(0),
    )
    if consumed > received or received <= 0:
        raise DomainValidationError("Allocated exits exceed the confirmed net entry quantity.")
    cash_in = sum(
        (
            fill.qty * fill.price + (fill.fee if fill.fee_asset == "USDT" else 0)
            for fill in entries.values()
        ),
        Decimal(0),
    )
    cash_out = sum(
        (
            fill.qty * fill.price - (fill.fee if fill.fee_asset == "USDT" else 0)
            for fill in exits.values()
        ),
        Decimal(0),
    )
    return ExitAccounting(
        remaining=received - consumed,
        consumed=consumed,
        cash_in=cash_in,
        cash_out=cash_out,
        fees=sum((quote_fee(fill) for fill in [*entries.values(), *exits.values()]), Decimal(0)),
        exit_fills=sorted(exits.values(), key=lambda fill: (fill.exchange_time, fill.exec_id)),
        entries_complete=entries_complete,
        exits_complete=all(_complete(entry) for entry in facts.exits),
    )


@dataclass(frozen=True)
class CloseItem:
    cycle_id: str
    intent_id: str
    status: str


@dataclass(frozen=True)
class CloseError:
    cycle_id: str
    reason: str
    intent_id: str | None = None


@dataclass(frozen=True)
class CloseResult:
    items: list[CloseItem]
    errors: list[CloseError]


@dataclass(frozen=True)
class _DustCandidate:
    cycle_id: str
    entry_order_link_id: str
    symbol: str
    accounting: ExitAccounting


@dataclass(frozen=True)
class DustEvidence:
    candidates: tuple[_DustCandidate, ...] = ()
    reason: str | None = None


class BoundedDustService:
    """Re-prove capped dust on demand; never rewrite exposure or close its cycle."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        repositories: ManualExitRepositoryFactory,
        market_state: MarketStateCache,
        instruments: InstrumentService,
        *,
        policy: BoundedDustPolicy | None = None,
        data_max_age: timedelta,
        utc_now: UtcNow = system_utc_now,
    ) -> None:
        self._sessions, self._repositories = sessions, repositories
        self._market, self._instruments = market_state, instruments
        self._policy, self._max_age, self._now = (
            policy or BoundedDustPolicy(),
            data_max_age,
            utc_now,
        )

    async def snapshot(
        self, *, exclude_order_link_id: str | None = None, since: datetime | None = None
    ) -> DustSnapshot:
        evidence = await self.collect(exclude_order_link_id=exclude_order_link_id)
        if not evidence.candidates:
            return DustSnapshot(reason=evidence.reason)
        # An old instrument cache cannot turn exchange-tradeable exposure into dust.
        try:
            instruments = {item.symbol: item for item in await self._instruments.refresh()}
        except AppError:
            return DustSnapshot(reason="FILTERS_UNAVAILABLE")
        return self.evaluate(evidence, instruments, since=since)

    async def collect(self, *, exclude_order_link_id: str | None = None) -> DustEvidence:
        """Collect journal facts independently of the changing market price."""
        if not self._policy.enabled:
            return DustEvidence(reason="DISABLED")
        eligible = []
        started = monotonic_ns()
        facts_ns = conflict_ns = conflict_reads = 0
        async with self._sessions() as session:
            repository = self._repositories(session)
            candidates = await repository.dust_candidates(self._policy.candidate_limit + 1)
            enumerated = monotonic_ns()
            if len(candidates) > self._policy.candidate_limit:
                return DustEvidence(reason="CANDIDATE_LIMIT")
            for cycle_id in candidates:
                reading = monotonic_ns()
                facts = await repository.facts(cycle_id)
                facts_ns += monotonic_ns() - reading
                if facts is None:
                    continue
                checking = monotonic_ns()
                conflict = await repository.conflict(
                    facts, own_order_link_id=exclude_order_link_id, dust_only=True
                )
                conflict_ns += monotonic_ns() - checking
                conflict_reads += 1
                if conflict is not None:
                    continue
                try:
                    accounting = account_exit(facts)
                except DomainValidationError:
                    continue
                if (
                    any(allocation.active for allocation in facts.allocations)
                    or not accounting.entries_complete
                    or not accounting.exits_complete
                    or not accounting.exit_fills
                ):
                    continue
                eligible.append(
                    _DustCandidate(
                        cycle_id,
                        facts.entries[0].intent.order_link_id,
                        facts.cycle.symbol,
                        accounting,
                    )
                )
        logger.debug(
            "Bounded dust collected (cycles=%d eligible=%d conflicts_checked=%d "
            "enumerate_ms=%.2f facts_ms=%.2f conflict_ms=%.2f total_ms=%.2f)",
            len(candidates),
            len(eligible),
            conflict_reads,
            (enumerated - started) / 1e6,
            facts_ns / 1e6,
            conflict_ns / 1e6,
            (monotonic_ns() - started) / 1e6,
        )
        return DustEvidence(tuple(eligible))

    def evaluate(
        self, evidence: DustEvidence, instruments: dict[str, Instrument], *, since: datetime | None
    ) -> DustSnapshot:
        """Revalue confirmed residuals at the current market, including current day PnL."""
        if evidence.reason is not None:
            return DustSnapshot(reason=evidence.reason)
        allowances, pnl_since = [], Decimal(0)
        now = self._now()
        for candidate in evidence.candidates:
            symbol, accounting = candidate.symbol, candidate.accounting
            ticker, instrument = self._market.ticker(symbol), instruments.get(symbol)
            if (
                ticker is None
                or instrument is None
                or self._market.is_stale(symbol)
                or not timedelta(0) <= now - ticker.observed_at <= self._max_age
            ):
                continue
            # Use the greatest current price for minimum/cap tests: optimistic
            # dust classification must never result from an unusually low bid.
            price = max(
                ticker.last_price,
                ticker.bid1_price or Decimal(0),
                ticker.ask1_price or Decimal(0),
            )
            reason = residual_dust_reason(accounting.remaining, instrument, price, self._policy)
            if reason is None:
                continue
            base = instrument.base_coin
            consumed = sum(
                (
                    fill.qty + (fill.fee if fill.fee_asset == base else 0)
                    for fill in accounting.exit_fills
                ),
                Decimal(0),
            )
            unit_cost = accounting.cash_in / (accounting.remaining + consumed)

            def realized(fill: Fill, base: str = base, unit_cost: Decimal = unit_cost) -> Decimal:
                proceeds = fill.qty * fill.price - (fill.fee if fill.fee_asset == "USDT" else 0)
                used = fill.qty + (fill.fee if fill.fee_asset == base else 0)
                return proceeds - unit_cost * used

            pnl = sum((realized(fill) for fill in accounting.exit_fills), Decimal(0))
            pnl_since += sum(
                (
                    realized(fill)
                    for fill in accounting.exit_fills
                    if since is None or fill.exchange_time >= since
                ),
                Decimal(0),
            )
            allowances.append(
                DustAllowance(
                    candidate.cycle_id,
                    candidate.entry_order_link_id,
                    symbol,
                    accounting.remaining,
                    accounting.remaining * price,
                    reason,
                    now,
                    accounting.cash_in,
                    accounting.cash_out,
                    accounting.fees,
                    pnl,
                )
            )
        total = sum((item.quote_value for item in allowances), Decimal(0))
        if total > self._policy.max_total_quote:
            return DustSnapshot(total_quote=total, reason="AGGREGATE_LIMIT")
        return DustSnapshot(tuple(allowances), total, pnl_since)

    async def classify(self, cycle_id: str) -> DustAllowance | None:
        """Monitoring uses the same whole-inventory cap as admission."""
        snapshot = await self.snapshot()
        return next((item for item in snapshot.allowances if item.cycle_id == cycle_id), None)


class ManualExitProjector:
    """Recover cycle exit fills/fees/PnL and release terminal allocations after a crash."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        repositories: ManualExitRepositoryFactory,
        *,
        batch_limit: int = 1000,
        utc_now: UtcNow = system_utc_now,
    ) -> None:
        self._sessions, self._repositories = sessions, repositories
        self._limit, self._now = batch_limit, utc_now

    async def project(self) -> int:
        async with self._sessions() as session:
            candidates = await self._repositories(session).projection_candidates(self._limit + 1)
        if len(candidates) > self._limit:
            raise DomainValidationError("Manual exit projection exceeds the bounded cycle limit.")
        count = 0
        for cycle_id in candidates:
            async with self._sessions() as session:
                repository = self._repositories(session)
                facts = await repository.facts(cycle_id, lock=True)
                if facts is None:
                    continue
                accounting = account_exit(facts)
                closed = (
                    accounting.remaining == 0
                    and accounting.entries_complete
                    and accounting.exits_complete
                    and bool(accounting.exit_fills)
                )
                cycle = facts.cycle.model_copy(
                    update={
                        "exit_fill_ids": [fill.exec_id for fill in accounting.exit_fills],
                        "fees_total": accounting.fees,
                        "status": TradeCycleStatus.CLOSED if closed else TradeCycleStatus.OPEN,
                        "realized_pnl": accounting.cash_out - accounting.cash_in
                        if closed
                        else None,
                        "closed_at": max(fill.exchange_time for fill in accounting.exit_fills)
                        if closed
                        else None,
                    }
                )
                completed = (
                    {entry.intent.intent_id for entry in facts.exits if _complete(entry)}
                    if accounting.entries_complete
                    else set()
                )
                inactive = [
                    allocation.intent_id
                    for allocation in facts.allocations
                    if allocation.active and allocation.intent_id in completed
                ]
                if cycle != facts.cycle or inactive:
                    await repository.save_projection(facts, cycle, inactive, self._now())
                    count += 1
        return count


class ManualExitService:
    """Create explicit close intents through the same runtime/risk path as ordinary orders."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        repositories: ManualExitRepositoryFactory,
        exit_journals: ExitJournalFactory,
        runtime: TradingRuntime,
        *,
        command_limit: int,
        projector: ManualExitProjector,
        utc_now: UtcNow = system_utc_now,
    ) -> None:
        self._sessions, self._repositories, self._journals = sessions, repositories, exit_journals
        if runtime.environment not in ("paper", "demo"):
            raise DomainValidationError("Manual exits support paper and demo only.")
        self.environment = cast(Literal["paper", "demo"], runtime.environment)
        self._runtime, self._limit, self._projector, self._now = (
            runtime,
            command_limit,
            projector,
            utc_now,
        )

    @staticmethod
    def _receipt(cycle_id: str, entry: OrderJournal) -> CloseItem:
        status, _ = confirmed_order_status(
            entry.intent, entry.order, sum((fill.qty for fill in entry.fills), Decimal(0))
        )
        return CloseItem(cycle_id, entry.intent.intent_id, str(status))

    async def _reject_or_replay(
        self, command_id: str, cycle_id: str, reason: str
    ) -> CloseItem | CloseError:
        async with self._sessions() as session:
            repository = self._repositories(session)
            await repository.record_error(command_id, cycle_id, reason, self._now())
            replay = await repository.command_intent(command_id, cycle_id)
            return (
                self._receipt(cycle_id, replay)
                if replay is not None
                else CloseError(cycle_id, reason)
            )

    async def close(
        self,
        key: str,
        *,
        actor: str,
        correlation_id: str | None = None,
        cycle_id: str | None = None,
        retry_preflight_failures: bool = False,
    ) -> CloseResult:
        """Replay commands; opt in to recheck transient preflight failures without an intent."""
        await self._runtime.require_manual_exit_ready()
        if self._runtime.environment != self.environment:
            raise DomainValidationError("Manual exit runtime environment changed.")
        if not key.strip():
            raise DomainValidationError("Idempotency-Key must be non-empty.")
        await self._projector.project()
        command_id = manual_exit_command_id(self.environment, key)
        async with self._sessions() as session:
            repository = self._repositories(session)
            options = {"cycle_id": cycle_id} if cycle_id is not None else {}
            command = await repository.begin_command(
                command_id, limit=self._limit, actor=actor, now=self._now(), **options
            )
        items, errors = [], []
        for cycle_id in command.cycle_ids:
            reason: str | None
            async with self._sessions() as session:
                repository = self._repositories(session)
                replay = await repository.command_intent(command_id, cycle_id)
                if replay is not None:
                    items.append(self._receipt(cycle_id, replay))
                    continue
                saved_error = command.errors.get(cycle_id)
                if saved_error is not None and not (
                    retry_preflight_failures and retryable_pre_submission_rejection(saved_error)
                ):
                    errors.append(CloseError(cycle_id, saved_error))
                    continue
                facts = await repository.facts(cycle_id)
                if facts is None:
                    reason = "CYCLE_UNAVAILABLE"
                else:
                    reason = await repository.conflict(facts)
                accounting = None
                if facts is not None and reason is None:
                    try:
                        accounting = account_exit(facts)
                    except DomainValidationError:
                        reason = "CYCLE_FACTS_UNVERIFIED"
            if reason is None and accounting is not None:
                if not accounting.entries_complete or not accounting.exits_complete:
                    reason = "PENDING_RECONCILIATION"
                elif accounting.remaining <= 0:
                    reason = "NO_REMAINING_QUANTITY"
            if reason is not None:
                outcome = await self._reject_or_replay(command_id, cycle_id, reason)
                if isinstance(outcome, CloseItem):
                    items.append(outcome)
                else:
                    errors.append(outcome)
                continue
            assert facts is not None and accounting is not None
            try:
                step = await self._runtime.manual_exit_quantity_step(facts.cycle.symbol)
                quantity = exit_quantity(accounting.remaining, step)
                if quantity <= 0:
                    outcome = await self._reject_or_replay(command_id, cycle_id, "DUST_REMAINS")
                    if isinstance(outcome, CloseItem):
                        items.append(outcome)
                    else:
                        errors.append(outcome)
                    continue
                request = SpotOrderRequest(
                    symbol=facts.cycle.symbol,
                    side=OrderSide.SELL,
                    order_type=OrderType.MARKET,
                    qty=quantity,
                    slippage_tolerance=Decimal("0.5") if self.environment == "demo" else None,
                )
                intent = await self._runtime.prepare(
                    request,
                    actor=actor,
                    key=f"manual-exit:{command_id}:{cycle_id}",
                    correlation_id=correlation_id,
                    journal_factory=self._journals(cycle_id, command_id, step),
                )
                items.append(CloseItem(cycle_id, intent.intent_id, str(intent.status)))
            except AppError as error:
                reason = (
                    error.reason if isinstance(error, RiskCheckRejected) else type(error).__name__
                )
                if isinstance(error, DomainValidationError):
                    logger.warning(
                        "Owned exit validation refused (cycle_id=%s): %s", cycle_id, error
                    )
                outcome = await self._reject_or_replay(command_id, cycle_id, reason)
                if isinstance(outcome, CloseItem):
                    items.append(outcome)
                else:
                    errors.append(outcome)
        return CloseResult(items, errors)
