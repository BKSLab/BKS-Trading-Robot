"""Paper/demo exit journal: allocation and queue share a transaction."""

from dataclasses import replace
from datetime import datetime
from decimal import Decimal

from sqlalchemy import exists, or_, select, update
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from src.db.models.autopilot import AutopilotControlRecord, AutopilotIterationRecord
from src.db.models.manual_exit import ManualExitAllocationRecord, ManualExitCommandRecord
from src.db.models.operations import TradingControlRecord
from src.db.models.trading import FillRecord, OrderIntentRecord, TradeCycleRecord
from src.domain.autopilot import autopilot_configuration_hash, configured_trade_symbols
from src.domain.common import TradingEnvironment
from src.domain.trading.enums import InternalOrderStatus, OrderFilter, OrderSide, TradeCycleStatus
from src.domain.trading.models import OrderIntent, ProtectionStatus, SpotOrderRequest, TradeCycle
from src.exceptions import DomainValidationError, DuplicateOrderIntentError, RepositoryError
from src.infrastructure.persistence.repositories.trading import (
    TradingJournalRepository,
    _row_to_cycle,
    _row_to_fill,
    _row_to_intent,
)
from src.infrastructure.persistence.repositories.trading_api import QueuedTradingJournal
from src.services.ports.manual_exit import ExitAllocation, ExitCommand, ExitFacts
from src.services.ports.trading import OrderJournal
from src.services.trading import order_link_id_for
from src.services.trading.manual_exit import (
    _complete,
    account_exit,
    exit_quantity,
    manual_exit_command_id,
)

_ACTIVE = (
    InternalOrderStatus.PENDING_SUBMISSION.value,
    InternalOrderStatus.UNKNOWN_SUBMISSION.value,
    InternalOrderStatus.ACKNOWLEDGED.value,
    InternalOrderStatus.PARTIALLY_FILLED.value,
    InternalOrderStatus.UNPROTECTED.value,
)


class ManualExitRepository:
    def __init__(self, session: AsyncSession, environment: TradingEnvironment = "paper") -> None:
        if environment not in ("paper", "demo"):
            raise DomainValidationError("Manual exits support paper and demo only.")
        self._environment = environment
        self._session = session
        self._journal = TradingJournalRepository(session)

    async def _paused(self) -> bool:
        return bool(
            await self._session.scalar(
                select(TradingControlRecord.entries_paused).where(
                    TradingControlRecord.environment == self._environment
                )
            )
        )

    async def _dual_monitoring_cycle(
        self, cycle_id: str
    ) -> tuple[AutopilotIterationRecord, tuple[str, ...]] | None:
        if self._environment != "demo" or not cycle_id.startswith("tc-"):
            return None
        control = await self._session.scalar(
            select(AutopilotControlRecord)
            .where(AutopilotControlRecord.environment == "demo")
            .execution_options(populate_existing=True)
        )
        if control is None or not isinstance(control.configuration, dict) or not control.run_id:
            return None
        config = control.configuration
        symbols = configured_trade_symbols(config)
        if (
            config.get("signal_mode") != "scalp_demo"
            or len(symbols) != 2
            or control.configuration_hash != autopilot_configuration_hash(config, "scalp_v1")
        ):
            return None
        iteration = await self._session.scalar(
            select(AutopilotIterationRecord)
            .join(
                OrderIntentRecord,
                OrderIntentRecord.intent_id == AutopilotIterationRecord.order_intent_id,
            )
            .where(
                AutopilotIterationRecord.environment == "demo",
                AutopilotIterationRecord.run_id == control.run_id,
                OrderIntentRecord.order_link_id == cycle_id.removeprefix("tc-"),
                or_(
                    AutopilotIterationRecord.trade_cycle_id == cycle_id,
                    AutopilotIterationRecord.trade_cycle_id.is_(None),
                ),
                AutopilotIterationRecord.status == "monitoring",
            )
            .execution_options(populate_existing=True)
        )
        if (
            iteration is None
            or iteration.symbol not in symbols
            or iteration.action != "buy"
            or iteration.llm_run_id is not None
            or not isinstance(iteration.audit_metadata, dict)
            or iteration.audit_metadata.get("source") != "scalp_v1"
            or iteration.audit_metadata.get("market_source") != "bybit_public"
            or iteration.audit_metadata.get("signal_id") != iteration.iteration_id
            or iteration.audit_metadata.get("observation_only", False) is not False
        ):
            return None
        cycle = await self._session.scalar(
            select(TradeCycleRecord)
            .where(TradeCycleRecord.trade_cycle_id == cycle_id)
            .execution_options(populate_existing=True)
        )
        entry = await self._session.scalar(
            select(OrderIntentRecord)
            .where(OrderIntentRecord.intent_id == iteration.order_intent_id)
            .execution_options(populate_existing=True)
        )
        if (
            cycle is None
            or entry is None
            or cycle.environment != "demo"
            or entry.environment != "demo"
            or cycle.status != TradeCycleStatus.OPEN.value
            or cycle.side != OrderSide.BUY.value
            or entry.side != OrderSide.BUY.value
            or cycle.symbol != iteration.symbol
            or entry.symbol != iteration.symbol
            or entry.order_link_id != order_link_id_for(iteration.idempotency_key)
            or cycle_id != f"tc-{entry.order_link_id}"
        ):
            return None
        if iteration.trade_cycle_id is None:
            # The first filled observe precedes the coordinator's cycle-link write.
            # Recover only the deterministic owned cycle, with all its entry facts.
            fills = list(
                await self._session.scalars(
                    select(FillRecord).where(FillRecord.exec_id.in_(cycle.entry_fill_ids))
                )
            )
            if (
                not cycle.entry_fill_ids
                or {fill.exec_id for fill in fills} != set(cycle.entry_fill_ids)
                or any(
                    fill.environment != "demo"
                    or fill.symbol != iteration.symbol
                    or fill.side != OrderSide.BUY.value
                    or fill.qty <= 0
                    or fill.order_link_id != entry.order_link_id
                    for fill in fills
                )
            ):
                return None
        return iteration, symbols

    @staticmethod
    def _autopilot_command_ids(iteration_id: str) -> tuple[str, str]:
        return (
            manual_exit_command_id("demo", f"autopilot-exit:{iteration_id}"),
            manual_exit_command_id("demo", f"autopilot-protection:{iteration_id}"),
        )

    async def _exit_permitted(
        self, cycle_id: str | None, command_id: str | None, actor: str | None
    ) -> bool:
        if await self._paused():
            return True
        if cycle_id is None or command_id is None or actor != "autopilot":
            return False
        proof = await self._dual_monitoring_cycle(cycle_id)
        return proof is not None and command_id in self._autopilot_command_ids(
            proof[0].iteration_id
        )

    async def _dual_command_scope(
        self, cycle_id: str
    ) -> tuple[AutopilotIterationRecord, tuple[str, ...]] | None:
        proof = await self._dual_monitoring_cycle(cycle_id)
        if proof is None:
            return None
        command = await self._session.scalar(
            select(ManualExitCommandRecord)
            .where(
                ManualExitCommandRecord.command_id.in_(
                    self._autopilot_command_ids(proof[0].iteration_id)
                ),
                ManualExitCommandRecord.environment == "demo",
                ManualExitCommandRecord.actor == "autopilot",
                ManualExitCommandRecord.cycle_ids == [cycle_id],
            )
            .limit(1)
        )
        return proof if command is not None else None

    async def _peer_autopilot_entry(
        self, row: OrderIntentRecord, proof: tuple[AutopilotIterationRecord, tuple[str, ...]]
    ) -> bool:
        owner, symbols = proof
        if row.environment != "demo" or row.symbol == owner.symbol or row.symbol not in symbols:
            return False
        peer = await self._session.scalar(
            select(AutopilotIterationRecord)
            .where(
                AutopilotIterationRecord.environment == "demo",
                AutopilotIterationRecord.run_id == owner.run_id,
                AutopilotIterationRecord.symbol == row.symbol,
                AutopilotIterationRecord.order_intent_id == row.intent_id,
                AutopilotIterationRecord.status.in_(("submitting", "monitoring")),
            )
            .execution_options(populate_existing=True)
        )
        return (
            peer is not None
            and peer.action == "buy"
            and peer.llm_run_id is None
            and row.order_link_id == order_link_id_for(peer.idempotency_key)
            and isinstance(peer.audit_metadata, dict)
            and peer.audit_metadata.get("source") == "scalp_v1"
            and peer.audit_metadata.get("market_source") == "bybit_public"
            and peer.audit_metadata.get("signal_id") == peer.iteration_id
            and peer.audit_metadata.get("observation_only", False) is False
        )

    async def begin_command(
        self,
        command_id: str,
        *,
        limit: int,
        actor: str,
        now: datetime,
        cycle_id: str | None = None,
    ) -> ExitCommand:
        try:
            await self._journal.acquire_entry_lock()
            if not await self._exit_permitted(cycle_id, command_id, actor):
                raise DomainValidationError("Pause entries before explicitly closing owned cycles.")
            record = await self._session.get(ManualExitCommandRecord, command_id)
            if record is not None and record.environment != self._environment:
                raise DomainValidationError("Manual exit command belongs to another environment.")
            if record is not None and cycle_id is not None and record.cycle_ids != [cycle_id]:
                raise DomainValidationError("Exit command belongs to another cycle.")
            if record is not None and not await self._exit_permitted(
                cycle_id, command_id, record.actor
            ):
                raise DomainValidationError(
                    "Existing exit command is not permitted for this cycle."
                )
            if record is None:
                scope = [
                    TradeCycleRecord.environment == self._environment,
                    TradeCycleRecord.status == TradeCycleStatus.OPEN.value,
                    TradeCycleRecord.side == OrderSide.BUY.value,
                ]
                if cycle_id is not None:
                    scope.append(TradeCycleRecord.trade_cycle_id == cycle_id)
                cycles = list(
                    await self._session.scalars(
                        select(TradeCycleRecord.trade_cycle_id)
                        .where(*scope)
                        .order_by(TradeCycleRecord.opened_at, TradeCycleRecord.trade_cycle_id)
                        .limit(limit + 1)
                    )
                )
                if len(cycles) > limit:
                    raise DomainValidationError("Close command exceeds the configured cycle limit.")
                if cycle_id is not None and cycles != [cycle_id]:
                    raise DomainValidationError("Requested exit cycle is unavailable.")
                record = ManualExitCommandRecord(
                    command_id=command_id,
                    environment=self._environment,
                    cycle_ids=cycles,
                    errors={},
                    actor=actor,
                    created_at=now,
                )
                self._session.add(record)
                await self._journal.record_audit_entry(
                    actor=actor,
                    action="manual_close_positions",
                    payload={
                        "environment": self._environment,
                        "command_id": command_id,
                        "cycle_ids": cycles,
                    },
                    created_at=now,
                    commit=False,
                )
            result = ExitCommand(record.command_id, list(record.cycle_ids), dict(record.errors))
            await self._session.commit()
            return result
        except BaseException:
            await self._session.rollback()
            raise

    async def command_intent(self, command_id: str, cycle_id: str) -> OrderJournal | None:
        link = await self._session.scalar(
            select(OrderIntentRecord.order_link_id)
            .join(
                ManualExitAllocationRecord,
                ManualExitAllocationRecord.intent_id == OrderIntentRecord.intent_id,
            )
            .where(
                ManualExitAllocationRecord.command_id == command_id,
                ManualExitAllocationRecord.cycle_id == cycle_id,
                OrderIntentRecord.environment == self._environment,
            )
        )
        return await self._journal.get_order_journal(link) if link else None

    async def record_error(
        self, command_id: str, cycle_id: str, reason: str, now: datetime
    ) -> None:
        try:
            record = await self._session.scalar(
                select(ManualExitCommandRecord)
                .where(
                    ManualExitCommandRecord.command_id == command_id,
                    ManualExitCommandRecord.environment == self._environment,
                )
                .with_for_update()
            )
            if record is None:
                raise RepositoryError("Manual exit command disappeared.")
            # A concurrent successful allocation takes precedence over an obsolete error.
            if await self.command_intent(command_id, cycle_id) is None:
                record.errors = dict(record.errors) | {cycle_id: reason}
                await self._journal.record_audit_entry(
                    actor=record.actor,
                    action="manual_exit.rejected",
                    payload={
                        "environment": self._environment,
                        "command_id": command_id,
                        "cycle_id": cycle_id,
                        "reason": reason,
                    },
                    created_at=now,
                    commit=False,
                )
            await self._session.commit()
        except SQLAlchemyError as error:
            await self._session.rollback()
            raise RepositoryError("Failed to record manual exit rejection.") from error

    async def facts(self, cycle_id: str, *, lock: bool = False) -> ExitFacts | None:
        if lock:
            await self._journal.acquire_entry_lock()
        statement = select(TradeCycleRecord).where(
            TradeCycleRecord.trade_cycle_id == cycle_id,
            TradeCycleRecord.environment == self._environment,
        )
        if lock:
            statement = statement.with_for_update()
        record = await self._session.scalar(statement)
        if record is None:
            return None
        cycle = _row_to_cycle(record)
        identifiers = set(cycle.entry_fill_ids) | set(cycle.exit_fill_ids)
        if len(identifiers) > 10000:
            raise DomainValidationError("Cycle exceeds the bounded execution limit.")
        fills = [
            _row_to_fill(row)
            for row in await self._session.scalars(
                select(FillRecord)
                .where(
                    FillRecord.exec_id.in_(identifiers), FillRecord.environment == self._environment
                )
                .order_by(FillRecord.exchange_time, FillRecord.exec_id)
            )
        ]
        entry_fills = [fill for fill in fills if fill.exec_id in cycle.entry_fill_ids]
        entries, protection = [], []
        for link in sorted({fill.order_link_id for fill in entry_fills if fill.order_link_id}):
            journal = await self._journal.get_order_journal(link)
            if journal is not None and journal.intent.environment == self._environment:
                entries.append(journal)
                status = await self._journal.get_protection_status(link)
                if status is not None:
                    protection.append(status)
        rows = list(
            await self._session.scalars(
                select(ManualExitAllocationRecord)
                .where(ManualExitAllocationRecord.cycle_id == cycle_id)
                .order_by(
                    ManualExitAllocationRecord.created_at, ManualExitAllocationRecord.intent_id
                )
            )
        )
        allocations = [
            ExitAllocation(
                row.intent_id,
                row.cycle_id,
                row.command_id,
                row.requested_qty,
                row.active,
                row.quantity_step,
            )
            for row in rows
        ]
        exits = []
        for row in rows:
            command = await self._session.get(ManualExitCommandRecord, row.command_id)
            if command is None or command.environment != self._environment:
                raise RepositoryError("Allocated exit command is outside this environment.")
            intent = await self._session.get(OrderIntentRecord, row.intent_id)
            if intent is not None and intent.environment == self._environment:
                journal = await self._journal.get_order_journal(intent.order_link_id)
                if journal is not None:
                    exits.append(journal)
        if len(exits) != len(allocations):
            raise RepositoryError("Allocated exit intent is missing or outside this environment.")
        return ExitFacts(
            cycle,
            entry_fills,
            [fill for fill in fills if fill.exec_id in cycle.exit_fill_ids],
            entries,
            exits,
            allocations,
            protection,
        )

    async def conflict(
        self,
        facts: ExitFacts,
        *,
        own_intent_id: str | None = None,
        own_order_link_id: str | None = None,
        dust_only: bool = False,
    ) -> str | None:
        if facts.cycle.environment != self._environment:
            return "ENVIRONMENT_MISMATCH"
        if facts.cycle.status != TradeCycleStatus.OPEN:
            return "CYCLE_CLOSED"
        if any(row.active and row.intent_id != own_intent_id for row in facts.allocations):
            return "EXIT_ALREADY_PENDING"
        if any(
            entry.intent.request.take_profit is not None
            or entry.intent.request.stop_loss is not None
            or entry.intent.request.order_filter != OrderFilter.ORDER
            or any(
                getattr(entry.intent.request, field) is not None
                for field in (
                    "tp_order_type",
                    "sl_order_type",
                    "tp_limit_price",
                    "sl_limit_price",
                )
            )
            or (
                entry.order is not None
                and (
                    entry.order.order_filter not in (None, OrderFilter.ORDER)
                    or any(
                        getattr(entry.order, field)
                        for field in (
                            "take_profit",
                            "stop_loss",
                            "tp_limit_price",
                            "sl_limit_price",
                            "trigger_price",
                            "stop_order_type",
                        )
                    )
                )
            )
            for entry in facts.entries
        ):
            return "PROTECTION_CONFLICT"
        for status in facts.protection:
            if (
                status.protection_order_ids
                or status.state.value != "UNPROTECTED"
                or status.stop_price is not None
                or status.take_profit_price is not None
            ) and not (
                self._terminal_native_protection(facts, status)
                or await self._pending_own_native_protection(facts, status, own_intent_id)
                or await self._cancelled_never_submitted_native_protection(facts, status)
            ):
                return "PROTECTION_CONFLICT"
        # An ordinary SELL can consume any base holdings. Without explicit allocation,
        # its already executed quantity cannot be safely assigned to one owned cycle.
        if await self._session.scalar(
            select(
                exists().where(
                    FillRecord.environment == self._environment,
                    FillRecord.side == OrderSide.SELL.value,
                    FillRecord.qty > 0,
                    ~exists(
                        select(ManualExitAllocationRecord.intent_id)
                        .join(
                            OrderIntentRecord,
                            OrderIntentRecord.intent_id == ManualExitAllocationRecord.intent_id,
                        )
                        .where(OrderIntentRecord.order_link_id == FillRecord.order_link_id)
                    ),
                )
            )
        ):
            return "UNALLOCATED_SELL_EXECUTIONS"
        known_entries = {entry.intent.intent_id for entry in facts.entries}
        dual_scope = await self._dual_command_scope(facts.cycle.trade_cycle_id)
        active = await self._session.scalars(
            select(OrderIntentRecord).where(
                or_(
                    OrderIntentRecord.environment == self._environment,
                    OrderIntentRecord.environment.is_(None),
                ),
                OrderIntentRecord.status.in_(_ACTIVE),
            )
        )
        for row in active:
            if row.intent_id == own_intent_id or row.order_link_id == own_order_link_id:
                continue
            if row.environment is None:
                return "LEGACY_JOURNAL_UNSCOPED"
            if row.status == InternalOrderStatus.UNKNOWN_SUBMISSION.value:
                return "SUBMISSION_UNKNOWN"
            intent = _row_to_intent(row)
            if intent.request.side == OrderSide.BUY:
                if row.intent_id in known_entries and row.status == InternalOrderStatus.UNPROTECTED:
                    continue
                if dual_scope is not None and await self._peer_autopilot_entry(row, dual_scope):
                    continue
                if dust_only and row.status == InternalOrderStatus.UNPROTECTED:
                    journal = await self._journal.get_order_journal(row.order_link_id)
                    if journal is not None and _complete(journal, entry=True):
                        continue
                return "ENTRY_PENDING"
            if not await self._session.scalar(
                select(
                    exists().where(
                        ManualExitAllocationRecord.intent_id == row.intent_id,
                        ManualExitAllocationRecord.active.is_(True),
                    )
                )
            ):
                return "SELL_CONFLICT"
        return None

    @staticmethod
    def _native_shape(request: SpotOrderRequest) -> bool:
        trigger = getattr(request, "trigger_price", None)
        return (
            request.side == OrderSide.SELL
            and request.order_type.value == "Market"
            and request.order_filter == OrderFilter.TP_SL
            and trigger is not None
            and trigger > 0
            and request.slippage_tolerance is None
            and all(
                getattr(request, field) is None
                for field in (
                    "take_profit",
                    "stop_loss",
                    "tp_order_type",
                    "sl_order_type",
                    "tp_limit_price",
                    "sl_limit_price",
                )
            )
        )

    @classmethod
    def _terminal_native_protection(cls, facts: ExitFacts, status: ProtectionStatus) -> bool:
        """Retained protection ids are safe only after the allocated stop is proven terminal."""
        if facts.cycle.environment != "demo" or len(facts.entries) != 1:
            return False
        entry_id = facts.entries[0].intent.order_link_id
        ids = status.protection_order_ids
        if not ids or status.entry_id != entry_id:
            return False
        verified = set()
        for journal in facts.exits:
            if (
                journal.intent.environment == "demo"
                and cls._native_shape(journal.intent.request)
                and _complete(journal)
                and journal.order is not None
                and journal.order.order_id in ids
                and status.evidence_reference
                == f"standalone-native-stop:v1:{entry_id}:{journal.intent.order_link_id}"
                and any(a.intent_id == journal.intent.intent_id for a in facts.allocations)
            ):
                verified.add(journal.order.order_id)
        return verified == set(ids)

    async def _pending_own_native_protection(
        self, facts: ExitFacts, status: ProtectionStatus, own_intent_id: str | None
    ) -> bool:
        if own_intent_id is None or facts.cycle.environment != "demo" or len(facts.entries) != 1:
            return False
        entry_id = facts.entries[0].intent.order_link_id
        return (
            any(
                journal.intent.intent_id == own_intent_id
                and self._native_shape(journal.intent.request)
                and not journal.fills
                and status.entry_id == entry_id
                and status.state.value == "PENDING_CONFIRMATION"
                and not status.protection_order_ids
                and not status.association_verified
                and status.evidence_reference
                == f"standalone-native-stop:v1:{entry_id}:{journal.intent.order_link_id}"
                for journal in facts.exits
            )
            and await self._journal.native_stop_submission_state(entry_id) == "queued"
        )

    async def _cancelled_never_submitted_native_protection(
        self, facts: ExitFacts, status: ProtectionStatus
    ) -> bool:
        if facts.cycle.environment != "demo" or len(facts.entries) != 1:
            return False
        entry_id = facts.entries[0].intent.order_link_id
        return (
            status.entry_id == entry_id
            and not status.protection_order_ids
            and not status.association_verified
            and await self._journal.native_stop_submission_state(entry_id) == "cancelled"
        )

    async def dust_candidates(self, limit: int) -> list[str]:
        """Bound the entire OPEN inventory, including candidates with incomplete facts."""
        return list(
            await self._session.scalars(
                select(TradeCycleRecord.trade_cycle_id)
                .where(
                    TradeCycleRecord.environment == self._environment,
                    TradeCycleRecord.status == TradeCycleStatus.OPEN.value,
                    TradeCycleRecord.side == OrderSide.BUY.value,
                )
                .order_by(TradeCycleRecord.opened_at, TradeCycleRecord.trade_cycle_id)
                .limit(limit)
            )
        )

    async def projection_candidates(self, limit: int) -> list[str]:
        return list(
            await self._session.scalars(
                select(TradeCycleRecord.trade_cycle_id)
                .where(
                    TradeCycleRecord.environment == self._environment,
                    exists().where(
                        ManualExitAllocationRecord.cycle_id == TradeCycleRecord.trade_cycle_id,
                        or_(
                            ManualExitAllocationRecord.active.is_(True),
                            TradeCycleRecord.status == TradeCycleStatus.OPEN.value,
                        ),
                    ),
                )
                .order_by(TradeCycleRecord.opened_at, TradeCycleRecord.trade_cycle_id)
                .limit(limit)
            )
        )

    async def _synchronize_closed_demo_protection(
        self, facts: ExitFacts, cycle: TradeCycle, inactive: list[str], now: datetime
    ) -> None:
        """Record full owned consumption while keeping the terminal native-stop proof intact."""
        if (
            self._environment != "demo"
            or cycle.environment != "demo"
            or cycle.status != TradeCycleStatus.CLOSED
            or cycle.trade_cycle_id != facts.cycle.trade_cycle_id
            or len(facts.entries) != 1
            or any(item.active and item.intent_id not in inactive for item in facts.allocations)
            or {item.intent_id for item in facts.allocations}
            != {item.intent.intent_id for item in facts.exits}
            or not any(
                item.intent.request.order_filter == OrderFilter.ORDER and item.fills
                for item in facts.exits
            )
        ):
            return
        entry_id = facts.entries[0].intent.order_link_id
        status = await self._journal.get_protection_status(entry_id)
        if (
            status is None
            or status.environment != "demo"
            or (status.checked_at is not None and status.checked_at > now)
            or not (
                self._terminal_native_protection(facts, status)
                or await self._cancelled_never_submitted_native_protection(facts, status)
            )
        ):
            return
        accounting = account_exit(facts)
        if (
            not accounting.entries_complete
            or not accounting.exits_complete
            or accounting.remaining != 0
            or cycle.exit_fill_ids != [fill.exec_id for fill in accounting.exit_fills]
        ):
            return
        consumed = accounting.consumed
        if (
            consumed <= 0
            or consumed != status.entry_qty
            or not 0 <= status.exited_qty <= consumed
            or (status.exited_qty == consumed and status.protected_qty == 0)
        ):
            return
        await self._journal.save_protection_status(
            status.model_copy(
                update={
                    "exited_qty": consumed,
                    "protected_qty": Decimal(0),
                    "checked_at": now,
                }
            ),
            commit=False,
        )
        saved = await self._journal.get_protection_status(entry_id)
        if saved is not None and saved.exited_qty == consumed and saved.checked_at == now:
            await self._journal.record_audit_entry(
                actor="manual-exit-projector",
                action="manual_exit.protection_flat",
                payload={
                    "environment": "demo",
                    "cycle_id": cycle.trade_cycle_id,
                    "entry_id": entry_id,
                    "consumed_qty": str(consumed),
                    "exit_fill_ids": cycle.exit_fill_ids,
                },
                created_at=now,
                commit=False,
            )

    async def save_projection(
        self,
        facts: ExitFacts,
        cycle: TradeCycle,
        inactive: list[str],
        now: datetime,
    ) -> None:
        try:
            await self._journal.save_trade_cycle(cycle, commit=False)
            if inactive:
                await self._session.execute(
                    update(ManualExitAllocationRecord)
                    .where(ManualExitAllocationRecord.intent_id.in_(inactive))
                    .values(active=False, released_at=now)
                )
            await self._synchronize_closed_demo_protection(facts, cycle, inactive, now)
            await self._journal.record_audit_entry(
                actor="manual-exit-projector",
                action="manual_exit.project",
                payload={
                    "environment": self._environment,
                    "cycle_id": cycle.trade_cycle_id,
                    "status": cycle.status.value,
                    "exit_fill_ids": cycle.exit_fill_ids,
                    "released_intents": inactive,
                },
                created_at=now,
                commit=False,
            )
            await self._session.commit()
        except SQLAlchemyError as error:
            await self._session.rollback()
            raise RepositoryError("Failed to project manual exit executions.") from error


class ExitQueuedTradingJournal(QueuedTradingJournal):
    """Guard ordinary/manual commands and atomically reserve a cycle for its explicit exit."""

    def __init__(
        self,
        session: AsyncSession,
        *,
        cycle_id: str | None = None,
        command_id: str | None = None,
        environment: TradingEnvironment = "paper",
        quantity_step: Decimal | None = None,
    ) -> None:
        super().__init__(session)
        self._cycle_id, self._command_id = cycle_id, command_id
        self._environment, self._quantity_step = environment, quantity_step
        self._exits = ManualExitRepository(session, environment)

    async def _active_allocation(self) -> bool:
        return bool(
            await self.db_session.scalar(
                select(
                    exists().where(
                        ManualExitAllocationRecord.active.is_(True),
                        ManualExitAllocationRecord.intent_id == OrderIntentRecord.intent_id,
                        OrderIntentRecord.environment == self._environment,
                    )
                )
            )
        )

    async def _entry_allocation_conflict(self, intent: OrderIntent) -> bool:
        allocations = list(
            await self.db_session.scalars(
                select(ManualExitAllocationRecord)
                .join(
                    OrderIntentRecord,
                    OrderIntentRecord.intent_id == ManualExitAllocationRecord.intent_id,
                )
                .where(
                    ManualExitAllocationRecord.active.is_(True),
                    OrderIntentRecord.environment == self._environment,
                )
            )
        )
        if not allocations:
            return False
        request = intent.request.model_copy(update={"order_link_id": intent.order_link_id})
        if (
            self._environment != "demo"
            or request.side != OrderSide.BUY
            or request.admission_guard is None
            or request.admission_guard.source != "scalp_v1"
            or not await self.scalp_signal_proven(request)
        ):
            return True
        for allocation in allocations:
            proof = await self._exits._dual_monitoring_cycle(allocation.cycle_id)
            command = await self.db_session.get(ManualExitCommandRecord, allocation.command_id)
            allocated = await self.db_session.get(OrderIntentRecord, allocation.intent_id)
            if (
                proof is None
                or command is None
                or allocated is None
                or proof[0].symbol == request.symbol
                or request.symbol not in proof[1]
                or command.environment != "demo"
                or command.actor != "autopilot"
                or command.cycle_ids != [allocation.cycle_id]
                or command.command_id
                not in self._exits._autopilot_command_ids(proof[0].iteration_id)
                or allocated.status == InternalOrderStatus.UNKNOWN_SUBMISSION.value
            ):
                return True
        return False

    async def save_intent(self, intent: OrderIntent, *, commit: bool = True) -> None:
        if intent.environment != self._environment:
            raise DomainValidationError("Exit journal and intent environments differ.")
        try:
            await self.acquire_entry_lock()
            if await self.get_order_journal(intent.order_link_id) is not None:
                raise DuplicateOrderIntentError("Order intent already exists.")
            if self._cycle_id is None:
                if await self._entry_allocation_conflict(intent):
                    raise DomainValidationError("A manual exit is already pending.")
            else:
                facts = await self._exits.facts(self._cycle_id, lock=True)
                command = await self.db_session.get(ManualExitCommandRecord, self._command_id)
                if (
                    facts is None
                    or command is None
                    or not await self._exits._exit_permitted(
                        self._cycle_id, self._command_id, command.actor
                    )
                ):
                    raise DomainValidationError(
                        "Manual exit requires an owned cycle and paused entries."
                    )
                conflict = await self._exits.conflict(facts)
                if conflict:
                    raise DomainValidationError(conflict)
                accounting = account_exit(facts)
                if (
                    intent.request.side != OrderSide.SELL
                    or intent.request.order_type.value != "Market"
                    or not (
                        intent.request.order_filter == OrderFilter.ORDER
                        or (
                            self._environment == "demo"
                            and self._exits._native_shape(intent.request)
                        )
                    )
                    or intent.request.symbol != facts.cycle.symbol
                    or not accounting.entries_complete
                    or not accounting.exits_complete
                    or (self._environment == "demo" and self._quantity_step is None)
                    or intent.request.qty
                    != exit_quantity(accounting.remaining, self._quantity_step)
                    or accounting.remaining <= 0
                    or self._command_id is None
                    or command is None
                    or command.environment != self._environment
                    or self._cycle_id not in command.cycle_ids
                ):
                    raise DomainValidationError(
                        "Exit quantity is not confirmed by its allocated cycle."
                    )
            await super().save_intent(intent, commit=False)
            if self._cycle_id is not None:
                self.db_session.add(
                    ManualExitAllocationRecord(
                        intent_id=intent.intent_id,
                        cycle_id=self._cycle_id,
                        command_id=self._command_id,
                        requested_qty=intent.request.qty,
                        quantity_step=self._quantity_step,
                        active=True,
                        created_at=intent.created_at,
                    )
                )
            if commit:
                await self.db_session.commit()
            else:
                await self.db_session.flush()
        except SQLAlchemyError as error:
            await self.db_session.rollback()
            raise RepositoryError("Failed to persist atomic manual exit allocation.") from error
        except BaseException:
            await self.db_session.rollback()
            raise

    async def may_dispatch(self, intent: OrderIntent) -> bool:
        if intent.environment != self._environment:
            return False
        allocation = await self.db_session.get(ManualExitAllocationRecord, intent.intent_id)
        if allocation is None:
            return not await self._entry_allocation_conflict(intent)
        command = await self.db_session.get(ManualExitCommandRecord, allocation.command_id)
        if (
            not allocation.active
            or command is None
            or not await self._exits._exit_permitted(
                allocation.cycle_id, allocation.command_id, command.actor
            )
        ):
            return False
        facts = await self._exits.facts(allocation.cycle_id, lock=True)
        if facts is None or await self._exits.conflict(facts, own_intent_id=intent.intent_id):
            return False
        if any(entry.fills for entry in facts.exits if entry.intent.intent_id == intent.intent_id):
            return False
        # Own QUEUED order has no attempt/fills yet; earlier exits need complete facts.
        accounting = account_exit(
            replace(
                facts,
                exits=[
                    entry for entry in facts.exits if entry.intent.intent_id != intent.intent_id
                ],
            )
        )
        return (
            accounting.entries_complete
            and accounting.exits_complete
            and (self._environment != "demo" or allocation.quantity_step is not None)
            and exit_quantity(accounting.remaining, allocation.quantity_step) == intent.request.qty
            and allocation.requested_qty == intent.request.qty
        )

    async def proves_owned_exit(self, request: SpotOrderRequest) -> bool:
        """No ordinary SELL receives entry-limit exemptions from its side alone."""
        if request.side != OrderSide.SELL or request.order_type.value != "Market":
            return False
        cycle_id, command_id, step = self._cycle_id, self._command_id, self._quantity_step
        own_intent_id = None
        if cycle_id is None:
            journal = (
                await self.get_order_journal(request.order_link_id)
                if request.order_link_id
                else None
            )
            if journal is None or journal.intent.environment != self._environment:
                return False
            if (
                journal.intent.request.model_copy(update={"order_link_id": request.order_link_id})
                != request
            ):
                return False
            allocation = await self.db_session.get(
                ManualExitAllocationRecord, journal.intent.intent_id
            )
            if allocation is None or not allocation.active:
                return False
            if allocation.requested_qty != request.qty:
                return False
            cycle_id, command_id, step = (
                allocation.cycle_id,
                allocation.command_id,
                allocation.quantity_step,
            )
            own_intent_id = allocation.intent_id
        command = await self.db_session.get(ManualExitCommandRecord, command_id)
        if (
            command is None
            or command.environment != self._environment
            or cycle_id not in command.cycle_ids
            or not await self._exits._exit_permitted(cycle_id, command_id, command.actor)
        ):
            return False
        facts = await self._exits.facts(cycle_id, lock=True)
        if facts is None or await self._exits.conflict(facts, own_intent_id=own_intent_id):
            return False
        if any(entry.fills for entry in facts.exits if entry.intent.intent_id == own_intent_id):
            return False
        accounting = account_exit(
            replace(
                facts,
                exits=[entry for entry in facts.exits if entry.intent.intent_id != own_intent_id],
            )
        )
        return (
            request.symbol == facts.cycle.symbol
            and (
                request.order_filter == OrderFilter.ORDER
                or (self._environment == "demo" and self._exits._native_shape(request))
            )
            and accounting.entries_complete
            and accounting.exits_complete
            and accounting.remaining > 0
            and (self._environment != "demo" or step is not None)
            and request.qty == exit_quantity(accounting.remaining, step)
        )
