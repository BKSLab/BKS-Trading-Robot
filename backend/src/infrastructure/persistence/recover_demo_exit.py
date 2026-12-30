"""Explicit recovery of one already executed DEMO cleanup sale; never submit orders."""

import hashlib
import json
import re
from dataclasses import asdict, dataclass, replace
from decimal import Decimal, InvalidOperation
from pathlib import Path

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.core.clock import UtcNow, system_utc_now
from src.db.models import ExchangeOrderRecord, FillRecord, OrderIntentRecord
from src.db.models.manual_exit import ManualExitAllocationRecord, ManualExitCommandRecord
from src.db.models.operations import TradingControlRecord
from src.domain.trading.enums import (
    InternalOrderStatus,
    OrderFilter,
    OrderSide,
    OrderType,
    TradeCycleStatus,
)
from src.exceptions import DomainValidationError
from src.infrastructure.persistence.repositories.manual_exit import ManualExitRepository
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from src.infrastructure.persistence.repositories.trading_api import TradingApiRepository
from src.services.ports.manual_exit import ExitAllocation
from src.services.ports.trading import OrderJournal
from src.services.trading import order_link_id_for
from src.services.trading.manual_exit import ManualExitProjector, account_exit

ACTOR = "demo-exit-recovery"
AUDIT_ACTION = "manual_exit.retroactive_demo_recovery"
_ACTIVE = (
    "PENDING_SUBMISSION",
    "UNKNOWN_SUBMISSION",
    "ACKNOWLEDGED",
    "PARTIALLY_FILLED",
    "UNPROTECTED",
)


def _require(condition: object, code: str) -> None:
    if not condition:
        raise DomainValidationError(code)


def _quantity(value: object) -> Decimal:
    try:
        result = Decimal(str(value))
    except (InvalidOperation, ValueError) as error:
        raise DomainValidationError("INVALID_EVIDENCE_QUANTITY") from error
    _require(result.is_finite() and result > 0, "INVALID_EVIDENCE_QUANTITY")
    return result


@dataclass(frozen=True)
class RecoveryEvidence:
    reference: str
    cycle_id: str
    entry_intent_id: str
    entry_link: str
    exit_intent_id: str
    exit_link: str
    symbol: str
    entry_qty: Decimal
    exit_qty: Decimal
    expected_remaining: Decimal

    @property
    def command_id(self) -> str:
        value = f"demo-exit-recovery-v1:{self.cycle_id}:{self.exit_intent_id}:{self.reference}"
        return hashlib.sha256(value.encode()).hexdigest()

    @classmethod
    def from_report(
        cls,
        path: Path,
        *,
        sha256: str,
        cycle_id: str,
        exit_intent_id: str,
        expected_remaining: Decimal,
    ) -> "RecoveryEvidence":
        _require(re.fullmatch(r"[0-9a-fA-F]{64}", sha256), "INVALID_EVIDENCE_SHA256")
        _require(path.stat().st_size <= 8_000_000, "EVIDENCE_FILE_TOO_LARGE")
        raw = path.read_bytes()
        digest = hashlib.sha256(raw).hexdigest()
        _require(digest == sha256.lower(), "EVIDENCE_SHA256_MISMATCH")
        report = json.loads(raw)
        _require(
            isinstance(report, dict) and report.get("environment") == "demo", "EVIDENCE_NOT_DEMO"
        )
        intents = report.get("intents", [])
        _require(
            isinstance(intents, list) and len(intents) == 2, "EVIDENCE_REQUIRES_ONE_BUY_ONE_EXIT"
        )
        entries = [
            item
            for item in intents
            if isinstance(item, dict) and f"tc-{item.get('order_link_id')}" == cycle_id
        ]
        exits = [
            item
            for item in intents
            if isinstance(item, dict) and item.get("intent_id") == exit_intent_id
        ]
        _require(len(entries) == len(exits) == 1, "EVIDENCE_IDENTITIES_MISMATCH")
        entry, exit_ = entries[0], exits[0]
        symbol = report.get("symbol")
        _require(symbol in ("BTCUSDT", "ETHUSDT"), "EVIDENCE_SYMBOL_UNSUPPORTED")
        for item, side in ((entry, "Buy"), (exit_, "Sell")):
            request = item.get("request", {})
            _require(
                isinstance(request, dict)
                and request.get("symbol") == symbol
                and request.get("side") == side,
                "EVIDENCE_ORDER_IDENTITY_MISMATCH",
            )
            key = item.get("idempotency_key")
            _require(isinstance(key, str) and key, "EVIDENCE_IDEMPOTENCY_KEY_MISSING")
            assert isinstance(key, str)
            _require(order_link_id_for(key) == item.get("order_link_id"), "EVIDENCE_LINK_MISMATCH")
            _require(
                report.get("cleanup", {}).get("own_states", {}).get(item["order_link_id"])
                == "FILLED",
                "EVIDENCE_ORDER_NOT_FILLED",
            )
        _require(entry["intent_id"] != exit_intent_id, "EVIDENCE_IDENTITIES_MISMATCH")
        _require(
            expected_remaining.is_finite() and expected_remaining > 0, "EXPECTED_RESIDUAL_REQUIRED"
        )
        return cls(
            f"sha256:{digest}",
            cycle_id,
            entry["intent_id"],
            entry["order_link_id"],
            exit_intent_id,
            exit_["order_link_id"],
            symbol,
            _quantity(entry["request"]["qty"]),
            _quantity(exit_["request"]["qty"]),
            expected_remaining,
        )


@dataclass(frozen=True)
class RecoveryResult:
    mode: str
    command_id: str
    cycle_id: str
    entry_intent_id: str
    exit_intent_id: str
    evidence_reference: str
    symbol: str
    owned_before_exit: str
    executed_exit_qty: str
    consumed_exit_qty: str
    owned_remaining: str
    total_fees_usdt: str
    cycle_status: str
    realized_pnl: None = None

    def as_dict(self) -> dict[str, object]:
        return asdict(self)


def _complete(journal: OrderJournal, side: OrderSide, evidence: RecoveryEvidence) -> None:
    order = journal.order
    _require(
        order is not None
        and journal.intent.status == InternalOrderStatus.FILLED
        and order.status == InternalOrderStatus.FILLED,
        "TERMINAL_FULL_FILL_REQUIRED",
    )
    assert order is not None
    _require(journal.intent.environment == order.environment == "demo", "FACTS_NOT_DEMO")
    _require(
        journal.intent.request.side == order.side == side
        and journal.intent.request.symbol == order.symbol == evidence.symbol,
        "ORDER_IDENTITY_MISMATCH",
    )
    _require(
        journal.intent.request.order_filter == OrderFilter.ORDER
        and order.order_filter in (None, OrderFilter.ORDER)
        and journal.intent.request.order_type == order.order_type == OrderType.MARKET,
        "PLAIN_MARKET_ORDERS_REQUIRED",
    )
    _require(
        all(
            getattr(journal.intent.request, field) is None
            for field in (
                "take_profit",
                "stop_loss",
                "tp_order_type",
                "sl_order_type",
                "tp_limit_price",
                "sl_limit_price",
            )
        )
        and not any(
            getattr(order, field)
            for field in (
                "take_profit",
                "stop_loss",
                "tp_limit_price",
                "sl_limit_price",
                "trigger_price",
                "stop_order_type",
            )
        ),
        "PROTECTION_CONFLICT",
    )
    _require(
        journal.fills and order.order_id and order.order_link_id == journal.intent.order_link_id,
        "EXECUTIONS_INCOMPLETE",
    )
    for fill in journal.fills:
        _require(
            fill.environment == "demo"
            and fill.symbol == evidence.symbol
            and fill.side == side
            and fill.order_link_id == journal.intent.order_link_id
            and fill.order_id == order.order_id
            and fill.qty > 0
            and fill.price > 0
            and fill.fee >= 0
            and fill.fee_asset in ("USDT", evidence.symbol.removesuffix("USDT")),
            "EXECUTION_IDENTITY_OR_FEE_INVALID",
        )
    confirmed = sum((fill.qty for fill in journal.fills), Decimal(0))
    expected = evidence.entry_qty if side == OrderSide.BUY else evidence.exit_qty
    _require(
        confirmed == order.qty == order.filled_qty == journal.intent.request.qty == expected,
        "EXECUTIONS_OR_EVIDENCE_QUANTITY_MISMATCH",
    )


class _OnlyRecoveredCycle(ManualExitRepository):
    def __init__(self, session: AsyncSession, cycle_id: str) -> None:
        super().__init__(session, "demo")
        self._only_cycle_id = cycle_id

    async def projection_candidates(self, limit: int) -> list[str]:
        return [self._only_cycle_id]


async def recover_demo_exit(
    sessions: async_sessionmaker[AsyncSession],
    evidence: RecoveryEvidence,
    *,
    apply: bool = False,
    utc_now: UtcNow = system_utc_now,
) -> RecoveryResult:
    """Associate exactly one completed cleanup SELL; dry-run performs no INSERT/UPDATE."""
    now = utc_now()
    _require(re.fullmatch(r"sha256:[0-9a-f]{64}", evidence.reference), "INVALID_EVIDENCE_REFERENCE")
    created = False
    async with sessions() as session, session.begin():
        journal = TradingJournalRepository(session)
        await journal.acquire_entry_lock()
        paused = await session.scalar(
            select(TradingControlRecord.entries_paused)
            .where(
                TradingControlRecord.environment == "demo",
            )
            .with_for_update()
        )
        _require(paused is True, "PAUSE_DEMO_ENTRIES_FIRST")
        await session.execute(
            select(OrderIntentRecord.intent_id)
            .where(
                OrderIntentRecord.intent_id.in_(
                    [evidence.entry_intent_id, evidence.exit_intent_id]
                ),
            )
            .order_by(OrderIntentRecord.intent_id)
            .with_for_update()
        )
        await session.execute(
            select(ExchangeOrderRecord.order_link_id)
            .where(
                ExchangeOrderRecord.order_link_id.in_([evidence.entry_link, evidence.exit_link]),
            )
            .order_by(ExchangeOrderRecord.order_link_id)
            .with_for_update()
        )
        repository = ManualExitRepository(session, "demo")
        facts = await repository.facts(evidence.cycle_id, lock=True)
        exit_ = await TradingApiRepository(session, "demo").order(evidence.exit_intent_id)
        _require(facts is not None and exit_ is not None, "OWNED_DEMO_CYCLE_AND_EXIT_REQUIRED")
        assert facts is not None and exit_ is not None
        _require(
            facts.cycle.status == TradeCycleStatus.OPEN and len(facts.entries) == 1,
            "ONE_OPEN_OWNED_ENTRY_REQUIRED",
        )
        entry = facts.entries[0]
        _require(
            entry.intent.intent_id == evidence.entry_intent_id
            and entry.intent.order_link_id == evidence.entry_link
            and evidence.cycle_id == f"tc-{evidence.entry_link}"
            and exit_.intent.intent_id == evidence.exit_intent_id
            and exit_.intent.order_link_id == evidence.exit_link,
            "EXACT_IDENTITIES_REQUIRED",
        )
        _complete(entry, OrderSide.BUY, evidence)
        _complete(exit_, OrderSide.SELL, evidence)
        _require(not facts.protection, "PROTECTION_CONFLICT")
        _require(
            min(fill.exchange_time for fill in exit_.fills)
            >= max(fill.exchange_time for fill in entry.fills),
            "EXIT_PRECEDES_ENTRY",
        )
        active = await session.scalar(
            select(OrderIntentRecord.intent_id)
            .where(
                (OrderIntentRecord.environment == "demo") | OrderIntentRecord.environment.is_(None),
                OrderIntentRecord.status.in_(_ACTIVE),
            )
            .limit(1)
        )
        _require(active is None, "ACTIVE_OR_UNKNOWN_COMMANDS_EXIST")
        active_allocation = await session.scalar(
            select(ManualExitAllocationRecord.intent_id)
            .join(
                ManualExitCommandRecord,
                ManualExitCommandRecord.command_id == ManualExitAllocationRecord.command_id,
            )
            .where(
                ManualExitCommandRecord.environment == "demo",
                ManualExitAllocationRecord.active.is_(True),
                ManualExitAllocationRecord.intent_id != evidence.exit_intent_id,
            )
            .limit(1)
        )
        _require(active_allocation is None, "ANOTHER_ACTIVE_ALLOCATION_EXISTS")
        other_sale = await session.scalar(
            select(FillRecord.exec_id)
            .where(
                FillRecord.environment == "demo",
                FillRecord.side == OrderSide.SELL.value,
                or_(
                    FillRecord.order_link_id != evidence.exit_link,
                    FillRecord.order_link_id.is_(None),
                ),
            )
            .limit(1)
        )
        _require(other_sale is None, "OTHER_DEMO_SALES_EXIST")
        existing = await session.get(ManualExitAllocationRecord, evidence.exit_intent_id)
        command = await session.get(ManualExitCommandRecord, evidence.command_id)
        if existing is not None:
            _require(
                existing.cycle_id == evidence.cycle_id
                and existing.command_id == evidence.command_id
                and existing.requested_qty == evidence.exit_qty
                and command is not None
                and command.environment == "demo"
                and command.actor == ACTOR
                and command.cycle_ids == [evidence.cycle_id],
                "EXIT_ALREADY_ALLOCATED_DIFFERENTLY",
            )
        else:
            _require(command is None, "RECOVERY_COMMAND_WITHOUT_ALLOCATION")
            _require(not facts.cycle.exit_fill_ids, "CYCLE_ALREADY_HAS_EXIT_EXECUTIONS")
        _require(
            all(item.intent_id == evidence.exit_intent_id for item in facts.allocations),
            "CYCLE_ALREADY_HAS_ANOTHER_EXIT",
        )
        base_facts = replace(
            facts,
            cycle=facts.cycle.model_copy(update={"exit_fill_ids": []}),
            recorded_exit_fills=[],
            exits=[],
            allocations=[],
        )
        before = account_exit(base_facts)
        planned = replace(
            base_facts,
            exits=[exit_],
            allocations=[
                ExitAllocation(
                    evidence.exit_intent_id,
                    evidence.cycle_id,
                    evidence.command_id,
                    evidence.exit_qty,
                    True,
                )
            ],
        )
        after = account_exit(planned)
        _require(before.entries_complete and after.exits_complete, "EXECUTIONS_INCOMPLETE")
        _require(after.remaining == evidence.expected_remaining > 0, "OWNED_RESIDUAL_MISMATCH")
        # Reuse the full protection/conflict guard after excluding only this proved historical sale.
        if apply and existing is None:
            session.add(
                ManualExitCommandRecord(
                    command_id=evidence.command_id,
                    environment="demo",
                    cycle_ids=[evidence.cycle_id],
                    errors={},
                    actor=ACTOR,
                    created_at=now,
                )
            )
            await session.flush()
            session.add(
                ManualExitAllocationRecord(
                    intent_id=evidence.exit_intent_id,
                    cycle_id=evidence.cycle_id,
                    command_id=evidence.command_id,
                    requested_qty=evidence.exit_qty,
                    quantity_step=None,
                    active=True,
                    created_at=now,
                )
            )
            await session.flush()
            staged = await repository.facts(evidence.cycle_id, lock=True)
            assert staged is not None
            conflict = await repository.conflict(staged, own_intent_id=evidence.exit_intent_id)
            _require(conflict is None, conflict or "RECOVERY_CONFLICT")
            await journal.record_audit_entry(
                actor=ACTOR,
                action=AUDIT_ACTION,
                payload={
                    "environment": "demo",
                    "command_id": evidence.command_id,
                    "cycle_id": evidence.cycle_id,
                    "exit_intent_id": evidence.exit_intent_id,
                    "evidence_reference": evidence.reference,
                    "owned_remaining": str(after.remaining),
                },
                created_at=now,
                commit=False,
            )
            created = True
        result = RecoveryResult(
            "applied" if apply and created else "already_applied" if apply else "dry_run",
            evidence.command_id,
            evidence.cycle_id,
            evidence.entry_intent_id,
            evidence.exit_intent_id,
            evidence.reference,
            evidence.symbol,
            str(before.remaining),
            str(evidence.exit_qty),
            str(before.remaining - after.remaining),
            str(after.remaining),
            str(after.fees),
            "OPEN",
        )
    if apply:
        await ManualExitProjector(
            sessions,
            lambda session: _OnlyRecoveredCycle(session, evidence.cycle_id),
            utc_now=utc_now,
        ).project()
    return result
