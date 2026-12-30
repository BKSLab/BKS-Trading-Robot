"""Retroactive recovery never invents fills, posts orders or erases residual holdings."""

import hashlib
import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace

import pytest
import pytest_asyncio
from sqlalchemy import event, func, select, update
from src.db.models import (
    ExchangeOrderRecord,
    FillRecord,
    OrderIntentRecord,
    TradeCycleRecord,
    TradingAuditRecord,
)
from src.db.models.manual_exit import ManualExitAllocationRecord, ManualExitCommandRecord
from src.db.models.operations import TradingControlRecord
from src.domain.trading.enums import InternalOrderStatus, OrderSide, OrderType
from src.domain.trading.models import ExchangeOrder, Fill, OrderIntent, SpotOrderRequest
from src.exceptions import DomainValidationError
from src.infrastructure.persistence.recover_demo_exit import (
    AUDIT_ACTION,
    RecoveryEvidence,
    recover_demo_exit,
)
from src.infrastructure.persistence.repositories.manual_exit import ManualExitRepository
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from src.services.trading import order_link_id_for
from src.services.trading.lifecycle import OrderLifecycleService
from src.services.trading.manual_exit import account_exit

_NOW = datetime(2026, 10, 16, 12, tzinfo=UTC)


@pytest_asyncio.fixture
async def incident(session_factory, db_session, tmp_path):
    entries = []
    for label, side, qty, fee, asset in (
        ("buy", OrderSide.BUY, "0.00321", "0.00000321", "ETH"),
        ("cleanup", OrderSide.SELL, "0.00320", "0.0064", "USDT"),
    ):
        key = f"bks-demo-app-incident-{label}"
        link = order_link_id_for(key)
        time = _NOW + timedelta(seconds=len(entries))
        intent = OrderIntent(
            intent_id=f"intent-{label}",
            order_link_id=link,
            environment="demo",
            request=SpotOrderRequest(
                symbol="ETHUSDT",
                side=side,
                order_type=OrderType.MARKET,
                qty=Decimal(qty),
                slippage_tolerance=Decimal("0.5"),
            ),
            status=InternalOrderStatus.FILLED,
            created_at=time,
        )
        order = ExchangeOrder(
            environment="demo",
            order_id=f"exchange-{label}",
            order_link_id=link,
            symbol="ETHUSDT",
            side=side,
            order_type=OrderType.MARKET,
            qty=Decimal(qty),
            filled_qty=Decimal(qty),
            status=InternalOrderStatus.FILLED,
            created_at=time,
            updated_at=time,
        )
        fill = Fill(
            environment="demo",
            exec_id=f"exec-{label}",
            order_id=order.order_id,
            order_link_id=link,
            symbol="ETHUSDT",
            side=side,
            qty=Decimal(qty),
            price=Decimal("2000"),
            fee=Decimal(fee),
            fee_asset=asset,
            exchange_time=time,
            observed_at=time,
        )
        journal = TradingJournalRepository(db_session)
        await journal.record_submission(intent, order, [fill])
        await OrderLifecycleService(
            journal, environment="demo", utc_now=lambda: _NOW
        ).apply_observation(link)
        entries.append(
            {
                "label": label,
                "intent_id": intent.intent_id,
                "order_link_id": link,
                "idempotency_key": key,
                "request": intent.request.model_dump(mode="json"),
            }
        )
    db_session.add(TradingControlRecord(environment="demo", entries_paused=True, updated_at=_NOW))
    await db_session.commit()
    report = {
        "environment": "demo",
        "symbol": "ETHUSDT",
        "intents": entries,
        "cleanup": {"own_states": {item["order_link_id"]: "FILLED" for item in entries}},
    }
    path = tmp_path / "incident.json"
    path.write_text(json.dumps(report), encoding="utf-8")
    sha256 = hashlib.sha256(path.read_bytes()).hexdigest()
    evidence = RecoveryEvidence.from_report(
        path,
        sha256=sha256,
        cycle_id=f"tc-{entries[0]['order_link_id']}",
        exit_intent_id="intent-cleanup",
        expected_remaining=Decimal("0.00000679"),
    )
    yield SimpleNamespace(sessions=session_factory, evidence=evidence, path=path, sha256=sha256)


async def _immutable(sessions):
    async with sessions() as session:
        return {
            model.__tablename__: [
                {column.name: getattr(row, column.name) for column in model.__table__.columns}
                for row in await session.scalars(select(model))
            ]
            for model in (OrderIntentRecord, ExchangeOrderRecord, FillRecord)
        }


async def _counts(sessions):
    async with sessions() as session:
        return [
            await session.scalar(select(func.count()).select_from(model))
            for model in (
                ManualExitCommandRecord,
                ManualExitAllocationRecord,
                TradingAuditRecord,
            )
        ]


async def test_recovery_dry_run_is_read_only_and_exposes_exact_owned_residual(incident):
    env = incident
    before, counts = await _immutable(env.sessions), await _counts(env.sessions)
    statements = []

    def observe(_connection, _cursor, statement, _parameters, _context, _many):
        statements.append(statement.strip().split()[0].upper())

    engine = env.sessions.kw["bind"].sync_engine
    event.listen(engine, "before_cursor_execute", observe)
    try:
        result = await recover_demo_exit(env.sessions, env.evidence)
    finally:
        event.remove(engine, "before_cursor_execute", observe)
    assert not {"INSERT", "UPDATE", "DELETE"} & set(statements)
    assert result.mode == "dry_run" and Decimal(result.owned_remaining) == Decimal("0.00000679")
    assert result.cycle_status == "OPEN" and result.realized_pnl is None
    assert await _immutable(env.sessions) == before
    assert await _counts(env.sessions) == counts


async def test_recovery_apply_replay_uses_existing_projector_and_never_changes_exchange_facts(
    incident,
):
    env = incident
    before = await _immutable(env.sessions)
    result = await recover_demo_exit(env.sessions, env.evidence, apply=True, utc_now=lambda: _NOW)
    assert result.mode == "applied"
    async with env.sessions() as session:
        facts = await ManualExitRepository(session, "demo").facts(env.evidence.cycle_id)
        assert facts.cycle.status.value == "OPEN" and facts.cycle.realized_pnl is None
        assert facts.cycle.exit_fill_ids == ["exec-cleanup"]
        assert account_exit(facts).remaining == Decimal("0.00000679")
        assert facts.cycle.fees_total == Decimal("0.01282")
        allocation = await session.get(ManualExitAllocationRecord, "intent-cleanup")
        assert allocation.command_id == result.command_id and not allocation.active
        audit = (
            await session.scalars(
                select(TradingAuditRecord).where(
                    TradingAuditRecord.action == AUDIT_ACTION,
                )
            )
        ).one()
        assert audit.payload["evidence_reference"] == env.evidence.reference
    counts = await _counts(env.sessions)
    replay = await recover_demo_exit(env.sessions, env.evidence, apply=True)
    assert replay.mode == "already_applied" and replay.command_id == result.command_id
    assert await _counts(env.sessions) == counts
    assert await _immutable(env.sessions) == before


@pytest.mark.parametrize(
    "model,field,value",
    [
        (OrderIntentRecord, "intent_id", "intent-cleanup"),
        (ExchangeOrderRecord, "order_link_id", order_link_id_for("bks-demo-app-incident-cleanup")),
        (FillRecord, "exec_id", "exec-cleanup"),
        (TradeCycleRecord, "trade_cycle_id", "cycle"),
    ],
)
async def test_recovery_refuses_foreign_environment_without_writes(incident, model, field, value):
    env = incident
    if value == "cycle":
        value = env.evidence.cycle_id
    async with env.sessions() as session:
        await session.execute(
            update(model).where(getattr(model, field) == value).values(environment="paper")
        )
        await session.commit()
    counts = await _counts(env.sessions)
    with pytest.raises(DomainValidationError):
        await recover_demo_exit(env.sessions, env.evidence, apply=True)
    assert await _counts(env.sessions) == counts


async def test_recovery_refuses_oversell_and_wrong_residual_before_allocation(incident):
    env = incident
    with pytest.raises(DomainValidationError, match="OWNED_RESIDUAL_MISMATCH"):
        await recover_demo_exit(
            env.sessions, replace(env.evidence, expected_remaining=Decimal("0.1")), apply=True
        )
    async with env.sessions() as session:
        await session.execute(
            update(OrderIntentRecord)
            .where(
                OrderIntentRecord.intent_id == "intent-cleanup",
            )
            .values(qty=Decimal("0.00321"))
        )
        await session.execute(
            update(ExchangeOrderRecord)
            .where(
                ExchangeOrderRecord.order_link_id == env.evidence.exit_link,
            )
            .values(qty=Decimal("0.00321"), filled_qty=Decimal("0.00321"))
        )
        await session.execute(
            update(FillRecord)
            .where(FillRecord.exec_id == "exec-cleanup")
            .values(qty=Decimal("0.00321"))
        )
        await session.commit()
    with pytest.raises(DomainValidationError, match="exceed"):
        await recover_demo_exit(
            env.sessions, replace(env.evidence, exit_qty=Decimal("0.00321")), apply=True
        )
    assert (await _counts(env.sessions))[:2] == [0, 0]


@pytest.mark.parametrize("condition", ["unpaused", "unknown", "protection", "other-sale"])
async def test_recovery_refuses_conflicting_ledger_conditions(incident, condition):
    env = incident
    async with env.sessions() as session:
        if condition == "unpaused":
            await session.execute(update(TradingControlRecord).values(entries_paused=False))
        elif condition == "unknown":
            await session.execute(
                update(OrderIntentRecord)
                .where(
                    OrderIntentRecord.intent_id == env.evidence.entry_intent_id,
                )
                .values(status="UNKNOWN_SUBMISSION")
            )
        elif condition == "protection":
            await session.execute(
                update(ExchangeOrderRecord)
                .where(
                    ExchangeOrderRecord.order_link_id == env.evidence.entry_link,
                )
                .values(protection_metadata={"take_profit": "2100"})
            )
        else:
            journal = TradingJournalRepository(session)
            fill = (await journal.get_order_journal(env.evidence.exit_link)).fills[0]
            await journal.append_fills(
                [
                    fill.model_copy(
                        update={
                            "exec_id": "another-sale",
                            "order_link_id": None,
                        }
                    )
                ],
                commit=False,
            )
        await session.commit()
    counts = await _counts(env.sessions)
    with pytest.raises(DomainValidationError):
        await recover_demo_exit(env.sessions, env.evidence, apply=True)
    assert await _counts(env.sessions) == counts


async def test_recovery_evidence_requires_exact_hash_and_identifiers(incident):
    env = incident
    with pytest.raises(DomainValidationError, match="SHA256_MISMATCH"):
        RecoveryEvidence.from_report(
            env.path,
            sha256="0" * 64,
            cycle_id=env.evidence.cycle_id,
            exit_intent_id=env.evidence.exit_intent_id,
            expected_remaining=Decimal("0.00000679"),
        )
    with pytest.raises(DomainValidationError, match="IDENTITIES_MISMATCH"):
        RecoveryEvidence.from_report(
            env.path,
            sha256=env.sha256,
            cycle_id=env.evidence.cycle_id,
            exit_intent_id="different-exit",
            expected_remaining=Decimal("0.00000679"),
        )


@pytest.mark.parametrize(
    "selected", [False, True], ids=["another-active-allocation", "exit-already-bound"]
)
async def test_recovery_does_not_steal_or_replace_an_existing_allocation(incident, selected):
    env = incident
    async with env.sessions() as session:
        identity = env.evidence.exit_intent_id
        if not selected:
            other = OrderIntent(
                intent_id="other-exit",
                environment="demo",
                order_link_id="other-exit",
                request=SpotOrderRequest(
                    symbol="ETHUSDT",
                    side=OrderSide.SELL,
                    order_type=OrderType.MARKET,
                    qty=Decimal("0.001"),
                ),
                status=InternalOrderStatus.CANCELED,
                created_at=_NOW,
            )
            await TradingJournalRepository(session).save_intent(other)
            identity = other.intent_id
        session.add(
            ManualExitCommandRecord(
                command_id="another-command",
                environment="demo",
                cycle_ids=[env.evidence.cycle_id],
                errors={},
                actor="test",
                created_at=_NOW,
            )
        )
        await session.flush()
        session.add(
            ManualExitAllocationRecord(
                intent_id=identity,
                cycle_id=env.evidence.cycle_id,
                command_id="another-command",
                requested_qty=Decimal("0.00320"),
                active=not selected,
                created_at=_NOW,
            )
        )
        await session.commit()
    counts = await _counts(env.sessions)
    with pytest.raises(DomainValidationError):
        await recover_demo_exit(env.sessions, env.evidence, apply=True)
    assert await _counts(env.sessions) == counts
