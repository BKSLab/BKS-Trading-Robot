"""Allocated DEMO closes use only owned net fills; fake exchange and real PostgreSQL."""

import asyncio
import os
import subprocess
import sys
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock
from uuid import uuid4

import asyncpg
import pytest
import pytest_asyncio
from sqlalchemy import select
from sqlalchemy.engine import make_url
from src.api.v1.manual_exit import close_positions
from src.db.models import OrderIntentRecord
from src.db.models.manual_exit import ManualExitAllocationRecord, ManualExitCommandRecord
from src.dependencies.manual_exit import exit_journal, exit_repository
from src.domain.trading.enums import (
    InternalOrderStatus,
    OrderSide,
    OrderType,
    ProtectionState,
    TradeCycleStatus,
)
from src.domain.trading.models import AssetBalance, ProtectionStatus, SpotOrderRequest
from src.exceptions import DomainValidationError, SubmissionOutcomeUnknownError
from src.infrastructure.bybit.errors import TransportError
from src.infrastructure.persistence.repositories.manual_exit import (
    ExitQueuedTradingJournal,
    ManualExitRepository,
)
from src.infrastructure.persistence.repositories.operations import OperationsRepository
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from src.schemas.manual_exit import ClosePositionsCommand
from src.services.operations import OperationsService
from src.services.time_sync import TimeSyncError
from src.services.trading import order_link_id_for
from src.services.trading.manual_exit import (
    ManualExitProjector,
    ManualExitService,
    account_exit,
    exit_quantity,
    manual_exit_command_id,
)
from tests.integration.test_demo_runtime_recovery import _NOW, _execution_message
from tests.integration.test_demo_runtime_recovery import demo as demo


@pytest_asyncio.fixture
async def demo_exit(demo):  # noqa: F811 - reused fixture
    env = demo
    env.exchange.balances = AsyncMock(
        return_value=[
            AssetBalance(environment="demo", asset="USDT", free="1000", locked="0"),
            # Includes unrelated holdings. Only the allocated cycle can size an exit.
            AssetBalance(environment="demo", asset="BTC", free="1000", locked="0"),
        ]
    )
    repositories = exit_repository("demo")
    original_factory = env.make_runtime

    def configure(runtime):
        runtime._queued_journal_factory = lambda session: ExitQueuedTradingJournal(
            session, environment="demo"
        )
        runtime._exit_projector = ManualExitProjector(
            env.sessions, repositories, utc_now=lambda: _NOW
        )
        return runtime

    def make_runtime():
        return configure(original_factory())

    def close_service(runtime):
        return ManualExitService(
            env.sessions,
            repositories,
            lambda cycle, command, step: exit_journal(cycle, command, step, environment="demo"),
            runtime,
            command_limit=20,
            projector=runtime._exit_projector,
            utc_now=lambda: _NOW,
        )

    env.make_runtime = make_runtime
    configure(env.runtime)
    env.close_service = close_service
    env.close = close_service(env.runtime)
    env.operations = OperationsService(
        env.sessions,
        OperationsRepository,
        env.runtime,
        environment="demo",
        command_limit=20,
        utc_now=lambda: _NOW,
    )
    yield env


async def _buy(env, *, dust=False, protected=False):
    request = SpotOrderRequest(
        symbol="BTCUSDT",
        side=OrderSide.BUY,
        order_type=OrderType.LIMIT,
        qty=Decimal("2"),
        price=Decimal("100"),
        take_profit=Decimal("110") if protected else None,
        stop_loss=Decimal("90") if protected else None,
    )
    intent = await env.runtime.prepare(request, actor="demo-test", key="buy", correlation_id=None)
    assert await env.runtime.process_queue_once() == 1
    env.exchange.fill(
        intent.order_link_id, price="100", fee="0.00005" if dust else "0", asset="BTC"
    )
    env.exchange.fill(intent.order_link_id, price="100", fee="0.1", asset="USDT")
    await env.runtime.reconcile()
    await env.operations.pause(True, actor="demo-test")
    return intent


@pytest.mark.parametrize("dust", [False, True], ids=["full-close", "dust-stays-open"])
@pytest.mark.parametrize("scoped", [False, True], ids=["bulk", "exact-cycle"])
async def test_demo_close_allocates_floor_of_owned_net_qty_and_projects_actual_fills(
    demo_exit, dust, scoped
):
    env = demo_exit
    entry = await _buy(env, dust=dust)
    response = await close_positions(
        ClosePositionsCommand(
            confirmed=True, cycle_id=f"tc-{entry.order_link_id}" if scoped else None
        ),
        type("Admin", (), {"username": "demo-test"})(),
        env.close,
        "close",
    )
    assert response.environment == response.mode == "demo"
    assert response.errors == [] and len(response.items) == 1
    exit_id = response.items[0].intent_id
    exit_entry = await env.queries.order(exit_id)
    expected_qty = Decimal("1.9999") if dust else Decimal("2")
    assert exit_entry.intent.request.qty == expected_qty
    assert exit_entry.intent.request.slippage_tolerance == Decimal("0.5")
    assert exit_entry.intent.environment == "demo"
    command = manual_exit_command_id("demo", "close")
    assert exit_entry.intent.order_link_id == order_link_id_for(
        f"manual-exit:{command}:tc-{entry.order_link_id}"
    )
    async with env.sessions() as session:
        allocation = await session.get(ManualExitAllocationRecord, exit_id)
        assert allocation.quantity_step == Decimal("0.0001")
        assert allocation.requested_qty == expected_qty and allocation.active

    # Recreate the owner before dispatch; the persisted step still proves the floor quantity.
    await env.runtime.stop()
    restored = env.make_runtime()
    await restored.initialize()
    assert await restored.process_queue_once() == 1
    outgoing = env.exchange.submissions[-1]
    assert outgoing.side == OrderSide.SELL and outgoing.qty == expected_qty
    assert outgoing.slippage_tolerance == Decimal("0.5")
    fill = env.exchange.fill(
        exit_entry.intent.order_link_id,
        qty=str(expected_qty),
        price="110",
        fee=str(expected_qty * Decimal("0.11")),
        asset="USDT",
    )
    await env.processor().process_message(_execution_message([fill]))
    await restored.reconcile()
    await restored.reconcile()
    cycle = (await env.queries.order(entry.intent_id)).trade_cycle
    assert cycle.exit_fill_ids == [fill.exec_id]
    assert cycle.status == (TradeCycleStatus.OPEN if dust else TradeCycleStatus.CLOSED)
    assert (cycle.realized_pnl is None) == dust
    async with env.sessions() as session:
        facts = await ManualExitRepository(session, "demo").facts(cycle.trade_cycle_id)
        assert account_exit(facts).remaining == (Decimal("0.00005") if dust else Decimal("0"))
        allocation = await session.get(ManualExitAllocationRecord, exit_id)
        assert not allocation.active
    close = env.close_service(restored)
    replay = await close.close("close", actor="demo-test")
    assert replay.items[0].intent_id == exit_id
    if dust:
        remaining = await close.close("close-dust", actor="demo-test")
        assert remaining.items == [] and remaining.errors[0].reason == "DUST_REMAINS"
    assert len(env.exchange.submissions) == 2


@pytest.mark.parametrize("source", ["request", "snapshot", "children"])
async def test_demo_close_keeps_native_protection_conflict(demo_exit, source):
    env = demo_exit
    entry = await _buy(env, protected=source == "request")
    if source != "request":
        async with env.sessions() as session:
            journal = TradingJournalRepository(session)
            if source == "snapshot":
                observed = (await env.queries.order(entry.intent_id)).order
                await journal.save_exchange_order(
                    observed.model_copy(
                        update={
                            "take_profit": Decimal("110"),
                        }
                    )
                )
            else:
                await journal.save_protection_status(
                    ProtectionStatus(
                        entry_id=entry.order_link_id,
                        environment="demo",
                        state=ProtectionState.PROTECTED,
                        protection_order_ids=["native-child"],
                        association_verified=True,
                        entry_qty=Decimal("2"),
                        exited_qty=Decimal("0"),
                        checked_at=_NOW,
                        stop_price=Decimal("90"),
                    )
                )
    result = await env.close.close("protected", actor="demo-test")
    assert result.items == [] and result.errors[0].reason == "PROTECTION_CONFLICT"
    assert len(env.exchange.submissions) == 1
    async with env.sessions() as session:
        assert list(await session.scalars(select(ManualExitAllocationRecord))) == []


@pytest.mark.parametrize(
    "status,reason",
    [
        (InternalOrderStatus.UNKNOWN_SUBMISSION, "SUBMISSION_UNKNOWN"),
        (InternalOrderStatus.ACKNOWLEDGED, "ENTRY_PENDING"),
    ],
)
async def test_demo_close_requires_terminal_entry_and_no_unknown_command(demo_exit, status, reason):
    env = demo_exit
    entry = await _buy(env)
    async with env.sessions() as session:
        record = await session.get(OrderIntentRecord, entry.intent_id)
        record.status = status.value
        await session.commit()
    result = await env.close.close("not-terminal", actor="demo-test")
    assert result.items == [] and result.errors[0].reason == reason
    assert len(env.exchange.submissions) == 1


async def test_demo_close_unknown_exit_ack_restarts_without_duplicate_or_guessed_position(
    demo_exit,
):
    env = demo_exit
    entry = await _buy(env)
    result = await env.close.close("unknown-exit", actor="demo-test")
    exit_entry = await env.queries.order(result.items[0].intent_id)
    env.exchange.lose_create_ack = True
    with pytest.raises(SubmissionOutcomeUnknownError):
        await env.runtime.process_queue_once()
    await env.runtime.stop()
    restored = env.make_runtime()
    await restored.initialize()
    assert await restored.process_queue_once() == 0
    fill = env.exchange.fill(
        exit_entry.intent.order_link_id, qty="2", price="110", fee="0.22", asset="USDT"
    )
    await restored.reconcile()
    await env.processor().process_message(_execution_message([fill]))
    await restored.reconcile()
    replay = await env.close_service(restored).close("unknown-exit", actor="demo-test")
    assert replay.items[0].intent_id == exit_entry.intent.intent_id
    assert len(env.exchange.submissions) == 2
    assert (await env.queries.order(entry.intent_id)).trade_cycle.status == TradeCycleStatus.CLOSED


@pytest.mark.parametrize("retry", [False, True], ids=["manual-error-immutable", "autopilot-retry"])
@pytest.mark.parametrize(
    "reason",
    [
        "STALE_MARKET_DATA",
        "PRIVATE_STREAM_LOST",
        "TIME_SYNC",
        "BALANCE_UNVERIFIED",
    ],
)
async def test_transient_preflight_retry_keeps_same_command_and_never_repeats_unknown(
    demo_exit, retry, reason, monkeypatch
):
    env = demo_exit
    entry = await _buy(env)
    cycle_id = f"tc-{entry.order_link_id}"
    book = env.runtime._cache.book_snapshot("BTCUSDT")
    original_heartbeat = env.exchange.last_heartbeat_at
    original_verify = env.runtime._time_sync.verify
    if reason == "STALE_MARKET_DATA":
        env.runtime._cache.mark_books_stale()
    elif reason == "PRIVATE_STREAM_LOST":
        monkeypatch.setattr(env.exchange, "last_heartbeat_at", lambda: None)
    elif reason == "TIME_SYNC":
        monkeypatch.setattr(
            env.runtime._time_sync,
            "verify",
            AsyncMock(side_effect=TimeSyncError("Clock unavailable.")),
        )
    else:
        env.exchange.balances.side_effect = TransportError("Balance read unavailable.")
    key = "autopilot-exit:stale-boot"
    first = await env.close.close(key, actor="autopilot", cycle_id=cycle_id)
    assert not first.items and first.errors[0].reason == reason
    command_id = manual_exit_command_id("demo", key)
    async with env.sessions() as session:
        repository = ManualExitRepository(session, "demo")
        assert await repository.command_intent(command_id, cycle_id) is None
        command = await session.get(ManualExitCommandRecord, command_id)
        assert command.errors == {cycle_id: reason}
        assert list(await session.scalars(select(ManualExitAllocationRecord))) == []
    env.runtime._cache.apply_restored("BTCUSDT", book=book)
    monkeypatch.setattr(env.exchange, "last_heartbeat_at", original_heartbeat)
    monkeypatch.setattr(env.runtime._time_sync, "verify", original_verify)
    env.exchange.balances.side_effect = None
    options = {"retry_preflight_failures": True} if retry else {}
    second = await env.close.close(key, actor="autopilot", cycle_id=cycle_id, **options)
    if not retry:
        assert not second.items and second.errors == first.errors
        assert len(env.exchange.submissions) == 1
        return
    assert not second.errors and len(second.items) == 1
    exit_id = second.items[0].intent_id
    third = await env.close.close(key, actor="autopilot", cycle_id=cycle_id, **options)
    assert third.items[0].intent_id == exit_id
    env.exchange.lose_create_ack = True
    with pytest.raises(SubmissionOutcomeUnknownError):
        await env.runtime.process_queue_once()
    assert (
        await env.queries.order(exit_id)
    ).intent.status == InternalOrderStatus.UNKNOWN_SUBMISSION
    unknown = await env.close.close(key, actor="autopilot", cycle_id=cycle_id, **options)
    assert not unknown.errors and unknown.items[0].intent_id == exit_id
    assert await env.runtime.process_queue_once() == 0
    assert len(env.exchange.submissions) == 2
    async with env.sessions() as session:
        exits = list(
            await session.scalars(
                select(OrderIntentRecord).where(OrderIntentRecord.side == OrderSide.SELL.value)
            )
        )
        assert len(exits) == 1 and exits[0].intent_id == exit_id


@pytest.mark.parametrize(
    "status,reason",
    [
        (InternalOrderStatus.ACKNOWLEDGED, "ENTRY_PENDING"),
        (InternalOrderStatus.UNKNOWN_SUBMISSION, "SUBMISSION_UNKNOWN"),
    ],
)
async def test_autopilot_stale_retry_revalidates_current_conflicts_and_keeps_other_errors(
    demo_exit, status, reason
):
    env = demo_exit
    entry = await _buy(env)
    cycle_id = f"tc-{entry.order_link_id}"
    book = env.runtime._cache.book_snapshot("BTCUSDT")
    env.runtime._cache.mark_books_stale()
    first = await env.close.close("retry-current-facts", actor="autopilot", cycle_id=cycle_id)
    assert first.errors[0].reason == "STALE_MARKET_DATA" and not first.items
    env.runtime._cache.apply_restored("BTCUSDT", book=book)
    async with env.sessions() as session:
        record = await session.get(OrderIntentRecord, entry.intent_id)
        record.status = status.value
        await session.commit()
    denied = await env.close.close(
        "retry-current-facts", actor="autopilot", cycle_id=cycle_id, retry_preflight_failures=True
    )
    assert denied.errors[0].reason == reason and not denied.items
    async with env.sessions() as session:
        record = await session.get(OrderIntentRecord, entry.intent_id)
        record.status = InternalOrderStatus.FILLED.value
        await session.commit()
    replay = await env.close.close(
        "retry-current-facts", actor="autopilot", cycle_id=cycle_id, retry_preflight_failures=True
    )
    assert replay.errors == denied.errors and not replay.items
    assert len(env.exchange.submissions) == 1


async def test_demo_accounting_and_repository_reject_foreign_cycle_facts(demo_exit):
    env = demo_exit
    entry = await _buy(env)
    cycle_id = f"tc-{entry.order_link_id}"
    async with env.sessions() as session:
        assert await ManualExitRepository(session, "paper").facts(cycle_id) is None
        facts = await ManualExitRepository(session, "demo").facts(cycle_id)
    foreign = facts.entry_fills[0].model_copy(update={"environment": "paper"})
    with pytest.raises(DomainValidationError):
        account_exit(replace(facts, entry_fills=[foreign, *facts.entry_fills[1:]]))
    with pytest.raises(DomainValidationError):
        ManualExitRepository(None, "live")
    with pytest.raises(DomainValidationError):
        ManualExitRepository(None, "testnet")
    assert manual_exit_command_id("paper", "same") != manual_exit_command_id("demo", "same")
    assert exit_quantity(Decimal("1.99995"), Decimal("0.0001")) == Decimal("1.9999")


def test_demo_exit_migration_preserves_paper_and_refuses_to_discard_demo_history(postgres_url):
    database_name = "demo_exit_migration_" + uuid4().hex
    source = make_url(postgres_url).set(drivername="postgresql")
    target = source.set(database=database_name)

    async def execute(url, statement, *arguments):
        connection = await asyncpg.connect(url.render_as_string(hide_password=False))
        try:
            return await connection.fetch(statement, *arguments)
        finally:
            await connection.close()

    environment = {
        **os.environ,
        "POSTGRES_HOST": target.host or "localhost",
        "POSTGRES_PORT": str(target.port or 5432),
        "POSTGRES_USER": target.username or "",
        "POSTGRES_PASSWORD": target.password or "",
        "POSTGRES_DB": database_name,
        "TRADING_MODE": "paper",
        "LLM_ENABLED": "false",
        "BYBIT_OBSERVATION_ENABLED": "false",
    }

    def migrate(direction, revision):
        return subprocess.run(
            [sys.executable, "-m", "alembic", direction, revision],
            cwd=Path(__file__).resolve().parents[2],
            env=environment,
            capture_output=True,
            text=True,
            timeout=45,
            check=False,
        )

    def query(statement, *arguments):
        return asyncio.run(execute(target, statement, *arguments))

    asyncio.run(execute(source, f'CREATE DATABASE "{database_name}"'))
    try:
        before = migrate("upgrade", "0017_market_slippage")
        assert before.returncode == 0, before.stderr
        query(
            "INSERT INTO manual_exit_commands VALUES "
            "('paper-before', 'paper', '[]'::jsonb, '{}'::jsonb, 'migration', $1)",
            _NOW,
        )
        after = migrate("upgrade", "0018_demo_manual_exit")
        assert after.returncode == 0, after.stderr
        query(
            "INSERT INTO manual_exit_commands VALUES "
            "('demo-after', 'demo', '[]'::jsonb, '{}'::jsonb, 'migration', $1)",
            _NOW,
        )
        # Downgrade must preserve recorded demo commands rather than silently deleting them.
        refused = migrate("downgrade", "0017_market_slippage")
        assert refused.returncode != 0
        assert query("SELECT version_num FROM alembic_version")[0][0] == "0018_demo_manual_exit"
        assert len(query("SELECT command_id FROM manual_exit_commands")) == 2
        assert query(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_name='manual_exit_allocations' AND column_name='quantity_step'"
        )
        query("DELETE FROM manual_exit_commands WHERE command_id='demo-after'")
        reverted = migrate("downgrade", "0017_market_slippage")
        assert reverted.returncode == 0, reverted.stderr
        assert query("SELECT environment FROM manual_exit_commands")[0][0] == "paper"
        assert not query(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_name='manual_exit_allocations' AND column_name='quantity_step'"
        )
    finally:
        asyncio.run(execute(source, f'DROP DATABASE "{database_name}" WITH (FORCE)'))
