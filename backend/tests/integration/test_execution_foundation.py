"""Runtime refusal recovery and bounded owned dust, using local fake DEMO and PostgreSQL."""

# ruff: noqa: F811 -- imported pytest fixtures are intentionally reused by name.

import asyncio
from contextlib import suppress
from datetime import timedelta
from decimal import Decimal
from inspect import isawaitable
from pathlib import Path
from runpy import run_path
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import delete, select, text, update
from src.db.models import SubmissionOutboxRecord
from src.db.models.manual_exit import ManualExitAllocationRecord
from src.db.models.operations import TradingControlRecord
from src.db.models.trading import (
    ExchangeOrderRecord,
    FillRecord,
    TradingAuditRecord,
)
from src.domain.market.models import BookLevel, OrderBook
from src.domain.risk.risk_manager import RiskLimits, RiskManager
from src.domain.trading.dust import BoundedDustPolicy
from src.domain.trading.enums import (
    InternalOrderStatus,
    OrderFilter,
    OrderSide,
    OrderType,
    ProtectionState,
    TimeInForce,
    TradeCycleStatus,
)
from src.domain.trading.models import (
    AssetBalance,
    OrderAdmissionGuard,
    ProtectionStatus,
    SpotOrderRequest,
)
from src.exceptions import DomainValidationError, RiskCheckRejected
from src.infrastructure.bybit.errors import TransportError
from src.infrastructure.persistence.demo_admission import pending_demo_buy, read_demo_revision
from src.infrastructure.persistence.repositories.manual_exit import (
    ExitQueuedTradingJournal,
    ManualExitRepository,
)
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from src.infrastructure.persistence.repositories.trading_api import TradingApiRepository
from src.services.time_sync import VerifiedExchangeClock
from src.services.trading.admission_snapshot import DemoAdmissionSnapshots
from src.services.trading.manual_exit import (
    BoundedDustService,
    account_exit,
    manual_exit_command_id,
)
from src.services.trading.spot_exit import DemoNativeStopProtection
from tests.integration.test_autopilot_execution import _entry, _iteration
from tests.integration.test_autopilot_execution import execution as execution
from tests.integration.test_demo_manual_exit import _buy
from tests.integration.test_demo_manual_exit import demo_exit as demo_exit
from tests.integration.test_demo_runtime_recovery import _NOW, _request
from tests.integration.test_demo_runtime_recovery import demo as demo


async def test_terminal_preflight_refusal_is_durable_and_never_posts_or_retries(demo):
    env = demo
    intent = await env.runtime.prepare(_request(), actor="test", key="entry", correlation_id=None)
    env.runtime._risk = RiskManager(RiskLimits(max_order_notional="10"))
    assert await env.runtime.process_queue_once() == 0
    entry = await env.queries.order(intent.intent_id)
    assert entry.intent.status == InternalOrderStatus.REJECTED
    assert entry.order.status == InternalOrderStatus.REJECTED
    async with env.sessions() as session:
        row = await session.get(SubmissionOutboxRecord, intent.intent_id)
        assert row.state == "DONE" and row.started_at is None
        audit = await session.scalar(
            select(TradingAuditRecord).where(
                TradingAuditRecord.action == "submission.preflight_rejected"
            )
        )
        assert audit.payload["reason"] == "MAX_NOTIONAL_EXCEEDED"
    await env.runtime.stop()
    restored = env.make_runtime()
    await restored.initialize()
    assert await restored.process_queue_once() == 0
    assert env.exchange.submissions == []


async def test_temporary_preflight_refusal_keeps_unattempted_queue_and_revalidates(
    demo, monkeypatch
):
    env = demo
    intent = await env.runtime.prepare(_request(), actor="test", key="entry", correlation_id=None)
    original = env.exchange.balances
    monkeypatch.setattr(env.exchange, "balances", AsyncMock(side_effect=TransportError("offline")))
    assert await env.runtime.process_queue_once() == 0
    async with env.sessions() as session:
        row = await session.get(SubmissionOutboxRecord, intent.intent_id)
        assert row.state == "QUEUED" and row.started_at is None
        audit = await session.scalar(
            select(TradingAuditRecord).where(
                TradingAuditRecord.action == "submission.preflight_deferred"
            )
        )
        assert audit.payload["reason"] == "BALANCE_UNVERIFIED"
    monkeypatch.setattr(env.exchange, "balances", original)
    assert await env.runtime.process_queue_once() == 1
    assert await env.runtime.process_queue_once() == 0
    assert len(env.exchange.submissions) == 1


async def test_preflight_refusal_cannot_reset_a_claimed_submission(demo):
    env = demo
    intent = await env.runtime.prepare(_request(), actor="test", key="claimed", correlation_id=None)
    async with env.sessions() as session:
        repo = TradingApiRepository(session, "demo")
        assert await repo.claim(intent.intent_id, _NOW)
        assert not await repo.reject_before_claim(
            intent.intent_id,
            reason="STALE_MARKET_DATA",
            detail="late refusal",
            now=_NOW,
            retryable=True,
        )
    assert await env.runtime.process_queue_once() == 0
    entry = await env.queries.order(intent.intent_id)
    assert entry.intent.status == InternalOrderStatus.UNKNOWN_SUBMISSION
    async with env.sessions() as session:
        row = await session.get(SubmissionOutboxRecord, intent.intent_id)
        assert row.state == "STARTED" and row.started_at == _NOW


async def test_paused_buy_at_queue_head_does_not_starve_sell(demo):
    env = demo
    env.exchange.balances = AsyncMock(
        return_value=[
            AssetBalance(asset="USDT", free="1000", locked="0"),
            AssetBalance(asset="BTC", free="1000", locked="0"),
        ]
    )
    buy = await env.runtime.prepare(_request(), actor="test", key="buy", correlation_id=None)
    sell = _request().model_copy(
        update={"side": OrderSide.SELL, "take_profit": None, "stop_loss": None}
    )
    await env.runtime.prepare(sell, actor="test", key="sell", correlation_id=None)
    async with env.sessions() as session:
        await session.execute(
            update(SubmissionOutboxRecord)
            .where(SubmissionOutboxRecord.intent_id == buy.intent_id)
            .values(created_at=_NOW - timedelta(seconds=1))
        )
        session.add(TradingControlRecord(environment="demo", entries_paused=True, updated_at=_NOW))
        await session.commit()
    assert await env.runtime.process_queue_once() == 1
    assert [request.side for request in env.exchange.submissions] == [OrderSide.SELL]


async def test_deferred_candidate_yields_queue_position_even_when_clock_does_not_advance(demo):
    env = demo
    first = await env.runtime.prepare(_request(), actor="test", key="first", correlation_id=None)
    second = await env.runtime.prepare(_request(), actor="test", key="second", correlation_id=None)
    async with env.sessions() as session:
        await session.execute(
            update(SubmissionOutboxRecord)
            .where(SubmissionOutboxRecord.intent_id == first.intent_id)
            .values(created_at=_NOW - timedelta(seconds=1))
        )
        await session.commit()
        repo = TradingApiRepository(session, "demo")
        assert [item.intent_id for item in await repo.queued()] == [
            first.intent_id,
            second.intent_id,
        ]
        assert await repo.reject_before_claim(
            first.intent_id, reason="ENTRIES_PAUSED", detail="paused", now=_NOW, retryable=True
        )
        assert [item.intent_id for item in await repo.queued()] == [
            second.intent_id,
            first.intent_id,
        ]


@pytest.mark.parametrize("reconcile_fails", [False, True])
async def test_runtime_services_other_steps_after_each_app_error(
    demo, monkeypatch, reconcile_fails
):
    env, steps, done = demo, [], asyncio.Event()

    async def queue():
        steps.append("queue")
        raise DomainValidationError("preflight failed")

    async def reconcile():
        steps.append("reconcile")
        if reconcile_fails:
            raise DomainValidationError("reconcile failed")

    async def balances():
        steps.append("balances")
        done.set()

    monkeypatch.setattr(env.runtime, "process_queue_once", queue)
    monkeypatch.setattr(env.runtime, "reconcile", reconcile)
    monkeypatch.setattr(env.runtime, "refresh_balances", balances)
    task = asyncio.create_task(env.runtime._run())
    try:
        await asyncio.wait_for(done.wait(), timeout=5)
        assert steps[:3] == ["queue", "reconcile", "balances"]
    finally:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task


def _dust_service(env, *, enabled=True, total=".5"):
    return BoundedDustService(
        env.sessions,
        lambda session: ManualExitRepository(session, "demo"),
        env.runtime._cache,
        env.runtime._instruments,
        policy=BoundedDustPolicy(
            enabled=enabled,
            max_cycle_quote=min(Decimal(".1"), Decimal(total)),
            max_total_quote=Decimal(total),
        ),
        data_max_age=timedelta(seconds=30),
        utc_now=lambda: _NOW,
    )


async def _dust_round_trip(env, key, *, price="100"):
    await env.operations.pause(False, actor="test")
    request = SpotOrderRequest(
        symbol="BTCUSDT", side=OrderSide.BUY, order_type=OrderType.LIMIT, qty="2", price="100"
    )
    entry = await env.runtime.prepare(request, actor="test", key=key, correlation_id=None)
    assert await env.runtime.process_queue_once() == 1
    env.exchange.fill(entry.order_link_id, price="100", fee=".00005", asset="BTC")
    env.exchange.fill(entry.order_link_id, price="100", fee=".1", asset="USDT")
    await env.runtime.reconcile()
    await env.operations.pause(True, actor="test")
    result = await env.close.close(
        f"close-{key}", actor="test", cycle_id=f"tc-{entry.order_link_id}"
    )
    assert result.errors == [] and len(result.items) == 1
    exit_entry = await env.queries.order(result.items[0].intent_id)
    assert await env.runtime.process_queue_once() == 1
    env.exchange.fill(
        exit_entry.intent.order_link_id, qty="1.9999", price=price, fee=".1", asset="USDT"
    )
    await env.runtime.reconcile()
    return entry


@pytest_asyncio.fixture
async def versioned_demo(demo_exit):
    env = demo_exit
    await _dust_round_trip(env, "old-cycle")
    await env.operations.pause(False, actor="test")
    migration = (
        Path(__file__).resolve().parents[2] / "alembic/versions/0025_demo_admission_revision.py"
    )

    def migrate(connection, direction):
        with Operations.context(MigrationContext.configure(connection)):
            run_path(str(migration))[direction]()

    engine = env.sessions.kw["bind"]
    async with engine.begin() as connection:
        await connection.run_sync(migrate, "upgrade")
    try:
        yield env
    finally:
        async with engine.begin() as connection:
            await connection.run_sync(migrate, "downgrade")


@pytest.mark.parametrize("change_before_post", [None, "wallet", "pause"])
async def test_versioned_dust_admission_reserves_and_checks_version_before_post(
    versioned_demo, change_before_post, monkeypatch
):
    env = versioned_demo
    runtime = env.runtime
    runtime._risk = RiskManager(RiskLimits(max_open_positions=1))
    runtime._cache.mark_books_stale()
    runtime._cache.apply_restored(
        "BTCUSDT",
        book=OrderBook(
            symbol="BTCUSDT",
            bids=[BookLevel(price="99.99", qty="1")],
            asks=[BookLevel(price="100.01", qty="1")],
            update_id=1,
            exchange_time=_NOW,
            received_at=_NOW,
        ),
    )
    runtime._demo_clock = VerifiedExchangeClock(
        AsyncMock(return_value=_NOW), utc_now=lambda: _NOW, monotonic=lambda: 0.0
    )
    await runtime._demo_clock.synchronize()
    dust = _dust_service(env)
    runtime._demo_admission = DemoAdmissionSnapshots(
        env.sessions,
        read_demo_revision,
        pending_demo_buy,
        dust,
        runtime._instruments,
        symbol="BTCUSDT",
        utc_now=lambda: _NOW,
    )
    provider = runtime._demo_admission
    await provider.refresh_journal()
    await provider.refresh_account(env.exchange)
    async with env.sessions() as session:
        fast = await provider.read(session, exclude_order_link_id=None, since=_NOW)
    assert fast.dust == await dust.snapshot(since=_NOW)
    monkeypatch.setattr(
        ExitQueuedTradingJournal, "scalp_signal_proven", AsyncMock(return_value=True)
    )

    async def guarded_submit(order, *, before_send):
        if change_before_post == "wallet":
            async with env.sessions() as session:
                await session.execute(
                    text("""
                    INSERT INTO private_stream_events (event_key, topic, payload, received_at)
                    VALUES ('wallet:test', 'wallet', '{}', now())
                    """)
                )
                await session.commit()
        elif change_before_post == "pause":
            await env.operations.pause(True, actor="test")
        observe = before_send()
        if isawaitable(observe):
            observe = await observe
        if observe is not None:
            observe(True)
        return await env.exchange.submit(order)

    monkeypatch.setattr(env.exchange, "submit_guarded", guarded_submit, raising=False)
    next_request = SpotOrderRequest(
        symbol="BTCUSDT",
        side=OrderSide.BUY,
        order_type=OrderType.LIMIT,
        qty=".09",
        price="100.01",
        time_in_force=TimeInForce.IOC,
        admission_guard=OrderAdmissionGuard(
            source="scalp_v1",
            signal_id="new-ready",
            valid_until=_NOW + timedelta(seconds=2),
            entry_price="100.01",
            stop_loss="99.90",
            take_profit="101.00",
            max_price_deviation_percent=".05",
        ),
    )
    intent = await runtime.prepare(next_request, actor="test", key="new-ready", correlation_id=None)
    async with env.sessions() as session:
        original = await read_demo_revision(session)
        assert original.queued_buy_link == intent.order_link_id
        assert await TradingApiRepository(session, "demo").reject_before_claim(
            intent.intent_id,
            reason="BALANCE_UNVERIFIED",
            detail="transient test",
            now=_NOW,
            retryable=True,
        )
        assert await read_demo_revision(session) == original
    await provider.refresh_journal()
    assert await runtime.process_queue_once() == 1
    entry = await env.queries.order(intent.intent_id)
    if change_before_post:
        assert entry.intent.status == InternalOrderStatus.REJECTED
        assert len(env.exchange.submissions) == 2  # only the old cycle's BUY and SELL
    else:
        assert entry.intent.status == InternalOrderStatus.ACKNOWLEDGED
        assert len(env.exchange.submissions) == 3


async def test_fast_outbox_wakes_while_reconciliation_waits(demo, monkeypatch):
    runtime = demo.runtime
    reconcile_started = asyncio.Event()
    unblock_reconcile = asyncio.Event()
    dispatched = asyncio.Event()

    async def blocked_reconciliation():
        reconcile_started.set()
        await unblock_reconcile.wait()

    async def process_queue():
        if reconcile_started.is_set():
            dispatched.set()
        return 0

    monkeypatch.setattr(runtime, "_demo_admission", object())
    monkeypatch.setattr(runtime, "reconcile", blocked_reconciliation)
    monkeypatch.setattr(runtime, "process_queue_once", process_queue)
    reconcile_worker = asyncio.create_task(runtime._run())
    queue_worker = asyncio.create_task(runtime._consume_fast_queue())
    try:
        await asyncio.wait_for(reconcile_started.wait(), timeout=1)
        runtime._queue_ready.set()
        await asyncio.wait_for(dispatched.wait(), timeout=0.5)
    finally:
        unblock_reconcile.set()
        reconcile_worker.cancel()
        queue_worker.cancel()
        await asyncio.gather(reconcile_worker, queue_worker, return_exceptions=True)


async def test_bounded_dust_is_rechecked_allows_next_buy_and_preserves_open_accounting(demo_exit):
    env = demo_exit
    entry = await _dust_round_trip(env, "first")
    disabled = _dust_service(env, enabled=False)
    assert (await disabled.snapshot()).allowances == ()
    service = _dust_service(env)
    snapshot = await service.snapshot()
    assert len(snapshot.allowances) == 1
    allowance = snapshot.allowances[0]
    assert allowance.remaining == Decimal(".00005")
    assert allowance.quote_value == Decimal(".00505")
    assert allowance.realized_pnl < 0
    assert await service.classify(f"tc-{entry.order_link_id}") == allowance
    assert await service.snapshot() == snapshot
    cycle = (await env.queries.order(entry.intent_id)).trade_cycle
    assert cycle.status == TradeCycleStatus.OPEN and cycle.realized_pnl is None
    assert cycle.closed_at is None and cycle.exit_fill_ids
    env.runtime._risk = RiskManager(RiskLimits(max_order_notional="1000", max_open_positions=1))
    await env.operations.pause(False, actor="test")
    request = SpotOrderRequest(
        symbol="BTCUSDT", side=OrderSide.BUY, order_type=OrderType.LIMIT, qty=".01", price="100"
    )
    with pytest.raises(RiskCheckRejected):
        await env.runtime.prepare(request, actor="test", key="next", correlation_id=None)
    env.runtime._dust_allowances = service
    await env.runtime.prepare(request, actor="test", key="next", correlation_id=None)
    assert await env.runtime.process_queue_once() == 1
    async with env.sessions() as session:
        facts = await ManualExitRepository(session, "demo").facts(cycle.trade_cycle_id)
        assert account_exit(facts).remaining == allowance.remaining


async def test_dust_aggregate_cap_blocks_repeat_admission(demo_exit):
    env = demo_exit
    service = _dust_service(env, total=".1")
    env.runtime._dust_allowances = service
    await _dust_round_trip(env, "first")
    await _dust_round_trip(env, "second")
    assert len((await service.snapshot()).allowances) == 2
    capped = _dust_service(env, total=".009")
    snapshot = await capped.snapshot()
    assert snapshot.reason == "AGGREGATE_LIMIT" and snapshot.allowances == ()
    assert snapshot.total_quote == Decimal(".0101")
    env.runtime._dust_allowances = capped
    await env.operations.pause(False, actor="test")
    request = SpotOrderRequest(
        symbol="BTCUSDT", side=OrderSide.BUY, order_type=OrderType.LIMIT, qty=".01", price="100"
    )
    with pytest.raises(RiskCheckRejected):
        await env.runtime.prepare(request, actor="test", key="over-total-cap", correlation_id=None)


@pytest.mark.parametrize("mutation", ["nonterminal", "missing-fill", "allocation-qty"])
async def test_incomplete_or_unowned_exit_facts_never_receive_dust_exemption(demo_exit, mutation):
    env = demo_exit
    entry = await _dust_round_trip(env, "first")
    service = _dust_service(env)
    assert (await service.snapshot()).allowances
    cycle = (await env.queries.order(entry.intent_id)).trade_cycle
    async with env.sessions() as session:
        facts = await ManualExitRepository(session, "demo").facts(cycle.trade_cycle_id)
        exit_intent = facts.exits[0].intent
        if mutation == "nonterminal":
            await session.execute(
                update(ExchangeOrderRecord)
                .where(ExchangeOrderRecord.order_link_id == exit_intent.order_link_id)
                .values(status=InternalOrderStatus.ACKNOWLEDGED.value)
            )
        elif mutation == "missing-fill":
            await session.execute(
                delete(FillRecord).where(FillRecord.exec_id == cycle.exit_fill_ids[0])
            )
        else:
            await session.execute(
                update(ManualExitAllocationRecord)
                .where(ManualExitAllocationRecord.intent_id == exit_intent.intent_id)
                .values(requested_qty=Decimal("2"))
            )
        await session.commit()
    assert (await service.snapshot()).allowances == ()
    assert (await env.queries.order(entry.intent_id)).trade_cycle.status == TradeCycleStatus.OPEN


async def test_dust_preserves_realized_loss_in_the_next_entry_risk_check(demo_exit):
    env = demo_exit
    await _dust_round_trip(env, "loss", price="90")
    service = _dust_service(env)
    snapshot = await service.snapshot(since=_NOW - timedelta(hours=1))
    assert snapshot.realized_pnl < Decimal("-20")
    env.runtime._dust_allowances = service
    await env.operations.pause(False, actor="test")
    request = SpotOrderRequest(
        symbol="BTCUSDT", side=OrderSide.BUY, order_type=OrderType.LIMIT, qty=".01", price="100"
    )
    with pytest.raises(RiskCheckRejected) as error:
        await env.runtime.prepare(request, actor="test", key="after-loss", correlation_id=None)
    assert error.value.reason == "DAILY_LOSS_LIMIT"


async def test_owned_close_exempts_entry_limits_but_unallocated_sell_does_not(
    demo_exit, monkeypatch
):
    env = demo_exit
    await _buy(env)
    env.runtime._risk = RiskManager(RiskLimits(max_order_notional="10", max_daily_loss="1"))
    monkeypatch.setattr(
        "src.infrastructure.persistence.repositories.trading.TradingJournalRepository.realized_pnl_since",
        AsyncMock(return_value=Decimal("-100")),
    )
    result = await env.close.close("close-over-entry-cap", actor="test")
    assert result.errors == [] and len(result.items) == 1
    assert await env.runtime.process_queue_once() == 1
    assert env.exchange.submissions[-1].side == OrderSide.SELL
    request = SpotOrderRequest(
        symbol="BTCUSDT", side=OrderSide.SELL, order_type=OrderType.MARKET, qty="2"
    )
    with pytest.raises(RiskCheckRejected) as error:
        await env.runtime.prepare(request, actor="test", key="unallocated", correlation_id=None)
    assert error.value.reason == "DAILY_LOSS_LIMIT"


async def test_allocated_native_stop_survives_queue_and_terminal_cancel_allows_exit(execution):
    env = execution
    entry = await _entry(env, _iteration())
    await env.operations.pause(True, actor="test")
    cycle_id = f"tc-{entry.order_link_id}"
    command = manual_exit_command_id("demo", "native-stop")
    async with env.sessions() as session:
        result = await ManualExitRepository(session, "demo").begin_command(
            command, cycle_id=cycle_id, limit=1, actor="test", now=_NOW
        )
        assert result.cycle_ids == [cycle_id]
    request = SpotOrderRequest(
        symbol="ETHUSDT",
        side=OrderSide.SELL,
        order_type=OrderType.MARKET,
        order_filter=OrderFilter.TP_SL,
        qty=".0799",
        trigger_price="90",
    )
    factory = lambda session: ExitQueuedTradingJournal(  # noqa: E731
        session,
        cycle_id=cycle_id,
        command_id=command,
        environment="demo",
        quantity_step=Decimal(".0001"),
    )
    intent = await env.runtime.prepare(
        request,
        actor="test",
        key=DemoNativeStopProtection.key(entry.order_link_id),
        correlation_id=None,
        journal_factory=factory,
    )
    assert intent.order_link_id == DemoNativeStopProtection.link(entry.order_link_id)
    evidence = DemoNativeStopProtection.provenance(entry.order_link_id)
    async with env.sessions() as session:
        await TradingJournalRepository(session).save_protection_status(
            ProtectionStatus(
                entry_id=entry.order_link_id,
                environment="demo",
                state=ProtectionState.PENDING_CONFIRMATION,
                evidence_reference=evidence,
                entry_qty=".07995",
                exited_qty="0",
                checked_at=_NOW,
                stop_price="90",
            )
        )
    assert await env.runtime.process_queue_once() == 1
    outgoing = env.exchange.submissions[-1]
    assert outgoing.order_filter == OrderFilter.TP_SL and outgoing.trigger_price == Decimal("90")
    assert await env.runtime.process_queue_once() == 0
    order = env.exchange.orders[intent.order_link_id]
    async with env.sessions() as session:
        await TradingJournalRepository(session).save_protection_status(
            ProtectionStatus(
                entry_id=entry.order_link_id,
                environment="demo",
                state=ProtectionState.PROTECTED,
                evidence_reference=evidence,
                protection_order_ids=[order.order_id],
                association_verified=True,
                entry_qty=".07995",
                exited_qty="0",
                protected_qty=".0799",
                checked_at=_NOW,
                stop_price="90",
            )
        )
    blocked = await env.close.close("before-stop-cancel", actor="test", cycle_id=cycle_id)
    assert blocked.items == [] and blocked.errors[0].reason == "EXIT_ALREADY_PENDING"
    await env.exchange.cancel(
        order.order_id,
        intent.order_link_id,
        "ETHUSDT",
        order_filter=OrderFilter.TP_SL,
    )
    await env.runtime.reconcile()
    close = await env.close.close("after-stop-cancel", actor="test", cycle_id=cycle_id)
    assert close.errors == [] and len(close.items) == 1
    assert await env.runtime.process_queue_once() == 1
    assert len(env.exchange.submissions) == 3


async def test_dust_requires_fresh_filters_price_and_complete_terminal_facts(
    demo_exit, monkeypatch
):
    env = demo_exit
    entry = await _dust_round_trip(env, "first")
    service = _dust_service(env)
    assert (await service.snapshot()).allowances
    original = env.runtime._instruments.refresh
    monkeypatch.setattr(
        env.runtime._instruments, "refresh", AsyncMock(side_effect=TransportError("offline"))
    )
    assert (await service.snapshot()).reason == "FILTERS_UNAVAILABLE"
    monkeypatch.setattr(env.runtime._instruments, "refresh", original)
    instrument = await env.runtime._instruments.get("BTCUSDT")
    monkeypatch.setattr(
        env.runtime._instruments,
        "refresh",
        AsyncMock(
            return_value=[
                instrument.model_copy(
                    update={
                        "base_precision": 8,
                        "min_order_qty": Decimal(".000001"),
                        "min_order_amt": Decimal(".001"),
                    }
                )
            ]
        ),
    )
    assert (await service.snapshot()).allowances == ()
    monkeypatch.setattr(env.runtime._instruments, "refresh", original)
    monkeypatch.setattr(service, "_now", lambda: _NOW + timedelta(seconds=31))
    assert (await service.snapshot()).allowances == ()
    assert (await env.queries.order(entry.intent_id)).trade_cycle.status == TradeCycleStatus.OPEN
