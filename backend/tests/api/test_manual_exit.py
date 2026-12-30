"""Explicit paper buy -> pause -> allocated exit -> actual closed PnL on PostgreSQL."""

import asyncio
from datetime import timedelta
from decimal import Decimal
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from sqlalchemy import func, select, update
from src.db.models import (
    ExchangeOrderRecord,
    OrderIntentRecord,
    SubmissionOutboxRecord,
    TradeCycleRecord,
)
from src.db.models.manual_exit import ManualExitAllocationRecord, ManualExitCommandRecord
from src.dependencies.manual_exit import exit_journal, get_manual_exit
from src.dependencies.operations import get_operations, get_portfolio
from src.domain.risk.risk_manager import RiskLimits, RiskManager
from src.domain.trading.enums import InternalOrderStatus, OrderSide, OrderType, ProtectionState
from src.domain.trading.models import AssetBalance, OrderIntent, ProtectionStatus, SpotOrderRequest
from src.exceptions import RepositoryError
from src.infrastructure.paper import PaperExecutionConfig
from src.infrastructure.paper.durable import DurablePaperExecutionGateway
from src.infrastructure.persistence.repositories.manual_exit import (
    ExitQueuedTradingJournal,
    ManualExitRepository,
)
from src.infrastructure.persistence.repositories.operations import OperationsRepository
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from src.main import app
from src.services.operations import OperationsService
from src.services.portfolio import PortfolioService
from src.services.trading.manual_exit import ManualExitProjector, ManualExitService
from src.services.trading.reconciliation import ReconcileReport, ReconciliationService
from tests.api.test_trading_runtime_api import _login, _post
from tests.api.test_trading_runtime_api import trading_api as trading_api
from tests.unit.infrastructure.test_paper_execution_simulator import seed_book


@pytest_asyncio.fixture
async def manual_exit_api(trading_api):  # noqa: F811 - reused pytest fixture
    env = trading_api

    def now():
        return env.clock[0]

    instruments = await env.runtime._instruments.get_all()
    env.simulator = await DurablePaperExecutionGateway.create(
        env.sessions,
        env.runtime._cache,
        instruments,
        {"USDT": Decimal("1000")},
        config=PaperExecutionConfig(taker_fee_rate=Decimal("0.002")),
        utc_now=now,
    )
    env.gateway.simulator = env.simulator
    env.runtime._account = env.simulator
    env.runtime._queued_journal_factory = ExitQueuedTradingJournal
    env.projector = ManualExitProjector(env.sessions, ManualExitRepository, utc_now=now)
    env.runtime._exit_projector = env.projector
    env.close = ManualExitService(
        env.sessions,
        ManualExitRepository,
        exit_journal,
        env.runtime,
        command_limit=20,
        projector=env.projector,
        utc_now=now,
    )
    env.operations = OperationsService(
        env.sessions,
        OperationsRepository,
        env.runtime,
        environment="paper",
        command_limit=20,
        utc_now=now,
    )
    env.portfolio = PortfolioService(
        env.sessions,
        OperationsRepository,
        env.runtime,
        env.runtime._cache,
        environment="paper",
        max_age=timedelta(seconds=30),
        sample_seconds=30,
        max_points=100,
        utc_now=now,
    )
    app.dependency_overrides[get_manual_exit] = lambda: env.close
    app.dependency_overrides[get_operations] = lambda: env.operations
    app.dependency_overrides[get_portfolio] = lambda: env.portfolio
    yield env


async def _buy(env, *, key="buy"):
    response = await _post(env, key=key)
    assert response.status_code == 202, response.text
    assert await env.runtime.process_queue_once() == 1
    await env.runtime.reconcile()
    await env.runtime.refresh_balances()
    return response.json()["intent_id"]


async def _paused_close(env, *, key="close", headers=None):
    if headers is None:
        headers = await _login(env)
    return await env.client.post(
        "/api/v1/trading/close-positions",
        json={"confirmed": True},
        headers={**headers, "Idempotency-Key": key},
    )


async def _cycle(env):
    return (await env.db.scalars(select(TradeCycleRecord))).one()


async def test_buy_pause_close_reconcile_has_actual_exit_pnl_and_details(manual_exit_api):
    env = manual_exit_api
    await _buy(env)
    headers = await _login(env)
    assert (
        await env.client.post("/api/v1/trading/pause", json={"confirmed": True}, headers=headers)
    ).status_code == 200
    response = await _paused_close(env, headers=headers)
    assert response.status_code == 202, response.text
    receipt = response.json()
    assert receipt["mode"] == receipt["environment"] == "paper" and receipt["errors"] == []
    assert len(receipt["items"]) == 1 and receipt["items"][0]["status"] == "PENDING_SUBMISSION"
    assert env.gateway.submissions == 1
    assert await env.db.scalar(select(func.count()).select_from(ManualExitAllocationRecord)) == 1
    assert await env.runtime.process_queue_once() == 1
    await env.runtime.reconcile()
    await env.runtime.refresh_balances()
    env.db.expire_all()
    cycle = await _cycle(env)
    assert cycle.status == "CLOSED" and cycle.realized_pnl == Decimal("-3.798")
    assert cycle.fees_total == Decimal("0.798") and cycle.closed_at is not None
    detail = await env.client.get("/api/v1/trades/" + cycle.trade_cycle_id)
    assert detail.status_code == 200, detail.text
    data = detail.json()
    assert data["fills_complete"] and len(data["entry_fills"]) == 2
    assert len(data["exit_fills"]) == 1 and Decimal(data["exit_qty"]) == 2
    assert Decimal(data["entry_avg_price"]) == Decimal("100.5")
    assert Decimal(data["exit_avg_price"]) == 99
    replay = await _paused_close(env, headers=headers)
    assert replay.status_code == 202 and replay.json()["items"][0]["status"] == "FILLED"
    assert replay.json()["items"][0]["intent_id"] == receipt["items"][0]["intent_id"]
    assert env.gateway.submissions == 2 and await env.runtime.process_queue_once() == 0
    before = cycle.realized_pnl
    await env.runtime.reconcile()
    env.db.expire_all()
    assert (await _cycle(env)).realized_pnl == before


@pytest.mark.parametrize("failure", ["auth", "csrf", "origin", "confirm", "key"])
async def test_close_requires_admin_csrf_origin_confirmation_and_key(manual_exit_api, failure):
    env = manual_exit_api
    headers = {} if failure == "auth" else await _login(env)
    if failure == "csrf":
        headers.pop("X-CSRF-Token")
    if failure == "origin":
        headers["Origin"] = "https://untrusted.invalid"
    if failure != "key":
        headers["Idempotency-Key"] = "close"
    response = await env.client.post(
        "/api/v1/trading/close-positions", json={"confirmed": failure != "confirm"}, headers=headers
    )
    assert response.status_code in (401, 403, 422)
    assert env.gateway.submissions == 0
    assert await env.db.scalar(select(func.count()).select_from(ManualExitCommandRecord)) == 0


@pytest.mark.parametrize(
    "failure", ["unpaused", "demo", "live", "disabled", "unready", "unreconciled"]
)
async def test_close_is_only_paused_ready_enabled_paper(manual_exit_api, failure):
    env = manual_exit_api
    await _buy(env)
    if failure != "unpaused":
        await env.operations.pause(True, actor="admin")
    if failure in ("demo", "live"):
        env.runtime.environment = failure
    if failure == "disabled":
        env.runtime.manual_enabled = False
    if failure == "unready":
        env.runtime._ready = False
    if failure == "unreconciled":
        env.runtime.last_reconciled_at = None
    response = await _paused_close(env)
    assert response.status_code in (422, 503), response.text
    assert env.gateway.submissions == 1
    assert await env.db.scalar(select(func.count()).select_from(ManualExitAllocationRecord)) == 0


async def test_concurrent_same_and_different_keys_never_allocate_two_exits(manual_exit_api):
    env = manual_exit_api
    await _buy(env)
    await env.operations.pause(True, actor="admin")
    headers = await _login(env)
    replies = await asyncio.gather(*(_paused_close(env, headers=headers) for _ in range(4)))
    assert all(reply.status_code == 202 and reply.json()["errors"] == [] for reply in replies)
    assert len({reply.json()["items"][0]["intent_id"] for reply in replies}) == 1
    other = await _paused_close(env, key="second-key", headers=headers)
    assert (
        other.status_code == 202 and other.json()["errors"][0]["reason"] == "EXIT_ALREADY_PENDING"
    )
    assert await env.db.scalar(select(func.count()).select_from(ManualExitAllocationRecord)) == 1
    assert await env.db.scalar(select(func.count()).select_from(OrderIntentRecord)) == 2
    assert await env.runtime.process_queue_once() == 1
    assert env.gateway.submissions == 2


async def test_resume_holds_queued_exit_and_pending_allocation_blocks_unrelated_sell(
    manual_exit_api,
):
    env = manual_exit_api
    await _buy(env)
    await env.operations.pause(True, actor="admin")
    receipt = await _paused_close(env)
    assert receipt.status_code == 202 and receipt.json()["items"]
    await env.operations.pause(False, actor="admin")
    assert await env.runtime.process_queue_once() == 0
    request = {"symbol": "BTCUSDT", "side": "Sell", "order_type": "Market", "qty": "2"}
    reply = await env.client.post(
        "/api/v1/orders",
        json=request,
        headers={**await _login(env), "Idempotency-Key": "other-sell"},
    )
    assert reply.status_code == 422
    await env.operations.pause(True, actor="admin")
    assert await env.runtime.process_queue_once() == 1 and env.gateway.submissions == 2


async def test_cancel_queued_exit_releases_allocation_but_same_key_is_replay(manual_exit_api):
    env = manual_exit_api
    await _buy(env)
    await env.operations.pause(True, actor="admin")
    first = (await _paused_close(env)).json()["items"][0]
    assert (await env.runtime.cancel(first["intent_id"], actor="admin"))[1] == "CANCELED"
    await env.runtime.reconcile()
    assert await env.runtime.process_queue_once() == 0
    replay = (await _paused_close(env)).json()["items"][0]
    assert replay["intent_id"] == first["intent_id"] and replay["status"] == "CANCELED"
    next_command = await _paused_close(env, key="new-explicit-command")
    assert next_command.json()["items"][0]["intent_id"] != first["intent_id"]
    assert await env.runtime.process_queue_once() == 1 and env.gateway.submissions == 2


async def test_partial_ioc_exit_remains_open_and_needs_another_explicit_command(manual_exit_api):
    env = manual_exit_api
    await _buy(env)
    await env.operations.pause(True, actor="admin")
    cache = env.runtime._cache
    seed_book(cache, lambda: env.clock[0], bids=(("110", "0.5"),), update_id=2)
    first = await _paused_close(env)
    assert first.json()["items"] and await env.runtime.process_queue_once() == 1
    await env.runtime.reconcile()
    env.db.expire_all()
    cycle = await _cycle(env)
    assert cycle.status == "OPEN" and cycle.realized_pnl is None and len(cycle.exit_fill_ids) == 1
    assert not (await env.db.scalars(select(ManualExitAllocationRecord))).one().active
    assert await env.runtime.process_queue_once() == 0
    seed_book(cache, lambda: env.clock[0], bids=(("110", "2"),), update_id=3)
    second = await _paused_close(env, key="close-remainder")
    assert second.json()["items"] and await env.runtime.process_queue_once() == 1
    await env.runtime.reconcile()
    env.db.expire_all()
    cycle = await _cycle(env)
    assert cycle.status == "CLOSED" and cycle.realized_pnl == Decimal("18.158")
    assert len(cycle.exit_fill_ids) == 2


async def test_entry_notional_limit_does_not_block_an_allocated_owned_close(manual_exit_api):
    env = manual_exit_api
    await _buy(env)
    await env.operations.pause(True, actor="admin")
    env.runtime._risk = RiskManager(RiskLimits(max_order_notional="50"))
    reply = await _paused_close(env)
    assert reply.status_code == 202 and len(reply.json()["items"]) == 1
    assert reply.json()["errors"] == []
    assert env.gateway.submissions == 1
    assert await env.db.scalar(select(func.count()).select_from(ManualExitAllocationRecord)) == 1
    assert await env.runtime.process_queue_once() == 1
    await env.runtime.reconcile()
    env.db.expire_all()
    assert (await _cycle(env)).status == "CLOSED"


async def test_owned_close_still_reports_insufficient_balance_per_cycle(
    manual_exit_api, monkeypatch
):
    env = manual_exit_api
    await _buy(env)
    await env.operations.pause(True, actor="admin")
    monkeypatch.setattr(
        env.simulator,
        "balances",
        AsyncMock(return_value=[AssetBalance(asset="BTC", free="0", locked="0")]),
    )
    reply = await _paused_close(env)
    assert reply.status_code == 202 and reply.json()["items"] == []
    assert reply.json()["errors"][0]["reason"] == "INSUFFICIENT_BALANCE"
    assert env.gateway.submissions == 1
    assert await env.db.scalar(select(func.count()).select_from(ManualExitAllocationRecord)) == 0


async def test_allocation_failure_rolls_back_intent_outbox_and_releases_lock(manual_exit_api):
    env = manual_exit_api
    await _buy(env)
    await env.operations.pause(True, actor="admin")

    class FaultyJournal(ExitQueuedTradingJournal):
        async def save_intent(self, intent, *, commit=True):
            await super().save_intent(intent, commit=False)
            raise RepositoryError("Injected allocation transaction failure.")

    env.close._journals = lambda cycle, command, step: lambda session: FaultyJournal(
        session, cycle_id=cycle, command_id=command
    )
    failed = await _paused_close(env)
    assert failed.status_code == 202 and failed.json()["errors"]
    assert await env.db.scalar(select(func.count()).select_from(OrderIntentRecord)) == 1
    assert await env.db.scalar(select(func.count()).select_from(SubmissionOutboxRecord)) == 1
    assert await env.db.scalar(select(func.count()).select_from(ManualExitAllocationRecord)) == 0
    env.close._journals = exit_journal
    retry = await asyncio.wait_for(_paused_close(env, key="retry-after-fault"), 3)
    assert retry.status_code == 202 and retry.json()["items"]


@pytest.mark.parametrize("failure", ["fetch", "unresolved", "projection"])
async def test_only_complete_reconciliation_and_exit_projection_refresh_health(
    manual_exit_api,
    monkeypatch,
    failure,
):
    env = manual_exit_api
    await _buy(env)
    stamp = env.runtime.last_reconciled_at
    assert env.runtime.reconciliation_healthy and stamp is not None
    await env.operations.pause(True, actor="admin")
    env.clock[0] += timedelta(seconds=1)
    report = ReconcileReport()
    report.errors = int(failure == "fetch")
    report.unresolved = int(failure == "unresolved")
    reconcile = AsyncMock(spec=ReconciliationService.reconcile_orders, return_value=report)
    monkeypatch.setattr(ReconciliationService, "reconcile_orders", reconcile)
    if failure == "projection":

        async def broken_projection():
            raise RepositoryError("Injected exit projection failure.")

        monkeypatch.setattr(env.projector, "project", broken_projection)
        with pytest.raises(RepositoryError):
            await env.runtime.reconcile()
    else:
        await env.runtime.reconcile()
    assert env.runtime.last_reconciled_at == stamp and not env.runtime.reconciliation_healthy
    assert (await _paused_close(env)).status_code == 503
    monkeypatch.undo()
    await env.runtime.reconcile()
    assert env.runtime.reconciliation_healthy and env.runtime.last_reconciled_at == env.clock[0]


async def test_projection_crash_after_order_fills_commit_recovers_after_cold_restart(
    manual_exit_api,
):
    env = manual_exit_api
    await _buy(env)
    await env.operations.pause(True, actor="admin")
    first = (await _paused_close(env)).json()["items"][0]
    assert await env.runtime.process_queue_once() == 1

    class FaultyProjectionRepository(ManualExitRepository):
        async def save_projection(self, facts, cycle, inactive, now):
            raise RepositoryError("Injected crash after fills before cycle projection.")

    env.runtime._exit_projector = ManualExitProjector(env.sessions, FaultyProjectionRepository)
    with pytest.raises(RepositoryError):
        await env.runtime.reconcile()
    assert (await _cycle(env)).status == "OPEN"
    assert env.gateway.submissions == 2
    await env.runtime.stop()
    restored = await DurablePaperExecutionGateway.create(
        env.sessions,
        env.runtime._cache,
        await env.runtime._instruments.get_all(),
        {"USDT": Decimal("999999")},
        config=PaperExecutionConfig(taker_fee_rate=Decimal("0.002")),
        utc_now=lambda: env.clock[0],
    )

    async def gateway_factory():
        return restored, restored

    runtime = env.make_runtime()
    runtime._gateway_factory = gateway_factory
    runtime._queued_journal_factory = ExitQueuedTradingJournal
    runtime._exit_projector = ManualExitProjector(
        env.sessions, ManualExitRepository, utc_now=lambda: env.clock[0]
    )
    try:
        await runtime.initialize()
        await runtime.reconcile()
        assert await runtime.process_queue_once() == 0
        env.db.expire_all()
        cycle = await _cycle(env)
        assert cycle.status == "CLOSED" and cycle.realized_pnl == Decimal("-3.798")
        assert len(cycle.exit_fill_ids) == 1
        allocation = await env.db.get(ManualExitAllocationRecord, first["intent_id"])
        assert not allocation.active
        assert len(await restored.executions("BTCUSDT")) == 3
    finally:
        await runtime.stop()


async def test_concurrent_different_commands_reserve_only_one_exit(manual_exit_api):
    env = manual_exit_api
    await _buy(env)
    await env.operations.pause(True, actor="admin")
    headers = await _login(env)
    replies = await asyncio.gather(
        *(_paused_close(env, key=f"different-{index}", headers=headers) for index in range(4))
    )
    assert all(reply.status_code == 202 for reply in replies)
    assert sum(bool(reply.json()["items"]) for reply in replies) == 1
    assert await env.db.scalar(select(func.count()).select_from(ManualExitAllocationRecord)) == 1
    assert await env.db.scalar(select(func.count()).select_from(OrderIntentRecord)) == 2


@pytest.mark.parametrize(
    ("conflict", "reason"),
    [
        ("buy", "ENTRY_PENDING"),
        ("sell", "SELL_CONFLICT"),
        ("unknown", "SUBMISSION_UNKNOWN"),
        ("legacy", "LEGACY_JOURNAL_UNSCOPED"),
        ("attached", "PROTECTION_CONFLICT"),
        ("children", "PROTECTION_CONFLICT"),
        ("incomplete", "PENDING_RECONCILIATION"),
    ],
)
async def test_close_fails_closed_for_conflicting_or_incomplete_facts(
    manual_exit_api, conflict, reason
):
    env = manual_exit_api
    entry_id = await _buy(env)
    await env.operations.pause(True, actor="admin")
    journal = TradingJournalRepository(env.db)
    if conflict in ("buy", "sell", "unknown", "legacy"):
        await journal.save_intent(
            OrderIntent(
                intent_id="conflict",
                order_link_id="conflict",
                environment=None if conflict == "legacy" else "paper",
                request=SpotOrderRequest(
                    symbol="BTCUSDT",
                    side=OrderSide.BUY if conflict == "buy" else OrderSide.SELL,
                    order_type=OrderType.MARKET,
                    qty="1",
                ),
                status=InternalOrderStatus.UNKNOWN_SUBMISSION
                if conflict == "unknown"
                else InternalOrderStatus.ACKNOWLEDGED,
                created_at=env.clock[0],
            )
        )
    elif conflict == "attached":
        await env.db.execute(
            update(OrderIntentRecord)
            .where(OrderIntentRecord.intent_id == entry_id)
            .values(take_profit=Decimal("120"))
        )
        await env.db.commit()
    elif conflict == "children":
        entry = await env.db.get(OrderIntentRecord, entry_id)
        await journal.save_protection_status(
            ProtectionStatus(
                entry_id=entry.order_link_id,
                environment="paper",
                state=ProtectionState.PROTECTED,
                protection_order_ids=["known-child"],
                association_verified=True,
                evidence_reference="fixture-association",
                entry_qty="2",
                checked_at=env.clock[0],
            )
        )
    else:
        await env.db.execute(
            update(ExchangeOrderRecord).values(qty=Decimal("3"), filled_qty=Decimal("3"))
        )
        await env.db.commit()
    reply = await _paused_close(env)
    assert reply.status_code == 202 and reply.json()["items"] == []
    assert reply.json()["errors"][0]["reason"] == reason
    assert env.gateway.submissions == 1
    assert await env.db.scalar(select(func.count()).select_from(ManualExitAllocationRecord)) == 0


@pytest.mark.parametrize("reported_qty", ["0", "2"])
async def test_exit_filled_snapshot_without_executions_is_pending_on_replay(
    manual_exit_api, reported_qty
):
    env = manual_exit_api
    await _buy(env)
    await env.operations.pause(True, actor="admin")
    first = (await _paused_close(env)).json()["items"][0]
    assert await env.runtime.process_queue_once() == 1
    intent = await env.db.get(OrderIntentRecord, first["intent_id"])
    await env.db.execute(
        update(OrderIntentRecord)
        .where(OrderIntentRecord.intent_id == intent.intent_id)
        .values(status="FILLED")
    )
    await env.db.execute(
        update(ExchangeOrderRecord)
        .where(ExchangeOrderRecord.order_link_id == intent.order_link_id)
        .values(status="FILLED", filled_qty=Decimal(reported_qty))
    )
    await env.db.commit()
    replay = await _paused_close(env)
    assert (
        replay.status_code == 202
        and replay.json()["items"][0]["status"] == "PENDING_RECONCILIATION"
    )
    env.db.expire_all()
    cycle = await _cycle(env)
    assert cycle.status == "OPEN" and cycle.realized_pnl is None
    assert (await env.db.scalars(select(ManualExitAllocationRecord))).one().active
    await env.runtime.reconcile()
    env.db.expire_all()
    assert (await _cycle(env)).status == "CLOSED"


async def test_unallocated_past_sell_blocks_guessing_cycle_inventory(manual_exit_api):
    env = manual_exit_api
    await _buy(env)
    reply = await env.client.post(
        "/api/v1/orders",
        json={"symbol": "BTCUSDT", "side": "Sell", "order_type": "Market", "qty": "1"},
        headers={**await _login(env), "Idempotency-Key": "ordinary-sell"},
    )
    assert reply.status_code == 202 and await env.runtime.process_queue_once() == 1
    await env.runtime.reconcile()
    await env.operations.pause(True, actor="admin")
    close = await _paused_close(env)
    assert close.status_code == 202 and close.json()["items"] == []
    assert close.json()["errors"][0]["reason"] == "UNALLOCATED_SELL_EXECUTIONS"
    assert env.gateway.submissions == 2


async def test_partial_buy_needs_confirmed_cancel_then_new_explicit_close(manual_exit_api):
    env = manual_exit_api
    buy = await _post(env, limit=True)
    assert buy.status_code == 202 and await env.runtime.process_queue_once() == 1
    await env.runtime.reconcile()
    await env.operations.pause(True, actor="admin")
    blocked = await _paused_close(env)
    assert blocked.json()["errors"][0]["reason"] == "ENTRY_PENDING"
    assert (await env.runtime.cancel(buy.json()["intent_id"], actor="admin"))[
        1
    ] == "CANCEL_REQUESTED"
    await env.runtime.reconcile()
    # A rejected batch key never turns into a new command as facts change.
    assert (await _paused_close(env)).json()["errors"][0]["reason"] == "ENTRY_PENDING"
    close = await _paused_close(env, key="after-confirmed-buy-cancel")
    assert close.status_code == 202 and close.json()["items"]
    intent = await env.db.get(OrderIntentRecord, close.json()["items"][0]["intent_id"])
    assert intent.qty == Decimal("1")
    assert await env.runtime.process_queue_once() == 1
    await env.runtime.reconcile()
    env.db.expire_all()
    cycle = await _cycle(env)
    assert cycle.status == "CLOSED" and cycle.realized_pnl == Decimal("-1.398")
