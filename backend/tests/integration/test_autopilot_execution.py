"""Autopilot adapter crosses the real outbox/allocation/PG boundaries with a local exchange."""

# ruff: noqa: F811 -- imported pytest fixtures are intentionally reused by name.

import asyncio
from datetime import timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from sqlalchemy import func, select, update
from src.core.autopilot_settings import AutopilotSettings
from src.db.models import OrderIntentRecord, SubmissionOutboxRecord
from src.db.models.autopilot import AutopilotControlRecord, AutopilotIterationRecord
from src.db.models.manual_exit import ManualExitAllocationRecord
from src.db.models.trading import ExchangeOrderRecord, TradingAuditRecord
from src.domain.autopilot import AutopilotControl, AutopilotIteration
from src.domain.events import EventChannel, EventSource, PlatformEvent
from src.domain.market.models import BookLevel, OrderBookUpdate
from src.domain.scalping import ScalpEvaluation, ScalpProposal
from src.domain.trading.dust import BoundedDustPolicy
from src.domain.trading.enums import (
    InternalOrderStatus,
    OrderFilter,
    OrderSide,
    OrderType,
    TimeInForce,
    TradeCycleStatus,
)
from src.domain.trading.models import (
    AssetBalance,
    OrderAdmissionGuard,
    SpotOrderRequest,
    SubmissionAck,
)
from src.exceptions import (
    DomainValidationError,
    EntriesPausedError,
    RepositoryError,
    SubmissionOutcomeUnknownError,
)
from src.infrastructure.bybit.errors import TransportError
from src.infrastructure.persistence.repositories.autopilot import AutopilotRepository
from src.infrastructure.persistence.repositories.manual_exit import (
    ExitQueuedTradingJournal,
    ManualExitRepository,
)
from src.infrastructure.persistence.repositories.operations import OperationsRepository
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from src.infrastructure.persistence.repositories.trading_api import TradingApiRepository
from src.services.autopilot import AutopilotService
from src.services.autopilot_execution import AutopilotExecutionAdapter
from src.services.context_snapshot import ContextPipelineReadService
from src.services.instrument_service import InstrumentService
from src.services.llm import LlmService
from src.services.market_state import MarketStateCache
from src.services.time_sync import TimeSyncGuard
from src.services.trading.manual_exit import (
    BoundedDustService,
    account_exit,
    manual_exit_command_id,
)
from src.services.trading.spot_exit import DemoNativeStopProtection
from tests.integration.test_demo_manual_exit import demo_exit as demo_exit
from tests.integration.test_demo_runtime_recovery import _NOW
from tests.integration.test_demo_runtime_recovery import demo as demo


def _iteration(key="entry"):
    request = SpotOrderRequest(
        symbol="ETHUSDT",
        side=OrderSide.BUY,
        order_type=OrderType.LIMIT,
        qty=".08",
        price="100",
        admission_guard=OrderAdmissionGuard(
            llm_run_id=f"llm-{key}",
            valid_until=_NOW + timedelta(minutes=1),
            entry_price="100",
            stop_loss="90",
            take_profit="110",
            max_price_deviation_percent=".5",
        ),
    )
    return AutopilotIteration(
        iteration_id=f"iteration-{key}",
        run_id="test-pilot",
        idempotency_key=f"autopilot-{key}",
        symbol="ETHUSDT",
        scheduled_at=_NOW,
        created_at=_NOW,
        updated_at=_NOW,
        status="submitting",
        action="buy",
        llm_run_id=f"llm-{key}",
        proposal=request.model_dump(mode="json"),
        decision={
            "valid_until": (_NOW + timedelta(minutes=1)).isoformat(),
            "proposed_trade": {"stop_loss": "90", "take_profit": "110"},
        },
    )


@pytest_asyncio.fixture
async def execution(demo_exit):
    env = demo_exit
    old_cache, old_instruments = env.runtime._cache, env.runtime._instruments
    market = MarketStateCache(["ETHUSDT"])
    market.apply_restored(
        "ETHUSDT",
        ticker=old_cache.ticker("BTCUSDT").model_copy(update={"symbol": "ETHUSDT"}),
        book=old_cache.book_snapshot("BTCUSDT").model_copy(
            update={"symbol": "ETHUSDT", "exchange_time": _NOW}
        ),
    )
    instrument = (await old_instruments.get("BTCUSDT")).model_copy(
        update={"symbol": "ETHUSDT", "base_coin": "ETH"}
    )
    market_io = old_instruments._gateway
    market_io.instruments.return_value = [instrument]
    instruments = InstrumentService(market_io, ("ETHUSDT",), ttl_seconds=3600, utc_now=lambda: _NOW)
    env.exchange.balances = AsyncMock(
        return_value=[
            AssetBalance(environment="demo", asset="USDT", free="1000", locked="0"),
            AssetBalance(environment="demo", asset="ETH", free="1000", locked="0"),
        ]
    )
    env.reject_plain_exit = False
    env.cancel_ack_only = False
    env.events = []
    original_submit = env.exchange.submit

    async def submit(request):
        env.events.append(("submit", request.order_link_id, request.order_filter))
        if (
            env.reject_plain_exit
            and request.side == OrderSide.SELL
            and request.order_filter == OrderFilter.ORDER
        ):
            env.exchange.submissions.append(request)
            return SubmissionAck(
                accepted=False,
                environment="demo",
                order_link_id=request.order_link_id,
                reject_reason="Injected terminal exchange rejection",
            )
        try:
            return await original_submit(request)
        finally:
            if request.order_link_id in env.exchange.orders:
                native = request.order_filter == OrderFilter.TP_SL
                order = env.exchange.orders[request.order_link_id]
                env.exchange.orders[request.order_link_id] = order.model_copy(
                    update={
                        "order_filter": request.order_filter,
                        "exchange_status": "Untriggered" if native else "New",
                        "trigger_price": request.trigger_price,
                        "stop_order_type": "tpslOrder" if native else None,
                        "leaves_qty": request.qty,
                    }
                )

    async def cancel(order_id, order_link_id, symbol, *, order_filter=OrderFilter.ORDER):
        order = env.exchange.orders[order_link_id]
        assert order.order_id == order_id or order_id is None
        assert order.symbol == symbol and order.order_filter == order_filter
        env.events.append(("cancel", order_link_id, order_filter))
        env.exchange.cancellations.append((order_id, order_link_id, symbol))
        if not env.cancel_ack_only:
            env.exchange.orders[order_link_id] = order.model_copy(
                update={
                    "status": InternalOrderStatus.CANCELED,
                    "exchange_status": "Deactivated"
                    if order_filter == OrderFilter.TP_SL
                    else "Cancelled",
                    "leaves_qty": Decimal(0),
                    "updated_at": _NOW + timedelta(seconds=10),
                }
            )
        if env.exchange.lose_cancel_ack:
            raise TransportError("Injected cancel ACK loss after local exchange accepted it")
        return SubmissionAck(
            accepted=True, environment="demo", order_id=order.order_id, order_link_id=order_link_id
        )

    env.exchange.submit, env.exchange.cancel = submit, cancel
    original_make_runtime = env.make_runtime

    def configure(runtime):
        runtime._cache, runtime._instruments = market, instruments
        runtime._dust_allowances = BoundedDustService(
            env.sessions,
            lambda session: ManualExitRepository(session, "demo"),
            market,
            instruments,
            policy=BoundedDustPolicy(
                enabled=True, max_cycle_quote=Decimal(".1"), max_total_quote=Decimal(".5")
            ),
            data_max_age=timedelta(seconds=30),
            utc_now=lambda: _NOW,
        )
        return runtime

    env.make_runtime = lambda: configure(original_make_runtime())
    configure(env.runtime)
    policy = AutopilotSettings(_env_file=None, enabled=True, symbol="ETHUSDT")

    def build_adapter(runtime, settings=policy):
        close = env.close_service(runtime)
        return AutopilotExecutionAdapter(
            env.sessions,
            runtime,
            settings,
            market,
            instruments,
            AsyncMock(spec=ContextPipelineReadService),
            TradingJournalRepository,
            lambda session: ManualExitRepository(session, "demo"),
            close._journals,
            OperationsRepository,
            close,
            lambda journal: DemoNativeStopProtection(
                runtime._service(journal),
                env.exchange,
                env.exchange,
                journal,
                environment="demo",
                utc_now=lambda: _NOW,
            ),
            utc_now=lambda: _NOW,
        )

    env.build_adapter, env.policy = build_adapter, policy
    env.adapter = build_adapter(env.runtime)
    yield env


async def _fill(env, intent, *, qty, price="100", fee=".00005", asset="ETH"):
    fill = env.exchange.fill(intent.order_link_id, qty=qty, price=price, fee=fee, asset=asset)
    order = env.exchange.orders[intent.order_link_id]
    env.exchange.orders[intent.order_link_id] = order.model_copy(
        update={
            "exchange_status": "Filled" if order.filled_qty == order.qty else "PartiallyFilled",
            "leaves_qty": order.qty - order.filled_qty,
        }
    )
    await env.runtime.reconcile()
    return fill


async def _entry(env, iteration, *, partial=False, fee_asset="ETH"):
    intent = await env.adapter.submit_entry(iteration, allow_new=True)
    assert await env.runtime.process_queue_once() == 1
    await _fill(env, intent, qty=".04" if partial else ".08", asset=fee_asset)
    return intent


async def _protected(env, iteration, *, fee_asset="ETH"):
    entry = await _entry(env, iteration, fee_asset=fee_asset)
    pending = await env.adapter.observe(iteration, env.policy, stop_requested=False)
    assert (
        pending.status == "waiting"
        and pending.metadata["protection_state"] == "PENDING_CONFIRMATION"
    )
    assert await env.runtime.process_queue_once() == 1
    observed = await env.adapter.observe(iteration, env.policy, stop_requested=False)
    assert observed.metadata["protection_state"] == "PROTECTED"
    return entry


async def _start_exit_observation(env, iteration):
    planned = await env.adapter.observe(iteration, env.policy, stop_requested=True)
    assert planned.status == "waiting" and planned.metadata["exit_reason"] == "pilot_stopped"
    assert planned.metadata["exit_decided_at"]
    return iteration.model_copy(update={"metadata": {**iteration.metadata, **planned.metadata}})


async def test_submit_replays_persisted_intent_after_restart_even_while_paused(execution):
    env, iteration = execution, _iteration()
    intent = await env.adapter.submit_entry(iteration, allow_new=True)
    assert env.exchange.submissions == []
    await env.operations.pause(True, actor="operator")
    await env.runtime.stop()
    env.runtime = env.make_runtime()
    await env.runtime.initialize()
    env.operations.runtime = env.runtime
    adapter = env.build_adapter(env.runtime)
    expired = iteration.model_copy(
        update={"decision": {"valid_until": (_NOW - timedelta(seconds=1)).isoformat()}}
    )
    replay = await adapter.submit_entry(expired, allow_new=False)
    assert replay.intent_id == intent.intent_id
    assert await env.runtime.process_queue_once() == 0
    async with env.sessions() as session:
        assert await session.scalar(select(func.count()).select_from(OrderIntentRecord)) == 1
        assert await session.scalar(select(func.count()).select_from(SubmissionOutboxRecord)) == 1
    await adapter.pause_entries(False)
    assert await env.runtime.process_queue_once() == 0
    await env.operations.pause(False, actor="operator")
    assert await env.runtime.process_queue_once() == 1
    assert (await adapter.submit_entry(iteration, allow_new=True)).intent_id == intent.intent_id
    assert await env.runtime.process_queue_once() == 0 and len(env.exchange.submissions) == 1


async def test_submit_after_unknown_create_restart_never_reposts(execution):
    env, iteration = execution, _iteration()
    intent = await env.adapter.submit_entry(iteration, allow_new=True)
    env.exchange.lose_create_ack = True
    with pytest.raises(SubmissionOutcomeUnknownError):
        await env.runtime.process_queue_once()
    await env.runtime.stop()
    env.runtime = env.make_runtime()
    await env.runtime.initialize()
    adapter = env.build_adapter(env.runtime)
    replay = await adapter.submit_entry(iteration, allow_new=False)
    assert (
        replay.intent_id == intent.intent_id
        and replay.status == InternalOrderStatus.UNKNOWN_SUBMISSION
    )
    assert await env.runtime.process_queue_once() == 0
    await env.runtime.reconcile()
    assert (await adapter.submit_entry(iteration, allow_new=False)).intent_id == intent.intent_id
    assert len(env.exchange.submissions) == 1


async def test_paused_adapter_does_not_create_a_new_entry_or_resume_operator_pause(execution):
    env, iteration = execution, _iteration()
    await env.operations.pause(True, actor="operator")
    assert await env.adapter.submit_entry(iteration, allow_new=False) is None
    with pytest.raises(DomainValidationError, match="paused"):
        await env.adapter.submit_entry(iteration, allow_new=True)
    async with env.sessions() as session:
        assert await TradingApiRepository(session, "demo").entries_paused()
        assert await session.scalar(select(func.count()).select_from(OrderIntentRecord)) == 0
    assert env.exchange.submissions == []


@pytest.mark.parametrize("operator_paused", [False, True])
async def test_two_hourly_entries_after_reconciled_position_pause(
    execution, monkeypatch, operator_paused
):
    env = execution
    clock = [_NOW]
    policy = AutopilotSettings(
        _env_file=None,
        enabled=True,
        symbols=("ETHUSDT",),
        watch_symbols=("ETHUSDT",),
        selection_mode="llm",
        selection_review_seconds=1800,
        signal_mode="scalp_demo",
        max_positions=1,
        max_completed_cycles=4,
        interval_seconds=5,
        cooldown_seconds=30,
        entry_timeout_seconds=10,
        max_hold_seconds=180,
        max_price_deviation_percent="0.05",
    )
    adapter = env.build_adapter(env.runtime, policy)
    adapter._now = adapter._exchange_now = lambda: clock[0]
    env.runtime._utc_now = lambda: clock[0]
    env.runtime._dust_allowances._now = lambda: clock[0]
    env.runtime._time_sync = TimeSyncGuard(
        AsyncMock(side_effect=lambda: clock[0]), utc_now=lambda: clock[0]
    )
    env.exchange.last_heartbeat_at = lambda: clock[0]
    monkeypatch.setattr(
        "src.infrastructure.persistence.repositories.trading.system_utc_now", lambda: clock[0]
    )

    def update_market():
        market = env.runtime._cache
        ticker = market.ticker("ETHUSDT").model_copy(
            update={
                "bid1_price": Decimal("99.99"),
                "ask1_price": Decimal("100.01"),
                "observed_at": clock[0],
            }
        )
        book = OrderBookUpdate(
            symbol="ETHUSDT",
            is_snapshot=True,
            bids=[BookLevel(price="99.99", qty="10")],
            asks=[BookLevel(price="100.01", qty="10")],
            update_id=(market.book_snapshot("ETHUSDT").update_id or 0) + 1,
            exchange_time=clock[0],
            received_at=clock[0],
        )
        for channel, payload in (
            (EventChannel.MARKET_TICKER, ticker),
            (EventChannel.MARKET_ORDERBOOK, book),
        ):
            market.apply_event(
                PlatformEvent(
                    type=channel,
                    event_id=f"{channel}-{clock[0]}",
                    timestamp_utc=clock[0],
                    source=EventSource.BYBIT,
                    payload=payload,
                )
            )

    def evaluate(*_args, **_kwargs):
        return ScalpEvaluation(
            action="buy",
            strategy="impulse",
            as_of=clock[0],
            valid_until=clock[0] + timedelta(seconds=10),
            reason_codes=[],
            features={"signal_bar_open_time": clock[0].replace(second=0).isoformat()},
            proposed_trade=ScalpProposal(
                quote_notional="7.991598",
                entry_price="100.02",
                base_quantity="0.0799",
                stop_loss="99.60",
                take_profit="100.50",
            ),
        )

    selection = SimpleNamespace(
        model_dump=lambda **_: {
            "model_status": "success",
            "reason": "selected",
            "picks": [{"symbol": "ETHUSDT", "strategy": "impulse"}],
        }
    )
    selector = SimpleNamespace(select=AsyncMock(return_value=selection))

    def build_service():
        return AutopilotService(
            env.sessions,
            AutopilotRepository,
            adapter,
            AsyncMock(spec=LlmService),
            policy,
            analysis_configuration_hash="scalp_v1",
            utc_now=lambda: clock[0],
            signals=SimpleNamespace(evaluate=AsyncMock(side_effect=evaluate)),
            hour_selector=selector,
        )

    service = build_service()
    original = env.runtime._queued_journal_factory

    def scoped_journal(session):
        journal = original(session)
        journal.expected_autopilot_configuration_hash = service.configuration_hash
        return journal

    async def guarded_submit(order, *, before_send):
        post_started = before_send()
        if post_started is not None:
            post_started(True)
        return await env.exchange.submit(order)

    env.runtime._queued_journal_factory = scoped_journal
    env.exchange.submit_guarded = guarded_submit
    update_market()
    await env.runtime.reconcile()
    run = await service.start(actor="operator")
    await service.tick()
    first = (await service.history())[0]
    assert first.status == "monitoring"
    assert await env.runtime.process_queue_once() == 1
    entry = await env.queries.order(first.order_intent_id)
    await _fill(env, entry.intent, qty="0.0799", fee=".00005")
    await service.tick()
    assert await adapter.entry_pause_reason() == "position_supervision"
    assert await env.runtime.process_queue_once() == 1
    await service.tick()
    stop = await env.queries.order(DemoNativeStopProtection.link(entry.intent.order_link_id))

    if operator_paused:
        await env.operations.pause(True, actor="operator")
    await _fill(
        env, stop.intent, qty=str(stop.intent.request.qty), price="99.60", fee=".001", asset="USDT"
    )
    await service.tick()
    first = (await service.history())[0]
    assert first.status == "completed" and first.metadata["executions_complete"] is True
    assert first.reason_codes == ["bounded_dust_retained"]
    assert await adapter.entry_pause_reason() == ("operator_pause" if operator_paused else None)

    restarted = build_service()
    clock[0] += timedelta(seconds=65)
    update_market()
    await restarted.tick()
    if operator_paused:
        assert await env.runtime.process_queue_once() == 0
        assert len(env.exchange.submissions) == 2
        return
    second = (await restarted.history())[0]
    assert second.iteration_id != first.iteration_id
    assert second.run_id == run.run_id and second.metadata["selection_window_index"] == 0
    assert second.status == "monitoring"
    assert await env.runtime.process_queue_once() == 1
    assert [order.side for order in env.exchange.submissions] == [
        OrderSide.BUY,
        OrderSide.SELL,
        OrderSide.BUY,
    ]
    assert await env.runtime.process_queue_once() == 0
    selector.select.assert_awaited_once()


@pytest.mark.parametrize(
    "symbol,source,matching,allowed",
    [
        ("XRPUSDT", "scalp_v1", True, True),
        ("LINKUSDT", "scalp_v1", True, False),
        ("XRPUSDT", "autopilot_v1", True, False),
        ("XRPUSDT", "scalp_v1", False, False),
    ],
)
async def test_hourly_adapter_routes_watched_scalp_signals_to_runtime_proof(
    execution, monkeypatch, symbol, source, matching, allowed
):
    policy = AutopilotSettings(
        _env_file=None,
        enabled=True,
        symbol="ETHUSDT",
        selection_mode="llm",
        signal_mode="scalp_demo",
        watch_symbols=("BTCUSDT", "ETHUSDT", "XRPUSDT"),
        interval_seconds=5,
        poll_seconds=0.5,
        entry_timeout_seconds=10,
        max_hold_seconds=180,
        max_price_deviation_percent="0.05",
    )
    iteration = _iteration()
    request = SpotOrderRequest.model_validate(iteration.proposal)
    assert request.admission_guard is not None
    identity = (
        {"llm_run_id": request.admission_guard.llm_run_id, "signal_id": None}
        if source == "autopilot_v1"
        else {"llm_run_id": None, "signal_id": iteration.iteration_id if matching else "other"}
    )
    guard = OrderAdmissionGuard.model_validate(
        request.admission_guard.model_dump() | {"source": source} | identity
    )
    request = request.model_copy(
        update={"symbol": symbol, "time_in_force": TimeInForce.IOC, "admission_guard": guard}
    )
    iteration = iteration.model_copy(
        update={"symbol": symbol, "proposal": request.model_dump(mode="json")}
    )
    adapter = execution.build_adapter(execution.runtime, policy)
    prepare = AsyncMock()
    monkeypatch.setattr(execution.runtime, "prepare", prepare)
    if allowed:
        await adapter.submit_entry(iteration, allow_new=True)
        prepare.assert_awaited_once()
        assert prepare.await_args.args[0] == request
    else:
        with pytest.raises(DomainValidationError):
            await adapter.submit_entry(iteration, allow_new=True)
        prepare.assert_not_awaited()


@pytest.mark.parametrize("terminal", ["CANCELED", "REJECTED"])
async def test_local_terminal_unattempted_entry_is_skipped_without_any_exchange_post(
    execution, terminal
):
    env, iteration = execution, _iteration()
    intent = await env.adapter.submit_entry(iteration, allow_new=True)
    if terminal == "CANCELED":
        await env.runtime.cancel(intent.intent_id, actor="operator")
    else:
        async with env.sessions() as session:
            assert await TradingApiRepository(session, "demo").reject_before_claim(
                intent.intent_id,
                reason="MAX_NOTIONAL_EXCEEDED",
                detail="policy changed",
                retryable=False,
                now=_NOW,
            )
    observed = await env.adapter.observe(iteration, env.policy, stop_requested=False)
    assert observed.status == "skipped" and observed.reason == "entry_terminal_without_fills"
    assert env.exchange.submissions == []


async def test_partial_entry_cancels_rest_and_only_then_prepares_an_allocated_native_stop(
    execution,
):
    env, iteration = execution, _iteration()
    entry = await _entry(env, iteration, partial=True)
    first = await env.adapter.observe(iteration, env.policy, stop_requested=False)
    assert first.status == "waiting" and env.exchange.cancellations == [
        (env.exchange.orders[entry.order_link_id].order_id, entry.order_link_id, "ETHUSDT")
    ]
    assert len(env.exchange.submissions) == 1
    async with env.sessions() as session:
        assert (
            await session.scalar(select(func.count()).select_from(ManualExitAllocationRecord)) == 0
        )
    await env.runtime.reconcile()
    protected = await env.adapter.observe(iteration, env.policy, stop_requested=False)
    assert (
        protected.status == "waiting"
        and protected.metadata["protection_state"] == "PENDING_CONFIRMATION"
    )
    async with env.sessions() as session:
        allocation = await session.scalar(select(ManualExitAllocationRecord))
        stop = await TradingApiRepository(session, "demo").order(allocation.intent_id)
        assert allocation.cycle_id == f"tc-{entry.order_link_id}"
        assert allocation.requested_qty == Decimal(".0399")
        assert stop.intent.request.trigger_price == Decimal("90")
    assert await env.runtime.process_queue_once() == 1
    assert env.exchange.submissions[-1].order_filter == OrderFilter.TP_SL


async def test_terminal_entry_with_missing_executions_waits_without_allocating_a_stop(execution):
    env, iteration = execution, _iteration()
    entry = await _entry(env, iteration, partial=True)
    remote = env.exchange.orders[entry.order_link_id]
    env.exchange.orders[entry.order_link_id] = remote.model_copy(
        update={
            "status": InternalOrderStatus.FILLED,
            "exchange_status": "Filled",
            "filled_qty": remote.qty,
            "leaves_qty": Decimal(0),
            "updated_at": _NOW + timedelta(seconds=10),
        }
    )
    await env.runtime.reconcile()
    result = await env.adapter.observe(iteration, env.policy, stop_requested=False)
    assert result.status == "waiting" and result.reason == "entry_executions_pending"
    async with env.sessions() as session:
        assert (
            await session.scalar(select(func.count()).select_from(ManualExitAllocationRecord)) == 0
        )
    assert len(env.exchange.submissions) == 1


async def test_exact_native_cancel_precedes_ordinary_close_and_dust_completes_without_closing_cycle(
    execution,
):
    env, iteration = execution, _iteration()
    entry = await _protected(env, iteration)
    stop_link = DemoNativeStopProtection.link(entry.order_link_id)
    iteration = await _start_exit_observation(env, iteration)
    env.cancel_ack_only = True
    blocked = await env.adapter.observe(iteration, env.policy, stop_requested=True)
    assert blocked.status == "waiting"
    assert len(env.exchange.submissions) == 2
    async with env.sessions() as session:
        assert (
            await session.scalar(select(func.count()).select_from(ManualExitAllocationRecord)) == 1
        )
    env.cancel_ack_only = False
    requested = await env.adapter.observe(iteration, env.policy, stop_requested=True)
    assert requested.status == "waiting" and requested.metadata["exit_requested"]
    close_id = requested.metadata["exit_intent_ids"][0]
    assert ("cancel", stop_link, OrderFilter.TP_SL) in env.events
    assert await env.runtime.process_queue_once() == 1
    outgoing = env.exchange.submissions[-1]
    assert outgoing.order_filter == OrderFilter.ORDER and outgoing.qty == Decimal(".0799")
    assert env.events.index(("cancel", stop_link, OrderFilter.TP_SL)) < env.events.index(
        ("submit", outgoing.order_link_id, OrderFilter.ORDER)
    )
    close = await env.queries.order(close_id)
    await _fill(env, close.intent, qty=".0799", price="110", fee=".001", asset="USDT")
    completed = await env.adapter.observe(iteration, env.policy, stop_requested=True)
    assert completed.status == "completed" and completed.reason == "bounded_dust_retained"
    assert Decimal(completed.metadata["remaining"]) == Decimal(".00005")
    cycle = (await env.queries.order(entry.intent_id)).trade_cycle
    assert (
        cycle.status == TradeCycleStatus.OPEN
        and cycle.realized_pnl is None
        and cycle.closed_at is None
    )
    async with env.sessions() as session:
        facts = await ManualExitRepository(session, "demo").facts(cycle.trade_cycle_id)
        assert account_exit(facts).remaining == Decimal(".00005")
        assert await TradingApiRepository(session, "demo").entries_paused()
    assert len(env.exchange.submissions) == 3


@pytest.mark.parametrize(
    "check", ["projection-pending", "projection-overdue", "risk-gate", "never-submitted-stop"]
)
async def test_exact_zero_allocated_exit_waits_for_closed_projection_and_gate(
    execution, monkeypatch, check
):
    env, iteration = execution, _iteration()
    if check == "never-submitted-stop":
        entry = await _entry(env, iteration, fee_asset="USDT")
        pending = await env.adapter.observe(iteration, env.policy, stop_requested=False)
        assert pending.metadata["protection_state"] == "PENDING_CONFIRMATION"
        assert len(env.exchange.submissions) == 1
    else:
        entry = await _protected(env, iteration, fee_asset="USDT")
    iteration = await _start_exit_observation(env, iteration)
    requested = await env.adapter.observe(iteration, env.policy, stop_requested=True)
    close = await env.queries.order(requested.metadata["exit_intent_ids"][0])
    assert close.intent.request.qty == Decimal(".08")
    assert await env.runtime.process_queue_once() == 1
    cycle_id = f"tc-{entry.order_link_id}"
    async with env.sessions() as session:
        journal = TradingJournalRepository(session)
        initial = await journal.get_protection_status(entry.order_link_id)
        assert initial is not None and initial.exited_qty == 0
        assert await journal.has_unprotected_entries("demo")
    projector = env.runtime._exit_projector
    assert projector is not None
    with monkeypatch.context() as patch:
        if check.startswith("projection-"):
            patch.setattr(projector, "project", AsyncMock(return_value=0))
        await _fill(env, close.intent, qty=".08", price="110", fee=".001", asset="USDT")
    async with env.sessions() as session:
        facts = await ManualExitRepository(session, "demo").facts(cycle_id)
        ledger = account_exit(facts)
        assert ledger.exits_complete and ledger.remaining == 0
        journal = TradingJournalRepository(session)
        protection = await journal.get_protection_status(entry.order_link_id)
        assert protection is not None
        assert protection.protection_order_ids == initial.protection_order_ids
        assert protection.evidence_reference == initial.evidence_reference
        assert protection.state == initial.state
        assert protection.association_verified == initial.association_verified
        stop = await journal.get_order_journal(DemoNativeStopProtection.link(entry.order_link_id))
        assert stop is not None and not stop.fills
        if not check.startswith("projection-"):
            assert facts.cycle.status == TradeCycleStatus.CLOSED
            assert protection.exited_qty == Decimal(".08") and protection.protected_qty == 0
            assert not await journal.has_unprotected_entries("demo")
            assert (
                await session.scalar(
                    select(func.count())
                    .select_from(TradingAuditRecord)
                    .where(TradingAuditRecord.action == "manual_exit.protection_flat")
                )
                == 1
            )
        else:
            assert facts.cycle.status == TradeCycleStatus.OPEN
            assert protection.exited_qty == 0
            assert await journal.has_unprotected_entries("demo")

    if not check.startswith("projection-"):
        return
    waiting = await env.adapter.observe(iteration, env.policy, stop_requested=False)
    assert (
        waiting.status == "waiting" and waiting.reason == "allocated_exit_close_projection_pending"
    )
    deadline = _NOW + timedelta(seconds=15)
    assert waiting.metadata["close_projection_until"] == deadline.isoformat()
    restored = env.build_adapter(env.runtime)
    if check == "projection-overdue":
        with monkeypatch.context() as patch:
            patch.setattr(restored, "_now", lambda: deadline)
            overdue = await restored.observe(iteration, env.policy, stop_requested=False)
        assert overdue.status == "intervention"
        assert overdue.reason == "allocated_exit_close_projection_overdue"
    await projector.project()
    completed = await restored.observe(iteration, env.policy, stop_requested=False)
    assert completed.status == "completed" and completed.reason == "owned_cycle_closed"
    assert completed.metadata["executions_complete"] is True
    assert completed.metadata["close_projection_until"] is None
    assert await env.runtime.process_queue_once() == 0 and len(env.exchange.submissions) == 3


@pytest.mark.parametrize("inconsistent", ["active-stop", "foreign-stop", "size-mismatch"])
async def test_exact_zero_does_not_clear_unproven_native_protection(
    execution, monkeypatch, inconsistent
):
    env, iteration = execution, _iteration()
    entry = await _protected(env, iteration, fee_asset="USDT")
    iteration = await _start_exit_observation(env, iteration)
    requested = await env.adapter.observe(iteration, env.policy, stop_requested=True)
    close = await env.queries.order(requested.metadata["exit_intent_ids"][0])
    assert await env.runtime.process_queue_once() == 1
    projector = env.runtime._exit_projector
    assert projector is not None
    with monkeypatch.context() as patch:
        patch.setattr(projector, "project", AsyncMock(return_value=0))
        await _fill(env, close.intent, qty=".08", price="110", fee=".001", asset="USDT")
    if inconsistent == "active-stop":
        stop_link = DemoNativeStopProtection.link(entry.order_link_id)
        async with env.sessions() as session:
            await session.execute(
                update(ExchangeOrderRecord)
                .where(ExchangeOrderRecord.order_link_id == stop_link)
                .values(status=InternalOrderStatus.ACKNOWLEDGED.value)
            )
            await session.commit()
    else:
        async with env.sessions() as session:
            journal = TradingJournalRepository(session)
            status = await journal.get_protection_status(entry.order_link_id)
            assert status is not None
            change = (
                {"protection_order_ids": ["unrelated-stop-id"]}
                if inconsistent == "foreign-stop"
                else {"entry_qty": Decimal(".081")}
            )
            await journal.save_protection_status(status.model_copy(update=change))
    await projector.project()
    async with env.sessions() as session:
        journal = TradingJournalRepository(session)
        facts = await ManualExitRepository(session, "demo").facts(f"tc-{entry.order_link_id}")
        assert facts.cycle.status == (
            TradeCycleStatus.OPEN if inconsistent == "active-stop" else TradeCycleStatus.CLOSED
        )
        assert account_exit(facts).remaining == 0
        protection = await journal.get_protection_status(entry.order_link_id)
        assert protection is not None and protection.exited_qty == 0
        assert await journal.has_unprotected_entries("demo")
    observed = await env.adapter.observe(iteration, env.policy, stop_requested=False)
    if inconsistent == "active-stop":
        assert observed.status == "waiting" and observed.metadata["exit_requested"]
    else:
        assert observed.status == "intervention"
        assert observed.reason == "allocated_exit_close_protection_conflict"
    await env.operations.pause(False, actor="test")
    request = SpotOrderRequest(
        symbol="ETHUSDT", side="Buy", order_type="Limit", qty=".08", price="100"
    )
    with pytest.raises(EntriesPausedError):
        await env.runtime.prepare(request, actor="test", key="next-entry", correlation_id=None)
    assert await env.adapter.entry_pause_reason() == "position_supervision"
    assert await env.runtime.process_queue_once() == 0 and len(env.exchange.submissions) == 3


async def test_exact_zero_close_before_native_stop_preserves_absent_protection(execution):
    env, iteration = execution, _iteration()
    entry = await _entry(env, iteration, fee_asset="USDT")
    iteration = await _start_exit_observation(env, iteration)
    request = await env.adapter.observe(iteration, env.policy, stop_requested=True)
    close = await env.queries.order(request.metadata["exit_intent_ids"][0])
    assert await env.runtime.process_queue_once() == 1
    await _fill(env, close.intent, qty=".08", price="110", fee=".001", asset="USDT")
    observed = await env.adapter.observe(iteration, env.policy, stop_requested=False)
    assert observed.status == "completed" and observed.reason == "owned_cycle_closed"
    async with env.sessions() as session:
        journal = TradingJournalRepository(session)
        assert await journal.get_protection_status(entry.order_link_id) is None
        assert not await journal.has_unprotected_entries("demo")


@pytest.mark.parametrize(
    "delay", ["projection", "filters", "expired", "quote_cap", "disabled_cap", "conflict"]
)
async def test_filled_allocated_exit_waits_only_for_known_bounded_dust_reconciliation(
    execution, monkeypatch, delay
):
    env, iteration = execution, _iteration()
    entry = await _protected(env, iteration)
    iteration = await _start_exit_observation(env, iteration)
    requested = await env.adapter.observe(iteration, env.policy, stop_requested=True)
    exit_id = requested.metadata["exit_intent_ids"][0]
    allocated = await env.queries.order(exit_id)
    assert await env.runtime.process_queue_once() == 1
    projector = env.runtime._exit_projector
    assert projector is not None
    with monkeypatch.context() as patch:
        if delay != "filters":
            patch.setattr(projector, "project", AsyncMock(return_value=0))
        await _fill(env, allocated.intent, qty=".0799", price="110", fee=".001", asset="USDT")
    cycle_id = f"tc-{entry.order_link_id}"
    async with env.sessions() as session:
        facts = await ManualExitRepository(session, "demo").facts(cycle_id)
        accounting = account_exit(facts)
    assert accounting.exits_complete and accounting.remaining == Decimal(".00005")
    assert any(item.active for item in facts.allocations) is (delay != "filters")
    if delay != "filters":
        assert not (await env.runtime.dust_snapshot()).allowances

    policy, adapter = env.policy, env.adapter
    if delay == "expired":
        initial = await adapter.observe(iteration, policy, stop_requested=False)
        assert initial.status == "waiting"
        iteration = iteration.model_copy(
            update={"metadata": {**iteration.metadata, **initial.metadata}}
        )
        adapter = env.build_adapter(env.runtime)
        monkeypatch.setattr(adapter, "_now", lambda: _NOW + timedelta(seconds=15))
    elif delay == "quote_cap":
        policy = policy.model_copy(update={"max_cycle_dust_quote": Decimal(".001")})
    elif delay == "disabled_cap":
        policy = AutopilotSettings.model_validate(
            {**policy.model_dump(), "max_cycle_dust_quote": Decimal(0)}
        )
    if delay == "conflict":
        original_conflict = ManualExitRepository.conflict

        async def unverified_submission(repo, checked_facts, **kwargs):
            if kwargs.get("dust_only") and not any(
                item.active for item in checked_facts.allocations
            ):
                return "SUBMISSION_UNKNOWN"
            return await original_conflict(repo, checked_facts, **kwargs)

        monkeypatch.setattr(ManualExitRepository, "conflict", unverified_submission)
    with monkeypatch.context() as patch:
        if delay == "filters":
            patch.setattr(
                env.adapter._instruments,
                "refresh",
                AsyncMock(side_effect=DomainValidationError("filters temporarily unavailable")),
            )
        observed = await adapter.observe(iteration, policy, stop_requested=False)
        if delay in {"projection", "filters"}:
            assert observed.status == "waiting"
            assert observed.reason == "allocated_exit_dust_reconciliation_pending"
            assert observed.metadata["dust_pending_reason"] == (
                "exit_projection_pending" if delay == "projection" else "filters_unavailable"
            )
            assert (
                observed.metadata["dust_pending_until"]
                == (_NOW + timedelta(seconds=15)).isoformat()
            )
            assert Decimal(observed.metadata["remaining"]) == Decimal(".00005")
            assert not (await env.runtime.dust_snapshot()).allowances
            restored = env.build_adapter(env.runtime)
            patch.setattr(restored, "_now", lambda: _NOW + timedelta(seconds=5))
            repeated = await restored.observe(iteration, policy, stop_requested=False)
            assert repeated == observed
        else:
            assert observed.status == "intervention"
            assert observed.reason == "allocated_exit_terminal_with_remainder"

    if delay in {"projection", "filters"}:
        await projector.project()
        completed = await restored.observe(iteration, policy, stop_requested=False)
        assert completed.status == "completed" and completed.reason == "bounded_dust_retained"
        assert completed.metadata["dust_pending_reason"] is None
        assert Decimal(completed.metadata["remaining"]) == Decimal(".00005")
    cycle = (await env.queries.order(entry.intent_id)).trade_cycle
    assert cycle.status == TradeCycleStatus.OPEN and cycle.realized_pnl is None
    assert await env.runtime.process_queue_once() == 0
    assert len(env.exchange.submissions) == 3


@pytest.mark.parametrize("reason", ["STALE_MARKET_DATA", "PRIVATE_STREAM_LOST"])
async def test_autopilot_transient_boot_exit_waits_then_reuses_same_command_once_health_recovers(
    execution,
    reason,
    monkeypatch,
):
    env, iteration = execution, _iteration()
    entry = await _protected(env, iteration)
    cycle_id = f"tc-{entry.order_link_id}"
    iteration = await _start_exit_observation(env, iteration)
    market = env.adapter._market
    book = market.book_snapshot("ETHUSDT")
    original_heartbeat = env.exchange.last_heartbeat_at
    if reason == "STALE_MARKET_DATA":
        market.mark_books_stale()
    else:
        monkeypatch.setattr(env.exchange, "last_heartbeat_at", lambda: None)
    stale = await env.adapter.observe(iteration, env.policy, stop_requested=True)
    assert stale.status == "waiting" and stale.reason == reason
    command_id = manual_exit_command_id("demo", f"autopilot-exit:{iteration.iteration_id}")
    async with env.sessions() as session:
        assert (
            await ManualExitRepository(session, "demo").command_intent(command_id, cycle_id) is None
        )
        assert await session.scalar(select(func.count()).select_from(OrderIntentRecord)) == 2
    assert len(env.exchange.submissions) == 2
    market.apply_restored("ETHUSDT", book=book)
    monkeypatch.setattr(env.exchange, "last_heartbeat_at", original_heartbeat)
    recovered = await env.adapter.observe(iteration, env.policy, stop_requested=True)
    assert recovered.status == "waiting" and recovered.metadata["exit_requested"]
    exit_id = recovered.metadata["exit_intent_ids"][0]
    replay = await env.adapter._request_close(iteration, cycle_id, "pilot_stopped")
    assert replay.metadata["exit_intent_ids"] == [exit_id]
    assert await env.runtime.process_queue_once() == 1
    assert await env.runtime.process_queue_once() == 0
    outgoing = env.exchange.submissions[-1]
    assert outgoing.side == OrderSide.SELL and outgoing.order_filter == OrderFilter.ORDER
    assert len(env.exchange.submissions) == 3
    async with env.sessions() as session:
        command = await ManualExitRepository(session, "demo").command_intent(command_id, cycle_id)
        assert command.intent.intent_id == exit_id
        assert await session.scalar(select(func.count()).select_from(OrderIntentRecord)) == 3


@pytest.mark.parametrize(
    "interrupt", ["preflight", "crash-after-cancel", "exact-read-after-cancel"]
)
async def test_take_profit_recovers_persisted_exit_after_price_returns_inside_range(
    execution, monkeypatch, interrupt
):
    env, iteration = execution, _iteration()
    entry = await _protected(env, iteration)
    cycle_id = f"tc-{entry.order_link_id}"
    stop_link = DemoNativeStopProtection.link(entry.order_link_id)
    analysis = AsyncMock(spec=LlmService)
    analysis.can_process = True

    def build(adapter):
        return AutopilotService(
            env.sessions,
            AutopilotRepository,
            adapter,
            analysis,
            env.policy,
            analysis_configuration_hash="test-llm",
            utc_now=lambda: _NOW,
        )

    service = build(env.adapter)
    control = AutopilotControl(
        enabled=True,
        status="running",
        run_id=iteration.run_id,
        started_at=_NOW,
        configuration=service.policy(),
        configuration_hash=service.configuration_hash,
    )
    monitoring = iteration.model_copy(
        update={"status": "monitoring", "order_intent_id": entry.intent_id, "llm_run_id": None}
    )
    async with env.sessions() as session:
        session.add(AutopilotControlRecord(**control.model_dump()))
        session.add(
            AutopilotIterationRecord(
                **monitoring.model_dump(exclude={"metadata"}), audit_metadata=monitoring.metadata
            )
        )
        await session.commit()
    market = env.adapter._market
    uncrossed = market.book_snapshot("ETHUSDT")
    crossed = uncrossed.model_copy(
        update={
            "bids": [BookLevel(price="110", qty="10")],
            "asks": [BookLevel(price="111", qty="10")],
        }
    )
    market.mark_books_stale()
    market.apply_restored("ETHUSDT", book=crossed)
    await service.tick()
    saved = (await service.history())[0]
    assert saved.metadata["exit_reason"] == "take_profit"
    assert saved.metadata["exit_decided_at"] == _NOW.isoformat()
    assert Decimal(saved.metadata["exit_trigger_bid"]) == Decimal("110")
    assert not env.exchange.cancellations

    exact = None
    if interrupt == "exact-read-after-cancel":
        history = env.exchange.order_history

        async def unfiltered_history(symbol, *, limit=50, cursor=None):
            rows, next_cursor = await history(symbol, limit=limit, cursor=cursor)
            return [order for order in rows if order.exchange_status != "Deactivated"], next_cursor

        async def read_order_by_id(symbol, *, order_id, order_filter, terminal_status):
            stop = env.exchange.orders[stop_link]
            assert (symbol, order_id, order_filter) == ("ETHUSDT", stop.order_id, OrderFilter.TP_SL)
            return stop

        exact = AsyncMock(side_effect=read_order_by_id)
        monkeypatch.setattr(env.exchange, "order_history", unfiltered_history)
        monkeypatch.setattr(env.exchange, "read_order_by_id", exact, raising=False)

    if interrupt == "preflight":
        with monkeypatch.context() as patch:
            patch.setattr(env.exchange, "last_heartbeat_at", lambda: None)
            await service.tick()
        refused = (await service.history())[0]
        assert refused.metadata["exit_preflight_rejection"] == "PRIVATE_STREAM_LOST"
        assert refused.metadata["protection_state"] == "UNPROTECTED"
    else:
        with monkeypatch.context() as patch:
            patch.setattr(
                env.adapter, "_request_close", AsyncMock(side_effect=asyncio.CancelledError)
            )
            with pytest.raises(asyncio.CancelledError):
                await service.tick()
        assert (await service.history())[0].version == saved.version
    assert len(env.exchange.cancellations) == 1
    assert env.exchange.orders[stop_link].exchange_status == "Deactivated"
    command_id = manual_exit_command_id("demo", f"autopilot-exit:{iteration.iteration_id}")
    async with env.sessions() as session:
        assert (
            await ManualExitRepository(session, "demo").command_intent(command_id, cycle_id) is None
        )

    market.mark_books_stale()
    market.apply_restored("ETHUSDT", book=uncrossed)
    restored = build(env.build_adapter(env.runtime))
    await restored.tick()
    retained = (await restored.history())[0]
    assert retained.metadata["exit_reason"] == "take_profit"
    assert retained.metadata["exit_decided_at"] == saved.metadata["exit_decided_at"]
    assert retained.metadata["exit_requested"]
    assert retained.metadata["exit_preflight_rejection"] is None
    await restored.tick()
    assert await env.runtime.process_queue_once() == 1
    assert await env.runtime.process_queue_once() == 0
    assert len(env.exchange.cancellations) == 1
    assert len(env.exchange.submissions) == 3
    assert env.exchange.submissions[-1].qty == Decimal(".0799")
    if exact is not None:
        exact.assert_awaited()
    async with env.sessions() as session:
        assert (
            await session.scalar(select(func.count()).select_from(ManualExitAllocationRecord)) == 2
        )


@pytest.mark.parametrize("trigger", ["stop_boundary_crossed", "maximum_hold_time"])
async def test_exit_triggers_are_recorded_before_native_stop_can_be_cancelled(
    execution, trigger, monkeypatch
):
    env, iteration = execution, _iteration()
    await _protected(env, iteration)
    if trigger == "stop_boundary_crossed":
        market = env.adapter._market
        book = market.book_snapshot("ETHUSDT").model_copy(
            update={"bids": [BookLevel(price="90", qty="10")]}
        )
        market.mark_books_stale()
        market.apply_restored("ETHUSDT", book=book)
    else:
        monkeypatch.setattr(
            env.adapter, "_now", lambda: _NOW + timedelta(seconds=env.policy.max_hold_seconds)
        )
    observation = await env.adapter.observe(iteration, env.policy, stop_requested=False)
    assert observation.status == "waiting" and observation.metadata["exit_reason"] == trigger
    assert not env.exchange.cancellations and len(env.exchange.submissions) == 2


@pytest.mark.parametrize(("offset_ms", "age_ms"), [(430, 0), (-430, 2800)])
async def test_exit_book_uses_exchange_clock_when_host_is_skewed(
    execution, monkeypatch, offset_ms, age_ms
):
    env, iteration = execution, _iteration()
    await _protected(env, iteration)
    exchange_now = _NOW + timedelta(milliseconds=offset_ms)
    monkeypatch.setattr(env.adapter, "_exchange_now", lambda: exchange_now)
    market = env.adapter._market
    book = market.book_snapshot("ETHUSDT").model_copy(
        update={
            "bids": [BookLevel(price="90", qty="10")],
            "exchange_time": exchange_now - timedelta(milliseconds=age_ms),
        }
    )
    market.mark_books_stale()
    market.apply_restored("ETHUSDT", book=book)
    policy = env.policy.model_copy(update={"signal_mode": "scalp_demo"})

    observation = await env.adapter.observe(iteration, policy, stop_requested=False)

    assert observation.status == "waiting"
    assert observation.metadata["exit_reason"] == "stop_boundary_crossed"
    assert not env.exchange.cancellations


async def test_unknown_allocated_exit_is_observed_without_another_submission(execution):
    env, iteration = execution, _iteration()
    await _protected(env, iteration)
    iteration = await _start_exit_observation(env, iteration)
    observation = await env.adapter.observe(iteration, env.policy, stop_requested=True)
    close_id = observation.metadata["exit_intent_ids"][0]
    env.exchange.lose_create_ack = True
    with pytest.raises(SubmissionOutcomeUnknownError):
        await env.runtime.process_queue_once()
    assert (
        await env.queries.order(close_id)
    ).intent.status == InternalOrderStatus.UNKNOWN_SUBMISSION
    for _ in range(2):
        waiting = await env.adapter.observe(iteration, env.policy, stop_requested=False)
        assert waiting.status == "waiting" and waiting.metadata["exit_requested"]
    assert await env.runtime.process_queue_once() == 0
    assert len(env.exchange.submissions) == 3


async def test_rejected_allocated_ordinary_exit_requires_intervention(execution):
    env, iteration = execution, _iteration()
    entry = await _protected(env, iteration)
    iteration = await _start_exit_observation(env, iteration)
    request = await env.adapter.observe(iteration, env.policy, stop_requested=True)
    assert request.metadata["exit_requested"]
    env.reject_plain_exit = True
    assert await env.runtime.process_queue_once() == 1
    await env.runtime.reconcile()
    result = await env.adapter.observe(iteration, env.policy, stop_requested=True)
    assert result.status == "intervention" and result.reason == "allocated_exit_rejected"
    assert (await env.queries.order(entry.intent_id)).trade_cycle.status == TradeCycleStatus.OPEN
    assert await env.runtime.process_queue_once() == 0 and len(env.exchange.submissions) == 3


async def test_rejected_exit_with_missing_order_after_journal_failure_requires_intervention(
    execution, monkeypatch
):
    env, iteration = execution, _iteration()
    await _protected(env, iteration)
    iteration = await _start_exit_observation(env, iteration)
    request = await env.adapter.observe(iteration, env.policy, stop_requested=True)
    close_id = request.metadata["exit_intent_ids"][0]
    close = await env.queries.order(close_id)
    env.reject_plain_exit = True
    original = ExitQueuedTradingJournal.save_exchange_order

    async def fail_rejected_order(journal, order, *, commit=True):
        if (
            order.order_link_id == close.intent.order_link_id
            and order.status == InternalOrderStatus.REJECTED
        ):
            raise RepositoryError(
                "Injected failure after durable REJECTED intent before order mirror"
            )
        await original(journal, order, commit=commit)

    monkeypatch.setattr(ExitQueuedTradingJournal, "save_exchange_order", fail_rejected_order)
    with pytest.raises(RepositoryError):
        await env.runtime.process_queue_once()
    rejected = await env.queries.order(close_id)
    assert rejected.intent.status == InternalOrderStatus.REJECTED and rejected.order is None
    async with env.sessions() as session:
        outbox = await session.get(SubmissionOutboxRecord, close_id)
        assert outbox.state == "STARTED" and outbox.started_at is not None
    for _ in range(2):
        result = await env.adapter.observe(iteration, env.policy, stop_requested=True)
        assert result.status == "intervention" and result.reason == "allocated_exit_rejected"
    assert await env.runtime.process_queue_once() == 0 and len(env.exchange.submissions) == 3


@pytest.mark.parametrize("partial", [False, True], ids=["no-fill", "partial-ioc"])
async def test_canceled_ordinary_exit_with_tradeable_remainder_requires_intervention(
    execution, partial
):
    env, iteration = execution, _iteration()
    await _protected(env, iteration)
    iteration = await _start_exit_observation(env, iteration)
    request = await env.adapter.observe(iteration, env.policy, stop_requested=True)
    assert request.metadata["exit_requested"]
    assert await env.runtime.process_queue_once() == 1
    close_id = request.metadata["exit_intent_ids"][0]
    close = await env.queries.order(close_id)
    if partial:
        await _fill(env, close.intent, qty=".02", price="110", fee=".001", asset="USDT")
    remote = env.exchange.orders[close.intent.order_link_id]
    await env.exchange.cancel(remote.order_id, remote.order_link_id, "ETHUSDT")
    await env.runtime.reconcile()
    result = await env.adapter.observe(iteration, env.policy, stop_requested=True)
    assert result.status == "intervention"
    assert await env.runtime.process_queue_once() == 0 and len(env.exchange.submissions) == 3
