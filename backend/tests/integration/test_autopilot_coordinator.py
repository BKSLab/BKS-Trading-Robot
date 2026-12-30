"""Durable coordinator, six real LLM stages and journaled execution-port recovery."""

# ruff: noqa: F811 -- pytest fixture is intentionally imported for reuse.

import asyncio
from datetime import timedelta
from decimal import Decimal, InvalidOperation
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import NAMESPACE_URL, uuid5

import pytest
import pytest_asyncio
from sqlalchemy import func, select
from src.core.autopilot_settings import AutopilotSettings
from src.db.models import OrderIntentRecord
from src.db.models.autopilot import AutopilotIterationRecord
from src.db.models.llm import LlmRequestKeyRecord, LlmReservationRecord, LlmRunRecord
from src.domain.autopilot import AutopilotIteration
from src.domain.trading.enums import InternalOrderStatus
from src.domain.trading.models import ExchangeOrder, Fill, OrderIntent, SpotOrderRequest
from src.exceptions import DomainValidationError, RepositoryError
from src.exceptions.llm import (
    LlmApiRequestError,
    LlmBudgetError,
    LlmBudgetExceededError,
    LlmInputError,
    LlmUnavailableError,
)
from src.infrastructure.persistence.repositories.autopilot import AutopilotRepository
from src.infrastructure.persistence.repositories.operations import OperationsRepository
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from src.services.autopilot import AutopilotService
from src.services.ports.autopilot import AutopilotConflictError
from src.services.ports.autopilot_execution import AutopilotObservation
from src.services.scalping import ScalpSignalProvider
from src.services.trading import order_link_id_for
from src.services.trading.lifecycle import OrderLifecycleService
from tests.integration.test_llm_pipeline import FakePromptRunner
from tests.integration.test_llm_pipeline import llm_env as llm_env


class JournaledExecution:
    """Only execution is replaced: intent identity and cycle facts use PostgreSQL."""

    environment = "demo"

    def __init__(self, env):
        self.env = env
        self.owner = True
        self.pauses = []
        self.prepared = 0
        self.creates = 0
        self.requests = []
        self.observed = []
        self.lose_receipt = False
        self.observations = [
            AutopilotObservation("waiting", metadata={"protection_state": "PENDING_CONFIRMATION"}),
            AutopilotObservation("waiting", metadata={"protection_state": "PROTECTED"}),
            AutopilotObservation("waiting", metadata={"exit_requested": True}),
            AutopilotObservation(
                "completed",
                reason="bounded_dust_retained",
                metadata={
                    "remaining": "0.0000064",
                    "dust_quote": "0.0144",
                    "executions_complete": True,
                },
            ),
        ]

    async def verify_owner(self):
        return self.owner

    async def prepare_start(self):
        if not self.owner or self.environment != "demo":
            raise DomainValidationError("A verified DEMO owner is required.")
        self.prepared += 1

    async def pause_entries(self, paused):
        self.pauses.append(paused)
        async with self.env.sessions() as session:
            await OperationsRepository(session, "demo").set_autopilot_paused(
                paused, self.env.clock[0]
            )

    async def entry_pause_reason(self):
        async with self.env.sessions() as session:
            return await OperationsRepository(session, "demo").entry_pause_reason()

    async def snapshot_id(self, _symbol, _now):
        return self.env.snapshot.id

    async def entry_request(self, run):
        self.requests.append(run.run_id)
        if run.decision.valid_until <= self.env.clock[0]:
            raise DomainValidationError("The decision expired before admission.")
        proposal = run.decision.proposed_trade
        return SpotOrderRequest(
            symbol=run.symbol,
            side="Buy",
            order_type="Limit",
            qty=proposal.base_quantity,
            price=proposal.entry_price,
        )

    async def submit_entry(self, iteration, *, allow_new):
        link = order_link_id_for(iteration.idempotency_key)
        async with self.env.sessions() as session:
            journal = TradingJournalRepository(session)
            existing = await journal.get_order_journal(link)
            if existing:
                return existing.intent
            if not allow_new:
                return None
            intent = OrderIntent(
                intent_id=str(uuid5(NAMESPACE_URL, "entry:" + iteration.idempotency_key)),
                environment="demo",
                order_link_id=link,
                request=SpotOrderRequest.model_validate(iteration.proposal),
                status=InternalOrderStatus.ACKNOWLEDGED,
                created_at=self.env.clock[0],
            )
            await journal.save_intent(intent)
            self.creates += 1
        if self.lose_receipt:
            self.lose_receipt = False
            raise RepositoryError("Accepted intent receipt was interrupted.")
        return intent

    async def observe(self, iteration, policy, *, stop_requested):
        self.observed.append((iteration.iteration_id, policy, stop_requested))
        link = order_link_id_for(iteration.idempotency_key)
        async with self.env.sessions() as session:
            journal = TradingJournalRepository(session)
            entry = await journal.get_order_journal(link)
            if entry.order is None:
                request, now = entry.intent.request, self.env.clock[0]
                await journal.save_exchange_order(
                    ExchangeOrder(
                        environment="demo",
                        order_id="exchange-" + link,
                        order_link_id=link,
                        symbol=request.symbol,
                        side="Buy",
                        order_type=request.order_type,
                        qty=request.qty,
                        price=request.price,
                        filled_qty=request.qty,
                        status=InternalOrderStatus.FILLED,
                        exchange_status="Filled",
                        created_at=entry.intent.created_at,
                        updated_at=now,
                    )
                )
                await journal.append_fills(
                    [
                        Fill(
                            environment="demo",
                            exec_id="fill-" + link,
                            order_id="exchange-" + link,
                            order_link_id=link,
                            symbol=request.symbol,
                            side="Buy",
                            qty=request.qty,
                            price=request.price,
                            fee="0",
                            fee_asset="USDT",
                            exchange_time=now,
                            observed_at=now,
                        )
                    ]
                )
                await journal.update_intent_status(link, InternalOrderStatus.FILLED)
                await OrderLifecycleService(
                    journal,
                    environment="demo",
                    utc_now=lambda: now,
                ).apply_observation(link)
        observation = (
            self.observations.pop(0) if self.observations else AutopilotObservation("waiting")
        )
        return AutopilotObservation(
            observation.status,
            f"tc-{link}",
            observation.reason,
            observation.metadata,
        )


@pytest_asyncio.fixture
async def autopilot_env(llm_env):
    env = llm_env
    analysis, runner = env.build(environment="demo")

    def output(key, payload):
        value = FakePromptRunner.output(key, payload)
        if key == "decision":
            value["proposed_trade"] = {
                "quote_notional": "8",
                "base_quantity": "0.004",
                "entry_price": "2000",
                "stop_loss": "1980",
                "take_profit": "2040",
            }
        return value

    runner.output = output
    execution = JournaledExecution(env)
    policy = AutopilotSettings(
        _env_file=None, enabled=True, interval_seconds=300, max_run_seconds=7200
    )

    def build(*, configured_policy=None, analysis_hash=None):
        return AutopilotService(
            env.sessions,
            AutopilotRepository,
            execution,
            analysis,
            configured_policy or policy,
            analysis_configuration_hash=analysis_hash or runner.configuration_hash(),
            utc_now=lambda: env.clock[0],
        )

    return SimpleNamespace(
        **vars(env),
        analysis=analysis,
        prompts=runner,
        execution=execution,
        policy=policy,
        build_autopilot=build,
        autopilot=build(),
    )


async def awaiting_llm(env):
    await env.autopilot.start(actor="admin")
    await env.autopilot.tick()  # durable schedule first, no LLM request yet
    await env.autopilot.tick()  # queued six-stage analysis
    iteration = (await env.autopilot.history())[0]
    assert iteration.status == "awaiting_llm"
    assert iteration.llm_run_id
    return iteration


async def submitting(env):
    await awaiting_llm(env)
    assert await env.analysis.run_once("autopilot-test-worker")
    await env.autopilot.tick()
    iteration = (await env.autopilot.history())[0]
    assert iteration.status == "submitting"
    return iteration


async def monitoring(env):
    await submitting(env)
    await env.autopilot.tick()
    iteration = (await env.autopilot.history())[0]
    assert iteration.status == "monitoring"
    return iteration


async def test_full_six_stage_queue_links_intent_and_retains_protection_exit_dust_audit(
    autopilot_env,
):
    env = autopilot_env
    iteration = await monitoring(env)
    run = await env.analysis.get(iteration.llm_run_id)
    assert run.status == "completed"
    assert len(run.stages) == len(env.prompts.calls) == 6
    assert all(stage.status == "completed" for stage in run.stages)
    assert run.execution_allowed is False  # coordinator admission remains a separate boundary
    assert iteration.metadata["source"] == "real_llm"
    assert iteration.metadata["protection_mode"] == "native_sl_app_tp"
    assert env.execution.creates == 1
    for state in ("PENDING_CONFIRMATION", "PROTECTED"):
        await env.autopilot.tick()
        current = (await env.autopilot.history())[0]
        assert current.metadata["protection_state"] == state
    await env.autopilot.tick()
    assert (await env.autopilot.history())[0].metadata["exit_requested"]
    await env.autopilot.tick()
    completed = (await env.autopilot.history())[0]
    assert completed.status == "completed" and completed.trade_cycle_id
    assert completed.reason_codes == ["bounded_dust_retained"]
    assert completed.metadata["executions_complete"]
    assert completed.metadata["remaining"] == "0.0000064"
    control = await env.autopilot.control()
    assert control.status == "completed" and not control.enabled
    assert env.execution.pauses[-1] is True
    assert await env.db.scalar(select(func.count()).select_from(OrderIntentRecord)) == 1
    assert await env.db.scalar(select(func.count()).select_from(LlmReservationRecord)) == 6


async def test_restart_between_analysis_create_and_iteration_link_reuses_exact_run(autopilot_env):
    env = autopilot_env
    await env.autopilot.start(actor="admin")
    await env.autopilot.tick()
    scheduled = (await env.autopilot.history())[0]
    async with env.sessions() as session:
        analyzing = await AutopilotRepository(session).update_iteration(
            scheduled.model_copy(update={"status": "analyzing", "snapshot_id": env.snapshot.id}),
            expected_version=scheduled.version,
            expected_status="scheduled",
        )
    orphan, replay = await env.analysis.create(
        env.snapshot.id,
        "ETHUSDT",
        idempotency_key=analyzing.idempotency_key,
    )
    assert not replay
    restored = env.build_autopilot()
    await restored.tick()
    attached = (await restored.history())[0]
    assert attached.llm_run_id == orphan.run_id and attached.status == "awaiting_llm"
    await restored.tick()
    assert await env.analysis.run_once("restored-worker")
    assert not await env.analysis.run_once("duplicate-worker")
    assert await env.db.scalar(select(func.count()).select_from(LlmRunRecord)) == 1
    assert len(env.prompts.calls) == 6


async def test_content_deduplicated_run_keeps_durable_request_alias_across_input_change(
    autopilot_env,
    monkeypatch,
):
    env = autopilot_env
    observation, replay = await env.analysis.create(env.snapshot.id, "ETHUSDT")
    assert not replay
    await env.autopilot.start(actor="admin")
    await env.autopilot.tick()
    scheduled = (await env.autopilot.history())[0]
    async with env.sessions() as session:
        analyzing = await AutopilotRepository(session).update_iteration(
            scheduled.model_copy(update={"status": "analyzing", "snapshot_id": env.snapshot.id}),
            expected_version=scheduled.version,
            expected_status="scheduled",
        )
    shared, replay = await env.analysis.create(
        env.snapshot.id,
        "ETHUSDT",
        idempotency_key=analyzing.idempotency_key,
    )
    assert replay and shared.run_id == observation.run_id
    request_key = str(uuid5(NAMESPACE_URL, f"bks:llm:demo:{analyzing.idempotency_key}"))
    assert request_key != observation.run_id
    async with env.sessions() as session:
        alias = await session.get(LlmRequestKeyRecord, ("demo", request_key))
        assert alias.run_id == observation.run_id
    # The process dies before linking the run to the iteration. Current
    # portfolio facts now differ; the durable alias must precede rebuilding.
    changed_input = AsyncMock(
        return_value=env.context.model_copy(
            update={
                "environment": "demo",
                "symbol": "ETHUSDT",
                "portfolio": {"verified": True, "revision": "changed-after-crash"},
            }
        )
    )
    monkeypatch.setattr(env.analysis, "_input_builder", changed_input)
    repeated, replay = await env.analysis.create(
        env.snapshot.id,
        "ETHUSDT",
        idempotency_key=analyzing.idempotency_key,
    )
    assert replay and repeated.run_id == observation.run_id
    restored = env.build_autopilot()
    await restored.tick()
    attached = (await restored.history())[0]
    assert attached.status == "awaiting_llm" and attached.llm_run_id == observation.run_id
    changed_input.assert_not_awaited()
    assert await env.db.scalar(select(func.count()).select_from(LlmRunRecord)) == 1
    assert await env.db.scalar(select(func.count()).select_from(LlmRequestKeyRecord)) == 1
    assert await env.db.scalar(select(func.count()).select_from(LlmReservationRecord)) == 0
    assert env.prompts.calls == [] and env.execution.creates == 0


async def test_restart_after_accepted_intent_recovers_monitoring_without_second_create(
    autopilot_env,
):
    env = autopilot_env
    iteration = await submitting(env)
    accepted = await env.execution.submit_entry(iteration, allow_new=True)
    restored = env.build_autopilot()
    await restored.tick()
    recovered = (await restored.history())[0]
    assert recovered.status == "monitoring" and recovered.order_intent_id == accepted.intent_id
    assert recovered.metadata["order_link_id"] == accepted.order_link_id
    assert env.execution.creates == 1
    assert await env.db.scalar(select(func.count()).select_from(OrderIntentRecord)) == 1
    assert len(env.prompts.calls) == 6


@pytest.mark.parametrize("response", ["no_trade", "invalid"])
async def test_no_trade_or_invalid_model_output_never_creates_order(autopilot_env, response):
    env = autopilot_env
    original = env.prompts.output

    def output(key, payload):
        value = original(key, payload)
        if key == "decision":
            if response == "no_trade":
                value.update(action="no_trade", proposed_trade=None)
            else:
                value["action"] = "invalid-provider-action"
        return value

    env.prompts.output = output
    await awaiting_llm(env)
    await env.analysis.run_once("non-trade-worker")
    await env.autopilot.tick()
    result = (await env.autopilot.history())[0]
    assert result.status in {"skipped", "failed"}
    assert result.reason_codes or result.error_code
    assert env.execution.creates == 0 and env.execution.requests == []
    assert await env.db.scalar(select(func.count()).select_from(OrderIntentRecord)) == 0


async def test_expired_completed_proposal_never_creates_order(autopilot_env):
    env = autopilot_env
    expired = await awaiting_llm(env)
    await env.analysis.run_once("expired-proposal-worker")
    env.clock[0] += timedelta(hours=1)
    await env.autopilot.tick()
    failed = next(
        item for item in await env.autopilot.history() if item.iteration_id == expired.iteration_id
    )
    assert failed.status == "failed" and failed.error_code == "DomainValidationError"
    assert env.execution.creates == 0


async def test_pause_continues_monitoring_and_never_resumes_on_cycle_completion(autopilot_env):
    env = autopilot_env
    await monitoring(env)
    paused = await env.autopilot.command("pause", actor="admin")
    env.execution.observations = [AutopilotObservation("completed", reason="owned_cycle_closed")]
    before = list(env.execution.pauses)
    await env.autopilot.tick()
    control = await env.autopilot.control()
    assert control.status == "paused" and not control.enabled and control.run_id == paused.run_id
    assert env.execution.pauses == before and before[-1] is True
    assert len(env.execution.observed) == 1
    assert not env.execution.observed[0][2]


@pytest.mark.parametrize("change", ["stop", "configuration", "disabled"])
async def test_stop_or_configuration_drift_preserves_old_policy_and_monitors(autopilot_env, change):
    env = autopilot_env
    await monitoring(env)
    if change == "stop":
        await env.autopilot.command("stop", actor="admin")
        restored = env.build_autopilot()
    elif change == "configuration":
        restored = env.build_autopilot(
            configured_policy=env.policy.model_copy(
                update={
                    "max_hold_seconds": env.policy.max_hold_seconds + 60,
                }
            )
        )
    else:
        restored = env.build_autopilot(
            configured_policy=env.policy.model_copy(update={"enabled": False})
        )
    await restored.tick()
    control = await restored.control()
    assert not control.enabled and control.status == ("stopped" if change == "stop" else "paused")
    _, frozen_policy, stop_requested = env.execution.observed[-1]
    assert frozen_policy.max_hold_seconds == env.policy.max_hold_seconds
    assert stop_requested == (change == "stop")
    assert len(await restored.history()) == 1
    assert env.execution.pauses[-1] is True


async def test_monitor_intervention_pauses_and_keeps_accepted_iteration_nonterminal(autopilot_env):
    env = autopilot_env
    await monitoring(env)
    env.execution.observations = [
        AutopilotObservation("intervention", reason="native_stop_unconfirmed")
    ]
    await env.autopilot.tick()
    control = await env.autopilot.control()
    assert control.status == "paused" and control.last_error == "native_stop_unconfirmed"
    assert (await env.autopilot.history())[0].status == "monitoring"
    assert env.execution.creates == 1


async def test_lost_accepted_receipt_pauses_then_recovers_existing_intent(autopilot_env):
    env = autopilot_env
    await submitting(env)
    env.execution.lose_receipt = True
    await env.autopilot.tick()
    assert (await env.autopilot.control()).status == "paused"
    assert (await env.autopilot.history())[0].status == "monitoring"
    restored = env.build_autopilot()
    await restored.tick()  # allow_new=False still discovers its already accepted intent
    assert (await restored.history())[0].status == "monitoring"
    assert env.execution.creates == 1


async def test_pause_after_validation_prevents_an_unaccepted_entry(autopilot_env):
    env = autopilot_env
    await submitting(env)
    await env.autopilot.command("pause", actor="admin")
    await env.autopilot.tick()
    result = (await env.autopilot.history())[0]
    assert result.status == "skipped" and result.reason_codes == ["paused_before_admission"]
    assert env.execution.creates == 0
    assert (await env.autopilot.control()).status == "paused"


async def test_owner_loss_stops_admission_until_verified_recovery(autopilot_env):
    env = autopilot_env
    await env.autopilot.start(actor="admin")
    env.execution.owner = False
    await env.autopilot.tick()
    assert await env.autopilot.history() == []
    assert env.prompts.calls == [] and env.execution.creates == 0
    env.execution.owner = True
    await env.autopilot.tick()
    assert len(await env.autopilot.history()) == 1


async def test_run_time_limit_stops_new_work_but_still_observes_accepted_entry(autopilot_env):
    env = autopilot_env
    await monitoring(env)
    env.clock[0] += timedelta(seconds=env.policy.max_run_seconds)
    await env.autopilot.tick()
    control = await env.autopilot.control()
    assert control.status == "stopped" and control.last_error == "pilot_time_limit"
    assert env.execution.observed[-1][2] is True
    assert len(await env.autopilot.history()) == 1


@pytest.mark.parametrize(
    "error",
    [
        LlmInputError(),
        LlmUnavailableError(),
        LlmBudgetError(),
        LlmBudgetExceededError(),
        LlmApiRequestError(),
    ],
    ids=["input", "unavailable", "budget-check", "budget-exceeded", "request"],
)
async def test_llm_admission_errors_are_durable_and_do_not_repeat_the_failed_slot(
    autopilot_env,
    monkeypatch,
    error,
):
    env = autopilot_env
    await env.autopilot.start(actor="admin")
    await env.autopilot.tick()
    scheduled = (await env.autopilot.history())[0]
    rejected = AsyncMock(side_effect=error)
    monkeypatch.setattr(env.analysis, "create", rejected)
    await env.autopilot.tick()
    iteration = (await env.autopilot.history())[0]
    assert iteration.iteration_id == scheduled.iteration_id
    assert iteration.status == "failed" and iteration.error_code == type(error).__name__
    assert iteration.finished_at is not None
    control = await env.build_autopilot().control()  # a fresh reader sees the refusal
    if isinstance(error, LlmUnavailableError | LlmBudgetError):
        assert control.status == "paused" and not control.enabled
        assert control.last_error == error.code
        assert env.execution.pauses[-1] is True
    else:
        assert control.status == "running"  # input/request failure does not grant a new slot
    await env.build_autopilot().tick()
    rejected.assert_awaited_once()
    assert env.execution.creates == 0 and env.prompts.calls == []
    assert await env.db.scalar(select(func.count()).select_from(OrderIntentRecord)) == 0


@pytest.mark.parametrize("accepted_entry", [False, True], ids=["before-admission", "monitoring"])
async def test_loss_of_llm_processing_durably_pauses_without_stopping_monitoring(
    autopilot_env,
    accepted_entry,
):
    env = autopilot_env
    if accepted_entry:
        await monitoring(env)
    else:
        await env.autopilot.start(actor="admin")
    calls_before = list(env.prompts.calls)
    env.analysis.settings.enabled = False
    assert not env.analysis.can_process
    restored = env.build_autopilot()
    await restored.tick()
    control = await restored.control()
    assert control.status == "paused" and control.last_error == "llm_unavailable"
    assert not control.enabled and env.execution.pauses[-1] is True
    if accepted_entry:
        assert len(env.execution.observed) == 1
        assert (await restored.history())[0].status == "monitoring"
        await restored.tick()
        assert len(env.execution.observed) == 2
        assert (await restored.control()).status == "paused"
    else:
        assert await restored.history() == []
        assert env.execution.creates == 0
    assert env.prompts.calls == calls_before


async def test_terminal_llm_budget_refusal_pauses_new_analysis_after_restart(autopilot_env):
    env = autopilot_env
    env.analysis.settings.run_budget = Decimal(2)
    iteration = await awaiting_llm(env)
    assert await env.analysis.run_once("budget-regression-worker")
    run = await env.analysis.get(iteration.llm_run_id)
    assert run.status == "failed" and run.error_code == "llm_budget_exceeded"
    assert env.prompts.calls == ["news_extract", "news_match"]
    await env.autopilot.tick()
    control = await env.autopilot.control()
    assert control.status == "paused" and control.last_error == "llm_budget_exceeded"
    assert env.execution.pauses[-1] is True and env.execution.creates == 0
    env.clock[0] += timedelta(seconds=env.policy.interval_seconds * 2)
    restored = env.build_autopilot()
    await restored.tick()
    assert len(await restored.history()) == 1
    assert await env.db.scalar(select(func.count()).select_from(LlmRunRecord)) == 1
    assert len(env.prompts.calls) == 2


async def test_unexpected_worker_fault_persists_pause_and_keeps_supervision_alive(
    autopilot_env,
    monkeypatch,
):
    env = autopilot_env
    env.autopilot = env.build_autopilot(
        configured_policy=env.policy.model_copy(
            update={
                "poll_seconds": 0.01,
            }
        )
    )
    await monitoring(env)
    original = env.execution.observe
    recovered = asyncio.Event()
    calls = 0

    async def interrupted_observe(*args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise ValueError("unexpected runtime input")
        control = await env.autopilot.control()
        assert control.status == "paused" and control.last_error == "ValueError"
        result = await original(*args, **kwargs)
        recovered.set()
        return result

    monkeypatch.setattr(env.execution, "observe", interrupted_observe)
    env.autopilot.start_worker()
    try:
        await asyncio.wait_for(recovered.wait(), timeout=5)
        assert env.autopilot.supervision_active
        assert (await env.autopilot.history())[0].status == "monitoring"
        assert env.execution.creates == 1 and env.execution.pauses[-1] is True
        assert len(env.prompts.calls) == 6
    finally:
        await env.autopilot.close()


async def _start_two_active_iterations(env, first_symbol, *, submitting_first=False):
    second_symbol = "ETHUSDT" if first_symbol == "BTCUSDT" else "BTCUSDT"
    policy = AutopilotSettings(
        _env_file=None,
        enabled=True,
        signal_mode="scalp_demo",
        symbols=(first_symbol, second_symbol),
        max_positions=2,
        max_completed_cycles=2,
        interval_seconds=5,
        entry_timeout_seconds=10,
        max_hold_seconds=180,
        max_price_deviation_percent=".05",
    )
    env.autopilot = AutopilotService(
        env.sessions,
        AutopilotRepository,
        env.execution,
        env.analysis,
        policy,
        analysis_configuration_hash="test-scalp",
        utc_now=lambda: env.clock[0],
        signals=AsyncMock(spec=ScalpSignalProvider),
    )
    control = await env.autopilot.start(actor="test")
    iterations = []
    for index, symbol in enumerate(policy.trading_symbols):
        submitting = submitting_first and index == 0
        iteration = AutopilotIteration(
            iteration_id=f"iteration-{symbol}",
            idempotency_key=f"entry-{symbol}",
            symbol=symbol,
            run_id=control.run_id,
            status="submitting" if submitting else "monitoring",
            scheduled_at=env.clock[0] + timedelta(seconds=index),
            created_at=env.clock[0],
            updated_at=env.clock[0],
            proposal=SpotOrderRequest(
                symbol=symbol, side="Buy", order_type="Limit", qty=".004", price="2000"
            ).model_dump(mode="json"),
        )
        if not submitting:
            intent = await env.execution.submit_entry(iteration, allow_new=True)
            iteration = iteration.model_copy(update={"order_intent_id": intent.intent_id})
        iterations.append(iteration)
    async with env.sessions() as session:
        session.add_all(
            [
                AutopilotIterationRecord(
                    **iteration.model_dump(exclude={"metadata"}), audit_metadata=iteration.metadata
                )
                for iteration in iterations
            ]
        )
        await session.commit()
        await AutopilotRepository(session, "demo").update_control(
            control.model_copy(update={"next_analysis_at": env.clock[0] + timedelta(seconds=5)}),
            expected_version=control.version,
        )
    return iterations


@pytest.mark.parametrize("first_symbol", ["BTCUSDT", "ETHUSDT"])
@pytest.mark.parametrize("failure", [ValueError, KeyError, InvalidOperation])
async def test_repeated_position_fault_keeps_other_position_supervised(
    autopilot_env, monkeypatch, caplog, first_symbol, failure
):
    env = autopilot_env
    faulty, peer = await _start_two_active_iterations(env, first_symbol)
    original = env.execution.observe
    env.execution.observations = [
        AutopilotObservation("waiting"),
        AutopilotObservation("waiting"),
        AutopilotObservation("completed", reason="owned_cycle_closed"),
    ]
    fail = True

    async def observe(iteration, policy, *, stop_requested):
        if fail and iteration.iteration_id == faulty.iteration_id:
            raise failure("irrelevant and private failure detail")
        control = await env.autopilot.control()
        assert control.status == "paused" and not control.enabled
        return await original(iteration, policy, stop_requested=stop_requested)

    monkeypatch.setattr(env.execution, "observe", observe)
    for _ in range(3):
        await env.autopilot.tick()
    results = {item.symbol: item for item in await env.autopilot.history()}
    assert results[faulty.symbol].status == "monitoring"
    assert results[faulty.symbol].order_intent_id == faulty.order_intent_id
    assert results[faulty.symbol].error_code == failure.__name__
    origin, _, line = results[faulty.symbol].metadata["supervision_fault"]["origin"].rpartition(":")
    assert origin.endswith(".observe") and line.isdigit()
    assert results[peer.symbol].status == "completed"
    assert [item[0] for item in env.execution.observed] == [peer.iteration_id] * 3
    assert env.execution.creates == 2 and env.execution.pauses == [True]
    assert "irrelevant and private failure detail" not in caplog.text

    fail = False
    await env.autopilot.tick()
    recovered = {item.symbol: item for item in await env.autopilot.history()}[faulty.symbol]
    assert recovered.status == "monitoring" and recovered.error_code is None
    assert recovered.metadata["supervision_fault"]["code"] == failure.__name__
    assert (await env.autopilot.control()).status == "paused"


async def test_missing_receipt_readback_fault_does_not_skip_peer_observation(
    autopilot_env, monkeypatch
):
    env = autopilot_env
    faulty, peer = await _start_two_active_iterations(env, "BTCUSDT", submitting_first=True)
    attempts = []

    async def submit(iteration, *, allow_new):
        assert iteration.iteration_id == faulty.iteration_id
        attempts.append(allow_new)
        if allow_new:
            raise ValueError("unreadable submission receipt")
        raise KeyError("unreadable intent lookup")

    monkeypatch.setattr(env.execution, "submit_entry", submit)
    await env.autopilot.tick()
    await env.autopilot.tick()
    results = {item.symbol: item for item in await env.autopilot.history()}
    assert results[faulty.symbol].status == "submitting"
    assert results[faulty.symbol].order_intent_id is None
    assert results[faulty.symbol].metadata["intent_readback_fault"]["code"] == "KeyError"
    assert [item[0] for item in env.execution.observed] == [peer.iteration_id] * 2
    assert attempts == [True, False, False, False]
    assert env.execution.creates == 1 and (await env.autopilot.control()).status == "paused"
    unresolved = results[faulty.symbol]
    changed = unresolved.model_copy(update={"proposal": {**unresolved.proposal, "qty": "1"}})
    async with env.sessions() as session:
        with pytest.raises(AutopilotConflictError, match="no longer admits"):
            await AutopilotRepository(session, "demo").update_iteration(
                changed, expected_version=unresolved.version, expected_status="submitting"
            )


async def test_verified_entry_refusal_keeps_admission_open(autopilot_env, monkeypatch):
    env = autopilot_env
    faulty, peer = await _start_two_active_iterations(env, "BTCUSDT", submitting_first=True)

    async def submit(iteration, *, allow_new):
        assert iteration.iteration_id == faulty.iteration_id
        if allow_new:
            raise DomainValidationError("entry not prepared")
        return None

    monkeypatch.setattr(env.execution, "submit_entry", submit)
    await env.autopilot.tick()
    results = {item.symbol: item for item in await env.autopilot.history()}
    assert results[faulty.symbol].status == "skipped"
    assert results[faulty.symbol].reason_codes == ["DomainValidationError"]
    assert [item[0] for item in env.execution.observed] == [peer.iteration_id]
    assert (await env.autopilot.control()).status == "running"


@pytest.mark.parametrize("intervention", [False, True])
async def test_position_fault_preserves_stop_request_for_peer(
    autopilot_env, monkeypatch, intervention
):
    env = autopilot_env
    faulty, peer = await _start_two_active_iterations(env, "BTCUSDT")
    original = env.execution.observe

    async def observe(iteration, policy, *, stop_requested):
        if iteration.iteration_id == faulty.iteration_id:
            if intervention:
                return AutopilotObservation("intervention", reason="native_stop_unconfirmed")
            raise ValueError("position fault")
        return await original(iteration, policy, stop_requested=stop_requested)

    monkeypatch.setattr(env.execution, "observe", observe)
    await env.autopilot.command("stop", actor="test")
    await env.autopilot.tick()
    assert env.execution.observed[0][0] == peer.iteration_id
    assert env.execution.observed[0][2] is True
    assert (await env.autopilot.control()).status == "stopped"


@pytest.mark.parametrize("fault", ["cancellation", "owner-loss", "storage-loss"])
async def test_shared_faults_stop_following_position_observation(autopilot_env, monkeypatch, fault):
    env = autopilot_env
    faulty, _ = await _start_two_active_iterations(env, "BTCUSDT")
    observations = []

    async def observe(iteration, *_args, **_kwargs):
        observations.append(iteration.iteration_id)
        if fault == "cancellation":
            raise asyncio.CancelledError
        if fault == "owner-loss":
            env.execution.owner = False
        raise ValueError("position fault")

    monkeypatch.setattr(env.execution, "observe", observe)
    if fault == "storage-loss":
        monkeypatch.setattr(
            AutopilotRepository,
            "get_iteration",
            AsyncMock(side_effect=RepositoryError("test storage unavailable")),
        )
    if fault == "cancellation":
        with pytest.raises(asyncio.CancelledError):
            await env.autopilot.tick()
    elif fault == "storage-loss":
        with pytest.raises(RepositoryError):
            await env.autopilot.tick()
    else:
        await env.autopilot.tick()
    assert observations == [faulty.iteration_id]
    assert env.execution.creates == 2
