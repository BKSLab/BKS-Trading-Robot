"""Two independent numerical instruments share one bounded DEMO coordinator."""

# ruff: noqa: F811 -- reuse PostgreSQL fixtures by name.

from datetime import timedelta

import pytest
from src.domain.autopilot import AutopilotIteration
from src.domain.scalping import ScalpEvaluation
from src.domain.trading.enums import InternalOrderStatus
from src.domain.trading.models import OrderIntent, SpotOrderRequest
from src.exceptions import RiskCheckRejected
from src.infrastructure.persistence.repositories.autopilot import AutopilotRepository
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from src.services.ports.autopilot_execution import AutopilotObservation
from src.services.trading import order_link_id_for
from tests.integration.test_autopilot_coordinator import autopilot_env as autopilot_env
from tests.integration.test_llm_pipeline import llm_env as llm_env
from tests.integration.test_scalp_autopilot import _build


def portfolio(env):
    return _build(
        env,
        symbols=("BTCUSDT", "ETHUSDT"),
        max_positions=2,
        target_notional="10",
        max_completed_cycles=2,
    )


async def test_first_pair_without_signal_does_not_consume_the_only_slot(autopilot_env):
    env = autopilot_env
    service, signals, _ = _build(
        env, symbols=("BTCUSDT", "ETHUSDT"), max_positions=1, max_completed_cycles=2
    )
    original = signals.evaluate.side_effect

    async def evaluate(symbol, policy):
        if symbol == "ETHUSDT":
            return await original(symbol, policy)
        return ScalpEvaluation(
            action="no_trade",
            strategy=None,
            as_of=env.clock[0],
            valid_until=env.clock[0] + timedelta(seconds=10),
            reason_codes=["scalp_no_signal"],
            features={},
            proposed_trade=None,
        )

    signals.evaluate.side_effect = evaluate
    await service.start(actor="admin")
    await service.tick()
    assert {item.symbol: item.status for item in await service.history()} == {
        "BTCUSDT": "skipped",
        "ETHUSDT": "monitoring",
    }
    assert env.execution.creates == 1


async def test_both_pairs_schedule_and_recover_without_duplicate_entries(autopilot_env):
    env = autopilot_env
    service, signals, analysis = portfolio(env)
    run = await service.start(actor="admin")
    await service.tick()
    items = await service.history()
    assert {item.symbol for item in items} == {"BTCUSDT", "ETHUSDT"}
    assert all(item.status == "monitoring" for item in items)
    assert all(item.proposal["symbol"] == item.symbol for item in items)
    assert all(call.args[0] == call.args[1].symbol for call in signals.evaluate.await_args_list)
    await service.tick()
    assert env.execution.creates == 2
    env.execution.observations = [AutopilotObservation("waiting")] * 20
    restarted, _, _ = portfolio(env)
    env.clock[0] += timedelta(seconds=65)
    await restarted.tick()
    assert env.execution.creates == 2
    assert len(await restarted.history()) == 2
    await restarted.command("stop", actor="admin")
    await restarted.tick()
    assert all(stop for _, _, stop in env.execution.observed[-2:])
    assert (await restarted.control()).run_id == run.run_id
    analysis.create.assert_not_awaited()


async def test_one_completed_pair_waits_for_the_other_and_keeps_its_quota_after_restart(
    autopilot_env,
):
    env = autopilot_env
    service, _, _ = portfolio(env)
    await service.start(actor="admin")
    await service.tick()
    await service.tick()
    original = env.execution.observe
    completed = {"BTCUSDT"}

    async def observe(iteration, policy, *, stop_requested):
        result = await original(iteration, policy, stop_requested=stop_requested)
        return AutopilotObservation(
            "completed" if iteration.symbol in completed else "waiting",
            result.cycle_id,
            metadata={"executions_complete": True},
        )

    env.execution.observe = observe
    await service.tick()
    assert (await service.control()).status == "running"
    assert {item.symbol for item in await service.history() if item.status == "completed"} == {
        "BTCUSDT"
    }
    env.clock[0] += timedelta(seconds=65)
    restarted, signals, _ = portfolio(env)
    await restarted.tick()
    assert env.execution.creates == 2
    signals.evaluate.assert_not_awaited()
    completed.add("ETHUSDT")
    await restarted.tick()
    assert (await restarted.control()).status == "completed"
    assert env.execution.pauses[-1] is True


async def only_eth_entry(env):
    service, signals, _ = portfolio(env)
    original = signals.evaluate.side_effect

    async def evaluate(symbol, policy):
        candidate = await original(symbol, policy)
        if symbol == "ETHUSDT":
            return candidate
        return candidate.model_copy(
            update={
                "action": "no_trade",
                "strategy": None,
                "proposed_trade": None,
                "reason_codes": ["scalp_no_signal"],
            }
        )

    signals.evaluate.side_effect = evaluate
    run = await service.start(actor="admin")
    await service.tick()
    assert env.execution.creates == 1
    signals.evaluate.side_effect = original
    return service, run


def exit_supervision(env):
    original = env.execution.observe
    exit_state = {"status": "waiting", "reason": None, "metadata": {}}

    async def observe(iteration, policy, *, stop_requested):
        observation = await original(iteration, policy, stop_requested=stop_requested)
        if iteration.symbol != "ETHUSDT":
            return observation
        if iteration.metadata.get("exit_decided_at") is None:
            return AutopilotObservation(
                "waiting",
                observation.cycle_id,
                metadata={
                    "exit_decided_at": env.clock[0].isoformat(),
                    "exit_reason": "maximum_hold_time",
                },
            )
        return AutopilotObservation(cycle_id=observation.cycle_id, **exit_state)

    env.execution.observe = observe
    return exit_state


async def test_planned_exit_holds_fresh_btc_and_restart_keeps_same_run(autopilot_env):
    env = autopilot_env
    service, run = await only_eth_entry(env)
    exit_state = exit_supervision(env)
    original = env.execution.submit_entry

    async def submit(iteration, *, allow_new):
        if allow_new and iteration.symbol == "BTCUSDT" and exit_state["status"] != "completed":
            raise RiskCheckRejected("UNPROTECTED_POSITION")
        return await original(iteration, allow_new=allow_new)

    env.execution.submit_entry = submit
    env.clock[0] += timedelta(seconds=65)
    await service.tick()
    assert env.execution.creates == 1
    assert (await service.control()).status == "running"
    eth = next(item for item in await service.history() if item.symbol == "ETHUSDT")
    assert eth.metadata["exit_reason"] == "maximum_hold_time" and eth.trade_cycle_id

    restarted, signals, _ = portfolio(env)
    env.clock[0] += timedelta(seconds=5)
    await restarted.tick()
    signals.evaluate.assert_not_awaited()
    assert env.execution.creates == 1
    assert (await restarted.control()).run_id == run.run_id
    assert env.execution.pauses == [False]

    exit_state.update(status="completed", metadata={"executions_complete": True})
    env.clock[0] += timedelta(seconds=5)
    await restarted.tick()
    signals.evaluate.assert_awaited_once()
    assert signals.evaluate.await_args.args[0] == "BTCUSDT"
    assert env.execution.creates == 2
    assert (await restarted.control()).status == "running"


@pytest.mark.parametrize("existing_intent", [False, True])
async def test_planned_exit_only_reads_back_a_submitting_pair(autopilot_env, existing_intent):
    env = autopilot_env
    _, run = await only_eth_entry(env)
    exit_supervision(env)
    restarted, _, _ = portfolio(env)
    now = env.clock[0]
    async with env.sessions() as session:
        candidate, _ = await AutopilotRepository(session, "demo").get_or_create_iteration(
            AutopilotIteration(
                iteration_id="early-btc",
                idempotency_key="early-btc",
                run_id=run.run_id,
                symbol="BTCUSDT",
                scheduled_at=now - timedelta(seconds=5),
                created_at=now,
                updated_at=now,
            )
        )
    candidate = await restarted._signal_iteration(
        candidate, restarted._policy.for_symbol("BTCUSDT")
    )
    original = env.execution.submit_entry
    if existing_intent:
        intent = OrderIntent(
            intent_id="btc-existing-unknown",
            environment="demo",
            order_link_id=order_link_id_for(candidate.idempotency_key),
            request=SpotOrderRequest.model_validate(candidate.proposal),
            status=InternalOrderStatus.UNKNOWN_SUBMISSION,
            created_at=now,
        )
        async with env.sessions() as session:
            await TradingJournalRepository(session).save_intent(intent)
    attempts = []

    async def submit(iteration, *, allow_new):
        attempts.append((iteration.iteration_id, allow_new))
        return await original(iteration, allow_new=allow_new)

    env.execution.submit_entry = submit
    env.clock[0] += timedelta(seconds=1)
    await restarted.tick()

    assert attempts == [("early-btc", False)]
    stored = next(item for item in await restarted.history() if item.iteration_id == "early-btc")
    assert stored.status == ("monitoring" if existing_intent else "submitting")
    assert stored.order_intent_id == (intent.intent_id if existing_intent else None)
    assert stored.decision == candidate.decision
    assert env.execution.creates == 1
    if existing_intent:
        async with env.sessions() as session:
            order = await TradingJournalRepository(session).get_order_journal(intent.order_link_id)
        assert order.intent.status == InternalOrderStatus.UNKNOWN_SUBMISSION


@pytest.mark.parametrize("command", ["pause", "stop"])
async def test_resolved_exit_does_not_resume_operator_command(autopilot_env, command):
    env = autopilot_env
    service, _ = await only_eth_entry(env)
    exit_state = exit_supervision(env)
    await service.tick()
    await service.command(command, actor="admin")
    exit_state.update(status="completed", metadata={"executions_complete": True})
    restarted, signals, _ = portfolio(env)
    await restarted.tick()
    state = await restarted.control()
    assert not state.enabled and state.status == {"pause": "paused", "stop": "stopped"}[command]
    signals.evaluate.assert_not_awaited()
    assert env.execution.pauses == [False, True]


@pytest.mark.parametrize(
    ("status", "reason"),
    [
        ("waiting", "unknown_entry_submission"),
        ("skipped", "entry_terminal_without_fills"),
        ("completed", None),
        ("intervention", "native_stop_unconfirmed"),
    ],
)
async def test_unreconciled_exit_keeps_admission_paused_after_restart(
    autopilot_env, status, reason
):
    env = autopilot_env
    service, _ = await only_eth_entry(env)
    exit_state = exit_supervision(env)
    await service.tick()
    exit_state.update(status=status, reason=reason)
    restarted, signals, _ = portfolio(env)
    await restarted.tick()
    state = await restarted.control()
    assert not state.enabled and state.status == "paused"
    assert state.last_error == (
        reason if status == "intervention" else "planned_exit_reconciliation_unconfirmed"
    )
    if status != "intervention":
        eth = next(item for item in await restarted.history() if item.symbol == "ETHUSDT")
        assert eth.metadata["exit_reconciliation_reason"] == reason
    assert env.execution.pauses == [False, True]
    signals.evaluate.assert_not_awaited()


async def test_unconfirmed_protection_without_a_planned_exit_pauses_both_pairs(autopilot_env):
    env = autopilot_env
    service, _ = await only_eth_entry(env)
    env.execution.observations = [
        AutopilotObservation("intervention", reason="native_stop_unconfirmed")
    ]
    env.clock[0] += timedelta(seconds=5)
    await service.tick()
    state = await service.control()
    assert state.status == "paused" and state.last_error == "native_stop_unconfirmed"
    assert env.execution.creates == 1 and env.execution.pauses == [False, True]
