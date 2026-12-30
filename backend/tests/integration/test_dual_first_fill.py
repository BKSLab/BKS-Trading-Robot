"""First filled entry can receive protection before the coordinator records its cycle link."""

# ruff: noqa: F811 -- reuse real PostgreSQL/runtime fixtures.

from sqlalchemy import select
from src.core.autopilot_settings import AutopilotSettings
from src.db.models.autopilot import AutopilotControlRecord, AutopilotIterationRecord
from src.db.models.manual_exit import ManualExitAllocationRecord
from src.domain.autopilot import AutopilotControl, autopilot_configuration_hash
from src.domain.trading.enums import OrderFilter
from src.services.trading.spot_exit import DemoNativeStopProtection
from tests.integration.test_autopilot_execution import _entry, _iteration
from tests.integration.test_autopilot_execution import execution as execution
from tests.integration.test_demo_manual_exit import demo_exit as demo_exit
from tests.integration.test_demo_runtime_recovery import _NOW
from tests.integration.test_demo_runtime_recovery import demo as demo


async def first_fill(env):
    policy = AutopilotSettings(
        _env_file=None,
        enabled=True,
        symbols=("BTCUSDT", "ETHUSDT"),
        max_positions=2,
        target_notional="10",
        max_completed_cycles=2,
        signal_mode="scalp_demo",
        interval_seconds=5,
        poll_seconds=0.5,
        entry_timeout_seconds=10,
        max_hold_seconds=300,
        max_price_deviation_percent=".05",
    )
    original = _iteration()
    entry = await _entry(env, original)
    iteration = original.model_copy(
        update={
            "status": "monitoring",
            "order_intent_id": entry.intent_id,
            "llm_run_id": None,
            "trade_cycle_id": None,
            "metadata": {
                "source": "scalp_v1",
                "market_source": "bybit_public",
                "signal_id": original.iteration_id,
            },
        }
    )
    config = policy.model_dump(mode="json")
    control = AutopilotControl(
        enabled=True,
        status="running",
        run_id=iteration.run_id,
        started_at=_NOW,
        configuration=config,
        configuration_hash=autopilot_configuration_hash(config, "scalp_v1"),
    )
    async with env.sessions() as session:
        session.add(AutopilotControlRecord(**control.model_dump()))
        session.add(
            AutopilotIterationRecord(
                **iteration.model_dump(exclude={"metadata", "proposal", "decision"}),
                proposal=iteration.proposal,
                decision=iteration.decision,
                audit_metadata=iteration.metadata,
            )
        )
        await session.commit()
    env.adapter._policy = policy
    await env.operations.pause(False, actor="test")
    return policy, entry, iteration


async def test_first_observe_queues_native_stop_without_global_pause_or_cycle_link(execution):
    env = execution
    policy, entry, iteration = await first_fill(env)
    result = await env.adapter.observe(iteration, policy, stop_requested=False)
    assert result.cycle_id == f"tc-{entry.order_link_id}"
    assert result.metadata["protection_state"] == "PENDING_CONFIRMATION"
    assert not (await env.operations.controls()).entries_paused
    async with env.sessions() as session:
        row = await session.get(AutopilotIterationRecord, iteration.iteration_id)
        assert row.trade_cycle_id is None
    assert await env.runtime.process_queue_once() == 1
    assert env.exchange.submissions[-1].order_link_id == DemoNativeStopProtection.link(
        entry.order_link_id
    )
    observed = await env.adapter.observe(iteration, policy, stop_requested=False)
    assert observed.metadata["protection_state"] == "PROTECTED"
    assert await env.runtime.process_queue_once() == 0


async def test_exit_can_be_planned_and_prepared_before_cycle_link_is_saved(execution):
    env = execution
    policy, _, iteration = await first_fill(env)
    planned = await env.adapter.observe(iteration, policy, stop_requested=True)
    assert planned.metadata["exit_reason"] == "pilot_stopped"
    assert await env.runtime.process_queue_once() == 0
    iteration = iteration.model_copy(
        update={"metadata": {**iteration.metadata, **planned.metadata}}
    )
    result = await env.adapter.observe(iteration, policy, stop_requested=True)
    assert result.metadata["exit_requested"] is True
    assert not (await env.operations.controls()).entries_paused
    assert await env.runtime.process_queue_once() == 1
    assert env.exchange.submissions[-1].order_filter == OrderFilter.ORDER
    await env.adapter.observe(iteration, policy, stop_requested=True)
    assert await env.runtime.process_queue_once() == 0
    async with env.sessions() as session:
        assert len(list(await session.scalars(select(ManualExitAllocationRecord)))) == 1
