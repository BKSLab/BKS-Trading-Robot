"""Separate signal provenance, shadow admission and durable DEMO recovery in PostgreSQL."""

# ruff: noqa: F811 -- imported pytest fixture is intentionally reused by name.

import asyncio
from datetime import timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import func, select, update
from src.core.autopilot_settings import AutopilotSettings
from src.db.models import OrderIntentRecord
from src.db.models.autopilot import AutopilotControlRecord
from src.db.models.llm import LlmRunRecord
from src.domain.autopilot import SCALP_SYMBOLS
from src.domain.scalping import ScalpEvaluation, ScalpProposal
from src.exceptions import RepositoryError
from src.infrastructure.persistence.repositories.autopilot import AutopilotRepository
from src.services.autopilot import AutopilotService
from src.services.ports.autopilot import AutopilotConflictError
from src.services.ports.autopilot_execution import AutopilotObservation
from src.services.scalp_selection import ScalpHourSelection, ScalpSelectionPick
from tests.integration.test_autopilot_coordinator import autopilot_env as autopilot_env
from tests.integration.test_autopilot_coordinator import monitoring
from tests.integration.test_llm_pipeline import llm_env as llm_env


def _build(
    env, *, mode="scalp_demo", analysis_hash="unavailable-llm", hour_selector=None, **options
):
    policy = AutopilotSettings(
        _env_file=None,
        enabled=True,
        signal_mode=mode,
        interval_seconds=5,
        poll_seconds=0.5,
        cooldown_seconds=30,
        entry_timeout_seconds=10,
        max_hold_seconds=300,
        max_price_deviation_percent="0.05",
        **options,
    )

    async def evaluate(symbol, _policy, *, preferred_strategy=None):
        now = env.clock[0]
        return ScalpEvaluation(
            action="buy",
            strategy=preferred_strategy or "impulse",
            as_of=now,
            valid_until=now + timedelta(seconds=10),
            reason_codes=[],
            features={
                "signal_bar_open_time": (
                    now.replace(second=0, microsecond=0) - timedelta(minutes=1)
                ).isoformat(),
                "net_target_bps": Decimal("13"),
            },
            proposed_trade=ScalpProposal(
                quote_notional="8",
                entry_price="2000",
                base_quantity="0.004",
                stop_loss="1997",
                take_profit="2007",
            ),
        )

    signals = SimpleNamespace(evaluate=AsyncMock(side_effect=evaluate))
    analysis = SimpleNamespace(
        can_process=False,
        create=AsyncMock(side_effect=AssertionError("No LLM in scalp mode")),
        get=AsyncMock(side_effect=AssertionError("No fabricated LLM run")),
    )
    service = AutopilotService(
        env.sessions,
        AutopilotRepository,
        env.execution,
        analysis,
        policy,
        analysis_configuration_hash=analysis_hash,
        utc_now=lambda: env.clock[0],
        signals=signals,
        hour_selector=hour_selector,
    )
    return service, signals, analysis


def _hour(
    env,
    picks,
    *,
    mode="scalp_demo",
    fallback=False,
    ranking=None,
    model_status="success",
    strategy_mode="selected",
):
    selector = SimpleNamespace(
        select=AsyncMock(
            return_value=SimpleNamespace(
                model_dump=lambda **_: {
                    "picks": picks,
                    "model_status": model_status,
                    "reason": (
                        "model_error"
                        if model_status != "success"
                        else "selected"
                        if picks
                        else "abstain"
                    ),
                    "ranking": ranking or [],
                }
            )
        )
    )
    service, signals, analysis = _build(
        env,
        mode=mode,
        hour_selector=selector,
        selection_mode="llm",
        rank_fallback_on_abstain=fallback,
        hour_strategy_mode=strategy_mode,
        watch_symbols=SCALP_SYMBOLS,
        symbols=("BTCUSDT", "ETHUSDT"),
        max_positions=2,
        max_completed_cycles=4,
    )
    return service, signals, analysis, selector


@pytest.mark.parametrize("outcome", ["switch", "abstain", "failure", "restart"])
async def test_half_hour_selection_preserves_positions_and_entry_fences(autopilot_env, outcome):
    env = autopilot_env
    env.execution.observations = [AutopilotObservation("waiting") for _ in range(10)]
    release_review = asyncio.Event()
    review_started = asyncio.Event()
    options = dict(
        selection_mode="llm",
        watch_symbols=SCALP_SYMBOLS,
        symbols=("BTCUSDT", "ETHUSDT"),
        max_positions=2,
        max_completed_cycles=4,
    )

    def selection(symbol=None, strategy="impulse"):
        return ScalpHourSelection(
            picks=(ScalpSelectionPick(symbol=symbol, strategy=strategy),) if symbol else (),
            selected_at=env.clock[0],
            reason="selected" if symbol else "abstain",
            model_status="success",
            model_attempted=True,
            ranking=(ScalpSelectionPick(symbol="BTCUSDT", strategy="impulse"),),
        )

    async def select_window(_policy):
        if selector.select.await_count == 1:
            return selection("SOLUSDT")
        review_started.set()
        await release_review.wait()
        if outcome == "failure":
            raise RuntimeError("Injected provider fault")
        return selection("XRPUSDT", "rebound") if outcome == "switch" else selection()

    selector = SimpleNamespace(select=AsyncMock(side_effect=select_window))
    service, _, _ = _build(env, hour_selector=selector, selection_review_seconds=1800, **options)
    try:
        first = await service.start(actor="admin")
        assert first.configuration["selection_windows"][0]["trade_picks"][0]["symbol"] == "SOLUSDT"
        await service.tick()
        first_entry = next(item for item in await service.history() if item.status == "monitoring")
        assert first_entry.symbol == "SOLUSDT" and env.execution.creates == 1
        env.clock[0] = first.started_at + timedelta(minutes=30)
        await service.tick()
        await asyncio.wait_for(review_started.wait(), timeout=2)
        control = await service.control()
        assert control.configuration["hour_selection"]["window_status"] == "pending"
        assert env.execution.pauses[-1] is True
        assert any(row[0] == first_entry.iteration_id for row in env.execution.observed)
        assert env.execution.creates == 1

        if outcome == "restart":
            await service.close()
            service, _, _ = _build(
                env, hour_selector=selector, selection_review_seconds=1800, **options
            )
            await service.tick()
        else:
            release_review.set()
            await asyncio.wait_for(service._selection_task, timeout=2)
        env.clock[0] += timedelta(seconds=5)
        await service.tick()
        control = await service.control()
        windows = control.configuration["selection_windows"]
        assert windows[0] == first.configuration["selection_windows"][0]
        assert len(windows) == 2 and windows[-1]["window_status"] == "resolved"
        assert selector.select.await_count == 2
        assert control.configuration_hash == first.configuration_hash
        if outcome == "switch":
            assert windows[1]["trade_picks"] == [{"symbol": "XRPUSDT", "strategy": "rebound"}]
            entries = {
                item.symbol: item for item in await service.history() if item.status == "monitoring"
            }
            assert set(entries) == {"SOLUSDT", "XRPUSDT"}
            assert entries["XRPUSDT"].metadata["selection_window_index"] == 1
            assert entries["XRPUSDT"].decision["strategy"] == "rebound"
        else:
            assert not windows[1]["trade_picks"] and env.execution.creates == 1
            assert env.execution.pauses[-1] is True

        env.clock[0] = first.started_at + timedelta(hours=1)
        await service.tick()
        control = await service.control()
        assert control.status == "stopped" and control.last_error == "pilot_time_limit"
        assert env.execution.pauses[-1] is True and selector.select.await_count == 2
    finally:
        await service.close()


async def test_hourly_both_strategies_admits_a_rebound_on_the_ranked_pair(autopilot_env):
    env = autopilot_env
    ranking = [{"symbol": "XRPUSDT", "strategy": "impulse"}]
    service, signals, _, _ = _hour(env, [], fallback=True, ranking=ranking, strategy_mode="both")
    evaluate = signals.evaluate.side_effect

    async def rebound(symbol, policy):
        result = await evaluate(symbol, policy)
        if symbol == "XRPUSDT":
            return result.model_copy(update={"strategy": "rebound"})
        return result

    signals.evaluate.side_effect = rebound
    run = await service.start(actor="admin")
    assert run.configuration["hour_selection"]["trade_strategy_mode"] == "both"
    assert run.configuration["hour_selection"]["trade_picks"] == ranking
    await service.tick()
    rows = {item.symbol: item for item in await service.history()}
    assert set(rows) == set(SCALP_SYMBOLS)
    assert rows["XRPUSDT"].status == "monitoring"
    assert rows["XRPUSDT"].decision["strategy"] == "rebound"
    assert env.execution.creates == 1
    assert all(row.proposal is None for pair, row in rows.items() if pair != "XRPUSDT")


async def test_hourly_model_choice_filters_only_admission_and_survives_restart(autopilot_env):
    env = autopilot_env
    picks = [
        {"symbol": "SOLUSDT", "strategy": "impulse"},
        {"symbol": "XRPUSDT", "strategy": "rebound"},
    ]
    service, signals, analysis, selector = _hour(env, picks)
    run = await service.start(actor="admin")
    await service.start(actor="admin")
    selector.select.assert_awaited_once()
    await service.tick()
    rows = {item.symbol: item for item in await service.history()}
    assert set(rows) == set(SCALP_SYMBOLS)
    assert rows["SOLUSDT"].status == "monitoring"
    assert rows["XRPUSDT"].reason_codes == ["hour_strategy_not_selected"]
    assert rows["XRPUSDT"].decision["strategy"] == "impulse"
    assert rows["BTCUSDT"].metadata["observation_only"] is True
    assert all(item.proposal is None for pair, item in rows.items() if pair != "SOLUSDT")
    assert env.execution.creates == 1
    assert signals.evaluate.await_count == 6
    analysis.create.assert_not_awaited()

    restarted, signals, _, fresh_selector = _hour(env, [])
    env.clock[0] += timedelta(seconds=5)
    await restarted.tick()
    fresh_selector.select.assert_not_awaited()
    assert (await restarted.control()).configuration["hour_selection"]["picks"] == picks
    assert (await restarted.control()).run_id == run.run_id
    assert signals.evaluate.await_count == 6
    assert env.execution.creates == 1


@pytest.mark.parametrize(
    "mode,picks",
    [
        ("scalp_demo", []),
        ("scalp_shadow", [{"symbol": "SOLUSDT", "strategy": "impulse"}]),
    ],
)
async def test_hour_without_trade_permission_observes_every_pair(autopilot_env, mode, picks):
    env = autopilot_env
    service, signals, _, selector = _hour(env, picks, mode=mode)
    await service.start(actor="admin")
    await service.tick()
    assert await env.execution.entry_pause_reason() == "autopilot_pause"
    assert env.execution.creates == 0
    assert signals.evaluate.await_count == 6
    selector.select.assert_awaited_once()
    assert all(
        row.status == "skipped"
        and row.metadata["observation_only"] is True
        and row.proposal is None
        for row in await service.history()
    )


@pytest.mark.parametrize(
    "mode,model_status,expected",
    [
        ("scalp_demo", "success", {"SOLUSDT", "XRPUSDT"}),
        ("scalp_demo", "provider_error", set()),
        ("scalp_shadow", "success", set()),
    ],
)
async def test_abstention_ranking_fallback_keeps_the_existing_admission_gate(
    autopilot_env, mode, model_status, expected
):
    ranking = [
        {"symbol": "SOLUSDT", "strategy": "impulse"},
        {"symbol": "XRPUSDT", "strategy": "impulse"},
    ]
    env = autopilot_env
    service, signals, _, selector = _hour(
        env, [], mode=mode, fallback=True, ranking=ranking, model_status=model_status
    )
    run = await service.start(actor="admin")
    selection = run.configuration["hour_selection"]
    assert selection["picks"] == []
    assert selection["trade_picks"] == (ranking if model_status == "success" else [])
    assert selection["trade_source"] == ("ranking" if model_status == "success" else "none")
    assert (await env.execution.entry_pause_reason() is None) == bool(expected)

    await service.tick()
    selector.select.assert_awaited_once()
    assert signals.evaluate.await_count == 6
    assert env.execution.creates == len(expected)
    assert {row.symbol for row in await service.history() if row.order_intent_id} == expected


async def test_failed_optional_replay_capture_does_not_change_the_observation(autopilot_env):
    service, signals, analysis = _build(autopilot_env, mode="scalp_shadow")
    original = signals.evaluate.side_effect

    async def evaluate(symbol, policy):
        return (await original(symbol, policy)).with_replay_inputs(b"fixture inputs")

    def failed_archive(run_id, iteration_id, policy_hash, inputs, decision):
        assert run_id == run.run_id and policy_hash and inputs == b"fixture inputs"
        assert decision["action"] == "buy" and iteration_id
        return {"replayable": False, "reason": "capture_storage_unavailable"}

    signals.evaluate.side_effect = evaluate
    service._replay_writer = failed_archive
    run = await service.start(actor="admin")
    await service.tick()
    observation = (await service.history())[0]
    assert observation.metadata["replay"] == {
        "replayable": False,
        "reason": "capture_storage_unavailable",
    }
    assert observation.action == "buy" and observation.status == "skipped"
    assert observation.reason_codes == ["shadow_signal_observed"]
    assert autopilot_env.execution.creates == 0
    analysis.create.assert_not_awaited()


async def test_shadow_records_buy_without_llm_or_intent_and_deduplicates_after_restart(
    autopilot_env,
):
    env = autopilot_env
    service, signals, analysis = _build(env, mode="scalp_shadow")
    await service.start(actor="admin")
    assert await env.execution.entry_pause_reason() == "autopilot_pause"
    await service.tick()
    observed = (await service.history())[0]
    assert observed.status == "skipped" and observed.action == "buy"
    assert observed.reason_codes == ["shadow_signal_observed"]
    assert observed.llm_run_id is None and observed.snapshot_id is None
    assert observed.order_intent_id is None and observed.proposal is None
    assert observed.metadata["signal_id"] == observed.iteration_id
    analysis.create.assert_not_awaited()
    async with env.sessions() as session:
        assert await session.scalar(select(func.count()).select_from(OrderIntentRecord)) == 0
        assert await session.scalar(select(func.count()).select_from(LlmRunRecord)) == 0
    env.clock[0] += timedelta(seconds=5)
    restarted, _, _ = _build(env, mode="scalp_shadow")
    await restarted.tick()
    assert "signal_already_observed" in (await restarted.history())[0].reason_codes
    assert env.execution.creates == 0
    signals.evaluate.assert_awaited_once()


async def test_scalp_intent_receipt_loss_recovers_original_signal_without_repeat_create(
    autopilot_env,
):
    env = autopilot_env
    service, _, analysis = _build(env)
    await service.start(actor="admin")
    env.execution.lose_receipt = True
    with pytest.raises(RepositoryError):
        await service.tick()
    original = (await service.history())[0]
    assert original.status == "submitting" and original.llm_run_id is None
    assert original.proposal["time_in_force"] == "IOC"
    assert original.proposal["admission_guard"]["source"] == "scalp_v1"
    assert original.proposal["admission_guard"]["signal_id"] == original.iteration_id
    assert env.execution.creates == 1
    env.clock[0] += timedelta(seconds=20)  # recovery reads accepted work even after signal expiry
    restarted, _, _ = _build(env)
    await restarted.tick()
    recovered = (await restarted.history())[0]
    assert recovered.status == "monitoring"
    assert recovered.order_intent_id is not None
    assert recovered.decision == original.decision
    assert recovered.proposal == original.proposal
    assert env.execution.creates == 1
    analysis.create.assert_not_awaited()


async def test_pause_during_signal_evaluation_cannot_commit_submission(autopilot_env):
    env = autopilot_env
    service, signals, _ = _build(env)
    await service.start(actor="admin")
    evaluate = signals.evaluate.side_effect

    async def pause_then_evaluate(symbol, policy):
        current = await service.control()
        await service._control(current, enabled=False, status="paused")
        await env.execution.pause_entries(True)
        return await evaluate(symbol, policy)

    signals.evaluate.side_effect = pause_then_evaluate
    with pytest.raises(AutopilotConflictError):
        await service.tick()
    assert env.execution.creates == 0
    await service.tick()
    assert (await service.history())[0].reason_codes == ["entries_paused"]


async def test_signal_and_order_boundaries_remain_immutable_during_supervision(autopilot_env):
    env = autopilot_env
    service, _, _ = _build(env)
    await service.start(actor="admin")
    await service.tick()
    original = (await service.history())[0]
    assert original.status == "monitoring"
    for field, value in [
        ("action", "no_trade"),
        ("decision", {**original.decision, "valid_until": "2099-01-01T00:00:00Z"}),
        ("proposal", {**original.proposal, "qty": "0.005"}),
        ("metadata", {**original.metadata, "source": "real_llm"}),
    ]:
        async with env.sessions() as session:
            with pytest.raises(AutopilotConflictError):
                await AutopilotRepository(session).update_iteration(
                    original.model_copy(update={field: value}),
                    expected_version=original.version,
                )
    assert (await service.history())[0] == original


async def test_changed_policy_pauses_entries_but_supervises_with_original_scalp_limits(
    autopilot_env,
):
    env = autopilot_env
    service, _, _ = _build(env)
    await service.start(actor="admin")
    await service.tick()
    replacement, _, _ = _build(env, max_run_seconds=7200)
    await replacement.tick()
    control = await replacement.control()
    assert not control.enabled and control.status == "paused"
    assert control.last_error == "configuration_changed"
    assert env.execution.observed[-1][1].max_hold_seconds == 300
    assert env.execution.creates == 1


async def test_llm_configuration_does_not_change_market_signal_identity(autopilot_env):
    first, _, _ = _build(autopilot_env, analysis_hash="llm-a")
    second, _, _ = _build(autopilot_env, analysis_hash="llm-b")
    assert first.configuration_hash == second.configuration_hash


async def test_shadow_stops_at_its_original_deadline_without_orders(autopilot_env):
    env = autopilot_env
    service, _, _ = _build(env, mode="scalp_shadow", max_run_seconds=60)
    await service.start(actor="admin")
    await service.tick()
    env.clock[0] += timedelta(seconds=60)
    await service.tick()
    control = await service.control()
    assert control.status == "stopped" and not control.enabled
    assert control.last_error == "pilot_time_limit"
    assert env.execution.creates == 0


async def test_new_process_mode_cannot_reinterpret_legacy_position_policy(
    autopilot_env, monkeypatch
):
    env = autopilot_env
    await monitoring(env)
    original = await env.autopilot.control()
    legacy = {
        key: value
        for key, value in original.configuration.items()
        if key not in {"signal_mode", "scalp"}
    }
    async with env.sessions() as session:
        await session.execute(
            update(AutopilotControlRecord)
            .where(
                AutopilotControlRecord.environment == "demo",
            )
            .values(configuration=legacy)
        )
        await session.commit()
    monkeypatch.setenv("AUTOPILOT_SIGNAL_MODE", "scalp_shadow")
    replacement, _, _ = _build(env, mode="scalp_shadow")
    await replacement.tick()
    assert (await replacement.control()).status == "paused"
    assert env.execution.observed[-1][1].signal_mode == "llm"
    assert env.execution.observed[-1][1].max_hold_seconds == 1800
    assert env.execution.creates == 1
