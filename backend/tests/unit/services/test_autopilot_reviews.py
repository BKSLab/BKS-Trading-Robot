"""Exercise review reservations and stale responses without a provider or execution adapter."""

from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, Mock

import pytest
from src.core.autopilot_settings import AutopilotSettings
from src.domain.autopilot import AutopilotControl, AutopilotIteration, is_selection_review_update
from src.services.autopilot import AutopilotService

START = datetime(2026, 12, 12, 13, 17, tzinfo=UTC)


@pytest.mark.parametrize("outcome", ["normal", "late", "restart", "gap"])
async def test_two_hour_strategy_review(outcome):
    now = START
    policy = AutopilotSettings(
        _env_file=None,
        enabled=True,
        signal_mode="scalp_demo",
        selection_mode="llm",
        all_strategy_demo=True,
        selection_review_seconds=1800,
        max_run_seconds=7200,
        watch_symbols=("ETHUSDT",),
        interval_seconds=5,
        entry_timeout_seconds=10,
        max_hold_seconds=300,
        max_price_deviation_percent="0.05",
    )
    execution = AsyncMock()
    execution.verify_owner.return_value = True
    selector = AsyncMock()

    def pick():
        return {
            "model_status": "success",
            "picks": [{"symbol": "ETHUSDT", "strategy": "pullback"}],
        }

    selector.select.return_value = Mock(model_dump=Mock(side_effect=lambda **_: pick()))
    service = AutopilotService(
        None,
        None,
        execution,
        None,
        policy,
        analysis_configuration_hash="unused",
        utc_now=lambda: now,
        hour_selector=selector,
    )
    first = pick() | {
        "window_index": 0,
        "window_status": "resolved",
        "boundary_at": START.isoformat(),
    }
    state = AutopilotControl(
        enabled=True,
        status="running",
        started_at=START,
        run_id="pilot",
        configuration_hash=service.configuration_hash,
        configuration=service.policy() | {"hour_selection": first, "selection_windows": [first]},
    )

    resolved_pause_states = []

    async def save(previous, *, sync_entry_pause=False, **changes):
        nonlocal state
        assert previous == state
        if "configuration" in changes:
            assert is_selection_review_update(previous.configuration, changes["configuration"])
        state = state.model_copy(update=changes)
        if sync_entry_pause:
            resolved_pause_states.append(not service._entries_allowed(state))
        return state

    service.control = AsyncMock(side_effect=lambda: state)
    service._control = save
    if outcome == "gap":
        now += timedelta(hours=1)
        await service._prepare_selection_review(state)
        assert state.status == "paused" and state.last_error == "selection_window_missed"
        await service._prepare_selection_review(state)
        execution.pause_entries.assert_awaited_once_with(True)
        assert not service._entries_allowed(state)
        assert service._selection_task is None
        return

    for index in (1, 2, 3):
        now = START + timedelta(minutes=index * 30)
        assert not service._entries_allowed(state)
        await service._prepare_selection_review(state)
        task = service._selection_task
        await service._prepare_selection_review(state)
        assert service._selection_task is task
        assert state.configuration["hour_selection"]["window_status"] == "pending"
        if index == 2 and outcome == "late":
            now += timedelta(minutes=30)
            await task
            assert state.configuration["hour_selection"]["window_status"] == "pending"
            await service._prepare_selection_review(state)
            assert state.status == "paused" and state.last_error == "selection_window_missed"
            assert not service._entries_allowed(state)
            execution.pause_entries.assert_awaited_with(True)
            return
        if index == 2 and outcome == "restart":
            await service.close()
            await service._prepare_selection_review(state)
            assert state.configuration["hour_selection"]["reason"] == "review_interrupted"
            assert not service._entries_allowed(state)
            continue
        await task
        assert service._entries_allowed(state)
        assert state.configuration["hour_selection"]["window_index"] == index
        assert len(state.configuration["selection_windows"]) == index + 1
        assert resolved_pause_states[-1] is False
    now += timedelta(minutes=30)
    assert not service._entries_allowed(state)
    assert selector.select.await_count == (2 if outcome == "restart" else 3)


@pytest.mark.parametrize(
    ("strategy", "observed", "reason"),
    [
        ("orderbook_imbalance", "setup-b", "strategy_setup_replaced"),
        ("orderbook_imbalance", None, "strategy_setup_unavailable"),
        ("pullback", "setup-b", "strategy_selection_changed"),
    ],
)
async def test_invalidated_watch_signal_identifies_the_setup_change(
    monkeypatch, strategy, observed, reason
):
    service = AutopilotService(
        None,
        None,
        AsyncMock(),
        None,
        AutopilotSettings(),
        analysis_configuration_hash="unused",
        utc_now=lambda: START,
        strategy_signals=Mock(
            return_value=Mock(evaluation=Mock(setup_id=observed)) if observed else None
        ),
    )
    service._iteration = AsyncMock()
    iteration = Mock(spec=AutopilotIteration)
    iteration.symbol = "ETHUSDT"
    iteration.metadata = {"expected_strategy_setup": "setup-a"}
    policy = Mock(all_strategy_demo=True)
    monkeypatch.setattr("src.services.autopilot.configured_trade_strategy", lambda *_: strategy)
    result = await service._evaluate_watch_signal(iteration, policy, {})
    await service._record_watch_signal(iteration, policy, {}, result)
    saved = service._iteration.await_args.kwargs
    assert saved["reason_codes"] == [reason]
    assert saved["metadata"]["expected_strategy_setup"] == "setup-a"
    assert saved["metadata"].get("observed_strategy_setup") == (
        observed if reason == "strategy_setup_replaced" else None
    )
