import asyncio
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from unittest.mock import AsyncMock, MagicMock, Mock

import pytest
from src.core.autopilot_settings import AutopilotSettings
from src.core.strategy_settings import StrategyResearchSettings
from src.domain.autopilot import AutopilotControl, AutopilotIteration
from src.exceptions import DomainValidationError
from src.services.autopilot import AutopilotService
from src.services.demo_strategy_execution import StrategySignalWake
from src.services.demo_strategy_selector import DemoStrategyWindowSelector

NOW = datetime(2030, 5, 1, 12, 0, tzinfo=UTC)


def _service(*, selector=None):
    policy = AutopilotSettings(
        _env_file=None,
        enabled=True,
        all_strategy_demo=True,
        max_run_seconds=7200,
        selection_review_seconds=1800,
        signal_mode="scalp_demo",
        selection_mode="llm",
        symbols=("BTCUSDT", "ETHUSDT"),
        watch_symbols=("BTCUSDT", "ETHUSDT"),
        max_positions=2,
        max_completed_cycles=100,
        interval_seconds=1,
        poll_seconds=0.5,
        entry_timeout_seconds=10,
        max_hold_seconds=180,
        max_price_deviation_percent=Decimal("0.05"),
    )
    repository = Mock(
        last_completed_at=AsyncMock(return_value=None),
        count_completed_since=AsyncMock(return_value=0),
    )
    execution = Mock(
        environment="demo",
        prepare_start=AsyncMock(),
        entry_pause_reason=AsyncMock(return_value=None),
    )
    coordinator = AutopilotService(
        MagicMock(),
        Mock(return_value=repository),
        execution,
        Mock(),
        policy,
        analysis_configuration_hash="unused",
        utc_now=lambda: NOW,
        signals=Mock(),
        hour_selector=selector,
        strategy_signals=Mock(),
        strategy_policy=StrategyResearchSettings(_env_file=None),
    )
    return coordinator, policy, execution


@pytest.mark.asyncio
async def test_selector_with_no_market_inputs_leaves_the_previous_run_untouched():
    choose, reserve = AsyncMock(), AsyncMock()
    selector = DemoStrategyWindowSelector(
        StrategyResearchSettings(_env_file=None, enabled=True, selector_enabled=True),
        lambda: ({}, {}),
        choose,
        reserve,
        model="deepseek/test",
        max_input_bytes=65536,
        utc_now=lambda: NOW,
    )
    coordinator, _, execution = _service(selector=selector)
    coordinator.control = AsyncMock(
        return_value=AutopilotControl(status="stopped", run_id="previous")
    )
    assert coordinator.selector_ready is False
    with pytest.raises(DomainValidationError, match="fresh eligible pair"):
        await coordinator.start(actor="test")
    execution.prepare_start.assert_not_awaited()
    choose.assert_not_awaited()
    reserve.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("busy, expected", [((), 1), (("SOLUSDT",), 0)])
async def test_last_cycle_slot_is_reserved_across_a_change_of_selected_pairs(busy, expected):
    coordinator, policy, _ = _service()
    control = AutopilotControl(
        enabled=True,
        status="running",
        run_id="fourth-window",
        max_completed_cycles=100,
        started_at=NOW - timedelta(minutes=95),
    )
    coordinator._control = AsyncMock(return_value=control)
    coordinator._schedule = AsyncMock(return_value=Mock(status="skipped"))
    pending = [
        AutopilotIteration(
            iteration_id="owned",
            idempotency_key="owned",
            run_id=control.run_id,
            symbol=symbol,
            status="monitoring",
            order_intent_id="entry",
            scheduled_at=NOW,
            created_at=NOW,
            updated_at=NOW,
        )
        for symbol in busy
    ]
    await coordinator._watch_hour(control, policy, ("BTCUSDT", "ETHUSDT"), pending, completed=99)
    assert coordinator._schedule.await_count == expected


@pytest.mark.asyncio
async def test_only_a_committed_selected_l2_signal_wakes_the_coordinator():
    coordinator, policy, _ = _service()
    coordinator._policy = policy.model_copy(update={"poll_seconds": 2})
    coordinator._l2_pairs = {"ETHUSDT"}
    calls = asyncio.Queue()

    async def tick(*, wake_symbols):
        calls.put_nowait(wake_symbols)

    coordinator.tick = tick
    coordinator.start_worker()
    try:
        assert await asyncio.wait_for(calls.get(), timeout=0.5) == set()
        assert not coordinator.signal_committed("BTCUSDT", "orderbook_imbalance")
        assert not coordinator.signal_committed("ETHUSDT", "microtrend")
        assert not coordinator._signal_wake.is_set()
        assert coordinator.signal_committed("ETHUSDT", "orderbook_imbalance")
        assert await asyncio.wait_for(calls.get(), timeout=0.5) == {"ETHUSDT"}
    finally:
        await coordinator.close()


@pytest.mark.asyncio
async def test_l2_event_schedules_selected_setup_before_the_next_poll():
    coordinator, policy, _ = _service()
    start = NOW - timedelta(seconds=1)
    window = {
        "window_index": 0,
        "window_status": "resolved",
        "model_status": "success",
        "boundary_at": start.isoformat(),
        "activated_at": start.isoformat(),
        "picks": [{"symbol": "ETHUSDT", "strategy": "orderbook_imbalance"}],
    }
    control = AutopilotControl(
        enabled=True,
        status="running",
        run_id="first-window",
        started_at=start,
        max_completed_cycles=100,
        next_analysis_at=NOW + timedelta(seconds=1),
        configuration=coordinator.policy()
        | {"hour_selection": window, "selection_windows": [window]},
    )
    signal = Mock()
    coordinator._strategy_signals = Mock(return_value=signal)
    coordinator._l2_pairs = {"ETHUSDT"}
    coordinator._schedule = AsyncMock(return_value=Mock(status="skipped"))
    coordinator._control = AsyncMock()
    wake = StrategySignalWake(NOW, 123)
    await coordinator._watch_hour(
        control,
        policy,
        ("ETHUSDT",),
        [],
        0,
        wake_symbols={"ETHUSDT"},
        signal_wakes={"ETHUSDT": wake},
    )
    coordinator._strategy_signals.assert_called_once_with(
        "ETHUSDT", "orderbook_imbalance", wake=wake
    )
    assert coordinator._schedule.await_args.args[1] == "ETHUSDT"
    assert coordinator._schedule.await_args.kwargs["signal"] is signal
    assert coordinator._schedule.await_args.kwargs["review_window"] == 0
    coordinator._control.assert_not_awaited()
