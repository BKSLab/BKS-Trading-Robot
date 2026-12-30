"""DEMO strategy sizing, guard provenance and selection checks without external I/O."""

from contextlib import nullcontext
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from unittest.mock import AsyncMock

import pytest
from src.core.autopilot_settings import AutopilotSettings
from src.core.strategy_settings import StrategyResearchSettings, strategy_configuration_hash
from src.domain.autopilot import AutopilotIteration
from src.domain.market.models import Instrument, InstrumentStatus
from src.domain.strategies.contracts import (
    STRATEGY_IDS,
    StrategyContext,
    StrategyEvaluation,
    StrategyStatus,
)
from src.domain.trading.enums import OrderSide, OrderType, TimeInForce
from src.services.autopilot import AutopilotService
from src.services.demo_strategy_execution import JournaledStrategySignal, strategy_entry_request

NOW = datetime(2026, 12, 11, 12, tzinfo=UTC)


@pytest.fixture
def setup():
    research = StrategyResearchSettings(
        _env_file=None,
        enabled=True,
        max_book_age_ms=1200,
        min_net_bps=12,
        slippage_bps_per_side=2,
        markets={"ETHUSDT": {"max_spread_bps": "1.5"}},
        candle={"trade_window_seconds": 19},
    )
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
    digest = strategy_configuration_hash(research, policy.scalp, policy.target_notional)
    instrument = Instrument(
        symbol=policy.symbol,
        base_coin="ETH",
        quote_coin="USDT",
        tick_size="0.05",
        base_precision=3,
        quote_precision=2,
        min_order_qty="0.001",
        min_order_amt="5",
        status=InstrumentStatus.TRADING,
    )
    signal = JournaledStrategySignal(
        context=StrategyContext(
            symbol=policy.symbol, as_of=NOW, instrument=instrument, tick_size=instrument.tick_size
        ),
        evaluation=StrategyEvaluation(
            strategy_id="pullback",
            symbol=policy.symbol,
            evaluated_at=NOW,
            status=StrategyStatus.READY,
            setup_id="setup-1",
            proposed_entry="100.011",
            proposed_stop="99.963",
            proposed_target="101.029",
            expires_at=NOW + timedelta(seconds=2),
        ),
        signal_at=NOW - timedelta(milliseconds=100),
        config_hash=digest,
        replay={"snapshot_id": "frame-1"},
    )
    return signal, policy.model_copy(update={"strategy_config_hash": digest}), research


@pytest.mark.parametrize("strategy", STRATEGY_IDS)
def test_rounded_ioc_retains_strict_guard_and_original_flow_cutoff(setup, strategy):
    signal, policy, research = setup
    raw = signal.evaluation.model_copy(update={"strategy_id": strategy})
    proposal, request = strategy_entry_request(
        "iteration",
        replace(signal, evaluation=raw),
        policy,
        research,
        NOW + timedelta(milliseconds=90),
    )
    assert request.side is OrderSide.BUY
    assert request.order_type is OrderType.LIMIT
    assert request.time_in_force is TimeInForce.IOC
    assert proposal.entry_price == request.price == Decimal("100.05")
    assert proposal.stop_loss == Decimal("99.95")
    assert proposal.take_profit == Decimal("101.00")
    assert proposal.base_quantity == request.qty == Decimal("0.079")
    assert proposal.quote_notional == request.price * request.qty <= policy.target_notional
    guard = request.admission_guard
    assert guard.source == "scalp_v1" and guard.signal_id == "iteration"
    assert guard.valid_until == raw.expires_at
    book = strategy == "orderbook_imbalance"
    assert guard.flow_window_start == NOW - timedelta(seconds=5 if book else 19)
    assert guard.max_market_age_seconds == (0.5 if book else 1.2)
    assert guard.max_spread_bps == Decimal("1.5")
    assert guard.min_net_target_bps == 12 and guard.exit_slippage_bps == 2


@pytest.mark.parametrize(
    "entry,expected_quantity", [("3000.00", "0.00500"), ("3000.01", "0.00499")]
)
def test_eth_demo_15_rounds_down_to_largest_quantity_inside_cap(setup, entry, expected_quantity):
    signal, policy, research = setup
    policy = AutopilotSettings.model_validate(
        policy.model_dump(mode="json")
        | {
            "eth_demo_15_enabled": True,
            "max_run_seconds": 3600,
            "target_notional": "15",
            "max_entry_notional": "15",
        }
    )
    instrument = signal.context.instrument.model_copy(
        update={"tick_size": Decimal("0.01"), "base_precision": 5}
    )
    signal = replace(
        signal,
        context=signal.context.model_copy(
            update={"instrument": instrument, "tick_size": instrument.tick_size}
        ),
        evaluation=signal.evaluation.model_copy(
            update={
                "strategy_id": "orderbook_imbalance",
                "proposed_entry": Decimal(entry),
                "proposed_stop": Decimal("2999.00"),
                "proposed_target": Decimal("3010.00"),
            }
        ),
    )
    proposal, request = strategy_entry_request("iteration", signal, policy, research, NOW)
    assert request.qty == Decimal(expected_quantity)
    assert proposal.quote_notional == request.qty * request.price <= Decimal("15")
    assert (request.qty + Decimal("0.00001")) * request.price > Decimal("15")


@pytest.mark.parametrize(
    "changes,expected",
    [
        ({"max_order_qty": Decimal("0.0619")}, Decimal("0.061")),
        ({"max_order_amt": Decimal("6")}, Decimal("0.059")),
        ({"min_order_qty": Decimal("0.08")}, "strategy_order_below_minimum"),
        ({"min_order_amt": Decimal("8")}, "strategy_order_below_minimum"),
        ({"tick_size": Decimal("0.1")}, "strategy_instrument_unverified"),
        ({"status": InstrumentStatus.CLOSED}, "strategy_instrument_unverified"),
    ],
)
def test_instrument_limits_applied_before_and_after_quantization(setup, changes, expected):
    signal, policy, research = setup
    instrument = signal.context.instrument.model_copy(update=changes)
    context = signal.context.model_copy(update={"instrument": instrument})
    result = strategy_entry_request(
        "iteration", replace(signal, context=context), policy, research, NOW
    )
    if isinstance(expected, str):
        assert result == expected
    else:
        assert result[1].qty == expected


def test_expiry_flag_hash_and_rounded_geometry_are_mandatory(setup):
    signal, policy, research = setup
    for candidate, frozen, now in (
        (signal, policy, signal.evaluation.expires_at),
        (signal, policy, NOW - timedelta(microseconds=1)),
        (signal, policy.model_copy(update={"all_strategy_demo": False}), NOW),
        (replace(signal, config_hash="f" * 64), policy, NOW),
        (signal, policy.model_copy(update={"strategy_config_hash": None}), NOW),
    ):
        assert (
            strategy_entry_request("iteration", candidate, frozen, research, now)
            == "strategy_signal_ineligible_or_expired"
        )
    collapsed = signal.evaluation.model_copy(update={"proposed_target": Decimal("100.059")})
    assert (
        strategy_entry_request(
            "iteration", replace(signal, evaluation=collapsed), policy, research, NOW
        )
        == "strategy_invalid_rounded_geometry"
    )


@pytest.mark.parametrize(
    "reason",
    [
        None,
        "strategy_signal_before_selection",
        "signal_already_observed",
        "hour_strategy_not_selected",
    ],
)
async def test_selection_and_duplicate_checks_preserve_signal_audit(setup, reason):
    signal, policy, research = setup
    repository = AsyncMock()
    repository.has_strategy_setup.return_value = reason == "signal_already_observed"
    service = AutopilotService(
        nullcontext,
        lambda *_: repository,
        None,
        None,
        policy,
        analysis_configuration_hash="unused",
        utc_now=lambda: NOW,
        strategy_policy=research,
    )
    service._iteration = AsyncMock(
        side_effect=lambda item, **fields: item.model_copy(update=fields)
    )
    iteration = AutopilotIteration(
        iteration_id="iteration",
        idempotency_key="key",
        run_id="run",
        scheduled_at=NOW,
        created_at=NOW,
        updated_at=NOW,
        metadata={"selection_window_index": 2},
    )
    config = policy.model_dump(mode="json")
    activated = NOW if reason == "strategy_signal_before_selection" else signal.signal_at
    boundary = NOW - timedelta(minutes=30) + timedelta(seconds=1)
    strategy = "microtrend" if reason == "hour_strategy_not_selected" else "pullback"
    config["hour_selection"] = {
        "model_status": "success",
        "boundary_at": boundary.isoformat(),
        "activated_at": activated.isoformat(),
        "picks": [{"symbol": policy.symbol, "strategy": strategy}],
    }
    recorded = await service._record_watch_signal(iteration, policy, config, signal)
    assert recorded.metadata["selection_window_index"] == 2
    assert recorded.metadata["strategy_evaluation"] == signal.evaluation.model_dump(mode="json")
    assert recorded.metadata["strategy_setup_id"] == signal.evaluation.setup_id
    assert recorded.metadata["strategy_signal_at"] == signal.signal_at.isoformat()
    assert recorded.metadata["replay"] == signal.replay
    if reason:
        assert recorded.status == "skipped" and recorded.proposal is None
        assert recorded.reason_codes == [reason]
    else:
        assert recorded.status == "submitting"
        guard = recorded.proposal["admission_guard"]
        assert guard["signal_id"] == iteration.iteration_id
        deadline = boundary + timedelta(minutes=30)
        assert (
            datetime.fromisoformat(guard["valid_until"]) == deadline < signal.evaluation.expires_at
        )
        assert datetime.fromisoformat(recorded.decision["valid_until"]) == deadline
        assert (
            strategy_entry_request(
                iteration.iteration_id, signal, policy, research, deadline, window_end=deadline
            )
            == "strategy_signal_ineligible_or_expired"
        )
    if reason in (None, "signal_already_observed"):
        repository.has_strategy_setup.assert_awaited_once_with(policy.symbol, "pullback", "setup-1")
    else:
        repository.has_strategy_setup.assert_not_awaited()
