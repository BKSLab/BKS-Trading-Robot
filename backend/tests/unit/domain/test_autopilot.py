"""Domain audit contracts reject invalid environments and ambiguous timestamps."""

from datetime import UTC, datetime, timedelta

import pytest
from pydantic import ValidationError
from src.domain.autopilot import (
    AutopilotControl,
    AutopilotIteration,
    autopilot_configuration_hash,
    configured_hour_trade_plan,
    configured_trade_strategies,
    configured_trade_strategy,
    configured_trade_symbols,
    is_selection_review_update,
    selection_window_index,
    selection_window_tradable,
)
from src.domain.strategies.contracts import STRATEGY_IDS

T0 = datetime(2026, 11, 8, 12, tzinfo=UTC)


def test_new_strategy_picks_need_explicit_opt_in_and_change_the_fingerprint():
    config = {"selection_mode": "llm", "watch_symbols": ["SOLUSDT"]}
    original = autopilot_configuration_hash(config, "")
    assert autopilot_configuration_hash(config | {"all_strategy_demo": False}, "") == original
    assert autopilot_configuration_hash(config | {"all_strategy_demo": True}, "") != original
    for strategy in STRATEGY_IDS:
        config["hour_selection"] = {
            "model_status": "success",
            "picks": [{"symbol": "SOLUSDT", "strategy": strategy}],
        }
        assert not configured_trade_symbols(config)
        enabled = config | {"all_strategy_demo": True}
        assert configured_trade_strategies(enabled, "SOLUSDT") == (strategy,)


def test_four_nonoverlapping_reviews_preserve_history_and_reject_replays():
    def window(index, status):
        return {
            "window_index": index,
            "boundary_at": (T0 + timedelta(minutes=30 * index)).isoformat(),
            "window_status": status,
        }

    def policy(records):
        return {
            "selection_mode": "llm",
            "all_strategy_demo": True,
            "max_run_seconds": 7200,
            "selection_review_seconds": 1800,
            "selection_windows": records,
            "hour_selection": records[-1],
        }

    assert selection_window_index(T0, T0 + timedelta(hours=1)) is None
    records = [window(0, "resolved")]
    for index in range(1, 5):
        boundary = T0 + timedelta(minutes=30 * index)
        previous = policy(records)
        assert selection_window_tradable(previous, T0, boundary - timedelta(microseconds=1))
        assert not selection_window_tradable(previous, T0, boundary)
        pending = policy([*records, window(index, "pending")])
        assert not selection_window_tradable(pending, T0, boundary)
        if index == 4:
            assert not is_selection_review_update(previous, pending)
            break
        assert is_selection_review_update(previous, pending)
        assert not is_selection_review_update(pending, pending)
        resolved = window(index, "resolved")
        wrong = policy([*records, resolved | {"boundary_at": T0.isoformat()}])
        assert not is_selection_review_update(pending, wrong)
        assert not selection_window_tradable(wrong, T0, boundary)
        records.append(resolved)
        assert is_selection_review_update(pending, policy(records))
        assert not is_selection_review_update(previous, policy(records))


def test_hourly_trade_scope_requires_a_successful_frozen_selection():
    choice = {"picks": [{"symbol": "SOLUSDT", "strategy": "rebound"}]}
    configuration = {
        "selection_mode": "llm",
        "watch_symbols": ["BTCUSDT", "ETHUSDT", "SOLUSDT"],
        "hour_selection": {**choice, "model_status": "success"},
    }
    assert configured_trade_symbols(configuration) == ("SOLUSDT",)
    assert configured_trade_strategy(configuration, "SOLUSDT") == "rebound"
    configuration["hour_selection"] = {**choice, "model_status": "provider_error"}
    assert configured_trade_symbols(configuration) == ()
    assert configured_trade_strategy(configuration, "SOLUSDT") is None


@pytest.mark.parametrize(
    "enabled,status,reason,expected",
    [
        (True, "success", "abstain", ("SOLUSDT", "XRPUSDT")),
        (False, "success", "abstain", ()),
        (True, "success", "selected", ()),
        (True, "provider_error", "model_error", ()),
        (True, "invalid_response", "invalid_response", ()),
    ],
)
def test_ranking_only_falls_back_after_a_valid_abstention(enabled, status, reason, expected):
    configuration = {
        "selection_mode": "llm",
        "watch_symbols": ["SOLUSDT", "XRPUSDT", "BTCUSDT"],
        "rank_fallback_on_abstain": enabled,
        "hour_selection": {
            "picks": [],
            "ranking": [
                {"symbol": "SOLUSDT", "strategy": "rebound"},
                {"symbol": "XRPUSDT", "strategy": "impulse"},
                {"symbol": "BTCUSDT", "strategy": "impulse"},
            ],
            "model_status": status,
            "reason": reason,
        },
    }
    assert configured_trade_symbols(configuration) == expected
    source, plan = configured_hour_trade_plan(configuration)
    assert source == ("ranking" if expected else "none")
    assert plan.get("SOLUSDT") == ("rebound" if expected else None)


def test_fallback_is_part_of_the_deployment_fingerprint_only_when_enabled():
    frozen = {"signal_mode": "scalp_demo", "selection_mode": "llm", "watch_symbols": ["BTCUSDT"]}
    original = autopilot_configuration_hash(frozen, "")
    assert (
        autopilot_configuration_hash(frozen | {"rank_fallback_on_abstain": False}, "") == original
    )
    assert autopilot_configuration_hash(frozen | {"rank_fallback_on_abstain": True}, "") != original


def test_both_strategies_only_apply_to_selected_pairs_and_require_a_new_policy():
    frozen = {
        "signal_mode": "scalp_demo",
        "selection_mode": "llm",
        "watch_symbols": ["BTCUSDT", "XRPUSDT"],
        "hour_selection": {
            "model_status": "success",
            "picks": [{"symbol": "XRPUSDT", "strategy": "impulse"}],
        },
    }
    original = autopilot_configuration_hash(frozen, "")
    assert configured_trade_strategies(frozen, "XRPUSDT") == ("impulse",)
    assert autopilot_configuration_hash(frozen | {"hour_strategy_mode": "selected"}, "") == original
    next_hour = frozen | {"hour_strategy_mode": "both"}
    assert configured_trade_strategies(next_hour, "XRPUSDT") == ("impulse", "rebound")
    assert configured_trade_strategies(next_hour, "BTCUSDT") == ()
    assert autopilot_configuration_hash(next_hour, "") != original


def test_archived_hash_preserves_legacy_breakout_and_ranking_defaults():
    frozen = {
        "signal_mode": "scalp_demo",
        "selection_mode": "llm",
        "watch_symbols": ["BTCUSDT", "XRPUSDT"],
        "scalp": {"impulse_volume_multiple": "1.5"},
    }
    original = autopilot_configuration_hash(frozen, "")
    new_scalp = frozen["scalp"] | {"impulse_breakout_bars": 5}
    defaults = frozen | {
        "scalp": new_scalp,
        "rank_by_recent_signals": False,
        "eth_demo_15_enabled": False,
    }
    assert autopilot_configuration_hash(defaults, "") == original
    assert autopilot_configuration_hash(defaults | {"eth_demo_15_enabled": True}, "") != original
    aggressive = defaults | {"scalp": new_scalp | {"impulse_breakout_bars": 3}}
    assert autopilot_configuration_hash(aggressive, "") != original
    assert autopilot_configuration_hash(defaults | {"rank_by_recent_signals": True}, "") != original


def test_running_requires_explicit_entry_enablement_and_identity():
    with pytest.raises(ValidationError):
        AutopilotControl(status="running", enabled=False, run_id="run", started_at=T0)
    with pytest.raises(ValidationError):
        AutopilotControl(status="running", enabled=True)
    with pytest.raises(ValidationError):
        AutopilotControl(status="paused", enabled=True, run_id="run", started_at=T0)


def test_iteration_normalizes_demo_and_symbol_without_authorizing_llm():
    item = AutopilotIteration(
        iteration_id="iteration",
        idempotency_key="slot",
        run_id="run",
        environment="DEMO",
        symbol="ethusdt",
        scheduled_at=T0,
        created_at=T0,
        updated_at=T0,
        decision={"action": "buy", "execution_allowed": False},
    )
    assert item.environment == "demo" and item.symbol == "ETHUSDT"
    assert "execution_allowed" not in item.model_fields
    assert item.decision["execution_allowed"] is False


@pytest.mark.parametrize(
    "changes",
    [
        {"environment": "live"},
        {"environment": "paper"},
        {"scheduled_at": T0.replace(tzinfo=None)},
        {"created_at": T0 + timedelta(seconds=1)},
        {"version": -1},
        {"snapshot_id": 0},
        {"unknown_execution_permission": True},
    ],
)
def test_invalid_iteration_is_rejected(changes):
    values = {
        "iteration_id": "iteration",
        "idempotency_key": "slot",
        "run_id": "run",
        "scheduled_at": T0,
        "created_at": T0,
        "updated_at": T0,
    }
    with pytest.raises(ValidationError):
        AutopilotIteration.model_validate(values | changes)
