"""Autopilot is opt-in and cannot broaden first-pilot DEMO limits accidentally."""

from decimal import Decimal

import pytest
from pydantic import ValidationError
from src.core.autopilot_settings import AutopilotSettings


def test_defaults_are_disabled_and_bounded():
    policy = AutopilotSettings(_env_file=None)
    assert policy.enabled is False
    assert policy.eth_demo_15_enabled is False
    assert policy.environment == "demo"
    assert policy.symbol == "ETHUSDT"
    assert policy.target_notional == Decimal("8")
    assert policy.max_entry_notional == Decimal("10")
    assert policy.max_positions == policy.max_completed_cycles == 1
    assert policy.interval_seconds == policy.cooldown_seconds == 300
    assert policy.max_cycle_dust_quote == Decimal("0.10")
    assert policy.max_total_dust_quote == Decimal("0.50")


def test_env_prefix_and_normalization(monkeypatch):
    monkeypatch.setenv("AUTOPILOT_ENABLED", "true")
    monkeypatch.setenv("AUTOPILOT_ENVIRONMENT", "DEMO")
    monkeypatch.setenv("AUTOPILOT_SYMBOL", "ethusdt")
    monkeypatch.setenv("AUTOPILOT_MAX_COMPLETED_CYCLES", "2")
    policy = AutopilotSettings(_env_file=None)
    assert policy.enabled and policy.environment == "demo" and policy.symbol == "ETHUSDT"
    assert policy.max_completed_cycles == 2


@pytest.mark.parametrize("mode", ["scalp_shadow", "scalp_demo"])
def test_short_market_profile_keeps_original_cash_limits(mode):
    policy = AutopilotSettings(
        _env_file=None,
        signal_mode=mode,
        interval_seconds=5,
        poll_seconds=0.5,
        entry_timeout_seconds=10,
        max_hold_seconds=300,
        max_price_deviation_percent="0.05",
    )
    assert policy.target_notional == Decimal("8") and policy.max_positions == 1
    assert policy.scalp.ttl_seconds == 10


def test_fast_mode_cannot_silently_retain_slow_pilot_defaults():
    with pytest.raises(ValueError, match="Scalp profiles require"):
        AutopilotSettings(_env_file=None, signal_mode="scalp_demo")
    with pytest.raises(ValueError, match="at least 30"):
        AutopilotSettings(_env_file=None, signal_mode="llm", interval_seconds=5)


@pytest.mark.parametrize(
    "values",
    [
        {"environment": "live"},
        {"environment": "paper"},
        {"environment": "mainnet"},
        {"environment": "testnet"},
        {"symbol": "SOLUSDT"},
        {"max_positions": 2},
        {"target_notional": "Infinity"},
        {"target_notional": "NaN"},
        {"target_notional": 0},
        {"max_entry_notional": 11},
        {"max_entry_notional": 7},
        {"poll_seconds": float("nan")},
        {"poll_seconds": 0},
        {"interval_seconds": 0},
        {"max_completed_cycles": 0},
        {"max_run_seconds": 0},
        {"entry_timeout_seconds": 0},
        {"max_price_deviation_percent": "Infinity"},
        {"max_price_deviation_percent": "1.01"},
        {"max_cycle_dust_quote": "NaN"},
        {"max_total_dust_quote": -1},
        {"max_total_dust_quote": "0.09"},
    ],
)
def test_policy_rejects_unbounded_or_unsupported_values(values):
    with pytest.raises(ValidationError):
        AutopilotSettings(_env_file=None, **values)


def _portfolio(**changes):
    return AutopilotSettings(
        _env_file=None,
        **{
            "signal_mode": "scalp_demo",
            "symbols": ["btcusdt", "ETHUSDT"],
            "target_notional": "10",
            "max_positions": 2,
            "max_completed_cycles": 2,
            "interval_seconds": 5,
            "poll_seconds": 0.5,
            "entry_timeout_seconds": 10,
            "max_hold_seconds": 300,
            "max_price_deviation_percent": "0.05",
            **changes,
        },
    )


def test_two_pair_cash_policy_is_explicit_and_each_pair_retains_its_own_symbol():
    policy = _portfolio()
    assert policy.trading_symbols == ("BTCUSDT", "ETHUSDT")
    assert policy.cycles_per_symbol == 1 and policy.target_notional == Decimal("10")
    assert policy.for_symbol("BTCUSDT").symbol == "BTCUSDT"
    assert AutopilotSettings(_env_file=None).trading_symbols == ("ETHUSDT",)
    with pytest.raises(ValueError):
        policy.for_symbol("SOLUSDT")


def test_all_strategies_require_bounded_demo_with_model_reviews():
    options = dict(
        all_strategy_demo=True,
        selection_mode="llm",
        selection_review_seconds=1800,
        max_run_seconds=7200,
        watch_symbols=("BTCUSDT", "ETHUSDT"),
    )
    assert _portfolio(**options).all_strategy_demo
    assert _portfolio(**(options | {"max_run_seconds": 3600, "rank_fallback_on_abstain": True}))
    assert not _portfolio().all_strategy_demo
    for override in (
        {"all_strategy_demo": False},
        {"selection_mode": "fixed"},
        {"signal_mode": "scalp_shadow"},
        {"selection_review_seconds": 0},
        {"max_run_seconds": 5400},
        {"hour_strategy_mode": "both"},
    ):
        with pytest.raises(ValidationError):
            _portfolio(**(options | override))


def _eth_hour(**changes):
    return _portfolio(
        **{
            "enabled": True,
            "eth_demo_15_enabled": True,
            "symbols": ["ETHUSDT"],
            "watch_symbols": ["ETHUSDT"],
            "max_positions": 1,
            "all_strategy_demo": True,
            "selection_mode": "llm",
            "selection_review_seconds": 1800,
            "target_notional": "15",
            "max_entry_notional": "15",
            **changes,
        }
    )


def test_opted_in_eth_hour_roundtrips_with_its_explicit_cap(monkeypatch):
    policy = _eth_hour()
    assert policy.target_notional == policy.max_entry_notional == Decimal("15")
    frozen = policy.model_dump(mode="json")
    monkeypatch.setenv("AUTOPILOT_ETH_DEMO_15_ENABLED", "false")
    assert AutopilotSettings.model_validate(frozen).eth_demo_15_enabled is True


@pytest.mark.parametrize(
    "changes",
    [
        {"eth_demo_15_enabled": False},
        {"enabled": False},
        {"max_entry_notional": "15.01"},
        {"target_notional": "14.99"},
        {"symbol": "BTCUSDT"},
        {"symbols": ["BTCUSDT"]},
        {"watch_symbols": ["BTCUSDT", "ETHUSDT"]},
        {"max_positions": 2},
        {"max_run_seconds": 7200},
        {"cooldown_seconds": 29},
        {"selection_review_seconds": 0},
        {"all_strategy_demo": False},
    ],
)
def test_eth_hour_cap_cannot_widen_to_another_policy(changes):
    with pytest.raises(ValidationError):
        _eth_hour(**changes)


@pytest.mark.parametrize(
    "changes",
    [
        {"symbols": ["BTCUSDT", "btcusdt"]},
        {"symbols": ["SOLUSDT", "ETHUSDT"]},
        {"max_completed_cycles": 1},
        {"max_completed_cycles": 3},
        {"max_positions": 3},
        {"symbols": ["BTCUSDT"], "max_positions": 2},
        {"signal_mode": "llm"},
    ],
)
def test_invalid_portfolio_cannot_broaden_cash_or_omit_a_pair(changes):
    with pytest.raises(ValidationError):
        _portfolio(**changes)
