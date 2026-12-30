"""Enabling a DEMO coordinator cannot expand the execution environment."""

import pytest
from src.core.autopilot_settings import AutopilotSettings
from src.core.settings import Settings


def test_single_position_limit_roundtrips_from_a_real_environment_string(monkeypatch):
    monkeypatch.setenv("AUTOPILOT_MAX_POSITIONS", "1")
    assert AutopilotSettings(_env_file=None).max_positions == 1
    monkeypatch.setenv("AUTOPILOT_MAX_POSITIONS", "2")
    with pytest.raises(ValueError):
        AutopilotSettings(_env_file=None)


@pytest.mark.parametrize("mode", ["paper", "testnet", "live"])
def test_autopilot_rejects_execution_outside_demo(monkeypatch, mode):
    monkeypatch.setenv("AUTOPILOT_ENABLED", "true")
    monkeypatch.setenv("TRADING_MODE", mode)
    monkeypatch.setenv("LIVE_TRADING_ACKNOWLEDGED", "true")
    monkeypatch.setenv("LLM_ENABLED", "true")
    monkeypatch.setenv("TRADING_MANUAL_ORDERS_ENABLED", "true")
    monkeypatch.setenv("BYBIT_TESTNET_API_KEY", "test-testnet-key")
    monkeypatch.setenv("BYBIT_TESTNET_API_SECRET", "test-testnet-secret")
    monkeypatch.setenv("BYBIT_LIVE_API_KEY", "test-live-key")
    monkeypatch.setenv("BYBIT_LIVE_API_SECRET", "test-live-secret")
    with pytest.raises(ValueError, match="Autopilot requires"):
        Settings()


def test_autopilot_requires_enabled_llm_and_execution(monkeypatch):
    monkeypatch.setenv("AUTOPILOT_ENABLED", "true")
    monkeypatch.setenv("TRADING_MODE", "demo")
    monkeypatch.setenv("BYBIT_DEMO_API_KEY", "test-demo-key")
    monkeypatch.setenv("BYBIT_DEMO_API_SECRET", "test-demo-secret")
    monkeypatch.setenv("LLM_ENABLED", "false")
    with pytest.raises(ValueError, match="Autopilot requires"):
        Settings()


def test_shadow_profile_requires_demo_execution_but_no_paid_provider(monkeypatch):
    for key, value in {
        "AUTOPILOT_ENABLED": "true",
        "AUTOPILOT_SIGNAL_MODE": "scalp_shadow",
        "AUTOPILOT_INTERVAL_SECONDS": "5",
        "AUTOPILOT_POLL_SECONDS": "0.5",
        "AUTOPILOT_ENTRY_TIMEOUT_SECONDS": "10",
        "AUTOPILOT_MAX_HOLD_SECONDS": "300",
        "AUTOPILOT_MAX_PRICE_DEVIATION_PERCENT": "0.05",
        "TRADING_MODE": "demo",
        "BYBIT_DEMO_API_KEY": "test-demo-key",
        "BYBIT_DEMO_API_SECRET": "test-demo-secret",
        "TRADING_MANUAL_ORDERS_ENABLED": "true",
        "LLM_ENABLED": "false",
        "TRADING_RUNTIME_INTERVAL_SECONDS": "1",
    }.items():
        monkeypatch.setenv(key, value)
    assert Settings().autopilot.signal_mode == "scalp_shadow"
