"""Enabling a DEMO coordinator cannot expand the execution environment."""

from decimal import Decimal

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


@pytest.fixture
def eth_hour(monkeypatch):
    for key, value in {
        "TRADING_MODE": "demo",
        "BYBIT_DEMO_API_KEY": "test-demo-key",
        "BYBIT_DEMO_API_SECRET": "test-demo-secret",
        "TRADING_MANUAL_ORDERS_ENABLED": "true",
        "TRADING_RUNTIME_INTERVAL_SECONDS": "1",
        "AUTOPILOT_ENABLED": "true",
        "AUTOPILOT_ETH_DEMO_15_ENABLED": "true",
        "AUTOPILOT_SIGNAL_MODE": "scalp_demo",
        "AUTOPILOT_SELECTION_MODE": "llm",
        "AUTOPILOT_ALL_STRATEGY_DEMO": "true",
        "AUTOPILOT_SYMBOLS": '["ETHUSDT"]',
        "AUTOPILOT_WATCH_SYMBOLS": '["ETHUSDT"]',
        "AUTOPILOT_SELECTION_REVIEW_SECONDS": "1800",
        "AUTOPILOT_MAX_RUN_SECONDS": "3600",
        "AUTOPILOT_INTERVAL_SECONDS": "1",
        "AUTOPILOT_ENTRY_TIMEOUT_SECONDS": "10",
        "AUTOPILOT_MAX_HOLD_SECONDS": "180",
        "AUTOPILOT_MAX_PRICE_DEVIATION_PERCENT": "0.05",
        "AUTOPILOT_TARGET_NOTIONAL": "15",
        "AUTOPILOT_MAX_ENTRY_NOTIONAL": "15",
        "RISK_MAX_ORDER_NOTIONAL": "10",
        "RISK_MAX_OPEN_POSITIONS": "1",
        "RISK_MAX_DAILY_LOSS": "1",
        "STRATEGIES_ENABLED": "true",
        "STRATEGIES_SELECTOR_ENABLED": "true",
        "STRATEGIES_MARKETS": (
            '{"ETHUSDT":{"active":["orderbook_imbalance"],"observe_legacy":false}}'
        ),
    }.items():
        monkeypatch.setenv(key, value)


def test_verified_risk_cap_is_separate_from_general_order_limit(eth_hour):
    settings = Settings()
    assert settings.verified_eth_demo_entry_max_order_notional == Decimal("15")
    assert settings.risk.risk_max_order_notional == Decimal("10")
    assert settings.risk.risk_max_open_positions == 1
    assert settings.risk.risk_max_daily_loss == Decimal("1")


@pytest.mark.parametrize(
    "key,value",
    [
        ("TRADING_MODE", "paper"),
        ("BYBIT_DEMO_REST_URL", "https://sandbox.invalid"),
        ("RISK_MAX_ORDER_NOTIONAL", "15"),
        ("RISK_MAX_OPEN_POSITIONS", "2"),
        ("RISK_MAX_DAILY_LOSS", "1.01"),
        ("RISK_QUOTE_ASSET", "USD"),
        ("STRATEGIES_MARKETS", "{}"),
        ("STRATEGIES_MARKETS", '{"ETHUSDT":{"active":["orderbook_imbalance"]}}'),
    ],
)
def test_verified_risk_profile_requires_matching_demo_limits_and_strategy(
    eth_hour, monkeypatch, key, value
):
    monkeypatch.setenv(key, value)
    with pytest.raises(ValueError, match="requires"):
        Settings()
