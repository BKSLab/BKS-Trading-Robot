"""Unit tests for settings validation (no database required)."""

import pytest
from pydantic import ValidationError
from src.core.settings import (
    DEMO_ENVIRONMENT,
    MAINNET_ENVIRONMENT,
    TESTNET_ENVIRONMENT,
    BybitSettings,
    TradingMode,
)


@pytest.fixture(autouse=True)
def isolate_bybit_configuration(monkeypatch):
    """Local owner credentials must never satisfy missing-key unit scenarios."""
    monkeypatch.setitem(BybitSettings.model_config, "env_file", None)
    for field in BybitSettings.model_fields:
        monkeypatch.delenv(field.upper(), raising=False)


def test_default_mode_is_paper_without_keys() -> None:
    settings = BybitSettings()

    assert settings.trading_mode == TradingMode.PAPER
    assert settings.live_trading_acknowledged is False


def test_paper_resolves_to_mainnet_public_endpoints() -> None:
    assert BybitSettings().environment == MAINNET_ENVIRONMENT


def test_testnet_resolves_to_testnet_endpoints() -> None:
    settings = BybitSettings(
        trading_mode=TradingMode.TESTNET,
        bybit_testnet_api_key="key",
        bybit_testnet_api_secret="secret",
    )

    assert settings.environment == TESTNET_ENVIRONMENT


def test_live_mode_without_acknowledgement_fails_startup() -> None:
    with pytest.raises(ValidationError, match="LIVE_TRADING_ACKNOWLEDGED"):
        BybitSettings(
            trading_mode=TradingMode.LIVE,
            bybit_live_api_key="key",
            bybit_live_api_secret="secret",
        )


def test_live_mode_with_acknowledgement_and_keys_starts() -> None:
    settings = BybitSettings(
        trading_mode=TradingMode.LIVE,
        live_trading_acknowledged=True,
        bybit_live_api_key="key",
        bybit_live_api_secret="secret",
    )

    assert settings.environment == MAINNET_ENVIRONMENT


def test_demo_mode_requires_keys() -> None:
    with pytest.raises(ValidationError, match="BYBIT_DEMO_API_KEY"):
        BybitSettings(trading_mode=TradingMode.DEMO)


def test_demo_mode_uses_verified_default_endpoints() -> None:
    settings = BybitSettings(
        trading_mode=TradingMode.DEMO,
        bybit_demo_api_key="key",
        bybit_demo_api_secret="secret",
    )

    assert settings.environment == DEMO_ENVIRONMENT
    assert settings.environment.rest_base_url == "https://api-demo.bybit.com"
    # Verified with authenticated demo WS: the bare host returns HTTP 404.
    assert settings.environment.ws_private_url == "wss://stream-demo.bybit.com/v5/private"
    # Public demo streams are served from mainnet addresses (ADR-0002).
    assert (
        settings.environment.ws_public_url
        == "wss://stream.bybit.com/v5/public/spot"
    )


def test_demo_mode_resolves_endpoints_from_env_overrides() -> None:
    settings = BybitSettings(
        trading_mode=TradingMode.DEMO,
        bybit_demo_api_key="key",
        bybit_demo_api_secret="secret",
        bybit_demo_rest_url="https://demo-rest.example",
        bybit_demo_ws_public_url="wss://demo-public.example",
        bybit_demo_ws_private_url="wss://demo-private.example",
    )

    assert settings.environment.rest_base_url == "https://demo-rest.example"
    assert settings.environment.ws_private_url == "wss://demo-private.example"


def test_environments_with_same_api_key_fail_startup() -> None:
    with pytest.raises(ValidationError, match="must not be configured for two environments"):
        BybitSettings(
            bybit_demo_api_key="shared-key",
            bybit_demo_api_secret="s1",
            bybit_testnet_api_key="shared-key",
            bybit_testnet_api_secret="s2",
        )


def test_demo_rest_host_overlapping_testnet_fails_startup() -> None:
    with pytest.raises(ValidationError, match="overlaps with the testnet host"):
        BybitSettings(bybit_demo_rest_url="https://api-testnet.bybit.com")


def test_demo_rest_host_overlapping_mainnet_fails_startup() -> None:
    with pytest.raises(ValidationError, match="overlaps with the mainnet host"):
        BybitSettings(bybit_demo_rest_url="https://api.bybit.com")


def test_recv_window_defaults_to_bybit_default() -> None:
    assert BybitSettings().bybit_recv_window_ms == 5000


def test_market_data_settings_defaults() -> None:
    from src.core.settings import MarketDataSettings

    settings = MarketDataSettings()

    assert settings.market_data_write_queue_maxsize == 1000
    assert settings.market_data_orderbook_metrics_retention_days == 7
    assert settings.market_data_orderbook_metrics_cleanup_interval_seconds == 3600.0


def test_market_data_settings_reads_env_overrides(monkeypatch) -> None:
    from src.core.settings import MarketDataSettings

    monkeypatch.setenv("MARKET_DATA_WRITE_QUEUE_MAXSIZE", "5")
    monkeypatch.setenv("MARKET_DATA_ORDERBOOK_METRICS_RETENTION_DAYS", "2")

    settings = MarketDataSettings()

    assert settings.market_data_write_queue_maxsize == 5
    assert settings.market_data_orderbook_metrics_retention_days == 2


def test_streaming_settings_defaults() -> None:
    from src.core.settings import StreamingSettings

    settings = StreamingSettings()

    assert settings.streaming_quotes_throttle_per_second == 3.0
    assert settings.streaming_subscriber_queue_maxsize == 1000


def test_streaming_settings_throttle_within_spec_range() -> None:
    """Throttle котировок спека T1.6 ограничивает диапазоном 2–5/с на пару."""
    from src.core.settings import StreamingSettings

    with pytest.raises(ValidationError):
        StreamingSettings(streaming_quotes_throttle_per_second=10.0)
    with pytest.raises(ValidationError):
        StreamingSettings(streaming_quotes_throttle_per_second=1.0)
