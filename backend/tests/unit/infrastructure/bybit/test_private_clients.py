"""Prepare each environment locally; no test can reach the exchange."""

import hashlib
import hmac
from datetime import UTC, datetime
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock

import httpx
import pytest
from src.core.autopilot_settings import AutopilotSettings
from src.core.settings import BybitSettings, RiskSettings, TradingMode, TradingRuntimeSettings
from src.dependencies.runtime import build_trading_runtime
from src.exceptions import ConfigurationError
from src.infrastructure.bybit.client import BybitHttpClient
from src.infrastructure.bybit.private_clients import build_execution_clients, execution_signer
from src.services.runtime import RuntimeUnavailableError


def settings(mode):
    return BybitSettings(
        _env_file=None,
        trading_mode=mode,
        live_trading_acknowledged=mode == TradingMode.LIVE,
        **{
            f"bybit_{mode.value}_api_key": f"fixture-{mode.value}-key",
            f"bybit_{mode.value}_api_secret": f"fixture-{mode.value}-secret",
        },
    )


@pytest.mark.parametrize("mode", [TradingMode.DEMO, TradingMode.TESTNET, TradingMode.LIVE])
async def test_factory_uses_matching_host_and_credentials_for_signed_reads(mode):
    config = settings(mode)
    requests = []

    def handle(request):
        requests.append(request)
        assert request.url.host == config.environment.rest_host
        if request.url.path == "/v5/market/time":
            assert "X-BAPI-API-KEY" not in request.headers
            return httpx.Response(
                200,
                json={
                    "retCode": 0,
                    "result": {"timeNano": str(int(datetime.now(UTC).timestamp() * 1_000_000_000))},
                },
            )
        assert request.headers["X-BAPI-API-KEY"] == f"fixture-{mode.value}-key"
        signed = (
            request.headers["X-BAPI-TIMESTAMP"]
            + f"fixture-{mode.value}-key"
            + request.headers["X-BAPI-RECV-WINDOW"]
            + request.url.query.decode()
        )
        expected = hmac.new(
            f"fixture-{mode.value}-secret".encode(), signed.encode(), hashlib.sha256
        )
        assert request.headers["X-BAPI-SIGN"] == expected.hexdigest()
        return httpx.Response(200, json={"retCode": 0, "result": {"list": []}})

    async with httpx.AsyncClient(
        base_url=config.environment.rest_base_url, transport=httpx.MockTransport(handle)
    ) as http:
        clients = build_execution_clients(config, BybitHttpClient(http))
        assert requests == []  # construction itself performs no network operation
        assert await clients.orders.open_orders("BTCUSDT") == []
        assert await clients.account.balances() == []
    assert len(requests) == 3


async def test_factory_rejects_foreign_host_before_sending_credentials():
    async with httpx.AsyncClient(base_url="https://api.bybit.com") as http:
        with pytest.raises(ConfigurationError, match="another environment"):
            build_execution_clients(settings(TradingMode.DEMO), BybitHttpClient(http))


def test_execution_factory_cannot_use_mainnet_credentials_in_paper():
    with pytest.raises(ConfigurationError, match="Paper"):
        execution_signer(BybitSettings(_env_file=None))


def test_live_acknowledgement_is_checked_again_at_execution_boundary():
    config = settings(TradingMode.LIVE).model_copy(update={"live_trading_acknowledged": False})
    with pytest.raises(ConfigurationError, match="acknowledgement"):
        execution_signer(config)


async def test_prepared_live_clients_do_not_open_live_runtime_admission():
    config = settings(TradingMode.LIVE)
    app_settings = SimpleNamespace(
        bybit=config,
        risk=RiskSettings(_env_file=None),
        trading=TradingRuntimeSettings(_env_file=None),
    )
    sessions = MagicMock()
    sessions.kw = {"bind": MagicMock()}
    async with httpx.AsyncClient(base_url=config.environment.rest_base_url) as http:
        runtime = build_trading_runtime(
            app_settings, sessions, MagicMock(), MagicMock(), MagicMock(), BybitHttpClient(http)
        )
        with pytest.raises(RuntimeUnavailableError, match="paper and demo"):
            await runtime.initialize()
    sessions.assert_not_called()


async def test_zero_dust_cap_disables_demo_runtime_allowances():
    config = settings(TradingMode.DEMO)
    app_settings = SimpleNamespace(
        bybit=config,
        risk=RiskSettings(_env_file=None),
        trading=TradingRuntimeSettings(_env_file=None),
        autopilot=AutopilotSettings(_env_file=None, enabled=True, max_cycle_dust_quote=Decimal(0)),
        verified_eth_demo_entry_max_order_notional=None,
    )
    sessions = MagicMock()
    sessions.kw = {"bind": MagicMock()}
    async with httpx.AsyncClient(base_url=config.environment.rest_base_url) as http:
        runtime = build_trading_runtime(
            app_settings, sessions, MagicMock(), MagicMock(), MagicMock(), BybitHttpClient(http)
        )
        snapshot = await runtime.dust_snapshot()
    assert snapshot.reason == "DISABLED"
    assert snapshot.allowances == ()
    sessions.assert_not_called()
