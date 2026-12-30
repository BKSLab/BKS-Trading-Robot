"""Environment-bound private clients; constructing them never permits live runtime."""

from dataclasses import dataclass
from urllib.parse import urlsplit

from src.core.settings import BybitSettings, TradingMode
from src.exceptions import ConfigurationError
from src.infrastructure.bybit.account import BybitAccountClient
from src.infrastructure.bybit.auth import BybitRequestSigner
from src.infrastructure.bybit.client import BybitHttpClient
from src.infrastructure.bybit.orders import BybitOrderClient
from src.services.time_sync import VerifiedExchangeClock


def execution_signer(
    settings: BybitSettings, *, clock: VerifiedExchangeClock | None = None
) -> BybitRequestSigner:
    """Select only the execution environment's credentials, without any I/O."""
    if settings.trading_mode == TradingMode.PAPER:
        raise ConfigurationError("Paper execution does not use exchange credentials.")
    if settings.trading_mode == TradingMode.LIVE and not settings.live_trading_acknowledged:
        raise ConfigurationError("Live execution requires explicit acknowledgement.")
    pairs = {
        TradingMode.DEMO: (settings.bybit_demo_api_key, settings.bybit_demo_api_secret),
        TradingMode.TESTNET: (settings.bybit_testnet_api_key, settings.bybit_testnet_api_secret),
        TradingMode.LIVE: (settings.bybit_live_api_key, settings.bybit_live_api_secret),
    }
    key, secret = pairs[settings.trading_mode]
    if not key or not secret or not key.get_secret_value() or not secret.get_secret_value():
        raise ConfigurationError("Private execution credentials are missing.")
    return BybitRequestSigner(
        key.get_secret_value(),
        secret.get_secret_value(),
        recv_window_ms=settings.bybit_recv_window_ms,
        clock=clock,
    )


@dataclass(frozen=True, slots=True)
class PrivateExecutionClients:
    """Existing order/account adapters sharing one verified environment transport."""

    orders: BybitOrderClient
    account: BybitAccountClient


def build_execution_clients(
    settings: BybitSettings, transport: BybitHttpClient
) -> PrivateExecutionClients:
    """Prepare demo/testnet/live adapters while leaving runtime admission separate."""
    expected = urlsplit(settings.environment.rest_base_url)
    actual = urlsplit(transport.base_url)
    if (actual.scheme, actual.hostname, actual.port) != (
        expected.scheme,
        expected.hostname,
        expected.port,
    ):
        raise ConfigurationError("Private execution transport belongs to another environment.")
    signer = execution_signer(settings, clock=transport.exchange_clock)
    return PrivateExecutionClients(
        BybitOrderClient(transport, signer, max_pages=settings.bybit_private_rest_max_pages),
        BybitAccountClient(transport, signer),
    )
