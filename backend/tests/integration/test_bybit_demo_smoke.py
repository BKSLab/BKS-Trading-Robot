"""Live smoke test against the Bybit Demo Trading API (private reads only).

Disabled by default; run explicitly with demo keys in the environment:
    BYBIT_DEMO_SMOKE=1 BYBIT_DEMO_API_KEY=... BYBIT_DEMO_API_SECRET=... \
        pytest tests/integration/test_bybit_demo_smoke.py

Read-only: balances, fee rate, open orders, order history, executions.
No order placement — write-path smoke arrives with T2.3.
"""

import os

import httpx
import pytest
from src.core.settings import DEMO_ENVIRONMENT
from src.infrastructure.bybit.account import BybitAccountClient
from src.infrastructure.bybit.auth import BybitRequestSigner
from src.infrastructure.bybit.client import BybitHttpClient
from src.infrastructure.bybit.orders import BybitOrderClient

pytestmark = pytest.mark.skipif(
    os.environ.get("BYBIT_DEMO_SMOKE") != "1",
    reason="live Bybit demo smoke; set BYBIT_DEMO_SMOKE=1 to run",
)


async def test_private_read_endpoints_respond() -> None:
    api_key = os.environ.get("BYBIT_DEMO_API_KEY")
    api_secret = os.environ.get("BYBIT_DEMO_API_SECRET")
    if not api_key or not api_secret:
        pytest.fail("BYBIT_DEMO_SMOKE=1 requires BYBIT_DEMO_API_KEY/BYBIT_DEMO_API_SECRET")

    http = httpx.AsyncClient(base_url=DEMO_ENVIRONMENT.rest_base_url, timeout=10.0)
    transport = BybitHttpClient(http)
    signer = BybitRequestSigner(api_key, api_secret)
    account = BybitAccountClient(transport, signer)
    orders = BybitOrderClient(transport, signer)
    try:
        balances = await account.balances()
        assert all(balance.total > 0 for balance in balances)

        fee_rate = await account.fee_rate("BTCUSDT")
        assert fee_rate.maker_fee_rate >= 0
        assert fee_rate.taker_fee_rate >= 0

        open_orders = await orders.open_orders("BTCUSDT")
        assert all(order.symbol == "BTCUSDT" for order in open_orders)

        history, cursor = await orders.order_history("BTCUSDT")
        assert cursor is None or isinstance(cursor, str)
        assert all(order.symbol == "BTCUSDT" for order in history)

        executions = await orders.executions("BTCUSDT")
        assert all(fill.symbol == "BTCUSDT" for fill in executions)
        assert all(fill.exec_id for fill in executions)
    finally:
        await http.aclose()
