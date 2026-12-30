"""Live smoke test against the Bybit mainnet public API (read-only, no keys).

Disabled by default; run explicitly:
    BYBIT_PUBLIC_SMOKE=1 pytest tests/integration/test_bybit_public_smoke.py
"""

import os
import time

import httpx
import pytest
from src.infrastructure.bybit.client import BybitHttpClient
from src.infrastructure.bybit.rest import BybitRestClient

pytestmark = pytest.mark.skipif(
    os.environ.get("BYBIT_PUBLIC_SMOKE") != "1",
    reason="live Bybit smoke; set BYBIT_PUBLIC_SMOKE=1 to run",
)


async def test_public_market_endpoints_respond() -> None:
    http = httpx.AsyncClient(base_url="https://api.bybit.com", timeout=10.0)
    client = BybitRestClient(BybitHttpClient(http))
    try:
        instruments = await client.instruments(["BTCUSDT", "ETHUSDT"])
        assert {item.symbol for item in instruments} == {"BTCUSDT", "ETHUSDT"}
        assert all(item.status == "Trading" for item in instruments)

        ticker = await client.ticker("BTCUSDT")
        assert ticker.last_price > 0

        book = await client.orderbook_snapshot("BTCUSDT", depth=50)
        assert len(book.bids) == 50
        assert len(book.asks) == 50

        trades = await client.recent_trades("BTCUSDT", limit=5)
        assert trades and all(trade.price > 0 for trade in trades)

        end_ms = int(time.time() * 1000)
        candles = await client.candles("BTCUSDT", "1", end_ms - 5 * 60_000, end_ms)
        assert 1 <= len(candles) <= 5
        assert candles == sorted(candles, key=lambda candle: candle.open_time)

        server_time = await client.server_time()
        assert abs(time.time() - server_time.timestamp()) < 60
    finally:
        await http.aclose()
