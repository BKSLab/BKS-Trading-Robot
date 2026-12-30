"""BybitRestClient tests against httpx.MockTransport (no network)."""

from collections.abc import Callable
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import httpx
import pytest
from src.infrastructure.bybit.client import BybitHttpClient
from src.infrastructure.bybit.errors import (
    AuthError,
    BybitApiError,
    RateLimited,
    TransportError,
    ValidationError,
)
from src.infrastructure.bybit.rest import BybitRestClient

NOW = datetime(2026, 10, 12, 12, 0, 0, tzinfo=UTC)

Handler = Callable[[httpx.Request], httpx.Response]


def _ok(result: object) -> httpx.Response:
    return httpx.Response(200, json={"retCode": 0, "retMsg": "OK", "result": result})


def _client(handler: Handler, *, max_kline_pages: int = 20) -> BybitRestClient:
    transport = httpx.MockTransport(handler)
    http = httpx.AsyncClient(transport=transport, base_url="https://api.bybit.com")
    return BybitRestClient(
        BybitHttpClient(http), max_kline_pages=max_kline_pages, utc_now=lambda: NOW
    )


def _instrument_result() -> dict:
    return {
        "list": [
            {
                "symbol": "BTCUSDT",
                "baseCoin": "BTC",
                "quoteCoin": "USDT",
                "status": "Trading",
                "priceFilter": {"tickSize": "0.01"},
                "lotSizeFilter": {
                    "basePrecision": "0.000001",
                    "quotePrecision": "0.00000001",
                    "minOrderQty": "0.000048",
                    "minOrderAmt": "5",
                },
            }
        ]
    }


async def test_server_time() -> None:
    client = _client(
        lambda request: _ok({"timeSecond": "1760606400", "timeNano": "1760606400123000000"})
    )

    server_time = await client.server_time()

    assert server_time == datetime(2025, 10, 16, 9, 20, 0, 123000, tzinfo=UTC)


async def test_instruments_requests_each_symbol_with_spot_category() -> None:
    seen: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/v5/market/instruments-info"
        seen.append(dict(request.url.params))
        return _ok(_instrument_result())

    client = _client(handler)
    instruments = await client.instruments(["BTCUSDT", "ETHUSDT"])

    assert len(instruments) == 2
    assert seen == [
        {"category": "spot", "symbol": "BTCUSDT"},
        {"category": "spot", "symbol": "ETHUSDT"},
    ]
    assert instruments[0].tick_size == Decimal("0.01")


async def test_instruments_unknown_symbol_raises_validation_error() -> None:
    client = _client(lambda request: _ok({"list": []}))

    with pytest.raises(ValidationError, match="BTCUSDT"):
        await client.instruments(["BTCUSDT"])


async def test_ticker_maps_first_list_item() -> None:
    result = {
        "list": [
            {
                "symbol": "BTCUSDT",
                "lastPrice": "65000.10",
                "bid1Price": "65000.00",
                "ask1Price": "65000.20",
                "highPrice24h": "66000",
                "lowPrice24h": "64000",
                "volume24h": "100",
                "turnover24h": "6500000",
                "price24hPcnt": "0.01",
            }
        ]
    }
    client = _client(lambda request: _ok(result))

    ticker = await client.ticker("BTCUSDT")

    assert ticker.last_price == Decimal("65000.10")
    assert ticker.observed_at == NOW


async def test_candles_single_page_sorted_ascending() -> None:
    rows = [
        ["1760606460000", "2", "2", "2", "2", "2", "4"],
        ["1760606400000", "1", "1", "1", "1", "1", "2"],
    ]
    client = _client(lambda request: _ok({"list": rows}))

    candles = await client.candles("BTCUSDT", "1", 1760606400000, 1760606520000)

    assert [c.open for c in candles] == [Decimal("1"), Decimal("2")]


async def test_candles_paginate_backwards_and_deduplicate() -> None:
    start_ms, end_ms = 1760606400000, 1760606520000
    requests: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(dict(request.url.params))
        end = int(request.url.params["end"])
        if end == end_ms - 1:
            # First (newest) page: full page forces another request.
            return _ok({"list": [["1760606460000", "2", "2", "2", "2", "2", "4"]] * 1000})
        return _ok({"list": [["1760606400000", "1", "1", "1", "1", "1", "2"]]})

    client = _client(handler)
    candles = await client.candles("BTCUSDT", "1", start_ms, end_ms)

    assert len(requests) == 2
    assert requests[1]["end"] == str(1760606460000 - 1)
    assert len(candles) == 2  # 1000 duplicates collapse onto one open_time


async def test_candles_respect_page_cap() -> None:
    pages = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal pages
        pages += 1
        return _ok({"list": [["1760606400000", "1", "1", "1", "1", "1", "2"]] * 1000})

    client = _client(handler, max_kline_pages=2)
    await client.candles("BTCUSDT", "1", 1, 1760606520000)

    assert pages == 2


async def test_candles_reject_empty_range() -> None:
    client = _client(lambda request: _ok({"list": []}))

    with pytest.raises(ValidationError, match="empty range"):
        await client.candles("BTCUSDT", "1", 1000, 1000)


async def test_orderbook_snapshot_maps_short_keys() -> None:
    result = {
        "s": "BTCUSDT",
        "b": [["65000.10", "1.5"]],
        "a": [["65000.20", "1"]],
        "ts": 1760606400123,
        "u": 42,
    }

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.params["limit"] == "50"
        return _ok(result)

    client = _client(handler)
    book = await client.orderbook_snapshot("BTCUSDT")

    assert book.bids[0].qty == Decimal("1.5")
    assert book.update_id == 42
    assert book.received_at == NOW


async def test_recent_trades() -> None:
    result = {
        "list": [
            {
                "execId": "1",
                "price": "65000.10",
                "size": "0.001",
                "side": "Sell",
                "time": "1760606400123",
            }
        ]
    }
    client = _client(lambda request: _ok(result))

    trades = await client.recent_trades("BTCUSDT", limit=10)

    assert len(trades) == 1
    assert trades[0].side == "Sell"
    assert trades[0].observed_at == NOW


async def test_ret_code_10006_maps_to_rate_limited_with_retry_after() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={"retCode": 10006, "retMsg": "too many requests", "result": {}},
            headers={"Retry-After": "2.5"},
        )

    client = _client(handler)

    with pytest.raises(RateLimited) as exc_info:
        await client.ticker("BTCUSDT")
    assert exc_info.value.ret_code == 10006
    assert exc_info.value.retry_after == 2.5


async def test_http_429_maps_to_rate_limited_with_retry_after() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(429, json={}, headers={"Retry-After": "2.5"})

    client = _client(handler)

    with pytest.raises(RateLimited) as exc_info:
        await client.ticker("BTCUSDT")
    assert exc_info.value.retry_after == 2.5


async def test_ret_code_10001_maps_to_validation_error() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"retCode": 10001, "retMsg": "bad param", "result": {}})

    client = _client(handler)

    with pytest.raises(ValidationError):
        await client.ticker("BTCUSDT")


async def test_ret_code_10003_maps_to_auth_error() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"retCode": 10003, "retMsg": "bad key", "result": {}})

    client = _client(handler)

    with pytest.raises(AuthError):
        await client.ticker("BTCUSDT")


async def test_exchange_auth_error_never_exposes_echoed_signing_input() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "retCode": 10004,
                "retMsg": "origin_string[test-api-key:signed-secret-canary]",
                "result": {},
            },
        )

    with pytest.raises(BybitApiError) as caught:
        await _client(handler).ticker("BTCUSDT")
    assert "test-api-key" not in str(caught.value)
    assert "signed-secret-canary" not in str(caught.value)
    assert "10004" in str(caught.value)


async def test_unknown_ret_code_maps_to_generic_api_error() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"retCode": 170001, "retMsg": "boom", "result": {}})

    client = _client(handler)

    with pytest.raises(BybitApiError) as exc_info:
        await client.ticker("BTCUSDT")
    assert exc_info.value.ret_code == 170001


async def test_transport_failure_maps_to_transport_error() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("dns failed")

    client = _client(handler)

    with pytest.raises(TransportError):
        await client.ticker("BTCUSDT")


async def test_non_json_body_maps_to_api_error() -> None:
    client = _client(lambda request: httpx.Response(200, content=b"<html>nginx</html>"))

    with pytest.raises(BybitApiError, match="non-JSON"):
        await client.ticker("BTCUSDT")


async def test_missing_result_maps_to_api_error() -> None:
    client = _client(lambda request: httpx.Response(200, json={"retCode": 0, "retMsg": "OK"}))

    with pytest.raises(BybitApiError, match="result"):
        await client.ticker("BTCUSDT")


async def test_missing_list_maps_to_api_error() -> None:
    client = _client(lambda request: _ok({"unexpected": True}))

    with pytest.raises(BybitApiError, match="list"):
        await client.ticker("BTCUSDT")


# Блок T1.9: retry/backoff kline при 429/5xx (backfill-путь).

_KLINE_ROW = ["1760606400000", "1", "1", "1", "1", "1", "2"]


def _retrying_client(
    handler: Handler, *, sleeper: Callable[[float], Any], max_attempts: int = 3
) -> BybitRestClient:
    transport = httpx.MockTransport(handler)
    http = httpx.AsyncClient(transport=transport, base_url="https://api.bybit.com")
    return BybitRestClient(
        BybitHttpClient(http),
        kline_max_attempts=max_attempts,
        kline_retry_base_seconds=0.5,
        sleeper=sleeper,
        utc_now=lambda: NOW,
    )


async def test_candles_retry_on_429_honors_retry_after() -> None:
    """429 -> повтор после Retry-After -> успех без дубликатов страниц."""
    calls = 0
    sleeps: list[float] = []

    async def sleeper(delay: float) -> None:
        sleeps.append(delay)

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(429, json={}, headers={"Retry-After": "2.5"})
        return _ok({"list": [_KLINE_ROW]})

    client = _retrying_client(handler, sleeper=sleeper)

    candles = await client.candles("BTCUSDT", "1", 1760606400000, 1760606460000)

    assert calls == 2
    assert sleeps == [2.5]  # backoff биржи важнее локального
    assert [c.open for c in candles] == [Decimal("1")]


async def test_candles_retry_on_5xx_with_exponential_backoff() -> None:
    calls = 0
    sleeps: list[float] = []

    async def sleeper(delay: float) -> None:
        sleeps.append(delay)

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls <= 2:
            return httpx.Response(500, json={})
        return _ok({"list": [_KLINE_ROW]})

    client = _retrying_client(handler, sleeper=sleeper)

    candles = await client.candles("BTCUSDT", "1", 1760606400000, 1760606460000)

    assert calls == 3
    assert sleeps == [0.5, 1.0]  # экспоненциальный рост от базы 0.5
    assert len(candles) == 1


async def test_candles_retry_exhausted_raises_last_error() -> None:
    calls = 0

    async def sleeper(delay: float) -> None:
        return None

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(429, json={})

    client = _retrying_client(handler, sleeper=sleeper, max_attempts=3)

    with pytest.raises(RateLimited):
        await client.candles("BTCUSDT", "1", 1760606400000, 1760606460000)

    assert calls == 3  # ровно max_attempts, дальше — ошибка наружу


async def test_candles_do_not_retry_auth_and_validation_errors() -> None:
    """Отклонённые запросы повтору не подлежат: повтор не изменит ответ."""
    calls = 0

    async def sleeper(delay: float) -> None:
        pytest.fail("sleeper must not be called for non-retryable errors")

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, json={"retCode": 10003, "retMsg": "bad key", "result": {}})

    client = _retrying_client(handler, sleeper=sleeper)

    with pytest.raises(AuthError):
        await client.candles("BTCUSDT", "1", 1760606400000, 1760606460000)

    assert calls == 1


async def test_candles_retry_on_transport_error() -> None:
    calls = 0

    async def sleeper(delay: float) -> None:
        return None

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise httpx.ConnectError("dns failed")
        return _ok({"list": [_KLINE_ROW]})

    client = _retrying_client(handler, sleeper=sleeper)

    candles = await client.candles("BTCUSDT", "1", 1760606400000, 1760606460000)

    assert calls == 2
    assert len(candles) == 1
