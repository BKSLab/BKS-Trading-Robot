"""Signed private REST tests: auth headers, wire format, mapping (no network).

Подпись проверяется сквозным образом: HMAC вычисляется в тесте от того
query string / тела, которое реально ушло на провод (из пойманного запроса),
а не от той же строки, которую собирал клиент.
"""

import hashlib
import hmac
from collections.abc import Callable
from datetime import UTC, datetime
from decimal import Decimal

import httpx
import pytest
from src.domain.trading.enums import OrderFilter
from src.infrastructure.bybit.account import BybitAccountClient
from src.infrastructure.bybit.auth import BybitRequestSigner
from src.infrastructure.bybit.client import BybitHttpClient
from src.infrastructure.bybit.errors import AuthError, BybitApiError, ValidationError
from src.infrastructure.bybit.orders import BybitOrderClient

NOW = datetime(2026, 10, 12, 12, 0, 0, tzinfo=UTC)
API_KEY = "test-api-key"
API_SECRET = "test-api-secret"
RECV_WINDOW = 5000

Handler = Callable[[httpx.Request], httpx.Response]


def _expected_sign(timestamp: str, payload: str) -> str:
    to_sign = f"{timestamp}{API_KEY}{RECV_WINDOW}{payload}"
    return hmac.new(API_SECRET.encode(), to_sign.encode(), hashlib.sha256).hexdigest()


def _assert_signed_get(request: httpx.Request) -> None:
    timestamp = request.headers["X-BAPI-TIMESTAMP"]
    assert request.headers["X-BAPI-API-KEY"] == API_KEY
    assert request.headers["X-BAPI-RECV-WINDOW"] == str(RECV_WINDOW)
    assert timestamp == str(int(NOW.timestamp() * 1000))
    # Подпись соответствует ТОЧНОМУ query string ушедшего запроса (spec §3).
    assert request.headers["X-BAPI-SIGN"] == _expected_sign(
        timestamp, request.url.query.decode("ascii")
    )


def _transport(handler: Handler) -> BybitHttpClient:
    http = httpx.AsyncClient(
        transport=httpx.MockTransport(handler), base_url="https://api.bybit.com"
    )
    return BybitHttpClient(http)


def _signer() -> BybitRequestSigner:
    return BybitRequestSigner(API_KEY, API_SECRET, utc_now=lambda: NOW)


def _ok(result: object) -> httpx.Response:
    return httpx.Response(200, json={"retCode": 0, "retMsg": "OK", "result": result})


async def test_get_signed_sends_headers_and_signs_exact_query_string() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        _assert_signed_get(request)
        assert request.url.path == "/v5/order/realtime"
        assert dict(request.url.params) == {
            "category": "spot",
            "symbol": "BTCUSDT",
            "openOnly": "0",
            "limit": "50",
        }
        return _ok({"list": []})

    transport = _transport(handler)
    client = BybitOrderClient(transport, _signer(), utc_now=lambda: NOW)

    orders = await client.open_orders("BTCUSDT")

    assert orders == []


async def test_get_signed_drops_none_params() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        _assert_signed_get(request)
        assert "cursor" not in request.url.params
        assert "startTime" not in request.url.params
        return _ok({"list": [], "nextPageCursor": "abc"})

    transport = _transport(handler)
    orders_client = BybitOrderClient(transport, _signer(), utc_now=lambda: NOW)
    account_client = BybitAccountClient(transport, _signer(), utc_now=lambda: NOW)

    orders, cursor = await orders_client.order_history("BTCUSDT")
    balances = await account_client.balances()

    assert orders == []
    assert cursor == "abc"
    assert balances == []


async def test_post_signed_sends_byte_identical_signed_body() -> None:
    captured: dict[str, object] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        timestamp = request.headers["X-BAPI-TIMESTAMP"]
        body = request.content.decode("ascii")
        captured["body"] = body
        assert request.headers["X-BAPI-SIGN"] == _expected_sign(timestamp, body)
        assert request.headers["Content-Type"] == "application/json"
        assert body == '{"category":"spot","symbol":"BTCUSDT"}'  # compact, no whitespace
        return _ok({"orderId": "1"})

    transport = _transport(handler)

    result = await transport.post_signed(
        "/v5/order/create", {"category": "spot", "symbol": "BTCUSDT"}, _signer()
    )

    assert result == {"orderId": "1"}
    assert captured["body"] == '{"category":"spot","symbol":"BTCUSDT"}'


# Блок T2.2: приватные клиенты (orders/account) поверх подписанного транспорта.

_ORDER_ITEM = {
    "orderId": "1900000000001234567",
    "orderLinkId": "bks-intent-0001",
    "symbol": "BTCUSDT",
    "side": "Buy",
    "orderType": "Limit",
    "price": "65000.00",
    "qty": "0.002",
    "cumExecQty": "0.001",
    "avgPrice": "65000.50",
    "orderStatus": "PartiallyFilled",
    "createdTime": "1760606400000",
    "updatedTime": "1760606460000",
}

_EXEC_ITEM = {
    "execId": "2100000000000765432",
    "orderId": "1900000000001234567",
    "orderLinkId": "bks-intent-0001",
    "symbol": "BTCUSDT",
    "side": "Buy",
    "execPrice": "65000.50",
    "execQty": "0.001",
    "execFee": "0.0000005",
    "feeCurrency": "BTC",
    "isMaker": "true",
    "execTime": "1760606400123",
}


async def test_open_orders_maps_partially_filled_order() -> None:
    client = BybitOrderClient(
        _transport(lambda request: _ok({"list": [_ORDER_ITEM]})), _signer(), utc_now=lambda: NOW
    )

    orders = await client.open_orders("BTCUSDT")

    assert len(orders) == 1
    assert orders[0].filled_qty == Decimal("0.001")
    assert orders[0].avg_fill_price == Decimal("65000.50")
    assert orders[0].status == "PARTIALLY_FILLED"


async def test_protective_order_keeps_native_exchange_metadata() -> None:
    raw = {
        **_ORDER_ITEM,
        "side": "Sell",
        "orderStatus": "Untriggered",
        "stopOrderType": "BidirectionalTpslOrder",
        "triggerPrice": "0",
        "takeProfit": "70000",
        "stopLoss": "60000",
        "leavesQty": "0.002",
        "ocoTriggerBy": "",
        "tpLimitPrice": "69900.12",
        "slLimitPrice": "59900.34",
    }
    client = BybitOrderClient(_transport(lambda request: _ok({"list": [raw]})), _signer())

    order = (await client.open_orders("BTCUSDT"))[0]

    assert order.exchange_status == "Untriggered"
    assert order.stop_order_type == "BidirectionalTpslOrder"
    assert order.take_profit == Decimal("70000") and order.stop_loss == Decimal("60000")
    assert order.leaves_qty == Decimal("0.002")
    assert order.trigger_price is None and order.oco_trigger_by is None
    assert order.tp_limit_price == Decimal("69900.12")
    assert order.sl_limit_price == Decimal("59900.34")
    assert order.order_filter is None  # stopOrderType cannot establish a cancel filter.


@pytest.mark.parametrize("order_filter", [None, "OcoOrder", "BidirectionalTpslOrder"])
async def test_read_filter_never_guesses_a_supported_cancel_filter(order_filter) -> None:
    raw = {**_ORDER_ITEM, "orderFilter": order_filter, "stopOrderType": "BidirectionalTpslOrder"}
    client = BybitOrderClient(_transport(lambda request: _ok({"list": [raw]})), _signer())
    assert (await client.open_orders("BTCUSDT"))[0].order_filter is None


async def test_order_history_pages_with_cursor() -> None:
    pages = iter(
        [
            {"list": [_ORDER_ITEM], "nextPageCursor": "cursor-2"},
            {"list": [], "nextPageCursor": ""},
        ]
    )

    def handler(request: httpx.Request) -> httpx.Response:
        _assert_signed_get(request)
        return _ok(next(pages))

    client = BybitOrderClient(_transport(handler), _signer(), utc_now=lambda: NOW)

    first, cursor = await client.order_history("BTCUSDT")
    second, next_cursor = await client.order_history("BTCUSDT", cursor=cursor)

    assert len(first) == 1
    assert cursor == "cursor-2"
    assert second == []
    assert next_cursor is None  # пустая строка -> None: страницы кончились


@pytest.mark.parametrize("realtime_hit", [True, False])
async def test_exact_terminal_stop_uses_realtime_then_filtered_history(realtime_hit) -> None:
    stop = {
        **_ORDER_ITEM,
        "symbol": "ETHUSDT",
        "orderId": "native-stop-id",
        "orderLinkId": "native-stop-link",
        "orderStatus": "Deactivated",
        "orderFilter": "tpslOrder",
    }
    requests = []

    def handler(request: httpx.Request) -> httpx.Response:
        _assert_signed_get(request)
        params = dict(request.url.params)
        status = params.pop("orderStatus", None)
        assert params == {
            "category": "spot",
            "symbol": "ETHUSDT",
            "orderId": "native-stop-id",
            "orderFilter": "tpslOrder",
        }
        requests.append((request.url.path, status))
        return _ok({"list": [stop] if realtime_hit or status == "Deactivated" else []})

    client = BybitOrderClient(_transport(handler), _signer(), utc_now=lambda: NOW)
    found = await client.read_order_by_id(
        "ETHUSDT",
        order_id="native-stop-id",
        order_filter=OrderFilter.TP_SL,
        terminal_status="Deactivated",
    )
    assert found is not None and found.exchange_status == "Deactivated"
    assert found.order_link_id == "native-stop-link"
    expected = [("/v5/order/realtime", None)]
    if not realtime_hit:
        expected.append(("/v5/order/history", "Deactivated"))
    assert requests == expected


async def test_executions_maps_fills_with_fees_and_observed_at() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        _assert_signed_get(request)
        assert request.url.params["startTime"] == "1760606400000"
        return _ok({"list": [_EXEC_ITEM]})

    client = BybitOrderClient(_transport(handler), _signer(), utc_now=lambda: NOW)

    fills = await client.executions("BTCUSDT", since_ms=1760606400000)

    assert len(fills) == 1
    fill = fills[0]
    assert fill.exec_id == "2100000000000765432"
    assert fill.fee == Decimal("0.0000005")
    assert fill.fee_asset == "BTC"
    assert fill.is_maker is True
    assert fill.observed_at == NOW


@pytest.mark.parametrize("method", ["open_orders", "executions"])
async def test_recovery_reads_every_cursor_page_and_deduplicates(method: str) -> None:
    original = _ORDER_ITEM if method == "open_orders" else _EXEC_ITEM
    another = (
        {**original, "orderId": "second-order", "orderLinkId": "second-link"}
        if method == "open_orders"
        else {**original, "execId": "second-execution"}
    )
    cursors: list[str | None] = []

    def handler(request: httpx.Request) -> httpx.Response:
        _assert_signed_get(request)
        cursor = request.url.params.get("cursor")
        cursors.append(cursor)
        if cursor is None:
            return _ok({"list": [original], "nextPageCursor": "page-two"})
        assert cursor == "page-two"
        return _ok({"list": [original, another], "nextPageCursor": ""})

    client = BybitOrderClient(_transport(handler), _signer(), utc_now=lambda: NOW)
    result = await getattr(client, method)("BTCUSDT")

    assert len(result) == 2
    assert cursors == [None, "page-two"]


@pytest.mark.parametrize("method", ["open_orders", "executions"])
async def test_recovery_rejects_truncated_snapshot_at_page_limit(method: str) -> None:
    client = BybitOrderClient(
        _transport(lambda request: _ok({"list": [], "nextPageCursor": "more"})),
        _signer(),
        max_pages=1,
    )

    with pytest.raises(BybitApiError, match="pagination limit"):
        await getattr(client, method)("BTCUSDT")


@pytest.mark.parametrize("method", ["open_orders", "executions"])
async def test_recovery_rejects_repeating_cursor(method: str) -> None:
    client = BybitOrderClient(
        _transport(lambda request: _ok({"list": [], "nextPageCursor": "same"})), _signer()
    )

    with pytest.raises(BybitApiError, match="repeated cursor"):
        await getattr(client, method)("BTCUSDT")


async def test_balances_flattens_accounts_into_asset_balances() -> None:
    result = {
        "list": [
            {
                "accountType": "UNIFIED",
                "coin": [
                    {
                        "coin": "BTC",
                        "walletBalance": "0.6",
                        "locked": "0.1",
                        "spotBorrow": "0",
                        "borrowAmount": "0",
                        "accruedInterest": "0",
                        "bonus": "0",
                        "totalOrderIM": "0",
                        "totalPositionIM": "0",
                    },
                    {
                        "coin": "USDT",
                        "walletBalance": "100.25",
                        "locked": "0",
                        "spotBorrow": "0",
                        "borrowAmount": "0",
                        "accruedInterest": "0",
                        "bonus": "0",
                        "totalOrderIM": "0",
                        "totalPositionIM": "0",
                    },
                ],
            }
        ]
    }

    def handler(request: httpx.Request) -> httpx.Response:
        _assert_signed_get(request)
        assert request.url.params["accountType"] == "UNIFIED"
        return _ok(result)

    client = BybitAccountClient(_transport(handler), _signer(), utc_now=lambda: NOW)

    balances = await client.balances()

    assert [b.asset for b in balances] == ["BTC", "USDT"]
    assert balances[0].total == Decimal("0.6")
    assert balances[1].free == Decimal("100.25")


async def test_fee_rate_maps_first_item_and_rejects_empty() -> None:
    result = {
        "list": [
            {
                "symbol": "BTCUSDT",
                "makerFeeRate": "0.001",
                "takerFeeRate": "0.0016",
            }
        ]
    }
    client = BybitAccountClient(
        _transport(lambda request: _ok(result)), _signer(), utc_now=lambda: NOW
    )

    fee_rate = await client.fee_rate("BTCUSDT")

    assert fee_rate.maker_fee_rate == Decimal("0.001")
    assert fee_rate.taker_fee_rate == Decimal("0.0016")

    empty = BybitAccountClient(
        _transport(lambda request: _ok({"list": []})), _signer(), utc_now=lambda: NOW
    )
    with pytest.raises(ValidationError, match="BTCUSDT"):
        await empty.fee_rate("BTCUSDT")


async def test_signed_request_maps_auth_errors() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"retCode": 10003, "retMsg": "bad key", "result": {}})

    client = BybitOrderClient(_transport(handler), _signer(), utc_now=lambda: NOW)

    with pytest.raises(AuthError):
        await client.open_orders("BTCUSDT")
