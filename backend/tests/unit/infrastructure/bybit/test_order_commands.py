"""Signed wire commands preserve Spot cancellation scope and native slippage."""

import json

import httpx
import pytest
from src.domain.trading.enums import OrderFilter
from src.domain.trading.models import SpotOrderRequest
from src.infrastructure.bybit.auth import BybitRequestSigner
from src.infrastructure.bybit.client import BybitHttpClient
from src.infrastructure.bybit.orders import BybitOrderClient


@pytest.mark.parametrize("order_filter", list(OrderFilter))
async def test_cancel_sends_exact_supported_spot_filter(order_filter: OrderFilter) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "POST" and request.url.path == "/v5/order/cancel"
        assert json.loads(request.content) == {
            "category": "spot",
            "symbol": "ETHUSDT",
            "orderId": "owned-child",
            "orderFilter": order_filter.value,
        }
        return httpx.Response(200, json={"retCode": 0, "result": {"orderId": "owned-child"}})

    async with httpx.AsyncClient(
        base_url="https://api-demo.bybit.com", transport=httpx.MockTransport(handler)
    ) as http:
        client = BybitOrderClient(BybitHttpClient(http), BybitRequestSigner("fake", "fake"))
        ack = await client.cancel("owned-child", None, "ETHUSDT", order_filter=order_filter)
    assert ack.accepted and ack.order_id == "owned-child"


async def test_market_submit_sends_base_quantity_and_exchange_slippage_percent() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        payload = json.loads(request.content)
        assert request.url.path == "/v5/order/create"
        assert payload == {
            "category": "spot",
            "symbol": "ETHUSDT",
            "side": "Buy",
            "orderType": "Market",
            "qty": "0.003",
            "orderLinkId": "owned-entry",
            "orderFilter": "Order",
            "marketUnit": "baseCoin",
            "slippageToleranceType": "Percent",
            "slippageTolerance": "0.5",
        }
        return httpx.Response(200, json={"retCode": 0, "result": {"orderId": "entry"}})

    async with httpx.AsyncClient(
        base_url="https://api-demo.bybit.com", transport=httpx.MockTransport(handler)
    ) as http:
        client = BybitOrderClient(BybitHttpClient(http), BybitRequestSigner("fake", "fake"))
        ack = await client.submit(
            SpotOrderRequest(
                symbol="ETHUSDT",
                side="Buy",
                order_type="Market",
                qty="0.003",
                order_link_id="owned-entry",
                slippage_tolerance="0.5",
            )
        )
    assert ack.accepted


async def test_native_stop_sends_trigger_without_market_unit_or_slippage() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert json.loads(request.content) == {
            "category": "spot",
            "symbol": "ETHUSDT",
            "side": "Sell",
            "orderType": "Market",
            "qty": "0.00358",
            "orderLinkId": "own-stop",
            "orderFilter": "tpslOrder",
            "triggerPrice": "2218.08",
        }
        return httpx.Response(200, json={"retCode": 0, "result": {"orderId": "stop"}})

    async with httpx.AsyncClient(
        base_url="https://api-demo.bybit.com", transport=httpx.MockTransport(handler)
    ) as http:
        client = BybitOrderClient(BybitHttpClient(http), BybitRequestSigner("fake", "fake"))
        ack = await client.submit(
            SpotOrderRequest(
                symbol="ETHUSDT",
                side="Sell",
                order_type="Market",
                qty="0.00358",
                order_link_id="own-stop",
                order_filter="tpslOrder",
                trigger_price="2218.08",
            )
        )
    assert ack.accepted
