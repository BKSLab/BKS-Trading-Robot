"""Final admission executes after signing/concurrency waits and before an HTTP create."""

import asyncio

import httpx
import pytest
from src.domain.trading.models import SpotOrderRequest
from src.exceptions import RiskCheckRejected
from src.infrastructure.bybit.client import BybitHttpClient
from src.infrastructure.bybit.orders import BybitOrderClient


@pytest.mark.parametrize("delay_at", ["signer", "slot"])
async def test_expired_guard_after_transport_wait_prevents_the_http_post(delay_at):
    calls = []
    clock = [0]

    class Signer:
        async def synchronize(self):
            calls.append("synchronize")
            if delay_at == "signer":
                clock[0] = 10

        def rest_headers(self, **kwargs):
            calls.append("headers")
            return {}

    def handler(request):
        calls.append("HTTP_POST")
        return httpx.Response(200, json={"retCode": 0, "result": {"orderId": "fixture-order"}})

    def guard():
        calls.append("guard")
        if clock[0] >= 10:
            raise RiskCheckRejected(reason="PROPOSAL_EXPIRED", detail="Fixture signal expired.")

    order = SpotOrderRequest(
        symbol="ETHUSDT",
        side="Buy",
        order_type="Limit",
        qty=".003",
        price="2500",
        time_in_force="IOC",
        order_link_id="fixture-owned-entry",
    )
    async with httpx.AsyncClient(
        base_url="https://api-demo.bybit.com", transport=httpx.MockTransport(handler)
    ) as http:
        transport = BybitHttpClient(http, max_concurrency=1)
        client = BybitOrderClient(transport, Signer())
        if delay_at == "slot":
            await transport._request_slots.acquire()
        task = asyncio.create_task(client.submit_guarded(order, before_send=guard))
        if delay_at == "slot":
            await asyncio.sleep(0)
            assert calls == ["synchronize"]
            clock[0] = 10
            transport._request_slots.release()
        with pytest.raises(RiskCheckRejected) as caught:
            await task
        assert caught.value.reason == "PROPOSAL_EXPIRED"
        # A rejected callback must release the slot for subsequent safe requests.
        assert not transport._request_slots.locked()
    assert calls == ["synchronize", "guard"]


@pytest.mark.parametrize("observer_fails", [False, True])
@pytest.mark.parametrize("await_guard", [False, True])
async def test_valid_guard_runs_once_before_fresh_signing_and_one_http_create(
    observer_fails, await_guard
):
    calls = []

    class Signer:
        uses_verified_clock = True

        async def synchronize(self):
            calls.append("synchronize")

        def rest_headers(self, **kwargs):
            calls.append("headers")
            return {}

    def guard():
        calls.append("guard")

        def observe_post(signing_clock_verified):
            assert signing_clock_verified is True
            calls.append("observe_post")
            if observer_fails:
                raise RuntimeError("fixture observation failed")

        return observe_post

    async def verify_and_guard():
        calls.append("verify_state")
        await asyncio.sleep(0)
        return guard()

    def handler(request):
        calls.append("HTTP_POST")
        assert request.method == "POST" and request.url.path == "/v5/order/create"
        return httpx.Response(200, json={"retCode": 0, "result": {"orderId": "fixture-order"}})

    async with httpx.AsyncClient(
        base_url="https://api-demo.bybit.com", transport=httpx.MockTransport(handler)
    ) as http:
        client = BybitOrderClient(BybitHttpClient(http), Signer())
        order = SpotOrderRequest(
            symbol="ETHUSDT",
            side="Buy",
            order_type="Limit",
            qty=".003",
            price="2500",
            time_in_force="IOC",
            order_link_id="fixture-owned-entry",
        )
        ack = await client.submit_guarded(
            order, before_send=verify_and_guard if await_guard else guard
        )
    assert ack.accepted
    assert calls == [
        "synchronize",
        *(["verify_state"] if await_guard else []),
        "guard",
        "headers",
        "observe_post",
        "HTTP_POST",
    ]
