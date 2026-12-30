"""Verified production clock hooks precede signing; failed POST is never retried."""

from datetime import UTC, datetime, timedelta

import httpx
import pytest
from src.infrastructure.bybit.auth import BybitRequestSigner
from src.infrastructure.bybit.client import BybitHttpClient
from src.infrastructure.bybit.errors import TransportError
from src.services.time_sync import TimeSyncError, TimeSyncGuard


@pytest.mark.parametrize("method", ["GET", "POST"])
async def test_clock_is_fetched_unsigned_then_original_private_payload_is_signed_once(method):
    calls = []
    server = datetime.now(UTC) - timedelta(milliseconds=1900)

    def handle(request):
        calls.append(request)
        if request.url.path == "/v5/market/time":
            assert request.method == "GET" and "X-BAPI-SIGN" not in request.headers
            assert request.url.params["clock_probe"]
            return httpx.Response(
                200,
                json={
                    "retCode": 0,
                    "result": {"timeNano": str(int(server.timestamp() * 1e9))},
                },
            )
        assert request.method == method
        assert abs(int(request.headers["X-BAPI-TIMESTAMP"]) - server.timestamp() * 1000) < 100
        if method == "POST":
            assert request.content == b'{"category":"spot","qty":"0.01"}'
            raise httpx.ReadTimeout("injected lost POST response")
        return httpx.Response(200, json={"retCode": 0, "result": {"list": []}})

    async with httpx.AsyncClient(
        base_url="https://api-demo.bybit.com", transport=httpx.MockTransport(handle)
    ) as http:
        transport = BybitHttpClient(http)
        signer = BybitRequestSigner("test-key", "test-secret", clock=transport.exchange_clock)
        with pytest.raises(TimeSyncError, match="not verified"):
            signer.rest_headers()
        if method == "GET":
            await transport.get_signed("/v5/order/realtime", {"category": "spot"}, signer)
        else:
            with pytest.raises(TransportError):
                await transport.post_signed(
                    "/v5/order/create", {"category": "spot", "qty": "0.01"}, signer
                )
        assert [request.url.path for request in calls] == [
            "/v5/market/time",
            "/v5/order/realtime" if method == "GET" else "/v5/order/create",
        ]
        assert signer.ws_auth_args()[1] > int(server.timestamp() * 1000)


async def test_failed_clock_refresh_prevents_private_post_and_cold_guard_is_initialized_first():
    paths = []

    def handle(request):
        paths.append(request.url.path)
        if request.url.path != "/v5/market/time":
            pytest.fail("No signed private request may escape an unavailable clock")
        raise httpx.ConnectError("injected clock source failure")

    async with httpx.AsyncClient(
        base_url="https://api-demo.bybit.com", transport=httpx.MockTransport(handle)
    ) as http:
        transport = BybitHttpClient(http)
        signer = BybitRequestSigner("test-key", "test-secret", clock=transport.exchange_clock)
        with pytest.raises(TimeSyncError, match="unavailable"):
            await transport.post_signed("/v5/order/create", {}, signer)
        guard = TimeSyncGuard(
            transport.synchronized_server_time, utc_now=transport.exchange_clock.now
        )
        with pytest.raises(TimeSyncError, match="unavailable"):
            await guard.verify()
    assert paths == ["/v5/market/time", "/v5/market/time"]
