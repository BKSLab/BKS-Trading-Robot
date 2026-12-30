"""Transport diagnostics must retain failure categories without signed request data."""

import logging

import httpx
import pytest
from src.infrastructure.bybit.auth import BybitRequestSigner
from src.infrastructure.bybit.client import BybitHttpClient
from src.infrastructure.bybit.errors import TransportError
from src.infrastructure.bybit.rest import BybitRestClient


@pytest.fixture(autouse=True)
def capture_transport_logs(caplog):
    # The configured project logger deliberately does not propagate to pytest's root.
    transport_logger = logging.getLogger("src.infrastructure.bybit.client")
    transport_logger.addHandler(caplog.handler)
    try:
        yield
    finally:
        transport_logger.removeHandler(caplog.handler)


@pytest.mark.parametrize(
    "failure", [httpx.ConnectError, httpx.ReadTimeout, httpx.RemoteProtocolError]
)
async def test_transport_warning_retains_safe_failure_type(failure, caplog):
    def handler(request: httpx.Request) -> httpx.Response:
        raise failure("raw-secret-canary", request=request)

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(handler), base_url="https://api.bybit.com"
    ) as http:
        with (
            caplog.at_level(logging.WARNING, logger="src.infrastructure.bybit.client"),
            pytest.raises(TransportError) as caught,
        ):
            await BybitHttpClient(http).get(
                "/v5/market/kline", {"symbol": "BTCUSDT", "token": "query-secret-canary"}
            )

    assert len(caplog.records) == 1
    assert "method=GET, endpoint=/v5/market/kline" in caplog.text
    assert f"error_type={failure.__name__}" in caplog.text
    assert failure.__name__ in str(caught.value)
    assert "secret-canary" not in caplog.text + str(caught.value)
    assert caplog.records[0].exc_info is None


async def test_transport_warning_redacts_unknown_endpoint(caplog):
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("raw-secret-canary", request=request)

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(handler), base_url="https://api.bybit.com"
    ) as http:
        with (
            caplog.at_level(logging.WARNING, logger="src.infrastructure.bybit.client"),
            pytest.raises(TransportError) as caught,
        ):
            await BybitHttpClient(http).get("/custom?token=path-secret-canary", {})

    assert "endpoint=other" in caplog.text
    assert "secret-canary" not in caplog.text + str(caught.value)


async def test_kline_transport_exhaustion_preserves_bounded_get_attempts(caplog):
    methods: list[str] = []
    delays: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        methods.append(request.method)
        raise httpx.ReadTimeout("raw-secret-canary", request=request)

    async def sleeper(delay: float) -> None:
        delays.append(delay)

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(handler), base_url="https://api.bybit.com"
    ) as http:
        client = BybitRestClient(BybitHttpClient(http), sleeper=sleeper)
        with (
            caplog.at_level(logging.WARNING, logger="src.infrastructure.bybit.client"),
            pytest.raises(TransportError, match="ReadTimeout"),
        ):
            await client.candles("BTCUSDT", "1", 1760606400000, 1760606460000)

    assert methods == ["GET", "GET", "GET"]
    assert delays == [1.0, 2.0]
    transport_records = [
        record for record in caplog.records if record.name == "src.infrastructure.bybit.client"
    ]
    assert len(transport_records) == 3
    assert "secret-canary" not in caplog.text


async def test_signed_post_transport_failure_is_logged_once_without_retry(caplog):
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        raise httpx.ReadTimeout("raw-secret-canary", request=request)

    signer = BybitRequestSigner("key-secret-canary", "signing-secret-canary")
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(handler), base_url="https://api-demo.bybit.com"
    ) as http:
        with (
            caplog.at_level(logging.WARNING, logger="src.infrastructure.bybit.client"),
            pytest.raises(TransportError) as caught,
        ):
            await BybitHttpClient(http).post_signed(
                "/v5/order/create", {"orderLinkId": "body-secret-canary"}, signer
            )

    assert len(requests) == 1
    assert requests[0].method == "POST"
    assert "method=POST, endpoint=/v5/order/create, error_type=ReadTimeout" in caplog.text
    assert len(caplog.records) == 1
    assert "secret-canary" not in caplog.text + str(caught.value)
    assert requests[0].headers["X-BAPI-SIGN"] not in caplog.text
    assert caplog.records[0].exc_info is None
