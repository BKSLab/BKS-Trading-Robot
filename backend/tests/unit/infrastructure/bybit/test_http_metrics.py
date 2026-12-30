"""Measure real transport outcomes without leaking URLs/query credentials into labels."""

import httpx
import pytest
from src.core.metrics import MetricsRegistry
from src.infrastructure.bybit.client import BybitHttpClient
from src.infrastructure.bybit.errors import BybitApiError


@pytest.mark.parametrize(
    "status,payload,failed,throttled",
    [
        (200, {"retCode": 0, "result": {}}, False, False),
        (500, {}, True, False),
        (429, {}, True, True),
        (200, {"retCode": 10006, "retMsg": "slow down"}, True, True),
    ],
)
async def test_http_metrics_count_transport_and_retcode_failures(
    status, payload, failed, throttled
):
    registry = MetricsRegistry()
    async with httpx.AsyncClient(
        base_url="https://example.test",
        transport=httpx.MockTransport(
            lambda request: httpx.Response(status, json=payload),
        ),
    ) as http:
        client = BybitHttpClient(http, metrics=registry)
        if failed:
            with pytest.raises(BybitApiError):
                await client.get("/v5/market/time", {})
        else:
            assert await client.get("/v5/market/time", {}) == {}
    assert (
        registry.gauge("bybit_rest_request_duration_seconds", {"endpoint": "/v5/market/time"}) >= 0
    )
    values = registry.collect()
    assert values["bybit_rest_requests_total{endpoint=/v5/market/time}"] == 1
    assert values.get("bybit_rest_failures_total{endpoint=/v5/market/time}", 0) == int(failed)
    assert values.get("bybit_rest_throttled_total{endpoint=/v5/market/time}", 0) == int(throttled)


async def test_http_metrics_have_bounded_labels_and_do_not_retain_synthetic_query_token():
    registry = MetricsRegistry()
    async with httpx.AsyncClient(
        base_url="https://example.test",
        transport=httpx.MockTransport(
            lambda request: httpx.Response(200, json={"retCode": 0, "result": {}}),
        ),
    ) as http:
        await BybitHttpClient(http, metrics=registry).get("/custom?token=synthetic-secret", {})
    rendered = str(registry.collect())
    assert "synthetic-secret" not in rendered
    assert "custom" not in rendered
    assert "endpoint=other" in rendered
