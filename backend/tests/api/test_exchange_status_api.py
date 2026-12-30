"""API tests for /api/v1/exchange/status (T1.7)."""

from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock

import pytest
from httpx import ASGITransport, AsyncClient
from src.dependencies.auth import get_auth_service
from src.dependencies.services import get_market_query_service
from src.main import app
from src.services.market_query_service import ExchangeStatusView, MarketQueryService
from tests.api.auth_helpers import AUTH_HEADERS, authenticated_service

_NOW = datetime(2026, 11, 6, 12, 0, 0, tzinfo=UTC)


def _status_view(**overrides: Any) -> ExchangeStatusView:
    values: dict[str, Any] = dict(
        environment="paper",
        trading_enabled=False,
        database="ok",
        rest="ok",
        rest_latency_ms=120.5,
        stream="live",
        source_time=_NOW - timedelta(seconds=30),
        received_at=_NOW,
        is_stale=False,
    )
    values.update(overrides)
    return ExchangeStatusView(**values)


@pytest.fixture(autouse=True)
def clear_overrides() -> Any:
    auth = authenticated_service()
    app.dependency_overrides[get_auth_service] = lambda: auth
    yield
    app.dependency_overrides.clear()


async def test_exchange_status_returns_full_envelope() -> None:
    fake = AsyncMock(spec=MarketQueryService)
    fake.get_exchange_status.return_value = _status_view()
    app.dependency_overrides[get_market_query_service] = lambda: fake

    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test", headers=AUTH_HEADERS
    ) as client:
        response = await client.get("/api/v1/exchange/status")

    assert response.status_code == 200
    body = response.json()
    assert body["environment"] == "paper"
    assert body["trading_enabled"] is False
    assert body["database"] == "ok"
    assert body["rest"] == "ok"
    assert body["rest_latency_ms"] == 120.5
    assert body["stream"] == "live"
    assert body["is_stale"] is False
    assert body["source_time"] is not None
    assert body["received_at"] is not None


async def test_exchange_status_stale_stream_branch() -> None:
    fake = AsyncMock(spec=MarketQueryService)
    fake.get_exchange_status.return_value = _status_view(
        stream="stale", is_stale=True, source_time=_NOW - timedelta(hours=3)
    )
    app.dependency_overrides[get_market_query_service] = lambda: fake

    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test", headers=AUTH_HEADERS
    ) as client:
        response = await client.get("/api/v1/exchange/status")

    assert response.status_code == 200
    body = response.json()
    assert body["stream"] == "stale"
    assert body["is_stale"] is True


async def test_exchange_status_no_data_branch() -> None:
    fake = AsyncMock(spec=MarketQueryService)
    fake.get_exchange_status.return_value = _status_view(
        database="unavailable",
        rest="unavailable",
        rest_latency_ms=None,
        stream="unknown",
        source_time=None,
        is_stale=True,
    )
    app.dependency_overrides[get_market_query_service] = lambda: fake

    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test", headers=AUTH_HEADERS
    ) as client:
        response = await client.get("/api/v1/exchange/status")

    assert response.status_code == 200
    body = response.json()
    assert body["database"] == "unavailable"
    assert body["rest"] == "unavailable"
    assert body["rest_latency_ms"] is None
    assert body["stream"] == "unknown"
    assert body["source_time"] is None
    assert body["is_stale"] is True
