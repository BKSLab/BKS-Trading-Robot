"""API-тест read-only эндпоинта M1-метрик потока (T1.9, spec §10).

Lifespan не запускается (ASGITransport): трекер подставляется напрямую
в app.state — так же lifespan делает это в main.py.
"""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest
from src.dependencies.auth import get_auth_service
from src.domain.events import EventChannel, EventSource, PlatformEvent
from src.domain.market.models import (
    BookLevel,
    ConnectionState,
    ConnectionStatus,
    OrderBook,
)
from src.main import app
from src.services.stream_metrics import StreamMetricsTracker
from tests.api.auth_helpers import AUTH_HEADERS, authenticated_service

_NOW = datetime(2026, 11, 6, 12, 0, 0, tzinfo=UTC)


@pytest.fixture(autouse=True)
def admin_auth() -> Any:
    auth = authenticated_service()
    app.dependency_overrides[get_auth_service] = lambda: auth
    yield
    app.dependency_overrides.pop(get_auth_service, None)


def _observed_tracker() -> StreamMetricsTracker:
    """Трекер, наблюдавший живой поток: WS подключён, книга свежая."""
    tracker = StreamMetricsTracker(["BTCUSDT"], stale_after=timedelta(seconds=60))
    events: list[PlatformEvent[Any]] = [
        PlatformEvent(
            type=EventChannel.SYSTEM_STATUS,
            event_id="evt-status",
            timestamp_utc=_NOW,
            source=EventSource.SYSTEM,
            payload=ConnectionStatus(component="bybit.ws.public", state=ConnectionState.CONNECTED),
        ),
        PlatformEvent(
            type=EventChannel.MARKET_ORDERBOOK,
            event_id="evt-book",
            timestamp_utc=_NOW,
            source=EventSource.BYBIT,
            payload=OrderBook(
                symbol="BTCUSDT",
                bids=[BookLevel(price=Decimal("99"), qty=Decimal("1"))],
                asks=[BookLevel(price=Decimal("101"), qty=Decimal("2"))],
                update_id=7,
                sequence=None,
                exchange_time=None,
                received_at=_NOW,
            ),
        ),
    ]
    for event in events:
        tracker.observe(event)
    return tracker


async def test_stream_metrics_endpoint_reports_observed_state(client) -> None:
    app.state.stream_metrics = _observed_tracker()
    try:
        response = await client.get("/api/v1/stream/metrics", headers=AUTH_HEADERS)

        assert response.status_code == 200
        body = response.json()
        assert body["bybit_ws_connected"] == 1
        assert body["bybit_ws_last_message_age_seconds"] is not None
        assert body["market_orderbook_stale"] == {"BTCUSDT": 0}
        assert body["received_at"]
    finally:
        del app.state.stream_metrics


async def test_stream_metrics_endpoint_reports_unknown_state(client) -> None:
    """Трекер без событий: статус неизвестен, книги stale."""
    app.state.stream_metrics = StreamMetricsTracker(["BTCUSDT"], stale_after=timedelta(seconds=60))
    try:
        response = await client.get("/api/v1/stream/metrics", headers=AUTH_HEADERS)

        assert response.status_code == 200
        body = response.json()
        assert body["bybit_ws_connected"] is None
        assert body["bybit_ws_last_message_age_seconds"] is None
        assert body["market_orderbook_stale"] == {"BTCUSDT": 1}
    finally:
        del app.state.stream_metrics


async def test_stream_metrics_endpoint_without_lifespan_state(client) -> None:
    """Без lifespan (app.state пуст) эндпоинт отвечает пустым снапшотом."""
    assert not hasattr(app.state, "stream_metrics")

    response = await client.get("/api/v1/stream/metrics", headers=AUTH_HEADERS)

    assert response.status_code == 200
    body = response.json()
    assert body["bybit_ws_connected"] is None
    assert body["market_orderbook_stale"] == {}
