"""Contract tests: HTTP shape of the health endpoints (no database needed)."""

from httpx import ASGITransport, AsyncClient
from src.main import app


async def test_health_live_returns_ok() -> None:
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get("/health/live")

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


async def test_response_includes_correlation_id_header() -> None:
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get("/health/live")

    assert response.headers["X-Correlation-ID"]


async def test_client_correlation_id_is_echoed_back() -> None:
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get(
            "/health/live", headers={"X-Correlation-ID": "test-correlation-id"}
        )

    assert response.headers["X-Correlation-ID"] == "test-correlation-id"
