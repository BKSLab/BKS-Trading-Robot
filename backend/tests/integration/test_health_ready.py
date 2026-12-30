"""Integration smoke tests: health endpoints against a real PostgreSQL."""

from unittest.mock import AsyncMock

from httpx import AsyncClient
from src.dependencies.services import get_health_service
from src.main import app
from src.services.health_service import HealthService


async def test_health_ready_returns_200_when_database_is_up(client: AsyncClient) -> None:
    response = await client.get("/health/ready")

    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "ready"
    assert body["database"] == "ok"
    assert body["trading_mode"] == "paper"


async def test_health_ready_returns_503_when_database_is_down(
    client: AsyncClient,
) -> None:
    broken_service = AsyncMock(spec=HealthService)
    broken_service.database_is_up.return_value = False

    app.dependency_overrides[get_health_service] = lambda: broken_service
    try:
        response = await client.get("/health/ready")
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 503
    body = response.json()
    assert body["status"] == "not_ready"
    assert body["database"] == "unavailable"
