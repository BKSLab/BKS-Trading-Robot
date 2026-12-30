"""The private observation route reads cache only and requires admin auth."""

import pytest
from httpx import ASGITransport, AsyncClient
from src.dependencies.account_observation import get_account_observation
from src.dependencies.auth import get_auth_service
from src.main import app
from src.services.account_observation import AccountObservationService
from tests.api.auth_helpers import AUTH_HEADERS, authenticated_service


@pytest.fixture(autouse=True)
def auth_and_cleanup():
    app.dependency_overrides[get_auth_service] = authenticated_service
    yield
    app.dependency_overrides.clear()


async def test_observation_requires_session():
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/api/v1/account/observation")
    assert response.status_code == 401
    assert response.headers["cache-control"] == "no-store"


async def test_disabled_cached_snapshot_and_no_mutation_routes():
    service = AccountObservationService()
    app.dependency_overrides[get_account_observation] = lambda: service
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test", headers=AUTH_HEADERS
    ) as client:
        response = await client.get("/api/v1/account/observation")
        command = await client.post("/api/v1/account/observation", json={"enabled": True})
    assert response.status_code == 200
    assert response.json()["enabled"] is False
    assert response.json()["status"] == "disabled"
    assert response.json()["execution_allowed"] is False
    assert response.json()["environment"] == "live"
    assert command.status_code == 405


async def test_missing_keys_reports_unavailable_and_is_not_empty_success():
    service = AccountObservationService(enabled=True)
    app.dependency_overrides[get_account_observation] = lambda: service
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test", headers=AUTH_HEADERS
    ) as client:
        response = await client.get("/api/v1/account/observation")
    assert response.status_code == 200
    assert response.json()["status"] == "unavailable"
    assert response.json()["is_stale"] is True
    assert response.json()["error_code"] == "OBSERVATION_KEYS_MISSING"
    assert response.json()["last_sync"] is None
