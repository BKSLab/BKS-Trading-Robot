"""Private LLM commands enforce the same cookie, Origin and CSRF contract as trading UI."""

from decimal import Decimal
from types import SimpleNamespace

import pytest
import pytest_asyncio
from fastapi import FastAPI
from fastapi.exceptions import RequestValidationError
from httpx import ASGITransport, AsyncClient
from pydantic import SecretStr
from src.api.v1.auth import router as auth_router
from src.api.v1.llm import router as llm_router
from src.core.settings import AuthSettings
from src.dependencies.auth import get_auth_service
from src.dependencies.llm import get_llm_service
from src.exceptions import AppError
from src.infrastructure.persistence.repositories.admin_sessions import AdminSessionRepository
from src.infrastructure.persistence.repositories.llm import LlmRepository
from src.main import app_error_handler, validation_error_handler
from src.services.auth import AdminAuthService, hash_password
from src.services.llm import LlmService

pytest_plugins = ["tests.integration.test_llm_pipeline"]

_PASSWORD = "LLM API test password"
_HASH = hash_password(_PASSWORD)
_ORIGIN = {"Origin": "https://test"}


@pytest_asyncio.fixture
async def llm_api(llm_env):
    env = llm_env
    auth = AdminAuthService(
        env.sessions,
        AuthSettings(_env_file=None, admin_password_hash=SecretStr(_HASH)),
        repository_factory=AdminSessionRepository,
        utc_now=lambda: env.clock[0],
    )
    app = FastAPI()
    app.include_router(auth_router)
    app.include_router(llm_router)
    app.add_exception_handler(AppError, app_error_handler)
    app.add_exception_handler(RequestValidationError, validation_error_handler)
    app.dependency_overrides[get_auth_service] = lambda: auth
    app.dependency_overrides[get_llm_service] = lambda: env.service
    async with AsyncClient(transport=ASGITransport(app=app), base_url="https://test") as client:
        yield SimpleNamespace(client=client, env=env, app=app)


async def _login(api):
    response = await api.client.post(
        "/api/v1/auth/login", json={"username": "admin", "password": _PASSWORD}, headers=_ORIGIN
    )
    assert response.status_code == 200, response.text
    return _ORIGIN | {"X-CSRF-Token": response.json()["csrf_token"]}


async def _post(api, headers=None, **extra):
    return await api.client.post(
        "/api/v1/llm/runs",
        json={"snapshot_id": api.env.snapshot.id, "symbol": "BTCUSDT"} | extra,
        headers=headers,
    )


@pytest.mark.parametrize("path", ["/config", "/runs", "/runs/missing"])
async def test_llm_data_is_private(llm_api, path):
    assert (await llm_api.client.get("/api/v1/llm" + path)).status_code == 401


async def test_create_requires_admin_origin_and_csrf(llm_api):
    api = llm_api
    assert (await _post(api, _ORIGIN)).status_code == 401
    headers = await _login(api)
    assert (await _post(api, _ORIGIN)).status_code == 403
    assert (await _post(api, {"X-CSRF-Token": headers["X-CSRF-Token"]})).status_code == 403
    assert (await _post(api, headers | {"Origin": "https://untrusted.example"})).status_code == 403
    assert await api.env.service.list(20, 0) == [] and not api.env.runner.calls


async def test_create_202_and_durable_replay_are_pollable(llm_api):
    api = llm_api
    headers = await _login(api)
    response = await _post(api, headers)
    assert response.status_code == 202, response.text
    body = response.json()
    assert body["run"]["status"] == "queued" and body["is_replay"] is False
    replay = await _post(api, headers)
    assert replay.status_code == 202 and replay.json()["is_replay"]
    assert replay.json()["run"]["run_id"] == body["run"]["run_id"]
    await api.env.service.run_once("api-worker")
    detail = await api.client.get("/api/v1/llm/runs/" + body["run"]["run_id"])
    assert detail.status_code == 200
    run = detail.json()["run"]
    assert run["status"] == "completed" and run["decision"]["action"] == "buy"
    assert run["execution_allowed"] is False
    assert run["stages"][0]["cost_amount"] is None
    assert Decimal(run["stages"][0]["reserved_amount"]) == 1
    listing = await api.client.get("/api/v1/llm/runs?limit=1&offset=0")
    assert listing.status_code == 200 and listing.json()["environment"] == "paper"
    assert listing.json()["items"] == [run]


async def test_disabled_provider_still_serves_safe_configuration_and_journal(llm_api):
    api = llm_api
    await _login(api)
    settings = api.env.service.settings.model_copy(update={"enabled": False, "api_key": None})
    reader = LlmService(
        api.env.sessions,
        settings,
        repository_factory=LlmRepository,
        environment="paper",
        registry=api.env.runner.registry(),
        configuration_hash=api.env.runner.configuration_hash(),
    )
    api.app.dependency_overrides[get_llm_service] = lambda: reader
    config = await api.client.get("/api/v1/llm/config")
    assert config.status_code == 200
    body = config.json()
    assert body["enabled"] is False and body["configured"] is False
    assert len(body["prompts"]) == 6 and body["limits"]["budget_currency"] == "RUB"
    assert "api_key" not in config.text and "api_url" not in config.text
    assert "synthetic-llm-test-credential" not in config.text
    assert (await api.client.get("/api/v1/llm/runs")).status_code == 200
    assert (await _post(api, await _login(api))).status_code == 503


@pytest.mark.parametrize("query", ["?limit=0", "?limit=51", "?offset=-1", "?offset=10001"])
async def test_journal_pagination_is_bounded(llm_api, query):
    await _login(llm_api)
    assert (await llm_api.client.get("/api/v1/llm/runs" + query)).status_code == 422


async def test_request_rejects_unknown_fields_and_unknown_symbol(llm_api):
    headers = await _login(llm_api)
    assert (await _post(llm_api, headers, actor="someone", execute=True)).status_code == 422
    assert (await _post(llm_api, headers, symbol="DOGEUSDT")).status_code == 422
    assert (await _post(llm_api, headers, snapshot_id=True)).status_code == 422
    assert not llm_api.env.runner.calls


async def test_run_lookup_is_not_found_in_other_environment(llm_api):
    api = llm_api
    headers = await _login(api)
    body = (await _post(api, headers)).json()
    other, _ = api.env.build(environment="demo")
    api.app.dependency_overrides[get_llm_service] = lambda: other
    assert (await api.client.get("/api/v1/llm/runs/" + body["run"]["run_id"])).status_code == 404
