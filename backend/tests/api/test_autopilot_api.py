"""Administrator session/CSRF controls with the real durable DEMO coordinator."""

# ruff: noqa: F811 -- pytest fixtures are intentionally imported for reuse.

from types import SimpleNamespace

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from pydantic import SecretStr
from src.core.settings import AuthSettings
from src.dependencies.auth import get_auth_service
from src.dependencies.autopilot import get_autopilot
from src.dependencies.trading import get_trading_runtime
from src.infrastructure.persistence.repositories.admin_sessions import AdminSessionRepository
from src.main import app
from src.services.auth import AdminAuthService
from tests.api.test_trading_runtime_api import PASSWORD_HASH, _login
from tests.integration.test_autopilot_coordinator import autopilot_env as autopilot_env
from tests.integration.test_llm_pipeline import llm_env as llm_env


@pytest_asyncio.fixture
async def autopilot_api(autopilot_env):
    env = autopilot_env
    auth = AdminAuthService(
        env.sessions,
        AuthSettings(
            _env_file=None,
            admin_password_hash=SecretStr(PASSWORD_HASH),
            session_seconds=60,
        ),
        repository_factory=AdminSessionRepository,
        utc_now=lambda: env.clock[0],
    )
    previous = dict(app.dependency_overrides)
    app.dependency_overrides[get_auth_service] = lambda: auth
    app.dependency_overrides[get_autopilot] = lambda: env.autopilot
    app.dependency_overrides[get_trading_runtime] = lambda: SimpleNamespace(is_ready=True)
    try:
        async with AsyncClient(transport=ASGITransport(app=app), base_url="https://test") as client:
            yield SimpleNamespace(**vars(env), client=client)
    finally:
        app.dependency_overrides.clear()
        app.dependency_overrides.update(previous)


async def test_autopilot_status_requires_authenticated_admin(autopilot_api):
    response = await autopilot_api.client.get("/api/v1/autopilot")
    assert response.status_code == 401
    assert await autopilot_api.autopilot.control() is None


@pytest.mark.parametrize("command", ["start", "pause", "resume", "stop"])
@pytest.mark.parametrize("failure", ["auth", "csrf", "origin"])
async def test_autopilot_commands_require_admin_cookie_csrf_and_same_origin(
    autopilot_api,
    command,
    failure,
):
    env = autopilot_api
    headers = {} if failure == "auth" else await _login(env)
    if failure == "csrf":
        headers.pop("X-CSRF-Token")
    elif failure == "origin":
        headers["Origin"] = "https://untrusted.invalid"
    response = await env.client.post("/api/v1/autopilot/" + command, headers=headers)
    assert response.status_code == (401 if failure == "auth" else 403)
    assert await env.autopilot.control() is None
    assert env.execution.prepared == 0 and env.execution.creates == 0


async def test_admin_can_start_pause_resume_stop_and_reads_persisted_run(autopilot_api):
    env = autopilot_api
    headers = await _login(env)
    before = await env.client.get("/api/v1/autopilot")
    assert before.status_code == 200 and before.json()["configured"]
    assert before.json()["control"] is None
    run_id = None
    for command, expected in (
        ("start", "running"),
        ("start", "running"),
        ("pause", "paused"),
        ("resume", "running"),
        ("stop", "stopped"),
    ):
        response = await env.client.post("/api/v1/autopilot/" + command, headers=headers)
        assert response.status_code == 200, response.text
        body = response.json()
        assert body["control"]["status"] == expected
        assert body["control"]["enabled"] == (expected == "running")
        assert (await env.execution.entry_pause_reason() is None) == (expected == "running")
        run_id = run_id or body["control"]["run_id"]
        assert body["control"]["run_id"] == run_id
    assert env.execution.prepared == 1  # duplicate explicit start replays current run
    assert env.execution.pauses == [True, True]
    assert env.execution.creates == 0  # start itself never trades
    invalid_resume = await env.client.post("/api/v1/autopilot/resume", headers=headers)
    assert invalid_resume.status_code == 422


@pytest.mark.parametrize("environment", ["paper", "testnet", "live"])
async def test_start_is_refused_outside_demo_before_preparation(autopilot_api, environment):
    env = autopilot_api
    env.execution.environment = environment
    response = await env.client.post("/api/v1/autopilot/start", headers=await _login(env))
    assert response.status_code == 422
    assert not (await env.client.get("/api/v1/autopilot")).json()["configured"]
    assert env.execution.prepared == 0 and env.execution.creates == 0
    assert await env.autopilot.control() is None


async def test_disabled_feature_refuses_start_and_reports_configuration(autopilot_api):
    env = autopilot_api
    disabled = env.build_autopilot(
        configured_policy=env.policy.model_copy(update={"enabled": False})
    )
    app.dependency_overrides[get_autopilot] = lambda: disabled
    response = await env.client.post("/api/v1/autopilot/start", headers=await _login(env))
    assert response.status_code == 422
    status = (await env.client.get("/api/v1/autopilot")).json()
    assert not status["configured"] and status["policy"]["enabled"] is False
    assert env.execution.prepared == 0 and env.execution.creates == 0


async def test_command_before_start_is_rejected_without_implicit_run(autopilot_api):
    env = autopilot_api
    headers = await _login(env)
    for command in ("pause", "resume", "stop"):
        response = await env.client.post("/api/v1/autopilot/" + command, headers=headers)
        assert response.status_code == 422
    assert await env.autopilot.control() is None


async def test_status_exposes_exact_durable_iteration_and_llm_link(autopilot_api):
    env = autopilot_api
    headers = await _login(env)
    assert (await env.client.post("/api/v1/autopilot/start", headers=headers)).status_code == 200
    await env.autopilot.tick()
    await env.autopilot.tick()
    persisted = (await env.autopilot.history())[0]
    response = await env.client.get("/api/v1/autopilot")
    assert response.status_code == 200
    iteration = response.json()["iterations"][0]
    assert iteration["iteration_id"] == persisted.iteration_id
    assert iteration["snapshot_id"] == env.snapshot.id
    assert iteration["llm_run_id"] == persisted.llm_run_id
    assert iteration["status"] == "awaiting_llm"
    assert env.execution.creates == 0


async def test_start_refuses_lost_runtime_owner(autopilot_api):
    env = autopilot_api
    env.execution.owner = False
    response = await env.client.post("/api/v1/autopilot/start", headers=await _login(env))
    assert response.status_code == 422
    assert await env.autopilot.control() is None
    assert env.execution.creates == 0
