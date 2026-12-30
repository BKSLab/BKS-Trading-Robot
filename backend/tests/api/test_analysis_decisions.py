"""Real PG snapshot->mock->no_trade journals; no LLM, key or execution request."""

import asyncio
import hashlib
import json
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from fastapi import FastAPI
from fastapi.exceptions import RequestValidationError
from httpx import ASGITransport, AsyncClient
from pydantic import SecretStr
from sqlalchemy import delete, func, select, update
from sqlalchemy.exc import IntegrityError
from src.api.v1.analysis import router as analysis_router
from src.api.v1.auth import router as auth_router
from src.api.v1.decisions import router as decisions_router
from src.core.settings import AuthSettings
from src.db.models import ContextJobRecord, OrderIntentRecord, TradingAuditRecord
from src.db.models.analysis import AnalysisRunRecord
from src.db.models.decisions import DecisionRecord, SignalRecord
from src.dependencies.analysis import get_analysis_service, get_decision_queries
from src.dependencies.auth import get_auth_service
from src.domain.analysis import AnalysisPolicy
from src.domain.context.pipeline import ContextPolicy
from src.exceptions import AppError, RepositoryError
from src.exceptions.analysis import AnalysisProviderError
from src.infrastructure.analysis.mock import MockAnalysisAdapter
from src.infrastructure.persistence.repositories.admin_sessions import AdminSessionRepository
from src.infrastructure.persistence.repositories.analysis import AnalysisRepository
from src.infrastructure.persistence.repositories.decisions import DecisionRepository
from src.main import app_error_handler, validation_error_handler
from src.services.analysis import AnalysisService
from src.services.auth import AdminAuthService, hash_password
from src.services.context_normalization import EventNormalizationService
from src.services.context_snapshot import (
    ContextPipelineReadService,
    MarketContextService,
    PromptContextProvider,
)
from src.services.decisions import DecisionQueryService, StrategyEngine
from src.services.ports.analysis import LLMAnalysisPort
from tests.integration.test_context_pipeline import T0, raw, repositories, source

_PASSWORD = "mock analysis test password"
_HASH = hash_password(_PASSWORD)
_ORIGIN = {"Origin": "https://test"}


@pytest_asyncio.fixture
async def analysis_api(session_factory, db_session):
    clock = [T0 + timedelta(seconds=30)]
    identifier = await source(session_factory)
    await raw(session_factory, identifier, at=T0, payload={"published": T0.isoformat()})
    db_session.add(
        ContextJobRecord(
            source_id=identifier,
            status="success",
            started_at=T0 - timedelta(seconds=1),
            finished_at=T0,
            attempts=1,
            latency_ms=10,
        )
    )
    await db_session.commit()
    repos = repositories(session_factory)
    policy = ContextPolicy()
    await EventNormalizationService(repos, policy).normalize_pending()
    snapshot = await MarketContextService(repos, policy, utc_now=lambda: clock[0]).build_snapshot(
        ["BTCUSDT"], T0
    )
    queries = ContextPipelineReadService(repos, policy, utc_now=lambda: clock[0])
    adapter = AsyncMock(spec=LLMAnalysisPort)
    adapter.analyze.side_effect = MockAnalysisAdapter().analyze
    analyses = AnalysisService(
        session_factory,
        AnalysisRepository,
        DecisionRepository,
        queries,
        PromptContextProvider(queries),
        adapter,
        StrategyEngine(),
        AnalysisPolicy(max_input_bytes=65536, max_result_chars=4000, mock_timeout_seconds=0.05),
        environment="paper",
        utc_now=lambda: clock[0],
    )
    decisions = DecisionQueryService(session_factory, DecisionRepository, "paper")
    auth = AdminAuthService(
        session_factory,
        AuthSettings(_env_file=None, admin_password_hash=SecretStr(_HASH)),
        repository_factory=AdminSessionRepository,
        utc_now=lambda: clock[0],
    )
    app = FastAPI()
    for router in (auth_router, analysis_router, decisions_router):
        app.include_router(router)
    app.add_exception_handler(AppError, app_error_handler)
    app.add_exception_handler(RequestValidationError, validation_error_handler)
    app.dependency_overrides[get_auth_service] = lambda: auth
    app.dependency_overrides[get_analysis_service] = lambda: analyses
    app.dependency_overrides[get_decision_queries] = lambda: decisions
    async with AsyncClient(transport=ASGITransport(app=app), base_url="https://test") as client:
        yield SimpleNamespace(
            client=client,
            service=analyses,
            adapter=adapter,
            queries=queries,
            snapshot=snapshot,
            db=db_session,
            sessions=session_factory,
            clock=clock,
            app=app,
        )


async def _login(env):
    result = await env.client.post(
        "/api/v1/auth/login", json={"username": "admin", "password": _PASSWORD}, headers=_ORIGIN
    )
    assert result.status_code == 200
    return {**_ORIGIN, "X-CSRF-Token": result.json()["csrf_token"]}


async def _post(env, headers):
    return await env.client.post(
        "/api/v1/analysis/mock",
        json={"snapshot_id": env.snapshot.id, "symbol": "BTCUSDT"},
        headers=headers,
    )


@pytest.mark.parametrize(
    "path", ["/analysis/runs", "/analysis/runs/missing", "/decisions", "/decisions/missing"]
)
async def test_analysis_and_decision_journals_require_auth(analysis_api, path) -> None:
    assert (await analysis_api.client.get("/api/v1" + path)).status_code == 401


async def test_mock_command_requires_origin_and_csrf(analysis_api) -> None:
    env = analysis_api
    assert (await _post(env, _ORIGIN)).status_code == 401
    await _login(env)
    assert (await _post(env, _ORIGIN)).status_code == 403
    env.adapter.analyze.assert_not_called()
    assert await env.db.scalar(select(func.count()).select_from(AnalysisRunRecord)) == 0


async def test_snapshot_mock_decision_journals_and_replay_are_durable(analysis_api) -> None:
    env = analysis_api
    headers = await _login(env)
    response = await _post(env, headers)
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["mode"] == "mock" and body["execution_allowed"] is False and not body["is_replay"]
    run, decision = body["analysis"], body["decision"]
    encoded_input = json.dumps(
        run["input"], sort_keys=True, separators=(",", ":"), ensure_ascii=True
    ).encode()
    assert run["input_hash"] == hashlib.sha256(encoded_input).hexdigest()
    assert run["mode"] == run["provider"] == "mock" and run["model_id"] is None
    assert (
        run["result"]["status"] == "mock_observation"
        and run["result"]["execution_allowed"] is False
    )
    assert (
        run["snapshot_id"] == env.snapshot.id
        and run["input"]["context"]["input_item_ids"] == env.snapshot.input_item_ids
    )
    assert decision["action"] == "no_trade" and decision["execution_allowed"] is False
    assert decision["engine_mode"] == "stub" and decision["outcome"] == "not_executed"
    assert (
        decision["analysis_run_id"] == run["analysis_run_id"]
        and decision["signal_id"] == body["signal"]["signal_id"]
    )
    assert decision["trace"]["order_intent_id"] is None and decision["trace"]["fill_exec_ids"] == []
    assert decision["trace"]["realized_pnl"] is None
    again = await _post(env, headers)
    assert (
        again.json()["is_replay"]
        and again.json()["analysis"] == run
        and again.json()["decision"] == decision
    )
    assert env.adapter.analyze.await_count == 1
    assert len((await env.client.get("/api/v1/analysis/runs")).json()["items"]) == 1
    assert (await env.client.get("/api/v1/analysis/runs/" + run["analysis_run_id"])).json()[
        "analysis"
    ] == run
    assert len((await env.client.get("/api/v1/decisions")).json()["items"]) == 1
    assert (await env.client.get("/api/v1/decisions/" + decision["decision_id"])).json()[
        "decision"
    ] == decision
    for table in (AnalysisRunRecord, SignalRecord, DecisionRecord):
        assert await env.db.scalar(select(func.count()).select_from(table)) == 1
    assert await env.db.scalar(select(func.count()).select_from(OrderIntentRecord)) == 0
    audit = await env.db.scalar(
        select(TradingAuditRecord).where(TradingAuditRecord.action == "decision_no_trade")
    )
    assert audit.actor == "admin"


async def test_concurrent_same_snapshot_calls_run_mock_once(analysis_api) -> None:
    env = analysis_api
    headers = await _login(env)
    responses = await asyncio.gather(*(_post(env, headers) for _ in range(4)))
    assert all(response.status_code == 200 for response in responses)
    assert len({response.json()["analysis"]["analysis_run_id"] for response in responses}) == 1
    assert sum(not response.json()["is_replay"] for response in responses) == 1
    assert env.adapter.analyze.await_count == 1
    assert await env.db.scalar(select(func.count()).select_from(DecisionRecord)) == 1


@pytest.mark.parametrize(
    "failure", ["empty", "invalid", "command", "permission", "stale", "timeout", "provider"]
)
async def test_bad_analysis_response_always_journals_no_trade(analysis_api, failure) -> None:
    env = analysis_api
    headers = await _login(env)

    async def respond(context):
        result = await MockAnalysisAdapter().analyze(context)
        if failure == "empty":
            return None
        if failure == "invalid":
            return {"summary": "incomplete"}
        if failure == "command":
            return result | {"place_order": "BUY"}
        if failure == "permission":
            return result | {"execution_allowed": True}
        if failure == "stale":
            return result | {"valid_until": (env.clock[0] - timedelta(seconds=1)).isoformat()}
        if failure == "timeout":
            await asyncio.sleep(1)
        raise AnalysisProviderError("Synthetic failure; raw text is not returned.")

    env.adapter.analyze.side_effect = respond
    response = await _post(env, headers)
    assert response.status_code == 200
    body = response.json()
    assert body["analysis"]["result"]["status"] in ("invalid", "failed", "stale")
    assert body["decision"]["action"] == "no_trade" and not body["decision"]["execution_allowed"]
    assert body["is_stale"] and body["analysis"]["error_code"]
    assert await env.db.scalar(select(func.count()).select_from(AnalysisRunRecord)) == 1
    assert await env.db.scalar(select(func.count()).select_from(OrderIntentRecord)) == 0


async def test_expired_snapshot_is_journaled_without_calling_mock(analysis_api) -> None:
    env = analysis_api
    env.clock[0] = env.snapshot.valid_until + timedelta(seconds=1)
    response = await _post(env, await _login(env))
    assert (
        response.status_code == 200 and response.json()["analysis"]["result"]["status"] == "stale"
    )
    env.adapter.analyze.assert_not_called()
    assert response.json()["decision"]["action"] == "no_trade"


async def test_replay_repairs_decision_missing_after_legacy_crash(analysis_api) -> None:
    env = analysis_api
    headers = await _login(env)
    first = (await _post(env, headers)).json()
    await env.db.execute(delete(DecisionRecord))
    await env.db.execute(delete(SignalRecord))
    await env.db.commit()
    repaired = await _post(env, headers)
    assert repaired.status_code == 200 and repaired.json()["is_replay"]
    assert repaired.json()["decision"]["decision_id"] == first["decision"]["decision_id"]
    assert env.adapter.analyze.await_count == 1


async def test_db_constraints_cannot_grant_mock_trade_permission(analysis_api) -> None:
    env = analysis_api
    headers = await _login(env)
    await _post(env, headers)
    with pytest.raises(IntegrityError):
        await env.db.execute(update(DecisionRecord).values(execution_allowed=True))
        await env.db.commit()
    await env.db.rollback()
    with pytest.raises(IntegrityError):
        await env.db.execute(update(AnalysisRunRecord).values(execution_allowed=True))
        await env.db.commit()
    await env.db.rollback()


async def test_mock_input_cannot_override_symbol_or_submit_trading_fields(analysis_api) -> None:
    env = analysis_api
    headers = await _login(env)
    invalid = await env.client.post(
        "/api/v1/analysis/mock",
        json={"snapshot_id": env.snapshot.id, "symbol": "BTCUSDT", "place_order": "BUY"},
        headers=headers,
    )
    assert invalid.status_code == 422
    mismatch = await env.client.post(
        "/api/v1/analysis/mock",
        json={"snapshot_id": env.snapshot.id, "symbol": "ETHUSDT"},
        headers=headers,
    )
    assert mismatch.status_code == 422
    env.adapter.analyze.assert_not_called()


async def test_expired_replay_keeps_original_journal_and_marks_current_ui_stale(
    analysis_api,
) -> None:
    env = analysis_api
    first = (await _post(env, await _login(env))).json()
    env.clock[0] = env.snapshot.valid_until + timedelta(seconds=1)
    replay = (await _post(env, await _login(env))).json()
    assert replay["is_replay"] and replay["analysis"] == first["analysis"]
    assert replay["decision"] == first["decision"] and replay["is_stale"]
    assert env.adapter.analyze.await_count == 1


async def test_decision_write_failure_rolls_back_analysis_and_releases_dedup_lock(
    analysis_api,
) -> None:
    env = analysis_api

    class FaultyDecisionRepository(DecisionRepository):
        async def save(self, signal, decision, *, actor):
            raise RepositoryError("Synthetic decision write failure.")

    original = env.service._decisions
    env.service._decisions = FaultyDecisionRepository
    headers = await _login(env)
    failed = await _post(env, headers)
    assert failed.status_code == 500
    for table in (AnalysisRunRecord, SignalRecord, DecisionRecord, OrderIntentRecord):
        assert await env.db.scalar(select(func.count()).select_from(table)) == 0
    env.service._decisions = original
    retry = await asyncio.wait_for(_post(env, headers), 2)
    assert retry.status_code == 200 and retry.json()["decision"]["action"] == "no_trade"


async def test_analysis_and_decision_reads_cannot_cross_environment(analysis_api) -> None:
    env = analysis_api
    first = (await _post(env, await _login(env))).json()
    env.service.environment = "demo"
    env.app.dependency_overrides[get_decision_queries] = lambda: DecisionQueryService(
        env.sessions, DecisionRepository, "demo"
    )
    assert (await env.client.get("/api/v1/analysis/runs")).json()["items"] == []
    assert (
        await env.client.get("/api/v1/analysis/runs/" + first["analysis"]["analysis_run_id"])
    ).status_code == 404
    assert (await env.client.get("/api/v1/decisions")).json()["items"] == []
    assert (
        await env.client.get("/api/v1/decisions/" + first["decision"]["decision_id"])
    ).status_code == 404


async def test_oversized_snapshot_is_not_sent_to_mock_or_copied_to_analysis_input(
    analysis_api,
) -> None:
    env = analysis_api
    env.service._policy = AnalysisPolicy(
        max_input_bytes=1024, max_result_chars=4000, mock_timeout_seconds=0.05
    )
    response = await _post(env, await _login(env))
    assert response.status_code == 200 and response.json()["analysis"]["input"]["context"] is None
    assert "snapshot_input_exceeds_budget" in response.json()["analysis"]["input"]["limitations"]
    env.adapter.analyze.assert_not_called()
    assert response.json()["decision"]["execution_allowed"] is False


async def test_unhealthy_snapshot_does_not_call_mock_or_allow_trading(analysis_api) -> None:
    env = analysis_api
    source_id = await env.db.scalar(select(ContextJobRecord.source_id).limit(1))
    env.clock[0] += timedelta(seconds=10)
    env.db.add(
        ContextJobRecord(
            source_id=source_id,
            status="failed",
            started_at=env.clock[0] - timedelta(seconds=1),
            finished_at=env.clock[0],
            attempts=1,
            error="fetch_timeout",
        )
    )
    await env.db.commit()
    env.snapshot = await MarketContextService(
        repositories(env.sessions), ContextPolicy(), utc_now=lambda: env.clock[0]
    ).build_snapshot(["BTCUSDT"], env.clock[0])
    response = await _post(env, await _login(env))
    assert response.status_code == 200
    assert response.json()["analysis"]["result"]["status"] == "insufficient_data"
    assert response.json()["decision"]["action"] == "no_trade"
    env.adapter.analyze.assert_not_called()
