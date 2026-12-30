"""Private context REST/WS and real-PG source commands; no external requests."""

import asyncio
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from fastapi import FastAPI
from fastapi.exceptions import RequestValidationError
from httpx import ASGITransport, AsyncClient
from pydantic import SecretStr
from sqlalchemy import func, select
from src.api.v1.auth import router as auth_router
from src.api.v1.context import router as context_router
from src.core.settings import AuthSettings
from src.db.models import ContextSourceRecord, TradingAuditRecord
from src.dependencies.auth import get_auth_service
from src.dependencies.context import (
    get_context_service,
    get_context_ws_auth,
    get_context_ws_service,
)
from src.domain.context import ContextSnapshot
from src.domain.context.fetch import FetchBatch, FetchedDocument, RawSourceItem
from src.domain.context.pipeline import ContextHealth
from src.exceptions import AppError
from src.exceptions.context import NewsFetchError
from src.infrastructure.news import FetchPolicy, NewsFetcher
from src.infrastructure.news.network import URLPolicy
from src.infrastructure.news.source_admin import SourceAdminPolicy
from src.infrastructure.news.source_registry import SourceAdapterRegistry
from src.infrastructure.persistence.repositories.admin_sessions import AdminSessionRepository
from src.infrastructure.persistence.repositories.context_api import ContextAdminRepository
from src.main import app_error_handler, validation_error_handler
from src.services.auth import AdminAuthService, hash_password
from src.services.context_api import ContextApiService
from src.services.ports.context import SourceAdapter
from src.services.ports.context_api import ContextQueries

_NOW = datetime.now(UTC)
_PASSWORD = "context api test password"
_HASH = hash_password(_PASSWORD)
_ORIGIN = {"Origin": "https://test"}


class _Resolver:
    async def resolve(self, host: str, port: int) -> tuple[str, ...]:
        return ("93.184.216.34",)


def _body(**changes):
    return {
        "name": "Synthetic feed",
        "kind": "json_api",
        "url": "https://source.example/feed",
        "poll_interval_seconds": 600,
        **changes,
    }


@pytest_asyncio.fixture
async def context_api(session_factory, db_session):
    clock = [_NOW]
    fetcher = NewsFetcher(FetchPolicy(max_attempts=1))
    registry = SourceAdapterRegistry(fetcher)
    access = SourceAdminPolicy(URLPolicy(_Resolver()), registry, max_config_bytes=1024)
    queries = AsyncMock(spec=ContextQueries)
    queries.list_events.return_value = []
    queries.list_trends.return_value = []
    queries.list_snapshots.return_value = []
    queries.latest_snapshot.return_value = None
    queries.get_snapshot.return_value = None
    queries.list_updates.return_value = []
    queries.source_health.return_value = ContextHealth(
        overall="insufficient_data", limitations=["sources_disabled"]
    )
    checker = AsyncMock(spec=SourceAdapter)
    checker.fetch.return_value = FetchBatch(
        FetchedDocument("https://source.example/feed", b"[]", 200, _NOW),
        (RawSourceItem("https://source.example/item", external_id="one"),),
    )
    service = ContextApiService(
        session_factory,
        ContextAdminRepository,
        access,
        checker,
        queries,
        check_cooldown=timedelta(seconds=15),
        utc_now=lambda: clock[0],
    )
    auth = AdminAuthService(
        session_factory,
        AuthSettings(_env_file=None, admin_password_hash=SecretStr(_HASH), session_seconds=60),
        repository_factory=AdminSessionRepository,
        utc_now=lambda: clock[0],
    )
    app = FastAPI()
    app.include_router(auth_router)
    app.include_router(context_router)
    app.add_exception_handler(AppError, app_error_handler)
    app.add_exception_handler(RequestValidationError, validation_error_handler)
    app.dependency_overrides[get_auth_service] = lambda: auth
    app.dependency_overrides[get_context_service] = lambda: service
    app.dependency_overrides[get_context_ws_service] = lambda: service
    app.dependency_overrides[get_context_ws_auth] = lambda: auth
    async with AsyncClient(transport=ASGITransport(app=app), base_url="https://test") as client:
        yield SimpleNamespace(
            client=client,
            app=app,
            service=service,
            checker=checker,
            queries=queries,
            clock=clock,
            db=db_session,
            sessions=session_factory,
            auth=auth,
        )
    await fetcher.aclose()


async def _login(env):
    response = await env.client.post(
        "/api/v1/auth/login", json={"username": "admin", "password": _PASSWORD}, headers=_ORIGIN
    )
    assert response.status_code == 200
    return {**_ORIGIN, "X-CSRF-Token": response.json()["csrf_token"]}


@pytest.mark.parametrize(
    "path", ["sources", "events", "trends", "snapshot", "snapshots", "snapshots/1", "health"]
)
async def test_context_reads_require_server_side_session(context_api, path) -> None:
    response = await context_api.client.get(f"/api/v1/context/{path}")
    assert response.status_code == 401


@pytest.mark.parametrize(
    ("headers", "status"),
    [
        ({}, 403),
        (_ORIGIN, 403),
        ({"Origin": "https://untrusted.example", "X-CSRF-Token": "bad"}, 403),
    ],
)
async def test_source_mutation_requires_origin_and_csrf(context_api, headers, status) -> None:
    await _login(context_api)
    response = await context_api.client.post(
        "/api/v1/context/sources", json=_body(), headers=headers
    )
    assert response.status_code == status
    assert await context_api.db.scalar(select(func.count()).select_from(ContextSourceRecord)) == 0


async def test_source_crud_check_enable_and_audit_are_real_pg(context_api) -> None:
    env = context_api
    headers = await _login(env)
    response = await env.client.post("/api/v1/context/sources", json=_body(), headers=headers)
    assert response.status_code == 201, response.text
    source_id = response.json()["source"]["id"]
    assert not response.json()["source"]["enabled"]
    enabled = await env.client.patch(
        f"/api/v1/context/sources/{source_id}", json={"enabled": True}, headers=headers
    )
    assert enabled.status_code == 422
    checked = await env.client.post(f"/api/v1/context/sources/{source_id}/check", headers=headers)
    assert checked.status_code == 200 and checked.json()["status"] == "healthy"
    assert checked.json()["item_count"] == 1 and "body" not in checked.json()
    enabled = await env.client.patch(
        f"/api/v1/context/sources/{source_id}", json={"enabled": True}, headers=headers
    )
    assert enabled.status_code == 200 and enabled.json()["source"]["enabled"]
    listing = await env.client.get("/api/v1/context/sources?limit=1&offset=0")
    assert len(listing.json()["items"]) == 1
    actions = (await env.db.scalars(select(TradingAuditRecord.action))).all()
    assert actions == [
        "context_source_create",
        "context_source_check_started",
        "context_source_check_finished",
        "context_source_update",
    ]
    env.checker.fetch.assert_awaited_once()


@pytest.mark.parametrize(
    "changes",
    [
        {"url": "http://127.0.0.1/feed"},
        {"url": "http://169.254.169.254/metadata"},
        {"url": "https://source.example/feed?arbitrary_token=do-not-return-this"},
        {"url": "https://admin:do-not-return-this@source.example/feed"},
        {"credential_ref": "OWNER_SECRET_DO_NOT_RESOLVE"},
        {"parser_config": {"headers": {"Authorization": "do-not-return-this"}}},
        {"enabled": True},
        {"api_key": "do-not-return-this"},
    ],
)
async def test_unsafe_source_input_is_rejected_without_echo_or_fetch(context_api, changes) -> None:
    env = context_api
    headers = await _login(env)
    response = await env.client.post(
        "/api/v1/context/sources", json=_body(**changes), headers=headers
    )
    assert response.status_code == 422
    assert "do-not-return-this" not in response.text
    env.checker.fetch.assert_not_called()
    assert await env.db.scalar(select(func.count()).select_from(ContextSourceRecord)) == 0


@pytest.mark.parametrize(
    "url",
    [
        "https://admin:legacy-secret@source.example/feed?customToken=legacy-secret",
        "javascript:legacy-secret",
    ],
)
async def test_legacy_secret_config_is_redacted_and_can_be_disabled(context_api, url) -> None:
    env = context_api
    record = ContextSourceRecord(
        name="Legacy",
        kind="json_api",
        enabled=True,
        url=url,
        parser_config={"headers": {"Authorization": "legacy-secret"}},
        credential_ref="legacy-secret",
        poll_interval_seconds=600,
        last_error="legacy-secret",
    )
    env.db.add(record)
    await env.db.commit()
    headers = await _login(env)
    response = await env.client.get("/api/v1/context/sources")
    assert "legacy-secret" not in response.text
    assert response.json()["items"][0]["config_redacted"]
    disabled = await env.client.patch(
        f"/api/v1/context/sources/{record.id}", json={"enabled": False}, headers=headers
    )
    assert disabled.status_code == 200 and not disabled.json()["source"]["enabled"]


async def test_publisher_selectors_are_displayed_while_unknown_and_secret_config_is_redacted(
    context_api,
) -> None:
    selectors = (
        "coindesk_rss",
        "the_block_rss",
        "cointelegraph_rss",
        "decrypt_rss",
        "forklog_rss",
    )
    records = [
        ContextSourceRecord(
            name=selector,
            kind="rss",
            url="https://source.example/feed",
            parser_config={"adapter": selector},
            poll_interval_seconds=600,
        )
        for selector in selectors
    ]
    for name, selector in (
        ("Unknown publisher", "unknown-private-selector"),
        ("Known publisher with legacy extras", "coindesk_rss"),
    ):
        records.append(
            ContextSourceRecord(
                name=name,
                kind="rss",
                url="https://user:legacy-secret@source.example/feed?token=legacy-secret",
                parser_config={
                    "adapter": selector,
                    "headers": {"Authorization": "legacy-secret"},
                },
                credential_ref="legacy-secret",
                last_error="legacy-secret",
                poll_interval_seconds=600,
            )
        )
    context_api.db.add_all(records)
    await context_api.db.commit()
    await _login(context_api)
    response = await context_api.client.get("/api/v1/context/sources")

    assert response.status_code == 200
    assert "legacy-secret" not in response.text
    assert "unknown-private-selector" not in response.text
    items = {item["name"]: item for item in response.json()["items"]}
    for selector in selectors:
        assert items[selector]["parser_config"] == {"adapter": selector}
        assert not items[selector]["config_redacted"]
    assert items["Unknown publisher"]["parser_config"] == {}
    known_legacy = items["Known publisher with legacy extras"]
    assert known_legacy["parser_config"] == {"adapter": "coindesk_rss"}
    for item in (items["Unknown publisher"], known_legacy):
        assert item["config_redacted"]
        assert item["url"] == "https://source.example/feed"
        assert item["credential_ref"] is None
        assert item["last_error"] == "source_error"


async def test_duplicate_source_name_is_conflict_and_rolls_back(context_api) -> None:
    env = context_api
    headers = await _login(env)
    assert (
        await env.client.post("/api/v1/context/sources", json=_body(), headers=headers)
    ).status_code == 201
    duplicate = await env.client.post("/api/v1/context/sources", json=_body(), headers=headers)
    assert duplicate.status_code == 409
    assert await env.db.scalar(select(func.count()).select_from(ContextSourceRecord)) == 1


async def test_source_check_cooldown_prevents_duplicate_network_call(context_api) -> None:
    env = context_api
    headers = await _login(env)
    created = await env.client.post("/api/v1/context/sources", json=_body(), headers=headers)
    source_id = created.json()["source"]["id"]
    assert (
        await env.client.post(f"/api/v1/context/sources/{source_id}/check", headers=headers)
    ).status_code == 200
    assert (
        await env.client.post(f"/api/v1/context/sources/{source_id}/check", headers=headers)
    ).status_code == 429
    assert env.checker.fetch.await_count == 1


async def test_check_result_is_discarded_when_owner_changes_source(context_api) -> None:
    env = context_api
    headers = await _login(env)
    created = await env.client.post("/api/v1/context/sources", json=_body(), headers=headers)
    source_id = created.json()["source"]["id"]
    started, proceed = asyncio.Event(), asyncio.Event()
    original = env.checker.fetch.return_value

    async def fetch(source, since=None):
        started.set()
        await asyncio.wait_for(proceed.wait(), 2)
        return original

    env.checker.fetch.side_effect = fetch
    checking = asyncio.create_task(
        env.client.post(f"/api/v1/context/sources/{source_id}/check", headers=headers)
    )
    await asyncio.wait_for(started.wait(), 2)
    changed = await env.client.patch(
        f"/api/v1/context/sources/{source_id}",
        json={"url": "https://source.example/new"},
        headers=headers,
    )
    assert changed.status_code == 200
    proceed.set()
    result = await asyncio.wait_for(checking, 2)
    assert result.status_code == 409
    listing = await env.client.get("/api/v1/context/sources")
    assert listing.json()["items"][0]["health_status"] == "unavailable"
    assert listing.json()["items"][0]["last_success_at"] is None


async def test_empty_context_has_explicit_unavailable_state(context_api) -> None:
    env = context_api
    await _login(env)
    response = await env.client.get("/api/v1/context/snapshot?symbol=BTCUSDT")
    assert response.status_code == 200 and response.json()["status"] == "unavailable"
    assert response.json()["snapshot"] is None and response.json()["is_stale"]
    response = await env.client.get("/api/v1/context/health")
    assert response.json()["health"]["overall"] == "insufficient_data"
    assert response.json()["snapshot_status"] == "unavailable"


async def test_snapshot_history_detail_and_stale_state(context_api) -> None:
    env = context_api
    await _login(env)
    snapshot = ContextSnapshot(
        id=1,
        as_of=_NOW - timedelta(hours=1),
        valid_until=_NOW - timedelta(minutes=30),
        symbols=["BTCUSDT"],
        payload={"health": {"overall": "ok"}, "limitations": []},
    )
    env.queries.latest_snapshot.return_value = snapshot
    env.queries.get_snapshot.return_value = snapshot
    env.queries.list_snapshots.return_value = [snapshot]
    response = await env.client.get("/api/v1/context/snapshot")
    assert response.json()["status"] == "stale" and response.json()["is_stale"]
    assert (await env.client.get("/api/v1/context/snapshots/1")).json()["snapshot"]["id"] == 1
    assert len((await env.client.get("/api/v1/context/snapshots")).json()["items"]) == 1


async def test_context_filters_and_future_boundary_validation(context_api) -> None:
    env = context_api
    await _login(env)
    response = await env.client.get("/api/v1/context/events?symbol=ETHUSDT&limit=2&offset=1")
    assert response.status_code == 200 and response.json()["items"] == []
    env.queries.list_events.assert_awaited_once_with(
        symbol="ETHUSDT", since=None, as_of=_NOW, limit=2, offset=1
    )
    assert (await env.client.get("/api/v1/context/trends?window=6h")).status_code == 200
    response = await env.client.get(
        "/api/v1/context/events", params={"as_of": (_NOW + timedelta(days=1)).isoformat()}
    )
    assert response.status_code == 422


async def test_source_check_real_failure_is_honest_and_durable(context_api) -> None:
    env = context_api
    headers = await _login(env)
    created = await env.client.post("/api/v1/context/sources", json=_body(), headers=headers)
    source_id = created.json()["source"]["id"]
    env.checker.fetch.side_effect = NewsFetchError("http_403")
    response = await env.client.post(f"/api/v1/context/sources/{source_id}/check", headers=headers)
    assert response.status_code == 200 and response.json()["status"] == "unavailable"
    assert response.json()["http_status"] == 403 and response.json()["error_code"] == "http_403"
    listing = await env.client.get("/api/v1/context/sources")
    assert listing.json()["items"][0]["health_status"] == "unavailable"


async def test_context_rest_recovers_durable_pipeline_events_and_snapshot(context_api) -> None:
    from src.domain.context.pipeline import ContextPolicy
    from src.services.context_normalization import EventNormalizationService
    from src.services.context_snapshot import ContextPipelineReadService, MarketContextService
    from tests.integration.test_context_pipeline import T0, raw, repositories, source

    env = context_api
    env.clock[0] = T0 + timedelta(hours=1)
    await _login(env)
    identifier = await source(env.sessions)
    await raw(env.sessions, identifier, at=T0)
    await raw(
        env.sessions,
        identifier,
        external_id="future",
        at=T0 + timedelta(hours=2),
        title="Future unobserved story",
        url="https://news.example/future",
    )
    factory = repositories(env.sessions)
    policy = ContextPolicy()
    await EventNormalizationService(factory, policy).normalize_pending()
    snapshot = await MarketContextService(
        factory, policy, utc_now=lambda: env.clock[0]
    ).build_snapshot(["BTCUSDT"], T0)
    env.service.queries = ContextPipelineReadService(factory, policy, utc_now=lambda: env.clock[0])
    events = await env.client.get("/api/v1/context/events?symbol=BTCUSDT")
    assert events.status_code == 200 and len(events.json()["items"]) == 1
    event = events.json()["items"][0]
    assert event["event"]["title"] == "Bitcoin network reports a scheduled maintenance window"
    assert len(event["evidence"]) == 1 and event["revision_id"] is not None
    assert "utm_source" not in event["canonical_url"]
    detail = await env.client.get(f"/api/v1/context/snapshots/{snapshot.id}")
    assert detail.status_code == 200 and detail.json()["snapshot"]["id"] == snapshot.id
    assert "Future unobserved story" not in detail.text
    assert detail.json()["is_stale"]
    assert len((await env.client.get("/api/v1/context/snapshots")).json()["items"]) == 1
    health = await env.client.get("/api/v1/context/health")
    assert health.status_code == 200 and health.json()["latest_snapshot_at"] is not None
