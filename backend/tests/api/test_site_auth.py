"""Whole-site session contract on real PostgreSQL, including the market socket."""

import asyncio
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest
import pytest_asyncio
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from pydantic import SecretStr
from sqlalchemy import delete
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from src.api.v1.auth import router as auth_router
from src.api.v1.stream import router as stream_router
from src.core.settings import AuthSettings, get_settings
from src.db.base import Base
from src.db.models import AdminSessionRecord
from src.dependencies.auth import SESSION_COOKIE, get_auth_service
from src.exceptions import AppError
from src.infrastructure.persistence.repositories.admin_sessions import AdminSessionRepository
from src.main import app, app_error_handler
from src.services.auth import AdminAuthService, NotAuthenticatedError, hash_password
from starlette.testclient import TestClient
from starlette.websockets import WebSocketDisconnect
from tests.api.test_stream_ws import _collect_until, _event, _make_hub

_PASSWORD = "site access test password"
_PASSWORD_HASH = hash_password(_PASSWORD)
_HTTP_ORIGIN = "http://198.51.100.10:8080"
_WS_URL = "ws://198.51.100.10:8080/api/v1/stream"


def _settings() -> AuthSettings:
    return AuthSettings(
        _env_file=None,
        admin_password_hash=SecretStr(_PASSWORD_HASH),
        session_seconds=60,
        session_recheck_seconds=0.05,
        allow_insecure_http=False,
    )


def _credentials() -> dict[str, str]:
    return {"username": "admin", "password": _PASSWORD}


def test_http_opt_in_is_disabled_by_default(monkeypatch):
    monkeypatch.delenv("AUTH_ALLOW_INSECURE_HTTP", raising=False)
    assert AuthSettings(_env_file=None).allow_insecure_http is False


@pytest_asyncio.fixture
async def site_auth(session_factory, db_session, monkeypatch):
    settings = _settings()
    monkeypatch.setattr(get_settings(), "auth", settings)
    clock = [datetime.now(UTC)]
    auth = AdminAuthService(
        session_factory,
        settings,
        repository_factory=AdminSessionRepository,
        utc_now=lambda: clock[0],
    )
    app.dependency_overrides[get_auth_service] = lambda: auth
    async with AsyncClient(transport=ASGITransport(app=app), base_url="https://test") as client:
        yield SimpleNamespace(client=client, auth=auth, settings=settings, clock=clock)
    app.dependency_overrides.pop(get_auth_service, None)


@pytest.mark.parametrize(
    "path",
    [
        "/api/v1/market/instruments",
        "/api/v1/market/BTCUSDT/ticker",
        "/api/v1/market/BTCUSDT/candles",
        "/api/v1/market/BTCUSDT/orderbook",
        "/api/v1/market/BTCUSDT/trades",
        "/api/v1/exchange/status",
        "/api/v1/stream/metrics",
    ],
)
async def test_market_http_endpoints_require_session(site_auth, path):
    response = await site_auth.client.get(path)
    assert response.status_code == 401


@pytest.mark.parametrize(
    "scheme,allow_http",
    [
        ("http", False),
        ("http", True),
        ("https", False),
        ("https", True),
    ],
)
async def test_ip_login_requires_explicit_http_opt_in_for_cookie_persistence(
    site_auth,
    scheme,
    allow_http,
):
    site_auth.settings.allow_insecure_http = allow_http
    origin = f"{scheme}://198.51.100.10:8080"
    async with AsyncClient(transport=ASGITransport(app=app), base_url=origin) as client:
        response = await client.post(
            "/api/v1/auth/login",
            json=_credentials(),
            headers={"origin": origin},
        )
        assert response.status_code == 200
        root_cookie = next(
            value for value in response.headers.get_list("set-cookie") if "Path=/;" in value
        )
        secure = scheme == "https" or not allow_http
        assert ("Secure" in root_cookie) is secure
        assert "HttpOnly" in root_cookie and "SameSite=strict" in root_cookie
        assert any(
            "Path=/api/v1;" in value and "Max-Age=0" in value
            for value in response.headers.get_list("set-cookie")
        )
        session = await client.get("/api/v1/auth/session")
        assert session.status_code == (200 if scheme == "https" or allow_http else 401)


async def test_site_cookie_reaches_root_and_logout_clears_both_paths(site_auth):
    client = site_auth.client
    login = await client.post(
        "/api/v1/auth/login",
        json=_credentials(),
        headers={"origin": "https://test"},
    )
    token = client.cookies.get(SESSION_COOKIE)
    assert token in client.build_request("GET", "/").headers["cookie"]
    assert (await client.get("/api/v1/stream/metrics")).status_code == 200
    response = await client.post(
        "/api/v1/auth/logout",
        headers={"origin": "https://test", "x-csrf-token": login.json()["csrf_token"]},
    )
    assert response.status_code == 204
    deleted = response.headers.get_list("set-cookie")
    assert any("Path=/;" in cookie and "Max-Age=0" in cookie for cookie in deleted)
    assert any("Path=/api/v1;" in cookie and "Max-Age=0" in cookie for cookie in deleted)
    assert SESSION_COOKIE not in client.cookies
    with pytest.raises(NotAuthenticatedError):
        await site_auth.auth.authenticate(token)
    assert (await client.get("/api/v1/stream/metrics")).status_code == 401


async def test_login_replaces_and_revokes_legacy_api_cookie(site_auth):
    client = site_auth.client
    await client.post(
        "/api/v1/auth/login",
        json=_credentials(),
        headers={"origin": "https://test"},
    )
    cookie = next(cookie for cookie in client.cookies.jar if cookie.name == SESSION_COOKIE)
    old_token = cookie.value
    client.cookies.clear()
    client.cookies.set(SESSION_COOKIE, old_token, domain=cookie.domain, path="/api/v1")
    response = await client.post(
        "/api/v1/auth/login",
        json=_credentials(),
        headers={"origin": "https://test"},
    )
    assert response.status_code == 200
    cookies = [cookie for cookie in client.cookies.jar if cookie.name == SESSION_COOKIE]
    assert len(cookies) == 1 and cookies[0].path == "/" and cookies[0].value != old_token
    with pytest.raises(NotAuthenticatedError):
        await site_auth.auth.authenticate(old_token)


async def test_http_ip_login_and_logout_reject_foreign_origin_and_invalid_csrf(site_auth):
    site_auth.settings.allow_insecure_http = True
    async with AsyncClient(transport=ASGITransport(app=app), base_url=_HTTP_ORIGIN) as client:
        assert (
            await client.post(
                "/api/v1/auth/login",
                json=_credentials(),
                headers={"origin": "http://evil.invalid"},
            )
        ).status_code == 403
        login = await client.post(
            "/api/v1/auth/login",
            json=_credentials(),
            headers={"origin": _HTTP_ORIGIN},
        )
        assert login.status_code == 200
        for headers in (
            {"origin": _HTTP_ORIGIN},
            {"origin": _HTTP_ORIGIN, "x-csrf-token": "wrong"},
            {"origin": "http://evil.invalid", "x-csrf-token": login.json()["csrf_token"]},
        ):
            assert (await client.post("/api/v1/auth/logout", headers=headers)).status_code == 403
        assert (await client.get("/api/v1/auth/session")).status_code == 200


@pytest.fixture
def site_ws(postgres_url, monkeypatch):
    settings = _settings()
    settings.allow_insecure_http = True
    monkeypatch.setattr(get_settings(), "auth", settings)
    # More open sockets than pool capacity must not occupy DB connections.
    engine = create_async_engine(postgres_url, pool_size=1, max_overflow=0, pool_timeout=0.1)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    clock = [datetime.now(UTC)]
    auth = AdminAuthService(
        sessions,
        settings,
        repository_factory=AdminSessionRepository,
        utc_now=lambda: clock[0],
    )
    site = FastAPI()
    site.include_router(auth_router)
    site.include_router(stream_router)
    site.add_exception_handler(AppError, app_error_handler)
    hub = _make_hub()
    site.state.stream_hub = hub
    site.state.admin_auth = auth

    async def prepare():
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)

    async def cleanup():
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)
            await connection.execute(delete(AdminSessionRecord))
        await engine.dispose()

    with TestClient(site, base_url=_HTTP_ORIGIN) as client:
        client.portal.call(prepare)
        try:
            yield SimpleNamespace(client=client, auth=auth, clock=clock, hub=hub, sessions=sessions)
        finally:
            client.portal.call(cleanup)


@pytest.mark.parametrize(
    "origin,code",
    [
        (_HTTP_ORIGIN, 4401),
        ("http://untrusted.invalid", 4403),
        (None, 4403),
    ],
)
def test_anonymous_or_foreign_origin_socket_is_denied_before_accept(site_ws, origin, code):
    headers = {"origin": origin} if origin else {}
    with (
        pytest.raises(WebSocketDisconnect) as error,
        site_ws.client.websocket_connect(_WS_URL, headers=headers),
    ):
        pass
    assert error.value.code == code
    assert site_ws.hub.broadcaster.subscriber_count == 0


def _ws_login(client):
    response = client.post(
        "/api/v1/auth/login",
        json=_credentials(),
        headers={"origin": _HTTP_ORIGIN},
    )
    assert response.status_code == 200
    return {"origin": _HTTP_ORIGIN, "x-csrf-token": response.json()["csrf_token"]}


def test_ip_socket_delivers_data_without_holding_db_pool_and_logout_revokes(site_ws):
    env = site_ws
    headers = _ws_login(env.client)
    with (
        env.client.websocket_connect(_WS_URL, headers=headers) as first,
        env.client.websocket_connect(_WS_URL, headers=headers) as second,
    ):
        for websocket in (first, second):
            rows = _collect_until(websocket, lambda values: values[-1].get("msg") == "snapshot_end")
            assert any(row.get("type") == "market.ticker" for row in rows)
        assert env.client.get("/api/v1/auth/session").status_code == 200
        env.client.portal.call(env.hub.broadcaster.publish, _event("BTCUSDT", "65001", "live"))
        assert first.receive_json()["event_id"] == "live"
        assert second.receive_json()["event_id"] == "live"
        assert env.client.post("/api/v1/auth/logout", headers=headers).status_code == 204
        for websocket in (first, second):
            with pytest.raises(WebSocketDisconnect) as error:
                _collect_until(websocket, lambda values: False)
            assert error.value.code == 4401
    assert env.hub.broadcaster.subscriber_count == 0


def test_open_socket_closes_after_server_session_expiry(site_ws):
    env = site_ws
    headers = _ws_login(env.client)
    with env.client.websocket_connect(_WS_URL, headers=headers) as websocket:
        _collect_until(websocket, lambda values: values[-1].get("msg") == "snapshot_end")
        env.clock[0] += timedelta(seconds=61)
        with pytest.raises(WebSocketDisconnect) as error:
            _collect_until(websocket, lambda values: False)
        assert error.value.code == 4401


def test_logout_interrupts_initial_snapshot_before_any_data_leaves(site_ws, monkeypatch):
    env = site_ws
    headers = _ws_login(env.client)

    async def blocked_snapshot(symbols):
        await asyncio.Event().wait()

    monkeypatch.setattr(env.hub, "build_snapshot", blocked_snapshot)
    with env.client.websocket_connect(_WS_URL, headers=headers) as websocket:
        assert websocket.receive_json()["msg"] == "subscribed"
        assert env.client.post("/api/v1/auth/logout", headers=headers).status_code == 204
        with pytest.raises(WebSocketDisconnect) as error:
            websocket.receive_json()
        assert error.value.code == 4401


def test_socket_and_http_fail_closed_when_session_storage_disappears(site_ws):
    env = site_ws
    headers = _ws_login(env.client)
    with env.client.websocket_connect(_WS_URL, headers=headers) as websocket:
        _collect_until(websocket, lambda values: values[-1].get("msg") == "snapshot_end")

        async def drop_sessions():
            async with env.sessions() as session:
                connection = await session.connection()
                await connection.run_sync(AdminSessionRecord.__table__.drop)
                await session.commit()

        env.client.portal.call(drop_sessions)
        assert env.client.get("/api/v1/auth/session").status_code == 503
        with pytest.raises(WebSocketDisconnect) as error:
            _collect_until(websocket, lambda values: False)
        assert error.value.code == 1013

    # Restore the shared schema for later tests and normal fixture cleanup.
    async def restore_sessions():
        async with env.sessions() as session:
            connection = await session.connection()
            await connection.run_sync(AdminSessionRecord.__table__.create)
            await session.commit()

    env.client.portal.call(restore_sessions)
