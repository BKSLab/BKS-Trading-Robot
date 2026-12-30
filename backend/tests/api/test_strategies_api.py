"""Private strategy REST and websocket contracts."""

from datetime import UTC, datetime
from types import SimpleNamespace

import pytest
from fastapi import FastAPI, WebSocketDisconnect
from fastapi.testclient import TestClient
from httpx import ASGITransport, AsyncClient
from pydantic import SecretStr
from src.api.v1.strategies import router
from src.core.settings import AuthSettings
from src.dependencies.auth import get_auth_service
from src.dependencies.db_session import get_session_factory
from src.dependencies.strategies import get_strategy_monitor
from src.domain.strategies.contracts import StrategyStatus
from src.infrastructure.persistence.repositories.admin_sessions import AdminSessionRepository
from src.main import app
from src.schemas.strategies import EvaluationProvenance, StrategyJournalItem
from src.services.auth import AdminAuthService, NotAuthenticatedError
from tests.api.test_trading_runtime_api import PASSWORD_HASH, _login


async def test_strategy_routes_require_admin_and_validate_query_bounds(
    db_session, session_factory, monkeypatch
):
    auth = AdminAuthService(
        session_factory,
        AuthSettings(_env_file=None, admin_password_hash=SecretStr(PASSWORD_HASH)),
        repository_factory=AdminSessionRepository,
    )
    monkeypatch.setitem(app.dependency_overrides, get_session_factory, lambda: session_factory)
    monkeypatch.setitem(app.dependency_overrides, get_auth_service, lambda: auth)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="https://test") as client:
        for suffix in ("", "/evaluations", "/metrics", "/microtrend/parameters"):
            denied = await client.get("/api/v1/strategies" + suffix)
            assert denied.status_code == 401
            assert "no-store" in denied.headers["cache-control"]
        await _login(SimpleNamespace(client=client))
        matrix = await client.get("/api/v1/strategies")
        assert matrix.status_code == 200 and len(matrix.json()["strategies"]) == 8
        params = await client.get("/api/v1/strategies/orderbook_imbalance/parameters")
        assert params.json()["mode"] == "shadow_only"
        history = await client.get(
            "/api/v1/strategies/evaluations?symbol=DOGEUSDT&strategy_id=rebound&status=rejected"
        )
        assert history.status_code == 200 and history.json()["items"] == []
        invalid = await client.get("/api/v1/strategies/evaluations?limit=101")
        assert invalid.status_code == 422


def test_websocket_origin_and_session_precede_publication():
    site = FastAPI()
    site.include_router(router)
    item = StrategyJournalItem(
        id=1,
        strategy_id="microtrend",
        symbol="DOGEUSDT",
        evaluated_at=datetime(2026, 12, 29, tzinfo=UTC),
        status=StrategyStatus.READY,
        event_key="minute-1",
        config_hash="a" * 64,
        data_source="bybit-v1",
        shadow_all_pairs=True,
        provenance=EvaluationProvenance(signal_id="signal-1"),
    )

    async def authenticate(token):
        if token != "mock-valid":
            raise NotAuthenticatedError()

    async def feed(after_id, _limit):
        return [item] if after_id == 0 else []

    site.dependency_overrides[get_auth_service] = lambda: SimpleNamespace(authenticate=authenticate)
    site.dependency_overrides[get_strategy_monitor] = lambda: SimpleNamespace(feed=feed)
    with TestClient(site) as client:
        endpoints = "/ws/strategies?after_id=0"
        for headers, code in (({}, 4403), ({"origin": "http://testserver"}, 4401)):
            with (
                pytest.raises(WebSocketDisconnect) as error,
                client.websocket_connect(endpoints, headers=headers),
            ):
                raise AssertionError("Unauthenticated connection unexpectedly accepted")
            assert error.value.code == code
        client.cookies.set("bks_admin_session", "mock-valid")
        with client.websocket_connect(endpoints, headers={"origin": "http://testserver"}) as socket:
            assert socket.receive_json() == {"type": "strategy.stream.v1", "after_id": 0}
            evaluation = socket.receive_json()
            assert evaluation["type"] == "strategy.evaluation.v1"
            assert evaluation["data"]["shadow_all_pairs"] is True
            signal = socket.receive_json()
            assert signal == {
                "type": "strategy.signal.v1",
                "evaluation_id": 1,
                "signal_id": "signal-1",
            }
