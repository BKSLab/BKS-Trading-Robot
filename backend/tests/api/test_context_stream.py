"""Private context stream auth, expiry and cursor transport (no external I/O)."""

from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy.ext.asyncio import async_sessionmaker
from src.api.v1.context import router
from src.dependencies.context import get_context_ws_auth, get_context_ws_service
from src.domain.context.pipeline import ContextUpdate
from src.services.auth import AdminAuthService, AdminSession, NotAuthenticatedError
from src.services.context_api import ContextApiService
from src.services.ports.context import SourceAdapter
from src.services.ports.context_api import (
    ContextAdminRepositoryFactory,
    ContextQueries,
    SourceAccessPolicy,
)
from starlette.websockets import WebSocketDisconnect


def _app():
    queries = AsyncMock(spec=ContextQueries)
    queries.list_updates.return_value = []
    service = ContextApiService(
        MagicMock(spec=async_sessionmaker),
        MagicMock(spec=ContextAdminRepositoryFactory),
        AsyncMock(spec=SourceAccessPolicy),
        AsyncMock(spec=SourceAdapter),
        queries,
        check_cooldown=timedelta(seconds=15),
    )
    auth = AsyncMock(spec=AdminAuthService)
    auth.authenticate.return_value = AdminSession(
        "admin", "csrf", datetime.now(UTC) + timedelta(minutes=1), "hash"
    )
    app = FastAPI()
    app.include_router(router)
    app.dependency_overrides[get_context_ws_service] = lambda: service
    app.dependency_overrides[get_context_ws_auth] = lambda: auth
    return app, queries, auth


def test_context_stream_rejects_foreign_origin_before_authentication() -> None:
    app, _, auth = _app()
    with (
        TestClient(app) as client,
        pytest.raises(WebSocketDisconnect) as error,
        client.websocket_connect(
            "/api/v1/context/stream", headers={"origin": "https://untrusted.example"}
        ),
    ):
        pass
    assert error.value.code == 4403
    auth.authenticate.assert_not_called()


def test_context_stream_requires_valid_cookie_session() -> None:
    app, _, auth = _app()
    auth.authenticate.side_effect = NotAuthenticatedError("Session required.")
    with (
        TestClient(app) as client,
        pytest.raises(WebSocketDisconnect) as error,
        client.websocket_connect("/api/v1/context/stream", headers={"origin": "http://testserver"}),
    ):
        pass
    assert error.value.code == 4401


def test_context_stream_cursor_and_rest_recovery_survive_reconnection() -> None:
    app, queries, _ = _app()
    updates = [
        ContextUpdate(
            id=1,
            kind="context.snapshot_ready",
            entity_id=7,
            created_at=datetime.now(UTC),
            payload={"snapshot_id": 7},
            idempotency_key="one",
        )
    ]

    async def read(after_id, limit):
        return [update for update in updates if update.id > after_id][:limit]

    queries.list_updates.side_effect = read
    with TestClient(app) as client:
        headers = {"origin": "http://testserver", "cookie": "bks_admin_session=" + "x" * 43}
        with client.websocket_connect(
            "/api/v1/context/stream?after=0", headers=headers
        ) as websocket:
            event = websocket.receive_json()
            assert event["type"] == "context.snapshot_ready" and event["sequence"] == 1
            assert event["event_id"] == "context:1" and event["payload"]["data"]["snapshot_id"] == 7
            heartbeat = websocket.receive_json()
            assert (
                heartbeat["rest_recovery"] == "/api/v1/context/events" and heartbeat["cursor"] == 1
            )
        updates.append(
            ContextUpdate(
                id=2,
                kind="context.event_added",
                entity_id=8,
                created_at=datetime.now(UTC),
                payload={"event_id": 8},
                idempotency_key="two",
            )
        )
        with client.websocket_connect(
            "/api/v1/context/stream?after=1", headers=headers
        ) as websocket:
            assert websocket.receive_json()["sequence"] == 2
    assert queries.list_updates.call_args_list[0].args == (0, 100)
    assert queries.list_updates.call_args_list[1].args == (1, 100)


def test_context_stream_reauthenticates_after_session_expiry() -> None:
    app, _, auth = _app()
    expires = datetime.now(UTC) + timedelta(milliseconds=30)
    grant = AdminSession("admin", "csrf", expires, "hash")
    auth.authenticate.side_effect = [grant, grant, NotAuthenticatedError("Expired.")]
    with (
        TestClient(app) as client,
        client.websocket_connect(
            "/api/v1/context/stream", headers={"origin": "http://testserver"}
        ) as websocket,
    ):
        assert websocket.receive_json()["msg"] == "heartbeat"
        with pytest.raises(WebSocketDisconnect) as error:
            websocket.receive_json()
    assert error.value.code == 4401
