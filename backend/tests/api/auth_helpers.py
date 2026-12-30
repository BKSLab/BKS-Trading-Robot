"""Authenticated service double for focused market response/transport tests."""

from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

from src.dependencies.auth import SESSION_COOKIE
from src.services.auth import AdminAuthService, AdminSession, NotAuthenticatedError

TEST_SESSION_TOKEN = "t" * 43
AUTH_HEADERS = {"cookie": f"{SESSION_COOKIE}={TEST_SESSION_TOKEN}"}
WS_AUTH_HEADERS = {**AUTH_HEADERS, "origin": "http://testserver"}


def authenticated_service() -> AsyncMock:
    """Require an explicit test cookie rather than bypassing the route guard."""
    auth = AsyncMock(spec=AdminAuthService)

    async def authenticate(token: str | None) -> AdminSession:
        if token != TEST_SESSION_TOKEN:
            raise NotAuthenticatedError("Administrator session required.")
        return AdminSession(
            "admin", "csrf", datetime.now(UTC) + timedelta(minutes=5), "test-session-hash"
        )

    auth.authenticate.side_effect = authenticate
    return auth
