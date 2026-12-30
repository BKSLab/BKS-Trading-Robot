"""Cookie session and CSRF/Origin dependencies for private API routes."""

import secrets
from typing import Annotated, cast

from fastapi import Depends, Request
from starlette.requests import HTTPConnection

from src.core.settings import get_settings
from src.dependencies.db_session import SessionFactoryDep
from src.infrastructure.persistence.repositories.admin_sessions import AdminSessionRepository
from src.services.auth import AccessDeniedError, AdminAuthService, AdminSession

SESSION_COOKIE = "bks_admin_session"


def get_auth_service(connection: HTTPConnection, sessions: SessionFactoryDep) -> AdminAuthService:
    """Auth хранится на процессе; тесты могут подменять эту фабрику."""
    service = getattr(connection.app.state, "admin_auth", None)
    return (
        cast(AdminAuthService, service)
        if service is not None
        else AdminAuthService(
            sessions,
            get_settings().auth,
            repository_factory=AdminSessionRepository,
        )
    )


AuthServiceDep = Annotated[AdminAuthService, Depends(get_auth_service)]


def require_origin(request: HTTPConnection) -> None:
    """Mutation cookie auth принимает только явно разрешённый Origin."""
    origin = (
        str(request.base_url)
        .rstrip("/")
        .replace("wss://", "https://", 1)
        .replace("ws://", "http://", 1)
    )
    allowed = {*get_settings().app.cors_origins, origin}
    if request.headers.get("origin") not in allowed:
        raise AccessDeniedError("A trusted Origin header is required.")


async def require_admin(request: Request, auth: AuthServiceDep) -> AdminSession:
    """Прочитать session cookie, не принимая пользовательский actor из тела."""
    return await auth.authenticate(request.cookies.get(SESSION_COOKIE))


AdminDep = Annotated[AdminSession, Depends(require_admin)]


async def require_mutation(request: Request, admin: AdminDep) -> AdminSession:
    """Проверить отдельный CSRF token и Origin после аутентификации."""
    require_origin(request)
    token = request.headers.get("x-csrf-token", "")
    if not secrets.compare_digest(token.encode(), admin.csrf_token.encode()):
        raise AccessDeniedError("Valid X-CSRF-Token is required.")
    return admin


MutationAdminDep = Annotated[AdminSession, Depends(require_mutation)]
