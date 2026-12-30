"""Единственный администратор: login, серверная сессия, logout."""

import logging
from typing import Any

from fastapi import APIRouter, Request, Response

from src.core.settings import get_settings
from src.dependencies.auth import (
    SESSION_COOKIE,
    AdminDep,
    AuthServiceDep,
    MutationAdminDep,
    require_origin,
)
from src.schemas.trading_api import LoginRequest, SessionResponse

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/api/v1/auth", tags=["authentication"])
ERRORS: dict[int | str, dict[str, Any]] = {
    401: {"description": "Invalid or expired administrator session."},
    403: {"description": "Untrusted Origin or invalid CSRF token."},
    429: {"description": "Login rate limit reached."},
    503: {"description": "Session storage unavailable."},
}


@router.post(
    "/login",
    response_model=SessionResponse,
    summary="Administrator login",
    description="Validate password and replace an opaque server-side session.",
    response_description="Administrator and CSRF token; HttpOnly cookie is set.",
    operation_id="adminLogin",
    responses=ERRORS,
)
async def login(
    data: LoginRequest,
    request: Request,
    response: Response,
    auth: AuthServiceDep,
) -> SessionResponse:
    """Войти, не сохраняя bearer token или пароль в журнале."""
    logger.info("🚀 POST /api/v1/auth/login")
    require_origin(request)
    session = await auth.login(
        data.username,
        data.password.get_secret_value(),
        peer=request.client.host if request.client else "unknown",
        old_token=request.cookies.get(SESSION_COOKIE),
    )
    local = request.url.hostname in ("localhost", "127.0.0.1", "::1")
    settings = get_settings().auth
    secure = not (
        request.url.scheme == "http"
        and (settings.allow_insecure_http or (local and settings.allow_insecure_localhost))
    )
    # Clear the former API-only cookie before replacing the site-wide session.
    response.delete_cookie(SESSION_COOKIE, path="/api/v1", httponly=True, samesite="strict")
    response.set_cookie(
        SESSION_COOKIE,
        session.token or "",
        httponly=True,
        secure=secure,
        samesite="strict",
        path="/",
        max_age=settings.session_seconds,
    )
    response.headers["Cache-Control"] = "no-store"
    logger.info("✅ administrator login succeeded")
    return SessionResponse(
        username=session.username,
        csrf_token=session.csrf_token,
        expires_at=session.expires_at,
    )


@router.get(
    "/session",
    response_model=SessionResponse,
    summary="Current administrator session",
    description="Authenticate the cookie and return its CSRF token and expiry.",
    response_description="Current session; no bearer token in JSON.",
    operation_id="getAdminSession",
    responses=ERRORS,
)
async def current_session(admin: AdminDep, response: Response) -> SessionResponse:
    """Вернуть CSRF token после перезагрузки страницы."""
    response.headers["Cache-Control"] = "no-store"
    return SessionResponse(
        username=admin.username,
        csrf_token=admin.csrf_token,
        expires_at=admin.expires_at,
    )


@router.post(
    "/logout",
    status_code=204,
    summary="Administrator logout",
    description="Revoke the server-side session before clearing its cookie.",
    response_description="Session revoked.",
    operation_id="adminLogout",
    responses=ERRORS,
)
async def logout(admin: MutationAdminDep, auth: AuthServiceDep) -> Response:
    """Отозвать доступ, включая повтор старого cookie после logout."""
    await auth.logout(admin)
    response = Response(status_code=204, headers={"Cache-Control": "no-store"})
    response.delete_cookie(SESSION_COOKIE, path="/", httponly=True, samesite="strict")
    response.delete_cookie(SESSION_COOKIE, path="/api/v1", httponly=True, samesite="strict")
    return response
