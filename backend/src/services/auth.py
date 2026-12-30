"""Аутентификация одного администратора, server-side cookie session и CSRF."""

import asyncio
import hashlib
import secrets
from collections import defaultdict, deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.core.clock import UtcNow, system_utc_now
from src.core.settings import AuthSettings
from src.exceptions import AppError, RepositoryError
from src.services.ports.auth import AdminSessionRepositoryFactory


class NotAuthenticatedError(AppError):
    status_code = 401


class AccessDeniedError(AppError):
    status_code = 403


class LoginRateLimitError(AppError):
    status_code = 429


class AuthUnavailableError(AppError):
    status_code = 503


def hash_password(password: str, *, salt: str | None = None) -> str:
    """Построить scrypt hash для AUTH_ADMIN_PASSWORD_HASH без хранения пароля."""
    salt = salt or secrets.token_hex(16)
    derived = hashlib.scrypt(password.encode(), salt=bytes.fromhex(salt), n=16384, r=8, p=1)
    return f"scrypt$16384$8$1${salt}${derived.hex()}"


def verify_password(password: str, encoded: str) -> bool:
    """Сравнить пароль с поддерживаемым scrypt hash в постоянное время."""
    try:
        algorithm, n, r, p, salt, expected = encoded.split("$")
        if algorithm != "scrypt" or (n, r, p) != ("16384", "8", "1"):
            return False
        return secrets.compare_digest(hash_password(password, salt=salt).split("$")[-1], expected)
    except (ValueError, TypeError):
        return False


@dataclass(frozen=True)
class AdminSession:
    username: str
    csrf_token: str = field(repr=False)
    expires_at: datetime
    token_hash: str = field(repr=False)
    token: str | None = field(default=None, repr=False)


class AdminAuthService:
    """Сессии разделяются процессами через PostgreSQL; rate-limit локальный."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        settings: AuthSettings,
        *,
        repository_factory: AdminSessionRepositoryFactory,
        utc_now: UtcNow = system_utc_now,
    ) -> None:
        self._sessions = session_factory
        self._repository_factory = repository_factory
        self._settings = settings
        self._utc_now = utc_now
        self._attempts: dict[str, deque[datetime]] = defaultdict(deque)

    def _credential_version(self) -> str:
        encoded = self._settings.admin_password_hash
        value = encoded.get_secret_value() if encoded else ""
        return hashlib.sha256(f"{self._settings.admin_username}:{value}".encode()).hexdigest()

    @staticmethod
    def _token_hash(token: str) -> str:
        return hashlib.sha256(token.encode()).hexdigest()

    async def login(
        self,
        username: str,
        password: str,
        *,
        peer: str,
        old_token: str | None = None,
    ) -> AdminSession:
        """Проверить пароль вне event loop и выдать новую непрозрачную сессию."""
        now = self._utc_now()
        attempts = self._attempts[peer]
        cutoff = now - timedelta(seconds=self._settings.login_window_seconds)
        while attempts and attempts[0] <= cutoff:
            attempts.popleft()
        if len(attempts) >= self._settings.login_max_attempts:
            raise LoginRateLimitError("Too many login attempts; retry later.")
        attempts.append(now)
        configured = self._settings.admin_password_hash
        encoded = configured.get_secret_value() if configured else ""
        valid_password = await asyncio.to_thread(verify_password, password, encoded)
        valid_user = secrets.compare_digest(
            username.encode(), self._settings.admin_username.encode()
        )
        if not valid_user or not valid_password:
            raise NotAuthenticatedError("Invalid administrator credentials.")
        token = secrets.token_urlsafe(32)
        csrf = secrets.token_urlsafe(32)
        expires_at = now + timedelta(seconds=self._settings.session_seconds)
        try:
            async with self._sessions() as session:
                await self._repository_factory(session).create(
                    token_hash=self._token_hash(token),
                    csrf_token=csrf,
                    credential_version=self._credential_version(),
                    created_at=now,
                    expires_at=expires_at,
                    old_hash=self._token_hash(old_token) if old_token else None,
                )
        except RepositoryError as error:
            raise AuthUnavailableError("Session storage unavailable.") from error
        return AdminSession(
            self._settings.admin_username, csrf, expires_at, self._token_hash(token), token
        )

    async def authenticate(self, token: str | None) -> AdminSession:
        """Отклонить отсутствующую, отозванную или истёкшую сессию."""
        if not token or len(token) != 43 or not self._settings.admin_password_hash:
            raise NotAuthenticatedError("Administrator session required.")
        try:
            async with self._sessions() as session:
                record = await self._repository_factory(session).get(self._token_hash(token))
                if (
                    record is None
                    or record.expires_at <= self._utc_now()
                    or not secrets.compare_digest(
                        record.credential_version, self._credential_version()
                    )
                ):
                    raise NotAuthenticatedError("Administrator session expired or revoked.")
                return AdminSession(
                    self._settings.admin_username,
                    record.csrf_token,
                    record.expires_at,
                    record.token_hash,
                )
        except RepositoryError as error:
            raise AuthUnavailableError("Session storage unavailable.") from error

    async def logout(self, grant: AdminSession) -> None:
        """Немедленно отозвать сессию на сервере."""
        try:
            async with self._sessions() as session:
                await self._repository_factory(session).delete(grant.token_hash)
        except RepositoryError as error:
            raise AuthUnavailableError("Session storage unavailable.") from error
