"""Server-side session data and persistence boundary for administrator auth."""

from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Protocol

from sqlalchemy.ext.asyncio import AsyncSession


@dataclass(frozen=True)
class AdminSessionData:
    """Stored session facts without an ORM object or a plaintext cookie token."""

    token_hash: str = field(repr=False)
    csrf_token: str = field(repr=False)
    credential_version: str = field(repr=False)
    created_at: datetime
    expires_at: datetime


class AdminSessionRepository(Protocol):
    async def create(
        self,
        *,
        token_hash: str,
        csrf_token: str,
        credential_version: str,
        created_at: datetime,
        expires_at: datetime,
        old_hash: str | None,
    ) -> None: ...

    async def get(self, token_hash: str) -> AdminSessionData | None: ...

    async def delete(self, token_hash: str) -> None: ...


AdminSessionRepositoryFactory = Callable[[AsyncSession], AdminSessionRepository]
