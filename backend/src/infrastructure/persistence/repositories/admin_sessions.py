"""Хранение непрозрачных серверных сессий; bearer token в БД не попадает."""

from datetime import datetime

from sqlalchemy import delete
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from src.db.models.runtime import AdminSessionRecord
from src.exceptions import RepositoryError
from src.services.ports.auth import AdminSessionData


class AdminSessionRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def create(
        self,
        *,
        token_hash: str,
        csrf_token: str,
        credential_version: str,
        created_at: datetime,
        expires_at: datetime,
        old_hash: str | None,
    ) -> None:
        """Атомарно заменить прежнюю сессию при входе."""
        try:
            if old_hash:
                await self._session.execute(
                    delete(AdminSessionRecord).where(AdminSessionRecord.token_hash == old_hash)
                )
            self._session.add(
                AdminSessionRecord(
                    token_hash=token_hash,
                    csrf_token=csrf_token,
                    credential_version=credential_version,
                    created_at=created_at,
                    expires_at=expires_at,
                )
            )
            await self._session.commit()
        except SQLAlchemyError as error:
            await self._session.rollback()
            raise RepositoryError("Failed to create administrator session.") from error

    async def get(self, token_hash: str) -> AdminSessionData | None:
        """Прочитать сессию для проверки срока и версии учётных данных."""
        try:
            record = await self._session.get(AdminSessionRecord, token_hash)
            return (
                AdminSessionData(
                    token_hash=record.token_hash,
                    csrf_token=record.csrf_token,
                    credential_version=record.credential_version,
                    created_at=record.created_at,
                    expires_at=record.expires_at,
                )
                if record is not None
                else None
            )
        except SQLAlchemyError as error:
            await self._session.rollback()
            raise RepositoryError("Failed to read administrator session.") from error

    async def delete(self, token_hash: str) -> None:
        """Отозвать сессию; отсутствие уже отозванного token идемпотентно."""
        try:
            await self._session.execute(
                delete(AdminSessionRecord).where(AdminSessionRecord.token_hash == token_hash)
            )
            await self._session.commit()
        except SQLAlchemyError as error:
            await self._session.rollback()
            raise RepositoryError("Failed to revoke administrator session.") from error
