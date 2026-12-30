"""PostgreSQL storage and compare-and-swap for the authoritative paper account."""

import asyncio
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from sqlalchemy import update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from src.db.models.paper import PaperStateRecord
from src.exceptions import RepositoryError
from src.infrastructure.paper.state import (
    PAPER_STATE_VERSION,
    PaperStateUnavailableError,
    snapshot_digest,
)


@dataclass(frozen=True)
class StoredPaperState:
    revision: int
    snapshot: dict[str, Any]


class PaperStateRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def load(self) -> StoredPaperState | None:
        """Read the singleton and reject an unknown or corrupted snapshot."""
        try:
            row = await self._session.get(PaperStateRecord, "paper")
            if row is None:
                return None
            if row.schema_version != PAPER_STATE_VERSION or row.revision < 1:
                raise PaperStateUnavailableError("Unsupported paper account state version.")
            if await asyncio.to_thread(snapshot_digest, row.snapshot) != row.snapshot_sha256:
                raise PaperStateUnavailableError("Paper account state checksum mismatch.")
            return StoredPaperState(row.revision, row.snapshot)
        except SQLAlchemyError as error:
            await self._session.rollback()
            raise RepositoryError("Failed to load durable paper account.") from error

    async def save(
        self, snapshot: dict[str, Any], *, expected_revision: int | None, now: datetime
    ) -> int:
        """Commit a complete snapshot before ACK; stale writers cannot overwrite it."""
        digest = await asyncio.to_thread(snapshot_digest, snapshot)
        revision = 1 if expected_revision is None else expected_revision + 1
        values = {
            "schema_version": PAPER_STATE_VERSION,
            "revision": revision,
            "snapshot": snapshot,
            "snapshot_sha256": digest,
            "updated_at": now,
        }
        try:
            if expected_revision is None:
                insert_statement = (
                    insert(PaperStateRecord)
                    .values(environment="paper", **values)
                    .on_conflict_do_nothing(index_elements=[PaperStateRecord.environment])
                    .returning(PaperStateRecord.revision)
                )
                stored_revision = await self._session.scalar(insert_statement)
            else:
                update_statement = (
                    update(PaperStateRecord)
                    .where(
                        PaperStateRecord.environment == "paper",
                        PaperStateRecord.revision == expected_revision,
                    )
                    .values(**values)
                    .returning(PaperStateRecord.revision)
                )
                stored_revision = await self._session.scalar(update_statement)
            if stored_revision != revision:
                await self._session.rollback()
                raise PaperStateUnavailableError(
                    "Paper account revision changed; restart required."
                )
            await self._session.commit()
            return revision
        except SQLAlchemyError as error:
            await self._session.rollback()
            raise RepositoryError("Failed to persist durable paper account.") from error
