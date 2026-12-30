"""Persist only actual projection observations, independently from raw transactions."""

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from src.db.models.context_observation import ContextObservationRecord
from src.exceptions import RepositoryError
from src.services.ports.context_pipeline import ContextProjectionObservation


class ContextObservationRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def save(self, observation: ContextProjectionObservation) -> None:
        """Commit one measured pass; delayed writers cannot replace a newer observation."""
        statement = insert(ContextObservationRecord).values(
            id=1, **observation.model_dump(mode="python")
        )
        try:
            await self._session.execute(
                statement.on_conflict_do_update(
                    index_elements=[ContextObservationRecord.id],
                    set_={
                        name: getattr(statement.excluded, name)
                        for name in ("started_at", "finished_at", "duration_seconds", "succeeded")
                    },
                    where=statement.excluded.finished_at >= ContextObservationRecord.finished_at,
                )
            )
            await self._session.commit()
        except SQLAlchemyError as error:
            await self._session.rollback()
            raise RepositoryError("Failed to persist context projection measurement.") from error
