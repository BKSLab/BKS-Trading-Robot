"""Registry health, immutable raw ingestion и durable jobs отдельного worker."""

from collections.abc import Sequence
from typing import NoReturn

from pydantic import BaseModel
from sqlalchemy import func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from src.db.models import ContextJobRecord, ContextRawItemRecord, ContextSourceRecord
from src.domain.context import ContextJob, ContextRawItem, ContextSource
from src.domain.events import PlatformEvent
from src.exceptions import RepositoryError

_HEALTH_FIELDS = (
    "etag",
    "last_modified",
    "last_checked_at",
    "last_success_at",
    "last_error_at",
    "last_error",
    "consecutive_errors",
    "health_status",
    "updated_at",
)


class ContextRepository:
    """Связанные записи одного collection фиксируются одной транзакцией."""

    def __init__(self, session: AsyncSession, *, notify_channel: str) -> None:
        self._session = session
        self._notify_channel = notify_channel

    async def list_sources(self) -> list[ContextSource]:
        """Прочитать реестр без удержания соединения во время fetch."""
        try:
            rows = await self._session.scalars(select(ContextSourceRecord))
            return [ContextSource.model_validate(row) for row in rows]
        except SQLAlchemyError as error:
            await self._fail(error)

    async def get_source(self, source_id: int, *, for_update: bool = False) -> ContextSource | None:
        """Получить текущую конфигурацию, включая изменение enabled владельцем."""
        try:
            statement = select(ContextSourceRecord).where(ContextSourceRecord.id == source_id)
            if for_update:
                statement = statement.with_for_update()
            row = await self._session.scalar(statement)
            return ContextSource.model_validate(row) if row else None
        except SQLAlchemyError as error:
            await self._fail(error)

    async def latest_job(self, source_id: int) -> ContextJob | None:
        """Последний запуск хранит next_retry_at, в том числе после restart."""
        try:
            row = await self._session.scalar(
                select(ContextJobRecord)
                .where(ContextJobRecord.source_id == source_id)
                .order_by(ContextJobRecord.started_at.desc(), ContextJobRecord.id.desc())
                .limit(1)
            )
            return ContextJob.model_validate(row) if row else None
        except SQLAlchemyError as error:
            await self._fail(error)

    async def running_jobs(self) -> list[ContextJob]:
        """Получить незавершённые запуски для восстановления нового владельца lease."""
        try:
            rows = await self._session.scalars(
                select(ContextJobRecord).where(ContextJobRecord.status == "running")
            )
            return [ContextJob.model_validate(row) for row in rows]
        except SQLAlchemyError as error:
            await self._fail(error)

    async def save_job(self, job: ContextJob, *, commit: bool = True) -> ContextJob:
        """Записать running до сети, затем изменить ту же durable запись."""
        values = job.model_dump(exclude={"id"})
        try:
            if job.id is None:
                row = await self._session.scalar(
                    insert(ContextJobRecord).values(values).returning(ContextJobRecord)
                )
            else:
                row = await self._session.scalar(
                    update(ContextJobRecord)
                    .where(ContextJobRecord.id == job.id)
                    .values(values)
                    .returning(ContextJobRecord)
                    .execution_options(populate_existing=True)
                )
            if row is None:
                raise RepositoryError("Context job no longer exists.")
            result = ContextJob.model_validate(row)
            await self._finish(commit)
            return result
        except SQLAlchemyError as error:
            await self._fail(error)

    async def lock_running_job(self, job_id: int) -> bool:
        """Сериализовать recovery/finalize; terminal job запрещает поздние записи."""
        try:
            row = await self._session.scalar(
                select(ContextJobRecord.id)
                .where(ContextJobRecord.id == job_id, ContextJobRecord.status == "running")
                .with_for_update()
            )
            return row is not None
        except SQLAlchemyError as error:
            await self._fail(error)

    async def save_source_health(self, source: ContextSource, *, commit: bool = True) -> None:
        """Обновить только health/validators, сохранив настройки владельца."""
        values = source.model_dump(include=set(_HEALTH_FIELDS))
        try:
            await self._session.execute(
                update(ContextSourceRecord)
                .where(ContextSourceRecord.id == source.id)
                .values(values)
            )
            await self._finish(commit)
        except SQLAlchemyError as error:
            await self._fail(error)

    async def append_raw_items(
        self, items: Sequence[ContextRawItem], *, commit: bool = True
    ) -> None:
        """Добавить immutable content revisions; повтор того же input идемпотентен."""
        try:
            if items:
                await self._session.execute(
                    insert(ContextRawItemRecord).on_conflict_do_nothing(
                        constraint="uq_context_raw_items_ingestion"
                    ),
                    [item.model_dump(exclude={"id"}) for item in items],
                )
            await self._finish(commit)
        except SQLAlchemyError as error:
            await self._fail(error)

    async def publish_status(self, event: PlatformEvent[BaseModel], *, commit: bool = True) -> None:
        """NOTIFY виден только после commit durable job и source health."""
        try:
            await self._session.execute(
                select(func.pg_notify(self._notify_channel, event.model_dump_json()))
            )
            await self._finish(commit)
        except SQLAlchemyError as error:
            await self._fail(error)

    async def _finish(self, commit: bool) -> None:
        if commit:
            await self._session.commit()
        else:
            await self._session.flush()

    async def _fail(self, error: SQLAlchemyError) -> NoReturn:
        await self._session.rollback()
        raise RepositoryError("Context persistence failed.") from error
