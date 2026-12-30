"""Audited source CRUD and short durable source-check transactions."""

from datetime import datetime, timedelta
from typing import Any, NoReturn
from uuid import uuid4

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from src.db.models import ContextSourceRecord, ContextUpdateRecord, TradingAuditRecord
from src.domain.context import ContextSource
from src.exceptions import NotFoundError, RepositoryError
from src.exceptions.context_api import ContextCheckRateLimitError, ContextConflictError
from src.services.context_api import SOURCE_CONFIG_FIELDS
from src.services.ports.context_api import SourceCheckResult


class ContextAdminRepository:
    """Owner settings and check metadata commit with their audit trail."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def list_sources(self, limit: int, offset: int) -> list[ContextSource]:
        """Read an ordered registry page."""
        try:
            rows = await self._session.scalars(
                select(ContextSourceRecord)
                .order_by(
                    ContextSourceRecord.id,
                )
                .limit(limit)
                .offset(offset)
            )
            return [ContextSource.model_validate(row) for row in rows]
        except SQLAlchemyError as error:
            await self._fail(error)

    async def get_source(self, source_id: int) -> ContextSource | None:
        """Read one registry row without exposing the ORM."""
        try:
            row = await self._session.get(ContextSourceRecord, source_id)
            return ContextSource.model_validate(row) if row else None
        except SQLAlchemyError as error:
            await self._fail(error)

    def _audit(
        self, actor: str, action: str, source_id: int, now: datetime, **metadata: object
    ) -> None:
        self._session.add(
            TradingAuditRecord(
                actor=actor,
                action=action,
                created_at=now,
                payload={"source_id": source_id, **metadata},
            )
        )

    async def create_source(
        self, source: ContextSource, *, actor: str, now: datetime
    ) -> ContextSource:
        """Insert a disabled source and an audit record atomically."""
        try:
            row = ContextSourceRecord(
                **source.model_dump(exclude={"id", "created_at", "updated_at"}),
                created_at=now,
                updated_at=now,
            )
            self._session.add(row)
            await self._session.flush()
            self._audit(actor, "context_source_create", row.id, now)
            result = ContextSource.model_validate(row)
            await self._session.commit()
            return result
        except IntegrityError as error:
            await self._session.rollback()
            raise ContextConflictError("Source name already exists.") from error
        except SQLAlchemyError as error:
            await self._fail(error)

    async def update_source(
        self,
        source: ContextSource,
        *,
        expected_updated_at: datetime | None,
        expected_config: dict[str, Any],
        actor: str,
        changed_fields: list[str],
        now: datetime,
    ) -> ContextSource:
        """Refuse stale owner edits instead of overwriting a concurrent change."""
        try:
            row = await self._session.scalar(
                select(ContextSourceRecord)
                .where(
                    ContextSourceRecord.id == source.id,
                )
                .with_for_update()
            )
            if (
                row is None
                or row.updated_at != expected_updated_at
                or ContextSource.model_validate(row).model_dump(include=set(SOURCE_CONFIG_FIELDS))
                != expected_config
            ):
                raise ContextConflictError("Source configuration changed; refresh before updating.")
            if (
                source.enabled
                and not row.enabled
                and (
                    row.health_status != "healthy"
                    or row.last_success_at is None
                    or row.last_checked_at is None
                    or row.last_success_at < row.last_checked_at
                )
            ):
                raise ContextConflictError("Source health changed; check it again before enabling.")
            fetch_changed = any(
                getattr(row, key) != getattr(source, key)
                for key in ("kind", "url", "parser_config", "credential_ref")
            )
            for key in SOURCE_CONFIG_FIELDS:
                setattr(row, key, getattr(source, key))
            if fetch_changed:
                for key in (
                    "etag",
                    "last_modified",
                    "last_checked_at",
                    "last_success_at",
                    "last_error_at",
                    "last_error",
                ):
                    setattr(row, key, None)
                row.enabled = False
                row.health_status = "unavailable"
                row.consecutive_errors = 0
            row.updated_at = now
            self._audit(actor, "context_source_update", row.id, now, changed_fields=changed_fields)
            result = ContextSource.model_validate(row)
            await self._session.commit()
            return result
        except IntegrityError as error:
            await self._session.rollback()
            raise ContextConflictError("Source name already exists.") from error
        except SQLAlchemyError as error:
            await self._fail(error)

    async def begin_check(
        self,
        source_id: int,
        *,
        actor: str,
        now: datetime,
        cooldown: timedelta,
    ) -> ContextSource:
        """Rate-limit a source check across API processes before making any request."""
        try:
            row = await self._session.scalar(
                select(ContextSourceRecord)
                .where(
                    ContextSourceRecord.id == source_id,
                )
                .with_for_update()
            )
            if row is None:
                raise NotFoundError("Context source not found.")
            if row.last_checked_at is not None and row.last_checked_at + cooldown > now:
                raise ContextCheckRateLimitError("Source was checked recently; retry later.")
            row.last_checked_at = now
            row.updated_at = now
            self._audit(actor, "context_source_check_started", row.id, now)
            result = ContextSource.model_validate(row)
            await self._session.commit()
            return result
        except SQLAlchemyError as error:
            await self._fail(error)

    async def finish_check(
        self, source: ContextSource, result: SourceCheckResult, *, actor: str
    ) -> None:
        """Apply only the check of the still-current configuration; never enable it."""
        try:
            row = await self._session.scalar(
                select(ContextSourceRecord)
                .where(
                    ContextSourceRecord.id == source.id,
                )
                .with_for_update()
            )
            if row is None:
                raise NotFoundError("Context source not found.")
            current = ContextSource.model_validate(row)
            if current.model_dump(include=set(SOURCE_CONFIG_FIELDS)) != source.model_dump(
                include=set(SOURCE_CONFIG_FIELDS)
            ):
                raise ContextConflictError("Source changed during check; result was discarded.")
            if row.last_checked_at != result.checked_at:
                raise ContextConflictError("A newer source check superseded this result.")
            row.health_status = result.status
            row.last_error = result.error_code
            row.updated_at = result.checked_at
            if result.status == "healthy":
                row.last_success_at = result.checked_at
                row.consecutive_errors = 0
            else:
                row.last_error_at = result.checked_at
                row.consecutive_errors += 1
            self._audit(
                actor,
                "context_source_check_finished",
                row.id,
                result.checked_at,
                status=result.status,
                http_status=result.http_status,
                item_count=result.item_count,
                error_code=result.error_code,
            )
            if result.status != "healthy":
                self._session.add(
                    ContextUpdateRecord(
                        kind="context.source_unhealthy",
                        entity_id=row.id,
                        created_at=result.checked_at,
                        idempotency_key=f"source-check:{uuid4()}",
                        payload={
                            "source_id": row.id,
                            "health_status": result.status,
                            "checked_at": result.checked_at.isoformat(),
                            "error_code": result.error_code,
                        },
                    )
                )
            await self._session.commit()
        except SQLAlchemyError as error:
            await self._fail(error)

    async def _fail(self, error: SQLAlchemyError) -> NoReturn:
        await self._session.rollback()
        raise RepositoryError("Context administration persistence failed.") from error
