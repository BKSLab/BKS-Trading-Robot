"""Реализация durable-журнала сырых событий приватного WS (T2.3, spec §5.3).

Каждое событие фиксируется ДО обработки одной вставкой
`INSERT ... ON CONFLICT (event_key) DO NOTHING`: повторная доставка,
рестарт между приёмом и обработкой и повторная REST-сверка не плодят
записи. `processed_at` ставится отдельным коммитом после обработки;
при рестарте `pending_events` отдаёт строки с `processed_at IS NULL`
для докрутки, при этом идемпотентность обработки обеспечивают
уникальный `exec_id` в `fills` и upsert `exchange_orders` по `order_link_id`.
"""

import logging
from collections.abc import Mapping
from datetime import datetime
from typing import Any

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from src.db.models import PrivateStreamEventRecord
from src.exceptions import RepositoryError
from src.services.ports.trading import PendingStreamEvent
from src.services.ports.trading import (
    PrivateStreamEventLog as PrivateStreamEventLogPort,
)

logger = logging.getLogger(__name__)


class PrivateStreamEventRepository(PrivateStreamEventLogPort):
    """Хранение сырых событий приватного потока с гарантиями идемпотентности."""

    def __init__(self, db_session: AsyncSession) -> None:
        self.db_session = db_session

    async def record_event(
        self,
        *,
        event_key: str,
        topic: str,
        payload: Mapping[str, Any],
        received_at: datetime,
    ) -> bool:
        """Зафиксировать событие до обработки; False если ключ уже есть."""
        stmt = pg_insert(PrivateStreamEventRecord).values(
            {
                "event_key": event_key,
                "topic": topic,
                "payload": dict(payload),
                "received_at": received_at,
            }
        )
        stmt = stmt.on_conflict_do_nothing(index_elements=["event_key"])
        try:
            result = await self.db_session.execute(stmt)
            await self.db_session.commit()
        except SQLAlchemyError as error:
            await self.db_session.rollback()
            logger.error(
                "❌ private_stream_events: record failed (event_key=%s)",
                event_key,
                exc_info=True,
            )
            raise RepositoryError("Failed to record private stream event.") from error
        inserted = (result.rowcount or 0) > 0
        if inserted:
            logger.info("💾 private_stream_events: recorded (event_key=%s)", event_key)
        return inserted

    async def mark_processed(self, event_key: str, *, processed_at: datetime) -> None:
        """Отметить событие обработанным; сырой payload при этом сохраняется."""
        row = await self.db_session.get(PrivateStreamEventRecord, event_key)
        if row is None:
            logger.warning(
                "⚠️ private_stream_events: mark_processed for missing key %s", event_key
            )
            return
        row.processed_at = processed_at
        try:
            await self.db_session.commit()
        except SQLAlchemyError as error:
            await self.db_session.rollback()
            logger.error(
                "❌ private_stream_events: mark_processed failed (event_key=%s)",
                event_key,
                exc_info=True,
            )
            raise RepositoryError("Failed to mark private stream event processed.") from error

    async def pending_events(self, *, limit: int = 500) -> list[PendingStreamEvent]:
        """Незакрытые события (processed_at IS NULL) для докрутки после рестарта."""
        try:
            rows = (
                await self.db_session.scalars(
                    select(PrivateStreamEventRecord)
                    .where(PrivateStreamEventRecord.processed_at.is_(None))
                    .order_by(PrivateStreamEventRecord.received_at)
                    .limit(limit)
                )
            ).all()
        except SQLAlchemyError as error:
            await self.db_session.rollback()
            logger.error("❌ private_stream_events: pending read failed", exc_info=True)
            raise RepositoryError("Failed to read pending private stream events.") from error
        return [
            PendingStreamEvent(
                event_key=row.event_key,
                topic=row.topic,
                payload=row.payload,
                received_at=row.received_at,
            )
            for row in rows
        ]
