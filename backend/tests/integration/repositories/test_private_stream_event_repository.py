"""Интеграционные тесты durable-журнала private_stream_events (T2.3).

Уникальный ключ, поглощение повтора, pending_events и mark_processed
проверяются на настоящем Postgres (conftest testcontainers).
"""

from datetime import UTC, datetime

from sqlalchemy import select
from src.db.models import PrivateStreamEventRecord
from src.infrastructure.persistence.repositories.private_stream import (
    PrivateStreamEventRepository,
)

_T0 = datetime(2026, 11, 1, 12, 0, 0, tzinfo=UTC)
_T1 = datetime(2026, 11, 1, 12, 0, 1, tzinfo=UTC)


async def test_record_event_dedupes_by_key(db_session) -> None:
    repo = PrivateStreamEventRepository(db_session)

    first = await repo.record_event(
        event_key="execution:exec-1",
        topic="execution",
        payload={"execId": "exec-1"},
        received_at=_T0,
    )
    second = await repo.record_event(
        event_key="execution:exec-1",
        topic="execution",
        payload={"execId": "exec-1"},
        received_at=_T1,
    )

    assert first is True
    assert second is False  # повтор поглощён, строка одна
    rows = (await db_session.scalars(select(PrivateStreamEventRecord))).all()
    assert len(rows) == 1
    assert rows[0].received_at == _T0  # первичная запись не перезаписана


async def test_pending_events_returns_only_unprocessed_in_receive_order(db_session) -> None:
    repo = PrivateStreamEventRepository(db_session)
    await repo.record_event(
        event_key="execution:exec-1", topic="execution", payload={}, received_at=_T1
    )
    await repo.record_event(
        event_key="execution:exec-2", topic="execution", payload={}, received_at=_T0
    )
    await repo.mark_processed("execution:exec-1", processed_at=_T1)

    pending = await repo.pending_events()

    assert [event.event_key for event in pending] == ["execution:exec-2"]
    assert pending[0].payload == {}


async def test_mark_processed_missing_key_is_noop(db_session) -> None:
    repo = PrivateStreamEventRepository(db_session)

    await repo.mark_processed("execution:missing", processed_at=_T0)

    rows = (await db_session.scalars(select(PrivateStreamEventRecord))).all()
    assert rows == []
