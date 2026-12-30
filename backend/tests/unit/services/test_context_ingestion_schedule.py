"""An admission check must not postpone initial collection or override job retry."""

from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

import pytest
from src.core.settings import NewsSettings
from src.domain.context import ContextJob, ContextSource
from src.services.context_ingestion import NewsIngestionService

T0 = datetime(2026, 11, 8, 19, tzinfo=UTC)


def service():
    return NewsIngestionService(
        AsyncMock(),
        {},
        NewsSettings(_env_file=None),
        lease_valid=AsyncMock(return_value=True),
        utc_now=lambda: T0,
    )


@pytest.mark.parametrize("interval", [10800, 43200, 86400])
def test_first_poll_is_due_now_after_a_recent_successful_admission(interval):
    source = ContextSource(
        name="checked",
        kind="rss",
        url="https://fixture.example/feed",
        enabled=True,
        poll_interval_seconds=interval,
        last_checked_at=T0,
        last_success_at=T0,
    )
    assert service().next_due(source, None) == T0


def test_later_admission_check_does_not_shift_collector_schedule():
    source = ContextSource(
        name="checked",
        kind="rss",
        url="https://fixture.example/feed",
        enabled=True,
        poll_interval_seconds=43200,
        last_checked_at=T0,
        last_success_at=T0,
    )
    finished = T0 - timedelta(hours=1)
    job = ContextJob(source_id=1, started_at=finished, finished_at=finished, status="success")
    assert service().next_due(source, job) == finished + timedelta(seconds=43200)


def test_bootstrap_does_not_bypass_persisted_retry_after():
    source = ContextSource(
        name="retry",
        kind="rss",
        url="https://fixture.example/feed",
        enabled=True,
        poll_interval_seconds=60,
        last_checked_at=T0,
    )
    retry = T0 + timedelta(minutes=10)
    job = ContextJob(
        source_id=1,
        started_at=T0 - timedelta(hours=1),
        status="failed",
        next_retry_at=retry,
    )
    assert service().next_due(source, job) == retry
