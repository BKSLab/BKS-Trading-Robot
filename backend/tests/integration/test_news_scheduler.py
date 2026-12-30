"""Scheduler and durable collection on PostgreSQL; every adapter is fake/local."""

import asyncio
import json
from collections import defaultdict, deque
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import asyncpg
import pytest
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from sqlalchemy import func, select, update
from sqlalchemy.engine import make_url
from src.core.settings import NewsSettings
from src.db.models import ContextJobRecord, ContextRawItemRecord, ContextSourceRecord
from src.domain.context import ContextJob, ContextSource
from src.domain.context.fetch import FetchBatch, FetchedDocument, RawSourceItem
from src.exceptions.context import NewsFetchError
from src.infrastructure.news import JSONAPIAdapter
from src.infrastructure.persistence.news_lease import NewsSchedulerLease
from src.infrastructure.persistence.repositories.context import ContextRepository
from src.infrastructure.persistence.runtime_lease import RuntimeLease
from src.infrastructure.streaming.envelope_codec import parse_platform_event
from src.services.context_ingestion import NewsIngestionService
from src.workers.news_scheduler import NewsScheduler

_T0 = datetime(2030, 1, 1, tzinfo=UTC)


async def _no_projection():
    pass


class _Clock:
    def __init__(self):
        self.elapsed = 0.0
        self.delays = []
        self.on_sleep = None

    def now(self):
        return _T0 + timedelta(seconds=self.elapsed)

    async def sleep(self, delay):
        self.delays.append(delay)
        if self.on_sleep is not None:
            await self.on_sleep(delay)
        self.elapsed += delay


class _Adapter:
    def __init__(self):
        self.outcomes = defaultdict(deque)
        self.calls = []
        self.gates = {}
        self.entered = defaultdict(asyncio.Event)

    async def fetch(self, source, since=None):
        self.calls.append((source.id, since))
        self.entered[source.id].set()
        if source.id in self.gates:
            await self.gates[source.id].wait()
        outcome = self.outcomes[source.id].popleft()
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


def _batch(clock, *, partial=False, status=200, value=Decimal("0.123456789012345678")):
    return FetchBatch(
        document=FetchedDocument(
            url="https://fixture.example/feed",
            body=b"",
            status_code=status,
            fetched_at=clock.now(),
            etag="fixture-etag",
            last_modified="fixture-date",
        ),
        items=()
        if status == 304
        else (
            RawSourceItem(
                source_url="https://fixture.example/item",
                external_id="item-1",
                title="Original <title>",
                description="x" * 3000,
                data={"metric": value, "DTSTART": "20300102T120000Z"},
            ),
        ),
        partial=partial,
    )


async def _add_source(session_factory, **updates):
    async with session_factory() as session:
        row = ContextSourceRecord(
            name=updates.pop("name", "source"),
            kind=updates.pop("kind", "json_api"),
            url="https://fixture.example/feed",
            enabled=True,
            poll_interval_seconds=60,
            created_at=_T0,
            updated_at=_T0,
        )
        for key, value in updates.items():
            setattr(row, key, value)
        session.add(row)
        await session.commit()
        return row.id


def _service(session_factory, adapter, clock, *, repository_type=ContextRepository, **config):
    @asynccontextmanager
    async def repositories():
        async with session_factory() as session:
            yield repository_type(session, notify_channel="test_news_events")

    async def lease_valid():
        return True

    return NewsIngestionService(
        repositories,
        {"rss": adapter, "json_api": adapter, "ics": adapter},
        NewsSettings(_env_file=None, **config),
        lease_valid=lease_valid,
        utc_now=clock.now,
        monotonic=lambda: clock.elapsed,
        sleep=clock.sleep,
        random_value=lambda: 0.5,
    )


async def _source(session_factory, source_id):
    async with session_factory() as session:
        return ContextSource.model_validate(await session.get(ContextSourceRecord, source_id))


async def test_singleton_two_instances_and_serialized_lease_checks(
    db_session, session_factory, db_engine
):
    source_id = await _add_source(session_factory)
    clock, adapter = _Clock(), _Adapter()
    first_lease, second_lease = NewsSchedulerLease(db_engine), NewsSchedulerLease(db_engine)
    config = NewsSettings(_env_file=None, refresh_seconds=3600, lease_check_seconds=3600)
    first = NewsScheduler(
        _service(session_factory, adapter, clock),
        AsyncIOScheduler(timezone="UTC"),
        first_lease,
        config,
        project=_no_projection,
    )
    second = NewsScheduler(
        _service(session_factory, adapter, clock),
        AsyncIOScheduler(timezone="UTC"),
        second_lease,
        config,
        project=_no_projection,
    )
    try:
        assert sorted(await asyncio.gather(first.start(), second.start())) == [False, True]
        owner = first if first._active else second
        lease = first_lease if first._active else second_lease
        assert all(await asyncio.gather(*(lease.verify() for _ in range(20))))
        assert owner._scheduler.get_job(f"news-source-{source_id}") is not None
        assert NewsSchedulerLease.LOCK_ID != RuntimeLease.LOCK_ID
        assert adapter.calls == []
    finally:
        await asyncio.gather(first.stop(), second.stop())
        await asyncio.sleep(0)
    successor = NewsSchedulerLease(db_engine)
    try:
        assert await successor.acquire()
    finally:
        await successor.close()


async def test_schedule_changes_disable_and_persisted_next_retry(
    db_session, session_factory, db_engine
):
    first_id = await _add_source(session_factory)
    second_id = await _add_source(session_factory, name="disabled", enabled=False)
    clock, adapter = _Clock(), _Adapter()
    service = _service(session_factory, adapter, clock)
    scheduler = AsyncIOScheduler(timezone="UTC")
    worker = NewsScheduler(
        service,
        scheduler,
        NewsSchedulerLease(db_engine),
        NewsSettings(_env_file=None, lease_check_seconds=3600),
        project=_no_projection,
    )
    try:
        assert await worker.start()
        job = scheduler.get_job(f"news-source-{first_id}")
        assert job.trigger.interval.total_seconds() == 60
        assert scheduler.get_job(f"news-source-{second_id}") is None
        async with session_factory() as session:
            await session.execute(
                update(ContextSourceRecord)
                .where(ContextSourceRecord.id == first_id)
                .values(poll_interval_seconds=120)
            )
            await session.commit()
        await worker.refresh()
        assert scheduler.get_job(f"news-source-{first_id}").trigger.interval.total_seconds() == 120
        async with session_factory() as session:
            await session.execute(
                update(ContextSourceRecord)
                .where(ContextSourceRecord.id == first_id)
                .values(enabled=False)
            )
            await session.execute(
                update(ContextSourceRecord)
                .where(ContextSourceRecord.id == second_id)
                .values(enabled=True)
            )
            session.add(
                ContextJobRecord(
                    source_id=second_id,
                    status="failed",
                    attempts=1,
                    started_at=_T0,
                    finished_at=_T0,
                    error="http_429",
                    next_retry_at=_T0 + timedelta(seconds=300),
                )
            )
            await session.commit()
        await worker.refresh()
        assert scheduler.get_job(f"news-source-{first_id}") is None
        assert scheduler.get_job(f"news-source-{second_id}").next_run_time == (
            _T0 + timedelta(seconds=300)
        )
        await worker.collect(first_id)
        await worker.collect(second_id)
        assert not adapter.calls
    finally:
        await worker.stop()
        await asyncio.sleep(0)


async def test_retry_attempts_are_durable_and_json_decimal_raw_roundtrips(
    db_session, session_factory
):
    source_id = await _add_source(session_factory)
    clock, adapter = _Clock(), _Adapter()
    adapter.outcomes[source_id].extend(
        [
            NewsFetchError("http_429", retryable=True, retry_after=2),
            _batch(clock),
        ]
    )
    service = _service(session_factory, adapter, clock)

    async def inspect_retry(delay):
        job = await service.latest_job(source_id)
        assert job.status == "running" and job.attempts == 1
        assert job.error == "http_429" and job.next_retry_at == _T0 + timedelta(seconds=2)

    clock.on_sleep = inspect_retry
    job = await service.collect_source(source_id)
    assert job.status == "success" and job.attempts == 2 and job.latency_ms == 2000
    assert job.error is None and job.next_retry_at is None
    source = await _source(session_factory, source_id)
    assert source.health_status == "healthy" and source.consecutive_errors == 0
    assert source.etag == "fixture-etag" and source.last_modified == "fixture-date"
    async with session_factory() as session:
        raw = (await session.scalars(select(ContextRawItemRecord))).one()
        assert raw.parser_payload == {
            "metric": "0.123456789012345678",
            "DTSTART": "20300102T120000Z",
        }
        assert len(raw.description) == 2000 and raw.title == "Original <title>"
        assert raw.http_status == 200 and len(raw.content_hash) == 64
        original_hash = raw.content_hash
    clock.elapsed += 60
    adapter.outcomes[source_id].append(_batch(clock, value=Decimal("0.9")))
    assert (await service.collect_source(source_id)).status == "success"
    async with session_factory() as session:
        raw_revisions = (
            await session.scalars(select(ContextRawItemRecord).order_by(ContextRawItemRecord.id))
        ).all()
        assert len(raw_revisions) == 2
        assert raw_revisions[0].content_hash == original_hash
        assert raw_revisions[0].parser_payload["metric"] == "0.123456789012345678"
        assert raw_revisions[1].parser_payload["metric"] == "0.9"


async def test_health_p0_notifications_and_source_failure_isolation(
    db_session, session_factory, postgres_url
):
    failed_id = await _add_source(session_factory, priority="P0", last_success_at=_T0)
    good_id = await _add_source(session_factory, name="good")
    html_id = await _add_source(session_factory, name="html", kind="html")
    clock, adapter = _Clock(), _Adapter()
    service = _service(session_factory, adapter, clock, max_attempts=1)
    adapter.outcomes[failed_id].extend([NewsFetchError("http_500")] * 3)
    adapter.outcomes[good_id].append(_batch(clock, partial=True))
    connection = await asyncpg.connect(
        make_url(postgres_url).set(drivername="postgresql").render_as_string(hide_password=False)
    )
    alerts = asyncio.Queue()
    await connection.add_listener("test_news_events", lambda *args: alerts.put_nowait(args[-1]))
    try:
        jobs = await asyncio.gather(
            *(
                service.collect_source(identifier)
                for identifier in (
                    failed_id,
                    good_id,
                    html_id,
                )
            )
        )
        assert [job.status for job in jobs] == ["failed", "partial", "failed"]
        assert (await _source(session_factory, failed_id)).health_status == "degraded"
        assert (await _source(session_factory, good_id)).health_status == "degraded"
        assert (await _source(session_factory, html_id)).health_status == "unavailable"
        for _ in range(2):
            clock.elapsed += 60
            await service.collect_source(failed_id)
        assert (await _source(session_factory, failed_id)).health_status == "unavailable"
        received = [json.loads(await asyncio.wait_for(alerts.get(), 1)) for _ in range(2)]
        assert [event["payload"]["state"] for event in received] == ["DEGRADED", "DISCONNECTED"]
        for event in received:
            assert parse_platform_event(json.dumps(event)).payload.component == (
                f"context.source.{failed_id}"
            )
            assert "https:" not in json.dumps(event)
        clock.elapsed += 61
        await service.refresh_health()
        assert (await _source(session_factory, good_id)).health_status == "stale"
    finally:
        await connection.close()


async def test_retry_after_above_inline_budget_is_deferred_across_restart(
    db_session, session_factory
):
    source_id = await _add_source(session_factory)
    clock, adapter = _Clock(), _Adapter()
    adapter.outcomes[source_id].append(NewsFetchError("http_429", retryable=True, retry_after=300))
    service = _service(session_factory, adapter, clock, max_retry_delay_seconds=10)
    job = await service.collect_source(source_id)
    assert job.attempts == 1 and job.next_retry_at == _T0 + timedelta(seconds=300)
    assert clock.delays == []
    restarted = _service(session_factory, adapter, clock)
    clock.elapsed = 60
    assert await restarted.collect_source(source_id) is None
    assert len(adapter.calls) == 1


async def test_cancel_overlap_and_job_survives_recovery(db_session, session_factory):
    source_id = await _add_source(session_factory)
    clock, adapter = _Clock(), _Adapter()
    adapter.gates[source_id] = asyncio.Event()
    adapter.outcomes[source_id].append(_batch(clock))
    service = _service(session_factory, adapter, clock)
    task = asyncio.create_task(service.collect_source(source_id))
    await asyncio.wait_for(adapter.entered[source_id].wait(), 1)
    assert (await service.latest_job(source_id)).status == "running"
    await service.recover_running()
    assert (await service.latest_job(source_id)).status == "running"
    assert await service.collect_source(source_id) is None
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    cancelled = await service.latest_job(source_id)
    assert cancelled.status == "failed" and cancelled.error == "cancelled"
    assert (await _source(session_factory, source_id)).last_success_at is None
    async with session_factory() as session:
        job = await ContextRepository(session, notify_channel="test_news_events").save_job(
            ContextJob(source_id=source_id, started_at=clock.now())
        )
    restarted = _service(session_factory, adapter, clock)
    await restarted.recover_running()
    recovered = await restarted.latest_job(source_id)
    assert recovered.id == job.id and recovered.status == "failed"
    assert recovered.error == "interrupted"


async def test_old_completion_after_takeover_cannot_change_raw_or_health(
    db_session, session_factory
):
    source_id = await _add_source(session_factory)
    clock, adapter = _Clock(), _Adapter()
    adapter.gates[source_id] = asyncio.Event()
    adapter.outcomes[source_id].append(_batch(clock))
    old = _service(session_factory, adapter, clock)
    task = asyncio.create_task(old.collect_source(source_id))
    await asyncio.wait_for(adapter.entered[source_id].wait(), 1)
    successor = _service(session_factory, adapter, clock)
    await successor.recover_running()
    recovered = await successor.latest_job(source_id)
    adapter.gates[source_id].set()
    await asyncio.wait_for(task, 1)
    persisted = await successor.latest_job(source_id)
    assert persisted == recovered
    assert (await _source(session_factory, source_id)).last_success_at is None
    async with session_factory() as session:
        assert await session.scalar(select(func.count()).select_from(ContextRawItemRecord)) == 0


async def test_atomic_finalize_rollback_preserves_job_health_and_notification(
    db_session, session_factory, postgres_url
):
    class _FailRawRepository(ContextRepository):
        async def append_raw_items(self, items, *, commit=True):
            raise RuntimeError("injected persistence failure")

    source_id = await _add_source(session_factory, priority="P0")
    clock, adapter = _Clock(), _Adapter()
    adapter.outcomes[source_id].append(_batch(clock, partial=True))
    service = _service(session_factory, adapter, clock, repository_type=_FailRawRepository)
    connection = await asyncpg.connect(
        make_url(postgres_url).set(drivername="postgresql").render_as_string(hide_password=False)
    )
    alerts = asyncio.Queue()
    await connection.add_listener("test_news_events", lambda *args: alerts.put_nowait(args[-1]))
    try:
        with pytest.raises(RuntimeError, match="injected"):
            await service.collect_source(source_id)
        assert (await service.latest_job(source_id)).status == "running"
        source = await _source(session_factory, source_id)
        assert source.last_success_at is None and source.etag is None
        assert source.health_status == "healthy"
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(alerts.get(), 0.05)
    finally:
        await connection.close()


async def test_payload_limit_fails_job_without_claiming_success(db_session, session_factory):
    source_id = await _add_source(session_factory)
    clock, adapter = _Clock(), _Adapter()
    adapter.outcomes[source_id].append(_batch(clock))
    service = _service(session_factory, adapter, clock, raw_parser_max_bytes=10)
    job = await service.collect_source(source_id)
    assert job.status == "failed" and job.error == "raw_payload_too_large"
    assert (await _source(session_factory, source_id)).last_success_at is None
    async with session_factory() as session:
        assert await session.scalar(select(func.count()).select_from(ContextRawItemRecord)) == 0


async def test_lost_pg_lease_stops_jobs_and_releases_for_successor(
    db_session, session_factory, db_engine
):
    source_id = await _add_source(session_factory)
    clock, adapter = _Clock(), _Adapter()
    adapter.gates[source_id] = asyncio.Event()
    adapter.outcomes[source_id].append(_batch(clock))
    lease = NewsSchedulerLease(db_engine)
    worker = NewsScheduler(
        _service(session_factory, adapter, clock),
        AsyncIOScheduler(timezone="UTC"),
        lease,
        NewsSettings(_env_file=None, lease_check_seconds=0.2, refresh_seconds=3600),
        project=_no_projection,
    )
    try:
        assert await worker.start()
        collecting = asyncio.create_task(worker.collect(source_id))
        await asyncio.wait_for(adapter.entered[source_id].wait(), 1)
        async with db_engine.connect() as killer:
            async with lease._lock:
                pid = await lease._connection.scalar(select(func.pg_backend_pid()))
                await lease._connection.commit()
            assert await killer.scalar(select(func.pg_terminate_backend(pid)))
        await asyncio.wait_for(worker.stopped.wait(), 2)
        await asyncio.gather(collecting, return_exceptions=True)
        job = await worker._ingestion.latest_job(source_id)
        assert job.status == "failed" and job.error == "cancelled"
        successor = NewsSchedulerLease(db_engine)
        try:
            assert await successor.acquire()
        finally:
            await successor.close()
    finally:
        await worker.stop()
        await asyncio.sleep(0)


async def test_all_disabled_sources_produce_no_jobs_or_fetches(
    db_session, session_factory, db_engine
):
    source_id = await _add_source(session_factory, enabled=False)
    clock, adapter = _Clock(), _Adapter()
    scheduler = AsyncIOScheduler(timezone="UTC")
    worker = NewsScheduler(
        _service(session_factory, adapter, clock),
        scheduler,
        NewsSchedulerLease(db_engine),
        NewsSettings(_env_file=None, lease_check_seconds=3600),
        project=_no_projection,
    )
    try:
        assert await worker.start()
        assert [job.id for job in scheduler.get_jobs()] == ["news-registry"]
        await worker.collect(source_id)
        assert adapter.calls == []
        async with session_factory() as session:
            assert await session.scalar(select(func.count()).select_from(ContextJobRecord)) == 0
    finally:
        await worker.stop()
        await asyncio.sleep(0)


@pytest.mark.parametrize("retryable, expected_attempts", [(False, 1), (True, 3)])
async def test_retry_is_bounded_with_jitter_and_does_not_repeat_404(
    db_session, session_factory, retryable, expected_attempts
):
    source_id = await _add_source(session_factory)
    clock, adapter = _Clock(), _Adapter()
    adapter.outcomes[source_id].extend(
        [NewsFetchError("http_500" if retryable else "http_404", retryable=retryable)] * 3
    )
    service = _service(
        session_factory,
        adapter,
        clock,
        max_attempts=3,
        max_retry_delay_seconds=0.6,
    )
    job = await service.collect_source(source_id)
    assert job.status == "failed" and job.attempts == expected_attempts
    assert len(adapter.calls) == expected_attempts
    assert clock.delays == ([0.55, 0.6] if retryable else [])


async def test_timeout_finalizes_durable_job_and_releases_source_overlap(
    db_session, session_factory
):
    source_id = await _add_source(session_factory)
    clock, adapter = _Clock(), _Adapter()
    adapter.gates[source_id] = asyncio.Event()
    service = _service(session_factory, adapter, clock, http_timeout_seconds=0.01, max_attempts=1)
    job = await service.collect_source(source_id)
    assert job.status == "failed" and job.error == "deadline_exceeded"
    assert source_id not in service._active
    assert (await service.latest_job(source_id)).status == "failed"


async def test_304_refreshes_health_without_creating_raw_items(db_session, session_factory):
    source_id = await _add_source(
        session_factory,
        health_status="stale",
        last_success_at=_T0 - timedelta(hours=1),
        etag="confirmed-cache",
        consecutive_errors=2,
        last_error="http_500",
    )
    clock, adapter = _Clock(), _Adapter()
    adapter.outcomes[source_id].append(_batch(clock, status=304))
    assert (await _service(session_factory, adapter, clock).collect_source(source_id)).status == (
        "success"
    )
    source = await _source(session_factory, source_id)
    assert source.health_status == "healthy" and source.last_success_at == _T0
    assert source.consecutive_errors == 0 and source.last_error is None
    async with session_factory() as session:
        assert await session.scalar(select(func.count()).select_from(ContextRawItemRecord)) == 0


async def test_public_json_adapter_fraction_preserves_exact_pg_parser_payload(
    db_session, session_factory
):
    class _Fetcher:
        async def fetch(self, source, **kwargs):
            return FetchedDocument(
                url=source.url,
                body=b'[{"id":"metric","value":0.123456789012345678}]',
                status_code=200,
                fetched_at=_T0,
            )

    source_id = await _add_source(session_factory)
    clock = _Clock()
    service = _service(session_factory, JSONAPIAdapter(_Fetcher()), clock)
    assert (await service.collect_source(source_id)).status == "success"
    async with session_factory() as session:
        raw = (await session.scalars(select(ContextRawItemRecord))).one()
        assert raw.parser_payload == {"id": "metric", "value": "0.123456789012345678"}


async def test_existing_running_claim_prevents_second_fetch_then_orphan_recovers(
    db_session, session_factory
):
    source_id = await _add_source(session_factory)
    clock, adapter = _Clock(), _Adapter()
    async with session_factory() as session:
        await ContextRepository(session, notify_channel="test_news_events").save_job(
            ContextJob(source_id=source_id, started_at=_T0)
        )
    service = _service(session_factory, adapter, clock)
    assert await service.collect_source(source_id) is None
    assert not adapter.calls
    await service.recover_running()
    clock.elapsed += 60
    adapter.outcomes[source_id].append(_batch(clock))
    assert (await service.collect_source(source_id)).status == "success"
    assert len(adapter.calls) == 1


async def test_enabled_fresh_seed_stays_unavailable_until_success(db_session, session_factory):
    source_id = await _add_source(
        session_factory,
        enabled=False,
        health_status="unavailable",
        priority="P0",
    )
    clock, adapter = _Clock(), _Adapter()
    service = _service(session_factory, adapter, clock)
    async with session_factory() as session:
        await session.execute(
            update(ContextSourceRecord)
            .where(ContextSourceRecord.id == source_id)
            .values(enabled=True)
        )
        await session.commit()
    await service.refresh_health()
    source = await _source(session_factory, source_id)
    assert source.health_status == "unavailable" and source.last_success_at is None
    assert adapter.calls == []
    adapter.outcomes[source_id].append(_batch(clock))
    assert (await service.collect_source(source_id)).status == "success"
    assert (await _source(session_factory, source_id)).health_status == "healthy"


@pytest.mark.parametrize("interval", [10800, 43200, 86400])
async def test_successful_admission_bootstraps_full_collection_without_waiting_for_interval(
    db_session, session_factory, interval
):
    source_id = await _add_source(
        session_factory,
        poll_interval_seconds=interval,
        last_checked_at=_T0,
        last_success_at=_T0,
        health_status="healthy",
    )
    clock, adapter = _Clock(), _Adapter()
    adapter.outcomes[source_id].append(_batch(clock))
    service = _service(session_factory, adapter, clock)
    source = await _source(session_factory, source_id)
    assert await service.latest_job(source_id) is None
    assert service.next_due(source, None) == _T0
    job = await service.collect_source(source_id)
    assert job.status == "success" and adapter.calls == [(source_id, None)]
    async with session_factory() as session:
        assert (
            await session.scalar(
                select(func.count())
                .select_from(ContextRawItemRecord)
                .where(ContextRawItemRecord.source_id == source_id)
            )
            == 1
        )
    assert (await service.latest_job(source_id)).status == "success"
    assert service.next_due(await _source(session_factory, source_id), job) == (
        _T0 + timedelta(seconds=interval)
    )


async def test_first_304_cannot_create_observation_or_confirm_unknown_cache(
    db_session, session_factory
):
    source_id = await _add_source(
        session_factory,
        health_status="unavailable",
        etag="unverified",
        last_modified="unknown",
    )
    clock, adapter = _Clock(), _Adapter()
    adapter.outcomes[source_id].append(_batch(clock, status=304))
    service = _service(session_factory, adapter, clock)
    job = await service.collect_source(source_id)
    assert job.status == "failed" and job.error == "unverified_not_modified"
    source = await _source(session_factory, source_id)
    assert source.health_status == "unavailable" and source.last_success_at is None
    assert source.etag is None and source.last_modified is None
