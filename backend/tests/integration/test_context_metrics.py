"""Measured projection telemetry and durable news/trading aggregates on PostgreSQL."""

import asyncio
from datetime import timedelta
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import func, select
from src.db.models import ContextEventRecord, ContextObservationRecord
from src.domain.context.pipeline import ContextPolicy
from src.exceptions import RepositoryError
from src.infrastructure.persistence.repositories.context_observation import (
    ContextObservationRepository,
)
from src.infrastructure.persistence.repositories.operations import OperationsRepository
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from src.services.context_normalization import EventNormalizationService
from src.services.context_snapshot import ContextProjectionService, MarketContextService
from src.services.ports.context_pipeline import ContextProjectionObservation
from tests.integration.repositories.test_protection_status_repository import (
    _fill,
    _intent,
    _order,
    _status,
)
from tests.integration.test_context_pipeline import T0, raw, repositories, source


def observer(session_factory):
    async def save(observation):
        async with session_factory() as session:
            await ContextObservationRepository(session).save(observation)

    return save


async def metrics(session_factory, now=T0, environment="demo"):
    async with session_factory() as session:
        return await OperationsRepository(session, environment).metrics(now)


async def test_never_observed_metrics_are_null_and_empty_gauges_zero(db_session, session_factory):
    values = await metrics(session_factory)
    for name in (
        "deduplication_ratio",
        "context_snapshot_age",
        "context_pipeline_duration",
        "context_pipeline_success",
        "context_pipeline_observation_age_seconds",
    ):
        assert values[name] is None
    assert values["context_story_revisions_total"] == 0
    assert values["unprotected_open_positions_total"] == 0


async def test_projection_measures_monotonic_duration_and_other_process_reads_it(
    db_session, session_factory
):
    identifier = await source(session_factory)
    second = await source(session_factory, name="reprint")
    empty = await source(session_factory, name="empty")
    await raw(session_factory, identifier)
    await raw(session_factory, second, external_id="copy")
    factory, policy = repositories(session_factory), ContextPolicy()
    normalization = EventNormalizationService(factory, policy)
    assert (await normalization.normalize_pending()).processed == 2
    assert (await metrics(session_factory))["deduplication_ratio"] == pytest.approx(0.5)
    await raw(
        session_factory,
        identifier,
        title="Bitcoin corrected maintenance report",
        at=T0 + timedelta(seconds=1),
    )
    now = T0 + timedelta(seconds=2)
    ticks = iter([10.0, 13.75])
    projection = ContextProjectionService(
        normalization,
        MarketContextService(factory, policy, utc_now=lambda: now),
        lease_valid=AsyncMock(spec=lambda: None, return_value=True),
        utc_now=lambda: now,
        monotonic=lambda: next(ticks),
        observer=observer(session_factory),
    )
    await projection.run_once()
    values = await metrics(session_factory, now + timedelta(seconds=30))
    assert values["context_pipeline_duration"] == 3.75
    assert values["context_pipeline_success"] == 1
    assert values["context_pipeline_observation_age_seconds"] == 30
    assert values["context_snapshot_age"] == 30
    assert values["deduplication_ratio"] == pytest.approx(0.5)
    assert values["context_story_revisions_total"] == 1
    assert values[f"items_per_source{{source_id={identifier}}}"] == 2
    assert values[f"items_per_source{{source_id={second}}}"] == 1
    assert values[f"items_per_source{{source_id={empty}}}"] == 0
    assert sum(v for k, v in values.items() if k.startswith("events_by_category{")) == 1
    async with session_factory() as session:
        row = await session.get(ContextObservationRecord, 1)
        # A constant wall clock cannot have produced this measured duration.
        assert row.started_at == row.finished_at == now
        assert await session.scalar(select(func.count()).select_from(ContextObservationRecord)) == 1


async def test_corrections_alone_do_not_count_as_deduplication(db_session, session_factory):
    identifier = await source(session_factory)
    await raw(session_factory, identifier)
    await raw(
        session_factory, identifier, title="Bitcoin amended report", at=T0 + timedelta(seconds=1)
    )
    await EventNormalizationService(
        repositories(session_factory), ContextPolicy()
    ).normalize_pending()
    values = await metrics(session_factory)
    assert values["deduplication_ratio"] == 0
    assert values["context_story_revisions_total"] == 1
    async with session_factory() as session:
        session.add(
            ContextEventRecord(
                event_type="https://unsafe.example",
                title="Legacy unknown category",
                observed_at=T0,
            )
        )
        await session.commit()
    values = await metrics(session_factory)
    assert values["events_by_category{category=other}"] == 1
    assert all("https://" not in key for key in values)


@pytest.mark.parametrize("outcome", ["failure", "cancellation", "lost_lease"])
async def test_failed_passes_are_observed_without_hiding_failure(
    db_session, session_factory, outcome
):
    started = asyncio.Event()
    normalization = AsyncMock(spec=EventNormalizationService)
    snapshots = AsyncMock(spec=MarketContextService)
    lease = AsyncMock(spec=lambda: None, return_value=True)
    if outcome == "failure":
        normalization.normalize_pending.side_effect = RuntimeError("projection failed")
    elif outcome == "cancellation":

        async def blocked():
            started.set()
            await asyncio.Event().wait()

        normalization.normalize_pending.side_effect = blocked
    else:
        lease.side_effect = [True, False]
    ticks = iter([2.0, 4.5])
    service = ContextProjectionService(
        normalization,
        snapshots,
        lease_valid=lease,
        utc_now=lambda: T0,
        monotonic=lambda: next(ticks),
        observer=observer(session_factory),
    )
    if outcome == "failure":
        with pytest.raises(RuntimeError, match="projection failed"):
            await service.run_once()
    elif outcome == "cancellation":
        task = asyncio.create_task(service.run_once())
        await asyncio.wait_for(started.wait(), 5)
        # A concurrent skipped invocation neither overlaps nor overwrites the sample.
        await service.run_once()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    else:
        await service.run_once()
    values = await metrics(session_factory, T0 + timedelta(seconds=8))
    assert values["context_pipeline_duration"] == 2.5
    assert values["context_pipeline_success"] == 0
    assert values["context_pipeline_observation_age_seconds"] == 8
    snapshots.build_snapshot.assert_not_called()


async def test_skipped_owner_does_not_create_measurement_and_observer_failure_is_isolated(
    db_session, session_factory
):
    normalization = AsyncMock(spec=EventNormalizationService)
    service = ContextProjectionService(
        normalization,
        AsyncMock(spec=MarketContextService),
        lease_valid=AsyncMock(spec=lambda: None, return_value=False),
        observer=observer(session_factory),
    )
    await service.run_once()
    normalization.normalize_pending.assert_not_called()
    assert (await metrics(session_factory))["context_pipeline_duration"] is None
    normalization.normalize_pending.side_effect = RuntimeError("original failure")
    failing_observer = AsyncMock(spec=observer(session_factory), side_effect=RepositoryError("db"))
    service = ContextProjectionService(
        normalization,
        AsyncMock(spec=MarketContextService),
        lease_valid=AsyncMock(spec=lambda: None, return_value=True),
        observer=failing_observer,
    )
    with pytest.raises(RuntimeError, match="original failure"):
        await service.run_once()
    assert failing_observer.await_args.args[0].succeeded is False


async def test_delayed_observer_cannot_replace_newer_failed_observation(
    db_session, session_factory
):
    save = observer(session_factory)
    await save(
        ContextProjectionObservation(
            started_at=T0,
            finished_at=T0 + timedelta(seconds=10),
            duration_seconds=7,
            succeeded=False,
        )
    )
    await save(
        ContextProjectionObservation(
            started_at=T0,
            finished_at=T0 + timedelta(seconds=5),
            duration_seconds=3,
            succeeded=True,
        )
    )
    values = await metrics(session_factory, T0 + timedelta(seconds=11))
    assert values["context_pipeline_duration"] == 7
    assert values["context_pipeline_success"] == 0
    assert values["context_pipeline_observation_age_seconds"] == 1


async def test_unprotected_count_is_distinct_and_includes_filled_without_record(
    db_session, session_factory
):
    async with session_factory() as session:
        repository = TradingJournalRepository(session)
        for entry_id, environment in (("one", "demo"), ("two", "demo"), ("other", "paper")):
            intent = _intent(entry_id, environment=environment)
            await repository.save_intent(intent)
            await repository.save_exchange_order(_order(intent))
            await repository.append_fills([_fill(intent, exec_id=f"fill-{entry_id}")])
        # This entry appears in both fail-closed predicates and must count once.
        await repository.save_protection_status(_status("one"))
        assert await repository.count_unprotected_entries("demo") == 2
        assert await repository.count_unprotected_entries("paper") == 1
        assert await repository.count_unprotected_entries() == 3
        assert await repository.has_unprotected_entries("demo")
    assert (await metrics(session_factory))["unprotected_open_positions_total"] == 2
