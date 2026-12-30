"""Trading snapshots separate publication recency from first ingestion time."""

from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

import pytest
from src.domain.context import ContextEvent, ContextEventEvidence, ContextSnapshot
from src.domain.context.pipeline import (
    ContextEventView,
    ContextHealth,
    ContextPolicy,
    NormalizationReport,
)
from src.services.context_snapshot import ContextProjectionService, MarketContextService

T0 = datetime(2030, 1, 20, 12, tzinfo=UTC)


def event(identifier, published_at, *, primary=False, observed_at=T0, event_time=None):
    return ContextEventView(
        event=ContextEvent(
            id=identifier,
            event_type="macro_scheduled" if event_time else "market_news",
            title=f"Story {identifier}",
            symbols=[] if event_time else ["ETHUSDT"],
            observed_at=observed_at,
            published_at=published_at,
            event_time=event_time,
        ),
        primary=primary,
        raw_item_ids=[identifier],
        evidence=[
            ContextEventEvidence(
                id=identifier,
                event_id=identifier,
                source_id=identifier,
                url=f"https://source{identifier}.example/story",
                observed_at=observed_at,
                published_at=published_at,
            )
        ],
    )


def build(events, policy=None):
    service = MarketContextService(None, policy or ContextPolicy(), utc_now=lambda: T0)
    return service._build(["ETHUSDT"], T0, events, [], ContextHealth(overall="ok"), [])


def test_archived_primary_and_undated_news_cannot_displace_recent_publications():
    archive = event(1, T0 - timedelta(days=365), primary=True)
    recent = event(2, T0 - timedelta(hours=1))
    older_recent = event(3, T0 - timedelta(hours=24))
    undated = event(4, None, primary=True)
    payload = build([archive, older_recent, undated, recent], ContextPolicy(max_snapshot_events=2))
    assert [view.event.id for view in payload.recent_events] == [2, 3]
    assert payload.recent_events[0].significance_score > payload.recent_events[1].significance_score
    assert [fact.id for fact in payload.evidence] == [2, 3]
    assert payload.input_item_ids == [1, 2, 3, 4]
    assert any("unknown publication dates" in item for item in payload.limitations)
    assert undated.event.published_at is None
    assert archive.event.observed_at == T0


def test_upcoming_calendar_uses_event_time_and_keeps_observation_and_publication_guards():
    upcoming = T0 + timedelta(hours=1)
    old_calendar = event(
        1,
        T0 - timedelta(days=365),
        primary=True,
        observed_at=T0 - timedelta(days=1),
        event_time=upcoming,
    )
    undated_calendar = event(2, None, primary=True, event_time=upcoming)
    future_observation = event(
        3, T0, primary=True, observed_at=T0 + timedelta(seconds=1), event_time=upcoming
    )
    future_publication = event(4, T0 + timedelta(seconds=1), primary=True, event_time=upcoming)
    payload = build([old_calendar, undated_calendar, future_observation, future_publication])
    assert {view.event.id for view in payload.upcoming_events} == {1, 2}
    assert payload.recent_events == []
    assert payload.input_item_ids == [1, 2]
    assert {fact.id for fact in payload.evidence} == {1, 2}
    assert {identifier for trend in payload.trends for identifier in trend.event_ids} == {1, 2}
    assert undated_calendar.event.published_at is None


@pytest.mark.parametrize(("previous_version", "expected_builds"), [("2", 2), ("3", 0)])
async def test_projection_replaces_old_policy_immediately_without_mutating_history(
    previous_version, expected_builds
):
    policy = ContextPolicy()
    old_payload = build([], policy.model_copy(update={"version": previous_version}))
    previous = ContextSnapshot(
        as_of=T0,
        valid_until=old_payload.valid_until,
        symbols=["ETHUSDT"],
        payload=old_payload.model_dump(mode="json"),
        input_hash=old_payload.input_hash,
    )
    frozen = previous.model_dump(mode="json")
    snapshots = MarketContextService(None, policy, utc_now=lambda: T0)
    snapshots.latest_snapshot = AsyncMock(return_value=previous)
    snapshots.source_health = AsyncMock(return_value=old_payload.health)
    snapshots.build_snapshot = AsyncMock()
    normalization = AsyncMock()
    normalization.normalize_pending.return_value = NormalizationReport()
    service = ContextProjectionService(
        normalization, snapshots, lease_valid=AsyncMock(return_value=True), utc_now=lambda: T0
    )
    await service.run_once()
    assert snapshots.build_snapshot.await_count == expected_builds
    assert previous.model_dump(mode="json") == frozen
