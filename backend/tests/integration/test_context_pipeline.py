"""Durable normalization/revisions/context snapshots against real PostgreSQL."""

import asyncio
import json
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from sqlalchemy import func, select, update
from src.db.models import ContextSourceRecord
from src.db.models.context import (
    ContextEventEvidenceRecord,
    ContextEventRecord,
    ContextEventRevisionRecord,
    ContextJobRecord,
    ContextRawItemRecord,
    ContextUpdateRecord,
)
from src.domain.context import ContextRawItem
from src.domain.context.normalization import fingerprint
from src.domain.context.pipeline import ContextPolicy, MarketContextPayload
from src.infrastructure.persistence.repositories.context import ContextRepository
from src.infrastructure.persistence.repositories.context_pipeline import ContextPipelineRepository
from src.services.context_normalization import EventNormalizationService
from src.services.context_snapshot import (
    ContextPipelineReadService,
    ContextProjectionService,
    MarketContextService,
    PromptContextProvider,
)

T0 = datetime(2030, 1, 20, 12, tzinfo=UTC)


async def source(
    session_factory, *, name="source", selector=None, url="https://source.example/feed"
):
    async with session_factory() as session:
        row = ContextSourceRecord(
            name=name,
            kind="ics" if selector == "bls_ics" else "json_api",
            url=url,
            enabled=True,
            poll_interval_seconds=60,
            created_at=T0 - timedelta(days=30),
            updated_at=T0 - timedelta(days=30),
            parser_config={"adapter": selector} if selector else {},
        )
        session.add(row)
        await session.commit()
        return row.id


async def raw(
    session_factory,
    source_id,
    *,
    external_id="one",
    at=T0,
    title="Bitcoin network reports a scheduled maintenance window",
    description="Original",
    url="https://news.example/article?utm_source=fixture",
    payload=None,
):
    data = payload or {}
    content = fingerprint(json.dumps([title, description, data], sort_keys=True))
    item = ContextRawItem(
        source_id=source_id,
        external_id=external_id,
        source_url=url,
        fetched_at=at,
        title=title,
        description=description,
        parser_payload=data,
        content_hash=content,
        ingestion_key=fingerprint(f"{external_id or url}|{content}"),
    )
    async with session_factory() as session:
        await ContextRepository(session, notify_channel="test_context").append_raw_items([item])


def repositories(session_factory, repository_type=ContextPipelineRepository):
    @asynccontextmanager
    async def factory():
        async with session_factory() as session:
            yield repository_type(session)

    return factory


async def test_normalization_is_idempotent_and_concurrent_polls_preserve_raw_revisions(
    db_session, session_factory
):
    identifier = await source(session_factory)
    await asyncio.gather(*(raw(session_factory, identifier) for _ in range(5)))
    service = EventNormalizationService(repositories(session_factory), ContextPolicy())
    reports = await asyncio.gather(service.normalize_pending(), service.normalize_pending())
    assert sum(report.processed for report in reports) == 1
    assert (await service.normalize_pending()).processed == 0
    await raw(
        session_factory,
        identifier,
        title="Bitcoin corrected maintenance report",
        at=T0 + timedelta(hours=1),
    )
    assert (await service.normalize_pending()).processed == 1
    async with session_factory() as session:
        assert await session.scalar(select(func.count()).select_from(ContextRawItemRecord)) == 2
        assert await session.scalar(select(func.count()).select_from(ContextEventRecord)) == 1
        assert (
            await session.scalar(select(func.count()).select_from(ContextEventRevisionRecord)) == 2
        )
        assert await session.scalar(select(func.count()).select_from(ContextUpdateRecord)) == 2
        repository = ContextPipelineRepository(session)
        before = await repository.events_as_of(T0, limit=20)
        after = await repository.events_as_of(T0 + timedelta(hours=2), limit=20)
        assert before[0].event.title == "Bitcoin network reports a scheduled maintenance window"
        assert after[0].event.title == "Bitcoin corrected maintenance report"
        assert before[0].revision_id != after[0].revision_id


async def test_five_reprints_are_one_rumor_without_independent_confirmation(
    db_session, session_factory
):
    for index in range(5):
        identifier = await source(session_factory, name=f"copy-{index}")
        await raw(session_factory, identifier, url=f"https://copy{index}.example/story")
    service = EventNormalizationService(repositories(session_factory), ContextPolicy())
    assert (await service.normalize_pending()).processed == 5
    async with session_factory() as session:
        events = await ContextPipelineRepository(session).events_as_of(T0, limit=20)
        assert len(events) == 1 and len(events[0].evidence) == 5
        assert events[0].event.status == "rumor" and events[0].event.source_count == 1
        assert not events[0].primary


async def test_different_headlines_are_one_story_with_evidence_and_lower_revision_novelty(
    db_session, session_factory
):
    titles = [
        "Bybit suspends Bitcoin withdrawals after wallet security incident",
        "Bitcoin withdrawals halted by Bybit following wallet security incident",
        "Wallet security incident: Bybit halts Bitcoin withdrawals",
        "Bybit withdrawal suspension follows Bitcoin wallet security incident",
        "Bitcoin wallet security incident prompts Bybit withdrawal suspension",
    ]
    description = (
        "Bybit suspended Bitcoin withdrawals following a wallet security incident "
        "affecting customer balances."
    )
    for index, title in enumerate(titles):
        identifier = await source(session_factory, name=f"retelling-{index}")
        await raw(
            session_factory,
            identifier,
            title=title,
            description=description,
            at=T0 + timedelta(minutes=index),
            url=f"https://copy{index}.example/retelling",
        )
    normalizer = EventNormalizationService(repositories(session_factory), ContextPolicy())
    assert (await normalizer.normalize_pending()).processed == 5
    assert (await normalizer.normalize_pending()).processed == 0
    async with session_factory() as session:
        repository = ContextPipelineRepository(session)
        initial = (await repository.events_as_of(T0, limit=20))[0]
        events = await repository.events_as_of(T0 + timedelta(minutes=5), limit=20)
        assert len(events) == 1
        story = events[0]
        assert story.event.title == titles[0] and story.event.observed_at == T0
        assert len(story.evidence) == 5 and len(story.raw_item_ids) == 5
        assert story.event.source_count == 1 and story.event.status == "rumor"
        assert initial.novelty_score == 1 and story.novelty_score == 0
        assert len(initial.evidence) == 1 and len(initial.raw_item_ids) == 1
        assert (
            await session.scalar(select(func.count()).select_from(ContextEventEvidenceRecord)) == 5
        )
        assert (
            await session.scalar(select(func.count()).select_from(ContextEventRevisionRecord)) == 5
        )


async def test_similar_headlines_with_different_numbers_are_distinct_stories(
    db_session, session_factory
):
    for index, amount in enumerate(["50", "60"]):
        identifier = await source(session_factory, name=f"incident-{index}")
        await raw(
            session_factory,
            identifier,
            title="Bybit suspends Bitcoin withdrawals after wallet incident",
            description=(
                f"Bybit reports wallet losses of {amount} million dollars during the incident."
            ),
            url=f"https://copy{index}.example/incident",
        )
    await EventNormalizationService(
        repositories(session_factory), ContextPolicy()
    ).normalize_pending()
    async with session_factory() as session:
        events = await ContextPipelineRepository(session).events_as_of(T0, limit=20)
        assert len(events) == 2 and all(len(item.evidence) == 1 for item in events)


async def test_ambiguous_candidates_stay_separate_and_same_source_articles_are_not_guessed(
    db_session, session_factory
):
    first = await source(session_factory, name="publisher")
    for external_id in ["incident-a", "incident-b"]:
        await raw(
            session_factory,
            first,
            external_id=external_id,
            url=f"https://publisher.example/{external_id}",
        )
    second = await source(session_factory, name="other")
    await raw(session_factory, second, url="https://other.example/story")
    await EventNormalizationService(
        repositories(session_factory), ContextPolicy()
    ).normalize_pending()
    async with session_factory() as session:
        events = await ContextPipelineRepository(session).events_as_of(T0, limit=20)
        assert len(events) == 3


async def test_future_publication_cannot_supply_facts_to_an_earlier_retelling(
    db_session, session_factory
):
    official = await source(
        session_factory,
        name="official",
        selector="bybit_announcements",
        url="https://announcements.bybit.com/feed",
    )
    title = "Bybit suspends Bitcoin withdrawals after wallet security incident"
    description = (
        "Bybit suspended Bitcoin withdrawals following a wallet security incident "
        "affecting customer balances."
    )
    public = {"published_at": T0.isoformat(), "event_time": (T0 + timedelta(hours=4)).isoformat()}
    await raw(
        session_factory,
        official,
        title=title,
        description=description,
        url="https://announcements.bybit.com/article",
        payload=public,
    )
    normalizer = EventNormalizationService(repositories(session_factory), ContextPolicy())
    await normalizer.normalize_pending()
    await raw(
        session_factory,
        official,
        title=title,
        description=description,
        url="https://announcements.bybit.com/article",
        at=T0 + timedelta(hours=1),
        payload={
            "published_at": (T0 + timedelta(hours=3)).isoformat(),
            "event_time": (T0 + timedelta(hours=5)).isoformat(),
        },
    )
    await normalizer.normalize_pending()
    copy = await source(session_factory, name="secondary")
    await raw(
        session_factory,
        copy,
        title="Bitcoin withdrawals halted by Bybit following wallet security incident",
        description=description,
        at=T0 + timedelta(hours=2),
        url="https://secondary.example/article",
        payload=public,
    )
    await normalizer.normalize_pending()
    async with session_factory() as session:
        repository = ContextPipelineRepository(session)
        before = (await repository.events_as_of(T0 + timedelta(hours=2), limit=20))[0]
        after = (await repository.events_as_of(T0 + timedelta(hours=3), limit=20))[0]
        assert before.event.event_time == T0 + timedelta(hours=4)
        assert before.event.status == "confirmed" and before.novelty_score == 0
        assert len(before.evidence) == 2 and len(before.raw_item_ids) == 2
        assert after.event.event_time == T0 + timedelta(hours=5)
        assert after.event.status == "corrected" and after.novelty_score >= Decimal("0.5")
        assert len(after.raw_item_ids) == 3
        assert await session.scalar(select(func.count()).select_from(ContextEventRecord)) == 1
        assert (
            await session.scalar(select(func.count()).select_from(ContextEventEvidenceRecord)) == 3
        )


async def test_future_first_version_preserves_source_identity_without_leaking_content(
    db_session, session_factory
):
    identifier = await source(session_factory)
    await raw(
        session_factory,
        identifier,
        title="Future Bitcoin withdrawal notice",
        payload={"published_at": (T0 + timedelta(hours=3)).isoformat()},
    )
    normalizer = EventNormalizationService(repositories(session_factory), ContextPolicy())
    await normalizer.normalize_pending()
    await raw(
        session_factory,
        identifier,
        at=T0 + timedelta(hours=1),
        title="Public Bitcoin maintenance notice",
        payload={"published_at": (T0 + timedelta(hours=1)).isoformat()},
    )
    await normalizer.normalize_pending()
    async with session_factory() as session:
        repository = ContextPipelineRepository(session)
        assert await repository.events_as_of(T0, limit=20) == []
        visible = (await repository.events_as_of(T0 + timedelta(hours=2), limit=20))[0]
        assert visible.event.title == "Public Bitcoin maintenance notice"
        assert visible.novelty_score == 1 and len(visible.raw_item_ids) == 1
        assert len(visible.evidence) == 1
        assert await session.scalar(select(func.count()).select_from(ContextEventRecord)) == 1


async def test_candidate_cap_does_not_choose_a_potentially_ambiguous_story(
    db_session, session_factory
):
    publisher = await source(session_factory)
    await raw(session_factory, publisher, external_id="first")
    await raw(
        session_factory,
        publisher,
        external_id="second",
        title="Ethereum developers schedule the next protocol upgrade",
        url="https://news.example/second",
    )
    secondary = await source(session_factory, name="copy")
    await raw(session_factory, secondary, url="https://secondary.example/first")
    await EventNormalizationService(
        repositories(session_factory), ContextPolicy(cluster_candidate_limit=1)
    ).normalize_pending()
    async with session_factory() as session:
        events = await ContextPipelineRepository(session).events_as_of(T0, limit=20)
        assert len(events) == 3


async def test_official_revision_and_retraction_are_visible_only_when_observed(
    db_session, session_factory
):
    identifier = await source(
        session_factory, selector="bls_ics", url="https://www.bls.gov/feed.ics"
    )
    body = "BEGIN:VEVENT\nDTSTAMP:20300120T110000Z\nDTSTART:20300121T130000Z\nEND:VEVENT"
    await raw(
        session_factory, identifier, url="https://www.bls.gov/feed.ics", payload={"ical": body}
    )
    service = EventNormalizationService(repositories(session_factory), ContextPolicy())
    await service.normalize_pending()
    await raw(
        session_factory,
        identifier,
        at=T0 + timedelta(hours=2),
        url="https://www.bls.gov/feed.ics",
        payload={"ical": body.replace("20300121T130000Z", "20300122T140000Z")},
    )
    await service.normalize_pending()
    async with session_factory() as session:
        repository = ContextPipelineRepository(session)
        old = (await repository.events_as_of(T0 + timedelta(hours=1), limit=20))[0]
        new = (await repository.events_as_of(T0 + timedelta(hours=3), limit=20))[0]
        assert old.event.event_time == datetime(2030, 1, 21, 13, tzinfo=UTC)
        assert new.event.event_time == datetime(2030, 1, 22, 14, tzinfo=UTC)
        assert new.event.status == "corrected"


async def test_metric_decimal_revisions_and_future_publication_do_not_leak(
    db_session, session_factory
):
    identifier = await source(session_factory)
    for at, value in [(T0, "12.123456789012345678"), (T0 + timedelta(hours=1), "13.5")]:
        await raw(
            session_factory,
            identifier,
            title=None,
            at=at,
            payload={
                "metric_name": "fear_greed_index",
                "value": value,
                "published_at": T0.isoformat(),
            },
        )
    await raw(
        session_factory,
        identifier,
        external_id="future",
        title=None,
        payload={
            "metric_name": "future_metric",
            "value": "99",
            "published_at": (T0 + timedelta(days=1)).isoformat(),
        },
    )
    service = EventNormalizationService(repositories(session_factory), ContextPolicy())
    assert (await service.normalize_pending()).processed == 3
    async with session_factory() as session:
        repository = ContextPipelineRepository(session)
        old = await repository.metrics_as_of(T0, limit=20)
        new = await repository.metrics_as_of(T0 + timedelta(hours=2), limit=20)
        assert [str(item.value) for item in old] == ["12.123456789012345678"]
        assert len(new) == 1 and new[0].value == 13.5


async def test_normalization_failure_rolls_back_raw_status_projection_and_outbox(
    db_session, session_factory
):
    class Broken(ContextPipelineRepository):
        async def project_item(self, item):
            await super().project_item(item)
            raise RuntimeError("injected")

    identifier = await source(session_factory)
    await raw(session_factory, identifier)
    with pytest.raises(RuntimeError, match="injected"):
        await EventNormalizationService(
            repositories(session_factory, Broken), ContextPolicy()
        ).normalize_pending()
    async with session_factory() as session:
        assert (await session.scalar(select(ContextRawItemRecord))).diagnostic_status == "new"
        assert await session.scalar(select(func.count()).select_from(ContextEventRecord)) == 0
        assert await session.scalar(select(func.count()).select_from(ContextUpdateRecord)) == 0
    assert (
        await EventNormalizationService(
            repositories(session_factory), ContextPolicy()
        ).normalize_pending()
    ).processed == 1


async def test_snapshot_replays_identically_after_future_revisions_metrics_and_health(
    db_session, session_factory
):
    identifier = await source(session_factory)
    await raw(session_factory, identifier, payload={"published_at": T0.isoformat()})
    await raw(
        session_factory,
        identifier,
        external_id="metric",
        title=None,
        payload={
            "metric_name": "fear_greed_index",
            "value": "40.25",
            "published_at": T0.isoformat(),
        },
    )
    async with session_factory() as session:
        session.add(
            ContextJobRecord(
                source_id=identifier,
                started_at=T0 - timedelta(seconds=1),
                finished_at=T0,
                status="success",
                attempts=1,
            )
        )
        await session.commit()
    factory, policy = repositories(session_factory), ContextPolicy()
    normalizer = EventNormalizationService(factory, policy)
    assert (await normalizer.normalize_pending()).processed == 2
    snapshots = MarketContextService(factory, policy, utc_now=lambda: T0 + timedelta(days=2))
    original, repeated = await asyncio.gather(
        *(snapshots.build_snapshot(["BTCUSDT"], T0) for _ in range(2))
    )
    assert original.id == repeated.id and original.input_hash == repeated.input_hash
    assert original.payload["health"]["overall"] == "ok"
    old_raw_ids = original.input_item_ids
    await raw(
        session_factory,
        identifier,
        at=T0 + timedelta(hours=2),
        title="Bitcoin revised maintenance notice",
        payload={"published_at": T0.isoformat()},
    )
    await raw(
        session_factory,
        identifier,
        external_id="metric",
        title=None,
        at=T0 + timedelta(hours=2),
        payload={
            "metric_name": "fear_greed_index",
            "value": "90.5",
            "published_at": T0.isoformat(),
        },
    )
    await raw(
        session_factory,
        identifier,
        external_id="future-publication",
        payload={
            "published_at": (T0 + timedelta(days=1)).isoformat(),
        },
        title="Unpublished future Bitcoin announcement",
    )
    async with session_factory() as session:
        session.add(
            ContextJobRecord(
                source_id=identifier,
                started_at=T0 + timedelta(hours=2),
                finished_at=T0 + timedelta(hours=2),
                status="failed",
                attempts=1,
                error="http_500",
            )
        )
        await session.execute(
            update(ContextSourceRecord)
            .where(ContextSourceRecord.id == identifier)
            .values(last_success_at=T0 + timedelta(days=1), health_status="healthy")
        )
        await session.commit()
    await normalizer.normalize_pending()
    replay = await snapshots.build_snapshot(["BTCUSDT"], T0)
    assert replay.id == original.id and replay.input_hash == original.input_hash
    assert replay.payload == original.payload and replay.input_item_ids == old_raw_ids
    current = await snapshots.build_snapshot(["BTCUSDT"], T0 + timedelta(hours=3))
    assert current.id != original.id and current.payload["health"]["overall"] == "stale"
    assert current.payload["market_regime_context"]["risk_level"] == "unknown"
    assert current.payload["aggregate_metrics"][0]["value"] == "90.500000000000000000"
    assert all(
        "Unpublished future" not in item["event"]["title"]
        for item in current.payload["recent_events"]
    )
    assert await PromptContextProvider(snapshots).get_context(
        "BTCUSDT", T0 + timedelta(seconds=1), snapshot_id=original.id
    )
    assert (
        await PromptContextProvider(snapshots).get_context(
            "BTCUSDT", T0 + timedelta(hours=1), snapshot_id=original.id
        )
        is None
    )


async def test_no_source_data_and_normalization_failure_never_imply_favorable_context(
    db_session, session_factory
):
    identifier = await source(session_factory, name="GDELT unavailable")
    factory, policy = repositories(session_factory), ContextPolicy()
    service = MarketContextService(factory, policy, utc_now=lambda: T0)
    empty = await service.build_snapshot(["BTCUSDT", "ETHUSDT"], T0)
    payload = MarketContextPayload.model_validate(empty.payload)
    assert payload.health.overall == "insufficient_data"
    assert payload.market_regime_context.risk_level == "unknown"
    assert {trend.kind for trend in payload.trends} == {"stale_data"}
    await raw(session_factory, identifier, title=None, payload={"published_at": "naive-garbage"})
    assert (await EventNormalizationService(factory, policy).normalize_pending()).failed == 1
    health = await ContextPipelineReadService(factory, policy).source_health(T0)
    assert any("1 failed" in limitation for limitation in health.limitations)


async def test_prompt_provider_rejects_future_evidence_and_command_keys(
    db_session, session_factory
):
    identifier = await source(session_factory)
    await raw(session_factory, identifier, payload={"published_at": T0.isoformat()})
    factory, policy = repositories(session_factory), ContextPolicy()
    await EventNormalizationService(factory, policy).normalize_pending()
    service = MarketContextService(factory, policy, utc_now=lambda: T0)
    snapshot = await service.build_snapshot(["BTCUSDT"], T0)
    provider = PromptContextProvider(service)
    assert await provider.get_context("BTCUSDT", T0, snapshot_id=snapshot.id)
    from src.db.models import ContextSnapshotRecord

    tampered = {**snapshot.payload, "disable_risk": True}
    async with session_factory() as session:
        await session.execute(
            update(ContextSnapshotRecord)
            .where(ContextSnapshotRecord.id == snapshot.id)
            .values(payload=tampered)
        )
        await session.commit()
    assert await provider.get_context("BTCUSDT", T0, snapshot_id=snapshot.id) is None

    tampered = json.loads(json.dumps(snapshot.payload))
    tampered["evidence"][0]["observed_at"] = (T0 + timedelta(days=1)).isoformat()
    async with session_factory() as session:
        await session.execute(
            update(ContextSnapshotRecord)
            .where(ContextSnapshotRecord.id == snapshot.id)
            .values(payload=tampered)
        )
        await session.commit()
    assert await provider.get_context("BTCUSDT", T0, snapshot_id=snapshot.id) is None


async def test_bootstrap_archive_does_not_displace_recent_news_or_hide_upcoming_calendar(
    db_session, session_factory
):
    official = await source(
        session_factory,
        name="Ethereum official",
        selector="ethereum_blog_rss",
        url="https://blog.ethereum.org/feed.xml",
    )
    publisher = await source(session_factory, name="news")
    calendar = await source(
        session_factory,
        name="Federal Reserve calendar",
        selector="fomc_calendar",
        url="https://www.federalreserve.gov/calendar.htm",
    )
    await raw(
        session_factory,
        official,
        external_id="archive",
        title="Ethereum DAO archival postmortem",
        url="https://blog.ethereum.org/archive",
        payload={"published_at": (T0 - timedelta(days=3650)).isoformat()},
    )
    await raw(
        session_factory,
        official,
        external_id="undated",
        title="Ethereum developer office notes",
        url="https://blog.ethereum.org/undated",
    )
    for external_id, title, published_at, observed_at in [
        ("recent", "Ethereum institutional demand accelerates", T0 - timedelta(hours=1), T0),
        ("older", "Ethereum futures volatility survey", T0 - timedelta(hours=24), T0),
        (
            "future-publication",
            "Ethereum unpublished settlement proposal",
            T0 + timedelta(hours=1),
            T0,
        ),
        (
            "future-observation",
            "Ethereum unavailable ecosystem update",
            T0,
            T0 + timedelta(hours=1),
        ),
    ]:
        await raw(
            session_factory,
            publisher,
            external_id=external_id,
            title=title,
            at=observed_at,
            url=f"https://news.example/{external_id}",
            payload={"published_at": published_at.isoformat()},
        )
    await raw(
        session_factory,
        calendar,
        external_id="upcoming",
        title="FOMC scheduled rate decision",
        at=T0 - timedelta(days=2),
        url="https://www.federalreserve.gov/upcoming",
        payload={
            "published_at": (T0 - timedelta(days=365)).isoformat(),
            "event_time": (T0 + timedelta(hours=6)).isoformat(),
        },
    )
    factory, policy = repositories(session_factory), ContextPolicy(max_snapshot_events=1)
    assert (await EventNormalizationService(factory, policy).normalize_pending()).processed == 7
    snapshots = MarketContextService(factory, policy, utc_now=lambda: T0)
    stored = await snapshots.build_snapshot(["ETHUSDT"], T0)
    payload = MarketContextPayload.model_validate(stored.payload)
    assert [view.event.title for view in payload.recent_events] == [
        "Ethereum institutional demand accelerates"
    ]
    assert [view.event.title for view in payload.upcoming_events] == [
        "FOMC scheduled rate decision"
    ]
    assert len(stored.input_item_ids) == 5
    assert any("unknown publication dates" in item for item in payload.limitations)
    views = await snapshots.list_events(as_of=T0)
    by_title = {view.event.title: view for view in views}
    assert by_title["Ethereum DAO archival postmortem"].event.observed_at == T0
    assert by_title["Ethereum developer office notes"].event.published_at is None
    assert by_title["Ethereum institutional demand accelerates"].significance_score > (
        by_title["Ethereum futures volatility survey"].significance_score
    )
    assert "Ethereum unpublished settlement proposal" not in by_title
    assert "Ethereum unavailable ecosystem update" not in by_title


async def test_new_context_policy_changes_hash_without_rewriting_immutable_snapshot(
    db_session, session_factory
):
    identifier = await source(session_factory)
    await raw(session_factory, identifier, payload={"published_at": T0.isoformat()})
    factory = repositories(session_factory)
    await EventNormalizationService(factory, ContextPolicy()).normalize_pending()
    previous = await MarketContextService(
        factory, ContextPolicy(version="2"), utc_now=lambda: T0
    ).build_snapshot(["BTCUSDT"], T0)
    old_payload, old_hash = json.loads(json.dumps(previous.payload)), previous.input_hash
    current = await MarketContextService(
        factory, ContextPolicy(), utc_now=lambda: T0
    ).build_snapshot(["BTCUSDT"], T0)
    assert current.payload["detector_config"]["version"] == "3"
    assert current.id != previous.id and current.input_hash != old_hash
    saved_previous = await ContextPipelineReadService(factory, ContextPolicy()).get_snapshot(
        previous.id
    )
    assert saved_previous.payload == old_payload and saved_previous.input_hash == old_hash


async def test_worker_projects_existing_and_post_fetch_raw_and_retries_after_failure(
    db_session, session_factory, db_engine
):
    from apscheduler.schedulers.asyncio import AsyncIOScheduler
    from src.core.settings import NewsSettings
    from src.domain.context.fetch import FetchBatch, FetchedDocument, RawSourceItem
    from src.infrastructure.persistence.news_lease import NewsSchedulerLease
    from src.services.context_ingestion import NewsIngestionService
    from src.workers.news_scheduler import NewsScheduler

    identifier = await source(session_factory)
    await raw(session_factory, identifier, at=T0 - timedelta(seconds=60))
    factory, policy = repositories(session_factory), ContextPolicy()
    now = T0

    async def lease_valid():
        return True

    @asynccontextmanager
    async def ingestion_repositories():
        async with session_factory() as session:
            yield ContextRepository(session, notify_channel="test_context")

    class Adapter:
        async def fetch(self, source, since=None):
            return FetchBatch(
                FetchedDocument(source.url, b"[]", 200, now),
                (
                    RawSourceItem(
                        "https://source.example/new", "post-fetch", "Bitcoin new observed story"
                    ),
                ),
            )

    snapshots = MarketContextService(factory, policy, utc_now=lambda: now)
    actual = ContextProjectionService(
        EventNormalizationService(factory, policy),
        snapshots,
        lease_valid=lease_valid,
        utc_now=lambda: now,
    )
    fail_next = False

    async def project():
        nonlocal fail_next
        if fail_next:
            fail_next = False
            raise RuntimeError("temporary projector failure")
        await actual.run_once()

    worker = NewsScheduler(
        NewsIngestionService(
            ingestion_repositories,
            {"json_api": Adapter()},
            NewsSettings(_env_file=None),
            lease_valid=lease_valid,
            utc_now=lambda: now,
        ),
        AsyncIOScheduler(timezone="UTC"),
        NewsSchedulerLease(db_engine),
        NewsSettings(_env_file=None, lease_check_seconds=3600),
        project=project,
    )
    try:
        assert await worker.start()
        assert (await snapshots.latest_snapshot(symbols=("BTCUSDT",), as_of=now)).input_item_ids
        fail_next = True
        await worker.collect(identifier)
        async with session_factory() as session:
            pending = await session.scalar(
                select(func.count())
                .select_from(ContextRawItemRecord)
                .where(ContextRawItemRecord.diagnostic_status == "new")
            )
            assert pending == 1
        now += timedelta(seconds=1)
        await worker.refresh()
        async with session_factory() as session:
            assert (
                await session.scalar(
                    select(func.count())
                    .select_from(ContextRawItemRecord)
                    .where(ContextRawItemRecord.diagnostic_status == "new")
                )
                == 0
            )
        latest = await snapshots.latest_snapshot(symbols=("BTCUSDT",), as_of=now)
        assert len(latest.input_item_ids) == 2
        snapshot_id = latest.id
        now += timedelta(seconds=1)
        await worker.refresh()
        assert (await snapshots.latest_snapshot(symbols=("BTCUSDT",), as_of=now)).id == snapshot_id
    finally:
        await worker.stop()
        await asyncio.sleep(0)
