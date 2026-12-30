"""Deterministic ranking, unique-story baselines and fail-closed source coverage."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from src.domain.context import (
    ContextEvent,
    ContextEventEvidence,
    ContextJob,
    ContextMetricSample,
    ContextSource,
)
from src.domain.context.detectors import detect, significance, source_health
from src.domain.context.pipeline import ContextEventView, ContextHealth, ContextPolicy

T0 = datetime(2030, 1, 20, tzinfo=UTC)


def view(identifier, *, at=T0, primary=False, category="market_news", event_time=None):
    return ContextEventView(
        event=ContextEvent(
            id=identifier,
            title=f"Story {identifier}",
            event_type=category,
            observed_at=at,
            published_at=at,
            symbols=["BTCUSDT"],
            event_time=event_time,
        ),
        primary=primary,
        evidence=[
            ContextEventEvidence(
                id=identifier,
                event_id=identifier,
                source_id=identifier,
                url=f"https://origin{identifier % 2}.example/story",
            )
        ],
    )


def test_reprints_do_not_raise_significance_and_weights_are_configurable():
    policy = ContextPolicy()
    one = view(1)
    copied = one.model_copy(update={"evidence": one.evidence * 5})
    assert significance(one, T0, ["BTCUSDT"], policy) == significance(
        copied, T0, ["BTCUSDT"], policy
    )
    assert significance(one, T0, ["BTCUSDT"], policy) < significance(
        view(1, primary=True), T0, ["BTCUSDT"], policy
    )
    only_quality = ContextPolicy(
        novelty_weight=0,
        relevance_weight=0,
        recency_weight=0,
        confirmation_weight=0,
        severity_weight=0,
    )
    assert significance(one, T0, [], only_quality) == Decimal("30.00")


def test_burst_requires_baseline_distinct_stories_and_healthy_coverage():
    events = [view(index) for index in range(1, 4)] + [view(10, at=T0 - timedelta(days=3))]
    policy, healthy = ContextPolicy(), ContextHealth(overall="ok")
    assert [
        trend.kind for trend in detect(events, [], healthy, T0, ["BTCUSDT"], "24h", policy)
    ] == ["news_burst"]
    assert detect(events[:3], [], healthy, T0, [], "24h", policy) == []
    stale = ContextHealth(overall="stale", stale_sources=[1])
    assert [trend.kind for trend in detect(events, [], stale, T0, [], "24h", policy)] == [
        "stale_data"
    ]
    assert detect([view(1)], [], healthy, T0, [], "24h", policy) == []


def test_significance_uses_revision_novelty_without_changing_public_event_schema():
    policy = ContextPolicy(
        quality_weight=0,
        relevance_weight=0,
        recency_weight=0,
        confirmation_weight=0,
        severity_weight=0,
    )
    for novelty, expected in [("0", "0.00"), ("0.25", "25.00"), ("1", "100.00")]:
        item = view(1).model_copy(update={"novelty_score": Decimal(novelty)})
        assert significance(item, T0, [], policy) == Decimal(expected)
        assert "novelty_score" not in item.model_dump(mode="json")
    assert (
        "novelty_score"
        not in ContextEventView.model_json_schema(mode="serialization")["properties"]
    )


@pytest.mark.parametrize(
    ("published_at", "observed_at", "expected"),
    [
        (T0, T0, "100.00"),
        (T0 - timedelta(hours=36), T0, "50.00"),
        (T0 - timedelta(days=365), T0, "0.00"),
        (None, T0, "0.00"),
        (T0 + timedelta(seconds=1), T0, "0.00"),
        (T0, T0 + timedelta(seconds=1), "0.00"),
    ],
)
def test_publication_recency_cannot_be_reset_by_bootstrap_or_unknown_dates(
    published_at, observed_at, expected
):
    item = view(1)
    item = item.model_copy(
        update={
            "event": item.event.model_copy(
                update={"published_at": published_at, "observed_at": observed_at}
            )
        }
    )
    policy = ContextPolicy(
        quality_weight=0,
        novelty_weight=0,
        relevance_weight=0,
        confirmation_weight=0,
        severity_weight=0,
    )
    assert significance(item, T0, ["BTCUSDT"], policy) == Decimal(expected)
    assert item.event.published_at == published_at


def test_bootstrap_archives_and_undated_events_do_not_create_a_news_burst():
    baseline = view(10, at=T0 - timedelta(days=3))
    archive = [view(index, at=T0 - timedelta(days=365)) for index in range(1, 4)]
    archive = [
        item.model_copy(update={"event": item.event.model_copy(update={"observed_at": T0})})
        for item in archive
    ]
    undated = [
        item.model_copy(update={"event": item.event.model_copy(update={"published_at": None})})
        for item in archive
    ]
    for bootstrapped in (archive, undated):
        assert (
            detect(
                [baseline, *bootstrapped],
                [],
                ContextHealth(overall="ok"),
                T0,
                [],
                "24h",
                ContextPolicy(),
            )
            == []
        )


def test_publication_frequency_uses_a_backfilled_baseline_and_excludes_future_knowledge():
    baseline = view(10, at=T0 - timedelta(days=3))
    baseline = baseline.model_copy(
        update={"event": baseline.event.model_copy(update={"observed_at": T0})}
    )
    future_observation = view(4, at=T0 + timedelta(seconds=1))
    future_observation = future_observation.model_copy(
        update={"event": future_observation.event.model_copy(update={"published_at": T0})}
    )
    future_publication = view(5)
    future_publication = future_publication.model_copy(
        update={
            "event": future_publication.event.model_copy(
                update={"published_at": T0 + timedelta(seconds=1)}
            )
        }
    )
    result = detect(
        [baseline, *[view(index) for index in range(1, 4)], future_observation, future_publication],
        [],
        ContextHealth(overall="ok"),
        T0,
        [],
        "24h",
        ContextPolicy(),
    )
    assert len(result) == 1 and result[0].kind == "news_burst"
    assert result[0].event_ids == [1, 2, 3]
    assert result[0].features["baseline_stories"] == 1


@pytest.mark.parametrize(
    ("category", "kind"),
    [("macro_scheduled", "macro_upcoming"), ("exchange_operational", "operational_alert")],
)
def test_old_scheduled_publication_keeps_current_event_time_without_becoming_fresh_news(
    category, kind
):
    item = view(
        1,
        at=T0 - timedelta(days=365),
        primary=True,
        category=category,
        event_time=T0 + timedelta(hours=1),
    )
    item = item.model_copy(update={"event": item.event.model_copy(update={"observed_at": T0})})
    result = detect(
        [item],
        [],
        ContextHealth(overall="ok"),
        T0,
        [],
        "24h",
        ContextPolicy(),
    )
    assert [trend.kind for trend in result] == [kind]
    assert result[0].event_ids == [1]


def test_official_macro_window_future_metrics_and_source_freshness():
    policy = ContextPolicy()
    events = [
        view(1, primary=True, category="macro_scheduled", event_time=T0 + timedelta(hours=1)),
        view(2, primary=False, category="macro_scheduled", event_time=T0 + timedelta(hours=1)),
    ]
    metrics = [
        ContextMetricSample(
            metric_name="fear_greed_index",
            value=value,
            published_at=T0 - timedelta(days=day),
            observed_at=T0 - timedelta(days=day),
        )
        for day, value in [(0, Decimal(70)), (1, Decimal(40)), (-1, Decimal(1))]
    ]
    results = detect(events, metrics, ContextHealth(overall="ok"), T0, [], "24h", policy)
    assert [trend.kind for trend in results] == ["macro_upcoming", "market_sentiment_change"]
    assert results[0].event_ids == [1]
    assert results[1].features["current"] == 70
    source = ContextSource(
        id=1,
        name="fixture",
        kind="rss",
        url="https://example.com/feed",
        enabled=True,
        poll_interval_seconds=60,
        last_success_at=T0 + timedelta(days=1),
    )
    jobs = [
        ContextJob(
            source_id=1, status="success", started_at=T0 - timedelta(seconds=10), finished_at=T0
        )
    ]
    assert source_health([source], jobs, T0, policy).overall == "ok"
    assert source_health([source], jobs, T0 + timedelta(seconds=181), policy).overall == "stale"
    assert source_health([source], [], T0, policy).overall == "insufficient_data"
