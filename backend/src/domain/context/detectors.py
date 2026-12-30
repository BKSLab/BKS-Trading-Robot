"""Deterministic descriptive context heuristics, never trading instructions."""

from datetime import datetime, timedelta
from decimal import Decimal
from typing import Literal
from urllib.parse import urlsplit

from src.domain.context import ContextJob, ContextMetricSample, ContextSource
from src.domain.context.models import SourceHealth
from src.domain.context.pipeline import (
    ContextEventView,
    ContextHealth,
    ContextPolicy,
    ContextTrend,
    ContextWindow,
    SourceFreshness,
)

WINDOW_HOURS: dict[ContextWindow, int] = {"1h": 1, "6h": 6, "24h": 24, "72h": 72}


def source_health(
    sources: list[ContextSource],
    jobs: list[ContextJob],
    as_of: datetime,
    policy: ContextPolicy,
) -> ContextHealth:
    """Use durable job history, never a source's future current health columns."""
    freshness = []
    for source in sorted(sources, key=lambda value: value.id or 0):
        if (
            not source.enabled
            or source.id is None
            or (source.created_at and source.created_at > as_of)
        ):
            continue
        history = sorted(
            (
                job
                for job in jobs
                if job.source_id == source.id
                and (job.finished_at is None or job.finished_at <= as_of)
            ),
            key=lambda value: (value.started_at, value.id or 0),
            reverse=True,
        )
        successful = [job.finished_at for job in history if job.status == "success"]
        latest_success = max((value for value in successful if value is not None), default=None)
        age = max(0, int((as_of - latest_success).total_seconds())) if latest_success else None
        status: SourceHealth
        if latest_success is None:
            status = "unavailable"
        elif age is not None and age > source.poll_interval_seconds * policy.stale_after_intervals:
            status = "stale"
        elif history and history[0].status != "success":
            status = "degraded"
        else:
            status = "healthy"
        freshness.append(
            SourceFreshness(
                source_id=source.id,
                name=source.name,
                status=status,
                last_success_at=latest_success,
                freshness_seconds=age,
            )
        )
    overall: Literal["ok", "degraded", "stale", "insufficient_data"] = (
        "insufficient_data"
        if not freshness or all(value.last_success_at is None for value in freshness)
        else "stale"
        if any(value.status in {"stale", "unavailable"} for value in freshness)
        else "degraded"
        if any(value.status == "degraded" for value in freshness)
        else "ok"
    )
    return ContextHealth(
        overall=overall,
        sources=freshness,
        stale_sources=[value.source_id for value in freshness if value.status != "healthy"],
        limitations=["No confirmed source observations."] if overall == "insufficient_data" else [],
    )


def significance(
    view: ContextEventView, as_of: datetime, symbols: list[str], policy: ContextPolicy
) -> Decimal:
    """Configurable ranking heuristic; publication count never contributes."""
    event = view.event
    # Fetching an archive does not make its publication recent. Unknown dates earn
    # no recency component; observation time remains the independent lookahead guard.
    recency = Decimal(0)
    if (
        event.observed_at <= as_of
        and event.published_at is not None
        and event.published_at <= as_of
    ):
        age = Decimal(str((as_of - event.published_at).total_seconds()))
        recency = max(Decimal(0), Decimal(1) - age / Decimal(policy.snapshot_history_hours * 3600))
    relevance = Decimal(1) if not symbols or set(event.symbols) & set(symbols) else Decimal("0.5")
    components = (
        (policy.quality_weight, Decimal(1) if view.primary else Decimal("0.3")),
        (policy.novelty_weight, view.novelty_score),
        (policy.relevance_weight, relevance),
        (policy.recency_weight, recency),
        (
            policy.confirmation_weight,
            Decimal(1) if view.primary and event.status != "retracted" else Decimal(0),
        ),
        (
            policy.severity_weight,
            {"critical": Decimal(1), "warning": Decimal("0.6")}.get(
                event.severity or "", Decimal("0.2")
            ),
        ),
    )
    total = sum((weight for weight, _ in components), Decimal(0))
    score = sum((weight * value for weight, value in components), Decimal(0))
    return min(Decimal(100), score * 100 / total).quantize(Decimal("0.01")) if total else Decimal(0)


def detect(
    events: list[ContextEventView],
    metrics: list[ContextMetricSample],
    health: ContextHealth,
    as_of: datetime,
    symbols: list[str],
    window: ContextWindow,
    policy: ContextPolicy,
) -> list[ContextTrend]:
    """Compute bounded unique-story/calendar/metric/freshness observations."""
    hours = WINDOW_HOURS[window]
    start = as_of - timedelta(hours=hours)
    eligible = [
        view
        for view in events
        if view.event.observed_at <= as_of
        and (view.event.published_at is None or view.event.published_at <= as_of)
        and view.event.status != "retracted"
        and (not symbols or not view.event.symbols or set(view.event.symbols) & set(symbols))
    ]
    result = []
    for view in sorted(eligible, key=lambda value: value.event.id or 0):
        event = view.event
        if event.event_time is None or not view.primary:
            continue
        kind: Literal["macro_upcoming", "operational_alert"] | None = None
        if event.event_type == "macro_scheduled" and as_of <= event.event_time <= (
            as_of + timedelta(hours=policy.macro_window_hours)
        ):
            kind = "macro_upcoming"
        elif (
            event.event_type == "exchange_operational"
            and event.symbols
            and (start <= event.observed_at <= as_of)
            and abs((event.event_time - as_of).total_seconds()) <= hours * 3600
        ):
            kind = "operational_alert"
        if kind is not None:
            result.append(
                ContextTrend(
                    kind=kind,
                    window=window,
                    as_of=as_of,
                    symbols=event.symbols,
                    significance_score=significance(view, as_of, symbols, policy),
                    event_ids=[event.id] if event.id is not None else [],
                    evidence_ids=sorted(fact.id for fact in view.evidence if fact.id is not None),
                    detail="Official scheduled event; no directional price forecast.",
                )
            )
    recent = [
        view
        for view in eligible
        if view.event.published_at is not None and start <= view.event.published_at <= as_of
    ]
    baseline = [
        view
        for view in eligible
        if view.event.published_at is not None
        and (as_of - timedelta(days=policy.baseline_days) <= view.event.published_at < start)
    ]
    origins = {urlsplit(view.evidence[0].url).hostname for view in recent if view.evidence}
    expected = Decimal(len(baseline)) * Decimal(hours) / Decimal(policy.baseline_days * 24)
    ratio = Decimal(len(recent)) / expected if expected else Decimal(0)
    if (
        health.overall == "ok"
        and expected > 0
        and len(recent) >= policy.burst_min_stories
        and len(origins) >= policy.burst_min_sources
        and ratio >= policy.burst_ratio
    ):
        result.append(
            ContextTrend(
                kind="news_burst",
                window=window,
                as_of=as_of,
                symbols=symbols,
                significance_score=min(Decimal(100), ratio * 10).quantize(Decimal("0.01")),
                event_ids=sorted(view.event.id for view in recent if view.event.id is not None),
                features={
                    "unique_stories": Decimal(len(recent)),
                    "independent_origins": Decimal(len(origins)),
                    "baseline_stories": Decimal(len(baseline)),
                    "relative_frequency": ratio,
                },
                detail=(
                    "Known publication-time unique-story frequency; "
                    "unknown dates and insufficient baseline produce no burst."
                ),
            )
        )
    sentiment = sorted(
        (
            metric
            for metric in metrics
            if metric.metric_name == "fear_greed_index"
            and metric.observed_at <= as_of
            and (metric.published_at is None or metric.published_at <= as_of)
        ),
        key=lambda value: (value.published_at or value.observed_at, value.observed_at),
        reverse=True,
    )
    if len(sentiment) >= 2:
        current, previous = sentiment[:2]
        if (current.published_at or current.observed_at).date() != (
            previous.published_at or previous.observed_at
        ).date() and abs(current.value - previous.value) >= policy.sentiment_change_threshold:
            delta = current.value - previous.value
            result.append(
                ContextTrend(
                    kind="market_sentiment_change",
                    window=window,
                    as_of=as_of,
                    symbols=[],
                    significance_score=min(Decimal(100), abs(delta) + 25),
                    features={
                        "previous": previous.value,
                        "current": current.value,
                        "change": delta,
                    },
                    detail="Daily sentiment index change; descriptive, low temporal priority.",
                )
            )
    if health.overall != "ok":
        result.append(
            ContextTrend(
                kind="stale_data",
                window=window,
                as_of=as_of,
                symbols=symbols,
                significance_score=Decimal(100),
                features={"unhealthy_sources": Decimal(len(health.stale_sources))},
                detail="Insufficient or stale source coverage; no favorable-market inference.",
            )
        )
    return sorted(result, key=lambda value: (value.kind, value.event_ids))
