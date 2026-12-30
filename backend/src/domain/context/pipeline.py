"""Typed deterministic context contracts; no trading commands or infrastructure."""

from decimal import Decimal
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from src.domain.common import UtcDatetime, WireDecimal
from src.domain.context.models import (
    ContextEvent,
    ContextEventEvidence,
    ContextMetricSample,
    SourceHealth,
)

ContextWindow = Literal["1h", "6h", "24h", "72h"]


class ContextPolicy(BaseModel):
    """Versioned experimental thresholds, explicitly injected by composition."""

    model_config = ConfigDict(frozen=True, extra="forbid")
    version: str = "3"
    normalization_batch_size: int = Field(default=100, ge=1, le=1000)
    max_input_events: int = Field(default=1000, ge=1, le=10_000)
    max_snapshot_events: int = Field(default=50, ge=1, le=200)
    snapshot_ttl_seconds: int = Field(default=900, ge=1)
    snapshot_history_hours: int = Field(default=72, ge=1, le=720)
    cluster_window_hours: int = Field(default=72, ge=1, le=168)
    cluster_candidate_limit: int = Field(default=200, ge=1, le=1000)
    cluster_min_shared_tokens: int = Field(default=6, ge=4, le=20)
    cluster_similarity_threshold: WireDecimal = Field(default=Decimal("0.8"), ge=0.5, le=1)
    stale_after_intervals: int = Field(default=3, ge=1)
    macro_window_hours: int = Field(default=24, ge=1, le=168)
    baseline_days: int = Field(default=7, ge=7, le=30)
    burst_ratio: WireDecimal = Field(default=Decimal("2"), gt=0)
    burst_min_stories: int = Field(default=3, ge=2)
    burst_min_sources: int = Field(default=2, ge=2)
    sentiment_change_threshold: WireDecimal = Field(default=Decimal("15"), gt=0)
    quality_weight: WireDecimal = Field(default=Decimal("25"), ge=0)
    novelty_weight: WireDecimal = Field(default=Decimal("15"), ge=0)
    relevance_weight: WireDecimal = Field(default=Decimal("15"), ge=0)
    recency_weight: WireDecimal = Field(default=Decimal("15"), ge=0)
    confirmation_weight: WireDecimal = Field(default=Decimal("15"), ge=0)
    severity_weight: WireDecimal = Field(default=Decimal("15"), ge=0)


class NormalizedItem(BaseModel):
    """One source observation before an atomic durable projection."""

    raw_item_id: int
    source_id: int
    identity_key: str
    canonical_url: str
    fingerprint: str
    cluster_key: str
    language: str
    event: ContextEvent | None
    evidence: ContextEventEvidence | None
    metrics: list[ContextMetricSample] = Field(default_factory=list)
    primary: bool = False
    article_identity: bool = False
    novelty_score: WireDecimal = Field(default=Decimal(1), ge=0, le=1)
    novelty_input_item_ids: list[int] = Field(default_factory=list)


class ContextEventView(BaseModel):
    model_config = ConfigDict(extra="forbid")
    event: ContextEvent
    evidence: list[ContextEventEvidence] = Field(default_factory=list)
    revision_id: int | None = None
    raw_item_ids: list[int] = Field(default_factory=list)
    language: str = "und"
    canonical_url: str = ""
    fingerprint: str = ""
    primary: bool = False
    significance_score: WireDecimal = Field(default=Decimal(0), ge=0, le=100)
    # Internal revision metadata; the public event/snapshot schema stays unchanged.
    novelty_score: WireDecimal = Field(default=Decimal(1), ge=0, le=1, exclude=True)


class SourceFreshness(BaseModel):
    source_id: int
    name: str
    status: SourceHealth
    last_success_at: UtcDatetime | None = None
    freshness_seconds: int | None = None


class ContextHealth(BaseModel):
    overall: Literal["ok", "degraded", "stale", "insufficient_data"]
    sources: list[SourceFreshness] = Field(default_factory=list)
    stale_sources: list[int] = Field(default_factory=list)
    limitations: list[str] = Field(default_factory=list)


class ContextTrend(BaseModel):
    model_config = ConfigDict(extra="forbid")
    kind: Literal[
        "operational_alert",
        "macro_upcoming",
        "news_burst",
        "market_sentiment_change",
        "stale_data",
    ]
    window: ContextWindow
    as_of: UtcDatetime
    symbols: list[str] = Field(default_factory=list)
    significance_score: WireDecimal = Field(ge=0, le=100)
    event_ids: list[int] = Field(default_factory=list)
    evidence_ids: list[int] = Field(default_factory=list)
    features: dict[str, WireDecimal] = Field(default_factory=dict)
    detail: str


class MarketRegimeContext(BaseModel):
    risk_level: Literal["unknown", "normal", "elevated"]
    reasons: list[str] = Field(default_factory=list)


class MarketContextPayload(BaseModel):
    """Bounded input for UI/analysis; extra keys (including commands) forbidden."""

    model_config = ConfigDict(extra="forbid")
    schema_version: Literal["1.0"] = "1.0"
    symbols: list[str]
    as_of: UtcDatetime
    valid_until: UtcDatetime
    generated_at: UtcDatetime
    health: ContextHealth
    market_regime_context: MarketRegimeContext
    upcoming_events: list[ContextEventView] = Field(default_factory=list, max_length=200)
    recent_events: list[ContextEventView] = Field(default_factory=list, max_length=200)
    aggregate_metrics: list[ContextMetricSample] = Field(default_factory=list, max_length=1000)
    trends: list[ContextTrend] = Field(default_factory=list)
    evidence: list[ContextEventEvidence] = Field(default_factory=list)
    input_item_ids: list[int] = Field(default_factory=list)
    input_hash: str
    detector_config: dict[str, Any]
    narrative: str
    limitations: list[str] = Field(default_factory=list)
    model_id: None = None
    prompt_version: None = None
    analysis_run_id: None = None


class ContextUpdate(BaseModel):
    id: int | None = None
    kind: Literal[
        "context.event_added",
        "context.event_updated",
        "context.snapshot_ready",
        "context.source_unhealthy",
    ]
    entity_id: int
    created_at: UtcDatetime
    payload: dict[str, Any]
    idempotency_key: str


class NormalizationReport(BaseModel):
    processed: int = 0
    failed: int = 0
    event_ids: list[int] = Field(default_factory=list)
