"""Typed persistence contracts for the context domain (News spec §5/§6)."""

from decimal import Decimal
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from src.domain.common import UtcDatetime, WireDecimal

SourceKind = Literal["rss", "json_api", "ics", "html"]
SourcePriority = Literal["P0", "P1", "P2"]
SourceHealth = Literal["healthy", "degraded", "stale", "unavailable"]


class _ContextRecord(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int | None = None


class ContextSource(_ContextRecord):
    """Настройки реестра и последнее наблюдение здоровья источника."""

    name: str = Field(min_length=1, max_length=200)
    kind: SourceKind
    url: str = Field(min_length=1, max_length=2048)
    enabled: bool = False
    priority: SourcePriority = "P2"
    language: str = "en"
    tags: list[str] = Field(default_factory=list)
    symbol_scope: list[str] = Field(default_factory=list)
    poll_interval_seconds: int = Field(ge=1)
    timeout_seconds: int = Field(default=30, ge=1)
    max_items_per_poll: int = Field(default=100, ge=1)
    parser_config: dict[str, Any] = Field(default_factory=dict)
    credential_ref: str | None = None
    etag: str | None = None
    last_modified: str | None = None
    last_checked_at: UtcDatetime | None = None
    last_success_at: UtcDatetime | None = None
    last_error_at: UtcDatetime | None = None
    last_error: str | None = None
    consecutive_errors: int = Field(default=0, ge=0)
    health_status: SourceHealth = "healthy"
    robots_policy_checked_at: UtcDatetime | None = None
    terms_checked_at: UtcDatetime | None = None
    created_at: UtcDatetime | None = None
    updated_at: UtcDatetime | None = None


class ContextRawItem(_ContextRecord):
    """Неизменяемый факт получения короткого элемента источника."""

    source_id: int
    external_id: str | None = None
    source_url: str
    fetched_at: UtcDatetime
    http_status: int | None = None
    content_hash: str | None = None
    title: str | None = None
    description: str | None = None
    diagnostic_status: Literal["new", "parsed", "failed"] = "new"
    parser_payload: dict[str, Any] = Field(default_factory=dict)
    ingestion_key: str | None = None
    normalization_error: str | None = None


class ContextEvent(_ContextRecord):
    """Событие с раздельными временем публикации, наблюдения и самого факта."""

    event_type: str
    title: str
    summary: str | None = None
    symbols: list[str] = Field(default_factory=list)
    published_at: UtcDatetime | None = None
    observed_at: UtcDatetime
    event_time: UtcDatetime | None = None
    status: Literal["rumor", "confirmed", "corrected", "retracted"] = "rumor"
    severity: Literal["info", "warning", "critical"] | None = None
    confidence: WireDecimal | None = Field(default=None, ge=Decimal(0), le=Decimal(1))
    source_count: int = Field(default=1, ge=1)
    cluster_id: str | None = None


class ContextEventEvidence(_ContextRecord):
    """Короткое свидетельство события, привязанное к первоисточнику."""

    event_id: int
    source_id: int
    url: str
    published_at: UtcDatetime | None = None
    role: Literal["primary", "secondary"] = "secondary"
    excerpt: str | None = Field(default=None, max_length=2000)
    fingerprint: str | None = None
    raw_item_id: int | None = None
    observed_at: UtcDatetime | None = None


class ContextMetricSample(_ContextRecord):
    """Числовое наблюдение без смешения публикации и получения платформой."""

    metric_name: str
    value: WireDecimal
    unit: str | None = None
    period: str | None = None
    published_at: UtcDatetime | None = None
    observed_at: UtcDatetime
    source_id: int | None = None
    version: str = "1"
    raw_item_id: int | None = None


class ContextSnapshot(_ContextRecord):
    """Версионированный снимок с явной границей входных данных as_of."""

    as_of: UtcDatetime
    valid_until: UtcDatetime
    symbols: list[str] = Field(default_factory=list)
    payload: dict[str, Any] = Field(default_factory=dict)
    schema_version: str = "1"
    model_id: str | None = None
    prompt_version: str | None = None
    input_item_ids: list[int] = Field(default_factory=list)
    generated_at: UtcDatetime | None = None
    input_hash: str | None = None


class ContextJob(_ContextRecord):
    """Попытка сбора источника; сама модель не запускает планировщик."""

    source_id: int
    status: Literal["running", "success", "failed", "partial"] = "running"
    attempts: int = Field(default=1, ge=1)
    started_at: UtcDatetime
    finished_at: UtcDatetime | None = None
    latency_ms: int | None = Field(default=None, ge=0)
    error: str | None = None
    next_retry_at: UtcDatetime | None = None
