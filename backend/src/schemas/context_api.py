"""Private context/source API DTO; write inputs cannot set health or secrets."""

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from src.domain.common import UtcDatetime
from src.domain.context import ContextSnapshot, ContextSource
from src.domain.context.models import SourceKind, SourcePriority
from src.domain.context.pipeline import ContextEventView, ContextHealth, ContextTrend


class ContextMetadata(BaseModel):
    received_at: UtcDatetime = Field(description="Server UTC response time.")
    is_stale: bool = Field(default=False, description="Requested context is stale or unavailable.")


class SourceCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1, max_length=200, description="Source display name.")
    kind: SourceKind = Field(description="Installed format adapter.")
    url: str = Field(min_length=1, max_length=2048, description="Public URL without credentials.")
    enabled: Literal[False] = Field(default=False, description="New sources start disabled.")
    priority: SourcePriority = Field(default="P2", description="Operational source priority.")
    language: str = Field(default="en", min_length=2, max_length=16, description="Source language.")
    tags: list[str] = Field(default_factory=list, max_length=20, description="Source topic tags.")
    symbol_scope: list[Literal["BTCUSDT", "ETHUSDT"]] = Field(
        default_factory=list,
        description="Affected MVP symbols; empty means market-wide.",
    )
    poll_interval_seconds: int = Field(ge=60, le=604800, description="Registry polling interval.")
    timeout_seconds: int = Field(default=30, ge=1, le=30, description="Bounded request timeout.")
    max_items_per_poll: int = Field(default=100, ge=1, le=1000, description="Bounded item count.")
    parser_config: dict[str, Any] = Field(
        default_factory=dict, description="Approved parser options."
    )
    credential_ref: str | None = Field(
        default=None,
        max_length=200,
        description="Known secret alias only; never a credential value.",
    )


class SourcePatch(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str | None = Field(
        default=None, min_length=1, max_length=200, description="Display name."
    )
    kind: SourceKind | None = Field(default=None, description="Installed format adapter.")
    url: str | None = Field(default=None, min_length=1, max_length=2048, description="Public URL.")
    enabled: bool | None = Field(default=None, description="Enable only after a successful check.")
    priority: SourcePriority | None = Field(default=None, description="Source priority.")
    language: str | None = Field(default=None, min_length=2, max_length=16, description="Language.")
    tags: list[str] | None = Field(default=None, max_length=20, description="Topic tags.")
    symbol_scope: list[Literal["BTCUSDT", "ETHUSDT"]] | None = Field(
        default=None,
        description="Affected MVP symbols.",
    )
    poll_interval_seconds: int | None = Field(
        default=None, ge=60, le=604800, description="Poll interval."
    )
    timeout_seconds: int | None = Field(default=None, ge=1, le=30, description="Request timeout.")
    max_items_per_poll: int | None = Field(default=None, ge=1, le=1000, description="Item limit.")
    parser_config: dict[str, Any] | None = Field(
        default=None, description="Approved parser options."
    )
    credential_ref: str | None = Field(
        default=None, max_length=200, description="Known secret alias."
    )


class SourceView(ContextSource):
    config_redacted: bool = Field(
        default=False, description="Legacy unsafe configuration was hidden."
    )


class SourcesResponse(ContextMetadata):
    items: list[SourceView] = Field(description="Registry rows with safe source configuration.")
    limit: int = Field(description="Page size.")
    offset: int = Field(description="Page offset.")


class SourceResponse(ContextMetadata):
    source: SourceView = Field(description="Source registry row.")


class SourceCheckResponse(ContextMetadata):
    source_id: int = Field(description="Checked source id.")
    status: Literal["healthy", "degraded", "unavailable"] = Field(
        description="Actual check outcome."
    )
    checked_at: UtcDatetime = Field(description="UTC start of the durable check attempt.")
    http_status: int | None = Field(default=None, description="Observed HTTP code when available.")
    item_count: int = Field(default=0, description="Parsed item count; raw body is never returned.")
    error_code: str | None = Field(
        default=None, description="Safe machine-readable failure reason."
    )


class EventsResponse(ContextMetadata):
    items: list[ContextEventView] = Field(description="Facts with provenance and evidence.")
    limit: int = Field(description="Page size.")
    offset: int = Field(description="Page offset.")
    as_of: UtcDatetime = Field(description="No facts observed after this boundary are included.")


class TrendsResponse(ContextMetadata):
    items: list[ContextTrend] = Field(
        description="Deterministic observations, never trade commands."
    )
    window: Literal["1h", "6h", "24h", "72h"] = Field(description="Requested observation window.")
    as_of: UtcDatetime = Field(description="UTC observation boundary.")


class SnapshotResponse(ContextMetadata):
    snapshot: ContextSnapshot | None = Field(
        default=None, description="Latest applicable durable snapshot."
    )
    status: Literal["available", "stale", "unavailable"] = Field(
        description="Honest context availability."
    )
    limitations: list[str] = Field(
        default_factory=list, description="Missing or stale input reasons."
    )


class SnapshotsResponse(ContextMetadata):
    items: list[ContextSnapshot] = Field(description="Versioned snapshot history.")
    limit: int = Field(description="Page size.")
    offset: int = Field(description="Page offset.")


class ContextHealthResponse(ContextMetadata):
    health: ContextHealth = Field(description="Source and context input health.")
    latest_snapshot_at: datetime | None = Field(
        default=None, description="Latest applicable snapshot time."
    )
    snapshot_status: Literal["available", "stale", "unavailable"] = Field(
        description="Snapshot freshness."
    )
