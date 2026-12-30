"""Historical deterministic snapshots/read facade and bounded prompt context."""

import asyncio
import hashlib
import json
import logging
import time
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta

from pydantic import ValidationError

from src.core.clock import UtcNow, system_utc_now
from src.domain.context import ContextMetricSample, ContextSnapshot
from src.domain.context.detectors import detect, significance, source_health
from src.domain.context.pipeline import (
    ContextEventView,
    ContextHealth,
    ContextPolicy,
    ContextTrend,
    ContextUpdate,
    ContextWindow,
    MarketContextPayload,
    MarketRegimeContext,
)
from src.exceptions import DomainValidationError
from src.services.context_normalization import EventNormalizationService, PipelineRepositoryFactory
from src.services.ports.context_pipeline import ContextProjectionObservation, ProjectionObserver

logger = logging.getLogger(__name__)


def _utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise DomainValidationError("Context timestamps must be timezone aware.")
    return value.astimezone(UTC)


def _symbols(values: list[str] | tuple[str, ...]) -> list[str]:
    result = sorted(set(values))
    if not result or any(value not in {"BTCUSDT", "ETHUSDT"} for value in result):
        raise DomainValidationError("Context symbols must be BTCUSDT/ETHUSDT.")
    return result


class ContextPipelineReadService:
    """SQL-free read contract for authenticated REST/private stream adapters."""

    def __init__(
        self,
        repositories: PipelineRepositoryFactory,
        policy: ContextPolicy,
        *,
        utc_now: UtcNow = system_utc_now,
    ) -> None:
        self._repositories, self._policy, self._utc_now = repositories, policy, utc_now

    async def list_events(
        self,
        *,
        symbol: str | None = None,
        since: datetime | None = None,
        as_of: datetime,
        limit: int = 50,
        offset: int = 0,
    ) -> list[ContextEventView]:
        """Return historical revision and contemporaneous evidence per story."""
        as_of = _utc(as_of)
        self._page(limit, offset)
        symbols = _symbols([symbol]) if symbol is not None else []
        async with self._repositories() as repository:
            await repository.read_consistent()
            views = await repository.events_as_of(
                as_of,
                limit=limit,
                offset=offset,
                since=_utc(since) if since else None,
                symbol=symbol,
            )
        return [
            view.model_copy(
                update={
                    "significance_score": significance(view, as_of, symbols, self._policy),
                }
            )
            for view in views
        ]

    async def list_trends(
        self,
        *,
        symbol: str | None = None,
        window: ContextWindow = "24h",
        as_of: datetime,
    ) -> list[ContextTrend]:
        """Return descriptive detectors with explicit source coverage limitations."""
        as_of = _utc(as_of)
        symbols = _symbols([symbol]) if symbol else []
        events, metrics, health, _ = await self._inputs(as_of)
        return detect(events, metrics, health, as_of, symbols, window, self._policy)

    async def source_health(self, as_of: datetime) -> ContextHealth:
        """Reconstruct freshness from historical jobs, not current health columns."""
        as_of = _utc(as_of)
        async with self._repositories() as repository:
            await repository.read_consistent()
            health = source_health(
                await repository.sources(),
                await repository.jobs_as_of(as_of),
                as_of,
                self._policy,
            )
            return self._pipeline_health(health, *await repository.raw_health(as_of))

    async def latest_snapshot(
        self,
        *,
        symbols: tuple[str, ...],
        as_of: datetime,
    ) -> ContextSnapshot | None:
        """Read a stored snapshot covering the requested explicit validity interval."""
        async with self._repositories() as repository:
            return await repository.latest_snapshot(
                symbols=tuple(_symbols(symbols)), as_of=_utc(as_of)
            )

    async def get_snapshot(self, snapshot_id: int) -> ContextSnapshot | None:
        """Read immutable history without rebuilding it with today's facts."""
        async with self._repositories() as repository:
            return await repository.get_snapshot(snapshot_id)

    async def list_snapshots(
        self,
        *,
        from_time: datetime | None = None,
        to_time: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[ContextSnapshot]:
        """Bounded immutable history page."""
        self._page(limit, offset)
        async with self._repositories() as repository:
            return await repository.list_snapshots(
                from_time=_utc(from_time) if from_time else None,
                to_time=_utc(to_time) if to_time else None,
                limit=limit,
                offset=offset,
            )

    async def list_updates(self, after_id: int, limit: int = 100) -> list[ContextUpdate]:
        """Durable private WS cursor; callers recover history through REST."""
        self._page(limit, after_id)
        async with self._repositories() as repository:
            return await repository.list_updates(after_id, limit)

    async def _inputs(
        self,
        as_of: datetime,
    ) -> tuple[list[ContextEventView], list[ContextMetricSample], ContextHealth, list[str]]:
        async with self._repositories() as repository:
            await repository.read_consistent()
            events = await repository.events_as_of(
                as_of,
                since=as_of - timedelta(days=self._policy.baseline_days),
                limit=self._policy.max_input_events + 1,
            )
            metrics = await repository.metrics_as_of(as_of, limit=1001)
            health = source_health(
                await repository.sources(),
                await repository.jobs_as_of(as_of),
                as_of,
                self._policy,
            )
            health = self._pipeline_health(health, *await repository.raw_health(as_of))
        limitations = []
        if len(events) > self._policy.max_input_events or len(metrics) > 1000:
            limitations.append("Context input cap reached; frequency estimates are incomplete.")
            health = health.model_copy(update={"overall": "degraded"})
        return events[: self._policy.max_input_events], metrics[:1000], health, limitations

    @staticmethod
    def _pipeline_health(health: ContextHealth, pending: int, failed: int) -> ContextHealth:
        if not pending and not failed:
            return health
        return health.model_copy(
            update={
                "overall": "degraded" if health.overall == "ok" else health.overall,
                "limitations": [
                    *health.limitations,
                    f"Normalization inputs: {pending} pending, {failed} failed.",
                ],
            }
        )

    @staticmethod
    def _page(limit: int, offset: int) -> None:
        if not 1 <= limit <= 200 or offset < 0:
            raise DomainValidationError("Context pagination requires limit 1..200 and offset >= 0.")


class MarketContextService(ContextPipelineReadService):
    """Build bounded snapshots with immutable raw ids and an exact policy hash."""

    async def build_snapshot(self, symbols: list[str], as_of: datetime) -> ContextSnapshot:
        """Only observations/publications known by as_of can become snapshot inputs."""
        as_of, symbols = _utc(as_of), _symbols(symbols)
        if as_of > self._utc_now():
            raise DomainValidationError("Cannot build a context snapshot from the future.")
        payload = await asyncio.to_thread(self._build, symbols, as_of, *await self._inputs(as_of))
        snapshot = ContextSnapshot(
            as_of=as_of,
            valid_until=payload.valid_until,
            symbols=symbols,
            payload=payload.model_dump(mode="json"),
            schema_version=payload.schema_version,
            input_item_ids=payload.input_item_ids,
            generated_at=payload.generated_at,
            input_hash=payload.input_hash,
        )
        async with self._repositories() as repository:
            return await repository.save_snapshot(snapshot)

    def _build(
        self,
        symbols: list[str],
        as_of: datetime,
        events: list[ContextEventView],
        metrics: list[ContextMetricSample],
        health: ContextHealth,
        limitations: list[str],
    ) -> MarketContextPayload:
        events = [
            view
            for view in events
            if view.event.observed_at <= as_of
            and (view.event.published_at is None or view.event.published_at <= as_of)
        ]
        relevant = [
            view
            for view in events
            if not view.event.symbols or set(view.event.symbols) & set(symbols)
        ]
        relevant = [
            view.model_copy(
                update={
                    "significance_score": significance(view, as_of, symbols, self._policy),
                }
            )
            for view in relevant
        ]
        relevant.sort(key=lambda view: (-view.significance_score, view.event.id or 0))
        upcoming = [
            view
            for view in relevant
            if view.event.event_time is not None
            and view.event.event_time >= as_of
            and view.event.status != "retracted"
        ]
        recent = [
            view
            for view in relevant
            if view.event.published_at is not None
            and (
                as_of - timedelta(hours=self._policy.snapshot_history_hours)
                <= view.event.published_at
                <= as_of
            )
        ]
        if not events and not metrics:
            limitations.append("No normalized observations are available.")
            health = health.model_copy(update={"overall": "insufficient_data"})
        windows: tuple[ContextWindow, ...] = ("1h", "6h", "24h", "72h")
        trends = [
            trend
            for window in windows
            for trend in detect(events, metrics, health, as_of, symbols, window, self._policy)
        ]
        raw_ids = sorted(
            {raw_id for view in events for raw_id in view.raw_item_ids}
            | {metric.raw_item_id for metric in metrics if metric.raw_item_id is not None}
        )
        facts = {fact.id: fact for view in relevant for fact in view.evidence}
        selected = (
            upcoming[: self._policy.max_snapshot_events]
            + recent[: self._policy.max_snapshot_events]
        )
        selected_fact_ids = sorted(
            fact.id for view in selected for fact in view.evidence if fact.id is not None
        )
        limitations.extend(health.limitations)
        limitations.extend(
            [
                "Deterministic heuristics; no LLM and no directional forecast.",
                "Source registry policy is current configuration; "
                "historical facts use immutable observations.",
            ]
        )
        if any(
            view.event.event_type == "macro_scheduled" and view.event.event_time is None
            for view in relevant
        ):
            limitations.append(
                "Some calendar entries have unresolved/floating dates; no time was guessed."
            )
        if any(view.event.published_at is None for view in relevant):
            limitations.append(
                "Some events have unknown publication dates; excluded from recent news "
                "and publication-frequency estimates."
            )
        elevated: list[str] = sorted(
            {
                str(trend.kind)
                for trend in trends
                if trend.kind
                in {
                    "operational_alert",
                    "macro_upcoming",
                    "news_burst",
                }
            }
        )
        regime = MarketRegimeContext(
            risk_level="unknown"
            if health.overall != "ok"
            else "elevated"
            if elevated
            else "normal",
            reasons=elevated + (["stale_data"] if health.overall != "ok" else []),
        )
        config = self._policy.model_dump(mode="json")
        hash_input = {
            "as_of": as_of.isoformat(),
            "symbols": symbols,
            "config": config,
            "events": [
                view.model_dump(mode="json")
                for view in sorted(events, key=lambda v: v.event.id or 0)
            ],
            "metrics": [metric.model_dump(mode="json") for metric in metrics],
            "health": health.model_dump(mode="json"),
            "input_item_ids": raw_ids,
        }
        digest = hashlib.sha256(
            json.dumps(hash_input, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
        return MarketContextPayload(
            symbols=symbols,
            as_of=as_of,
            valid_until=as_of + timedelta(seconds=self._policy.snapshot_ttl_seconds),
            generated_at=self._utc_now(),
            health=health,
            market_regime_context=regime,
            upcoming_events=upcoming[: self._policy.max_snapshot_events],
            recent_events=recent[: self._policy.max_snapshot_events],
            aggregate_metrics=metrics,
            trends=trends,
            evidence=[facts[key] for key in sorted(set(selected_fact_ids))],
            input_item_ids=raw_ids,
            input_hash=digest,
            detector_config=config,
            narrative=(
                "Observed events and source coverage only; no prediction or trading permission."
            ),
            limitations=sorted(set(limitations)),
        )


class ContextProjectionService:
    """One bounded durable projection pass shared by startup/poll/refresh."""

    def __init__(
        self,
        normalization: EventNormalizationService,
        snapshots: MarketContextService,
        *,
        lease_valid: Callable[[], Awaitable[bool]],
        utc_now: UtcNow = system_utc_now,
        monotonic: Callable[[], float] = time.monotonic,
        observer: ProjectionObserver | None = None,
    ) -> None:
        self._normalization, self._snapshots = normalization, snapshots
        self._lease_valid, self._utc_now = lease_valid, utc_now
        self._monotonic, self._observer = monotonic, observer
        self._lock = asyncio.Lock()

    async def run_once(self) -> None:
        """Retry pending raw; keep valid unchanged snapshots until TTL/health change."""
        if self._lock.locked():
            return
        async with self._lock:
            if not await self._lease_valid():
                return
            started_at, started = self._utc_now(), self._monotonic()
            succeeded = False
            try:
                succeeded = await self._project()
            finally:
                observation = ContextProjectionObservation(
                    started_at=started_at,
                    finished_at=self._utc_now(),
                    duration_seconds=max(0, self._monotonic() - started),
                    succeeded=succeeded,
                )
                if self._observer is not None:
                    try:
                        await self._observer(observation)
                    except Exception as error:
                        # Telemetry failure must not hide the original projection/cancellation.
                        logger.warning(
                            "⚠️ Context measurement persistence failed (%s)", type(error).__name__
                        )

    async def _project(self) -> bool:
        """Return false if ownership was lost partway through the measured pass."""
        report = await self._normalization.normalize_pending()
        as_of = self._utc_now()
        health = await self._snapshots.source_health(as_of)
        health_state = {value.source_id: value.status for value in health.sources}
        for symbol in ("BTCUSDT", "ETHUSDT"):
            if not await self._lease_valid():
                return False
            previous = await self._snapshots.latest_snapshot(symbols=(symbol,), as_of=as_of)
            if (
                previous is None
                and not health.sources
                and not report.processed
                and not report.failed
            ):
                continue
            if previous is not None and not report.processed and not report.failed:
                old_payload = MarketContextPayload.model_validate(previous.payload)
                old = old_payload.health
                if (
                    old_payload.detector_config == self._snapshots._policy.model_dump(mode="json")
                    and old.overall == health.overall
                    and old.limitations == health.limitations
                    and ({value.source_id: value.status for value in old.sources} == health_state)
                ):
                    continue
            await self._snapshots.build_snapshot([symbol], as_of)
        return True


class PromptContextProvider:
    """Read-only validated context; cannot build snapshots or call trading."""

    def __init__(self, reads: ContextPipelineReadService) -> None:
        self._reads = reads

    async def get_context(
        self,
        symbol: str,
        as_of: datetime,
        *,
        snapshot_id: int | None = None,
    ) -> ContextSnapshot | None:
        """Reject stale, future, cross-symbol, malformed or lookahead-bearing history."""
        as_of = _utc(as_of)
        _symbols([symbol])
        snapshot = (
            await self._reads.get_snapshot(snapshot_id)
            if snapshot_id is not None
            else await self._reads.latest_snapshot(symbols=(symbol,), as_of=as_of)
        )
        if (
            snapshot is None
            or symbol not in snapshot.symbols
            or not snapshot.as_of <= as_of < snapshot.valid_until
        ):
            return None
        try:
            payload = MarketContextPayload.model_validate(snapshot.payload)
        except ValidationError:
            return None
        if (
            payload.as_of != snapshot.as_of
            or payload.valid_until != snapshot.valid_until
            or (payload.input_item_ids != snapshot.input_item_ids)
            or payload.input_hash != snapshot.input_hash
        ):
            return None
        for view in payload.recent_events + payload.upcoming_events:
            if (
                view.event.observed_at > payload.as_of
                or (view.event.published_at is not None and view.event.published_at > payload.as_of)
                or any(
                    fact.observed_at is None
                    or fact.observed_at > payload.as_of
                    or (fact.published_at is not None and fact.published_at > payload.as_of)
                    for fact in view.evidence
                )
            ):
                return None
        if any(
            metric.observed_at > payload.as_of
            or (metric.published_at is not None and metric.published_at > payload.as_of)
            for metric in payload.aggregate_metrics
        ):
            return None
        if any(
            fact.observed_at is None
            or fact.observed_at > payload.as_of
            or (fact.published_at is not None and fact.published_at > payload.as_of)
            for fact in payload.evidence
        ):
            return None
        return snapshot
