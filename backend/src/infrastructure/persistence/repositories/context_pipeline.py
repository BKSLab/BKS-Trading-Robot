"""PostgreSQL projections, immutable revision reads and private context outbox."""

from collections.abc import Awaitable
from datetime import datetime
from decimal import Decimal
from typing import TypeVar

from sqlalchemy import BigInteger, cast, func, or_, select, text, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from src.db.models.context import (
    ContextEventEvidenceRecord as Evidence,
)
from src.db.models.context import (
    ContextEventRecord as Event,
)
from src.db.models.context import (
    ContextEventRevisionRecord as Revision,
)
from src.db.models.context import (
    ContextJobRecord as Job,
)
from src.db.models.context import (
    ContextMetricSampleRecord as Metric,
)
from src.db.models.context import (
    ContextRawItemRecord as Raw,
)
from src.db.models.context import (
    ContextSnapshotRecord as Snapshot,
)
from src.db.models.context import (
    ContextSourceRecord as Source,
)
from src.db.models.context import (
    ContextUpdateRecord as Update,
)
from src.domain.context import (
    ContextEvent,
    ContextEventEvidence,
    ContextJob,
    ContextMetricSample,
    ContextRawItem,
    ContextSnapshot,
    ContextSource,
)
from src.domain.context.pipeline import ContextEventView, ContextUpdate, NormalizedItem
from src.exceptions import RepositoryError

T = TypeVar("T")


class ContextPipelineRepository:
    """One short transaction owns raw status, projection, revision and update."""

    LOCK_ID = 0x424B534E4F524D31
    MAX_HEALTH_JOBS = 10_000

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def _run(self, operation: Awaitable[T]) -> T:
        try:
            return await operation
        except SQLAlchemyError as error:
            await self._session.rollback()
            raise RepositoryError("Context pipeline persistence failed.") from error

    async def lock_normalization(self) -> None:
        """Serialize bounded normalization batches across processes/API retries."""
        await self._run(
            self._session.execute(
                select(func.pg_advisory_xact_lock(cast(self.LOCK_ID, BigInteger)))
            )
        )

    async def read_consistent(self) -> None:
        """One read snapshot across events, metrics, registry and health jobs."""
        await self._run(
            self._session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
        )

    async def pending_raw(self, limit: int) -> list[ContextRawItem]:
        """Claim a bounded immutable input batch; commit releases row locks."""
        rows = await self._run(
            self._session.scalars(
                select(Raw)
                .where(Raw.diagnostic_status == "new")
                .order_by(Raw.fetched_at, Raw.id)
                .limit(limit)
                .with_for_update(skip_locked=True)
            )
        )
        return [ContextRawItem.model_validate(row) for row in rows]

    async def sources(self) -> list[ContextSource]:
        """Registry values; read services enforce as_of before using health."""
        rows = await self._run(self._session.scalars(select(Source).order_by(Source.id)))
        return [ContextSource.model_validate(row) for row in rows]

    async def find_event(
        self, item: NormalizedItem, window_start: datetime
    ) -> ContextEventView | None:
        """Reuse known source/article identity while returning only already public facts."""
        assert item.event is not None
        known_at = item.event.observed_at
        row = await self._run(
            self._session.scalar(
                select(Revision)
                .where(
                    Revision.identity_key == item.identity_key,
                    Revision.observed_at <= known_at,
                )
                .order_by(
                    func.greatest(Revision.observed_at, Revision.published_at).desc(),
                    Revision.id.desc(),
                )
                .limit(1)
            )
        )
        if row is None and item.article_identity:
            row = await self._run(
                self._session.scalar(
                    select(Revision)
                    .where(
                        Revision.canonical_url == item.canonical_url,
                        Revision.observed_at >= window_start,
                        Revision.observed_at <= known_at,
                        or_(Revision.published_at.is_(None), Revision.published_at <= known_at),
                    )
                    .order_by(
                        func.greatest(Revision.observed_at, Revision.published_at).desc(),
                        Revision.id.desc(),
                    )
                    .limit(1)
                )
            )
        if row is None:
            return None
        # For projection merge use the latest known revision of that stable story.
        current = await self._run(
            self._session.scalar(
                select(Revision)
                .where(
                    Revision.event_id == row.event_id,
                    Revision.observed_at <= known_at,
                    or_(Revision.published_at.is_(None), Revision.published_at <= known_at),
                )
                .order_by(
                    func.greatest(Revision.observed_at, Revision.published_at).desc(),
                    Revision.id.desc(),
                )
                .limit(1)
            )
        )
        if current is None:
            # Source identity is known, but its future-dated content is not an input.
            return ContextEventView(
                event=item.event.model_copy(update={"id": row.event_id}),
                language=item.language,
                canonical_url=item.canonical_url,
                fingerprint=item.fingerprint,
                primary=item.primary,
            )
        views = await self._views([current], known_at)
        return views[0]

    async def project_item(self, item: NormalizedItem) -> int | None:
        """Persist caller-computed projection and immutable source evidence."""
        event_id = None
        if item.event is not None:
            values = item.event.model_dump(exclude={"id"}, mode="python")
            if item.event.id is None:
                event_id = await self._run(
                    self._session.scalar(insert(Event).values(values).returning(Event.id))
                )
            else:
                event_id = item.event.id
                await self._run(
                    self._session.execute(update(Event).where(Event.id == event_id).values(values))
                )
            assert event_id is not None and item.evidence is not None
            payload = item.event.model_copy(update={"id": event_id}).model_dump(mode="json")
            payload.update(
                novelty_score=str(item.novelty_score),
                novelty_input_item_ids=item.novelty_input_item_ids,
            )
            await self._run(
                self._session.execute(
                    insert(Revision).values(
                        event_id=event_id,
                        raw_item_id=item.raw_item_id,
                        observed_at=item.evidence.observed_at,
                        published_at=item.evidence.published_at,
                        identity_key=item.identity_key,
                        canonical_url=item.canonical_url,
                        fingerprint=item.fingerprint,
                        cluster_key=item.cluster_key,
                        language=item.language,
                        primary=item.primary,
                        payload=payload,
                    )
                )
            )
            evidence = item.evidence.model_dump(exclude={"id"}) | {"event_id": event_id}
            await self._run(self._session.execute(insert(Evidence).values(evidence)))
            await self._run(
                self._session.execute(
                    insert(Update)
                    .values(
                        kind="context.event_added"
                        if item.event.id is None
                        else "context.event_updated",
                        entity_id=event_id,
                        payload={"event_id": event_id, "raw_item_id": item.raw_item_id},
                        created_at=item.evidence.observed_at,
                        idempotency_key=f"raw:{item.raw_item_id}",
                    )
                    .on_conflict_do_nothing(constraint="uq_context_update_key")
                )
            )
        for metric in item.metrics:
            await self._run(
                self._session.execute(
                    insert(Metric)
                    .values(metric.model_dump(exclude={"id"}))
                    .on_conflict_do_nothing(constraint="uq_context_metric_raw_name")
                )
            )
        await self.mark_raw(item.raw_item_id, None)
        return event_id

    async def mark_raw(self, raw_id: int, error: str | None) -> None:
        """Mark input in the same transaction as all its derived records."""
        await self._run(
            self._session.execute(
                update(Raw)
                .where(Raw.id == raw_id)
                .values(
                    diagnostic_status="failed" if error else "parsed",
                    normalization_error=error,
                )
            )
        )

    async def commit(self) -> None:
        """Commit the normalization batch; cancellation/close rolls it back."""
        await self._run(self._session.commit())

    async def events_as_of(
        self,
        as_of: datetime,
        *,
        limit: int,
        since: datetime | None = None,
        symbol: str | None = None,
        offset: int = 0,
    ) -> list[ContextEventView]:
        """Choose historical revisions before filtering/pagination; no current-row lookahead."""
        eligible = (
            select(Revision.id)
            .where(
                Revision.observed_at <= as_of,
                or_(Revision.published_at.is_(None), Revision.published_at <= as_of),
            )
            .distinct(Revision.event_id)
            .order_by(
                Revision.event_id,
                func.greatest(Revision.observed_at, Revision.published_at).desc(),
                Revision.id.desc(),
            )
            .subquery()
        )
        query = select(Revision).where(Revision.id.in_(select(eligible.c.id)))
        if since is not None:
            query = query.where(Revision.observed_at >= since)
        if symbol is not None:
            query = query.where(Revision.payload["symbols"].contains([symbol]))
        rows = await self._run(
            self._session.scalars(
                query.order_by(Revision.observed_at.desc(), Revision.event_id)
                .limit(limit)
                .offset(offset)
            )
        )
        return await self._views(list(rows), as_of)

    async def _views(self, rows: list[Revision], as_of: datetime | None) -> list[ContextEventView]:
        if not rows:
            return []
        query = select(Evidence).where(Evidence.event_id.in_([row.event_id for row in rows]))
        if as_of is not None:
            query = query.where(
                Evidence.observed_at <= as_of,
                or_(Evidence.published_at.is_(None), Evidence.published_at <= as_of),
            )
        # Latest evidence from each source, with all older revisions retained in DB.
        query = query.distinct(Evidence.event_id, Evidence.source_id).order_by(
            Evidence.event_id,
            Evidence.source_id,
            func.greatest(Evidence.observed_at, Evidence.published_at).desc(),
            Evidence.id.desc(),
        )
        evidence_rows = await self._run(self._session.scalars(query))
        evidence: dict[int, list[ContextEventEvidence]] = {}
        for evidence_row in evidence_rows:
            evidence.setdefault(evidence_row.event_id, []).append(
                ContextEventEvidence.model_validate(evidence_row)
            )
        result = []
        for row in rows:
            facts = evidence.get(row.event_id, [])
            result.append(
                ContextEventView(
                    event=ContextEvent.model_validate(row.payload),
                    evidence=facts,
                    revision_id=row.id,
                    raw_item_ids=sorted(
                        {row.raw_item_id}
                        | {fact.raw_item_id for fact in facts if fact.raw_item_id is not None}
                        | set(row.payload.get("novelty_input_item_ids", []))
                    ),
                    language=row.language,
                    canonical_url=row.canonical_url,
                    fingerprint=row.fingerprint,
                    primary=row.primary,
                    novelty_score=Decimal(str(row.payload.get("novelty_score", "1"))),
                )
            )
        return result

    async def metrics_as_of(self, as_of: datetime, *, limit: int) -> list[ContextMetricSample]:
        """Metric corrections supersede only at their own observed_at boundary."""
        ids = (
            select(Metric.id)
            .where(
                Metric.observed_at <= as_of,
                or_(Metric.published_at.is_(None), Metric.published_at <= as_of),
            )
            .distinct(Metric.metric_name, Metric.source_id, Metric.published_at, Metric.period)
            .order_by(
                Metric.metric_name,
                Metric.source_id,
                Metric.published_at,
                Metric.period,
                Metric.observed_at.desc(),
                Metric.id.desc(),
            )
            .subquery()
        )
        rows = await self._run(
            self._session.scalars(
                select(Metric)
                .where(Metric.id.in_(select(ids.c.id)))
                .order_by(Metric.observed_at.desc(), Metric.id)
                .limit(limit)
            )
        )
        return [ContextMetricSample.model_validate(row) for row in rows]

    async def jobs_as_of(self, as_of: datetime) -> list[ContextJob]:
        """Bounded health history; future completion is represented as running."""
        rows = await self._run(
            self._session.scalars(
                select(Job)
                .where(Job.started_at <= as_of)
                .order_by(Job.started_at.desc(), Job.id.desc())
                .limit(self.MAX_HEALTH_JOBS)
            )
        )
        result = []
        for row in rows:
            job = ContextJob.model_validate(row)
            if job.finished_at is not None and job.finished_at > as_of:
                job = job.model_copy(
                    update={
                        "status": "running",
                        "finished_at": None,
                        "error": None,
                        "latency_ms": None,
                        "next_retry_at": None,
                    }
                )
            result.append(job)
        return result

    async def raw_health(self, as_of: datetime) -> tuple[int, int]:
        """Visible pending/failed parsing prevents a false healthy pipeline."""
        rows = await self._run(
            self._session.execute(
                select(Raw.diagnostic_status, func.count())
                .where(Raw.fetched_at <= as_of, Raw.diagnostic_status.in_(["new", "failed"]))
                .group_by(Raw.diagnostic_status)
            )
        )
        counts = {status: count for status, count in rows.all()}
        return int(counts.get("new", 0)), int(counts.get("failed", 0))

    async def save_snapshot(self, snapshot: ContextSnapshot) -> ContextSnapshot:
        """Idempotently store exact inputs, deterministic result and durable update."""
        values = snapshot.model_dump(exclude={"id"})
        row = await self._run(
            self._session.scalar(
                insert(Snapshot)
                .values(values)
                .on_conflict_do_nothing(constraint="uq_context_snapshot_input")
                .returning(Snapshot)
            )
        )
        if row is None:
            row = await self._run(
                self._session.scalar(
                    select(Snapshot).where(Snapshot.input_hash == snapshot.input_hash)
                )
            )
        else:
            await self._run(
                self._session.execute(
                    insert(Update).values(
                        kind="context.snapshot_ready",
                        entity_id=row.id,
                        payload={"snapshot_id": row.id},
                        created_at=snapshot.generated_at,
                        idempotency_key=f"snapshot:{snapshot.input_hash}",
                    )
                )
            )
        assert row is not None
        result = ContextSnapshot.model_validate(row)
        await self.commit()
        return result

    async def latest_snapshot(
        self,
        *,
        symbols: tuple[str, ...],
        as_of: datetime,
    ) -> ContextSnapshot | None:
        row = await self._run(
            self._session.scalar(
                select(Snapshot)
                .where(
                    Snapshot.as_of <= as_of,
                    Snapshot.valid_until > as_of,
                    Snapshot.symbols.contains(sorted(set(symbols))),
                )
                .order_by(Snapshot.as_of.desc(), Snapshot.id.desc())
                .limit(1)
            )
        )
        return ContextSnapshot.model_validate(row) if row else None

    async def get_snapshot(self, snapshot_id: int) -> ContextSnapshot | None:
        row = await self._run(self._session.get(Snapshot, snapshot_id))
        return ContextSnapshot.model_validate(row) if row else None

    async def list_snapshots(
        self,
        *,
        from_time: datetime | None,
        to_time: datetime | None,
        limit: int,
        offset: int,
    ) -> list[ContextSnapshot]:
        query = select(Snapshot)
        if from_time is not None:
            query = query.where(Snapshot.as_of >= from_time)
        if to_time is not None:
            query = query.where(Snapshot.as_of <= to_time)
        rows = await self._run(
            self._session.scalars(
                query.order_by(Snapshot.as_of.desc(), Snapshot.id.desc())
                .limit(limit)
                .offset(offset)
            )
        )
        return [ContextSnapshot.model_validate(row) for row in rows]

    async def list_updates(self, after_id: int, limit: int) -> list[ContextUpdate]:
        rows = await self._run(
            self._session.scalars(
                select(Update).where(Update.id > after_id).order_by(Update.id).limit(limit)
            )
        )
        return [ContextUpdate.model_validate(row, from_attributes=True) for row in rows]
