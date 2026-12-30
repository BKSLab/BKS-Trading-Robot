"""Read and append the strategy journal using the caller's transaction."""

from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any

from pydantic_core import to_jsonable_python
from sqlalchemy import (
    String,
    case,
    cast,
    column,
    distinct,
    func,
    literal,
    select,
    true,
    tuple_,
    update,
    values,
)
from sqlalchemy.dialects.postgresql import JSONB, insert
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased
from sqlalchemy.sql import ColumnElement

from src.db.models.strategy_evaluations import StrategyEvaluationRecord
from src.domain.strategies.contracts import StrategyEvaluation
from src.exceptions import RepositoryError
from src.services.ports.strategy_monitor import (
    StrategyEvaluationRow,
    StrategyMetricCounts,
    StrategyMetricSample,
)

Record = StrategyEvaluationRecord
_FEED_APPEND_LOCK = select(func.pg_advisory_xact_lock(0x424B53, 1))


def _evaluation_row(record: Record) -> StrategyEvaluationRow:
    return StrategyEvaluationRow(
        id=record.id,
        strategy_id=record.strategy_id,
        symbol=record.symbol,
        evaluated_at=record.evaluated_at,
        status=record.status,
        event_key=record.event_key,
        config_hash=record.config_hash,
        data_source=record.data_source,
        shadow_all_pairs=record.shadow_all_pairs,
        evaluation=record.evaluation,
        provenance=record.provenance,
    )


def _metric_scope(
    since: datetime,
    through: datetime,
    symbol: str | None,
    strategy_id: str | None,
) -> list[ColumnElement[bool]]:
    conditions: list[ColumnElement[bool]] = [Record.evaluated_at.between(since, through)]
    if symbol is not None:
        conditions.append(Record.symbol == symbol)
    if strategy_id is not None:
        conditions.append(Record.strategy_id == strategy_id)
    return conditions


class StrategyEvaluationRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def append(
        self,
        evaluation: StrategyEvaluation,
        *,
        event_key: str,
        config_hash: str,
        data_source: str,
        shadow_all_pairs: bool = False,
        metadata: Mapping[str, object] | None = None,
    ) -> bool:
        """Append one evaluation and report whether it was new in this transaction."""
        statement = (
            insert(Record)
            .values(
                strategy_id=evaluation.strategy_id,
                symbol=evaluation.symbol,
                evaluated_at=evaluation.evaluated_at,
                status=evaluation.status,
                event_key=event_key,
                config_hash=config_hash,
                data_source=data_source,
                shadow_all_pairs=shadow_all_pairs,
                evaluation=evaluation.model_dump(mode="json"),
                provenance=to_jsonable_python(dict(metadata or {})),
            )
            .on_conflict_do_nothing(constraint="uq_strategy_evaluation_event")
            .returning(Record.id)
        )
        try:
            # Sequence values precede COMMIT. Serialize journal writes so the live cursor
            # cannot advance past a smaller ID that has yet to become visible.
            await self._session.execute(_FEED_APPEND_LOCK)
            return await self._session.scalar(statement) is not None
        except SQLAlchemyError as error:
            raise RepositoryError("Failed to append strategy evaluation.") from error

    async def annotate(
        self,
        symbol: str,
        config_hash: str,
        events: Sequence[tuple[str, str]],
        *,
        delivery: Mapping[str, object] | None = None,
        replay: Mapping[str, object] | None = None,
    ) -> None:
        """Append delivery evidence or finish a pending capture without changing signal facts."""
        if not events:
            return
        statement = update(Record).where(
            Record.symbol == symbol,
            Record.config_hash == config_hash,
            Record.data_source == "bybit_spot_v1",
            tuple_(Record.strategy_id, Record.event_key).in_(events),
        )
        provenance: ColumnElement[Any] = Record.provenance.__clause_element__()
        if delivery is not None:
            latest = cast(to_jsonable_python(dict(delivery)), JSONB)
            original = func.coalesce(Record.provenance["delivery"], cast({}, JSONB))
            provenance = provenance.op("||")(
                func.jsonb_build_object(literal("delivery", String), latest.op("||")(original))
            )
        if replay is not None:
            statement = statement.where(
                Record.provenance["replay"]["reason"].astext == "capture_pending"
            )
            provenance = provenance.op("||")(
                cast(to_jsonable_python({"replay": dict(replay)}), JSONB)
            )
        await self._session.execute(statement.values(provenance=provenance))

    async def interrupt_pending_captures(self, config_hash: str, started_at: datetime) -> None:
        """Name captures left in a terminated producer's in-memory queue."""
        await self._session.execute(
            update(Record)
            .where(
                Record.config_hash == config_hash,
                Record.data_source == "bybit_spot_v1",
                Record.evaluated_at < started_at,
                Record.provenance["replay"]["reason"].astext == "capture_pending",
            )
            .values(
                provenance=Record.provenance.op("||")(
                    cast(
                        {
                            "replay": {"replayable": False, "reason": "capture_interrupted"},
                        },
                        JSONB,
                    )
                )
            )
        )

    async def latest(
        self,
        pairs: Sequence[tuple[str, str]],
        *,
        config_hash: str | None,
        through: datetime,
    ) -> Sequence[StrategyEvaluationRow]:
        """Look up at most one decision per requested strategy and symbol."""
        if not pairs:
            return ()
        requested = values(column("strategy_id", String), column("symbol", String)).data(pairs)
        requested = requested.alias("requested")
        latest = select(Record).where(
            Record.strategy_id == requested.c.strategy_id,
            Record.symbol == requested.c.symbol,
            Record.evaluated_at <= through,
        )
        if config_hash is not None:
            latest = latest.where(Record.config_hash == config_hash)
        entry = latest.order_by(Record.evaluated_at.desc(), Record.id.desc()).limit(1).lateral()
        statement = select(aliased(Record, entry)).select_from(requested.join(entry, true()))
        try:
            return [_evaluation_row(record) for record in await self._session.scalars(statement)]
        except SQLAlchemyError as error:
            raise RepositoryError("Failed to read the strategy matrix.") from error

    async def history(
        self,
        *,
        limit: int,
        symbol: str | None = None,
        strategy_id: str | None = None,
        status: str | None = None,
        before_id: int | None = None,
    ) -> Sequence[StrategyEvaluationRow]:
        """Read newest journal entries, with a stable keyset cursor."""
        statement = select(Record)
        if symbol is not None:
            statement = statement.where(Record.symbol == symbol)
        if strategy_id is not None:
            statement = statement.where(Record.strategy_id == strategy_id)
        if status is not None:
            statement = statement.where(Record.status == status)
        if before_id is not None:
            statement = statement.where(Record.id < before_id)
        try:
            records = await self._session.scalars(statement.order_by(Record.id.desc()).limit(limit))
            return [_evaluation_row(record) for record in records]
        except SQLAlchemyError as error:
            raise RepositoryError("Failed to read strategy evaluation history.") from error

    async def tail(self, *, after_id: int, limit: int) -> Sequence[StrategyEvaluationRow]:
        """Read a bounded batch ordered by journal identity for the live feed."""
        statement = select(Record).where(Record.id > after_id).order_by(Record.id).limit(limit)
        try:
            return [_evaluation_row(record) for record in await self._session.scalars(statement)]
        except SQLAlchemyError as error:
            raise RepositoryError("Failed to read the strategy evaluation feed.") from error

    async def metric_counts(
        self,
        *,
        since: datetime,
        through: datetime,
        symbol: str | None,
        strategy_id: str | None,
        stages: tuple[str, ...],
        positive_codes: tuple[str, ...],
    ) -> list[StrategyMetricCounts]:
        """Count the full requested window without loading individual evaluation payloads."""
        scope = _metric_scope(since, through, symbol, strategy_id)
        diagnostics = Record.provenance["diagnostics"]
        totals = (
            select(
                Record.strategy_id,
                Record.symbol,
                func.count().label("evaluation_count"),
                func.count().filter(Record.status == "candidate").label("candidate_count"),
                func.count().filter(Record.status == "ready").label("ready_count"),
                func.count(distinct(Record.provenance["signal_id"].astext)).label("signal_count"),
                func.count(distinct(Record.provenance["trade_id"].astext)).label("trades_count"),
                *(
                    aggregate
                    for stage in stages
                    for aggregate in (
                        func.count()
                        .filter(diagnostics[stage].astext.in_(("true", "false")))
                        .label(f"{stage}_observed"),
                        func.count()
                        .filter(diagnostics[stage].astext == "true")
                        .label(f"{stage}_passed"),
                    )
                ),
            )
            .where(*scope)
            .group_by(Record.strategy_id, Record.symbol)
        )
        try:
            groups = {
                (row.strategy_id, row.symbol): StrategyMetricCounts(
                    strategy_id=row.strategy_id,
                    symbol=row.symbol,
                    evaluation_count=row.evaluation_count,
                    candidate_count=row.candidate_count,
                    ready_count=row.ready_count,
                    signal_count=row.signal_count,
                    trades_count=row.trades_count,
                    stages={
                        stage: (row[f"{stage}_observed"], row[f"{stage}_passed"])
                        for stage in stages
                    },
                )
                for row in (await self._session.execute(totals)).mappings()
            }
            if groups:
                await self._read_metric_reasons(groups, scope, stages, positive_codes)
            return list(groups.values())
        except SQLAlchemyError as error:
            raise RepositoryError("Failed to count strategy evaluation metrics.") from error

    async def _read_metric_reasons(
        self,
        groups: dict[tuple[str, str], StrategyMetricCounts],
        scope: list[ColumnElement[bool]],
        stages: tuple[str, ...],
        positive_codes: tuple[str, ...],
    ) -> None:
        reasons = func.jsonb_array_elements_text(Record.evaluation["reason_codes"])
        code = reasons.column_valued("code", joins_implicitly=True)
        blockers = (
            select(Record.strategy_id, Record.symbol, code, func.count(distinct(Record.id)))
            .where(
                *scope,
                Record.status == "rejected",
                code.not_in(positive_codes),
            )
            .group_by(Record.strategy_id, Record.symbol, code)
        )
        for strategy_id, symbol, reason, total in await self._session.execute(blockers):
            groups[strategy_id, symbol].blocked_by_reason[reason] = total

        diagnostics = Record.provenance["diagnostics"]
        failure = func.jsonb_each_text(diagnostics).table_valued(
            column("key", String),
            column("value", String),
        )
        evidence = func.jsonb_extract_path_text(diagnostics, "stage_reason_codes", failure.c.key)
        ordered = reasons.table_valued(
            column("value", String), with_ordinality="position"
        ).render_derived()
        fallback = (
            select(ordered.c.value.label("code"))
            .where(
                ordered.c.value.not_in(positive_codes),
            )
            .order_by(ordered.c.position)
            .limit(1)
            .lateral()
        )
        stage_code = func.coalesce(
            case((evidence.not_in((*positive_codes, "")), evidence)),
            case((Record.status != "ready", fallback.c.code)),
        ).label("code")
        ranked_failures = (
            select(
                Record.strategy_id,
                Record.symbol,
                failure.c.key.label("stage"),
                stage_code,
                func.count().label("occurrences"),
            )
            .select_from(Record)
            .join(failure, true())
            .outerjoin(fallback, true())
            .where(
                *scope,
                failure.c.key.in_(stages),
                failure.c.value == "false",
                stage_code.is_not(None),
            )
            .group_by(Record.strategy_id, Record.symbol, failure.c.key, stage_code)
            .subquery()
        )
        main_reasons = (
            select(
                ranked_failures.c.strategy_id,
                ranked_failures.c.symbol,
                ranked_failures.c.stage,
                ranked_failures.c.code,
            )
            .distinct(
                ranked_failures.c.strategy_id,
                ranked_failures.c.symbol,
                ranked_failures.c.stage,
            )
            .order_by(
                ranked_failures.c.strategy_id,
                ranked_failures.c.symbol,
                ranked_failures.c.stage,
                ranked_failures.c.occurrences.desc(),
                ranked_failures.c.code,
            )
        )
        for strategy_id, symbol, stage, reason in await self._session.execute(main_reasons):
            groups[strategy_id, symbol].stage_main_reasons[stage] = reason

    async def metric_sample(
        self,
        *,
        since: datetime,
        through: datetime,
        symbol: str | None,
        strategy_id: str | None,
        limit: int,
    ) -> list[StrategyMetricSample]:
        """Load only provenance needed for a bounded sample of distribution metrics."""
        statement = (
            select(
                Record.strategy_id,
                Record.symbol,
                Record.id,
                Record.evaluated_at,
                Record.provenance,
            )
            .where(*_metric_scope(since, through, symbol, strategy_id))
            .order_by(
                Record.evaluated_at.desc(),
                Record.id.desc(),
            )
            .limit(limit)
        )
        try:
            return [StrategyMetricSample(*row) for row in await self._session.execute(statement)]
        except SQLAlchemyError as error:
            raise RepositoryError("Failed to sample strategy evaluation metrics.") from error

    async def latest_id(self) -> int:
        """Get the current live-feed cursor without reading history."""
        try:
            return (await self._session.scalar(select(func.max(Record.id)))) or 0
        except SQLAlchemyError as error:
            raise RepositoryError("Failed to get the strategy evaluation feed cursor.") from error
