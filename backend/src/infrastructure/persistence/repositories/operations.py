"""Environment-scoped aggregates, equity observations and operator audit."""

from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any, Literal

from sqlalchemy import case, func, select, tuple_
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from src.db.models.context import (
    ContextEventRecord,
    ContextEventRevisionRecord,
    ContextJobRecord,
    ContextRawItemRecord,
    ContextSnapshotRecord,
    ContextSourceRecord,
)
from src.db.models.context_observation import ContextObservationRecord
from src.db.models.operations import PortfolioEquityRecord, TradingControlRecord
from src.db.models.runtime import SubmissionOutboxRecord
from src.db.models.trading import (
    ExchangeOrderRecord,
    FillRecord,
    OrderIntentRecord,
    ProtectionRecord,
    TradeCycleRecord,
    TradingAuditRecord,
)
from src.domain.common import TradingEnvironment
from src.domain.portfolio import EquityPoint, TradingControlState
from src.domain.trade_details import TradeDetail
from src.domain.trading.enums import InternalOrderStatus
from src.domain.trading.models import ProtectionStatus
from src.exceptions import RepositoryError
from src.infrastructure.persistence.repositories.trading import (
    TradingJournalRepository,
    _row_to_cycle,
    _row_to_fill,
    _row_to_intent,
    _row_to_order,
)
from src.services.ports.operations import PortfolioStatistics

_EVENT_CATEGORIES = (
    "exchange_operational",
    "security_incident",
    "macro_scheduled",
    "regulation",
    "etf_institutional",
    "protocol",
    "market_breadth",
    "general_news",
    "market_news",
    "technology",
)


class OperationsRepository:
    def __init__(self, session: AsyncSession, environment: TradingEnvironment) -> None:
        self._session, self._environment = session, environment

    async def trade_facts(self, identifier: str) -> TradeDetail | None:
        """Read all referenced executions and linked intents with a fixed query count."""
        try:
            cycle_row = await self._session.scalar(
                select(TradeCycleRecord).where(
                    TradeCycleRecord.trade_cycle_id == identifier,
                    TradeCycleRecord.environment == self._environment,
                )
            )
            if cycle_row is None:
                return None
            cycle = _row_to_cycle(cycle_row)
            identifiers = list(set(cycle.entry_fill_ids) | set(cycle.exit_fill_ids))
            if len(identifiers) > 10000:
                raise RepositoryError("Trade details exceed the bounded execution limit.")
            fills = [
                _row_to_fill(row)
                for row in await self._session.scalars(
                    select(FillRecord)
                    .where(
                        FillRecord.exec_id.in_(identifiers),
                        FillRecord.environment == self._environment,
                        FillRecord.symbol == cycle.symbol,
                    )
                    .order_by(FillRecord.exchange_time, FillRecord.exec_id)
                )
            ]
            links = sorted({fill.order_link_id for fill in fills if fill.order_link_id})
            orders = [
                _row_to_intent(row)
                for row in await self._session.scalars(
                    select(OrderIntentRecord)
                    .where(
                        OrderIntentRecord.order_link_id.in_(links),
                        OrderIntentRecord.environment == self._environment,
                    )
                    .order_by(OrderIntentRecord.created_at, OrderIntentRecord.intent_id)
                )
            ]
            protection = [
                ProtectionStatus.model_validate(row.payload)
                for row in await self._session.scalars(
                    select(ProtectionRecord).where(
                        ProtectionRecord.entry_id.in_(links),
                        ProtectionRecord.environment == self._environment,
                    )
                )
            ]
            observed = [
                _row_to_order(row)
                for row in await self._session.scalars(
                    select(ExchangeOrderRecord).where(
                        ExchangeOrderRecord.order_link_id.in_(links),
                        ExchangeOrderRecord.environment == self._environment,
                    )
                )
            ]
            return TradeDetail(
                cycle=cycle,
                entry_fills=[fill for fill in fills if fill.exec_id in cycle.entry_fill_ids],
                exit_fills=[fill for fill in fills if fill.exec_id in cycle.exit_fill_ids],
                orders=orders,
                exchange_orders=observed,
                protection=protection,
                fills_complete=False,
                entry_qty=None,
                exit_qty=None,
                entry_avg_price=None,
                exit_avg_price=None,
                fees=[],
            )
        except SQLAlchemyError as error:
            await self._session.rollback()
            raise RepositoryError("Failed to read complete trade details.") from error

    async def statistics(self, start: datetime, end: datetime) -> PortfolioStatistics:
        """Aggregate all closed cycles and executed fees, never a paginated journal."""
        pnl = TradeCycleRecord.realized_pnl
        try:
            row = (
                await self._session.execute(
                    select(
                        func.coalesce(func.sum(pnl), 0),
                        func.count(),
                        func.count().filter(pnl > 0),
                        func.count().filter(pnl < 0),
                        func.coalesce(func.sum(pnl).filter(pnl > 0), 0),
                        func.coalesce(func.sum(pnl).filter(pnl < 0), 0),
                    ).where(
                        TradeCycleRecord.environment == self._environment,
                        TradeCycleRecord.status == "CLOSED",
                        TradeCycleRecord.closed_at >= start,
                        TradeCycleRecord.closed_at < end,
                        pnl.is_not(None),
                    )
                )
            ).one()
            fee = case(
                (FillRecord.fee == 0, 0),
                (FillRecord.fee_asset == "USDT", FillRecord.fee),
                (
                    FillRecord.fee_asset + "USDT" == FillRecord.symbol,
                    FillRecord.fee * FillRecord.price,
                ),
                else_=None,
            )
            fees = (
                await self._session.execute(
                    select(
                        func.coalesce(func.sum(fee), 0), func.count().filter(fee.is_(None))
                    ).where(
                        FillRecord.environment == self._environment,
                        FillRecord.exchange_time >= start,
                        FillRecord.exchange_time < end,
                    )
                )
            ).one()
            return PortfolioStatistics(
                realized_pnl=Decimal(row[0]),
                closed_trades=row[1],
                wins=row[2],
                losses=row[3],
                win_total=Decimal(row[4]),
                loss_total=Decimal(row[5]),
                fees_usdt=Decimal(fees[0]) if not fees[1] else None,
                fees_complete=not fees[1],
            )
        except SQLAlchemyError as error:
            await self._session.rollback()
            raise RepositoryError("Failed to read portfolio aggregates.") from error

    async def metrics(self, now: datetime) -> dict[str, float | None]:
        """Durable counts and real source observations, with null for never measured data."""
        try:
            values: dict[str, float | None] = {}
            state_rows = (
                await self._session.execute(
                    select(
                        OrderIntentRecord.status,
                        func.count(),
                    )
                    .where(OrderIntentRecord.environment == self._environment)
                    .group_by(OrderIntentRecord.status)
                )
            ).all()
            states = {row[0]: row[1] for row in state_rows}
            for status in InternalOrderStatus:
                values[f"journal_orders{{status={status.value}}}"] = float(
                    states.get(status.value, 0)
                )
            attempts = await self._session.scalar(
                select(func.count())
                .select_from(SubmissionOutboxRecord)
                .join(
                    OrderIntentRecord,
                    OrderIntentRecord.intent_id == SubmissionOutboxRecord.intent_id,
                )
                .where(
                    OrderIntentRecord.environment == self._environment,
                    SubmissionOutboxRecord.started_at.is_not(None),
                )
            )
            values["bybit_order_submit_attempts_total{result=started}"] = float(attempts or 0)
            unknown = await self._session.scalar(
                select(func.count())
                .select_from(TradingAuditRecord)
                .where(
                    TradingAuditRecord.action == "place_order.unknown_submission",
                    TradingAuditRecord.payload["environment"].astext == self._environment,
                )
            )
            values["bybit_order_unknown_state_total"] = float(unknown or 0)
            source_rows = (await self._session.scalars(select(ContextSourceRecord))).all()
            recent = (
                await self._session.execute(
                    select(
                        ContextJobRecord.source_id,
                        func.count(),
                        func.count().filter(ContextJobRecord.status.in_(["failed", "partial"])),
                        func.avg(ContextJobRecord.latency_ms),
                    )
                    .where(ContextJobRecord.started_at >= now - timedelta(days=1))
                    .group_by(ContextJobRecord.source_id)
                )
            ).all()
            jobs = {row[0]: row for row in recent}
            raw_counts = {
                row[0]: row[1]
                for row in await self._session.execute(
                    select(ContextRawItemRecord.source_id, func.count()).group_by(
                        ContextRawItemRecord.source_id
                    )
                )
            }
            for source in source_rows:
                label = f"source_id={source.id}"
                values[f"items_per_source{{{label}}}"] = float(raw_counts.get(source.id, 0))
                if not source.enabled:
                    continue
                values[f"freshness_seconds{{{label}}}"] = (
                    max(0, (now - source.last_success_at).total_seconds())
                    if source.last_success_at
                    else None
                )
                row = jobs.get(source.id)
                values[f"source_fetch_latency{{{label}}}"] = (
                    float(row[3]) / 1000 if row and row[3] is not None else None
                )
                values[f"fetch_error_rate{{{label}}}"] = (
                    float(row[2]) / row[1] if row and row[1] else None
                )
            values.update(await self._context_metrics(now))
            values["unprotected_open_positions_total"] = float(
                await TradingJournalRepository(self._session).count_unprotected_entries(
                    self._environment
                )
            )
            return values
        except SQLAlchemyError as error:
            await self._session.rollback()
            raise RepositoryError("Failed to read durable metrics.") from error

    async def _context_metrics(self, now: datetime) -> dict[str, float | None]:
        """Count story identities separately from corrections and measure observed age."""
        counts = (
            await self._session.execute(
                select(
                    func.count(),
                    func.count(
                        func.distinct(
                            tuple_(
                                ContextEventRevisionRecord.event_id,
                                ContextEventRevisionRecord.identity_key,
                            )
                        )
                    ),
                    func.count(func.distinct(ContextEventRevisionRecord.event_id)),
                ).select_from(ContextEventRevisionRecord)
            )
        ).one()
        values: dict[str, float | None] = {
            "deduplication_ratio": 1 - counts[2] / counts[1] if counts[1] else None,
            "context_story_revisions_total": float(counts[0] - counts[1]),
        }
        # Only fixed category names enter labels, never source-controlled text or URLs.
        category = case(
            (ContextEventRecord.event_type.in_(_EVENT_CATEGORIES), ContextEventRecord.event_type),
            else_="other",
        )
        categories = {
            row[0]: row[1]
            for row in await self._session.execute(
                select(category, func.count()).group_by(category)
            )
        }
        for name in (*_EVENT_CATEGORIES, "other"):
            values[f"events_by_category{{category={name}}}"] = float(categories.get(name, 0))
        snapshot_at = await self._session.scalar(
            select(func.max(ContextSnapshotRecord.as_of)).where(ContextSnapshotRecord.as_of <= now)
        )
        values["context_snapshot_age"] = (
            max(0, (now - snapshot_at).total_seconds()) if snapshot_at is not None else None
        )
        observation = await self._session.get(ContextObservationRecord, 1, populate_existing=True)
        values["context_pipeline_duration"] = observation.duration_seconds if observation else None
        values["context_pipeline_success"] = float(observation.succeeded) if observation else None
        values["context_pipeline_observation_age_seconds"] = (
            max(0, (now - observation.finished_at).total_seconds()) if observation else None
        )
        return values

    async def equity_points(self, start: datetime, end: datetime, limit: int) -> list[EquityPoint]:
        """Read recorded observations only; caller detects the explicit limit."""
        try:
            rows = await self._session.scalars(
                select(PortfolioEquityRecord)
                .where(
                    PortfolioEquityRecord.environment == self._environment,
                    PortfolioEquityRecord.sampled_at >= start,
                    PortfolioEquityRecord.sampled_at < end,
                )
                .order_by(PortfolioEquityRecord.sampled_at)
                .limit(limit)
            )
            return [EquityPoint(time=row.sampled_at, equity_usdt=row.equity_usdt) for row in rows]
        except SQLAlchemyError as error:
            await self._session.rollback()
            raise RepositoryError("Failed to read equity observations.") from error

    async def save_equity(self, point: EquityPoint, bucket: datetime) -> None:
        """Keep the first verified observation of a sampling bucket."""
        try:
            await self._session.execute(
                insert(PortfolioEquityRecord)
                .values(
                    environment=self._environment,
                    bucket_at=bucket,
                    sampled_at=point.time,
                    equity_usdt=point.equity_usdt,
                )
                .on_conflict_do_nothing()
            )
            await self._session.commit()
        except SQLAlchemyError as error:
            await self._session.rollback()
            raise RepositoryError("Failed to persist equity observation.") from error

    async def controls(self) -> TradingControlState:
        """Absent state means configured manual commands, with no operator pause."""
        try:
            row = await self._session.get(TradingControlRecord, self._environment)
            return (
                TradingControlState(
                    entries_paused=row.entries_paused,
                    updated_at=row.updated_at,
                )
                if row
                else TradingControlState()
            )
        except SQLAlchemyError as error:
            await self._session.rollback()
            raise RepositoryError("Failed to read trading controls.") from error

    async def set_paused(self, paused: bool, actor: str, now: datetime) -> TradingControlState:
        """Change only the operator's contribution to the effective pause."""
        return await self._change_entry_pause(now, actor=actor, source="operator", paused=paused)

    async def set_autopilot_paused(self, paused: bool, now: datetime) -> None:
        await self._change_entry_pause(now, actor="autopilot", source="autopilot", paused=paused)

    async def hold_position_pause(self, iteration_id: str, now: datetime) -> None:
        await self._change_entry_pause(
            now, actor="autopilot", source="position", paused=True, iteration_id=iteration_id
        )

    async def entry_pause_reason(self) -> str | None:
        try:
            row = await self._session.get(TradingControlRecord, self._environment)
            if row is None or not row.entries_paused:
                return None
            if row.operator_paused:
                return "operator_pause"
            if row.position_pause_iteration_id is not None:
                return "position_supervision"
            return "autopilot_pause" if row.autopilot_paused else "entry_pause"
        except SQLAlchemyError as error:
            await self._session.rollback()
            raise RepositoryError("Failed to read the entry pause reason.") from error

    def _apply_effective_pause(
        self, row: TradingControlRecord, now: datetime, *, actor: str, source: str, paused: bool
    ) -> TradingControlState:
        row.entries_paused = (
            row.operator_paused
            or row.autopilot_paused
            or row.position_pause_iteration_id is not None
        )
        row.updated_at = now
        self._session.add(
            TradingAuditRecord(
                actor=actor,
                action="trading.pause" if paused else "trading.resume",
                payload={
                    "environment": self._environment,
                    "entries_paused": row.entries_paused,
                    "pause_source": source,
                    "source_paused": paused,
                    "position_pause_iteration_id": row.position_pause_iteration_id,
                },
                created_at=now,
            )
        )
        return TradingControlState(entries_paused=row.entries_paused, updated_at=now)

    async def _change_entry_pause(
        self,
        now: datetime,
        *,
        actor: str,
        source: Literal["operator", "autopilot", "position"],
        paused: bool,
        iteration_id: str | None = None,
    ) -> TradingControlState:
        """Serialize with BUY admission/claim and record the effective state atomically."""
        try:
            await TradingJournalRepository(self._session).acquire_entry_lock()
            row = await self._entry_pause_record()
            if source == "operator":
                row.operator_paused = paused
            elif source == "autopilot":
                if row.updated_at is not None and row.autopilot_paused == paused:
                    return TradingControlState(
                        entries_paused=row.entries_paused, updated_at=row.updated_at
                    )
                row.autopilot_paused = paused
            else:
                assert iteration_id is not None
                owner = row.position_pause_iteration_id
                if owner is not None:
                    if owner != iteration_id:
                        raise RepositoryError(
                            "A different iteration already holds the entry pause."
                        )
                    return TradingControlState(
                        entries_paused=row.entries_paused, updated_at=row.updated_at
                    )
                row.position_pause_iteration_id = iteration_id
            state = self._apply_effective_pause(row, now, actor=actor, source=source, paused=paused)
            await self._session.commit()
            return state
        except SQLAlchemyError as error:
            await self._session.rollback()
            raise RepositoryError("Failed to change entry pause.") from error

    async def _entry_pause_record(self) -> TradingControlRecord:
        row = await self._session.get(TradingControlRecord, self._environment)
        if row is None:
            row = TradingControlRecord(
                environment=self._environment,
                entries_paused=False,
                operator_paused=False,
                autopilot_paused=False,
            )
            self._session.add(row)
        elif row.entries_paused and not (
            row.operator_paused or row.autopilot_paused or row.position_pause_iteration_id
        ):
            row.operator_paused = True
        return row

    async def apply_autopilot_pause(self, paused: bool, now: datetime) -> None:
        """Persist the lifecycle gate in the already locked control transaction."""
        row = await self._entry_pause_record()
        if row.updated_at is None or row.autopilot_paused != paused:
            row.autopilot_paused = paused
            self._apply_effective_pause(
                row, now, actor="autopilot", source="autopilot", paused=paused
            )

    async def release_position_pause_on_completion(self, iteration_id: str, now: datetime) -> None:
        """Release only this hold in the already locked completion transaction."""
        row = await self._session.get(TradingControlRecord, self._environment)
        if row is not None and row.position_pause_iteration_id == iteration_id:
            row.position_pause_iteration_id = None
            self._apply_effective_pause(
                row, now, actor="autopilot", source="position", paused=False
            )

    async def cancel_candidates(self, limit: int) -> list[str]:
        """Normal BUY entries only; never protective/exit orders."""
        try:
            return list(
                await self._session.scalars(
                    select(OrderIntentRecord.intent_id)
                    .where(
                        OrderIntentRecord.environment == self._environment,
                        OrderIntentRecord.side == "Buy",
                        OrderIntentRecord.order_filter == "Order",
                        OrderIntentRecord.status.in_(
                            [
                                InternalOrderStatus.PENDING_SUBMISSION.value,
                                InternalOrderStatus.UNKNOWN_SUBMISSION.value,
                                InternalOrderStatus.ACKNOWLEDGED.value,
                                InternalOrderStatus.PARTIALLY_FILLED.value,
                            ]
                        ),
                    )
                    .order_by(OrderIntentRecord.created_at, OrderIntentRecord.intent_id)
                    .limit(limit)
                )
            )
        except SQLAlchemyError as error:
            await self._session.rollback()
            raise RepositoryError("Failed to select entry cancellations.") from error

    async def audit(self, limit: int, offset: int) -> list[dict[str, Any]]:
        """Return only this mode's commands or linked order/risk journal entries."""
        try:
            rows = await self._session.scalars(
                select(TradingAuditRecord)
                .where(
                    TradingAuditRecord.payload["environment"].astext == self._environment,
                )
                .order_by(TradingAuditRecord.created_at.desc(), TradingAuditRecord.id.desc())
                .limit(limit)
                .offset(offset)
            )
            return [
                {
                    "id": row.id,
                    "actor": row.actor,
                    "action": row.action,
                    "created_at": row.created_at,
                    "payload": row.payload,
                }
                for row in rows
            ]
        except SQLAlchemyError as error:
            await self._session.rollback()
            raise RepositoryError("Failed to read operator audit.") from error
