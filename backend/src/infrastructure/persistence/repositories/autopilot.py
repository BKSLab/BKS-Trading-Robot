"""Short PostgreSQL transactions for idempotent DEMO polling and CAS transitions."""

from collections.abc import Sequence
from datetime import datetime
from typing import Any, NoReturn

from sqlalchemy import func, or_, select
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from src.db.models.autopilot import AutopilotControlRecord, AutopilotIterationRecord
from src.domain.autopilot import (
    TERMINAL_ITERATION_STATUSES,
    AutopilotControl,
    AutopilotEnvironment,
    AutopilotIteration,
    AutopilotIterationStatus,
    AutopilotSymbol,
    is_selection_review_update,
)
from src.domain.common import ensure_utc
from src.domain.scalp_selection_history import (
    MAX_RECENT_SIGNAL_ROWS,
    RECENT_SIGNAL_WINDOW,
    RecentScalpPoll,
    ScalpSignalCoverage,
    summarize_recent_signals,
)
from src.exceptions import RepositoryError
from src.infrastructure.persistence.repositories.operations import OperationsRepository
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from src.services.ports.autopilot import AutopilotConflictError


def _control(row: AutopilotControlRecord) -> AutopilotControl:
    return AutopilotControl.model_validate(
        {name: getattr(row, name) for name in AutopilotControl.model_fields}
    )


def _iteration(row: AutopilotIterationRecord) -> AutopilotIteration:
    return AutopilotIteration.model_validate(
        {
            name: getattr(row, "audit_metadata" if name == "metadata" else name)
            for name in AutopilotIteration.model_fields
        }
    )


def _control_values(control: AutopilotControl) -> dict[str, Any]:
    values = control.model_dump()
    values["configuration"] = control.model_dump(mode="json")["configuration"]
    return values


def _iteration_values(iteration: AutopilotIteration) -> dict[str, Any]:
    values, wire = iteration.model_dump(), iteration.model_dump(mode="json")
    for name in ("decision", "reason_codes", "proposal"):
        values[name] = wire[name]
    values["audit_metadata"] = wire["metadata"]
    del values["metadata"]
    return values


class AutopilotRepository:
    """Environment-scoped storage; terminal history and established links are immutable."""

    def __init__(self, session: AsyncSession, environment: AutopilotEnvironment = "demo") -> None:
        if environment != "demo":
            raise ValueError("autopilot persistence is DEMO only")
        self._session, self._environment = session, environment

    async def _fail(self, error: SQLAlchemyError) -> NoReturn:
        await self._session.rollback()
        if isinstance(error, IntegrityError):
            raise AutopilotConflictError(
                "Autopilot identity or state conflicts with storage."
            ) from error
        raise RepositoryError("Autopilot journal is unavailable.") from error

    async def _conflict(self, message: str) -> NoReturn:
        await self._session.rollback()
        raise AutopilotConflictError(message)

    async def _locked_control(self) -> AutopilotControlRecord | None:
        row: AutopilotControlRecord | None = await self._session.scalar(
            select(AutopilotControlRecord)
            .where(AutopilotControlRecord.environment == self._environment)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        return row

    async def _has_unfinished(self) -> bool:
        return bool(
            await self._session.scalar(
                select(AutopilotIterationRecord.iteration_id)
                .where(
                    AutopilotIterationRecord.environment == self._environment,
                    AutopilotIterationRecord.status.not_in(TERMINAL_ITERATION_STATUSES),
                )
                .limit(1)
            )
        )

    async def get_control(self) -> AutopilotControl | None:
        try:
            row = await self._session.scalar(
                select(AutopilotControlRecord)
                .where(AutopilotControlRecord.environment == self._environment)
                .execution_options(populate_existing=True)
            )
            return _control(row) if row is not None else None
        except SQLAlchemyError as error:
            await self._fail(error)

    async def start(
        self,
        control: AutopilotControl,
        *,
        expected_version: int | None = None,
        pause_entries: bool | None = None,
        now: datetime | None = None,
    ) -> AutopilotControl:
        """Start a new run only after all previous iterations reached a terminal state."""
        control = AutopilotControl.model_validate(control.model_dump())
        if control.environment != self._environment or control.status != "running":
            raise AutopilotConflictError("A new DEMO run must start in running state.")
        if control.stopped_at is not None:
            raise AutopilotConflictError("A new run cannot have stopped_at.")
        try:
            if pause_entries is not None:
                await TradingJournalRepository(self._session).acquire_entry_lock()
            row = await self._locked_control()
            if row is None and expected_version is not None:
                await self._conflict("Autopilot control does not exist at the expected version.")
            if row is not None and row.version != expected_version:
                await self._conflict("Autopilot control version changed.")
            if row is not None and row.run_id == control.run_id:
                await self._conflict("Use update_control to resume the current run.")
            if await self._has_unfinished():
                await self._conflict(
                    "Unfinished autopilot work must be recovered before a new run."
                )
            stored = control.model_copy(update={"version": row.version + 1 if row else 0})
            if row is None:
                self._session.add(AutopilotControlRecord(**_control_values(stored)))
            else:
                for name, value in _control_values(stored).items():
                    setattr(row, name, value)
            if pause_entries is not None:
                assert now is not None
                await OperationsRepository(self._session, self._environment).apply_autopilot_pause(
                    pause_entries, now
                )
            await self._session.commit()
            return stored
        except SQLAlchemyError as error:
            await self._fail(error)

    async def update_control(
        self,
        control: AutopilotControl,
        *,
        expected_version: int,
        pause_entries: bool | None = None,
        now: datetime | None = None,
    ) -> AutopilotControl:
        """Pause/stop preserves active work; a stale request cannot re-enable entries."""
        control = AutopilotControl.model_validate(control.model_dump())
        try:
            if pause_entries is not None:
                await TradingJournalRepository(self._session).acquire_entry_lock()
            row = await self._locked_control()
            if row is None or row.version != expected_version:
                await self._conflict("Autopilot control version changed.")
            previous = _control(row)
            for name in (
                "environment",
                "run_id",
                "started_at",
                "configuration_hash",
                "max_completed_cycles",
            ):
                if getattr(previous, name) != getattr(control, name):
                    await self._conflict(f"Current run field {name} is immutable; start a new run.")
            if previous.configuration != control.configuration and (
                previous.status not in {"running", "paused"}
                or control.status != previous.status
                or not is_selection_review_update(previous.configuration, control.configuration)
            ):
                await self._conflict(
                    "Only the scheduled strategy review may update a current plan."
                )
            if control.status == "running" and previous.status not in {"running", "paused"}:
                await self._conflict("Only a paused current run can be resumed.")
            if control.status == "completed" and await self._has_unfinished():
                await self._conflict("Autopilot cannot complete while iterations need recovery.")
            stored = control.model_copy(update={"version": expected_version + 1})
            for name, value in _control_values(stored).items():
                setattr(row, name, value)
            if pause_entries is not None:
                assert now is not None
                await OperationsRepository(self._session, self._environment).apply_autopilot_pause(
                    pause_entries, now
                )
            await self._session.commit()
            return stored
        except SQLAlchemyError as error:
            await self._fail(error)

    async def get_or_create_iteration(
        self, iteration: AutopilotIteration
    ) -> tuple[AutopilotIteration, bool]:
        """Read a retry before admission; new schedules serialize with pause and stop."""
        iteration = AutopilotIteration.model_validate(iteration.model_dump())
        if iteration.environment != self._environment:
            raise AutopilotConflictError("Autopilot iteration belongs to a different environment.")
        try:
            control = await self._locked_control()
            existing = await self._session.scalar(
                select(AutopilotIterationRecord)
                .where(
                    AutopilotIterationRecord.environment == self._environment,
                    or_(
                        AutopilotIterationRecord.iteration_id == iteration.iteration_id,
                        AutopilotIterationRecord.idempotency_key == iteration.idempotency_key,
                        (
                            (AutopilotIterationRecord.symbol == iteration.symbol)
                            & (AutopilotIterationRecord.scheduled_at == iteration.scheduled_at)
                        ),
                    ),
                )
                .execution_options(populate_existing=True)
            )
            if existing is not None:
                if any(
                    getattr(existing, name) != getattr(iteration, name)
                    for name in ("run_id", "symbol", "scheduled_at")
                ):
                    await self._conflict("Autopilot idempotency key belongs to another schedule.")
                result = _iteration(existing)
                await self._session.commit()
                return result, False
            if (
                control is None
                or not control.enabled
                or control.status != "running"
                or control.run_id != iteration.run_id
            ):
                await self._conflict("Autopilot no longer admits new analysis iterations.")
            if iteration.version != 0 or iteration.status != "scheduled":
                await self._conflict(
                    "A new iteration must begin in scheduled phase at version zero."
                )
            self._session.add(AutopilotIterationRecord(**_iteration_values(iteration)))
            await self._session.commit()
            return iteration, True
        except SQLAlchemyError as error:
            await self._fail(error)

    async def get_iteration(self, iteration_id: str) -> AutopilotIteration | None:
        try:
            row = await self._session.scalar(
                select(AutopilotIterationRecord)
                .where(
                    AutopilotIterationRecord.environment == self._environment,
                    AutopilotIterationRecord.iteration_id == iteration_id,
                )
                .execution_options(populate_existing=True)
            )
            return _iteration(row) if row is not None else None
        except SQLAlchemyError as error:
            await self._fail(error)

    async def update_iteration(
        self,
        iteration: AutopilotIteration,
        *,
        expected_version: int,
        expected_status: AutopilotIterationStatus | None = None,
    ) -> AutopilotIteration:
        """Fence the phase/version and never replace an established downstream identity."""
        iteration = AutopilotIteration.model_validate(iteration.model_dump())
        reconciled_exit = (
            iteration.status == "completed"
            and iteration.trade_cycle_id is not None
            and iteration.metadata.get("executions_complete") is True
        )
        try:
            if reconciled_exit:
                # Admission takes this lock before reading autopilot proof.
                await TradingJournalRepository(self._session).acquire_entry_lock()
            control = await self._locked_control()
            row = await self._session.scalar(
                select(AutopilotIterationRecord)
                .where(
                    AutopilotIterationRecord.iteration_id == iteration.iteration_id,
                    AutopilotIterationRecord.environment == self._environment,
                )
                .with_for_update()
                .execution_options(populate_existing=True)
            )
            if (
                row is None
                or row.version != expected_version
                or (expected_status is not None and row.status != expected_status)
            ):
                await self._conflict("Autopilot iteration phase or version changed.")
            previous = _iteration(row)
            if previous.status in TERMINAL_ITERATION_STATUSES:
                await self._conflict("Terminal autopilot history is immutable.")
            for name in (
                "environment",
                "iteration_id",
                "idempotency_key",
                "run_id",
                "symbol",
                "scheduled_at",
                "created_at",
            ):
                if getattr(previous, name) != getattr(iteration, name):
                    await self._conflict(f"Autopilot iteration identity {name} is immutable.")
            for name in ("snapshot_id", "llm_run_id", "order_intent_id", "trade_cycle_id"):
                old_value = getattr(previous, name)
                if old_value is not None and old_value != getattr(iteration, name):
                    await self._conflict(f"Autopilot link {name} is append-only.")
            if previous.metadata.get("source") == "scalp_v1":
                for name in ("action", "decision", "proposal"):
                    if getattr(previous, name) != getattr(iteration, name):
                        await self._conflict(f"Original scalp signal field {name} is immutable.")
                for name in (
                    "source",
                    "market_source",
                    "signal_mode",
                    "signal_id",
                    "strategy",
                    "signal_bar_open_time",
                    "features",
                    "observed_at",
                    "replay",
                    "strategy_evaluation",
                    "strategy_setup_id",
                    "strategy_signal_at",
                    "strategy_tick_size",
                    "strategy_published_at",
                    "expected_strategy_setup",
                    "selection_window_index",
                ):
                    if previous.metadata.get(name) != iteration.metadata.get(name):
                        await self._conflict(f"Original scalp signal metadata {name} is immutable.")
            if iteration.updated_at < previous.updated_at:
                await self._conflict("Autopilot iteration time cannot move backwards.")
            if iteration.status == "submitting" and (
                control is None
                or not control.enabled
                or control.status != "running"
                or control.run_id != iteration.run_id
            ):
                # An unresolved submission remains under supervision after pause. Permit only
                # diagnostics on the same row, without admitting or changing an order request.
                diagnostics = {
                    key: iteration.metadata[key]
                    for key in ("supervision_fault", "intent_readback_fault")
                    if key in iteration.metadata
                }
                diagnostic_update = previous.model_copy(
                    update={
                        "error_code": iteration.error_code,
                        "updated_at": iteration.updated_at,
                        "metadata": {**previous.metadata, **diagnostics},
                    }
                )
                recording_fault = diagnostics and (
                    iteration.error_code != previous.error_code
                    or iteration.metadata != previous.metadata
                )
                if not recording_fault or iteration != diagnostic_update:
                    await self._conflict("Autopilot no longer admits new entry submissions.")
            stored = iteration.model_copy(update={"version": expected_version + 1})
            for name, value in _iteration_values(stored).items():
                setattr(row, name, value)
            if (
                reconciled_exit
                and previous.status == "monitoring"
                and control is not None
                and control.run_id == stored.run_id
            ):
                await OperationsRepository(
                    self._session, self._environment
                ).release_position_pause_on_completion(stored.iteration_id, stored.updated_at)
            await self._session.commit()
            return stored
        except SQLAlchemyError as error:
            await self._fail(error)

    async def list_iterations(
        self, limit: int = 50, offset: int = 0, *, run_id: str | None = None
    ) -> list[AutopilotIteration]:
        if not 1 <= limit <= 500 or offset < 0:
            raise ValueError("Autopilot history requires limit 1..500 and nonnegative offset.")
        try:
            statement = select(AutopilotIterationRecord).where(
                AutopilotIterationRecord.environment == self._environment
            )
            if run_id is not None:
                statement = statement.where(AutopilotIterationRecord.run_id == run_id)
            rows = await self._session.scalars(
                statement.order_by(
                    AutopilotIterationRecord.created_at.desc(),
                    AutopilotIterationRecord.iteration_id.desc(),
                )
                .limit(limit)
                .offset(offset)
                .execution_options(populate_existing=True)
            )
            return [_iteration(row) for row in rows]
        except SQLAlchemyError as error:
            await self._fail(error)

    async def has_scalp_observation(self, symbol: str, strategy: str, bar: str) -> bool:
        """Persisted deduplication survives restarts and does not depend on a history page."""
        try:
            return bool(
                await self._session.scalar(
                    select(AutopilotIterationRecord.iteration_id)
                    .where(
                        AutopilotIterationRecord.environment == self._environment,
                        AutopilotIterationRecord.symbol == symbol,
                        AutopilotIterationRecord.action == "buy",
                        AutopilotIterationRecord.audit_metadata["source"].astext == "scalp_v1",
                        AutopilotIterationRecord.audit_metadata[
                            "observation_only"
                        ].astext.is_distinct_from("true"),
                        AutopilotIterationRecord.audit_metadata["strategy"].astext == strategy,
                        AutopilotIterationRecord.audit_metadata["signal_bar_open_time"].astext
                        == bar,
                    )
                    .limit(1)
                )
            )
        except SQLAlchemyError as error:
            await self._fail(error)

    async def has_strategy_setup(self, symbol: str, strategy: str, setup_id: str) -> bool:
        """Find a new-strategy setup already converted into a durable submission."""
        try:
            return bool(
                await self._session.scalar(
                    select(AutopilotIterationRecord.iteration_id)
                    .where(
                        AutopilotIterationRecord.environment == self._environment,
                        AutopilotIterationRecord.symbol == symbol,
                        AutopilotIterationRecord.action == "buy",
                        AutopilotIterationRecord.audit_metadata["strategy"].astext == strategy,
                        AutopilotIterationRecord.audit_metadata["strategy_setup_id"].astext
                        == setup_id,
                    )
                    .limit(1)
                )
            )
        except SQLAlchemyError as error:
            await self._fail(error)

    async def recent_scalp_signal_coverage(
        self, symbols: Sequence[AutopilotSymbol], cutoff: datetime
    ) -> tuple[ScalpSignalCoverage, ...]:
        """Read only the fields needed to compare recent DEMO scalp opportunities."""
        cutoff = ensure_utc(cutoff)
        if not symbols:
            return ()
        row = AutopilotIterationRecord
        decision = row.decision
        facts = decision["features"]
        funnel = facts["funnel_v1"]
        statement = (
            select(
                row.symbol,
                row.created_at,
                decision["as_of"].astext.label("observed_at"),
                facts["signal_bar_open_time"].astext.label("bar_open_time"),
                decision["action"].astext.label("raw_action"),
                funnel["data_available"].label("data_available"),
                funnel["cost_geometry"].label("cost_geometry"),
                facts["flow_continuity"].label("flow_continuity"),
                facts["flow_window_covered"].label("flow_window_covered"),
                facts["spread_bps"].astext.label("spread_bps"),
                facts["bid_depth_quote"].astext.label("bid_depth_quote"),
                facts["ask_depth_quote"].astext.label("ask_depth_quote"),
                decision["reason_codes"].label("reason_codes"),
            )
            .where(
                row.environment == self._environment,
                row.symbol.in_(symbols),
                row.audit_metadata["source"].astext == "scalp_v1",
                row.created_at >= cutoff - RECENT_SIGNAL_WINDOW,
                row.created_at < cutoff,
            )
            .limit(MAX_RECENT_SIGNAL_ROWS + 1)
        )
        try:
            records = (await self._session.execute(statement)).mappings().all()
        except SQLAlchemyError as error:
            await self._fail(error)
        if len(records) > MAX_RECENT_SIGNAL_ROWS:
            raise RepositoryError("Scalp history exceeded its bounded observation window.")
        return summarize_recent_signals(
            symbols, (RecentScalpPoll.model_validate(record) for record in records), cutoff
        )

    async def list_nonterminal_iterations(self, limit: int = 100) -> list[AutopilotIteration]:
        if not 1 <= limit <= 500:
            raise ValueError("Autopilot recovery requires limit 1..500.")
        try:
            rows = await self._session.scalars(
                select(AutopilotIterationRecord)
                .where(
                    AutopilotIterationRecord.environment == self._environment,
                    AutopilotIterationRecord.status.not_in(TERMINAL_ITERATION_STATUSES),
                )
                .order_by(
                    AutopilotIterationRecord.scheduled_at, AutopilotIterationRecord.iteration_id
                )
                .limit(limit)
                .execution_options(populate_existing=True)
            )
            return [_iteration(row) for row in rows]
        except SQLAlchemyError as error:
            await self._fail(error)

    async def count_completed_since(
        self, started_at: datetime, *, run_id: str | None = None, symbol: str | None = None
    ) -> int:
        if started_at.tzinfo is None:
            raise ValueError("Autopilot completed count requires an aware start time.")
        try:
            statement = (
                select(func.count())
                .select_from(AutopilotIterationRecord)
                .where(
                    AutopilotIterationRecord.environment == self._environment,
                    AutopilotIterationRecord.status == "completed",
                    AutopilotIterationRecord.created_at >= started_at,
                    AutopilotIterationRecord.trade_cycle_id.is_not(None),
                )
            )
            if run_id is not None:
                statement = statement.where(AutopilotIterationRecord.run_id == run_id)
            if symbol is not None:
                statement = statement.where(AutopilotIterationRecord.symbol == symbol)
            return int(await self._session.scalar(statement) or 0)
        except SQLAlchemyError as error:
            await self._fail(error)

    async def last_completed_at(self, run_id: str, symbol: str) -> datetime | None:
        try:
            return await self._session.scalar(
                select(func.max(AutopilotIterationRecord.finished_at)).where(
                    AutopilotIterationRecord.environment == self._environment,
                    AutopilotIterationRecord.run_id == run_id,
                    AutopilotIterationRecord.symbol == symbol,
                    AutopilotIterationRecord.status == "completed",
                    AutopilotIterationRecord.trade_cycle_id.is_not(None),
                )
            )
        except SQLAlchemyError as error:
            await self._fail(error)
