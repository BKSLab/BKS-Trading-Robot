"""Durable DEMO scheduler. A completed LLM run is a proposal, never an order permit."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from time import monotonic_ns
from typing import TYPE_CHECKING, Any, Literal, cast
from uuid import NAMESPACE_URL, uuid4, uuid5

from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.core.autopilot_settings import AutopilotSettings
from src.core.clock import UtcNow, system_utc_now
from src.core.strategy_settings import StrategyResearchSettings
from src.domain.autopilot import (
    SCALP_SYMBOLS,
    TERMINAL_ITERATION_STATUSES,
    AutopilotControl,
    AutopilotIteration,
    AutopilotSymbol,
    autopilot_configuration_hash,
    configured_hour_trade_plan,
    configured_trade_strategies,
    configured_trade_strategy,
    configured_trade_symbols,
    selection_window_deadline,
    selection_window_index,
    selection_window_tradable,
)
from src.domain.llm import LlmSymbol
from src.domain.scalping import ScalpEvaluation, ScalpStrategy
from src.domain.strategies.contracts import LEGACY_STRATEGY_IDS, STRATEGY_IDS, TradingStrategyId
from src.domain.strategies.legacy import project_legacy
from src.exceptions import AppError, DomainValidationError
from src.exceptions.llm import (
    LlmApiRequestError,
    LlmBudgetError,
    LlmInputError,
    LlmUnavailableError,
)
from src.services.demo_strategy_execution import (
    JournaledStrategySignal,
    StrategySignalReader,
    StrategySignalWake,
    strategy_entry_request,
)
from src.services.demo_strategy_selector import DemoStrategyWindowSelector
from src.services.llm import LlmService
from src.services.ports.autopilot import AutopilotConflictError, AutopilotRepositoryFactory
from src.services.ports.autopilot_execution import AutopilotExecution, AutopilotObservation
from src.services.scalping import ScalpSignalProvider, scalp_entry_request

if TYPE_CHECKING:
    from src.services.scalp_selection import ScalpHourSelector

logger = logging.getLogger(__name__)
ReplayWriter = Callable[[str, str, str, bytes, dict[str, Any]], dict[str, Any]]


@dataclass(frozen=True, slots=True)
class _UnavailableWatchSignal:
    reason: str
    observed_setup_id: str | None = None


_WatchEvaluation = ScalpEvaluation | JournaledStrategySignal | _UnavailableWatchSignal
_PLANNED_EXITS = frozenset(
    {
        "pilot_stopped",
        "maximum_hold_time",
        "take_profit",
        "stop_boundary_crossed",
    }
)
_ENTRY_RECONCILIATION_REQUIRED = frozenset(
    {
        "unknown_entry_submission",
        "entry_executions_pending",
        "entry_projection_pending",
    }
)


def _planned_exit_pending(iteration: AutopilotIteration) -> bool:
    """Only an owned, durable exit decision may defer portfolio entries."""
    reason = iteration.metadata.get("exit_reason")
    decided_at = iteration.metadata.get("exit_decided_at")
    if (
        iteration.status != "monitoring"
        or iteration.order_intent_id is None
        or iteration.trade_cycle_id is None
        or not isinstance(reason, str)
        or reason not in _PLANNED_EXITS
        or not isinstance(decided_at, str)
    ):
        return False
    try:
        timestamp = datetime.fromisoformat(decided_at)
    except ValueError:
        return False
    return (
        timestamp.utcoffset() is not None
        and iteration.created_at <= timestamp <= iteration.updated_at
    )


def _fault_origin(error: BaseException) -> str:
    """Record the code location without exception text, locals or provider payloads."""
    frame = error.__traceback__
    if frame is None:
        return "unavailable"
    while frame.tb_next is not None:
        frame = frame.tb_next
    code = frame.tb_frame.f_code
    return f"{frame.tb_frame.f_globals.get('__name__', 'unknown')}.{code.co_name}:{frame.tb_lineno}"


class AutopilotService:
    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        repositories: AutopilotRepositoryFactory,
        execution: AutopilotExecution,
        analysis: LlmService,
        policy: AutopilotSettings,
        *,
        analysis_configuration_hash: str,
        utc_now: UtcNow = system_utc_now,
        signals: ScalpSignalProvider | None = None,
        hour_selector: ScalpHourSelector | DemoStrategyWindowSelector | None = None,
        replay_writer: ReplayWriter | None = None,
        strategy_signals: StrategySignalReader | None = None,
        strategy_policy: StrategyResearchSettings | None = None,
    ) -> None:
        self._sessions, self._repositories = sessions, repositories
        self._execution, self._analysis, self._policy = execution, analysis, policy
        self._now, self._lock = utc_now, asyncio.Lock()
        self._signals = signals
        self._strategy_signals, self._strategy_policy = strategy_signals, strategy_policy
        self._hour_selector = hour_selector
        self._last_schedule_skip: dict[str, tuple[str, datetime, str]] = {}
        self._replay_writer = replay_writer
        self._task: asyncio.Task[None] | None = None
        self._selection_task: asyncio.Task[None] | None = None
        self._signal_wake = asyncio.Event()
        self._wake_symbols: set[AutopilotSymbol] = set()
        self._l2_pairs: set[AutopilotSymbol] = set()
        self.configuration_hash = autopilot_configuration_hash(
            policy.model_dump(mode="json"), analysis_configuration_hash
        )

    @property
    def configured(self) -> bool:
        return self._policy.enabled and self._execution.environment == "demo"

    @property
    def _source_ready(self) -> bool:
        return (
            self._analysis.can_process
            if self._policy.signal_mode == "llm"
            else (
                self._signals is not None
                and (self._policy.selection_mode == "fixed" or self._hour_selector is not None)
                and (
                    not self._policy.all_strategy_demo
                    or (self._strategy_signals is not None and self._strategy_policy is not None)
                )
            )
        )

    @property
    def supervision_active(self) -> bool:
        return self._task is not None and not self._task.done()

    @property
    def selector_ready(self) -> bool | None:
        if not self._policy.all_strategy_demo:
            return None
        return isinstance(
            self._hour_selector, DemoStrategyWindowSelector
        ) and self._hour_selector.ready(self._policy)

    def policy(self) -> dict[str, Any]:
        return self._policy.model_dump(mode="json")

    @staticmethod
    def _entries_disabled(configuration: dict[str, Any]) -> bool:
        return configuration.get("signal_mode") == "scalp_shadow" or (
            configuration.get("selection_mode") == "llm"
            and not configured_trade_symbols(configuration)
        )

    def _entries_allowed(self, control: AutopilotControl) -> bool:
        return (
            control.enabled
            and control.status == "running"
            and not self._entries_disabled(control.configuration)
            and selection_window_tradable(control.configuration, control.started_at, self._now())
        )

    @staticmethod
    def _record_trade_plan(configuration: dict[str, Any], audit: dict[str, Any]) -> None:
        configuration["hour_selection"] = audit
        source, plan = configured_hour_trade_plan(configuration)
        audit["trade_source"] = source
        audit["trade_strategy_mode"] = configuration["hour_strategy_mode"]
        audit["trade_picks"] = [
            {"symbol": symbol, "strategy": strategy} for symbol, strategy in plan.items()
        ]

    async def control(self) -> AutopilotControl | None:
        async with self._sessions() as session:
            return await self._repositories(session, "demo").get_control()

    async def history(self, limit: int = 30, offset: int = 0) -> list[AutopilotIteration]:
        async with self._sessions() as session:
            return await self._repositories(session, "demo").list_iterations(limit, offset)

    async def _control(
        self, current: AutopilotControl, *, sync_entry_pause: bool = False, **changes: Any
    ) -> AutopilotControl:
        updated = current.model_copy(update=changes)
        async with self._sessions() as session:
            return await self._repositories(session, "demo").update_control(
                updated,
                expected_version=current.version,
                pause_entries=not self._entries_allowed(updated) if sync_entry_pause else None,
                now=self._now() if sync_entry_pause else None,
            )

    async def _iteration(self, current: AutopilotIteration, **changes: Any) -> AutopilotIteration:
        async with self._sessions() as session:
            return await self._repositories(session, "demo").update_iteration(
                current.model_copy(update={"updated_at": self._now(), **changes}),
                expected_version=current.version,
                expected_status=current.status,
            )

    def _log_schedule_skip(
        self, run_id: str, symbol: str, at: datetime, interval: int, reason: str
    ) -> None:
        scheduled_at = datetime.fromtimestamp(int(at.timestamp()) // interval * interval, UTC)
        observation = (run_id, scheduled_at, reason)
        if self._last_schedule_skip.get(symbol) == observation:
            return
        self._last_schedule_skip[symbol] = observation
        logger.info(
            "scalp_schedule_skip %s",
            json.dumps(
                {
                    "run_id": run_id,
                    "symbol": symbol,
                    "scheduled_at": scheduled_at.isoformat(),
                    "reason": reason,
                }
            ),
        )

    async def start(self, *, actor: str) -> AutopilotControl:
        """Explicit start grants this bounded DEMO run, not any LIVE capability."""
        if not self.configured or not self._source_ready:
            raise DomainValidationError(
                "DEMO autopilot and its decision source must be configured."
            )
        async with self._lock:
            current = await self.control()
            if current is not None and current.status == "running":
                return current
            if self.selector_ready is False:
                raise DomainValidationError(
                    "The strategy selector needs a fresh eligible pair before startup."
                )
            configuration = self.policy()
            audit = None
            watch_only = self._policy.signal_mode == "scalp_shadow" and self._policy.watch_symbols
            if watch_only:
                if not await self._execution.verify_owner():
                    raise DomainValidationError("A verified DEMO runtime owner is required.")
                await self._execution.pause_entries(True)
            else:
                await self._execution.prepare_start()
            if self._policy.selection_mode == "llm":
                assert self._hour_selector is not None
                selection = await self._hour_selector.select(self._policy)
                audit = selection.model_dump(mode="json")
                self._record_trade_plan(configuration, audit)
                if (
                    self._policy.all_strategy_demo
                    and audit["model_status"] != "success"
                    and not configured_trade_symbols(configuration)
                ):
                    raise DomainValidationError(
                        f"Initial DEMO window selection failed ({audit['model_status']})."
                    )
                if not await self._execution.verify_owner():
                    raise DomainValidationError(
                        "Trading runtime lost ownership during pair selection."
                    )
                if not self._entries_disabled(configuration):
                    await self._execution.prepare_start()
            now = self._now()
            if self._policy.selection_review_seconds:
                assert audit is not None
                audit.update(
                    window_index=0,
                    window_status="resolved",
                    boundary_at=now.isoformat(),
                    activated_at=now.isoformat(),
                )
                configuration["selection_windows"] = [audit]
            control = AutopilotControl(
                enabled=True,
                status="running",
                run_id=str(uuid4()),
                started_at=now,
                next_analysis_at=now,
                max_completed_cycles=self._policy.max_completed_cycles,
                configuration_hash=self.configuration_hash,
                configuration=configuration,
                last_error=None,
            )
            async with self._sessions() as session:
                result = await self._repositories(session, "demo").start(
                    control,
                    expected_version=current.version if current is not None else None,
                    pause_entries=not self._entries_allowed(control),
                    now=self._now(),
                )
            self._wake_after_plan(result)
            logger.info("DEMO autopilot started (run_id=%s, actor=%s)", result.run_id, actor)
            return result

    async def command(
        self, command: Literal["pause", "resume", "stop"], *, actor: str
    ) -> AutopilotControl:
        async with self._lock:
            current = await self.control()
            if current is None or current.run_id is None:
                raise DomainValidationError("Start a DEMO pilot before changing its state.")
            if command == "resume":
                if (
                    not self.configured
                    or not self._source_ready
                    or current.configuration_hash != self.configuration_hash
                ):
                    raise DomainValidationError("Pilot configuration changed; reconcile first.")
                if current.status != "paused":
                    raise DomainValidationError("Only a paused run may resume.")
                if not await self._execution.verify_owner():
                    raise DomainValidationError("Trading runtime is not ready.")
                result = await self._control(
                    current, sync_entry_pause=True, enabled=True, status="running", last_error=None
                )
                self._wake_after_plan(result)
                return result
            await self._execution.pause_entries(True)
            self._l2_pairs.clear()
            logger.info("DEMO autopilot command (command=%s, actor=%s)", command, actor)
            return await self._control(
                current,
                enabled=False,
                status="paused" if command == "pause" else "stopped",
                stopped_at=self._now() if command == "stop" else current.stopped_at,
            )

    def start_worker(self) -> None:
        if self._execution.environment == "demo" and self._task is None:
            self._task = asyncio.create_task(self._run(), name="demo-autopilot")

    def signal_committed(self, symbol: str, strategy: TradingStrategyId) -> bool:
        """Wake only for an L2 pair admitted by the last durable window read."""
        if (
            strategy == "orderbook_imbalance"
            and symbol in SCALP_SYMBOLS
            and symbol in self._l2_pairs
        ):
            self._wake_symbols.add(cast(AutopilotSymbol, symbol))
            self._signal_wake.set()
            return True
        return False

    def _update_l2_pairs(self, control: AutopilotControl) -> set[AutopilotSymbol]:
        previous = self._l2_pairs
        self._l2_pairs = (
            {
                symbol
                for symbol in configured_trade_symbols(control.configuration)
                if configured_trade_strategy(control.configuration, symbol) == "orderbook_imbalance"
            }
            if control.configuration.get("all_strategy_demo") and self._entries_allowed(control)
            else set()
        )
        return self._l2_pairs - previous

    def _wake_after_plan(self, control: AutopilotControl) -> None:
        added = self._update_l2_pairs(control)
        if added:
            self._wake_symbols.update(added)
            self._signal_wake.set()

    async def close(self) -> None:
        if self._task is not None:
            self._task.cancel()
            with suppress(asyncio.CancelledError):
                await self._task
            self._task = None
        if self._selection_task is not None:
            self._selection_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._selection_task
            self._selection_task = None

    async def _review_selection(self, run_id: str, boundary: str, index: int) -> None:
        assert self._hour_selector is not None
        try:
            async with asyncio.timeout(40):
                selection = await self._hour_selector.select(self._policy)
            audit = selection.model_dump(mode="json")
        except Exception as error:
            logger.warning("DEMO selection review failed (error_type=%s)", type(error).__name__)
            audit = {"reason": "model_error", "model_status": "unavailable", "picks": []}
        try:
            async with self._lock:
                control = await self.control()
                if (
                    control is None
                    or control.run_id != run_id
                    or control.started_at is None
                    or control.status not in {"running", "paused"}
                    or control.configuration_hash != self.configuration_hash
                    or not await self._execution.verify_owner()
                ):
                    return
                resolved = await self._resolve_selection_review(control, boundary, audit, index)
                if resolved is not control:
                    self._wake_after_plan(resolved)
        except Exception as error:
            logger.warning(
                "DEMO selection review could not commit (error_type=%s)", type(error).__name__
            )

    async def _resolve_selection_review(
        self, control: AutopilotControl, boundary: str, audit: dict[str, Any], index: int
    ) -> AutopilotControl:
        configuration = dict(control.configuration)
        windows = configuration.get("selection_windows")
        now = self._now()
        if (
            control.started_at is None
            or selection_window_index(control.started_at, now, self._policy.max_run_seconds)
            != index
            or boundary != (control.started_at + timedelta(minutes=30 * index)).isoformat()
            or not isinstance(windows, list)
            or len(windows) != index + 1
            or not isinstance(windows[-1], dict)
            or windows[-1].get("window_status") != "pending"
            or windows[-1].get("window_index") != index
            or windows[-1].get("boundary_at") != boundary
        ):
            return control
        audit.update(
            window_index=index,
            window_status="resolved",
            boundary_at=boundary,
            activated_at=now.isoformat(),
        )
        self._record_trade_plan(configuration, audit)
        configuration["selection_windows"] = [*windows[:-1], audit]
        return await self._control(control, configuration=configuration, sync_entry_pause=True)

    async def _prepare_selection_review(self, control: AutopilotControl) -> AutopilotControl:
        if (
            not self._policy.selection_review_seconds
            or not control.enabled
            or control.status != "running"
            or control.started_at is None
        ):
            return control
        configuration = dict(control.configuration)
        now = self._now()
        if selection_window_tradable(configuration, control.started_at, now):
            return control
        if self._selection_task is not None and not self._selection_task.done():
            return control  # Reservation already closed admission before launching the task.
        await self._execution.pause_entries(True)
        index = selection_window_index(
            control.started_at, self._now(), self._policy.max_run_seconds
        )
        windows = configuration.get("selection_windows")
        if index is None:
            return control  # The run deadline may have elapsed during the pause.
        boundary = (control.started_at + timedelta(minutes=30 * index)).isoformat()
        # A gap or a stale reservation cannot be filled with a later market snapshot.
        if (
            not index
            or not isinstance(windows, list)
            or not windows
            or not isinstance(windows[-1], dict)
            or windows[-1] != configuration.get("hour_selection")
            or windows[-1].get("window_index") != len(windows) - 1
            or not (
                (len(windows) == index and windows[-1].get("window_status") == "resolved")
                or (
                    len(windows) == index + 1
                    and windows[-1].get("window_status") == "pending"
                    and windows[-1].get("boundary_at") == boundary
                )
            )
        ):
            return await self._control(
                control, enabled=False, status="paused", last_error="selection_window_missed"
            )
        if len(windows) == index:
            pending = {
                "window_index": index,
                "window_status": "pending",
                "boundary_at": boundary,
                "reason": "review_pending",
                "model_status": "not_requested",
                "picks": [],
            }
            self._record_trade_plan(configuration, pending)
            configuration["selection_windows"] = [*windows, pending]
            control = await self._control(control, configuration=configuration)
            assert control.run_id is not None
            self._selection_task = asyncio.create_task(
                self._review_selection(control.run_id, boundary, index), name="demo-strategy-review"
            )
            return control
        # A committed reservation may survive a process restart. Never bill it twice.
        return await self._resolve_selection_review(
            control,
            boundary,
            {
                "reason": "review_interrupted",
                "model_status": "unavailable",
                "picks": [],
            },
            index,
        )

    async def _run(self) -> None:
        while True:
            wake_symbols, self._wake_symbols = self._wake_symbols, set()
            self._signal_wake.clear()
            try:
                await self.tick(wake_symbols=wake_symbols)
            except Exception as error:
                logger.warning("DEMO autopilot pass failed (error_type=%s)", type(error).__name__)
                # Unexpected input/runtime faults must not kill position supervision silently.
                try:
                    if await self._execution.verify_owner():
                        await self._execution.pause_entries(True)
                        current = await self.control()
                        if current is not None and current.enabled:
                            await self._control(
                                current,
                                enabled=False,
                                status="paused",
                                last_error=type(error).__name__[:100],
                            )
                except Exception as pause_error:
                    logger.warning(
                        "DEMO autopilot could not pause entries (error_type=%s, error_origin=%s)",
                        type(pause_error).__name__[:100],
                        _fault_origin(pause_error)[:200],
                    )
            with suppress(TimeoutError):
                async with asyncio.timeout(self._policy.poll_seconds):
                    await self._signal_wake.wait()

    async def tick(self, *, wake_symbols: set[AutopilotSymbol] | None = None) -> None:
        """Resume durable work first; pause/stop continues supervision of accepted orders."""
        signal_wakes = (
            dict.fromkeys(wake_symbols, StrategySignalWake(self._now(), monotonic_ns()))
            if wake_symbols
            else None
        )
        if self._execution.environment != "demo" or not await self._execution.verify_owner():
            self._l2_pairs.clear()
            return
        async with self._lock:
            control = await self.control()
            if control is None:
                self._l2_pairs.clear()
                return
            async with self._sessions() as session:
                active = await self._repositories(session, "demo").list_nonterminal_iterations()
            # Policy changes stop admission while old position supervision keeps its frozen policy.
            if control.enabled and (
                not self.configured
                or control.configuration_hash != self.configuration_hash
                or not self._source_ready
            ):
                await self._execution.pause_entries(True)
                control = await self._control(
                    control,
                    enabled=False,
                    status="paused",
                    last_error="configuration_changed"
                    if self._source_ready
                    else "llm_unavailable"
                    if self._policy.signal_mode == "llm"
                    else "decision_source_unavailable",
                )
            frozen_values = dict(control.configuration or self.policy())
            # Older durable runs predate signal_mode. BaseSettings must not reinterpret
            # their missing field from a newly configured process environment.
            frozen_values.setdefault("signal_mode", "llm")
            frozen_values.setdefault("symbols", [])
            frozen_values.setdefault("watch_symbols", [])
            frozen_values.setdefault("selection_mode", "fixed")
            frozen_values.setdefault("rank_fallback_on_abstain", False)
            frozen_values.setdefault("rank_by_recent_signals", False)
            frozen_values.setdefault("hour_strategy_mode", "selected")
            frozen_values.setdefault("selection_review_seconds", 0)
            frozen_values.setdefault("all_strategy_demo", False)
            frozen_values.setdefault("eth_demo_15_enabled", False)
            frozen_values.setdefault("strategy_config_hash", None)
            scalp = frozen_values.get("scalp")
            if isinstance(scalp, dict):
                frozen_values["scalp"] = {"impulse_breakout_bars": 5, **scalp}
            frozen_policy = AutopilotSettings.model_validate(frozen_values)
            hourly_symbols = configured_trade_symbols(frozen_values)
            if (
                frozen_policy.selection_mode == "llm"
                and hourly_symbols
                and not frozen_policy.selection_review_seconds
            ):
                frozen_policy = frozen_policy.model_copy(
                    update={
                        "symbol": hourly_symbols[0],
                        "symbols": hourly_symbols,
                        "max_positions": min(frozen_policy.max_positions, len(hourly_symbols)),
                    }
                )
            expired = bool(
                control.started_at
                and self._now() - control.started_at
                >= timedelta(seconds=frozen_policy.max_run_seconds)
            )
            if expired and control.enabled:
                await self._execution.pause_entries(True)
                control = await self._control(
                    control,
                    enabled=False,
                    status="stopped",
                    stopped_at=self._now(),
                    last_error="pilot_time_limit",
                )
            if frozen_policy.selection_review_seconds:
                control = await self._prepare_selection_review(control)
                hourly_symbols = (
                    configured_trade_symbols(control.configuration)
                    if self._entries_allowed(control)
                    else ()
                )
            pending_exit: bool | None = None
            # Observe every position first. A newly persisted exit decision must hold
            # even an entry that was scheduled or prepared before this tick.
            active.sort(key=lambda iteration: iteration.status != "monitoring")
            for index, iteration in enumerate(active):
                if index:
                    if not await self._execution.verify_owner():
                        return
                    # The prior iteration may have durably paused admission.
                    control = await self.control()
                    if control is None:
                        return
                if iteration.status != "monitoring" and pending_exit is None and control.enabled:
                    async with self._sessions() as session:
                        open_iterations = await self._repositories(
                            session, "demo"
                        ).list_nonterminal_iterations()
                    pending_exit = any(_planned_exit_pending(item) for item in open_iterations)
                try:
                    await self._advance(
                        iteration, control, frozen_policy, hold_new_entries=bool(pending_exit)
                    )
                except AutopilotConflictError:
                    raise
                except Exception as error:
                    if not await self._execution.verify_owner():
                        return
                    if not await self._recover_iteration_fault(iteration, error):
                        return
            control = await self.control()
            if control is None or not control.enabled or control.status != "running":
                self._l2_pairs.clear()
                return
            assert control.started_at is not None and control.run_id is not None
            async with self._sessions() as session:
                repository = self._repositories(session, "demo")
                pending = await repository.list_nonterminal_iterations()
                completed = await repository.count_completed_since(
                    control.started_at, run_id=control.run_id
                )
            if frozen_policy.watch_symbols:
                added = self._update_l2_pairs(control)
                await self._watch_hour(
                    control,
                    frozen_policy,
                    hourly_symbols,
                    pending,
                    completed,
                    wake_symbols=(wake_symbols or set()) | added,
                    signal_wakes=signal_wakes,
                )
                return
            if completed >= control.max_completed_cycles:
                await self._execution.pause_entries(True)
                await self._control(
                    control, enabled=False, status="completed", stopped_at=self._now()
                )
                return
            if any(_planned_exit_pending(iteration) for iteration in pending):
                now = self._now()
                if frozen_policy.signal_mode != "llm" and (
                    control.next_analysis_at is None or control.next_analysis_at <= now
                ):
                    for symbol in frozen_policy.trading_symbols:
                        self._log_schedule_skip(
                            control.run_id,
                            symbol,
                            now,
                            frozen_policy.interval_seconds,
                            "planned_exit_pending",
                        )
                return
            portfolio = len(frozen_policy.trading_symbols) > 1
            if pending and not portfolio:
                if frozen_policy.signal_mode != "llm":
                    self._log_schedule_skip(
                        control.run_id,
                        frozen_policy.symbol,
                        self._now(),
                        frozen_policy.interval_seconds,
                        "position_slot_busy",
                    )
                return
            if control.next_analysis_at and control.next_analysis_at > self._now():
                return
            now = self._now()
            slot = int(now.timestamp()) // frozen_policy.interval_seconds
            control = await self._control(
                control, next_analysis_at=now + timedelta(seconds=frozen_policy.interval_seconds)
            )
            assert control.started_at is not None and control.run_id is not None
            busy = {item.symbol for item in pending}
            capacity = frozen_policy.max_positions - len(pending)
            for symbol in frozen_policy.trading_symbols:
                if symbol in busy or capacity <= 0:
                    if frozen_policy.signal_mode != "llm":
                        self._log_schedule_skip(
                            control.run_id,
                            symbol,
                            now,
                            frozen_policy.interval_seconds,
                            "position_slot_busy",
                        )
                    continue
                if portfolio:
                    async with self._sessions() as session:
                        repository = self._repositories(session, "demo")
                        count = await repository.count_completed_since(
                            control.started_at, run_id=control.run_id, symbol=symbol
                        )
                        last = await repository.last_completed_at(control.run_id, symbol)
                    if count >= frozen_policy.cycles_per_symbol or (
                        last is not None
                        and now - last < timedelta(seconds=frozen_policy.cooldown_seconds)
                    ):
                        self._log_schedule_skip(
                            control.run_id,
                            symbol,
                            now,
                            frozen_policy.interval_seconds,
                            "symbol_cycle_quota"
                            if count >= frozen_policy.cycles_per_symbol
                            else "cooldown",
                        )
                        continue
                iteration = await self._schedule(
                    control.run_id, symbol, slot, frozen_policy.interval_seconds, now
                )
                if frozen_policy.signal_mode != "llm":
                    # Each pair retains its own persisted signal and original deadline.
                    if iteration.status in {"scheduled", "analyzing"}:
                        iteration = await self._signal_iteration(
                            iteration, frozen_policy.for_symbol(iteration.symbol)
                        )
                    if iteration.status in TERMINAL_ITERATION_STATUSES:
                        continue
                    await self._advance(iteration, control, frozen_policy)
                capacity -= 1

    async def _schedule(
        self,
        run_id: str,
        symbol: AutopilotSymbol,
        slot: int,
        interval: int,
        now: datetime,
        *,
        observation_only: bool = False,
        review_window: int | None = None,
        signal: JournaledStrategySignal | None = None,
    ) -> AutopilotIteration:
        key = f"autopilot:v1:{run_id}:{symbol}:{slot}"
        scheduled_at = datetime.fromtimestamp(slot * interval, UTC)
        metadata: dict[str, Any] = {"observation_only": True} if observation_only else {}
        if signal is not None:
            setup = signal.evaluation.setup_id
            key = f"autopilot:l2:{run_id}:{uuid5(NAMESPACE_URL, f'{symbol}:{setup}').hex}"
            scheduled_at = signal.evaluation.evaluated_at
            metadata["expected_strategy_setup"] = setup
            if signal.published_at is not None:
                metadata["strategy_published_at"] = signal.published_at.isoformat()
        if review_window is not None:
            metadata["selection_window_index"] = review_window
        iteration = AutopilotIteration(
            iteration_id=str(uuid5(NAMESPACE_URL, key)),
            idempotency_key=key,
            run_id=run_id,
            symbol=symbol,
            scheduled_at=scheduled_at,
            created_at=now,
            updated_at=now,
            metadata=metadata,
        )
        async with self._sessions() as session:
            iteration, _ = await self._repositories(session, "demo").get_or_create_iteration(
                iteration
            )
        return iteration

    async def _watch_hour(
        self,
        control: AutopilotControl,
        policy: AutopilotSettings,
        selected: tuple[AutopilotSymbol, ...],
        pending: list[AutopilotIteration],
        completed: int,
        *,
        wake_symbols: set[AutopilotSymbol] | None = None,
        signal_wakes: dict[AutopilotSymbol, StrategySignalWake] | None = None,
    ) -> None:
        now = self._now()
        regular_due = control.next_analysis_at is None or control.next_analysis_at <= now
        wakes = (wake_symbols or set()).intersection(self._l2_pairs)
        if not regular_due and not wakes:
            return
        assert self._signals is not None and control.run_id and control.started_at
        review_window = (
            selection_window_index(control.started_at, now, policy.max_run_seconds)
            if policy.selection_review_seconds
            else None
        )
        if regular_due:
            control = await self._control(
                control, next_analysis_at=now + timedelta(seconds=policy.interval_seconds)
            )
        assert control.run_id and control.started_at
        slot = int(now.timestamp()) // policy.interval_seconds
        busy = {iteration.symbol for iteration in pending}
        capacity = policy.max_positions - len(busy)
        if policy.all_strategy_demo:
            capacity = min(capacity, control.max_completed_cycles - completed - len(pending))
        trade_hour = (
            policy.signal_mode == "scalp_demo"
            and selection_window_tradable(control.configuration, control.started_at, now)
            and completed < control.max_completed_cycles
            and not any(_planned_exit_pending(iteration) for iteration in pending)
        )
        if trade_hour and selected and capacity > 0:
            pause_reason = await self._execution.entry_pause_reason()
            if pause_reason is not None:
                for symbol in selected:
                    self._log_schedule_skip(
                        control.run_id, symbol, now, policy.interval_seconds, pause_reason
                    )
                return
        permitted: set[AutopilotSymbol] = set()
        if trade_hour:
            async with self._sessions() as session:
                repository = self._repositories(session, "demo")
                for symbol in selected:
                    if not regular_due and symbol not in wakes:
                        continue
                    if symbol in busy or len(permitted) >= capacity:
                        continue
                    count = completed
                    if completed and len(selected) > 1:
                        count = await repository.count_completed_since(
                            control.started_at, run_id=control.run_id, symbol=symbol
                        )
                    last = (
                        await repository.last_completed_at(control.run_id, symbol)
                        if count and policy.cooldown_seconds
                        else None
                    )
                    quota = max(1, control.max_completed_cycles // len(selected))
                    if count < quota and (
                        last is None or now - last >= timedelta(seconds=policy.cooldown_seconds)
                    ):
                        permitted.add(symbol)

        iterations = []
        for symbol in policy.watch_symbols:
            if policy.all_strategy_demo and symbol not in permitted:
                continue
            signal = None
            if policy.all_strategy_demo and symbol in self._l2_pairs:
                assert self._strategy_signals is not None
                signal = self._strategy_signals(
                    symbol, "orderbook_imbalance", wake=(signal_wakes or {}).get(symbol)
                )
                if signal is None:
                    continue
            iterations.append(
                await self._schedule(
                    control.run_id,
                    symbol,
                    slot,
                    policy.interval_seconds,
                    now,
                    observation_only=symbol not in permitted,
                    review_window=review_window,
                    signal=signal,
                )
            )
        scheduled = [
            iteration for iteration in iterations if iteration.status in {"scheduled", "analyzing"}
        ]
        async for iteration, evaluation in self._watch_evaluations(
            scheduled, policy, control.configuration
        ):
            if not await self._execution.verify_owner():
                return
            current = await self.control()
            if current is None or not current.enabled or current.run_id != control.run_id:
                return
            assert current.started_at is not None
            if self._now() - current.started_at >= timedelta(seconds=policy.max_run_seconds):
                return
            if isinstance(evaluation, BaseException):
                if not isinstance(evaluation, Exception):
                    raise evaluation
                if not await self._recover_iteration_fault(iteration, evaluation):
                    return
                continue
            try:
                iteration = await self._record_watch_signal(
                    iteration,
                    policy.for_symbol(iteration.symbol),
                    control.configuration,
                    evaluation,
                )
                if iteration.status == "submitting":
                    await self._advance(iteration, current, policy)
            except AutopilotConflictError:
                raise
            except Exception as error:
                if not await self._recover_iteration_fault(iteration, error):
                    return

    async def _watch_evaluations(
        self,
        scheduled: Sequence[AutopilotIteration],
        policy: AutopilotSettings,
        configuration: dict[str, Any],
    ) -> AsyncIterator[tuple[AutopilotIteration, _WatchEvaluation | BaseException]]:
        if policy.all_strategy_demo:
            # A committed L2 signal can expire while a legacy pair is still awaiting REST.
            priority = sorted(
                scheduled,
                key=lambda row: configured_trade_strategy(configuration, row.symbol)
                != "orderbook_imbalance",
            )
            for row in priority:
                try:
                    result = await self._evaluate_watch_signal(
                        row, policy.for_symbol(row.symbol), configuration
                    )
                except Exception as error:
                    yield row, error
                else:
                    yield row, result
            return
        evaluations = await asyncio.gather(
            *(
                self._evaluate_watch_signal(row, policy.for_symbol(row.symbol), configuration)
                for row in scheduled
            ),
            return_exceptions=True,
        )
        for row, evaluation in zip(scheduled, evaluations, strict=True):
            yield row, evaluation

    async def _recover_iteration_fault(
        self, iteration: AutopilotIteration, error: Exception
    ) -> bool:
        """Keep potentially accepted orders supervised and pause admission on unsafe faults."""
        async with self._sessions() as session:
            latest = await self._repositories(session, "demo").get_iteration(iteration.iteration_id)
        if latest is None:
            raise AutopilotConflictError("Faulted iteration is missing from storage.")
        iteration = latest
        code = type(error).__name__[:100]
        fault = {"code": code, "origin": _fault_origin(error)[:200]}
        if iteration.error_code != code or iteration.metadata.get("supervision_fault") != fault:
            logger.warning(
                "DEMO iteration failed (iteration_id=%s, phase=%s, error_type=%s, error_origin=%s)",
                iteration.iteration_id,
                iteration.status,
                code,
                fault["origin"],
            )
        metadata = {**iteration.metadata, "supervision_fault": fault}
        protected = iteration.status in {"submitting", "monitoring"}
        unavailable = isinstance(error, LlmUnavailableError | LlmBudgetError)
        unexpected = not isinstance(
            error, AppError | SQLAlchemyError | OSError | LlmApiRequestError | LlmInputError
        )
        recovered = None
        readback_empty = False
        if iteration.status == "submitting" and iteration.order_intent_id is None:
            # A refusal before prepare is terminal only after exact readback proves no intent.
            try:
                recovered = await self._execution.submit_entry(iteration, allow_new=False)
            except AutopilotConflictError:
                raise
            except Exception as recovery_error:
                if not await self._execution.verify_owner():
                    return False
                recovery = {
                    "code": type(recovery_error).__name__[:100],
                    "origin": _fault_origin(recovery_error)[:200],
                }
                if iteration.metadata.get("intent_readback_fault") != recovery:
                    logger.warning(
                        "DEMO intent readback failed "
                        "(iteration_id=%s, error_type=%s, error_origin=%s)",
                        iteration.iteration_id,
                        recovery["code"],
                        recovery["origin"],
                    )
                metadata["intent_readback_fault"] = recovery
            else:
                readback_empty = recovered is None
        if (protected and not readback_empty) or unavailable or unexpected:
            current = await self.control()
            if current is None:
                return False
            pause_reason = (
                error.code if isinstance(error, LlmUnavailableError | LlmBudgetError) else code
            )
            if current.enabled or (
                current.status == "paused" and current.last_error != pause_reason
            ):
                await self._execution.pause_entries(True)
                await self._control(
                    current, enabled=False, status="paused", last_error=pause_reason
                )
        if iteration.status in TERMINAL_ITERATION_STATUSES:
            return True
        if not protected:
            await self._iteration(
                iteration, status="failed", error_code=code, finished_at=self._now()
            )
        elif readback_empty:
            reason = getattr(error, "reason", code)
            await self._iteration(
                iteration,
                status="skipped",
                error_code=reason,
                reason_codes=[reason],
                finished_at=self._now(),
                metadata=metadata,
            )
        elif recovered is not None:
            await self._iteration(
                iteration,
                status="monitoring",
                order_intent_id=recovered.intent_id,
                error_code=code,
                metadata={**metadata, "order_link_id": recovered.order_link_id},
            )
        elif iteration.error_code != code or iteration.metadata != metadata:
            await self._iteration(iteration, error_code=code, metadata=metadata)
        return True

    async def _evaluate_signal(
        self,
        iteration: AutopilotIteration,
        policy: AutopilotSettings,
        configuration: dict[str, Any] | None,
    ) -> ScalpEvaluation:
        if self._signals is None:
            raise DomainValidationError("The market signal source is unavailable.")
        if (
            configuration is not None
            and policy.selection_review_seconds
            and iteration.metadata.get("observation_only") is not True
        ):
            preferred = configured_trade_strategy(configuration, iteration.symbol)
            return await self._signals.evaluate(
                iteration.symbol,
                policy,
                preferred_strategy=cast(ScalpStrategy, preferred)
                if preferred in LEGACY_STRATEGY_IDS
                else None,
            )
        return await self._signals.evaluate(iteration.symbol, policy)

    async def _evaluate_watch_signal(
        self,
        iteration: AutopilotIteration,
        policy: AutopilotSettings,
        configuration: dict[str, Any],
    ) -> _WatchEvaluation:
        if policy.all_strategy_demo:
            strategy = configured_trade_strategy(configuration, iteration.symbol)
            expected = iteration.metadata.get("expected_strategy_setup")
            if expected is not None and strategy != "orderbook_imbalance":
                return _UnavailableWatchSignal("strategy_selection_changed")
            if strategy in STRATEGY_IDS:
                assert self._strategy_signals is not None and strategy is not None
                observed = self._strategy_signals(iteration.symbol, strategy)
                if observed is None:
                    return _UnavailableWatchSignal(
                        "strategy_setup_unavailable" if expected else "strategy_no_ready_signal"
                    )
                if expected is not None and observed.evaluation.setup_id != expected:
                    return _UnavailableWatchSignal(
                        "strategy_setup_replaced", observed.evaluation.setup_id
                    )
                return observed
            if strategy not in LEGACY_STRATEGY_IDS:
                return _UnavailableWatchSignal("strategy_no_ready_signal")
        return await self._evaluate_signal(iteration, policy, configuration)

    async def _record_watch_signal(
        self,
        iteration: AutopilotIteration,
        policy: AutopilotSettings,
        configuration: dict[str, Any],
        evaluation: _WatchEvaluation,
    ) -> AutopilotIteration:
        if isinstance(evaluation, ScalpEvaluation):
            return await self._signal_iteration(
                iteration, policy, configuration=configuration, evaluation=evaluation
            )
        if isinstance(evaluation, _UnavailableWatchSignal):
            metadata = {
                **iteration.metadata,
                "strategy": configured_trade_strategy(configuration, iteration.symbol),
            }
            if evaluation.observed_setup_id is not None:
                metadata["observed_strategy_setup"] = evaluation.observed_setup_id
            return await self._iteration(
                iteration,
                status="skipped",
                action="no_trade",
                reason_codes=[evaluation.reason],
                metadata=metadata,
                finished_at=self._now(),
            )
        assert self._strategy_policy is not None
        raw = evaluation.evaluation
        projected = raw.model_dump(mode="json")
        metadata = {
            **iteration.metadata,
            "source": "scalp_v1",
            "market_source": "bybit_public",
            "signal_mode": policy.signal_mode,
            "signal_id": iteration.iteration_id,
            "strategy": raw.strategy_id,
            "strategy_setup_id": raw.setup_id,
            "strategy_signal_at": evaluation.signal_at.isoformat(),
            "strategy_tick_size": str(evaluation.context.tick_size),
            "strategy_published_at": evaluation.published_at.isoformat()
            if evaluation.published_at is not None
            else None,
            "strategy_journal_committed_at": evaluation.journal_committed_at.isoformat()
            if evaluation.journal_committed_at is not None
            else None,
            "strategy_evaluation": projected,
            "replay": evaluation.replay,
            "observed_at": raw.evaluated_at.isoformat(),
            "protection_mode": "native_sl_app_tp",
        }
        if evaluation.context.exchange_as_of is not None and evaluation.context.book is not None:
            book = evaluation.context.book
            metadata["strategy_book_exchange_as_of"] = evaluation.context.exchange_as_of.isoformat()
            metadata["strategy_book_received_at"] = book.received_at.isoformat()
            if book.exchange_time is not None:
                metadata["strategy_book_exchange_at"] = book.exchange_time.isoformat()
        now = self._now()
        selection = configuration.get("hour_selection", {})
        activated = datetime.fromisoformat(selection["activated_at"])
        reason = None
        if iteration.metadata.get("observation_only") or evaluation.signal_at < activated:
            reason = "strategy_signal_before_selection"
        elif raw.strategy_id != configured_trade_strategy(configuration, iteration.symbol):
            reason = "hour_strategy_not_selected"
        sized = strategy_entry_request(
            iteration.iteration_id,
            evaluation,
            policy,
            self._strategy_policy,
            now,
            window_end=selection_window_deadline(configuration),
        )
        if isinstance(sized, str):
            reason = reason or sized
        if reason is None:
            assert raw.setup_id is not None
            async with self._sessions() as session:
                if await self._repositories(session, "demo").has_strategy_setup(
                    iteration.symbol, raw.strategy_id, raw.setup_id
                ):
                    reason = "signal_already_observed"
        if reason is not None:
            return await self._iteration(
                iteration,
                status="skipped",
                action="no_trade",
                reason_codes=[reason],
                metadata=metadata,
                finished_at=now,
            )
        assert not isinstance(sized, str)
        proposal, request = sized
        assert request.admission_guard is not None
        return await self._iteration(
            iteration,
            status="submitting",
            action="buy",
            decision={
                "action": "buy",
                "strategy": raw.strategy_id,
                "as_of": raw.evaluated_at.isoformat(),
                "valid_until": request.admission_guard.valid_until.isoformat(),
                "proposed_trade": proposal.model_dump(mode="json"),
            },
            metadata=metadata,
            proposal=request.model_dump(mode="json"),
        )

    async def _signal_iteration(
        self,
        iteration: AutopilotIteration,
        policy: AutopilotSettings,
        *,
        configuration: dict[str, Any] | None = None,
        evaluation: ScalpEvaluation | None = None,
    ) -> AutopilotIteration:
        if evaluation is None:
            evaluation = await self._evaluate_signal(iteration, policy, configuration)
        decision_payload = evaluation.model_dump(mode="json")
        metadata = {
            **iteration.metadata,
            "source": "scalp_v1",
            "market_source": "bybit_public",
            "signal_mode": policy.signal_mode,
            "signal_id": iteration.iteration_id,
            "strategy": evaluation.strategy,
            "signal_bar_open_time": evaluation.features.get("signal_bar_open_time"),
            "features": decision_payload["features"],
            "observed_at": evaluation.as_of.isoformat(),
            "protection_mode": "native_sl_app_tp",
        }
        if evaluation.strategy is not None:
            metadata["strategy_evaluation"] = project_legacy(
                evaluation, iteration.symbol, evaluation.strategy
            ).model_dump(mode="json")
        if self._replay_writer is not None:
            inputs = evaluation.replay_inputs
            replay: dict[str, Any] = {"replayable": False, "reason": evaluation.replay_skip_reason}
            if inputs is not None:
                try:
                    async with asyncio.timeout(0.2):
                        replay = await asyncio.to_thread(
                            self._replay_writer,
                            iteration.run_id,
                            iteration.iteration_id,
                            autopilot_configuration_hash(policy.model_dump(mode="json"), ""),
                            inputs,
                            decision_payload,
                        )
                except TimeoutError:
                    replay["reason"] = "capture_timeout"
            metadata["replay"] = replay
        reasons = list(evaluation.reason_codes)
        window_end = None
        if evaluation.action == "buy":
            # At most one accepted observation per candle/strategy, including after restart.
            bar = metadata["signal_bar_open_time"]
            if not isinstance(bar, str) or evaluation.strategy is None:
                raise DomainValidationError("A scalp BUY must identify its closed signal candle.")
            if policy.all_strategy_demo and configuration is not None:
                activated = datetime.fromisoformat(configuration["hour_selection"]["activated_at"])
                if datetime.fromisoformat(bar) + timedelta(minutes=1) < activated:
                    metadata["observation_only"] = True
                    reasons.append("strategy_signal_before_selection")
            if policy.selection_review_seconds and configuration is not None:
                window_end = selection_window_deadline(configuration)
                if self._now() >= window_end:
                    metadata["observation_only"] = True
                    reasons.append("selection_window_expired")
            hourly = configuration is not None and policy.selection_mode == "llm"
            allowed_strategies = (
                configured_trade_strategies(configuration, iteration.symbol)
                if configuration is not None and hourly
                else ()
            )
            if metadata.get("observation_only") is True:
                reasons.append("shadow_signal_observed")
            elif (
                hourly
                and policy.signal_mode != "scalp_shadow"
                and evaluation.strategy not in allowed_strategies
            ):
                metadata["observation_only"] = True
                reasons.append("hour_strategy_not_selected")
            else:
                async with self._sessions() as session:
                    duplicate = await self._repositories(session, "demo").has_scalp_observation(
                        iteration.symbol, evaluation.strategy, bar
                    )
                if duplicate:
                    reasons.append("signal_already_observed")
                if policy.signal_mode == "scalp_shadow":
                    reasons.append("shadow_signal_observed")
        if evaluation.action != "buy" or reasons:
            return await self._iteration(
                iteration,
                status="skipped",
                action=evaluation.action,
                decision=decision_payload,
                metadata=metadata,
                reason_codes=reasons or ["no_scalp_setup"],
                finished_at=self._now(),
            )
        request = scalp_entry_request(
            iteration.iteration_id, evaluation, policy, window_end=window_end
        )
        return await self._iteration(
            iteration,
            status="submitting",
            action="buy",
            decision=decision_payload,
            metadata=metadata,
            proposal=request.model_dump(mode="json"),
        )

    async def _advance(
        self,
        iteration: AutopilotIteration,
        control: AutopilotControl,
        policy: AutopilotSettings,
        *,
        hold_new_entries: bool = False,
    ) -> None:
        policy = policy.for_symbol(iteration.symbol)
        allow_new = control.enabled and control.status == "running"
        if iteration.status in {
            "scheduled",
            "analyzing",
            "awaiting_llm",
            "validating",
        }:
            if not allow_new:
                await self._iteration(
                    iteration,
                    status="skipped",
                    reason_codes=["entries_paused"],
                    finished_at=self._now(),
                )
                return
            if hold_new_entries and iteration.metadata.get("observation_only") is not True:
                return
        if policy.signal_mode != "llm" and iteration.status in {"scheduled", "analyzing"}:
            evaluated = await self._evaluate_watch_signal(iteration, policy, control.configuration)
            iteration = await self._record_watch_signal(
                iteration, policy, control.configuration, evaluated
            )
            if iteration.status != "submitting":
                return
        if iteration.status in {"scheduled", "analyzing"}:
            snapshot_id = iteration.snapshot_id
            if snapshot_id is None:
                snapshot_id = await self._execution.snapshot_id(iteration.symbol, self._now())
                if snapshot_id is None:
                    await self._iteration(
                        iteration,
                        status="skipped",
                        reason_codes=["fresh_context_unavailable"],
                        finished_at=self._now(),
                    )
                    return
                iteration = await self._iteration(
                    iteration, status="analyzing", snapshot_id=snapshot_id
                )
            run, _ = await self._analysis.create(
                snapshot_id,
                cast(LlmSymbol, iteration.symbol),
                idempotency_key=iteration.idempotency_key,
            )
            await self._iteration(iteration, status="awaiting_llm", llm_run_id=run.run_id)
            return
        if iteration.status in {"awaiting_llm", "validating"}:
            assert iteration.llm_run_id is not None
            run = await self._analysis.get(iteration.llm_run_id)
            if run.status in {"queued", "running"}:
                return
            decision = run.decision
            if (
                run.status != "completed"
                or decision is None
                or run.validation is None
                or run.validation.accepted_action != "buy"
            ):
                await self._iteration(
                    iteration,
                    status="skipped",
                    action=decision.action if decision else "no_trade",
                    decision=decision.model_dump(mode="json") if decision else None,
                    reason_codes=(run.validation.reason_codes if run.validation else [])
                    or [run.error_code or "no_eligible_buy"],
                    finished_at=self._now(),
                )
                if run.error_code == "llm_budget_exceeded":
                    await self._execution.pause_entries(True)
                    current = await self.control()
                    if current is not None:
                        await self._control(
                            current, enabled=False, status="paused", last_error=run.error_code
                        )
                return
            request = await self._execution.entry_request(run)
            await self._iteration(
                iteration,
                status="submitting",
                action="buy",
                decision=decision.model_dump(mode="json"),
                proposal=request.model_dump(mode="json"),
                metadata={"source": "real_llm", "protection_mode": "native_sl_app_tp"},
            )
            return
        if iteration.status == "submitting":
            if policy.selection_review_seconds:
                allow_new = (
                    allow_new
                    and self._entries_allowed(control)
                    and control.started_at is not None
                    and iteration.metadata.get("selection_window_index")
                    == selection_window_index(
                        control.started_at, self._now(), policy.max_run_seconds
                    )
                )
            intent = await self._execution.submit_entry(
                iteration, allow_new=allow_new and not hold_new_entries
            )
            if intent is None:
                if allow_new and hold_new_entries:
                    # Preserve the original signal TTL while the exit is supervised.
                    return
                await self._iteration(
                    iteration,
                    status="skipped",
                    reason_codes=["paused_before_admission"],
                    finished_at=self._now(),
                )
                return
            await self._iteration(
                iteration,
                status="monitoring",
                order_intent_id=intent.intent_id,
                error_code=None,
                metadata={**iteration.metadata, "order_link_id": intent.order_link_id},
            )
            return
        if iteration.status == "monitoring":
            observation = await self._execution.observe(
                iteration, policy, stop_requested=control.status == "stopped"
            )
            if _planned_exit_pending(iteration) and (
                observation.status == "skipped"
                or observation.reason in _ENTRY_RECONCILIATION_REQUIRED
                or observation.cycle_id not in {None, iteration.trade_cycle_id}
                or (
                    observation.status == "completed"
                    and (
                        observation.metadata.get("executions_complete") is not True
                        or observation.cycle_id != iteration.trade_cycle_id
                    )
                )
            ):
                observation = AutopilotObservation(
                    "intervention",
                    iteration.trade_cycle_id,
                    "planned_exit_reconciliation_unconfirmed",
                    {"exit_reconciliation_reason": observation.reason},
                )
            changes: dict[str, Any] = {"metadata": {**iteration.metadata, **observation.metadata}}
            if iteration.error_code is not None and observation.status != "intervention":
                changes["error_code"] = None
            if observation.cycle_id:
                changes["trade_cycle_id"] = observation.cycle_id
            if observation.status in {"completed", "skipped"}:
                changes.update(status=observation.status, finished_at=self._now())
                if observation.reason:
                    changes["reason_codes"] = [observation.reason]
            elif observation.status == "intervention":
                reason = observation.reason or "protection_unconfirmed"
                changes["error_code"] = reason[:100]
                await self._execution.pause_entries(True)
                current = await self.control()
                if current is not None and current.status != "stopped":
                    await self._control(
                        current,
                        enabled=False,
                        status="paused",
                        last_error=reason,
                    )
            await self._iteration(iteration, **changes)
            if observation.status == "completed":
                current = await self.control()
                if (
                    current is not None
                    and current.enabled
                    and len(policy.trading_symbols) == 1
                    and not policy.selection_review_seconds
                ):
                    cooldown_at = self._now()
                    await self._control(
                        current,
                        next_analysis_at=cooldown_at + timedelta(seconds=policy.cooldown_seconds),
                    )
                    if policy.signal_mode != "llm" and policy.cooldown_seconds and current.run_id:
                        self._log_schedule_skip(
                            current.run_id,
                            iteration.symbol,
                            cooldown_at,
                            policy.interval_seconds,
                            "cooldown",
                        )
