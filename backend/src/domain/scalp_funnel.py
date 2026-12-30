"""Read-only funnel over persisted scalp decisions, with explicit evidence coverage."""

from collections import Counter, defaultdict
from collections.abc import Sequence
from datetime import datetime, timedelta
from decimal import Decimal
from itertools import combinations
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from src.domain.autopilot import AutopilotIteration, AutopilotSymbol, HourStrategy, HourStrategyMode
from src.domain.common import UtcDatetime, ensure_utc
from src.domain.risk.risk_manager import RiskRejectionReason

_STAGES = (
    "data_available",
    "candle_setup",
    "flow_book",
    "cost_geometry",
    "admission",
    "intent",
    "buy_fill",
    "trading_exit",
)
_RISK_REASONS = frozenset(RiskRejectionReason)
_PRE_RISK_SKIPS = frozenset(
    {
        "hour_strategy_not_selected",
        "paused_before_admission",
        "shadow_signal_observed",
        "signal_already_observed",
    }
)
_DATA_UNAVAILABLE = frozenset(
    {
        "market_unavailable",
        "scalp_exchange_clock_unavailable",
        "scalp_candle_latest_missing",
        "scalp_facts_timeout",
        "scalp_history_unavailable",
        "scalp_fee_unavailable",
        "scalp_fee_scope_invalid",
        "scalp_instrument_unavailable",
    }
)


class HourSelectionPick(BaseModel):
    model_config = ConfigDict(extra="allow")

    symbol: AutopilotSymbol
    strategy: HourStrategy


class HourSelection(BaseModel):
    """Selectors captured before the hour, with optional provenance fields."""

    model_config = ConfigDict(extra="allow")

    picks: tuple[HourSelectionPick, ...] | None = Field(default=None, max_length=2)
    ranking: tuple[HourSelectionPick, ...] | None = Field(default=None, max_length=6)
    trade_strategy_mode: HourStrategyMode = "selected"
    selected_at: UtcDatetime | None = None
    model_status: (
        Literal[
            "not_requested",
            "success",
            "unavailable",
            "provider_error",
            "invalid_response",
            "budget_blocked",
        ]
        | None
    ) = None


class FunnelRun(BaseModel):
    """The actual entry-observation window of one frozen run."""

    model_config = ConfigDict(extra="forbid")

    run_id: str
    signal_mode: Literal["scalp_demo", "scalp_shadow"]
    symbols: tuple[AutopilotSymbol, ...] = Field(min_length=1, max_length=6)
    configuration_hash: str | None = None
    started_at: UtcDatetime
    ended_at: UtcDatetime
    hour_selection: HourSelection | None = None
    selection_windows: tuple[HourSelection, ...] = Field(default=(), max_length=2)

    @model_validator(mode="after")
    def check_window(self) -> "FunnelRun":
        if self.ended_at <= self.started_at or len(set(self.symbols)) != len(self.symbols):
            raise ValueError("A funnel requires a positive window and unique symbols.")
        records = (*self.selection_windows, self.hour_selection)
        for record in records:
            if record is None:
                continue
            for selection in (record.picks, record.ranking):
                symbols = [item.symbol for item in selection or ()]
                if len(set(symbols)) != len(symbols) or not set(symbols).issubset(self.symbols):
                    raise ValueError("An hourly selection requires unique watched symbols.")
        return self


class EntryEvidence(BaseModel):
    """Safe projection of IOC trace/readback, independent from iteration status."""

    run_id: str
    iteration_id: str
    intent_id: str | None = None
    exchange_id: str | None = None
    time_in_force: str | None = None
    status: str | None = None
    buy_filled: Decimal | None = Field(default=None, ge=0, allow_inf_nan=False)
    risk_reason: str | None = None


class ScheduleSkip(BaseModel):
    """An observed scheduling refusal, with no implied candle or market poll."""

    run_id: str
    symbol: AutopilotSymbol
    scheduled_at: UtcDatetime
    reason: Literal["position_slot_busy", "cooldown", "symbol_cycle_quota", "planned_exit_pending"]


def _timestamp(value: object) -> datetime | None:
    if isinstance(value, datetime):
        return ensure_utc(value)
    if isinstance(value, str):
        return ensure_utc(datetime.fromisoformat(value))
    return None


def _dict(value: object) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _boolean(value: object) -> bool | None:
    return value if isinstance(value, bool) else None


def _row(
    iteration: AutopilotIteration, evidence: EntryEvidence | None, *, shadow: bool
) -> tuple[dict[str, Any], set[str], bool]:
    decision = iteration.decision or {}
    features = _dict(decision.get("features"))
    diagnostics = _dict(features.get("funnel_v1"))
    reasons = set(iteration.reason_codes)
    reasons.update(value for value in decision.get("reason_codes", []) if isinstance(value, str))
    if evidence and evidence.risk_reason:
        reasons.add(evidence.risk_reason)
    terminal_no_fill = "entry_terminal_without_fills" in reasons
    status = (evidence.status or "").replace("_", "").lower() if evidence else ""
    no_fill_ioc = bool(
        evidence
        and evidence.exchange_id
        and evidence.time_in_force == "IOC"
        and evidence.buy_filled == 0
        and status
        in {"canceled", "cancelled", "partiallyfilledcanceled", "partiallyfilledcancelled"}
    )
    bar = _timestamp(features.get("signal_bar_open_time"))
    observed_at = _timestamp(decision.get("as_of"))
    data = _boolean(diagnostics.get("data_available"))
    setup = _boolean(diagnostics.get("candle_setup"))
    if data is None and _DATA_UNAVAILABLE & reasons:
        data = False
    if not diagnostics and bar is not None:
        # Legacy decisions contain setup outcomes, but cannot supply predicate-level detail.
        data = not bool({"scalp_candle_stale", "scalp_signal_expired"} & reasons)
        impulse, rebound = features.get("impulse"), features.get("rebound")
        if isinstance(impulse, bool) and isinstance(rebound, bool):
            setup = impulse or rebound
    intent: bool | None
    if iteration.order_intent_id or (evidence and evidence.intent_id):
        intent = True
    else:
        intent = False if iteration.finished_at is not None else None
    # Durable prepare admission can pass before a separate transport guard rejects the POST.
    observation_only = iteration.metadata.get("observation_only") is True and intent is not True
    admission = None if observation_only else intent
    risk_check = None
    if reasons & _RISK_REASONS or (evidence and evidence.risk_reason):
        risk_check = "risk_rejected"
    elif intent is True:
        risk_check = "intent_recorded"
    elif decision.get("action", iteration.action) == "buy":
        not_evaluated = shadow or observation_only or bool(reasons & _PRE_RISK_SKIPS)
        risk_check = "not_evaluated" if not_evaluated else "unknown"
    buy_fill = (
        True
        if iteration.trade_cycle_id is not None
        or (evidence and evidence.buy_filled is not None and evidence.buy_filled > 0)
        else False
        if terminal_no_fill or no_fill_ioc or (intent is False and not observation_only)
        else None
    )
    trading_exit = (
        iteration.status == "completed" if iteration.finished_at and not observation_only else None
    )
    stages = {
        "data_available": data,
        "candle_setup": setup,
        "flow_book": _boolean(diagnostics.get("flow_book")),
        "cost_geometry": _boolean(diagnostics.get("cost_geometry")),
        "admission": admission,
        "intent": intent,
        "buy_fill": buy_fill,
        "trading_exit": trading_exit,
    }
    return (
        {
            "iteration_id": iteration.iteration_id,
            "observed_at": observed_at,
            "bar": bar,
            "stages": stages,
            "predicates": _dict(features.get("candle_predicates")),
            "observation_only": observation_only,
            "risk_check": risk_check,
        },
        reasons,
        no_fill_ioc,
    )


def _stage_report(polls: list[dict[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    eligible = polls
    for stage in _STAGES:
        passes = [poll for poll in eligible if poll["stages"][stage] is True]
        unknown = sum(poll["stages"][stage] is None for poll in eligible)
        result[stage] = {
            "passed": bool(passes) if not unknown or passes else None,
            "eligible_polls": len(eligible),
            "unknown_polls": unknown,
        }
        eligible = passes
    return result


def build_funnel(
    run: FunnelRun,
    iterations: Sequence[AutopilotIteration],
    entry_evidence: Sequence[EntryEvidence] = (),
    scheduler_skips: Sequence[ScheduleSkip] | None = None,
) -> dict[str, Any]:
    """Group by recorded signal bar. Only a single poll can pass consecutive stages."""
    evidence_by_id = {row.iteration_id: row for row in entry_evidence}
    if len(evidence_by_id) != len(entry_evidence):
        raise ValueError("Duplicate iteration in order evidence.")
    seen_ids: set[str] = set()
    grouped: dict[tuple[str, datetime], list[dict[str, Any]]] = defaultdict(list)
    by_symbol: dict[str, Counter[str]] = {symbol: Counter() for symbol in run.symbols}
    reason_counts: dict[str, Counter[str]] = {symbol: Counter() for symbol in run.symbols}
    pair_counts: dict[str, Counter[tuple[str, str]]] = {symbol: Counter() for symbol in run.symbols}
    bar_reasons: dict[tuple[str, datetime], set[str]] = defaultdict(set)
    for iteration in iterations:
        if (
            iteration.run_id != run.run_id
            or iteration.symbol not in by_symbol
            or iteration.metadata.get("signal_mode", run.signal_mode) != run.signal_mode
            or iteration.metadata.get("source", "scalp_v1") != "scalp_v1"
            or iteration.llm_run_id is not None
        ):
            raise ValueError("An iteration is outside the funnel run or symbol scope.")
        if iteration.iteration_id in seen_ids:
            raise ValueError("Duplicate iteration in funnel input.")
        seen_ids.add(iteration.iteration_id)
        evidence = evidence_by_id.get(iteration.iteration_id)
        if evidence and (
            evidence.run_id != run.run_id
            or (evidence.intent_id and iteration.order_intent_id not in {None, evidence.intent_id})
        ):
            raise ValueError("Order evidence does not match the iteration identity.")
        poll, reasons, no_fill_ioc = _row(
            iteration, evidence, shadow=run.signal_mode == "scalp_shadow"
        )
        symbol = iteration.symbol
        by_symbol[symbol].update(["polls"])
        if poll["observation_only"]:
            by_symbol[symbol]["observation_only_polls"] += 1
        reason_counts[symbol].update(reasons)
        pair_counts[symbol].update(combinations(sorted(reasons), 2))
        if poll["stages"]["intent"]:
            by_symbol[symbol]["intents"] += 1
        if poll["stages"]["buy_fill"]:
            by_symbol[symbol]["buy_filled_intents"] += 1
        if poll["stages"]["trading_exit"]:
            by_symbol[symbol]["trading_exits"] += 1
        if no_fill_ioc:
            by_symbol[symbol]["confirmed_no_fill_ioc"] += 1
        if "entry_terminal_without_fills" in reasons:
            by_symbol[symbol]["terminal_without_fills"] += 1
        if reasons & _RISK_REASONS or (evidence and evidence.risk_reason):
            by_symbol[symbol]["risk_rejections"] += 1
        bar, observed = poll["bar"], poll["observed_at"]
        if bar is None or observed is None or not run.started_at <= observed < run.ended_at:
            by_symbol[symbol]["unassigned_polls"] += 1
            continue
        if bar.second or bar.microsecond or bar + timedelta(minutes=1) > observed:
            raise ValueError("A signal bar must identify a closed UTC minute.")
        grouped[symbol, bar].append(poll)
        bar_reasons[symbol, bar].update(reasons)
    if evidence_by_id.keys() - seen_ids:
        raise ValueError("Order evidence references an unknown iteration.")
    bars = []
    summary = {}
    for symbol in run.symbols:
        symbol_bars = []
        for (pair, bar), polls in sorted(grouped.items()):
            if pair != symbol:
                continue
            polls.sort(key=lambda poll: (poll["observed_at"], poll["iteration_id"]))
            first = polls[0]
            eligible = [
                poll
                for poll in polls
                if all(
                    poll["stages"][stage] is True
                    for stage in ("data_available", "candle_setup", "flow_book")
                )
            ]
            close = bar + timedelta(minutes=1)
            row = {
                "symbol": symbol,
                "signal_bar_open_time": bar.isoformat(),
                "partial_minute": run.started_at > close
                or run.ended_at < close + timedelta(minutes=1),
                "polls": len(polls),
                "observation": {
                    "iteration_id": first["iteration_id"],
                    "observed_at": first["observed_at"].isoformat(),
                    "candle_setup": first["stages"]["candle_setup"],
                },
                "flow_book_first_at": eligible[0]["observed_at"].isoformat() if eligible else None,
                "flow_book_last_at": eligible[-1]["observed_at"].isoformat() if eligible else None,
                "flow_book_pass_regardless_of_setup": any(
                    all(poll["stages"][stage] is True for stage in ("data_available", "flow_book"))
                    for poll in polls
                ),
                "risk_check_polls": dict(
                    Counter(poll["risk_check"] for poll in polls if poll["risk_check"] is not None)
                ),
                "stages": _stage_report(polls),
                "candle_predicates": {
                    key: {
                        "passed_polls": sum(p["predicates"].get(key) is True for p in polls),
                        "failed_polls": sum(p["predicates"].get(key) is False for p in polls),
                        "unknown_polls": sum(p["predicates"].get(key) is None for p in polls),
                    }
                    for key in sorted({key for p in polls for key in p["predicates"]})
                }
                or None,
                "reason_codes": sorted(bar_reasons[pair, bar]),
            }
            symbol_bars.append(row)
        counts = by_symbol[symbol]
        summary[symbol] = {
            key: counts[key]
            for key in (
                "polls",
                "observation_only_polls",
                "unassigned_polls",
                "intents",
                "buy_filled_intents",
                "trading_exits",
                "confirmed_no_fill_ioc",
                "terminal_without_fills",
                "risk_rejections",
            )
        } | {
            "unique_bars": len(symbol_bars),
            "bars_with_flow_book_pass": sum(
                bar["flow_book_first_at"] is not None for bar in symbol_bars
            ),
            "bars_with_flow_book_pass_regardless_of_setup": sum(
                bar["flow_book_pass_regardless_of_setup"] for bar in symbol_bars
            ),
            "bars_by_risk_check": dict(
                Counter(outcome for bar in symbol_bars for outcome in bar["risk_check_polls"])
            ),
            "stages": {
                stage: {
                    "passed_bars": sum(
                        bar["stages"][stage]["passed"] is True for bar in symbol_bars
                    ),
                    "known_eligible_bars": sum(
                        bar["stages"][stage]["eligible_polls"] > 0
                        and bar["stages"][stage]["passed"] is not None
                        for bar in symbol_bars
                    ),
                    "unknown_bars": sum(
                        bar["stages"][stage]["passed"] is None for bar in symbol_bars
                    ),
                }
                for stage in _STAGES
            },
            "poll_reason_counts": dict(sorted(reason_counts[symbol].items())),
            "poll_reason_overlaps": [
                {"reasons": pair, "polls": count}
                for pair, count in sorted(pair_counts[symbol].items())
            ],
        }
        bars.extend(symbol_bars)
    schedule: dict[str, Any] | None = None
    if scheduler_skips is not None:
        skip_counts: dict[str, Counter[str]] = {symbol: Counter() for symbol in run.symbols}
        for skip in set(
            (row.run_id, row.symbol, row.scheduled_at, row.reason) for row in scheduler_skips
        ):
            run_id, symbol, _, reason = skip
            if run_id != run.run_id or symbol not in skip_counts:
                raise ValueError("Scheduler evidence is outside the funnel scope.")
            skip_counts[symbol][reason] += 1
        schedule = {symbol: dict(counter) for symbol, counter in skip_counts.items()}
    return {
        "schema_version": 1,
        "coverage": "iteration_rows",
        "run": run.model_dump(mode="json"),
        "observation_seconds": (run.ended_at - run.started_at).total_seconds(),
        "symbols": summary,
        "bars": bars,
        "scheduler_skips": schedule,
    }


def archived_funnel(summary: dict[str, Any]) -> dict[str, Any]:
    """Expose counts already present in an archived summary without inventing rows."""
    if summary.get("schema_version") != 1 or summary.get("environment") != "demo":
        raise ValueError("Only archived DEMO trading summaries version 1 are supported.")
    times = summary["times"]
    policy = summary["frozen_policy"]
    run = FunnelRun(
        run_id=summary["run_id"],
        signal_mode=policy["signal_mode"],
        symbols=policy.get("symbols") or (policy["symbol"],),
        configuration_hash=summary["historical_final_control"]["configuration_hash"],
        started_at=times["started_at_utc"],
        ended_at=times.get("stopped_at_utc") or times["pause_logged_at_utc"],
    )
    counts = summary["counts_by_symbol"]
    if set(counts) != set(run.symbols):
        raise ValueError("The archived counts do not match the run symbols.")
    symbols = {}
    for symbol in run.symbols:
        row = counts[symbol]
        impulse, rebound = row.get("impulse_bars"), row.get("rebound_bars")
        setup = (impulse or rebound) if impulse == 0 or rebound == 0 else None
        symbols[symbol] = {
            "polls": row["checks"],
            "unique_bars": row.get("unique_signal_bars"),
            "candle_setup_bars": setup,
            "impulse_bars": impulse,
            "rebound_bars": rebound,
            "candle_predicates": None,
            "intents": row["entry_intents"],
            "trading_exits": row["completed_cycles"],
            "poll_reason_counts": row.get("reason_counts"),
            "poll_reason_overlaps": None,
        }
    if sum(row["polls"] for row in symbols.values()) != summary["total_iterations"]:
        raise ValueError("Archived iteration counts do not reconcile.")
    return {
        "schema_version": 1,
        "coverage": "archived_aggregates",
        "run": run.model_dump(mode="json"),
        "observation_seconds": (run.ended_at - run.started_at).total_seconds(),
        "total_polls": summary["total_iterations"],
        "total_unique_bars": (
            sum(row["unique_bars"] or 0 for row in symbols.values())
            if all(row["unique_bars"] is not None for row in symbols.values())
            else None
        ),
        "total_candle_setup_bars": (
            sum(row["candle_setup_bars"] or 0 for row in symbols.values())
            if all(row["candle_setup_bars"] is not None for row in symbols.values())
            else None
        ),
        "total_intents": sum(row["intents"] for row in symbols.values()),
        "executed_entry_fills": summary.get("executed_entry_fills"),
        "symbols": symbols,
        "bars": None,
        "scheduler_skips": None,
    }
