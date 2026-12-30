"""Compare three shadow plans on the same recorded half-hour DEMO windows.

Run from backend with python -m scripts.compare_demo_scalp_selection JOURNAL
--events EVENTS [--output REPORT]. The local monitor's "events UUID" command
exports the READY timeline. A grouped journal alone cannot reconstruct availability.
"""

import argparse
import json
from bisect import bisect_left
from collections import Counter, defaultdict
from datetime import datetime, timedelta
from decimal import Decimal
from hashlib import sha256
from math import ceil
from pathlib import Path
from typing import Annotated, Any, Literal

from pydantic import BaseModel, Field
from src.domain.autopilot import AutopilotSymbol
from src.domain.common import UtcDatetime
from src.domain.strategies.contracts import TradingStrategyId
from src.schemas.strategies import EvaluationDelivery as Delivery

type Pair = tuple[AutopilotSymbol, TradingStrategyId]
type Positive = Annotated[Decimal, Field(gt=0)]
WINDOW = timedelta(minutes=30)
HORIZONS = (60, 180, 300, 900)
MARK_DELAY = timedelta(seconds=15)


class Ready(BaseModel):
    id: int
    event_key: str = Field(pattern=r"^ready:.+")
    symbol: AutopilotSymbol
    strategy_id: TradingStrategyId
    signal_at: UtcDatetime | None
    evaluated_at: UtcDatetime
    expires_at: UtcDatetime | None
    fee_bps: Annotated[Decimal, Field(ge=0, lt=10000)] | None
    delivery: Delivery | None

    @property
    def pair(self) -> Pair:
        return self.symbol, self.strategy_id

    @property
    def available(self) -> datetime | None:
        d = self.delivery
        if not d or not d.published_at:
            return None
        stamps = [
            self.evaluated_at,
            d.evaluation_finished_at,
            d.journal_committed_at,
            d.published_at,
        ]
        known = [stamp for stamp in stamps if stamp is not None]
        return d.published_at if known == sorted(known) else None


class Mark(BaseModel):
    id: int
    symbol: AutopilotSymbol
    received_at: UtcDatetime
    bid: Positive
    ask: Positive


class Scope(BaseModel):
    run_id: str
    started_at: UtcDatetime
    stopped_at: UtcDatetime


class Events(Scope):
    config_hash: str
    source: Literal["bybit_spot_v1"]
    ready: list[Ready]
    marks: list[Mark]


class Candidate(BaseModel):
    symbol: AutopilotSymbol
    as_of: UtcDatetime
    spread_bps: Positive
    allowed_strategies: tuple[TradingStrategyId, ...]


class Pick(BaseModel):
    symbol: AutopilotSymbol
    strategy: TradingStrategyId


class Window(BaseModel):
    window_index: int = Field(ge=0, le=3)
    window_status: Literal["resolved", "pending"]
    model_status: str
    boundary_at: UtcDatetime
    data_asof: UtcDatetime | None = None
    activated_at: UtcDatetime | None = None
    selected_at: UtcDatetime | None = None
    candidates: list[Candidate] = Field(default_factory=list)
    picks: list[Pick] = Field(max_length=2)
    fallback_picks: list[Pick] = Field(default_factory=list, max_length=2)
    trade_picks: list[Pick] | None = Field(default=None, max_length=2)
    trade_source: Literal["model", "ranking", "none"] = "none"


class Configuration(BaseModel):
    strategy_config_hash: str
    all_strategy_demo: Literal[True]
    selection_review_seconds: Literal[1800]
    max_run_seconds: Literal[3600, 7200]
    watch_symbols: list[AutopilotSymbol]
    selection_windows: list[Window] = Field(max_length=4)


class Control(Scope):
    environment: Literal["demo"]
    configuration: Configuration


class Summary(BaseModel):
    strategy_ready: int | None = None
    strategy_ready_selected_in_window: int | None = None


class AttemptFrame(BaseModel):
    iteration_id: str
    delivery: Delivery | None = None


class DispatchAudit(BaseModel):
    signal_id: str | None = None
    prepared_at: UtcDatetime | None = None
    outbox_claimed_at: UtcDatetime | None = None
    guard_at: UtcDatetime | None = None
    post_started_at: UtcDatetime | None = None


class AdmissionAudit(BaseModel):
    action: str
    payload: DispatchAudit


class Journal(BaseModel):
    run_id: str
    control: Control
    summary: Summary
    entry_signal_frames: list[AttemptFrame] = Field(default_factory=list)
    admission_audit: list[AdmissionAudit] = Field(default_factory=list)


def _validate(control: Control, events: Events) -> None:
    config = control.configuration
    if (
        events.run_id != control.run_id
        or events.config_hash != config.strategy_config_hash
        or events.started_at != control.started_at
        or events.stopped_at != control.stopped_at
        or events.stopped_at <= events.started_at
    ):
        raise ValueError("Timeline and DEMO control scope differ")
    seen = set()
    ids = set()
    for row in events.ready:
        key = (row.pair, row.event_key)
        if key in seen or row.id in ids:
            raise ValueError("Duplicate READY identity")
        seen.add(key)
        ids.add(row.id)
    for records in (events.ready, events.marks):
        for item in records:
            stamp = item.evaluated_at if isinstance(item, Ready) else item.received_at
            if item.symbol not in config.watch_symbols or not (
                control.started_at <= stamp < control.stopped_at
            ):
                raise ValueError("Record outside observation scope")
    if len({m.id for m in events.marks}) != len(events.marks) or any(
        m.ask <= m.bid for m in events.marks
    ):
        raise ValueError("Duplicate or crossed quotes")


def _rank(
    eligible: dict[Pair, Decimal], rows: list[Ready], cutoff: datetime
) -> tuple[str, list[dict[str, Any]]]:
    # No later delivery state, exit price or outcome can influence this ranking.
    fees: dict[Pair, list[Decimal]] = defaultdict(list)
    for row in sorted(rows, key=lambda x: (x.evaluated_at, x.id)):
        if row.pair not in eligible or not cutoff - WINDOW <= row.evaluated_at < cutoff:
            continue
        published = row.available
        if published is None:
            return "unsupported_prior_availability", []
        if published >= cutoff:
            continue
        if not row.signal_at or row.signal_at > row.evaluated_at:
            return "unsupported_prior_signal_time", []
        if row.fee_bps is None:
            return "unsupported_prior_cost", []
        fees[row.pair].append(row.fee_bps)
    ranks = []
    for pair, costs in fees.items():
        # Spread is the observed liquidity proxy. Both legs pay the recorded taker fee.
        spread = eligible[pair]
        cost = spread + 2 * sum(costs, Decimal(0)) / len(costs)
        ranks.append((-len(costs), cost, spread, pair))
    picks = []
    used = set()
    for count, cost, spread, (symbol, strategy) in sorted(ranks):
        if symbol in used:
            continue
        used.add(symbol)
        picks.append(
            dict(
                symbol=symbol,
                strategy=strategy,
                prior_ready=-count,
                spread_bps=str(spread),
                estimated_cost_bps=str(cost),
            )
        )
        if len(picks) == 2:
            break
    return ("selected" if picks else "no_prior_ready"), picks


class Book:
    def __init__(self, marks: list[Mark]) -> None:
        self.rows: dict[str, list[Mark]] = defaultdict(list)
        for mark in sorted(marks, key=lambda x: (x.received_at, x.id)):
            self.rows[mark.symbol].append(mark)

    def first(self, symbol: str, target: datetime) -> Mark | None:
        items = self.rows[symbol]
        index = bisect_left(items, target, key=lambda m: m.received_at)
        if index < len(items) and items[index].received_at <= target + MARK_DELAY:
            return items[index]
        return None


def _percentiles(samples: list[float]) -> dict[str, float | int]:
    samples = sorted(samples)
    return {"samples": len(samples)} | {
        f"p{percentile}": samples[ceil(len(samples) * percentile / 100) - 1]
        for percentile in (50, 95, 99)
    }


def _delivery_latency(rows: list[Ready]) -> dict[str, dict[str, float | int]]:
    result: dict[str, dict[str, float | int]] = {}
    for stage in (
        "commit_to_publish_ms",
        "publish_to_wake_ms",
        "notify_to_wake_ms",
        "wake_to_read_ms",
        "publish_to_read_ms",
        "commit_to_read_ms",
    ):
        samples = [
            value
            for row in rows
            if row.delivery is not None and (value := getattr(row.delivery, stage)) is not None
        ]
        if samples:
            result[stage] = _percentiles(samples)
    return result


def _admission_latency(journal: Journal) -> dict[str, dict[str, float | int]]:
    commits = {
        row.iteration_id: row.delivery.journal_committed_at
        for row in journal.entry_signal_frames
        if row.delivery is not None
    }
    samples: dict[str, list[float]] = defaultdict(list)
    seen = set()
    for row in journal.admission_audit:
        payload = row.payload
        signal = payload.signal_id
        if row.action != "submission.scalp_ioc" or signal is None or signal in seen:
            continue
        seen.add(signal)
        commit = commits.get(signal)
        for stage, start, end in (
            ("commit_to_guard_ms", commit, payload.guard_at),
            ("commit_to_post_ms", commit, payload.post_started_at),
            ("prepared_to_claim_ms", payload.prepared_at, payload.outbox_claimed_at),
        ):
            if start is not None and end is not None and start <= end:
                samples[stage].append((end - start).total_seconds() * 1000)
    return {stage: _percentiles(values) for stage, values in samples.items()}


def _metrics(rows: list[Ready], end: datetime, book: Book) -> dict[str, Any]:
    timing: Counter[str] = Counter()
    returns: dict[int, list[Decimal]] = {h: [] for h in HORIZONS}
    for row in sorted(rows, key=lambda x: (x.evaluated_at, x.id)):
        d = row.delivery
        available = row.available
        if available is None or d is None or row.expires_at is None:
            timing["unverified"] += 1
            continue
        if d.terminal_reason in {"unverified_book_time", "expired_before_publication"}:
            timing[d.terminal_reason] += 1
            continue
        until = min(end, row.expires_at, d.invalidated_at or end)
        if available >= until:
            timing["late_or_invalidated"] += 1
            continue
        if d.read_at is None or not available <= d.read_at < until:
            timing["no_timely_read_evidence"] += 1
            continue
        timing["observed_timely_read"] += 1
        entry = book.first(row.symbol, d.read_at)
        if not entry or entry.received_at >= until or row.fee_bps is None:
            continue
        fee = row.fee_bps / 10000
        for horizon in HORIZONS:
            exit_mark = book.first(row.symbol, entry.received_at + timedelta(seconds=horizon))
            if exit_mark:
                ratio = exit_mark.bid * (1 - fee) / (entry.ask * (1 + fee))
                returns[horizon].append((ratio - 1) * 10000)
    result = {
        "ready": len(rows),
        "ready_by_strategy": dict(Counter(r.strategy_id for r in rows)),
        "event_ids": sorted(r.id for r in rows),
        "timing": dict(timing),
        "forward_marks": {
            str(h): {
                "observations": len(values),
                "missing": len(rows) - len(values),
                "mean_after_fee_bps": str(sum(values, Decimal(0)) / len(values))
                if values
                else None,
                "losses": sum(v < 0 for v in values) if values else None,
            }
            for h, values in returns.items()
        },
    }
    if latency := _delivery_latency(rows):
        result["delivery_latency_ms"] = latency
    return result


def _compare_window(window: Window, events: Events, end: datetime, book: Book) -> dict[str, Any]:
    at = window.activated_at
    cutoff = window.data_asof
    selected = window.selected_at
    report: dict[str, Any] = {"window_index": window.window_index, "end": end.isoformat()}
    if (
        window.window_status != "resolved"
        or (window.model_status != "success" and window.trade_source != "ranking")
        or at is None
        or cutoff is None
        or selected is None
        or not cutoff <= selected <= at < end
        or at < window.boundary_at
        or (window.window_index and cutoff < window.boundary_at)
        or not window.candidates
        or any(c.as_of > cutoff for c in window.candidates)
    ):
        return {**report, "status": "unsupported_selection_timeline"}
    eligible = {
        (c.symbol, s): c.spread_bps for c in window.candidates for s in c.allowed_strategies
    }
    picks = window.trade_picks if window.trade_picks is not None else window.picks
    expected = window.fallback_picks if window.trade_source == "ranking" else window.picks
    admitted = {(p.symbol, p.strategy) for p in picks}
    model = {(p.symbol, p.strategy) for p in window.picks}
    if (
        len({p.symbol for p in picks}) != len(picks)
        or admitted != {(p.symbol, p.strategy) for p in expected}
        or not admitted.issubset(eligible)
        or not model.issubset(eligible)
        or (picks and window.trade_source == "none")
        or len({c.symbol for c in window.candidates}) != len(window.candidates)
    ):
        raise ValueError("Invalid recorded model picks or candidate scope")
    rank_status, ranking = _rank(eligible, events.ready, cutoff)
    rules = {(p["symbol"], p["strategy"]) for p in ranking}
    observed = [r for r in events.ready if window.boundary_at <= r.evaluated_at < end]
    scoped = [
        r
        for r in observed
        if r.pair in eligible and r.signal_at is not None and at <= r.signal_at <= r.evaluated_at
    ]
    return {
        **report,
        "status": "recorded",
        "data_asof": cutoff.isoformat(),
        "activated_at": at.isoformat(),
        "raw_ready": len(observed),
        "outside_candidates": sum(r.pair not in eligible for r in observed),
        "excluded_signal_time": sum(r.pair in eligible for r in observed) - len(scoped),
        "all_eligible": _metrics(scoped, end, book),
        "saved_deepseek": {
            "picks": [p.model_dump() for p in window.picks],
            **_metrics([r for r in scoped if r.pair in model], end, book),
        },
        "admitted": {
            "source": window.trade_source,
            "picks": [p.model_dump() for p in picks],
            **_metrics([r for r in scoped if r.pair in admitted], end, book),
        },
        "deterministic": {
            "status": rank_status,
            "picks": ranking,
            "metrics": None
            if rank_status.startswith("unsupported")
            else _metrics([r for r in scoped if r.pair in rules], end, book),
        },
    }


def compare(journal: Journal, events: Events | None = None) -> dict[str, Any]:
    c = journal.control
    if c.run_id != journal.run_id:
        raise ValueError("Run id mismatch")
    base = {"run_id": journal.run_id, "reported_totals": journal.summary.model_dump()}
    if latency := _admission_latency(journal):
        base["admission_latency_ms"] = latency
    if events is None:
        return {**base, "status": "unsupported_grouped_only", "windows": None}
    _validate(c, events)
    if (
        journal.summary.strategy_ready is not None
        and len(events.ready) != journal.summary.strategy_ready
    ):
        raise ValueError("READY count mismatch")
    book = Book(events.marks)
    windows = []
    for i, window in enumerate(c.configuration.selection_windows):
        if (
            i >= c.configuration.max_run_seconds // int(WINDOW.total_seconds())
            or window.window_index != i
            or window.boundary_at != c.started_at + i * WINDOW
        ):
            raise ValueError("Noncontiguous window history")
        if any(x.symbol not in c.configuration.watch_symbols for x in window.candidates):
            raise ValueError("Candidate outside watch scope")
        end = min(c.stopped_at, window.boundary_at + WINDOW)
        windows.append(_compare_window(window, events, end, book))
    return {
        **base,
        "status": "descriptive_only"
        if not any(r.available for r in events.ready)
        else "event_timeline",
        "ready_rows": len(events.ready),
        "ready_by_strategy": dict(Counter(r.strategy_id for r in events.ready)),
        "missing_publication": sum(r.available is None for r in events.ready),
        "quotes": len(events.marks),
        "windows": windows,
        "method": {
            "scope": "Saved eligible candidates and allowed strategies, activation <= signal "
            "<= evaluation < half-hour end. READY counts are not executions.",
            "ranking": "Previous 30 minutes inside this run, published strictly before data_asof. "
            "Most READY first, then lowest spread plus two mean taker fees, "
            "narrowest spread, symbol and strategy. Two distinct pairs maximum.",
            "timing": "Only recorded reads between publication and expiry, invalidation or window "
            "end. Unselected setups may lack a read by design. No inferred fills.",
            "marks": "First local ask within 15s of timely read while valid. First local bid "
            "within 15s after each horizon in seconds, two taker fees. Quote estimates "
            "exclude slippage, queue, volume, rounding and portfolio constraints.",
        },
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("journal", type=Path)
    parser.add_argument("--events", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    try:
        raw = args.journal.read_bytes()
        evidence = args.events.read_bytes() if args.events else None
        report = compare(
            Journal.model_validate_json(raw),
            Events.model_validate_json(evidence) if evidence is not None else None,
        )
        report["journal_sha256"] = sha256(raw).hexdigest()
        if evidence is not None:
            report["events_sha256"] = sha256(evidence).hexdigest()
        output = json.dumps(report, indent=2, sort_keys=True, allow_nan=False)
        if args.output:
            with args.output.open("x", encoding="utf-8") as file:
                file.write(output + "\n")
        else:
            print(output)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
