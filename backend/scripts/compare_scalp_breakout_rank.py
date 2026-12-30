"""Compare a three-bar impulse and a recent-BUY ranking on one archived DEMO hour."""

import argparse
import json
from collections import Counter, defaultdict
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

from pydantic import TypeAdapter
from scripts.compare_scalp_windows import (
    BidMark,
    BuyObservation,
    BuySignals,
    forward_returns_by_pair,
    fresh_bid,
    replay_observations,
)
from scripts.scalp_funnel import FunnelInput
from src.domain.autopilot import AutopilotSymbol
from src.domain.scalp_funnel import HourSelectionPick
from src.domain.scalp_replay import ScalpReplayInputs
from src.domain.scalp_selection_history import (
    RecentScalpPoll,
    coverage_is_current,
    recent_rank_key,
    summarize_recent_signals,
)
from src.services.scalp_selection import ScalpSelectionCandidate

_SELECTION_WINDOW = timedelta(minutes=30)
_TRADE_PICK_ADAPTER = TypeAdapter(tuple[HourSelectionPick, ...])
_CANDIDATE_ADAPTER = TypeAdapter(tuple[ScalpSelectionCandidate, ...])


@dataclass
class ObservedSignals:
    bars: dict[str, set[str]] = field(default_factory=lambda: defaultdict(set))
    buys: dict[str, BuySignals] = field(default_factory=lambda: defaultdict(dict))
    buy_polls: Counter[str] = field(default_factory=Counter)

    def observe(self, inputs: ScalpReplayInputs, decision: dict[str, Any]) -> None:
        bar = decision["features"].get("signal_bar_open_time")
        if bar is None:
            return
        symbol = inputs.symbol
        self.bars[symbol].add(bar)
        if decision["action"] != "buy":
            return
        self.buy_polls[symbol] += 1
        prior = self.buys[symbol].get(bar)
        if prior is None or inputs.now < prior.at:
            self.buys[symbol][bar] = BuyObservation.from_replay(inputs, decision)

    def report(self, symbols: Sequence[str], marks: dict[str, list[BidMark]]) -> dict[str, Any]:
        pairs = {
            symbol: {
                "observed_pair_minutes": len(self.bars[symbol]),
                "buy_polls": self.buy_polls[symbol],
                "buy_pair_minutes": len(self.buys[symbol]),
                "buy_bar_times": sorted(self.buys[symbol]),
            }
            for symbol in symbols
        }
        return {
            "pairs": pairs,
            "observed_pair_minutes": sum(pair["observed_pair_minutes"] for pair in pairs.values()),
            "buy_polls": sum(pair["buy_polls"] for pair in pairs.values()),
            "buy_pair_minutes": sum(pair["buy_pair_minutes"] for pair in pairs.values()),
            "forward_returns": forward_returns_by_pair(
                [(self.buys[symbol], marks[symbol]) for symbol in symbols]
            ),
        }


def _selection(
    window: FunnelInput,
) -> tuple[
    tuple[AutopilotSymbol, ...], tuple[AutopilotSymbol, ...], tuple[ScalpSelectionCandidate, ...]
]:
    saved = window.run.hour_selection
    if saved is None or saved.selected_at is None or saved.selected_at > window.run.started_at:
        raise ValueError("The archived selection must be dated before the initial observations.")
    audit = saved.model_extra or {}
    if audit.get("rank_method", "movement_to_cost") != "movement_to_cost":
        raise ValueError("The archived baseline ranking must use movement-to-cost.")
    candidates = _CANDIDATE_ADAPTER.validate_python(audit.get("candidates"))
    if {item.symbol for item in candidates} != set(window.run.symbols) or len(candidates) != len(
        window.run.symbols
    ):
        raise ValueError("The hourly candidate snapshot does not match the watched pairs.")
    if any(item.as_of > saved.selected_at for item in candidates):
        raise ValueError("The hourly candidate snapshot contains future inputs.")
    eligible = tuple(item for item in candidates if item.eligible)
    fixed = tuple(
        item.symbol for item in _TRADE_PICK_ADAPTER.validate_python(audit.get("trade_picks"))
    )
    ranked = tuple(item.symbol for item in (saved.ranking or ())[:2])
    eligible_symbols = {item.symbol for item in eligible}
    if not fixed or not ranked or len(set(fixed)) != len(fixed) or len(fixed) > 2:
        raise ValueError("The run must contain the recorded trade picks and baseline ranking.")
    if not set(fixed + ranked).issubset(eligible_symbols):
        raise ValueError("The archived selections include an ineligible pair.")
    return fixed, ranked, eligible


def _rank(
    eligible: tuple[ScalpSelectionCandidate, ...],
    original: tuple[AutopilotSymbol, ...],
    training: list[RecentScalpPoll],
    cutoff: datetime,
) -> tuple[tuple[AutopilotSymbol, ...], dict[str, Any]]:
    coverage = summarize_recent_signals(tuple(item.symbol for item in eligible), training, cutoff)
    by_symbol = {row.symbol: row for row in coverage}
    gate = coverage_is_current(coverage, cutoff)

    def rank_key(item: ScalpSelectionCandidate) -> tuple[int, Decimal, Decimal, Decimal, str]:
        depth = (
            min(item.bid_depth_quote, item.ask_depth_quote)
            if item.bid_depth_quote is not None and item.ask_depth_quote is not None
            else None
        )
        return recent_rank_key(
            symbol=item.symbol,
            raw_buy_minutes=by_symbol[item.symbol].raw_buy_minutes,
            spread_bps=item.spread_bps,
            minimum_depth_quote=depth,
            movement_to_cost=item.movement_to_cost,
        )

    recent = tuple(item.symbol for item in sorted(eligible, key=rank_key)[:2]) if gate else original
    return recent, {
        "eligible_snapshot_pairs": [item.symbol for item in eligible],
        "training_cutoff_utc": cutoff.isoformat(),
        "training_exact_polls": len(training),
        "recent_signal_coverage": [item.model_dump(mode="json") for item in coverage],
        "recent_rank_coverage_passed": gate,
        "rank_method": "recent_raw_buy_minutes" if gate else "movement_to_cost_fallback",
    }


def compare_breakout_rank(archive: Path, window: FunnelInput) -> dict[str, Any]:
    fixed, original_rank, eligible = _selection(window)
    cutoff = window.run.started_at + _SELECTION_WINDOW
    if cutoff >= window.run.ended_at:
        raise ValueError("The run must extend past the 30-minute ranking cutoff.")
    counts: dict[str, Counter[str]] = defaultdict(Counter)
    marks: dict[str, list[BidMark]] = defaultdict(list)
    by_iteration = {row.iteration_id: row for row in window.iterations}
    training: list[RecentScalpPoll] = []
    baseline, three_bar, holdout = (ObservedSignals() for _ in range(3))
    boundary_polls: Counter[str] = Counter()
    for inputs, replay in replay_observations(archive, window, counts):
        symbol, decision = inputs.symbol, replay["baseline"]
        if inputs.scalp.get("impulse_breakout_bars", 5) != 5:
            raise ValueError("The archived numerical policy must use a five-bar impulse.")
        if mark := fresh_bid(inputs):
            marks[symbol].append(mark)
        baseline.observe(inputs, decision)
        candidate = inputs.evaluate(impulse_breakout_bars=3).model_dump(mode="json")
        three_bar.observe(inputs, candidate)
        row = by_iteration[replay["iteration_id"]]
        if (
            inputs.now < cutoff
            and window.run.started_at <= row.created_at < cutoff
            and (poll := RecentScalpPoll.from_iteration(row)) is not None
        ):
            training.append(poll)
        if inputs.now >= cutoff:
            close = decision["features"].get("signal_bar_closed_at")
            if close is not None and datetime.fromisoformat(close) >= cutoff:
                holdout.observe(inputs, decision)
            elif close is not None:
                boundary_polls[symbol] += 1

    for series in marks.values():
        series.sort(key=lambda mark: mark.at)

    alternative_rank, ranking_audit = _rank(eligible, original_rank, training, cutoff)
    return {
        "run_id": window.run.run_id,
        "started_at": window.run.started_at.isoformat(),
        "ended_at": window.run.ended_at.isoformat(),
        "coverage": {symbol: dict(counts[symbol]) for symbol in window.run.symbols},
        "breakout_comparison": {
            "fixed_traded_pairs": fixed,
            "fixed": {"5": baseline.report(fixed, marks), "3": three_bar.report(fixed, marks)},
            "all_watched": {
                "5": baseline.report(window.run.symbols, marks),
                "3": three_bar.report(window.run.symbols, marks),
            },
        },
        "ranking_holdout": {
            **ranking_audit,
            "observation_start_utc": cutoff.isoformat(),
            "observation_end_utc": window.run.ended_at.isoformat(),
            "overlapping_candle_polls_excluded": dict(boundary_polls),
            "breakout_bars": 5,
            "movement_to_cost": {
                "selected_pairs": original_rank,
                **holdout.report(original_rank, marks),
            },
            "recent_raw_buy": {
                "selected_pairs": alternative_rank,
                **holdout.report(alternative_rank, marks),
            },
        },
        "method": (
            "Both scalp strategies are available to each pair. The breakout comparison replays "
            "the original five-bar policy and changes only the impulse breakout to three bars. "
            "Rankings retain the same pre-hour eligible universe and the five-bar policy, "
            "use only exact first-half decisions, and compare the second half after dropping "
            "candles which closed before the cutoff. Modeled net is calculated independently "
            "at 60/180/300/900 seconds from the first BUY per pair and bar. It uses the "
            "slippage-adjusted entry, tick-adjusted future bid, exit slippage, and both "
            "commissions. A fresh mark up to 15 seconds after the horizon is required. "
            "The report does not model IOC execution, SL/TP, cooldown or concurrent positions."
        ),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("iterations", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not args.archive.is_file():
        parser.error("The replay archive is missing.")
    try:
        window = FunnelInput.model_validate_json(args.iterations.read_text(encoding="utf-8-sig"))
        result = compare_breakout_rank(args.archive, window)
        with args.output.open("x", encoding="utf-8") as output:
            json.dump(result, output, indent=2, allow_nan=False)
            output.write("\n")
    except (OSError, ValueError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
