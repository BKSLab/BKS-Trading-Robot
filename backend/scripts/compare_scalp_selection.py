"""Compare four hourly pair selections using the same read-only replay observations."""

import argparse
import json
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

from scripts.compare_scalp_windows import (
    BidMark,
    BuyObservation,
    BuySignals,
    forward_returns_by_pair,
    fresh_bid,
    replay_observations,
)
from scripts.scalp_funnel import FunnelInput
from src.domain.autopilot import SCALP_SYMBOLS, AutopilotSymbol, HourStrategy
from src.domain.scalp_funnel import FunnelRun

PairRules = dict[AutopilotSymbol, HourStrategy | None]
_FIXED_PAIRS: tuple[AutopilotSymbol, ...] = ("BTCUSDT", "ETHUSDT")


def _policies(run: FunnelRun) -> dict[str, tuple[str, PairRules | None]]:
    policies: dict[str, tuple[str, PairRules | None]] = {
        "fixed_btc_eth": (
            "available" if set(_FIXED_PAIRS).issubset(run.symbols) else "partial_scope",
            dict.fromkeys(_FIXED_PAIRS),
        ),
        "all_six": (
            "available" if set(SCALP_SYMBOLS).issubset(run.symbols) else "partial_scope",
            dict.fromkeys(SCALP_SYMBOLS),
        ),
    }
    selection = run.hour_selection
    if selection is None:
        return {**policies, "auto_top2": ("unavailable", None), "deepseek": ("unavailable", None)}
    if selection.selected_at is not None and selection.selected_at > run.started_at:
        late = ("selection_after_window_start", None)
        return {**policies, "auto_top2": late, "deepseek": late}

    both_strategies = selection.trade_strategy_mode == "both"
    if selection.ranking is None:
        policies["auto_top2"] = ("unavailable", None)
    else:
        ranked: PairRules = {
            item.symbol: None if both_strategies else item.strategy
            for item in selection.ranking[:2]
        }
        policies["auto_top2"] = ("available" if ranked else "no_eligible_pairs", ranked)

    if selection.model_status != "success" or selection.picks is None:
        status = (
            selection.model_status if selection.model_status != "success" else "invalid_response"
        )
        policies["deepseek"] = (status or "unavailable", None)
    else:
        picks: PairRules = {
            item.symbol: None if both_strategies else item.strategy for item in selection.picks
        }
        policies["deepseek"] = ("available" if picks else "abstained", picks)
    return policies


def compare_selection(archive: Path, window: FunnelInput) -> dict[str, Any]:
    counts: dict[str, Counter[str]] = defaultdict(Counter)
    bars: dict[str, set[str]] = defaultdict(set)
    marks: dict[str, list[BidMark]] = defaultdict(list)
    signals: dict[tuple[str, HourStrategy | None], BuySignals] = defaultdict(dict)
    for inputs, replay in replay_observations(archive, window, counts):
        symbol = inputs.symbol
        continuity = inputs.flow_continuity
        flow_state = "unknown" if continuity is None else str(continuity).lower()
        counts[symbol][f"flow_continuity_{flow_state}"] += 1
        if mark := fresh_bid(inputs):
            marks[symbol].append(mark)
        bar = replay["signal_bar_open_time"]
        if bar is None:
            counts[symbol]["exact_without_signal_bar"] += 1
            continue
        bars[symbol].add(bar)
        decision = replay["baseline"]
        if decision["action"] != "buy":
            continue
        observation = BuyObservation.from_replay(inputs, decision)
        for strategy in (None, decision["strategy"]):
            by_bar = signals[symbol, strategy]
            if bar not in by_bar or observation.at < by_bar[bar].at:
                by_bar[bar] = observation

    for series in marks.values():
        series.sort(key=lambda mark: mark.at)

    comparisons: dict[str, Any] = {}
    for name, (status, rules) in _policies(window.run).items():
        if rules is None:
            comparisons[name] = {"status": status, "result": None}
            continue
        by_pair = {}
        observations = []
        for symbol, strategy in rules.items():
            observed = signals[symbol, strategy]
            observations.append((observed, marks[symbol]))
            by_pair[symbol] = {
                "strategy": strategy,
                "observed_pair_minutes": len(bars[symbol]),
                "buy_pair_minutes": len(observed),
                "buy_bar_times": sorted(observed),
            }
        comparisons[name] = {
            "status": status,
            "result": {
                "pairs": by_pair,
                "observed_pair_minutes": sum(
                    row["observed_pair_minutes"] for row in by_pair.values()
                ),
                "buy_pair_minutes": sum(row["buy_pair_minutes"] for row in by_pair.values()),
                "forward_returns": forward_returns_by_pair(observations),
            },
        }

    selection = window.run.hour_selection
    selection_timing = None
    if selection is not None and selection.selected_at is not None:
        selection_timing = selection.selected_at <= window.run.started_at
    return {
        "run": window.run.model_dump(mode="json"),
        "selection_recorded_before_observations": selection_timing,
        "shared_archive": {
            "observed_pair_minutes": sum(map(len, bars.values())),
            "pairs": {
                symbol: {
                    "polls": dict(counts[symbol]),
                    "exact_pair_minutes": len(bars[symbol]),
                    "fresh_bid_marks": len(marks[symbol]),
                    "raw_buy_pair_minutes": len(signals[symbol, None]),
                }
                for symbol in window.run.symbols
            },
        },
        "comparisons": comparisons,
        "method": (
            "Every policy filters the same archived evaluator polls by pair and raw strategy. "
            "The first eligible BUY per pair and signal bar is counted, including observations "
            "without submission. Independent scenarios enter at the slippage-adjusted, "
            "tick-rounded entry price from the proposal and use the first fresh bid for the "
            "same pair within 15 seconds after the horizon, with exit slippage, tick rounding "
            "and taker commissions on both sides. Retained base is marked at the modeled exit. "
            "The report does not simulate executions, position occupancy, cooldown or SL/TP."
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
        report = compare_selection(args.archive, window)
        with args.output.open("x", encoding="utf-8") as output:
            json.dump(report, output, indent=2, allow_nan=False)
            output.write("\n")
    except (OSError, ValueError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
