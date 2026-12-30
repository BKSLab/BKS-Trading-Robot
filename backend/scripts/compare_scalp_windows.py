"""Compare archived scalp signals and estimate forward bid movement after costs."""

import argparse
import json
import sqlite3
import zlib
from bisect import bisect_left
from collections import Counter, defaultdict
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import ROUND_FLOOR, Decimal
from pathlib import Path
from typing import Any

from scripts.replay_scalp_decision import replay_capture
from scripts.scalp_funnel import FunnelInput
from src.domain.market.models import Instrument
from src.domain.scalp_replay import ScalpReplayInputs
from src.infrastructure.persistence.scalp_replay import load_capture

_HORIZONS = (60, 180, 300, 900)
_MARK_DELAY = timedelta(seconds=15)


@dataclass(frozen=True)
class BidMark:
    at: datetime
    bid: Decimal


@dataclass(frozen=True)
class BuyObservation:
    at: datetime
    best_ask: Decimal
    instrument: Instrument
    exit_slippage_bps: Decimal
    taker_fee: Decimal
    sellable_quantity: Decimal
    dust_quantity: Decimal
    entry_cost_quote: Decimal

    @classmethod
    def from_replay(cls, inputs: ScalpReplayInputs, decision: dict[str, Any]) -> "BuyObservation":
        features = decision["features"]
        return cls(
            at=inputs.now,
            best_ask=Decimal(features["best_ask"]),
            instrument=inputs.instrument,
            exit_slippage_bps=Decimal(inputs.scalp["exit_slippage_bps"]),
            taker_fee=inputs.taker_fee,
            sellable_quantity=Decimal(features["sellable_base_quantity"]),
            dust_quantity=Decimal(features["retained_dust_base"]),
            entry_cost_quote=Decimal(features["entry_cost_quote"]),
        )


BuySignals = dict[str, BuyObservation]


def fresh_bid(inputs: ScalpReplayInputs) -> BidMark | None:
    book = inputs.book
    best_bid = book.best_bid
    age = timedelta(seconds=int(inputs.scalp["max_book_age_seconds"]))
    if (
        book.symbol != inputs.symbol
        or best_bid is None
        or not best_bid.price.is_finite()
        or best_bid.price <= 0
        or book.exchange_time is None
        or not timedelta(0) <= inputs.now - book.exchange_time <= age
        or not timedelta(0) <= inputs.now - book.received_at <= age
    ):
        return None
    return BidMark(inputs.now, best_bid.price)


def _net_at_bid(signal: BuyObservation, bid: Decimal) -> Decimal | None:
    slip = signal.exit_slippage_bps / 10_000
    tick = signal.instrument.tick_size
    exit_price = (bid * (1 - slip) / tick).to_integral_value(rounding=ROUND_FLOOR) * tick
    quantity = signal.sellable_quantity
    if (
        quantity < signal.instrument.min_order_qty
        or quantity * exit_price < signal.instrument.min_order_amt
    ):
        return None
    cash = quantity * exit_price * (1 - signal.taker_fee)
    dust = signal.dust_quantity * exit_price
    return cash + dust - signal.entry_cost_quote


def forward_returns_by_pair(
    observations: Sequence[tuple[BuySignals, list[BidMark]]],
) -> dict[str, Any]:
    books = [(signals, marks, [mark.at for mark in marks]) for signals, marks in observations]
    signal_count = sum(len(signals) for signals, _, _ in books)
    results: dict[str, Any] = {}
    for horizon in _HORIZONS:
        gross_moves: list[Decimal] = []
        profits: list[Decimal] = []
        for signals, marks, times in books:
            for signal in signals.values():
                target = signal.at + timedelta(seconds=horizon)
                position = bisect_left(times, target)
                if position == len(marks) or marks[position].at - target > _MARK_DELAY:
                    continue
                bid = marks[position].bid
                gross_moves.append((bid / signal.best_ask - 1) * 10_000)
                modeled = _net_at_bid(signal, bid)
                if modeled is not None:
                    profits.append(modeled)
        results[str(horizon)] = {
            "available": len(profits),
            "unavailable": signal_count - len(profits),
            "gross_observations": len(gross_moves),
            "mean_gross_bps": str(sum(gross_moves) / len(gross_moves)) if gross_moves else None,
            "positive_after_costs": sum(value > 0 for value in profits),
            "mean_net_usdt": str(sum(profits) / len(profits)) if profits else None,
            "sum_independent_net_usdt": str(sum(profits)) if profits else None,
        }
    return results


def _forward_returns(signals: BuySignals, marks: list[BidMark]) -> dict[str, Any]:
    return forward_returns_by_pair(((signals, marks),))


def replay_observations(
    archive: Path,
    window: FunnelInput,
    counts: dict[str, Counter[str]],
    alternative: Decimal | None = None,
) -> Iterator[tuple[ScalpReplayInputs, dict[str, Any]]]:
    seen = set()
    for row in sorted(window.iterations, key=lambda item: (item.created_at, item.iteration_id)):
        if row.run_id != window.run.run_id or row.symbol not in window.run.symbols:
            raise ValueError("An iteration belongs to a different run or pair.")
        if row.iteration_id in seen:
            raise ValueError("Duplicate iteration in comparison input.")
        seen.add(row.iteration_id)
        count = counts[row.symbol]
        count["iterations"] += 1
        if row.metadata.get("observation_only") is True:
            count["observation_only_polls"] += 1
        link = row.metadata.get("replay")
        if not isinstance(link, dict) or link.get("replayable") is not True:
            count["capture_unavailable"] += 1
            continue
        if link.get("archive") != archive.name:
            raise ValueError("The archive name differs from the persisted capture reference.")
        try:
            record = load_capture(archive, link["sha256"])
            if record is None:
                count["missing_capture"] += 1
                continue
            if (record["run_id"], record["iteration_id"]) != (row.run_id, row.iteration_id):
                raise ValueError("Capture identity differs from the persisted iteration.")
            if record["expected"] != row.decision:
                count["decision_mismatch"] += 1
                continue
            evaluated = replay_capture(record, alternative)
            if evaluated["status"] != "exact_match":
                count[evaluated["status"]] += 1
                continue
            inputs = ScalpReplayInputs.model_validate(record["inputs"])
            if inputs.symbol != row.symbol:
                raise ValueError("Capture symbol differs from the persisted iteration.")
        except (ArithmeticError, KeyError, TypeError, ValueError, sqlite3.Error, zlib.error):
            count["invalid_capture"] += 1
            continue
        if not window.run.started_at <= inputs.now < window.run.ended_at:
            count["outside_window"] += 1
            continue
        count["exact_match"] += 1
        yield inputs, evaluated


def compare_window(archive: Path, window: FunnelInput, alternative: Decimal) -> dict[str, Any]:
    counts: dict[str, Counter[str]] = defaultdict(Counter)
    marks: dict[str, list[BidMark]] = defaultdict(list)
    signals: dict[tuple[str, str], BuySignals] = defaultdict(dict)
    for inputs, evaluated in replay_observations(archive, window, counts, alternative):
        if Decimal(inputs.scalp["impulse_volume_multiple"]) != Decimal("1.50"):
            raise ValueError("This comparison requires the frozen 1.50 baseline volume multiple.")
        mark = fresh_bid(inputs)
        if mark is not None:
            marks[inputs.symbol].append(mark)
        bar = evaluated["signal_bar_open_time"]
        if bar is None:
            continue
        for name, decision in (
            ("baseline", evaluated["baseline"]),
            ("alternative", evaluated["counterfactual"]["decision"]),
        ):
            if decision["action"] == "buy":
                signals[inputs.symbol, name].setdefault(
                    bar, BuyObservation.from_replay(inputs, decision)
                )

    pairs = {}
    for symbol in window.run.symbols:
        bids = sorted(marks[symbol], key=lambda mark: mark.at)
        baseline = signals[symbol, "baseline"]
        candidate = signals[symbol, "alternative"]
        added = {bar: signal for bar, signal in candidate.items() if bar not in baseline}
        pairs[symbol] = {
            "coverage": dict(counts[symbol]),
            "fresh_bids": len(bids),
            "baseline_buy_bars": len(baseline),
            "alternative_buy_bars": len(candidate),
            "added_buy_bar_times": sorted(added),
            "baseline_forward_returns": _forward_returns(baseline, bids),
            "alternative_forward_returns": _forward_returns(candidate, bids),
            "added_forward_returns": _forward_returns(added, bids),
        }
    return {
        "run": window.run.model_dump(mode="json"),
        "impulse_volume_multiple": {"baseline": "1.50", "alternative": str(alternative)},
        "pairs": pairs,
        "method": (
            "First BUY per minute bar. Gross move from entry best ask to future best bid. "
            "Full entry hypothetically filled at IOC limit. "
            "First fresh bid within 15 seconds after each horizon, tick rounding, "
            "both fees, and configured exit slippage. "
            "No simulation of execution, SL/TP, or cooldown."
        ),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("iterations", type=Path)
    parser.add_argument("--alternative", type=Decimal, default=Decimal("1.20"))
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not args.alternative.is_finite() or not 1 <= args.alternative < Decimal("1.50"):
        parser.error("The alternative volume multiple must be in [1, 1.50).")
    if not args.archive.is_file():
        parser.error("The replay archive is missing.")
    try:
        window = FunnelInput.model_validate_json(args.iterations.read_text(encoding="utf-8-sig"))
        report = compare_window(args.archive, window, args.alternative)
        with args.output.open("x", encoding="utf-8") as output:
            json.dump(report, output, indent=2, allow_nan=False)
            output.write("\n")
    except (OSError, ValueError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
