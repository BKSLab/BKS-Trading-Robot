"""Compare archived strategy reviews without invoking a model or the exchange."""

import argparse
import asyncio
import json
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

from scripts.compare_scalp_windows import (
    BuyObservation,
    _net_at_bid,
    fresh_bid,
    replay_observations,
)
from scripts.scalp_funnel import FunnelInput
from src.core.autopilot_settings import AutopilotSettings
from src.core.scalping_settings import ScalpSettings
from src.domain.autopilot import AutopilotSymbol, HourStrategy
from src.domain.market.models import OrderBook
from src.domain.scalp_funnel import HourSelection
from src.domain.scalp_replay import ScalpReplayInputs
from src.domain.scalp_selection_history import RecentScalpPoll, summarize_recent_signals
from src.domain.scalping import ScalpEvaluation
from src.domain.trading.models import FeeRate
from src.services.scalp_selection import ScalpHourSelector
from src.services.scalping import ScalpMarketObservation

Rules = dict[AutopilotSymbol, HourStrategy]
Window = tuple[Rules | None, datetime | None]
_HORIZONS = (60, 180, 300)
_EARLY = timedelta(seconds=30)
_MAX_MARK_DELAY = timedelta(seconds=15)


@dataclass(frozen=True)
class Setup:
    symbol: AutopilotSymbol
    strategies: tuple[HourStrategy, ...]
    bar: str
    buy: BuyObservation
    limit: Decimal
    qty: Decimal
    expires: datetime


@dataclass(frozen=True)
class Outcome:
    early: bool
    entry_status: str
    entry_delay_seconds: float | None = None
    exits: tuple[tuple[int, datetime, Decimal], ...] = ()
    best_net_180: Decimal | None = None


def _recorded(
    selection: HourSelection | None, key: str, end: datetime
) -> tuple[Rules | None, datetime | None]:
    if selection is None:
        return None, None
    value = (selection.model_extra or {}).get("activated_at")
    timestamp = datetime.fromisoformat(value) if isinstance(value, str) else selection.selected_at
    if timestamp is None or timestamp.tzinfo is None or timestamp >= end:
        return None, None
    if key == "picks" and selection.model_status != "success":
        return None, timestamp
    picks = selection.picks if key == "picks" else selection.ranking
    return (
        {pick.symbol: pick.strategy for pick in picks[:2]} if picks is not None else None
    ), timestamp


async def _rank_middle(
    window: FunnelInput,
    midpoint: datetime,
    inputs: dict[AutopilotSymbol, ScalpReplayInputs],
) -> tuple[Rules | None, str | None]:
    if set(inputs) != set(window.run.symbols):
        return None, None
    if any(midpoint - row.now > _MAX_MARK_DELAY for row in inputs.values()):
        return None, None
    sample = next(iter(inputs.values()))
    policy = AutopilotSettings(
        _env_file=None,
        signal_mode="scalp_shadow",
        selection_mode="llm",
        watch_symbols=window.run.symbols,
        interval_seconds=5,
        poll_seconds=0.5,
        max_hold_seconds=180,
        entry_timeout_seconds=10,
        max_price_deviation_percent="0.05",
        target_notional=sample.notional,
        rank_by_recent_signals=True,
        scalp=ScalpSettings.model_validate(sample.scalp),
    )

    class Observations:
        async def observe_market(
            self, symbol: AutopilotSymbol, _policy: AutopilotSettings
        ) -> ScalpMarketObservation | ScalpEvaluation:
            row = inputs[symbol]
            return ScalpMarketObservation(
                candles=tuple(row.candles),
                book=row.book,
                trades=row.trades,
                instrument=row.instrument,
                fee=FeeRate(
                    symbol=symbol,
                    environment="demo",
                    maker_fee_rate=row.maker_fee,
                    taker_fee_rate=row.taker_fee,
                ),
                as_of=row.now,
                history_cutoff=row.verified_history_cutoff,
                flow_continuity=row.flow_continuity,
            )

    async def recent(symbols, cutoff):
        polls = (RecentScalpPoll.from_iteration(row) for row in window.iterations)
        return summarize_recent_signals(
            symbols, (poll for poll in polls if poll is not None), cutoff
        )

    selection = await ScalpHourSelector(
        Observations(),
        None,
        recent_signals=recent,
        utc_now=lambda: midpoint,
    ).select(policy)
    return {pick.symbol: pick.strategy for pick in selection.ranking}, selection.rank_method


def _half(
    rules: Rules | None,
    activation: datetime | None,
    start: datetime,
    end: datetime,
    setups: list[Setup],
    books: dict[AutopilotSymbol, list[tuple[datetime, OrderBook]]],
    times: dict[AutopilotSymbol, list[datetime]],
    seen: set[tuple[str, str]],
    *,
    all_pairs: bool = False,
) -> tuple[dict[str, Any], list[Outcome]]:
    if rules is None or activation is None:
        return {"status": "unavailable"}, []
    excluded: dict[tuple[str, str], str] = {}
    outcomes = []
    for setup in setups:
        key = (setup.symbol, setup.bar)
        at = setup.buy.at
        if key in seen or not start <= at < end:
            continue
        if at < activation:
            excluded[key] = "before_activation"
            continue
        if not all_pairs:
            strategy = rules.get(setup.symbol)
            if strategy is None or strategy not in setup.strategies:
                excluded[key] = "pair_not_selected" if strategy is None else "strategy_not_selected"
                continue
        excluded.pop(key, None)
        seen.add(key)
        series, clock = books.get(setup.symbol, []), times.get(setup.symbol, [])
        outcomes.append(_outcome(setup, series, clock, end))
    return {
        "status": "available",
        "rules": rules if not all_pairs else None,
        "activated_at": activation.isoformat(),
        "selection_exclusions": dict(Counter(excluded.values())),
        **_summarize(outcomes),
    }, outcomes


def _sell_mark(setup: Setup, book: OrderBook) -> Decimal | None:
    bid = book.best_bid
    if bid is None or bid.qty < setup.buy.sellable_quantity:
        return None
    return _net_at_bid(setup.buy, bid.price)


def _outcome(
    setup: Setup,
    series: list[tuple[datetime, OrderBook]],
    times: list[datetime],
    entry_cutoff: datetime,
) -> Outcome:
    at = setup.buy.at
    close = datetime.fromisoformat(setup.bar) + timedelta(minutes=1)
    early = at - close <= _EARLY
    entry = bisect_right(times, at)
    if entry == len(series) or times[entry] >= min(setup.expires, entry_cutoff):
        return Outcome(early, "no_entry_snapshot")
    entry_at, book = series[entry]
    if sum(level.qty for level in book.asks if level.price <= setup.limit) < setup.qty:
        return Outcome(early, "insufficient_ask_at_first_snapshot")

    exits = []
    for seconds in _HORIZONS:
        target = entry_at + timedelta(seconds=seconds)
        index = bisect_left(times, target)
        if index == len(series) or times[index] - target > _MAX_MARK_DELAY:
            continue
        exit_at, exit_book = series[index]
        value = _sell_mark(setup, exit_book)
        if value is not None:
            exits.append((seconds, exit_at, value))
    target = entry_at + timedelta(seconds=180)
    end = bisect_right(times, target)
    best_net = None
    covering_mark = bisect_left(times, target)
    if covering_mark < len(times) and times[covering_mark] - target <= _MAX_MARK_DELAY:
        path = (_sell_mark(setup, book) for _, book in series[entry + 1 : end])
        best_net = max((value for value in path if value is not None), default=None)
    delay = (entry_at - at).total_seconds()
    return Outcome(early, "potential_full_entry", delay, tuple(exits), best_net)


def _settlements(outcomes: list[Outcome], seconds: int) -> list[tuple[datetime, Decimal]]:
    return [(at, net) for row in outcomes for hold, at, net in row.exits if hold == seconds]


def _metrics(outcomes: list[Outcome]) -> dict[str, Any]:
    counts = Counter(row.entry_status for row in outcomes)
    entries = counts["potential_full_entry"]
    paired = [row for row in outcomes if len(row.exits) == len(_HORIZONS)]
    horizons = {}
    for seconds in _HORIZONS:
        marks = _settlements(outcomes, seconds)
        horizons[str(seconds)] = {
            "no_exit_mark": entries - len(marks),
            **_economics(marks),
            "paired": _economics(_settlements(paired, seconds)),
        }
    delays = [row.entry_delay_seconds for row in outcomes if row.entry_delay_seconds is not None]
    best = [row.best_net_180 for row in outcomes if row.best_net_180 is not None]
    return {
        "buy_minutes": len(outcomes),
        "potential_full_entry": entries,
        "no_entry_snapshot": counts["no_entry_snapshot"],
        "insufficient_ask_at_first_snapshot": counts["insufficient_ask_at_first_snapshot"],
        **{key: value for key, value in horizons["180"].items() if key != "paired"},
        "hold_seconds": horizons,
        "entry_delay_seconds": {"mean": sum(delays) / len(delays), "max": max(delays)}
        if delays else None,
        "best_observed_net_180": {
            "marked": len(best),
            "nonnegative": sum(value >= 0 for value in best),
            "best_usdt": str(max(best)) if best else None,
        },
    }


def _summarize(outcomes: list[Outcome]) -> dict[str, Any]:
    return {
        **_metrics(outcomes),
        "signal_age": {
            "at_most_30_seconds": _metrics([row for row in outcomes if row.early]),
            "over_30_seconds": _metrics([row for row in outcomes if not row.early]),
        },
    }


def _economics(settlements: list[tuple[datetime, Decimal]]) -> dict[str, Any]:
    balance = peak = drawdown = Decimal(0)
    groups: dict[datetime, Decimal] = defaultdict(Decimal)
    for at, result in settlements:
        groups[at] += result
    for at in sorted(groups):
        balance += groups[at]
        peak = max(peak, balance)
        drawdown = max(drawdown, peak - balance)
    return {
        "modeled_exits": len(settlements),
        "modeled_positive_exits": sum(value > 0 for _, value in settlements),
        "modeled_net_usdt": str(balance) if groups else None,
        "modeled_mean_net_usdt": str(balance / len(settlements)) if settlements else None,
        "modeled_close_drawdown_usdt": str(drawdown) if groups else None,
    }


def _journal_summary(window: FunnelInput, start: datetime, end: datetime) -> dict[str, Any]:
    entries = {
        row.iteration_id: row
        for row in window.iterations
        if start <= row.created_at < end and row.order_intent_id is not None
    }
    exits, unaccounted = 0, 0
    cash, dust = Decimal(0), Decimal(0)
    for row in entries.values():
        metadata = row.metadata
        try:
            paid, received, dust_value = (
                Decimal(str(metadata[key])) for key in ("cash_in", "cash_out", "dust_quote")
            )
            if metadata.get("executions_complete") is not True or not all(
                value.is_finite() and value >= 0 for value in (paid, received, dust_value)
            ):
                raise ValueError("Missing settled cash projection")
        except (KeyError, ArithmeticError, ValueError):
            unaccounted += 1
            continue
        exits += 1
        cash += received - paid
        dust += dust_value
    fills = {
        item.iteration_id
        for item in window.entry_evidence
        if item.iteration_id in entries and item.buy_filled is not None and item.buy_filled > 0
    }
    verified = {item.iteration_id for item in window.entry_evidence if item.buy_filled is not None}
    return {
        "entry_intents": len(entries),
        "filled_entries": len(fills) if entries.keys() <= verified else None,
        "settled_exits": exits,
        "intents_without_settled_cash": unaccounted,
        "settled_cash_usdt": str(cash) if exits else None,
        "settled_value_including_recorded_dust_usdt": str(cash + dust) if exits else None,
    }


def _setup(inputs: ScalpReplayInputs, decision: dict[str, Any], bar: str | None) -> Setup | None:
    proposal = decision.get("proposed_trade")
    if bar is None or decision["action"] != "buy" or proposal is None:
        return None
    features = decision["features"]
    strategies = (
        ("impulse", "rebound")
        if features.get("impulse") and features.get("rebound")
        else (decision["strategy"],)
    )
    return Setup(
        inputs.symbol,
        strategies,
        bar,
        BuyObservation.from_replay(inputs, decision),
        Decimal(proposal["entry_price"]),
        Decimal(proposal["base_quantity"]),
        datetime.fromisoformat(decision["valid_until"]),
    )


def compare_reviews(
    archive: Path, window: FunnelInput, *, alternative_volume: Decimal | None = None
) -> dict[str, Any]:
    if alternative_volume is not None and (
        not alternative_volume.is_finite() or not 1 <= alternative_volume < Decimal("1.50")
    ):
        raise ValueError("The alternative volume multiple must be in [1, 1.50).")
    start, end = window.run.started_at, window.run.ended_at
    midpoint = start + timedelta(minutes=30)
    if end <= midpoint:
        raise ValueError("The archived run must include both half-hour windows.")
    coverage: dict[str, Counter[str]] = defaultdict(Counter)
    books: dict[AutopilotSymbol, list[tuple[datetime, OrderBook]]] = defaultdict(list)
    middle_inputs: dict[AutopilotSymbol, ScalpReplayInputs] = {}
    setups: list[Setup] = []
    alternatives: list[Setup] = []
    for inputs, replay in replay_observations(archive, window, coverage, alternative_volume):
        symbol = inputs.symbol
        if fresh_bid(inputs) and inputs.book.best_ask is not None:
            books[symbol].append((inputs.now, inputs.book))
        if inputs.now < midpoint and (
            symbol not in middle_inputs or inputs.now > middle_inputs[symbol].now
        ):
            middle_inputs[symbol] = inputs
        bar = replay["signal_bar_open_time"]
        if setup := _setup(inputs, replay["baseline"], bar):
            setups.append(setup)
        if alternative_volume is not None:
            if Decimal(inputs.scalp["impulse_volume_multiple"]) != Decimal("1.50"):
                raise ValueError("Volume comparison requires the frozen 1.50 baseline.")
            if alternative := _setup(inputs, replay["counterfactual"]["decision"], bar):
                alternatives.append(alternative)
    for series in books.values():
        series.sort(key=lambda element: element[0])
    times = {symbol: [at for at, _ in series] for symbol, series in books.items()}
    windows = window.run.selection_windows
    initial = windows[0] if windows else window.run.hour_selection
    review = windows[1] if len(windows) == 2 else None
    model_start, _ = _recorded(initial, "picks", start + timedelta(microseconds=1))
    rank_start, _ = _recorded(initial, "ranking", start + timedelta(microseconds=1))
    model_mid, activated = _recorded(review, "picks", end)
    if activated is None or activated < midpoint:
        model_mid = None
    rank_mid, rank_method = asyncio.run(_rank_middle(window, midpoint, middle_inputs))
    def compare_plan(
        first: Window, second: Window, signals: list[Setup], *, all_pairs: bool = False
    ) -> dict[str, Any]:
        seen: set[tuple[str, str]] = set()
        ordered = sorted(signals, key=lambda setup: setup.buy.at)
        a, a_results = _half(
            *first, start, midpoint, ordered, books, times, seen, all_pairs=all_pairs
        )
        b, b_results = _half(
            *second, midpoint, end, ordered, books, times, seen, all_pairs=all_pairs
        )
        return {
            "first": a,
            "second": b,
            "total": (
                _summarize(a_results + b_results)
                if a["status"] == b["status"] == "available"
                else None
            ),
        }
    all_pairs = (({}, start), ({}, midpoint))
    comparisons = {
        "all_pairs": compare_plan(*all_pairs, setups, all_pairs=True),
        "deepseek_60m": compare_plan((model_start, start), (model_start, midpoint), setups),
        "deepseek_30m": compare_plan((model_start, start), (model_mid, activated), setups),
        "ranking_30m": compare_plan((rank_start, start), (rank_mid, midpoint), setups),
    }
    report = {
        "run_id": window.run.run_id,
        "midpoint": midpoint.isoformat(),
        "selection_windows": [record.model_dump(mode="json") for record in windows],
        "midpoint_rank_method": rank_method,
        "capture_coverage": {symbol: dict(totals) for symbol, totals in coverage.items()},
        "comparisons": comparisons,
        "journal": {
            "first": _journal_summary(window, start, midpoint),
            "second": _journal_summary(window, midpoint, end),
        },
        "method": (
            "First BUY per pair and candle for each plan. Signal age is measured at that BUY "
            "from candle close. Model plans use recorded choices. Midpoint ranking uses market "
            "captures and closed signal history before the boundary. The first subsequent fresh "
            "book within TTL and the entry window must show size at or below the IOC limit. "
            "For each horizon, mark at the first fresh snapshot within 15 seconds only when "
            "the best bid covers the sellable quantity. Marks use both fees, rounding, dust "
            "and exit slippage. Paired results use the same entries at every horizon. "
            "Best observed net is a retrospective mark through 180 seconds. Actual fills, "
            "SL/TP, cooldown, portfolio limits and liquidity consumption are outside the model. "
            "Close drawdown is calculated on modeled closing cash flows."
        ),
    }
    if alternative_volume is not None:
        baseline_bars = {(setup.symbol, setup.bar) for setup in setups}
        added = [setup for setup in alternatives if (setup.symbol, setup.bar) not in baseline_bars]
        report["volume_comparison"] = {
            "baseline": "1.50",
            "alternative": str(alternative_volume),
            "alternative_all_pairs": compare_plan(*all_pairs, alternatives, all_pairs=True),
            "added_all_pairs": compare_plan(*all_pairs, added, all_pairs=True),
        }
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("iterations", type=Path)
    parser.add_argument("--alternative-volume", type=Decimal)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    try:
        window = FunnelInput.model_validate_json(args.iterations.read_text(encoding="utf-8-sig"))
        report = compare_reviews(args.archive, window, alternative_volume=args.alternative_volume)
        with args.output.open("x", encoding="utf-8") as output:
            json.dump(report, output, indent=2, allow_nan=False)
            output.write("\n")
    except (OSError, ValueError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
