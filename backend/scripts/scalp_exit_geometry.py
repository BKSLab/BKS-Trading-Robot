"""Reproduce proposal and actual-fill exit geometry from an archived trading summary."""

import argparse
import json
from collections.abc import Sequence
from dataclasses import dataclass
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal, InvalidOperation, localcontext
from pathlib import Path
from typing import Any

from src.domain.trading.enums import OrderSide
from src.domain.trading.models import Fill
from src.services.trading.manual_exit import exit_quantity, quote_fee

_ZERO = Decimal(0)
_BPS = Decimal(10_000)


@dataclass(frozen=True)
class ExitModel:
    tick: Decimal
    step: Decimal
    slip_bps: Decimal
    fee_rate: Decimal | None
    min_qty: Decimal | None = None
    min_notional: Decimal | None = None

    def __post_init__(self) -> None:
        positives = (self.tick, self.step, self.min_qty, self.min_notional)
        if any(value is not None and (not value.is_finite() or value <= 0) for value in positives):
            raise ValueError("Tick, quantity step and order minimums must be positive.")
        if not self.slip_bps.is_finite() or not 0 <= self.slip_bps < _BPS:
            raise ValueError("Exit slippage must be between zero and 10,000 bps.")
        if self.fee_rate is not None and (
            not self.fee_rate.is_finite() or not 0 <= self.fee_rate < 1
        ):
            raise ValueError("Modelled quote exit fee must be in [0, 1).")


def _unique_fills(fills: Sequence[Fill]) -> dict[str, Fill]:
    unique: dict[str, Fill] = {}
    for fill in fills:
        if fill.exec_id in unique and unique[fill.exec_id] != fill:
            raise ValueError("Conflicting facts share an execution identifier.")
        unique[fill.exec_id] = fill
    return unique


def _fees(fills: Sequence[Fill], base: str) -> tuple[dict[str, Decimal], list[str]]:
    amounts: dict[str, Decimal] = {}
    for fill in fills:
        amounts[fill.fee_asset] = amounts.get(fill.fee_asset, _ZERO) + fill.fee
    unknown = sorted(
        {fill.fee_asset for fill in fills if fill.fee and fill.fee_asset not in {base, "USDT"}}
    )
    return amounts, unknown


def _exit_scenario(
    trigger: Decimal,
    vwap: Decimal,
    gross_base: Decimal,
    cash_in: Decimal | None,
    sellable: Decimal | None,
    dust: Decimal | None,
    model: ExitModel,
) -> dict[str, Any]:
    slipped = trigger * (1 - model.slip_bps / _BPS)
    exit_price = (slipped / model.tick).to_integral_value(rounding=ROUND_FLOOR) * model.tick
    minimums_met = None
    gross_pnl = gross_base * (exit_price - vwap)
    reason = None
    cash_delta = nav_pnl = None
    if sellable is None or cash_in is None or dust is None:
        reason = "unknown_entry_fee_currency"
    elif exit_price <= 0 or sellable <= 0:
        reason = "below_exit_price_or_quantity_step"
        minimums_met = False
    elif (model.min_qty is not None and sellable < model.min_qty) or (
        model.min_notional is not None and sellable * exit_price < model.min_notional
    ):
        reason = "below_exit_minimum"
        minimums_met = False
    else:
        if model.min_qty is not None and model.min_notional is not None:
            minimums_met = True
        if model.fee_rate is None:
            reason = "unknown_exit_fee_rate"
        else:
            cash_delta = sellable * exit_price * (1 - model.fee_rate) - cash_in
            nav_pnl = cash_delta + dust * exit_price
    return {
        "trigger_price": trigger,
        "modelled_fill_price": exit_price,
        "gross_pnl_quote": gross_pnl,
        "gross_bps": gross_pnl / (gross_base * vwap) * _BPS,
        "net_cash_delta_quote": cash_delta,
        "net_nav_pnl_quote": nav_pnl,
        "net_nav_bps": nav_pnl / cash_in * _BPS if nav_pnl is not None and cash_in else None,
        "modelled_loss_quote": max(-nav_pnl, _ZERO) if nav_pnl is not None else None,
        "specified_minimums_met": minimums_met,
        "unavailable_reason": reason,
    }


def _breakeven(
    cash_in: Decimal | None,
    sellable: Decimal | None,
    dust: Decimal | None,
    model: ExitModel,
) -> dict[str, Decimal | None]:
    result: dict[str, Decimal | None] = {
        "nav_exit_price": None,
        "cash_exit_price": None,
        "nav_bid_without_fill_tick_rounding": None,
        "nav_bid_with_fill_tick_rounding": None,
    }
    if not cash_in or not sellable or dust is None or model.fee_rate is None:
        return result
    if model.min_qty is not None and sellable < model.min_qty:
        return result
    slip_multiplier = 1 - model.slip_bps / _BPS
    net_sold = sellable * (1 - model.fee_rate)
    nav_exit = cash_in / (net_sold + dust)
    cash_exit = cash_in / net_sold
    admissible_nav_exit = max(nav_exit, (model.min_notional or _ZERO) / sellable)
    tick_ceiling = (admissible_nav_exit / model.tick).to_integral_value(
        rounding=ROUND_CEILING
    ) * model.tick
    result.update(
        nav_exit_price=nav_exit,
        cash_exit_price=cash_exit,
        nav_bid_without_fill_tick_rounding=(
            nav_exit / slip_multiplier / model.tick
        ).to_integral_value(rounding=ROUND_CEILING)
        * model.tick,
        nav_bid_with_fill_tick_rounding=(
            tick_ceiling / slip_multiplier / model.tick
        ).to_integral_value(rounding=ROUND_CEILING)
        * model.tick,
    )
    return result


def calculate_geometry(
    entry_fills: Sequence[Fill],
    exit_fills: Sequence[Fill],
    *,
    proposal_entry: Decimal,
    stop: Decimal,
    target: Decimal,
    model: ExitModel,
    residual_mark: Decimal | None = None,
    mark_at_actual_exit: bool = False,
) -> dict[str, Any]:
    """Audit supplied executions and existing levels without creating or changing any order."""
    entries, exits = _unique_fills(entry_fills), _unique_fills(exit_fills)
    if not entries or entries.keys() & exits.keys():
        raise ValueError("A cycle requires BUY fills and disjoint SELL executions.")
    first = next(iter(entries.values()))
    if first.environment not in {"paper", "demo"} or not first.symbol.endswith("USDT"):
        raise ValueError("Expected one paper/demo cycle in a USDT pair.")
    if first.order_link_id is not None:
        association_valid = all(
            fill.order_link_id == first.order_link_id for fill in entries.values()
        )
    else:
        association_valid = first.order_id is not None and all(
            fill.order_id == first.order_id for fill in entries.values()
        )
    if not association_valid:
        raise ValueError("BUY executions must belong to one identified order.")
    if not all(price.is_finite() for price in (proposal_entry, stop, target)) or not (
        0 < stop < proposal_entry < target
    ):
        raise ValueError("Expected positive stop < proposal entry < target.")
    if residual_mark is not None and (
        not residual_mark.is_finite() or residual_mark <= 0 or mark_at_actual_exit
    ):
        raise ValueError(
            "Provide either an explicit positive residual mark or the actual exit VWAP."
        )
    all_fills = [*entries.values(), *exits.values()]
    for fill in all_fills:
        if (
            fill.environment != first.environment
            or fill.symbol != first.symbol
            or fill.side != (OrderSide.BUY if fill.exec_id in entries else OrderSide.SELL)
            or not fill.price.is_finite()
            or not fill.qty.is_finite()
            or not fill.fee.is_finite()
            or fill.price <= 0
            or fill.qty <= 0
        ):
            raise ValueError("Fills must agree on symbol/environment and have valid amounts.")
    base = first.symbol.removesuffix("USDT")
    with localcontext() as context:
        context.prec = 80
        buy_fees, unknown_buy = _fees(tuple(entries.values()), base)
        sell_fees, unknown_sell = _fees(tuple(exits.values()), base)
        gross_base = sum((fill.qty for fill in entries.values()), _ZERO)
        gross_cost = sum((fill.qty * fill.price for fill in entries.values()), _ZERO)
        vwap = gross_cost / gross_base
        net_base = cash_in = sellable = dust = None
        if not unknown_buy:
            net_base = gross_base - buy_fees.get(base, _ZERO)
            cash_in = gross_cost + buy_fees.get("USDT", _ZERO)
            if net_base <= 0 or cash_in <= 0:
                raise ValueError("Confirmed buys must have positive net base and cash spent.")
            sellable = exit_quantity(net_base, model.step)
            dust = net_base - sellable

        sold_base = sum((fill.qty for fill in exits.values()), _ZERO)
        gross_proceeds = sum((fill.qty * fill.price for fill in exits.values()), _ZERO)
        if mark_at_actual_exit and sold_base > 0:
            residual_mark = gross_proceeds / sold_base
        remaining = actual_cash_delta = actual_nav_pnl = total_fees_quote = None
        if net_base is not None and cash_in is not None and not unknown_sell:
            remaining = net_base - sold_base - sell_fees.get(base, _ZERO)
            if remaining < 0:
                raise ValueError("SELL executions consume more than the confirmed net entry.")
            actual_cash_delta = gross_proceeds - sell_fees.get("USDT", _ZERO) - cash_in
            total_fees_quote = sum((quote_fee(fill) for fill in all_fills), _ZERO)
            if remaining == 0 or residual_mark is not None:
                actual_nav_pnl = actual_cash_delta + remaining * (residual_mark or _ZERO)

        return {
            "symbol": first.symbol,
            "environment": first.environment,
            "entry_exec_count": len(entries),
            "gross_base": gross_base,
            "entry_vwap": vwap,
            "entry_cash_quote": cash_in,
            "buy_fees_by_currency": buy_fees,
            "sell_fees_by_currency": sell_fees,
            "unknown_fee_currencies": sorted(set(unknown_buy) | set(unknown_sell)),
            "net_base": net_base,
            "sellable_base_by_step": sellable,
            "retained_base_at_rounded_exit": dust,
            "proposal_entry": proposal_entry,
            "stop_distance_from_proposal_bps": (1 - stop / proposal_entry) * _BPS,
            "stop_distance_from_actual_bps": (1 - stop / vwap) * _BPS,
            "target_distance_from_proposal_bps": (target / proposal_entry - 1) * _BPS,
            "target_distance_from_actual_bps": (target / vwap - 1) * _BPS,
            "stop": _exit_scenario(stop, vwap, gross_base, cash_in, sellable, dust, model),
            "target": _exit_scenario(target, vwap, gross_base, cash_in, sellable, dust, model),
            "break_even": _breakeven(cash_in, sellable, dust, model),
            "actual_exit": {
                "sell_exec_count": len(exits),
                "sold_base": sold_base,
                "retained_base": remaining,
                "cash_delta_quote": actual_cash_delta,
                "fees_quote_equivalent": total_fees_quote,
                "residual_mark_quote_per_base": residual_mark,
                "nav_pnl_quote": actual_nav_pnl,
                "unavailable_reason": (
                    "unknown_fee_currency"
                    if unknown_buy or unknown_sell
                    else "unknown_residual_mark"
                    if actual_nav_pnl is None
                    else None
                ),
            },
        }


def read_summary(
    path: Path,
    symbol: str,
    *,
    model: ExitModel,
    residual_mark: Decimal | None,
    mark_at_actual_exit: bool,
) -> list[dict[str, Any]]:
    summary = json.loads(path.read_text(encoding="utf-8"), parse_float=Decimal)
    if summary["environment"] not in {"paper", "demo"}:
        raise ValueError("Expected a paper/demo summary.")
    rows = []
    for trade in summary["trades"]:
        entries = [Fill.model_validate(item) for item in trade["entry_fills"]]
        if not entries or entries[0].symbol != symbol:
            continue
        if entries[0].environment != summary["environment"]:
            raise ValueError("Cycle environment disagrees with the archive.")
        row = calculate_geometry(
            entries,
            [Fill.model_validate(item) for item in trade["exit_fills"]],
            proposal_entry=Decimal(trade["proposed_entry"]),
            stop=Decimal(trade["stop"]),
            target=Decimal(trade["target"]),
            model=model,
            residual_mark=residual_mark,
            mark_at_actual_exit=mark_at_actual_exit,
        )
        rows.append({"run_id": summary["run_id"], "cycle_id": trade["cycle_id"], **row})
    return rows


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--summary", required=True, type=Path)
    parser.add_argument("--symbol", required=True)
    parser.add_argument("--tick", required=True, type=Decimal)
    parser.add_argument("--step", required=True, type=Decimal)
    parser.add_argument("--slippage-bps", required=True, type=Decimal)
    parser.add_argument("--exit-fee-rate", type=Decimal)
    parser.add_argument("--min-qty", type=Decimal)
    parser.add_argument("--min-notional", type=Decimal)
    mark = parser.add_mutually_exclusive_group()
    mark.add_argument("--residual-mark", type=Decimal)
    mark.add_argument("--mark-at-actual-exit", action="store_true")
    args = parser.parse_args()
    try:
        model = ExitModel(
            args.tick,
            args.step,
            args.slippage_bps,
            args.exit_fee_rate,
            args.min_qty,
            args.min_notional,
        )
        rows = read_summary(
            args.summary,
            args.symbol,
            model=model,
            residual_mark=args.residual_mark,
            mark_at_actual_exit=args.mark_at_actual_exit,
        )
    except (OSError, KeyError, TypeError, ValueError, InvalidOperation) as error:
        parser.exit(1, f"{error}\n")
    print(
        json.dumps({"version": 1, "model": model.__dict__, "trades": rows}, default=str, indent=2)
    )


if __name__ == "__main__":
    main()
