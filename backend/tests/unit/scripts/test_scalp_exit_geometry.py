"""Verify offline exit geometry using synthetic facts and optional local archives."""

import json
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest
from scripts.scalp_exit_geometry import ExitModel, calculate_geometry, read_summary
from src.domain.trading.models import Fill

_NOW = datetime(2026, 11, 9, tzinfo=UTC)
_SAVED_REPORT = (
    Path(__file__).resolve().parents[4]
    / "reports/trading-runs/2026-11-09_133741Z_501c5c87/summary.json"
)


def _fill(exec_id, *, side="Buy", qty="0.0047", price="2126.91", fee="0.0000047", fee_asset="ETH"):
    return Fill(
        exec_id=exec_id,
        environment="demo",
        order_link_id="entry-order" if side == "Buy" else "exit-order",
        symbol="ETHUSDT",
        side=side,
        qty=qty,
        price=price,
        fee=fee,
        fee_asset=fee_asset,
        exchange_time=_NOW,
        observed_at=_NOW,
    )


def _model(**changes):
    settings = {
        "tick": Decimal(".01"),
        "step": Decimal(".00001"),
        "slip_bps": Decimal("1"),
        "fee_rate": Decimal(".001"),
    }
    return ExitModel(**(settings | changes))


def _geometry(entries, exits=(), **kwargs):
    settings = {
        "proposal_entry": Decimal("2127.23"),
        "stop": Decimal("2124.03"),
        "target": Decimal("2134.68"),
        "model": _model(),
    }
    return calculate_geometry(entries, exits, **(settings | kwargs))


@pytest.mark.skipif(not _SAVED_REPORT.exists(), reason="requires the private local DEMO archive")
def test_archived_eth_fills_reproduce_proposal_distance_and_both_breakeven_models():
    rows = read_summary(
        _SAVED_REPORT, "ETHUSDT", model=_model(), residual_mark=None, mark_at_actual_exit=True
    )
    assert len(rows) == 2
    assert [row["entry_vwap"] for row in rows] == [Decimal("2126.91"), Decimal("2125.53")]
    assert all(row["stop_distance_from_proposal_bps"] >= 15 for row in rows)
    assert [row["stop_distance_from_actual_bps"].quantize(Decimal(".01")) for row in rows] == [
        Decimal("13.54"),
        Decimal("12.00"),
    ]
    assert [row["break_even"]["nav_exit_price"].quantize(Decimal(".00000001")) for row in rows] == [
        Decimal("2131.16780120"),
        Decimal("2129.78503862"),
    ]
    assert [row["break_even"]["nav_bid_without_fill_tick_rounding"] for row in rows] == [
        Decimal("2131.39"),
        Decimal("2130.00"),
    ]
    assert [row["break_even"]["nav_bid_with_fill_tick_rounding"] for row in rows] == [
        Decimal("2131.39"),
        Decimal("2130.01"),
    ]
    assert [row["actual_exit"]["retained_base"] for row in rows] == [Decimal(".0000053")] * 2
    assert [row["actual_exit"]["nav_pnl_quote"] for row in rows] == [
        Decimal("-.0347002003"),
        Decimal("-.0332800591"),
    ]
    assert [row["actual_exit"]["fees_quote_equivalent"] for row in rows] == [
        Decimal(".0199569583"),
        Decimal(".0199454071"),
    ]


def test_read_summary_reconstructs_a_synthetic_trade(tmp_path):
    entry = _fill("synthetic-entry", price="2100.01")
    exit_fill = _fill(
        "synthetic-exit",
        side="Sell",
        price="2104.99",
        qty=".00469",
        fee=".0098724031",
        fee_asset="USDT",
    )
    summary = tmp_path / "summary.json"
    summary.write_text(
        json.dumps(
            {
                "environment": "demo",
                "run_id": "synthetic-run",
                "trades": [
                    {
                        "cycle_id": "synthetic-cycle",
                        "proposed_entry": "2100.10",
                        "stop": "2097.00",
                        "target": "2105.00",
                        "entry_fills": [entry.model_dump(mode="json")],
                        "exit_fills": [exit_fill.model_dump(mode="json")],
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    rows = read_summary(
        summary, "ETHUSDT", model=_model(), residual_mark=None, mark_at_actual_exit=True
    )
    assert len(rows) == 1
    assert rows[0]["cycle_id"] == "synthetic-cycle"
    assert rows[0]["entry_vwap"] == Decimal("2100.01")
    assert rows[0]["actual_exit"]["retained_base"] == Decimal(".0000053")
    assert rows[0]["break_even"]["nav_bid_with_fill_tick_rounding"] > Decimal("2100.01")


def test_partial_entry_with_multiple_fills_uses_weighted_vwap_and_both_fee_currencies():
    first = _fill("first", qty="0.002", price="2126.8", fee=".000002")
    second = _fill("second", qty="0.001", price="2127.1", fee=".0021271", fee_asset="USDT")
    review = _geometry([first, second, second])
    assert review["entry_exec_count"] == 2
    assert review["entry_vwap"] == Decimal("2126.9")
    assert review["gross_base"] == Decimal(".003")
    assert review["entry_cash_quote"] == Decimal("6.3828271")
    assert review["buy_fees_by_currency"] == {
        "ETH": Decimal(".000002"),
        "USDT": Decimal(".0021271"),
    }
    assert review["net_base"] == Decimal(".002998")
    assert review["sellable_base_by_step"] == Decimal(".00299")
    assert review["retained_base_at_rounded_exit"] == Decimal(".000008")


def test_minimums_prevent_modelled_exit_but_do_not_erase_gross_distance_or_residue():
    review = _geometry(
        [_fill("buy")], model=_model(min_qty=Decimal(".005"), min_notional=Decimal("10"))
    )
    assert review["stop_distance_from_actual_bps"] > 0
    assert review["stop"]["specified_minimums_met"] is False
    assert review["stop"]["unavailable_reason"] == "below_exit_minimum"
    assert review["stop"]["modelled_loss_quote"] is None
    assert review["break_even"]["nav_bid_with_fill_tick_rounding"] is None
    assert review["retained_base_at_rounded_exit"] == Decimal(".0000053")


def test_unknown_fee_and_unknown_mark_leave_only_supported_results():
    unsupported_fee = _geometry([_fill("buy", fee_asset="UNKNOWN")])
    assert unsupported_fee["entry_vwap"] == Decimal("2126.91")
    assert unsupported_fee["unknown_fee_currencies"] == ["UNKNOWN"]
    assert unsupported_fee["stop"]["net_nav_pnl_quote"] is None
    assert unsupported_fee["actual_exit"]["fees_quote_equivalent"] is None
    marked = _geometry(
        [_fill("buy")],
        [
            _fill(
                "sell",
                side="Sell",
                qty=".00469",
                price="2123.77",
                fee=".0099604813",
                fee_asset="USDT",
            )
        ],
    )
    assert marked["actual_exit"]["cash_delta_quote"] == Decimal("-.0459561813")
    assert marked["actual_exit"]["nav_pnl_quote"] is None
    assert marked["actual_exit"]["unavailable_reason"] == "unknown_residual_mark"
    unknown_model_fee = _geometry([_fill("buy")], model=_model(fee_rate=None))
    assert unknown_model_fee["stop"]["unavailable_reason"] == "unknown_exit_fee_rate"
    assert unknown_model_fee["stop"]["gross_pnl_quote"] < 0


def test_conflicting_execution_and_foreign_order_cannot_change_report_silently():
    original = _fill("first")
    with pytest.raises(ValueError, match="execution identifier"):
        _geometry([original, original.model_copy(update={"price": Decimal("2127")})])
    foreign_order = _fill("second").model_copy(update={"order_link_id": "foreign-order"})
    with pytest.raises(ValueError, match="one identified order"):
        _geometry([original, foreign_order])
