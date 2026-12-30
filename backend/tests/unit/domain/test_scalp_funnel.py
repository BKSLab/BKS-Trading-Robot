import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from src.domain.autopilot import AutopilotIteration
from src.domain.scalp_funnel import (
    EntryEvidence,
    FunnelRun,
    ScheduleSkip,
    archived_funnel,
    build_funnel,
)

FIRST_CLOSE = datetime(2030, 1, 1, 12, 0, tzinfo=UTC)
RUN = FunnelRun(
    run_id="run",
    signal_mode="scalp_demo",
    symbols=("ETHUSDT", "BTCUSDT"),
    configuration_hash="frozen-policy",
    started_at=FIRST_CLOSE + timedelta(seconds=10),
    ended_at=FIRST_CLOSE + timedelta(minutes=1, seconds=15),
)


def poll(key, second, *, flow, cost, reasons=(), setup=True, intent=None, symbol="ETHUSDT"):
    at = FIRST_CLOSE + timedelta(seconds=second)
    bar = at.replace(second=0) - timedelta(minutes=1)
    return AutopilotIteration(
        run_id=RUN.run_id,
        iteration_id=key,
        idempotency_key=key,
        created_at=at,
        updated_at=at,
        scheduled_at=at,
        finished_at=at,
        symbol=symbol,
        status="skipped",
        action="buy" if intent else "no_trade",
        order_intent_id=intent,
        reason_codes=list(reasons),
        decision={
            "as_of": at.isoformat(),
            "reason_codes": list(reasons),
            "features": {
                "signal_bar_open_time": bar.isoformat(),
                "candle_predicates": {"green": setup, "rebound_prior_decline": None},
                "funnel_v1": {
                    "data_available": True,
                    "candle_setup": setup,
                    "flow_book": flow,
                    "cost_geometry": cost,
                },
            },
        },
    )


def test_unique_bars_preserve_same_poll_gating_reason_overlaps_and_observation_time():
    polls = [
        poll(
            "a",
            12,
            flow=False,
            cost=True,
            reasons=("scalp_book_sell_pressure", "scalp_flow_buy_pressure_insufficient"),
        ),
        poll("b", 15, flow=True, cost=False),
        poll("c", 30, flow=True, cost=False),
        poll(
            "d",
            61,
            flow=True,
            cost=True,
            intent="intent",
            reasons=("entry_terminal_without_fills",),
        ),
        poll("e", 62, flow=True, cost=True, setup=False, symbol="BTCUSDT"),
    ]
    evidence = EntryEvidence(
        run_id=RUN.run_id,
        iteration_id="d",
        intent_id="intent",
        exchange_id="order",
        time_in_force="IOC",
        status="CANCELED",
        buy_filled="0",
    )
    skip = ScheduleSkip(
        run_id=RUN.run_id,
        symbol="BTCUSDT",
        scheduled_at=FIRST_CLOSE + timedelta(seconds=25),
        reason="position_slot_busy",
    )
    result = build_funnel(RUN, list(reversed(polls)), [evidence], [skip, skip])
    first, second = [bar for bar in result["bars"] if bar["symbol"] == "ETHUSDT"]
    assert first["partial_minute"] and second["partial_minute"]
    assert first["flow_book_first_at"] == polls[1].created_at.isoformat()
    assert first["flow_book_last_at"] == polls[2].created_at.isoformat()
    assert first["observation"] == {
        "iteration_id": "a",
        "observed_at": polls[0].created_at.isoformat(),
        "candle_setup": True,
    }
    assert first["stages"]["cost_geometry"] == {
        "passed": False,
        "eligible_polls": 2,
        "unknown_polls": 0,
    }
    assert first["candle_predicates"]["rebound_prior_decline"]["unknown_polls"] == 3
    eth = result["symbols"]["ETHUSDT"]
    assert eth["polls"] == 4 and eth["unique_bars"] == 2
    assert eth["bars_with_flow_book_pass"] == 2
    assert eth["stages"]["cost_geometry"]["passed_bars"] == 1
    assert eth["stages"]["cost_geometry"]["known_eligible_bars"] == 2
    assert eth["confirmed_no_fill_ioc"] == 1 and eth["buy_filled_intents"] == 0
    assert eth["poll_reason_overlaps"] == [
        {
            "reasons": ("scalp_book_sell_pressure", "scalp_flow_buy_pressure_insufficient"),
            "polls": 1,
        }
    ]
    assert result["scheduler_skips"] == {"ETHUSDT": {}, "BTCUSDT": {"position_slot_busy": 1}}


def test_final_guard_refusal_stays_distinct_from_exchange_ioc_without_fills():
    row = poll(
        "f", 28, flow=True, cost=True, intent="intent", reasons=("entry_terminal_without_fills",)
    )
    evidence = EntryEvidence(
        run_id=RUN.run_id,
        iteration_id="f",
        intent_id="intent",
        time_in_force="IOC",
        status="REJECTED",
        buy_filled="0",
        risk_reason="POSITION_LIMIT",
    )
    result = build_funnel(RUN, [row], [evidence])
    assert result["bars"][0]["stages"]["admission"]["passed"] is True
    assert result["bars"][0]["stages"]["buy_fill"]["passed"] is False
    eth = result["symbols"]["ETHUSDT"]
    assert eth["intents"] == 1 and eth["confirmed_no_fill_ioc"] == 0
    assert eth["terminal_without_fills"] == 1 and eth["risk_rejections"] == 1
    assert eth["poll_reason_counts"]["POSITION_LIMIT"] == 1
    assert eth["bars_by_risk_check"] == {"risk_rejected": 1}


def test_funnel_distinguishes_unchecked_buys_and_independent_market_coverage():
    candidate = poll("a", 12, flow=True, cost=True)
    candidate = candidate.model_copy(
        update={
            "action": "buy",
            "decision": {**candidate.decision, "action": "buy"},
            "metadata": {"observation_only": True},
        }
    )
    no_setup = poll("b", 62, flow=True, cost=True, setup=False)
    result = build_funnel(RUN, [candidate, no_setup])
    eth = result["symbols"]["ETHUSDT"]
    assert eth["bars_by_risk_check"] == {"not_evaluated": 1}
    assert eth["risk_rejections"] == 0
    assert eth["bars_with_flow_book_pass"] == 1
    assert eth["bars_with_flow_book_pass_regardless_of_setup"] == 2
    assert result["bars"][0]["risk_check_polls"] == {"not_evaluated": 1}


def test_rejects_mixed_runs_and_duplicate_iterations():
    row = poll("a", 12, flow=True, cost=True)
    with pytest.raises(ValueError, match="Duplicate iteration"):
        build_funnel(RUN, [row, row])
    with pytest.raises(ValueError, match="outside"):
        build_funnel(RUN, [row.model_copy(update={"run_id": "other"})])


def test_archived_summary_preserves_counts_and_marks_coverage():
    result = archived_funnel(
        {
            "schema_version": 1,
            "environment": "demo",
            "run_id": RUN.run_id,
            "times": {"started_at_utc": RUN.started_at, "stopped_at_utc": RUN.ended_at},
            "frozen_policy": {"signal_mode": RUN.signal_mode, "symbols": RUN.symbols},
            "historical_final_control": {"configuration_hash": RUN.configuration_hash},
            "counts_by_symbol": {
                "ETHUSDT": {
                    "checks": 12,
                    "unique_signal_bars": 4,
                    "impulse_bars": 1,
                    "rebound_bars": 0,
                    "entry_intents": 1,
                    "completed_cycles": 0,
                },
                "BTCUSDT": {
                    "checks": 8,
                    "unique_signal_bars": 3,
                    "impulse_bars": 0,
                    "rebound_bars": 0,
                    "entry_intents": 0,
                    "completed_cycles": 0,
                },
            },
            "total_iterations": 20,
            "executed_entry_fills": 0,
        }
    )
    assert result["coverage"] == "archived_aggregates"
    assert result["total_polls"] == 20
    assert result["total_unique_bars"] == 7
    assert result["total_candle_setup_bars"] == result["total_intents"] == 1
    assert result["executed_entry_fills"] == 0
    assert result["bars"] is None
    assert result["symbols"]["ETHUSDT"]["candle_predicates"] is None
    assert result["symbols"]["ETHUSDT"]["poll_reason_overlaps"] is None


_LOCAL_ARCHIVE = (
    Path(__file__).resolve().parents[4]
    / "reports/trading-runs/2026-11-09_153645Z_1efe12aa/summary.json"
)


@pytest.mark.skipif(not _LOCAL_ARCHIVE.exists(), reason="requires the private local DEMO archive")
def test_local_archive_preserves_recorded_counts():
    result = archived_funnel(json.loads(_LOCAL_ARCHIVE.read_text(encoding="utf-8")))
    assert result["total_polls"] == 1357
    assert result["total_unique_bars"] == 122
    assert result["total_candle_setup_bars"] == result["total_intents"] == 1
    assert result["executed_entry_fills"] == 0
