import json
from datetime import timedelta
from decimal import Decimal
from uuid import uuid4

import pytest
from scripts.compare_scalp_windows import BidMark, BuyObservation, _forward_returns, compare_window
from scripts.join_scalp_context import (
    FunnelBar,
    FunnelObservation,
    SnapshotObservation,
    join_context,
)
from scripts.replay_scalp_decision import replay_capture
from scripts.scalp_funnel import FunnelInput
from src.core.scalping_settings import ScalpSettings
from src.domain.autopilot import AutopilotIteration
from src.domain.scalp_replay import ScalpReplayInputs, decision_trade_window
from src.infrastructure.persistence.scalp_replay import ScalpReplayArchive, load_capture
from tests.unit.domain import test_scalping as facts


def input_data(symbol, no_trade=False):
    update = {"symbol": symbol}
    return ScalpReplayInputs(
        symbol=symbol,
        candles=[bar.model_copy(update=update) for bar in facts.candles()],
        book=facts.book().model_copy(update=update),
        trades=tuple(
            trade.model_copy(update=update) for trade in ([] if no_trade else facts.trades())
        ),
        instrument=facts.instrument(**update),
        maker_fee=Decimal("0.001"),
        taker_fee=Decimal("0.001"),
        notional=Decimal("10"),
        now=facts.NOW,
        verified_history_cutoff=facts.NOW.replace(second=0),
        scalp=ScalpSettings(_env_file=None).model_dump(mode="json"),
    )


@pytest.mark.parametrize("symbol", ["BTCUSDT", "ETHUSDT"])
@pytest.mark.parametrize("no_trade", [True, False])
def test_archive_reconstructs_both_pairs_and_preserves_original_data(tmp_path, symbol, no_trade):
    inputs = input_data(symbol, no_trade)
    original = inputs.model_dump_json().encode()
    decision = inputs.evaluate().model_dump(mode="json")
    assert decision["action"] == ("no_trade" if no_trade else "buy")
    archive = ScalpReplayArchive(tmp_path)
    run = str(uuid4())
    iteration = str(uuid4())
    meta = archive.write(run, iteration, "policy", original, decision)
    assert archive.write(run, iteration, "policy", original, decision) == meta
    assert meta["replayable"]
    inputs.candles.clear()

    replay = load_capture(tmp_path / meta["archive"], meta["sha256"])
    assert replay is not None
    assert replay_capture(replay)["status"] == "exact_match"
    compared = replay_capture(replay, Decimal("1.6"))["counterfactual"]["decision"]
    assert compared["action"] == "no_trade"
    replay["inputs"]["trades"] = (
        json.loads(input_data(symbol).model_dump_json())["trades"] if no_trade else []
    )
    assert replay_capture(replay)["status"] == "decision_mismatch"


def test_capture_size_cap_and_write_failure_leave_decision_untouched(tmp_path):
    blocked = tmp_path / "not-a-directory"
    blocked.touch()
    archive = ScalpReplayArchive(blocked)
    assert archive.write(str(uuid4()), "iteration", "policy", b"{}", {}) == {
        "replayable": False,
        "reason": "capture_storage_unavailable",
    }
    assert archive.write(str(uuid4()), "iteration", "policy", b" " * (600 * 1024), {}) == {
        "replayable": False,
        "reason": "capture_size_limit",
    }


def test_capture_drops_redundant_older_trades_without_hiding_invalid_rows():
    inputs = input_data("ETHUSDT")
    anchor = inputs.trades[0]
    old = tuple(
        anchor.model_copy(
            update={
                "trade_id": f"old-{index}",
                "exchange_time": anchor.exchange_time - timedelta(seconds=index + 1),
            }
        )
        for index in range(10)
    )
    invalid = old[0].model_copy(update={"trade_id": "invalid", "qty": Decimal(-1)})
    trades = (*old, *inputs.trades, invalid, old[-1])
    compact = decision_trade_window(
        trades, inputs.symbol, inputs.now, inputs.now - timedelta(seconds=30)
    )
    assert len(compact) < len(trades)
    original = inputs.model_copy(update={"trades": trades}).evaluate()
    assert inputs.model_copy(update={"trades": compact}).evaluate() == original
    assert "scalp_flow_duplicate" in original.reason_codes
    assert "scalp_flow_values_invalid" in original.reason_codes


def test_forward_quote_uses_first_bid_after_horizon_and_includes_costs():
    inputs = input_data("ETHUSDT")
    decision = inputs.evaluate().model_dump(mode="json")
    marks = [
        BidMark(inputs.now + timedelta(seconds=59), Decimal("120")),
        BidMark(inputs.now + timedelta(seconds=61), Decimal("100.21")),
        BidMark(inputs.now + timedelta(seconds=76), Decimal("120")),
        BidMark(inputs.now + timedelta(seconds=196), Decimal("120")),
    ]
    report = _forward_returns({"bar": BuyObservation.from_replay(inputs, decision)}, marks)
    assert report["60"]["available"] == 1
    assert Decimal(report["60"]["mean_gross_bps"]) > 0
    net = Decimal(report["60"]["mean_net_usdt"])
    assert Decimal("-0.1") < net < 0
    assert report["60"]["positive_after_costs"] == 0
    assert report["180"]["unavailable"] == 1
    assert report["300"]["mean_net_usdt"] is None


def test_window_counts_one_alternative_buy_for_repeated_bar(tmp_path):
    archive = ScalpReplayArchive(tmp_path)
    run_id = str(uuid4())
    rows = []
    for offset in (0, 5):
        at = facts.NOW + timedelta(seconds=offset)
        inputs = input_data("ETHUSDT")
        inputs.candles[-1] = inputs.candles[-1].model_copy(update={"volume": Decimal("130")})
        inputs.now = at
        inputs.book = facts.book(at)
        inputs.trades = tuple(facts.trades(at))
        decision = inputs.evaluate().model_dump(mode="json")
        assert decision["action"] == "no_trade"
        iteration_id = str(uuid4())
        meta = archive.write(
            run_id, iteration_id, "policy", inputs.model_dump_json().encode(), decision
        )
        rows.append(
            AutopilotIteration(
                iteration_id=iteration_id,
                idempotency_key=iteration_id,
                run_id=run_id,
                symbol="ETHUSDT",
                scheduled_at=at,
                status="skipped",
                metadata={"replay": meta},
                decision=decision,
                action="no_trade",
                created_at=at,
                updated_at=at,
            )
        )
    window = FunnelInput.model_validate(
        {
            "run": {
                "run_id": run_id,
                "signal_mode": "scalp_shadow",
                "symbols": ["ETHUSDT"],
                "started_at": facts.NOW,
                "ended_at": facts.NOW + timedelta(seconds=10),
            },
            "iterations": rows,
        }
    )
    report = compare_window(tmp_path / meta["archive"], window, Decimal("1.20"))["pairs"]["ETHUSDT"]
    assert report["coverage"]["exact_match"] == 2
    assert report["baseline_buy_bars"] == 0
    assert report["alternative_buy_bars"] == 1
    assert report["alternative_forward_returns"]["60"]["unavailable"] == 1
    assert report["added_forward_returns"]["60"]["unavailable"] == 1


def test_context_uses_only_the_revision_known_before_the_signal():
    now = facts.NOW
    previous = SnapshotObservation(
        snapshot_id=1,
        symbols=["BTCUSDT"],
        as_of=now - timedelta(minutes=5),
        generated_at=now - timedelta(minutes=4),
        available_at=now - timedelta(minutes=3),
        valid_until=now + timedelta(minutes=5),
        input_hash="older-hash",
        input_item_ids=[13],
        schema_version="1",
    )
    signal = FunnelBar(
        symbol="BTCUSDT",
        signal_bar_open_time=now - timedelta(minutes=1),
        observation=FunnelObservation(iteration_id="poll", observed_at=now),
    )
    later_version = previous.model_copy(
        update={
            "snapshot_id": 2,
            "as_of": now - timedelta(minutes=1),
            "generated_at": now + timedelta(seconds=1),
            "available_at": now + timedelta(seconds=2),
        }
    )
    unavailable = previous.model_copy(update={"snapshot_id": 3, "available_at": None})
    expired = previous.model_copy(update={"snapshot_id": 4, "valid_until": now})
    first = join_context([signal], [expired, later_version, unavailable, previous])
    assert first[0]["snapshot"]["snapshot_id"] == 1
    assert first[0]["snapshot"]["input_item_ids"] == [13]
    assert join_context([signal], [later_version, expired, unavailable])[0]["snapshot"] is None
    other_symbol = signal.model_copy(update={"symbol": "ETHUSDT"})
    assert join_context([other_symbol], [previous])[0]["reason"] == "no_context"
