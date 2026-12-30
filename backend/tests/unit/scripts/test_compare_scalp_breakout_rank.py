from datetime import timedelta
from decimal import Decimal
from uuid import uuid4

from scripts.compare_scalp_breakout_rank import compare_breakout_rank
from scripts.scalp_funnel import FunnelInput
from src.domain.autopilot import AutopilotIteration
from src.infrastructure.persistence.scalp_replay import ScalpReplayArchive
from tests.unit.domain import test_scalping as facts
from tests.unit.scripts.test_scalp_research import input_data


def test_breakout_changes_only_the_full_window_and_holdout_excludes_the_overlap(tmp_path):
    archive = ScalpReplayArchive(tmp_path)
    run_id = str(uuid4())
    rows = []
    for minutes in (0, 30, 31):
        delta = timedelta(minutes=minutes)
        at = facts.NOW + delta
        inputs = input_data("ETHUSDT")
        inputs.now = at
        inputs.book = facts.book(at)
        inputs.trades = tuple(facts.trades(at))
        inputs.flow_continuity = True
        inputs.verified_history_cutoff += delta
        inputs.scalp.pop("impulse_breakout_bars")
        inputs.candles = [
            bar.model_copy(update={"open_time": bar.open_time + delta}) for bar in inputs.candles
        ]
        if minutes == 0:
            inputs.candles[-5] = inputs.candles[-5].model_copy(update={"high": Decimal("100.22")})
        decision = inputs.evaluate().model_dump(mode="json")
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
                metadata={"source": "scalp_v1", "replay": meta},
                decision=decision,
                action=decision["action"],
                created_at=at,
                updated_at=at,
            )
        )
    selection_at = facts.NOW - timedelta(seconds=1)
    recorded_pick = {"symbol": "ETHUSDT", "strategy": "impulse"}
    window = FunnelInput.model_validate(
        {
            "run": {
                "run_id": run_id,
                "signal_mode": "scalp_demo",
                "symbols": ["ETHUSDT"],
                "started_at": facts.NOW,
                "ended_at": facts.NOW + timedelta(hours=1),
                "hour_selection": {
                    "picks": [],
                    "ranking": [recorded_pick],
                    "trade_picks": [recorded_pick],
                    "selected_at": selection_at,
                    "candidates": [{"symbol": "ETHUSDT", "as_of": selection_at, "eligible": True}],
                },
            },
            "iterations": rows,
        }
    )

    report = compare_breakout_rank(tmp_path / meta["archive"], window)

    assert report["coverage"]["ETHUSDT"]["exact_match"] == 3
    assert report["breakout_comparison"]["fixed"]["5"]["buy_pair_minutes"] == 2
    assert report["breakout_comparison"]["fixed"]["3"]["buy_pair_minutes"] == 3
    holdout = report["ranking_holdout"]
    assert holdout["training_exact_polls"] == 1
    assert holdout["recent_signal_coverage"][0]["observed_minutes"] == 1
    assert holdout["recent_signal_coverage"][0]["raw_buy_minutes"] == 0
    assert holdout["rank_method"] == "movement_to_cost_fallback"
    assert holdout["overlapping_candle_polls_excluded"] == {"ETHUSDT": 1}
    assert holdout["recent_raw_buy"]["buy_pair_minutes"] == 1
    assert holdout["recent_raw_buy"]["forward_returns"]["60"]["unavailable"] == 1
