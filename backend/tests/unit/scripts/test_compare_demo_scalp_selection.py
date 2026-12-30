"""Causality, exact scope and missing evidence for DEMO plan comparison."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from scripts.compare_demo_scalp_selection import Delivery, Events, Journal, Mark, Ready, compare


def at(seconds: float) -> datetime:
    return datetime(2026, 12, 29, tzinfo=UTC) + timedelta(seconds=seconds)


def setup(
    identity: int,
    second: int,
    symbol: str = "ETHUSDT",
    strategy: str = "microtrend",
    fee: str = "10",
) -> Ready:
    return Ready.model_validate(
        dict(
            id=identity,
            symbol=symbol,
            strategy_id=strategy,
            event_key=f"ready:{identity}",
            signal_at=at(second),
            evaluated_at=at(second + 0.1),
            expires_at=at(second + 5),
            fee_bps=fee,
            delivery=Delivery(published_at=at(second + 1), read_at=at(second + 2)),
        )
    )


@pytest.fixture
def trial() -> tuple[Journal, Events]:
    pairs = ["ETHUSDT", "SOLUSDT", "ADAUSDT"]
    scope = dict(run_id="demo-1", started_at=at(0), stopped_at=at(7201))
    picks = [dict(symbol="ETHUSDT", strategy="microtrend")]
    windows = []
    for i in range(4):
        boundary = i * 1800
        windows.append(
            dict(
                window_index=i,
                window_status="resolved",
                model_status="success",
                boundary_at=at(boundary),
                data_asof=at(boundary),
                selected_at=at(boundary + 1),
                activated_at=at(boundary + 2),
                candidates=[
                    dict(
                        symbol=symbol,
                        spread_bps=spread,
                        as_of=at(boundary - 1),
                        allowed_strategies=["microtrend", "impulse"],
                    )
                    for symbol, spread in zip(pairs, [2, 3, 1], strict=True)
                ],
                picks=picks,
                trade_source="model",
                trade_picks=picks,
            )
        )
    config = dict(
        all_strategy_demo=True,
        selection_review_seconds=1800,
        max_run_seconds=7200,
        strategy_config_hash="config",
        watch_symbols=pairs,
        selection_windows=windows,
    )
    journal = Journal.model_validate(
        dict(
            run_id="demo-1",
            control=dict(**scope, environment="demo", configuration=config),
            summary={},
        )
    )
    events = Events.model_validate(
        dict(
            **scope,
            config_hash="config",
            source="bybit_spot_v1",
            marks=[],
            ready=[
                setup(1, 10),
                setup(2, 20, "SOLUSDT"),
                setup(3, 30, "ADAUSDT", fee="20"),
                setup(4, 40, strategy="impulse", fee="15"),
                setup(5, 1799, "ADAUSDT"),  # published exactly at cutoff, cannot affect rank
                setup(6, 1801),  # signal before activation
                setup(7, 1802),  # exactly at activation
                setup(8, 1810, "ADAUSDT"),
                setup(9, 1820, "ADAUSDT"),
                setup(10, 3600),
                setup(11, 5400),
                setup(12, 7200),
            ],
        )
    )
    return journal, events


def test_prior_fence_cost_ties_pair_limit_and_no_future_leakage(trial):
    journal, events = trial
    result = compare(journal, events)
    window = result["windows"][1]
    assert len(result["windows"]) == 4
    assert window["all_eligible"]["event_ids"] == [7, 8, 9]
    assert window["saved_deepseek"]["event_ids"] == [7]
    assert window["deterministic"]["metrics"]["event_ids"] == [7]
    assert [(p["symbol"], p["strategy"]) for p in window["deterministic"]["picks"]] == [
        ("ETHUSDT", "microtrend"),
        ("SOLUSDT", "microtrend"),
    ]
    assert result["windows"][0]["deterministic"]["status"] == "no_prior_ready"
    assert result["windows"][3]["raw_ready"] == 1
    events.ready.reverse()
    assert compare(journal, events) == result
    events.ready.append(setup(13, 1830, "ADAUSDT", fee="0"))
    assert (
        compare(journal, events)["windows"][1]["deterministic"]["picks"]
        == (window["deterministic"]["picks"])
    )


def test_missing_historical_data_and_late_drops(trial):
    journal, events = trial
    assert compare(journal)["status"] == "unsupported_grouped_only"
    events.ready[0].delivery = None
    events.ready[6].delivery.invalidated_at = at(1804)
    events.ready[7].delivery.published_at = at(1815)
    events.ready[8].delivery.journal_committed_at = at(1822)
    window = compare(journal, events)["windows"][1]
    assert window["deterministic"]["metrics"] is None
    assert window["all_eligible"]["timing"] == {
        "no_timely_read_evidence": 1,
        "late_or_invalidated": 1,
        "unverified": 1,
    }
    assert window["all_eligible"]["forward_marks"]["60"]["mean_after_fee_bps"] is None
    for r in events.ready:
        r.delivery = None
    assert compare(journal, events)["status"] == "descriptive_only"


def test_delivery_latency_reports_percentiles_only_for_recorded_stages(trial):
    journal, events = trial
    events.ready[6].delivery.commit_to_read_ms = 80
    events.ready[7].delivery.commit_to_read_ms = 300
    events.ready[7].delivery.wake_to_read_ms = 30
    window = compare(journal, events)["windows"][1]
    assert window["all_eligible"]["delivery_latency_ms"] == {
        "commit_to_read_ms": {"samples": 2, "p50": 80, "p95": 300, "p99": 300},
        "wake_to_read_ms": {"samples": 1, "p50": 30, "p95": 30, "p99": 30},
    }
    assert "delivery_latency_ms" not in compare(journal, events)["windows"][0]["all_eligible"]


def test_admission_latency_joins_only_observed_attempt_stages(trial):
    journal, events = trial
    payload = {
        "signal_id": "signal",
        "prepared_at": at(10.050),
        "outbox_claimed_at": at(10.090),
        "guard_at": at(10.100),
        "post_started_at": at(10.120),
    }
    document = journal.model_dump() | {
        "entry_signal_frames": [
            {"iteration_id": "signal", "delivery": {"journal_committed_at": at(10)}}
        ],
        "admission_audit": [
            {"action": "submission.scalp_prepared", "payload": payload},
            {"action": "submission.scalp_ioc", "payload": payload},
            {"action": "submission.scalp_ioc", "payload": payload},
        ],
    }
    statistics = compare(Journal.model_validate(document), events)["admission_latency_ms"]
    assert statistics == {
        "commit_to_guard_ms": {"samples": 1, "p50": 100, "p95": 100, "p99": 100},
        "commit_to_post_ms": {"samples": 1, "p50": 120, "p95": 120, "p99": 120},
        "prepared_to_claim_ms": {"samples": 1, "p50": 40, "p95": 40, "p99": 40},
    }


def test_quote_return_requires_two_matching_marks_and_includes_loss(trial):
    journal, events = trial
    events.marks = [
        Mark(id=i, symbol="ETHUSDT", received_at=at(t), bid=Decimal(99), ask=Decimal(100))
        for i, t in enumerate((1804, 1863, 1864, 2000))
    ]
    marks = compare(journal, events)["windows"][1]["saved_deepseek"]["forward_marks"]
    assert marks["60"]["observations"] == 1
    assert marks["60"]["losses"] == 1
    assert Decimal(marks["60"]["mean_after_fee_bps"]) < -100
    assert marks["180"]["observations"] == 0  # more than 15s beyond horizon


def test_refuse_wrong_scope_duplicates_and_stale_plan(trial):
    journal, events = trial
    with pytest.raises(ValueError, match="scope"):
        compare(journal, events.model_copy(update={"run_id": "other"}))
    with pytest.raises(ValueError, match="Duplicate"):
        compare(journal, events.model_copy(update={"ready": events.ready * 2}))
    journal.control.configuration.selection_windows[1].candidates[0].as_of = at(1801)
    assert compare(journal, events)["windows"][1]["status"] == "unsupported_selection_timeline"
    journal.summary.strategy_ready = 400
    with pytest.raises(ValueError, match="count"):
        compare(journal, events)
