import json
from datetime import timedelta
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal
from uuid import uuid4

import pytest
from pydantic import ValidationError
from scripts.compare_scalp_selection import compare_selection, main
from scripts.scalp_funnel import FunnelInput
from src.domain.autopilot import SCALP_SYMBOLS, AutopilotIteration
from src.domain.scalp_funnel import FunnelRun, HourSelection, build_funnel
from src.infrastructure.persistence.scalp_replay import ScalpReplayArchive
from tests.unit.domain import test_scalping as facts
from tests.unit.scripts.test_scalp_research import input_data


def _poll(archive, run_id, symbol, offset, ask="100.20", *, capture=True, shadow=False):
    at = facts.NOW + timedelta(seconds=offset)
    inputs = input_data(symbol).model_copy(
        update={
            "now": at,
            "book": facts.book(at, ask=Decimal(ask)).model_copy(update={"symbol": symbol}),
            "trades": tuple(
                trade.model_copy(update={"symbol": symbol}) for trade in facts.trades(at)
            ),
        }
    )
    decision = inputs.evaluate().model_dump(mode="json")
    iteration_id = str(uuid4())
    link = (
        archive.write(run_id, iteration_id, "policy", inputs.model_dump_json().encode(), decision)
        if capture
        else {"replayable": False, "reason": "run_storage_limit"}
    )
    return AutopilotIteration(
        iteration_id=iteration_id,
        idempotency_key=iteration_id,
        run_id=run_id,
        symbol=symbol,
        scheduled_at=at,
        status="skipped",
        created_at=at,
        updated_at=at,
        finished_at=at,
        decision=decision,
        action="no_trade" if shadow else decision["action"],
        metadata={"replay": link, "observation_only": shadow},
    )


def _selection(**overrides):
    values = {
        "picks": [
            {"symbol": "XRPUSDT", "strategy": "impulse"},
            {"symbol": "ETHUSDT", "strategy": "rebound"},
        ],
        "ranking": [
            {"symbol": "SOLUSDT", "strategy": "impulse"},
            {"symbol": "ADAUSDT", "strategy": "rebound"},
            {"symbol": "BTCUSDT", "strategy": "impulse"},
        ],
        "model_status": "success",
        "selected_at": facts.NOW - timedelta(seconds=2),
        "reason": "selected",
    }
    return HourSelection.model_validate(values | overrides)


@pytest.fixture
def hour(tmp_path):
    run_id = str(uuid4())
    archive = ScalpReplayArchive(tmp_path)
    rows = [
        _poll(archive, run_id, symbol, 0, capture=symbol != "LINKUSDT", shadow=symbol == "ETHUSDT")
        for symbol in SCALP_SYMBOLS
    ]
    rows.append(_poll(archive, run_id, "ETHUSDT", 5, shadow=True))
    rows.extend(
        [
            _poll(archive, run_id, "SOLUSDT", 60, "100.80"),
            _poll(archive, run_id, "XRPUSDT", 61, "99.95"),
        ]
    )
    window = FunnelInput(
        run=FunnelRun(
            run_id=run_id,
            signal_mode="scalp_demo",
            symbols=SCALP_SYMBOLS,
            started_at=facts.NOW,
            ended_at=facts.NOW + timedelta(hours=1),
            hour_selection=_selection(),
        ),
        iterations=list(reversed(rows)),
    )
    return tmp_path / rows[0].metadata["replay"]["archive"], window


def test_comparison_uses_same_pair_minutes_and_prices_across_four_policies(hour):
    archive, window = hour
    result = compare_selection(archive, window)
    pairs = result["shared_archive"]["pairs"]
    assert pairs["LINKUSDT"]["polls"] == {"iterations": 1, "capture_unavailable": 1}
    assert pairs["ETHUSDT"]["polls"]["observation_only_polls"] == 2
    assert pairs["ETHUSDT"]["polls"]["exact_match"] == 2
    assert pairs["ETHUSDT"]["raw_buy_pair_minutes"] == 1
    assert result["shared_archive"]["observed_pair_minutes"] == 5

    comparisons = result["comparisons"]
    assert {name: part["result"]["buy_pair_minutes"] for name, part in comparisons.items()} == {
        "fixed_btc_eth": 2,
        "all_six": 5,
        "auto_top2": 1,
        "deepseek": 1,
    }
    rank = comparisons["auto_top2"]["result"]
    model = comparisons["deepseek"]["result"]
    assert list(rank["pairs"]) == ["SOLUSDT", "ADAUSDT"]
    assert rank["pairs"]["ADAUSDT"]["buy_pair_minutes"] == 0
    assert model["pairs"]["ETHUSDT"]["buy_pair_minutes"] == 0
    assert rank["forward_returns"]["60"]["positive_after_costs"] == 1
    assert model["forward_returns"]["60"]["positive_after_costs"] == 0
    assert model["forward_returns"]["60"]["available"] == 1
    assert rank["forward_returns"]["180"]["unavailable"] == 1

    sol = next(row for row in window.iterations if row.symbol == "SOLUSDT" and row.action == "buy")
    f = sol.decision["features"]
    quantity = Decimal(f["sellable_base_quantity"])
    dust = Decimal(f["retained_dust_base"])
    entry_price = (Decimal(f["best_ask"]) * Decimal("1.0001")).quantize(
        Decimal("0.01"), rounding=ROUND_CEILING
    )
    assert Decimal(f["entry_price"]) == entry_price
    assert quantity + dust == Decimal(f["base_quantity"]) * Decimal("0.999")
    exit_price = (Decimal("100.79") * Decimal("0.9999")).quantize(
        Decimal("0.01"),
        rounding=ROUND_FLOOR,
    )
    expected = (quantity * Decimal("0.999") + dust) * exit_price - Decimal(f["entry_cost_quote"])
    assert Decimal(rank["forward_returns"]["60"]["mean_net_usdt"]) == expected


def test_both_strategies_include_every_buy_for_the_chosen_pairs(hour):
    archive, window = hour
    window.run.hour_selection = _selection(trade_strategy_mode="both")
    comparisons = compare_selection(archive, window)["comparisons"]
    auto = comparisons["auto_top2"]["result"]
    model = comparisons["deepseek"]["result"]
    assert set(auto["pairs"]) == {"SOLUSDT", "ADAUSDT"}
    assert set(model["pairs"]) == {"XRPUSDT", "ETHUSDT"}
    assert auto["buy_pair_minutes"] == model["buy_pair_minutes"] == 2
    assert model["pairs"]["ETHUSDT"]["strategy"] is None


@pytest.mark.parametrize(
    ("status", "expected"),
    [
        ("success", "abstained"),
        ("provider_error", "provider_error"),
        ("not_requested", "not_requested"),
        (None, "unavailable"),
    ],
)
def test_unavailable_model_is_distinct_from_explicit_abstention(hour, status, expected):
    archive, window = hour
    window.run.hour_selection = _selection(picks=[], model_status=status)
    comparisons = compare_selection(archive, window)["comparisons"]
    assert comparisons["deepseek"]["status"] == expected
    outcome = comparisons["deepseek"]["result"]
    assert (outcome is None) is (status != "success")
    if outcome is not None:
        assert outcome["buy_pair_minutes"] == 0
    assert comparisons["auto_top2"]["result"]["buy_pair_minutes"] == 1


def test_choice_cannot_use_observations_from_before_it_was_made(hour):
    archive, window = hour
    window.run.hour_selection = _selection(selected_at=facts.NOW + timedelta(seconds=1))
    result = compare_selection(archive, window)
    assert result["selection_recorded_before_observations"] is False
    comparisons = result["comparisons"]
    assert comparisons["deepseek"] == {"status": "selection_after_window_start", "result": None}
    assert comparisons["auto_top2"]["status"] == "selection_after_window_start"
    assert comparisons["fixed_btc_eth"]["result"]["buy_pair_minutes"] == 2


def test_optional_selection_is_validated_against_watch_symbols(hour):
    _, window = hour
    with pytest.raises(ValidationError, match="unique watched symbols"):
        FunnelRun.model_validate(window.run.model_dump() | {"symbols": ["BTCUSDT", "ETHUSDT"]})
    with pytest.raises(ValidationError, match="at most 2 items"):
        _selection(picks=[{"symbol": symbol, "strategy": "impulse"} for symbol in SCALP_SYMBOLS])


def test_legacy_two_pair_archive_reports_partial_watch_scope(hour):
    archive, window = hour
    window.run.symbols = ("BTCUSDT", "ETHUSDT")
    window.run.hour_selection = None
    window.iterations = [row for row in window.iterations if row.symbol in window.run.symbols]
    result = compare_selection(archive, window)
    comparisons = result["comparisons"]
    assert comparisons["all_six"]["status"] == "partial_scope"
    assert comparisons["all_six"]["result"]["pairs"]["XRPUSDT"]["observed_pair_minutes"] == 0
    assert comparisons["auto_top2"]["status"] == comparisons["deepseek"]["status"] == "unavailable"


def test_observation_only_does_not_count_as_order_admission_refusal(hour):
    _, window = hour
    report = build_funnel(window.run, window.iterations)
    eth = report["symbols"]["ETHUSDT"]
    assert eth["observation_only_polls"] == 2 and eth["intents"] == 0
    assert eth["stages"]["admission"]["unknown_bars"] == 1


def test_cli_accepts_exported_run_and_records_original_selection(hour, tmp_path, monkeypatch):
    archive, window = hour
    export = tmp_path / "window.json"
    output = tmp_path / "result.json"
    export.write_text(window.model_dump_json(), encoding="utf-8")
    monkeypatch.setattr(
        "sys.argv", ["compare_scalp_selection", str(archive), str(export), "--output", str(output)]
    )
    main()
    report = json.loads(output.read_text(encoding="utf-8"))
    assert report["run"]["hour_selection"]["reason"] == "selected"
    assert report["comparisons"]["all_six"]["result"]["buy_pair_minutes"] == 5
