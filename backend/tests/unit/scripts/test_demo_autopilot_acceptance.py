"""Acceptance must prove cash flow and must not read credentials before opt-in."""

import asyncio
import json
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import NAMESPACE_URL, uuid5

import httpx
import pytest
from scripts import demo_autopilot_acceptance as acceptance
from scripts.demo_autopilot_acceptance import expected_wallet_delta, run
from src.domain.autopilot import SCALP_SYMBOLS
from src.services.trading import order_link_id_for
from src.services.trading.spot_exit import DemoNativeStopProtection


def fills():
    return [
        {
            "environment": "demo",
            "symbol": "ETHUSDT",
            "exec_id": "entry",
            "side": "Buy",
            "qty": "0.0036",
            "price": "2200",
            "fee": "0.0000036",
            "fee_asset": "ETH",
        },
        {
            "environment": "demo",
            "symbol": "ETHUSDT",
            "exec_id": "exit",
            "side": "Sell",
            "qty": "0.00359",
            "price": "2201",
            "fee": "0.00790159",
            "fee_asset": "USDT",
        },
    ]


def test_acceptance_counts_base_buy_fee_and_quote_sell_fee_exactly_once():
    assert expected_wallet_delta(fills()) == {
        "ETH": Decimal("0.0000064"),
        "USDT": Decimal("-0.02631159"),
    }


def test_repeated_execution_cannot_make_wallet_reconciliation_pass():
    observed = fills()
    with pytest.raises(ValueError, match="Duplicate execution"):
        expected_wallet_delta([*observed, observed[0]])


@pytest.mark.parametrize("blocked_attempts", [1, 3])
def test_save_recovers_from_transient_replace_lock_without_losing_latest_evidence(
    tmp_path, monkeypatch, blocked_attempts
):
    path = tmp_path / "evidence.json"
    baseline = {"ETH": "1", "USDT": "100"}
    original = {
        "status": "running",
        "balances_before": baseline,
        "watch_deadline_at": "2026-11-09T11:50:42+00:00",
        "observations": [],
    }
    acceptance.save(path, original, create=True)
    latest = {**original, "observations": [{"state": "monitoring", "trade_cycle_id": "cycle-1"}]}
    original_replace = acceptance.os.replace
    attempts = []

    def sometimes_locked(source, target):
        attempts.append((source, target))
        assert json.loads(source.read_text()) == latest
        assert json.loads(target.read_text()) == original
        if len(attempts) <= blocked_attempts:
            raise PermissionError("Report is temporarily locked.")
        original_replace(source, target)

    sleep = Mock()
    monkeypatch.setattr(acceptance.os, "replace", sometimes_locked)
    monkeypatch.setattr(acceptance.time, "sleep", sleep)
    acceptance.save(path, latest)
    assert len(attempts) == blocked_attempts + 1
    assert [call.args[0] for call in sleep.call_args_list] == [0.05, 0.1, 0.15][:blocked_attempts]
    saved = json.loads(path.read_text())
    assert saved == latest
    assert saved["balances_before"] == baseline
    assert saved["watch_deadline_at"] == original["watch_deadline_at"]
    assert not path.with_suffix(".json.tmp").exists()


def test_save_permanent_replace_lock_raises_and_preserves_original_and_latest_tmp(
    tmp_path, monkeypatch
):
    path = tmp_path / "evidence.json"
    original = {"status": "running", "balances_before": {"ETH": "1", "USDT": "100"}}
    acceptance.save(path, original, create=True)
    original_bytes = path.read_bytes()
    latest = {**original, "observations": [{"state": "completed"}]}
    error = PermissionError("Report remains locked.")
    replace = Mock(side_effect=error)
    sleep = Mock()
    monkeypatch.setattr(acceptance.os, "replace", replace)
    monkeypatch.setattr(acceptance.time, "sleep", sleep)
    with pytest.raises(PermissionError) as observed:
        acceptance.save(path, latest)
    assert observed.value is error
    assert replace.call_count == 4
    assert [call.args[0] for call in sleep.call_args_list] == [0.05, 0.1, 0.15]
    assert path.read_bytes() == original_bytes
    assert json.loads(path.with_suffix(".json.tmp").read_text()) == latest


def test_exclusive_save_never_retries_or_replaces_existing_evidence(tmp_path, monkeypatch):
    path = tmp_path / "evidence.json"
    acceptance.save(path, {"status": "passed"}, create=True)
    original_bytes = path.read_bytes()
    replace, sleep = Mock(), Mock()
    monkeypatch.setattr(acceptance.os, "replace", replace)
    monkeypatch.setattr(acceptance.time, "sleep", sleep)
    with pytest.raises(FileExistsError):
        acceptance.save(path, {"status": "running"}, create=True)
    assert path.read_bytes() == original_bytes
    replace.assert_not_called()
    sleep.assert_not_called()


async def test_no_opt_in_never_reads_credentials_or_uses_network():
    credentials = Mock()
    with pytest.raises(ValueError, match="allow-demo-orders"):
        await run(SimpleNamespace(allow_demo_orders=False, credentials_file=credentials))
    credentials.read_text.assert_not_called()


@pytest.fixture
def clock(monkeypatch):
    clock = SimpleNamespace(seconds=0, origin=datetime(2026, 11, 9, tzinfo=UTC))
    monkeypatch.setattr(acceptance, "now", lambda: clock.origin + timedelta(seconds=clock.seconds))
    monkeypatch.setattr(acceptance.time, "monotonic", lambda: clock.seconds)

    async def sleep(seconds):
        clock.seconds += seconds

    monkeypatch.setattr(acceptance.asyncio, "sleep", sleep)
    return clock


@pytest.fixture
def application(monkeypatch):
    original = httpx.AsyncClient

    def install(handler):
        monkeypatch.setattr(
            acceptance.httpx,
            "AsyncClient",
            lambda **kwargs: original(**kwargs, transport=httpx.MockTransport(handler)),
        )

    return install


def arguments(tmp_path, **overrides):
    credentials = tmp_path / "credentials.json"
    credentials.write_text(json.dumps({"username": "owner", "password": "local-secret"}))
    return SimpleNamespace(
        **{
            "allow_demo_orders": True,
            "resume": False,
            "start": False,
            "base_url": "http://127.0.0.1:5175",
            "credentials_file": credentials,
            "output": tmp_path / "evidence.json",
            "watch_seconds": 60,
            "poll_seconds": 1,
            **overrides,
        }
    )


def status_payload(target="run-1", state="running"):
    return {
        "configured": True,
        "environment": "demo",
        "control": {"environment": "demo", "run_id": target, "status": state},
        "iterations": (
            [
                {
                    "run_id": target,
                    "iteration_id": "iteration-1",
                    "status": "completed",
                    "action": "buy",
                    "order_intent_id": "intent-1",
                    "trade_cycle_id": "cycle-1",
                    "llm_run_id": "llm-1",
                    "metadata": {"source": "real_llm", "executions_complete": True},
                }
            ]
            if state == "completed"
            else []
        ),
    }


def balances_payload(*, after=True):
    before = {"ETH": Decimal("1"), "USDT": Decimal("100")}
    delta = expected_wallet_delta(fills()) if after else {key: Decimal(0) for key in before}
    return {
        "environment": "demo",
        "is_stale": False,
        "items": [
            {"asset": asset, "free": str(amount + delta[asset]), "locked": "0"}
            for asset, amount in before.items()
        ],
    }


def completion_response(request):
    path = request.url.path
    if path == "/api/v1/auth/login":
        return httpx.Response(200, json={"csrf_token": "local-csrf"})
    if path == "/api/v1/autopilot":
        return httpx.Response(200, json=status_payload(state="completed"))
    if path == "/api/v1/account/balances":
        return httpx.Response(200, json=balances_payload())
    if path == "/api/v1/llm/runs/llm-1":
        return httpx.Response(
            200,
            json={
                "run": {
                    "run_id": "llm-1",
                    "environment": "demo",
                    "status": "completed",
                    "input_payload": {"market_source": "bybit_public"},
                    "stages": [{"status": "completed"}] * 6,
                }
            },
        )
    if path == "/api/v1/trades/cycle-1":
        observed = fills()
        return httpx.Response(
            200,
            json={"fills_complete": True, "entry_fills": observed[:1], "exit_fills": observed[1:]},
        )
    raise AssertionError(f"Unexpected application request: {request.method} {path}")


def resume_report(args, clock):
    started = clock.origin - timedelta(seconds=10)
    report = {
        "evidence_version": 1,
        "status": "running",
        "environment": "demo",
        "source": "real_application_autopilot",
        "base_url": args.base_url,
        "started_at": started.isoformat(),
        "watch_seconds": 60,
        "watch_deadline_at": (started + timedelta(seconds=60)).isoformat(),
        "start_requested": True,
        "start_attempt_recorded_at": (started + timedelta(seconds=1)).isoformat(),
        "balances_before_at": started.isoformat(),
        "balances_before": {"ETH": "1", "USDT": "100"},
        "initial": status_payload("old-run", "stopped"),
        "current": status_payload(),
        "run_id": "run-1",
        "observations": [{"at": started.isoformat(), "run_id": "run-1", "state": "running"}],
    }
    acceptance.save(args.output, report)
    return report


@pytest.mark.parametrize(
    "failed_path",
    [
        "/api/v1/autopilot",
        "/api/v1/llm/runs/llm-1",
        "/api/v1/trades/cycle-1",
        "/api/v1/account/balances",
    ],
)
async def test_resume_preserves_baseline_and_retries_reads(
    tmp_path, clock, application, capsys, failed_path
):
    args = arguments(tmp_path, resume=True)
    original = resume_report(args, clock)
    requests = []
    failed = False

    def handler(request):
        nonlocal failed
        requests.append((request.method, request.url.path))
        if request.url.path == failed_path and not failed:
            failed = True
            raise httpx.ReadError("upstream-secret-response", request=request)
        return completion_response(request)

    application(handler)
    assert await run(args) == 0
    report = json.loads(args.output.read_text())
    assert report["status"] == "passed"
    for key in (
        "balances_before",
        "balances_before_at",
        "run_id",
        "started_at",
        "watch_deadline_at",
    ):
        assert report[key] == original[key]
    assert report["wallet_reconciliation"]["actual_delta"] == {
        "ETH": "0.0000064",
        "USDT": "-0.02631159",
    }
    assert report["transient_errors"][0]["error_code"] == "read_transport_error"
    assert report["resume_count"] == 1
    assert all(method == "GET" or path == "/api/v1/auth/login" for method, path in requests)
    assert "upstream-secret-response" not in args.output.read_text()
    assert "upstream-secret-response" not in capsys.readouterr().out


async def test_interrupted_watcher_resumes_the_same_start_and_wallet_baseline(
    tmp_path, clock, application
):
    args = arguments(tmp_path, start=True)
    started = False
    observed = 0
    start_requests = 0

    def interrupted(request):
        nonlocal started, observed, start_requests
        if request.url.path == "/api/v1/autopilot/start":
            on_disk = json.loads(args.output.read_text())
            assert on_disk["start_attempt_recorded_at"]
            assert on_disk["balances_before"] == {"ETH": "1", "USDT": "100"}
            started = True
            start_requests += 1
            return httpx.Response(200, json=status_payload())
        if request.url.path == "/api/v1/autopilot":
            if not started:
                return httpx.Response(200, json=status_payload("old-run", "stopped"))
            observed += 1
            if observed > 2:
                raise asyncio.CancelledError
            return httpx.Response(200, json=status_payload())
        if request.url.path == "/api/v1/account/balances":
            return httpx.Response(200, json=balances_payload(after=False))
        return completion_response(request)

    application(interrupted)
    with pytest.raises(asyncio.CancelledError):
        await run(args)
    interrupted_report = json.loads(args.output.read_text())
    assert interrupted_report["status"] == "running"
    args.start, args.resume = False, True
    application(completion_response)
    assert await run(args) == 0
    report = json.loads(args.output.read_text())
    assert start_requests == 1
    assert report["balances_before"] == interrupted_report["balances_before"]
    assert report["started_at"] == interrupted_report["started_at"]
    assert report["watch_deadline_at"] == interrupted_report["watch_deadline_at"]


@pytest.mark.parametrize("ack_applied", [True, False])
@pytest.mark.parametrize("ack_error", ["transport", 500, 502, 503, 504])
async def test_unknown_start_ack_uses_new_run_readback_and_never_repeats_post(
    tmp_path, clock, application, ack_applied, ack_error
):
    args = arguments(tmp_path, start=True)
    requested = False
    start_requests = 0

    def handler(request):
        nonlocal requested, start_requests
        if request.url.path == "/api/v1/autopilot/start":
            requested = True
            start_requests += 1
            if isinstance(ack_error, int):
                return httpx.Response(ack_error, text="private-upstream-start-response")
            raise httpx.ReadError("unknown-private-upstream", request=request)
        if request.url.path == "/api/v1/autopilot" and not (requested and ack_applied):
            return httpx.Response(200, json=status_payload("old-run", "stopped"))
        if request.url.path == "/api/v1/account/balances" and not requested:
            return httpx.Response(200, json=balances_payload(after=False))
        return completion_response(request)

    application(handler)
    if ack_applied:
        assert await run(args) == 0
    else:
        with pytest.raises(ValueError, match="new_autopilot_run_not_observed"):
            await run(args)
    report = json.loads(args.output.read_text())
    assert start_requests == 1
    assert report["transient_errors"][0]["error_code"] == "start_outcome_unknown"
    assert report["status"] == ("passed" if ack_applied else "failed")


@pytest.mark.parametrize("cross_deadline_at", ["read_return", "status_validation"])
async def test_final_status_cannot_pass_after_the_absolute_deadline(
    tmp_path, clock, application, monkeypatch, cross_deadline_at
):
    args = arguments(tmp_path, resume=True)
    original = resume_report(args, clock)
    status_reads = 0
    original_validation = acceptance.configured_status

    def validation(payload):
        result = original_validation(payload)
        if payload.get("cross_deadline"):
            clock.seconds = 51
        return result

    def handler(request):
        nonlocal status_reads
        if request.url.path == "/api/v1/autopilot":
            status_reads += 1
            if status_reads == 2:
                payload = status_payload(state="completed")
                if cross_deadline_at == "read_return":
                    clock.seconds = 51
                else:
                    payload["cross_deadline"] = True
                return httpx.Response(200, json=payload)
        return completion_response(request)

    monkeypatch.setattr(acceptance, "configured_status", validation)
    application(handler)
    assert await run(args) == 3
    report = json.loads(args.output.read_text())
    assert status_reads == 2
    assert report["status"] == "incomplete"
    assert report["watch_deadline_at"] == original["watch_deadline_at"]
    assert report["balances_before"] == original["balances_before"]
    assert report["wallet_reconciliation"]["passed"] is True
    assert "completed_cycles" not in report


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("evidence_version", None),
        ("status", "failed"),
        ("status", "needs_attention"),
        ("status", "incomplete"),
        ("status", "passed"),
        ("environment", "live"),
        ("source", "synthetic"),
        ("run_id", "other-run"),
        ("watch_seconds", 90000),
        ("watch_deadline_at", None),
        ("balances_before", {"ETH": "NaN", "USDT": "100"}),
        ("balances_before", {"ETH": "Infinity", "USDT": "100"}),
        ("balances_before", {"ETH": "-1", "USDT": "100"}),
        ("balances_before", {"ETH": "1"}),
        ("observations", [{"run_id": "other-run"}]),
    ],
)
async def test_unsafe_resume_preserves_evidence_without_credentials_or_network(
    tmp_path, clock, monkeypatch, field, value
):
    args = arguments(tmp_path, resume=True)
    report = resume_report(args, clock)
    report[field] = deepcopy(value)
    acceptance.save(args.output, report)
    original = args.output.read_bytes()
    args.credentials_file = Mock()
    client = Mock(side_effect=AssertionError("Network is forbidden"))
    monkeypatch.setattr(acceptance.httpx, "AsyncClient", client)
    with pytest.raises(ValueError, match="not safe to resume"):
        await run(args)
    assert args.output.read_bytes() == original
    args.credentials_file.read_text.assert_not_called()
    client.assert_not_called()


async def test_resume_read_failures_stop_at_original_deadline_without_extension(
    tmp_path, clock, application
):
    args = arguments(tmp_path, resume=True, watch_seconds=90000, poll_seconds=60)
    original = resume_report(args, clock)
    clock.seconds = 49
    calls = []

    def unavailable(request):
        calls.append((request.url.path, clock.seconds))
        if request.url.path == "/api/v1/auth/login":
            return completion_response(request)
        raise httpx.ConnectError("unavailable-private-service", request=request)

    application(unavailable)
    assert await run(args) == 3
    report = json.loads(args.output.read_text())
    assert clock.seconds == 50
    assert report["status"] == "incomplete"
    assert report["observation_outcome"] == "observation_deadline"
    assert report["started_at"] == original["started_at"]
    assert report["watch_seconds"] == original["watch_seconds"]
    assert report["watch_deadline_at"] == original["watch_deadline_at"]
    assert report["balances_before"] == original["balances_before"]
    assert all(at < 50 for _, at in calls)


async def test_expired_resume_never_reads_credentials_or_uses_network(tmp_path, clock, monkeypatch):
    args = arguments(tmp_path, resume=True)
    resume_report(args, clock)
    clock.seconds = 51
    args.credentials_file = Mock()
    client = Mock(side_effect=AssertionError("Network is forbidden"))
    monkeypatch.setattr(acceptance.httpx, "AsyncClient", client)
    assert await run(args) == 3
    assert json.loads(args.output.read_text())["status"] == "incomplete"
    args.credentials_file.read_text.assert_not_called()
    client.assert_not_called()


@pytest.mark.parametrize("changed_on_final_check", [False, True])
async def test_run_change_cannot_be_accepted(tmp_path, clock, application, changed_on_final_check):
    args = arguments(tmp_path, resume=True)
    resume_report(args, clock)
    status_reads = 0

    def handler(request):
        nonlocal status_reads
        if request.url.path == "/api/v1/autopilot":
            status_reads += 1
            if not changed_on_final_check or status_reads > 1:
                return httpx.Response(200, json=status_payload("other-run", "completed"))
        return completion_response(request)

    application(handler)
    with pytest.raises(ValueError, match="autopilot_run_changed"):
        await run(args)
    report = json.loads(args.output.read_text())
    assert report["status"] == "failed"
    assert report["error_code"] == "autopilot_run_changed"
    assert report["run_id"] == "run-1"


@pytest.mark.parametrize("resume", [False, True])
async def test_existing_output_or_resume_start_conflict_never_starts_again(
    tmp_path, clock, monkeypatch, resume
):
    args = arguments(tmp_path, resume=resume, start=True)
    resume_report(args, clock)
    original = args.output.read_bytes()
    args.credentials_file = Mock()
    client = Mock(side_effect=AssertionError("Network is forbidden"))
    monkeypatch.setattr(acceptance.httpx, "AsyncClient", client)
    with pytest.raises((ValueError, FileExistsError)):
        await run(args)
    assert args.output.read_bytes() == original
    args.credentials_file.read_text.assert_not_called()
    client.assert_not_called()


async def test_service_restart_reauthenticates_and_does_not_print_upstream_errors(
    tmp_path, clock, application, capsys
):
    args = arguments(tmp_path, resume=True)
    resume_report(args, clock)
    status_reads = 0
    logins = 0

    def handler(request):
        nonlocal status_reads, logins
        if request.url.path == "/api/v1/auth/login":
            logins += 1
        if request.url.path == "/api/v1/autopilot":
            status_reads += 1
            if status_reads == 1:
                return httpx.Response(503, text="upstream-private-message")
            if status_reads == 2:
                return httpx.Response(401, text="private-session-data")
            payload = status_payload(state="paused")
            payload["control"]["last_error"] = "secret-upstream-error"
            return httpx.Response(200, json=payload)
        return completion_response(request)

    application(handler)
    assert await run(args) == 2
    report = json.loads(args.output.read_text())
    assert logins == 2
    assert report["status"] == "needs_attention"
    assert {item["error_code"] for item in report["transient_errors"]} == {
        "read_http_unavailable",
        "application_session_expired",
    }
    output = capsys.readouterr().out
    assert "upstream-private-message" not in output
    assert "private-session-data" not in output
    assert "secret-upstream-error" not in output


def scalp_status_payload(*, strategy="impulse", state="completed"):
    payload = status_payload(state="completed")
    policy = {
        "signal_mode": "scalp_demo",
        "symbol": "ETHUSDT",
        "target_notional": "8",
        "max_entry_notional": "10",
        "max_price_deviation_percent": "0.1",
        "scalp": {
            "ttl_seconds": 10,
            "max_candle_age_seconds": 75,
            "max_book_age_seconds": 3,
            "max_spread_bps": "3",
            "min_net_target_bps": "8",
            "exit_slippage_bps": "1",
            "impulse_volume_multiple": "1.5",
            "rebound_volume_multiple": "1.2",
            "rebound_decline_bps": "30",
        },
    }
    payload["policy"] = policy
    payload["control"].update(configuration=deepcopy(policy), status=state)
    item = payload["iterations"][0]
    original = {
        "quote_notional": "7.92",
        "entry_price": "2200",
        "base_quantity": "0.0036",
        "stop_loss": "2196.7",
        "take_profit": "2207.7",
    }
    features = {
        "symbol": "ETHUSDT",
        "atr14": "2.2",
        "atr_bps": "10",
        "ema20": "2195",
        "volume_multiple": "1.6",
        "impulse": strategy == "impulse",
        "rebound": strategy == "rebound",
        "prior5_change_bps": "-35",
        "signal_bar_open_time": "2026-11-08T23:58:00+00:00",
        "signal_bar_closed_at": "2026-11-08T23:59:00+00:00",
        "book_source_at": "2026-11-08T23:59:49+00:00",
        "book_received_at": "2026-11-08T23:59:49.800000+00:00",
        "best_bid": "2199.7",
        "best_ask": "2199.8",
        "spread_bps": "0.4546",
        "net_target_bps": "13",
        "entry_cost_quote": "7.92",
        **{key: value for key, value in original.items() if key != "quote_notional"},
    }
    decision = {
        "action": "buy",
        "strategy": strategy,
        "as_of": "2026-11-08T23:59:50+00:00",
        "valid_until": "2026-11-09T00:00:00+00:00",
        "reason_codes": [],
        "features": features,
        "proposed_trade": original,
    }
    item.update(
        environment="demo",
        symbol="ETHUSDT",
        llm_run_id=None,
        snapshot_id=None,
        decision=decision,
        metadata={
            "source": "scalp_v1",
            "market_source": "bybit_public",
            "signal_id": "iteration-1",
            "strategy": strategy,
            "features": deepcopy(features),
            "executions_complete": True,
            "signal_bar_open_time": features["signal_bar_open_time"],
            "observed_at": decision["as_of"],
            "protection_mode": "native_sl_app_tp",
        },
        proposal={
            "symbol": "ETHUSDT",
            "side": "Buy",
            "order_type": "Limit",
            "time_in_force": "IOC",
            "order_filter": "Order",
            "qty": "0.0036",
            "price": "2200",
            "order_link_id": None,
            "admission_guard": {
                "source": "scalp_v1",
                "signal_id": "iteration-1",
                "llm_run_id": None,
                "valid_until": decision["valid_until"],
                "entry_price": "2200",
                "stop_loss": "2196.7",
                "take_profit": "2207.7",
                "max_price_deviation_percent": "0.1",
                "max_market_age_seconds": 3,
                "max_spread_bps": "3",
                "min_net_target_bps": "8",
                "exit_slippage_bps": "1",
            },
        },
    )
    if state != "completed":
        payload["iterations"] = []
    return payload


def scalp_trade_detail(payload):
    item = payload["iterations"][0]
    request = deepcopy(item["proposal"])
    request["order_link_id"] = "generated-entry-link"
    observed = fills()
    observed[0]["exchange_time"] = "2026-11-08T23:59:51+00:00"
    observed[1]["exchange_time"] = "2026-11-08T23:59:59+00:00"
    return {
        "cycle": {"trade_cycle_id": "cycle-1", "environment": "demo", "symbol": "ETHUSDT"},
        "fills_complete": True,
        "entry_fills": observed[:1],
        "exit_fills": observed[1:],
        "orders": [{"intent_id": "intent-1", "environment": "demo", "request": request}],
        "protection": [{"entry_id": "generated-entry-link", "state": "PROTECTED"}],
    }


def book_status_payload(*, exchange_skew_ms=0):
    payload = scalp_status_payload()
    policy = payload["policy"]
    policy.update(
        all_strategy_demo=True,
        selection_mode="llm",
        selection_review_seconds=1800,
        max_run_seconds=3600,
        watch_symbols=["ETHUSDT"],
        rank_fallback_on_abstain=True,
    )
    started = datetime(2026, 11, 8, 23, 0, tzinfo=UTC)
    as_of = started + timedelta(seconds=5)
    exchange_offset = timedelta(milliseconds=exchange_skew_ms)
    signal_at = as_of - timedelta(milliseconds=50 if exchange_skew_ms else 30)
    exchange_at = as_of - timedelta(milliseconds=30) + exchange_offset
    expires = as_of + timedelta(milliseconds=1950)
    setup = f"orderbook_imbalance:ETHUSDT:{exchange_at.isoformat()}:101:220"
    item = payload["iterations"][0]
    key = f"autopilot:l2:{item['run_id']}:{uuid5(NAMESPACE_URL, f'ETHUSDT:{setup}').hex}"
    signal_id = str(uuid5(NAMESPACE_URL, key))
    entry_link = order_link_id_for(key)
    first = {
        "window_status": "resolved",
        "window_index": 0,
        "boundary_at": started.isoformat(),
        "activated_at": started.isoformat(),
        "model_status": "success",
        "reason": "abstain",
        "picks": [],
        "fallback_picks": [{"symbol": "ETHUSDT", "strategy": "orderbook_imbalance"}],
    }
    boundary = started + timedelta(minutes=30)
    second = {
        **first,
        "window_index": 1,
        "boundary_at": boundary.isoformat(),
        "activated_at": (boundary + timedelta(seconds=1)).isoformat(),
        "fallback_picks": [],
    }
    payload["control"].update(
        started_at=started.isoformat(),
        configuration_hash="book-hash",
        configuration={
            **deepcopy(policy),
            "selection_windows": [first, second],
            "hour_selection": second,
        },
        status="stopped",
        last_error="pilot_time_limit",
    )
    item.update(iteration_id=signal_id, idempotency_key=key, trade_cycle_id=f"tc-{entry_link}")
    decision = item["decision"]
    decision.update(
        strategy="orderbook_imbalance", as_of=as_of.isoformat(), valid_until=expires.isoformat()
    )
    del decision["features"], decision["reason_codes"]
    item["proposal"]["admission_guard"].update(
        signal_id=signal_id,
        valid_until=expires.isoformat(),
        flow_window_start=(as_of - timedelta(seconds=5)).isoformat(),
        max_market_age_seconds="0.5",
    )
    item["metadata"].update(
        signal_id=signal_id,
        strategy="orderbook_imbalance",
        order_link_id=entry_link,
        observed_at=as_of.isoformat(),
        selection_window_index=0,
        expected_strategy_setup=setup,
        strategy_setup_id=setup,
        strategy_signal_at=signal_at.isoformat(),
        strategy_published_at=(as_of + timedelta(milliseconds=50)).isoformat(),
        strategy_tick_size="0.1",
        strategy_evaluation={
            "symbol": "ETHUSDT",
            "strategy_id": "orderbook_imbalance",
            "status": "ready",
            "direction": "LONG",
            "evaluated_at": as_of.isoformat(),
            "expires_at": expires.isoformat(),
            "setup_id": setup,
            "reason_codes": ["BOOK_PRESSURE_CONFIRMED"],
            "features": {"book_age_basis": "exchange", "book_receive_age_ms": 50},
            "proposed_entry": "2200",
            "proposed_stop": "2196.7",
            "proposed_target": "2207.7",
        },
    )
    if exchange_skew_ms:
        item["metadata"].update(
            strategy_book_exchange_at=exchange_at.isoformat(),
            strategy_book_exchange_as_of=(as_of + exchange_offset).isoformat(),
            strategy_book_received_at=signal_at.isoformat(),
        )
    del item["metadata"]["features"], item["metadata"]["signal_bar_open_time"]
    return payload


def book_trade_detail(payload):
    item = payload["iterations"][0]
    link = item["metadata"]["order_link_id"]
    detail = scalp_trade_detail(payload)
    detail["cycle"]["trade_cycle_id"] = item["trade_cycle_id"]
    detail["orders"][0]["order_link_id"] = link
    at = datetime.fromisoformat(item["decision"]["as_of"])
    detail["entry_fills"][0].update(
        order_id="buy-id", exchange_time=(at + timedelta(seconds=1)).isoformat()
    )
    detail["exit_fills"][0]["exchange_time"] = (at + timedelta(seconds=6)).isoformat()
    entry = {
        "order_link_id": link,
        "order_id": "buy-id",
        "symbol": "ETHUSDT",
        "environment": "demo",
        "side": "Buy",
        "status": "FILLED",
        "filled_qty": "0.0036",
    }
    stop = {
        **entry,
        "order_link_id": DemoNativeStopProtection.link(link),
        "order_id": "stop-id",
        "side": "Sell",
        "status": "CANCELED",
        "order_filter": "tpslOrder",
        "trigger_price": "2196.7",
    }
    detail["exchange_orders"] = [entry]
    detail["protection"] = [
        {
            "entry_id": link,
            "environment": "demo",
            "association_verified": True,
            "evidence_reference": DemoNativeStopProtection.provenance(link),
            "protection_order_ids": ["stop-id"],
        }
    ]
    return detail, stop


@pytest.mark.parametrize("damage", ["setup", "deadline", "window", "proof"])
def test_orderbook_acceptance_rejects_replaced_provenance_and_protection(damage):
    payload = book_status_payload()
    item = payload["iterations"][0]
    evidence = acceptance.completed_source_evidence(payload, item)
    assert evidence["setup_id"] == item["metadata"]["strategy_setup_id"]
    if damage == "proof":
        detail, stop = book_trade_detail(payload)
        detail["protection"][0]["association_verified"] = False
        with pytest.raises(acceptance.AcceptanceError, match="scalp_execution_evidence_incomplete"):
            acceptance.scalp_execution_evidence(item, detail, native_stop_order=stop)
        return
    if damage == "setup":
        item["metadata"]["expected_strategy_setup"] = "different-setup"
    elif damage == "deadline":
        item["decision"]["valid_until"] = "2026-11-08T23:00:10+00:00"
    else:
        item["metadata"]["selection_window_index"] = 1
    with pytest.raises(acceptance.AcceptanceError, match="real_orderbook_evidence_incomplete"):
        acceptance.completed_source_evidence(payload, item)


@pytest.mark.parametrize("exchange_skew_ms", [0, 650])
def test_orderbook_acceptance_reports_confirmed_partial_ioc(exchange_skew_ms):
    payload = book_status_payload(exchange_skew_ms=exchange_skew_ms)
    item = payload["iterations"][0]
    assert acceptance.completed_source_evidence(payload, item)["strategy"] == "orderbook_imbalance"
    detail, stop = book_trade_detail(payload)
    detail["exchange_orders"][0].update(status="CANCELED", filled_qty="0.003")
    detail["entry_fills"][0].update(qty="0.003", fee="0.000003")
    detail["exit_fills"][0]["qty"] = "0.00299"
    result = acceptance.scalp_execution_evidence(item, detail, native_stop_order=stop)
    assert result["ioc_outcome"] == "partial_fill"


@pytest.mark.parametrize("operator_stop", [False, True])
async def test_orderbook_watcher_follows_review_and_drains_after_stop(
    tmp_path, clock, application, operator_stop
):
    args = arguments(tmp_path, start=True)
    finished = book_status_payload()
    if operator_stop:
        finished["control"]["last_error"] = None
    item = finished["iterations"][0]
    detail, stop = book_trade_detail(finished)
    running = deepcopy(finished)
    config = running["control"]["configuration"]
    config["selection_windows"].pop()
    config["hour_selection"] = config["selection_windows"][0]
    running["control"].update(status="running", last_error=None)
    running["iterations"] = [dict(item, status="monitoring")]
    draining = deepcopy(finished)
    draining["iterations"] = running["iterations"]
    started = False
    status_reads = login_calls = 0

    def handler(request):
        nonlocal status_reads, login_calls, started
        path = request.url.path
        if path == "/api/v1/auth/login":
            login_calls += 1
            return httpx.Response(200, json={"csrf_token": "fixture-csrf"})
        if path == "/api/v1/autopilot/start":
            started = True
            return httpx.Response(200)
        if path == "/api/v1/autopilot":
            if not started:
                initial = deepcopy(running)
                initial["control"]["run_id"] = "previous-run"
                return httpx.Response(200, json=initial)
            status_reads += 1
            if status_reads == 2:
                return httpx.Response(429, headers={"Retry-After": "3"})
            state = running if status_reads < 3 else draining if status_reads == 3 else finished
            return httpx.Response(200, json=state)
        if path == "/api/v1/account/balances":
            return httpx.Response(200, json=balances_payload(after=started))
        if path == f"/api/v1/trades/{item['trade_cycle_id']}":
            return httpx.Response(200, json=detail)
        if path == f"/api/v1/orders/{stop['order_link_id']}":
            return httpx.Response(200, json={"item": {"order": stop}})
        raise AssertionError(path)

    application(handler)
    assert await run(args) == 0
    evidence = json.loads(args.output.read_text())
    assert status_reads >= 5 and login_calls == 1 and clock.seconds >= 3
    assert evidence["stop_reason"] == ("operator_stop" if operator_stop else "pilot_time_limit")
    assert evidence["wallet_reconciliation"]["passed"]
    assert evidence["latency_review"]["signals"][0]["native_stop_order_id"] == "stop-id"
    assert evidence["observations"][-1]["selection_windows"][1]["window_index"] == 1


@pytest.mark.parametrize(
    ("case", "outcome"),
    [
        ("no_trade", "no_trade_signal_observed"),
        ("expired", "admission_expired"),
        ("no_fill", "ioc_no_fill"),
        ("local_only", "terminal_no_exchange_proof"),
        ("preflight_rejected", "entry_pre_post_rejected"),
        ("preflight_deferred", "terminal_no_exchange_proof"),
        ("guard_rejected", "entry_pre_post_rejected"),
        ("guard_has_post", "terminal_no_exchange_proof"),
        ("other_signal", "terminal_no_exchange_proof"),
        ("post_outcome_unknown", "ioc_submission_outcome_unknown"),
    ],
)
async def test_orderbook_watcher_reports_why_no_cycle_was_accepted(
    tmp_path, clock, application, case, outcome
):
    args = arguments(tmp_path)
    payload = book_status_payload()
    item = payload["iterations"][0]
    item.update(status="skipped", trade_cycle_id=None)
    is_ioc = case not in {"no_trade", "expired"}
    item["reason_codes"] = ["entry_terminal_without_fills"] if is_ioc else ["PROPOSAL_EXPIRED"]
    if not is_ioc:
        item["order_intent_id"] = None
    if case == "no_trade":
        payload["iterations"] = []
    link = item["metadata"]["order_link_id"]
    order = {
        "intent_id": "intent-1",
        "order_link_id": link,
        "status": "CANCELED" if case == "no_fill" else "REJECTED",
        "request": item["proposal"],
        "confirmed_filled_qty": "0",
        "executions_complete": True,
        "order": {
            "environment": "demo",
            "order_link_id": link,
            "order_id": "cancelled-ioc" if case == "no_fill" else None,
            "symbol": "ETHUSDT",
            "side": "Buy",
            "status": "CANCELED" if case == "no_fill" else "REJECTED",
            "filled_qty": "0",
        },
    }
    at = "2026-03-17T06:00:00+00:00"
    events = []
    if case in {"preflight_rejected", "preflight_deferred"}:
        events.append(
            {
                "action": f"submission.{case}",
                "created_at": at,
                "payload": {
                    "environment": "demo",
                    "intent_id": "intent-1",
                    "reason": "PROPOSAL_EXPIRED",
                    "retryable": case == "preflight_deferred",
                },
            }
        )
    if case in {"guard_rejected", "guard_has_post", "other_signal", "post_outcome_unknown"}:
        events.append(
            {
                "action": "submission.scalp_ioc",
                "created_at": at,
                "payload": {
                    "environment": "demo",
                    "intent_id": "intent-1",
                    "order_link_id": link,
                    "iteration_id": item["iteration_id"],
                    "signal_id": "other" if case == "other_signal" else item["iteration_id"],
                    "symbol": item["symbol"],
                    "outcome": "unknown" if case == "post_outcome_unknown" else "guard_rejected",
                    "code": "BALANCE_UNVERIFIED",
                    "post_started_at": at
                    if case in {"guard_has_post", "post_outcome_unknown"}
                    else None,
                    "outbox_claimed_at": at,
                    "journal_revision_checked_at": at,
                    "risk_journal_version": 391,
                    "claim_journal_version": 393,
                    "transport_journal_version": 394,
                    "admission_ms": {"transport_journal_check": 2.5},
                },
            }
        )
    login_calls = order_reads = audit_reads = 0

    def handler(request):
        nonlocal login_calls, order_reads, audit_reads
        path = request.url.path
        if path == "/api/v1/auth/login":
            login_calls += 1
            if login_calls == 1:
                return httpx.Response(429, headers={"Retry-After": "2"})
            return httpx.Response(200, json={"csrf_token": "fixture-csrf"})
        if path == "/api/v1/autopilot":
            return httpx.Response(200, json=payload)
        if path == "/api/v1/account/balances":
            return httpx.Response(200, json=balances_payload(after=False))
        if path == f"/api/v1/orders/{link}":
            order_reads += 1
            return httpx.Response(
                200, json={"environment": "demo", "item": order, "fills": [], "trade_cycle": None}
            )
        if path == "/api/v1/events":
            audit_reads += 1
            assert request.url.params["limit"] == "100"
            return httpx.Response(200, json={"environment": "demo", "items": events})
        raise AssertionError(path)

    application(handler)
    assert await run(args) == 2
    evidence = json.loads(args.output.read_text())
    assert evidence["status"] == "needs_attention"
    assert evidence["observation_outcome"] == outcome
    assert login_calls == 2 and clock.seconds == 2
    assert order_reads == int(is_ioc)
    assert audit_reads == int(is_ioc and case != "no_fill")
    if is_ioc:
        result = evidence["ioc_outcomes"][item["iteration_id"]]
        assert evidence["ioc_outcome_counts"] == {result["ioc_outcome"]: 1}
        if case == "guard_rejected":
            assert result["stage"] == "final_guard"
            assert result["reason"] == "BALANCE_UNVERIFIED"
            assert result["evidence"] == {
                "outbox_claimed_at": at,
                "journal_revision_checked_at": at,
                "journal_revision_check_ms": 2.5,
                "risk_journal_version": 391,
                "claim_journal_version": 393,
                "transport_journal_version": 394,
            }
        if case == "preflight_rejected":
            assert result["stage"] == "outbox_preflight"
            assert result["reason"] == "PROPOSAL_EXPIRED"


@pytest.mark.parametrize("resolution", ["deadline", "canceled", "already_acknowledged"])
async def test_orderbook_watcher_records_unacknowledged_post_while_monitoring(
    tmp_path, clock, application, resolution
):
    args = arguments(tmp_path, watch_seconds=3)
    pending = book_status_payload()
    item = pending["iterations"][0]
    item.update(status="monitoring", trade_cycle_id=None, reason_codes=[])
    resolved = deepcopy(pending)
    resolved["iterations"][0].update(
        status="skipped", reason_codes=["entry_terminal_without_fills"]
    )
    signal_id, link = item["iteration_id"], item["metadata"]["order_link_id"]
    attempted_at = item["decision"]["as_of"]
    event = {
        "action": "submission.scalp_ioc",
        "payload": {
            "environment": "demo",
            "intent_id": item["order_intent_id"],
            "order_link_id": link,
            "iteration_id": signal_id,
            "signal_id": signal_id,
            "symbol": item["symbol"],
            "outcome": "unknown",
            "code": "TransportError",
            "post_started_at": attempted_at,
        },
    }
    audit_reads = []

    def handler(request):
        path = request.url.path
        if path == "/api/v1/auth/login":
            return httpx.Response(200, json={"csrf_token": "fixture-csrf"})
        assert request.method == "GET"
        terminal = resolution == "canceled" and clock.seconds >= 2
        if path == "/api/v1/autopilot":
            return httpx.Response(200, json=resolved if terminal else pending)
        if path == "/api/v1/account/balances":
            return httpx.Response(200, json=balances_payload(after=False))
        if path == "/api/v1/events":
            assert request.url.params["limit"] == "100"
            audit_reads.append(clock.seconds)
            assert json.loads(args.output.read_text()).get("ioc_outcomes", {}) == {}
            items = [event] if clock.seconds >= 1 else []
            return httpx.Response(200, json={"environment": "demo", "items": items})
        if path == f"/api/v1/orders/{link}":
            if resolution != "already_acknowledged" and clock.seconds == 2:
                previous = json.loads(args.output.read_text())["ioc_outcomes"][signal_id]
                assert previous["ioc_outcome"] == "post_outcome_unknown"
                assert previous["post_started_at"] == attempted_at
            exchange = (
                {
                    "environment": "demo",
                    "order_link_id": link,
                    "order_id": "reconciled-ioc",
                    "symbol": item["symbol"],
                    "side": "Buy",
                    "status": "CANCELED" if terminal else "ACKNOWLEDGED",
                    "filled_qty": "0",
                }
                if terminal or resolution == "already_acknowledged"
                else None
            )
            order = {
                "intent_id": item["order_intent_id"],
                "order_link_id": link,
                "status": exchange["status"] if exchange else "UNKNOWN_SUBMISSION",
                "request": item["proposal"],
                "confirmed_filled_qty": "0",
                "executions_complete": True,
                "order": exchange,
            }
            return httpx.Response(
                200, json={"environment": "demo", "item": order, "fills": [], "trade_cycle": None}
            )
        raise AssertionError(path)

    application(handler)
    assert await run(args) == (2 if resolution == "canceled" else 3)
    report = json.loads(args.output.read_text())
    if resolution == "already_acknowledged":
        assert audit_reads == []
        assert report["ioc_outcomes"] == {}
        return
    assert audit_reads == [0, 1]
    expected = "no_fill" if resolution == "canceled" else "post_outcome_unknown"
    assert report["ioc_outcome_counts"] == {expected: 1}
    assert report["ioc_outcomes"][signal_id]["ioc_outcome"] == expected
    outcome = "ioc_no_fill" if resolution == "canceled" else "observation_deadline"
    assert report["observation_outcome"] == outcome


def scalp_resume_report(args, clock):
    report = resume_report(args, clock)
    report["current"] = scalp_status_payload(state="running")
    report["watch_seconds"] = 120
    report["watch_deadline_at"] = (
        acceptance.timestamp(report["started_at"]) + timedelta(seconds=120)
    ).isoformat()
    acceptance.save(args.output, report)
    return report


def replace_field(payload, path, value):
    current = payload
    for key in path[:-1]:
        current = current[key]
    current[path[-1]] = value


@pytest.mark.parametrize("strategy", ["impulse", "rebound"])
def test_persisted_scalp_signal_is_source_specific_and_validation_is_pure(strategy):
    payload = scalp_status_payload(strategy=strategy)
    original = deepcopy(payload)
    item = payload["iterations"][0]
    evidence = acceptance.completed_source_evidence(payload, item)
    assert evidence["signal_id"] == item["iteration_id"]
    assert evidence["decision"] == item["decision"]
    assert evidence["source"] == "scalp_v1"
    assert item["llm_run_id"] is None and item["snapshot_id"] is None
    assert payload == original


@pytest.mark.parametrize(
    "case",
    [
        "impulse",
        "rebound",
        "different_current_policy",
        "different_recorded_window",
        "missing_high",
        "missed_breakout",
        "bad_predicate",
        "bad_legacy_predicate",
        "outside_five",
    ],
)
def test_watcher_checks_actual_breakout_window_and_preserves_legacy_evidence(case):
    payload = scalp_status_payload(strategy="rebound" if case == "rebound" else "impulse")
    payload["policy"]["scalp"]["impulse_breakout_bars"] = (
        5 if case == "different_current_policy" else 3
    )
    payload["control"]["configuration"]["scalp"]["impulse_breakout_bars"] = 3
    item = payload["iterations"][0]
    features = item["decision"]["features"]
    features.update(
        signal_bar_close="2200",
        impulse_breakout_bars=4 if case == "different_recorded_window" else 3,
        impulse_breakout_high=(
            "2202" if case in ("rebound", "missed_breakout", "outside_five") else "2198"
        ),
        previous5_high="2201" if case == "outside_five" else "2203",
        candle_predicates={
            "impulse_breakout_previous_window_high": case
            not in ("rebound", "missed_breakout", "outside_five", "bad_predicate"),
            "impulse_breakout_previous5_high": case == "bad_legacy_predicate",
        },
    )
    if case == "missing_high":
        del features["impulse_breakout_high"]
    item["metadata"]["features"] = deepcopy(features)
    if case in ("impulse", "rebound"):
        evidence = acceptance.completed_source_evidence(payload, item)
        assert evidence["decision"]["features"]["impulse_breakout_bars"] == 3
        assert evidence["decision"]["features"]["previous5_high"] == "2203"
    else:
        with pytest.raises(acceptance.AcceptanceError, match="real_scalp_evidence_incomplete"):
            acceptance.completed_source_evidence(payload, item)


@pytest.mark.parametrize(
    ("path", "value"),
    [
        (("metadata", "source"), "real_llm"),
        (("metadata", "market_source"), "preview"),
        (("metadata", "signal_id"), "different-observation"),
        (("metadata", "features", "atr14"), "3"),
        (("metadata", "executions_complete"), False),
        (("metadata", "strategy"), "rebound"),
        (("llm_run_id",), "fabricated-model-run"),
        (("environment",), "live"),
        (("proposal", "time_in_force"), "GTC"),
        (("proposal", "qty"), "0.004"),
        (("proposal", "admission_guard", "signal_id"), "other-signal"),
        (("proposal", "admission_guard", "max_market_age_seconds"), 120),
        (("proposal", "admission_guard", "stop_loss"), "2201"),
        (("decision", "proposed_trade", "quote_notional"), "8"),
        (("decision", "reason_codes"), ["scalp_signal_expired"]),
    ],
)
def test_scalp_acceptance_rejects_substituted_source_risk_and_order_evidence(path, value):
    payload = scalp_status_payload()
    replace_field(payload["iterations"][0], path, value)
    with pytest.raises(acceptance.AcceptanceError, match="real_scalp_evidence_incomplete"):
        acceptance.completed_source_evidence(payload, payload["iterations"][0])


@pytest.mark.parametrize("missing", ["decision", "proposal", "metadata"])
def test_scalp_acceptance_requires_the_persisted_original_signal(missing):
    payload = scalp_status_payload()
    del payload["iterations"][0][missing]
    with pytest.raises(acceptance.AcceptanceError, match="real_scalp_evidence_incomplete"):
        acceptance.completed_source_evidence(payload, payload["iterations"][0])


@pytest.mark.parametrize(
    ("path", "value"),
    [
        (("strategy",), "news_sentiment"),
        (("features", "atr14"), "NaN"),
        (("features", "volume_multiple"), "1.1"),
        (("features", "net_target_bps"), "7.99"),
        (("features", "book_source_at"), "2026-11-08T23:59:46+00:00"),
        (("features", "book_source_at"), "2026-11-08T23:59:51+00:00"),
        (("as_of",), "2026-11-08T23:59:50"),
        (("valid_until",), "2026-11-08T23:59:50+00:00"),
        (("valid_until",), "2026-11-09T00:00:01+00:00"),
    ],
)
def test_scalp_acceptance_checks_coherent_strategy_and_time_tampering(path, value):
    payload = scalp_status_payload()
    item = payload["iterations"][0]
    replace_field(item["decision"], path, value)
    # Matching copies do not turn an invalid source observation into valid evidence.
    item["metadata"].update(
        features=deepcopy(item["decision"]["features"]),
        strategy=item["decision"]["strategy"],
        observed_at=item["decision"]["as_of"],
    )
    item["proposal"]["admission_guard"]["valid_until"] = item["decision"]["valid_until"]
    with pytest.raises(acceptance.AcceptanceError, match="real_scalp_evidence_incomplete"):
        acceptance.completed_source_evidence(payload, item)


def test_scalp_acceptance_rejects_future_closed_bar_and_policy_guard_disagreement():
    payload = scalp_status_payload()
    item = payload["iterations"][0]
    for copy in (item["decision"]["features"], item["metadata"]["features"]):
        copy.update(
            signal_bar_open_time="2026-11-09T00:00:00+00:00",
            signal_bar_closed_at="2026-11-09T00:01:00+00:00",
        )
    item["metadata"]["signal_bar_open_time"] = item["decision"]["features"]["signal_bar_open_time"]
    with pytest.raises(acceptance.AcceptanceError):
        acceptance.completed_source_evidence(payload, item)
    payload = scalp_status_payload()
    payload["policy"]["scalp"]["max_book_age_seconds"] = 4
    with pytest.raises(acceptance.AcceptanceError):
        acceptance.completed_source_evidence(payload, payload["iterations"][0])


@pytest.mark.parametrize("late_entry", [False, True])
async def test_scalp_resume_uses_market_signal_and_real_fills_without_a_phantom_llm(
    tmp_path, clock, application, late_entry
):
    args = arguments(tmp_path, resume=True)
    baseline = scalp_resume_report(args, clock)
    payload = scalp_status_payload()
    detail = scalp_trade_detail(payload)
    if late_entry:
        detail["entry_fills"][0]["exchange_time"] = "2026-11-09T00:00:01+00:00"
        detail["exit_fills"][0]["exchange_time"] = "2026-11-09T00:00:02+00:00"
    requests = []

    def handler(request):
        requests.append((request.method, request.url.path))
        if request.url.path == "/api/v1/autopilot":
            return httpx.Response(200, json=payload)
        if request.url.path == "/api/v1/trades/cycle-1":
            return httpx.Response(200, json=detail)
        assert "/llm/" not in request.url.path
        return completion_response(request)

    application(handler)
    assert await run(args) == 0
    report = json.loads(args.output.read_text())
    assert report["status"] == "passed"
    assert report["llm_runs"] == []
    assert report["market_signals"][0]["decision"] == payload["iterations"][0]["decision"]
    assert report["trade_details"] == [detail]
    assert report["wallet_reconciliation"]["passed"] is True
    assert report["latency_review"]["status"] == ("needs_attention" if late_entry else "recorded")
    assert report["latency_review"]["signals"][0]["late_entry"] is late_entry
    assert report["balances_before"] == baseline["balances_before"]
    assert report["watch_deadline_at"] == baseline["watch_deadline_at"]
    assert all(method == "GET" or path == "/api/v1/auth/login" for method, path in requests)


@pytest.mark.parametrize("failure", ["entry", "exit", "incomplete", "wallet", "guard"])
async def test_scalp_signal_alone_cannot_pass_without_matching_execution_and_wallet(
    tmp_path, clock, application, failure
):
    args = arguments(tmp_path, resume=True)
    scalp_resume_report(args, clock)
    payload = scalp_status_payload()
    detail = scalp_trade_detail(payload)
    if failure in {"entry", "exit"}:
        detail[f"{failure}_fills"] = []
    elif failure == "incomplete":
        detail["fills_complete"] = False
    elif failure == "guard":
        detail["orders"][0]["request"]["admission_guard"]["signal_id"] = "different-signal"

    def handler(request):
        if request.url.path == "/api/v1/autopilot":
            return httpx.Response(200, json=payload)
        if request.url.path == "/api/v1/trades/cycle-1":
            return httpx.Response(200, json=detail)
        if request.url.path == "/api/v1/account/balances" and failure == "wallet":
            return httpx.Response(200, json=balances_payload(after=False))
        return completion_response(request)

    application(handler)
    if failure == "wallet":
        assert await run(args) == 1
    else:
        with pytest.raises(acceptance.AcceptanceError):
            await run(args)
    report = json.loads(args.output.read_text())
    assert report["status"] == "failed"
    assert "completed_cycles" not in report


def test_scalp_fill_latency_is_a_clock_aware_audit_not_a_new_fill_deadline():
    payload = scalp_status_payload()
    item = payload["iterations"][0]
    detail = scalp_trade_detail(payload)
    detail["entry_fills"][0]["exchange_time"] = "2026-11-09T00:00:01+00:00"
    detail["exit_fills"][0]["exchange_time"] = "2026-11-09T00:00:02+00:00"
    audit = acceptance.scalp_execution_evidence(item, detail)
    assert audit["late_entry"] is True
    assert audit["signal_to_first_entry_seconds"] == 11
    detail["exit_fills"][0]["exchange_time"] = "2026-11-08T23:59:59+00:00"
    with pytest.raises(acceptance.AcceptanceError, match="scalp_execution_evidence_incomplete"):
        acceptance.scalp_execution_evidence(item, detail)


async def test_shadow_policy_is_rejected_before_start_or_wallet_reads(tmp_path, clock, application):
    args = arguments(tmp_path, start=True)
    paths = []

    def handler(request):
        paths.append(request.url.path)
        if request.url.path == "/api/v1/autopilot":
            payload = status_payload("old-run", "stopped")
            payload["policy"] = {"signal_mode": "scalp_shadow"}
            return httpx.Response(200, json=payload)
        assert request.url.path == "/api/v1/auth/login"
        return completion_response(request)

    application(handler)
    with pytest.raises(acceptance.AcceptanceError, match="shadow_trading_acceptance_unsupported"):
        await run(args)
    assert paths == ["/api/v1/auth/login", "/api/v1/autopilot"]


def test_legacy_mode_is_frozen_and_cannot_borrow_scalp_evidence():
    payload = scalp_status_payload()
    del payload["control"]["configuration"]["signal_mode"]
    assert acceptance.signal_mode(payload) == "llm"
    with pytest.raises(acceptance.AcceptanceError, match="real_llm_evidence_incomplete"):
        acceptance.completed_source_evidence(payload, payload["iterations"][0])


@pytest.mark.parametrize("stage_count", [0, 5, 6, 7])
def test_legacy_llm_requires_all_six_real_stages_even_after_policy_switch(stage_count):
    payload = status_payload(state="completed")
    payload["policy"] = {"signal_mode": "scalp_demo"}
    model_run = completion_response(httpx.Request("GET", "/api/v1/llm/runs/llm-1")).json()["run"]
    model_run["stages"] = [{"status": "completed"}] * stage_count
    if stage_count == 6:
        assert (
            acceptance.completed_source_evidence(payload, payload["iterations"][0], model_run)
            is None
        )
    else:
        with pytest.raises(acceptance.AcceptanceError, match="real_llm_evidence_incomplete"):
            acceptance.completed_source_evidence(payload, payload["iterations"][0], model_run)


def test_frozen_shadow_run_cannot_get_trading_acceptance_from_completed_evidence():
    payload = scalp_status_payload()
    payload["control"]["configuration"]["signal_mode"] = "scalp_shadow"
    with pytest.raises(acceptance.AcceptanceError, match="shadow_trading_acceptance_unsupported"):
        acceptance.completed_source_evidence(payload, payload["iterations"][0])


def dual_status_payload(*, state="completed", included=("ETHUSDT", "BTCUSDT")):
    payload = scalp_status_payload()
    payload["policy"].update(
        symbols=["BTCUSDT", "ETHUSDT"],
        target_notional="10",
        max_positions=2,
        max_completed_cycles=2,
    )
    payload["control"].update(configuration=deepcopy(payload["policy"]), status=state)
    original = payload["iterations"][0]
    items = []
    for symbol, quantity, price, stop, target in (
        ("ETHUSDT", "0.00454", "2200", "2196.7", "2207.7"),
        ("BTCUSDT", "0.000133", "75000", "74887.5", "75262.5"),
    ):
        item = deepcopy(original)
        identity = f"iteration-{symbol}"
        notional = str(Decimal(quantity) * Decimal(price))
        item.update(
            iteration_id=identity,
            symbol=symbol,
            order_intent_id=f"intent-{symbol}",
            trade_cycle_id=f"cycle-{symbol}",
        )
        item["decision"]["proposed_trade"].update(
            base_quantity=quantity,
            quote_notional=notional,
            entry_price=price,
            stop_loss=stop,
            take_profit=target,
        )
        item["decision"]["features"].update(
            symbol=symbol,
            base_quantity=quantity,
            entry_cost_quote=notional,
            entry_price=price,
            stop_loss=stop,
            take_profit=target,
        )
        item["metadata"].update(signal_id=identity, features=deepcopy(item["decision"]["features"]))
        item["proposal"].update(symbol=symbol, qty=quantity, price=price)
        item["proposal"]["admission_guard"].update(
            signal_id=identity, entry_price=price, stop_loss=stop, take_profit=target
        )
        if symbol in included:
            items.append(item)
    payload["iterations"] = items
    return payload


def dual_trade_details(payload, *, exits=None):
    exits = exits or {"ETHUSDT": ("0.00453", "2201"), "BTCUSDT": ("0.000132", "75020")}
    details = {}
    for item in payload["iterations"]:
        symbol = item["symbol"]
        quantity = item["proposal"]["qty"]
        exit_quantity, exit_price = exits[symbol]
        request = deepcopy(item["proposal"])
        request["order_link_id"] = f"generated-{symbol}"
        entries = [
            {
                "environment": "demo",
                "symbol": symbol,
                "exec_id": f"buy-{symbol}",
                "side": "Buy",
                "qty": quantity,
                "price": item["proposal"]["price"],
                "fee": str(Decimal(quantity) * Decimal("0.001")),
                "fee_asset": symbol.removesuffix("USDT"),
                "exchange_time": "2026-11-08T23:59:51+00:00",
            }
        ]
        exit_fills = [
            {
                "environment": "demo",
                "symbol": symbol,
                "exec_id": f"sell-{symbol}",
                "side": "Sell",
                "qty": exit_quantity,
                "price": exit_price,
                "fee": str(Decimal(exit_quantity) * Decimal(exit_price) * Decimal("0.001")),
                "fee_asset": "USDT",
                "exchange_time": "2026-11-08T23:59:59+00:00",
            }
        ]
        details[item["trade_cycle_id"]] = {
            "cycle": {
                "trade_cycle_id": item["trade_cycle_id"],
                "environment": "demo",
                "symbol": symbol,
            },
            "fills_complete": True,
            "entry_fills": entries,
            "exit_fills": exit_fills,
            "orders": [
                {"intent_id": item["order_intent_id"], "environment": "demo", "request": request}
            ],
            "protection": [{"entry_id": request["order_link_id"], "state": "PROTECTED"}],
        }
    return details


def dual_balances_payload(*, ignore_btc_dust=False):
    # Independently calculated from the two fixture cycles, including base BUY fees.
    return {
        "environment": "demo",
        "is_stale": False,
        "items": [
            {"asset": "BTC", "free": "0.01" if ignore_btc_dust else "0.010000867", "locked": "0"},
            {"asset": "ETH", "free": "1.00000546", "locked": "0"},
            {"asset": "USDT", "free": "99.89029683", "locked": "0"},
        ],
    }


def dual_resume_report(args, clock):
    report = scalp_resume_report(args, clock)
    report["balances_before"] = {"BTC": "0.01", "ETH": "1", "USDT": "100"}
    report["current"] = dual_status_payload(state="running", included=())
    acceptance.save(args.output, report)
    return report


def test_wallet_delta_accounts_for_both_bases_and_shared_quote_without_losing_dust():
    details = dual_trade_details(dual_status_payload())
    observed = [
        fill
        for detail in details.values()
        for fill in [*detail["entry_fills"], *detail["exit_fills"]]
    ]
    assert expected_wallet_delta(observed) == {
        "BTC": Decimal("0.000000867"),
        "ETH": Decimal("0.00000546"),
        "USDT": Decimal("-0.10970317"),
    }
    with pytest.raises(ValueError):
        expected_wallet_delta(observed, ("ETHUSDT",))


async def test_dual_acceptance_requires_actual_cycles_and_wallet_for_every_pair(
    tmp_path, clock, application
):
    args = arguments(tmp_path, resume=True)
    baseline = dual_resume_report(args, clock)
    payload = dual_status_payload()
    details = dual_trade_details(payload)

    def handler(request):
        path = request.url.path
        if path == "/api/v1/autopilot":
            return httpx.Response(200, json=payload)
        if path.startswith("/api/v1/trades/"):
            return httpx.Response(200, json=details[path.rsplit("/", 1)[1]])
        if path == "/api/v1/account/balances":
            return httpx.Response(200, json=dual_balances_payload())
        assert "/llm/" not in path and path != "/api/v1/autopilot/start"
        return completion_response(request)

    application(handler)
    assert await run(args) == 0
    report = json.loads(args.output.read_text())
    assert report["status"] == "passed" and report["completed_cycles"] == 2
    assert report["completed_cycles_by_symbol"] == {"BTCUSDT": 1, "ETHUSDT": 1}
    assert report["balances_before"] == baseline["balances_before"]
    assert report["watch_deadline_at"] == baseline["watch_deadline_at"]
    assert {
        asset: Decimal(value)
        for asset, value in report["wallet_reconciliation"]["actual_delta"].items()
    } == {
        "BTC": Decimal("0.000000867"),
        "ETH": Decimal("0.00000546"),
        "USDT": Decimal("-0.10970317"),
    }
    assert report["llm_runs"] == [] and len(report["market_signals"]) == 2


async def test_fresh_dual_start_saves_three_asset_baseline_before_the_single_start(
    tmp_path, clock, application
):
    args = arguments(tmp_path, start=True)
    initial = dual_status_payload(state="stopped", included=())
    initial["control"].update(
        run_id="old-run", configuration={"signal_mode": "llm", "symbol": "ETHUSDT"}
    )
    complete = dual_status_payload()
    details = dual_trade_details(complete)
    baseline = {"BTC": "0.01", "ETH": "1", "USDT": "100"}
    starts = 0

    def handler(request):
        nonlocal starts
        path = request.url.path
        if path == "/api/v1/autopilot/start":
            saved = json.loads(args.output.read_text())
            assert saved["balances_before"] == baseline
            assert saved["start_attempt_recorded_at"]
            starts += 1
            return httpx.Response(200, json=complete)
        if path == "/api/v1/autopilot":
            return httpx.Response(200, json=complete if starts else initial)
        if path == "/api/v1/account/balances":
            before = {
                "environment": "demo",
                "is_stale": False,
                "items": [
                    {"asset": asset, "free": value, "locked": "0"}
                    for asset, value in baseline.items()
                ],
            }
            return httpx.Response(200, json=dual_balances_payload() if starts else before)
        if path.startswith("/api/v1/trades/"):
            return httpx.Response(200, json=details[path.rsplit("/", 1)[1]])
        assert "/llm/" not in path
        return completion_response(request)

    application(handler)
    assert await run(args) == 0
    report = json.loads(args.output.read_text())
    assert starts == 1 and report["status"] == "passed"
    assert report["balances_before"] == baseline
    assert report["completed_cycles_by_symbol"] == {"BTCUSDT": 1, "ETHUSDT": 1}


@pytest.mark.parametrize("present", ["BTCUSDT", "ETHUSDT"])
async def test_dual_completed_control_with_only_one_pair_cannot_pass(
    tmp_path, clock, application, present
):
    args = arguments(tmp_path, resume=True)
    dual_resume_report(args, clock)
    payload = dual_status_payload(included=(present,))

    def handler(request):
        if request.url.path == "/api/v1/autopilot":
            return httpx.Response(200, json=payload)
        assert not request.url.path.startswith("/api/v1/trades/")
        return completion_response(request)

    application(handler)
    with pytest.raises(acceptance.AcceptanceError, match="completed_pair_evidence_incomplete"):
        await run(args)
    report = json.loads(args.output.read_text())
    assert report["status"] == "failed"
    assert report["missing_symbols"] == ["ETHUSDT" if present == "BTCUSDT" else "BTCUSDT"]
    assert "completed_cycles" not in report


async def test_dual_wallet_cannot_ignore_the_btc_base_fee_and_retained_dust(
    tmp_path, clock, application
):
    args = arguments(tmp_path, resume=True)
    dual_resume_report(args, clock)
    payload = dual_status_payload()
    details = dual_trade_details(payload)

    def handler(request):
        path = request.url.path
        if path == "/api/v1/autopilot":
            return httpx.Response(200, json=payload)
        if path.startswith("/api/v1/trades/"):
            return httpx.Response(200, json=details[path.rsplit("/", 1)[1]])
        if path == "/api/v1/account/balances":
            return httpx.Response(200, json=dual_balances_payload(ignore_btc_dust=True))
        return completion_response(request)

    application(handler)
    assert await run(args) == 1
    report = json.loads(args.output.read_text())
    assert report["status"] == "failed" and report["error_code"] == "wallet_reconciliation_mismatch"
    assert report["wallet_reconciliation"]["expected_delta"]["BTC"] == "8.67E-7"
    assert "completed_cycles" not in report


async def test_dual_resume_rejects_missing_btc_baseline_before_credentials_or_network(
    tmp_path, clock, monkeypatch
):
    args = arguments(tmp_path, resume=True)
    report = dual_resume_report(args, clock)
    del report["balances_before"]["BTC"]
    acceptance.save(args.output, report)
    original = args.output.read_bytes()
    credentials, client = Mock(), Mock(side_effect=AssertionError("Network is forbidden"))
    args.credentials_file = credentials
    monkeypatch.setattr(acceptance.httpx, "AsyncClient", client)
    with pytest.raises(ValueError, match="not safe to resume"):
        await run(args)
    assert args.output.read_bytes() == original
    credentials.read_text.assert_not_called()
    client.assert_not_called()


async def test_dual_resume_retains_first_completed_pair_after_api_history_rolls_over(
    tmp_path, clock, application
):
    args = arguments(tmp_path, resume=True)
    baseline = dual_resume_report(args, clock)
    early = dual_status_payload(state="running", included=("ETHUSDT",))
    status_reads = 0

    def interrupted(request):
        nonlocal status_reads
        if request.url.path == "/api/v1/autopilot":
            status_reads += 1
            if status_reads > 1:
                raise asyncio.CancelledError
            return httpx.Response(200, json=early)
        return completion_response(request)

    application(interrupted)
    with pytest.raises(asyncio.CancelledError):
        await run(args)
    saved = json.loads(args.output.read_text())
    assert len(saved["completed_iterations"]) == 1 and saved["status"] == "running"
    late = dual_status_payload(included=("BTCUSDT",))
    details = dual_trade_details(dual_status_payload())

    def resumed(request):
        path = request.url.path
        if path == "/api/v1/autopilot":
            return httpx.Response(200, json=late)
        if path.startswith("/api/v1/trades/"):
            return httpx.Response(200, json=details[path.rsplit("/", 1)[1]])
        if path == "/api/v1/account/balances":
            return httpx.Response(200, json=dual_balances_payload())
        assert path != "/api/v1/autopilot/start"
        return completion_response(request)

    application(resumed)
    assert await run(args) == 0
    report = json.loads(args.output.read_text())
    assert report["completed_cycles_by_symbol"] == {"BTCUSDT": 1, "ETHUSDT": 1}
    assert len(report["completed_iterations"]) == len(report["market_signals"]) == 2
    assert report["balances_before"] == baseline["balances_before"]
    assert report["watch_deadline_at"] == baseline["watch_deadline_at"]


def test_completed_cache_cannot_replace_immutable_original_evidence_or_exceed_bound():
    payload = dual_status_payload(included=("ETHUSDT",))
    recorded = acceptance.completed_iterations(payload, [])
    payload["iterations"][0]["metadata"]["source"] = "synthetic"
    assert recorded[0]["metadata"]["source"] == "scalp_v1"
    with pytest.raises(acceptance.AcceptanceError, match="completed_iteration_evidence_changed"):
        acceptance.completed_iterations(payload, recorded)
    with pytest.raises(acceptance.AcceptanceError, match="completed_iteration_evidence_invalid"):
        acceptance.completed_iterations(payload, recorded * 101)


def test_legacy_frozen_symbol_does_not_inherit_new_dual_policy():
    payload = status_payload()
    payload["control"]["configuration"] = {"symbol": "ETHUSDT"}
    payload["policy"] = {"signal_mode": "scalp_demo", "symbols": ["BTCUSDT", "ETHUSDT"]}
    assert acceptance.configured_symbols(payload) == ("ETHUSDT",)
    assert acceptance.configured_symbols(payload, starting=True) == ("BTCUSDT", "ETHUSDT")


def _hourly_status(*, state="completed", picks=("SOLUSDT", "XRPUSDT")):
    payload = dual_status_payload(state=state)
    payload["policy"].update(selection_mode="llm", watch_symbols=list(SCALP_SYMBOLS))
    frozen = deepcopy(payload["policy"])
    frozen["hour_selection"] = {
        "picks": [{"symbol": pair, "strategy": "impulse"} for pair in picks],
        "model_status": "success",
    }
    payload["control"]["configuration"] = frozen
    if state != "completed":
        payload["iterations"] = []
        return payload
    for item in payload["iterations"]:
        symbol = {"ETHUSDT": "SOLUSDT", "BTCUSDT": "XRPUSDT"}[item["symbol"]]
        item.update(
            symbol=symbol,
            iteration_id=f"iteration-{symbol}",
            order_intent_id=f"intent-{symbol}",
            trade_cycle_id=f"cycle-{symbol}",
        )
        item["decision"]["features"]["symbol"] = symbol
        item["metadata"]["features"]["symbol"] = symbol
        item["metadata"]["signal_id"] = item["iteration_id"]
        item["proposal"]["symbol"] = symbol
        item["proposal"]["admission_guard"]["signal_id"] = item["iteration_id"]
    return payload


def _hourly_balances(*, after=False, unrelated_delta=False):
    funds = {pair.removesuffix("USDT"): "1" for pair in SCALP_SYMBOLS} | {"USDT": "100"}
    if after:
        funds.update(SOL="1.00000546", XRP="1.000000867", USDT="99.89029683")
    if unrelated_delta:
        funds["ADA"] = "1.00001"
    return {
        "environment": "demo",
        "is_stale": False,
        "items": [
            {"asset": asset, "free": amount, "locked": "0"} for asset, amount in funds.items()
        ],
    }


@pytest.mark.parametrize("start_times_out", [True, False])
@pytest.mark.parametrize("unrelated_delta", [True, False])
async def test_hourly_start_reads_back_once_confirmed_and_reconciles_every_watch_asset(
    tmp_path, clock, application, start_times_out, unrelated_delta
):
    args = arguments(tmp_path, start=True)
    complete = _hourly_status()
    initial = _hourly_status(state="stopped")
    initial["control"]["run_id"] = "old-hour"
    details = dual_trade_details(
        complete, exits={"SOLUSDT": ("0.00453", "2201"), "XRPUSDT": ("0.000132", "75020")}
    )
    starts = 0
    readbacks = 0

    def handler(request):
        nonlocal starts, readbacks
        path = request.url.path
        if path == "/api/v1/autopilot/start":
            starts += 1
            saved = json.loads(args.output.read_text())
            assert saved["start_attempt_recorded_at"]
            assert set(saved["balances_before"]) == {
                "USDT",
                "BTC",
                "ETH",
                "SOL",
                "XRP",
                "ADA",
                "LINK",
            }
            if start_times_out:
                raise httpx.ReadTimeout("start still in progress", request=request)
            return httpx.Response(200)
        if path == "/api/v1/autopilot":
            if not starts:
                return httpx.Response(200, json=initial)
            readbacks += 1
            if readbacks == 1:
                return httpx.Response(200, json=initial)
            return httpx.Response(200, json=complete)
        if path == "/api/v1/account/balances":
            return httpx.Response(
                200,
                json=_hourly_balances(
                    after=bool(starts), unrelated_delta=starts and unrelated_delta
                ),
            )
        if path.startswith("/api/v1/trades/"):
            return httpx.Response(200, json=details[path.rsplit("/", 1)[1]])
        assert "/llm/" not in path
        return completion_response(request)

    application(handler)
    assert await run(args) == (1 if unrelated_delta else 0)
    report = json.loads(args.output.read_text())
    assert starts == 1 and readbacks >= 3
    assert report["completed_cycles_by_symbol"] == {"SOLUSDT": 1, "XRPUSDT": 1}
    reconciliation = report["wallet_reconciliation"]
    assert reconciliation["expected_delta"]["ADA"] == "0"
    assert reconciliation["expected_delta"]["SOL"] == "0.00000546"
    assert Decimal(reconciliation["expected_delta"]["XRP"]) == Decimal("0.000000867")
    assert reconciliation["passed"] is not unrelated_delta
    if not unrelated_delta:
        assert report["symbols"] == ["SOLUSDT", "XRPUSDT"]
    assert "start_readback_pending" in {error["error_code"] for error in report["transient_errors"]}


@pytest.mark.parametrize("terminal", ["stopped", "completed"])
async def test_hourly_abstention_records_watch_only_polls_without_trading_acceptance(
    tmp_path, clock, application, terminal
):
    args = arguments(tmp_path, start=True)
    running = _hourly_status(state="running", picks=())
    stopped = deepcopy(running)
    last_error = "pilot_time_limit" if terminal == "stopped" else None
    stopped["control"].update(status=terminal, last_error=last_error)
    stopped["iterations"] = [
        {
            "run_id": "run-1",
            "iteration_id": "sol-observation",
            "symbol": "SOLUSDT",
            "status": "skipped",
        }
    ]
    starts = 0
    reads = 0

    def handler(request):
        nonlocal starts, reads
        path = request.url.path
        if path == "/api/v1/autopilot/start":
            starts += 1
            return httpx.Response(200)
        if path == "/api/v1/autopilot":
            if not starts:
                initial = deepcopy(stopped)
                initial["control"]["run_id"] = "old-hour"
                return httpx.Response(200, json=initial)
            reads += 1
            return httpx.Response(200, json=running if reads == 1 else stopped)
        if path == "/api/v1/account/balances":
            return httpx.Response(200, json=_hourly_balances())
        assert "/trades/" not in path and "/llm/" not in path
        return completion_response(request)

    application(handler)
    assert await run(args) == 2
    report = json.loads(args.output.read_text())
    assert starts == 1 and report["status"] == "needs_attention"
    assert report["completed_cycles_by_symbol"] == {}
    assert report["observations"][-1]["last_error"] == last_error
    assert report["observations"][-1]["iterations"][0]["symbol"] == "SOLUSDT"


def test_hourly_completed_evidence_requires_the_frozen_trade_pair_and_strategy():
    payload = _hourly_status()
    item = next(
        candidate for candidate in payload["iterations"] if candidate["symbol"] == "SOLUSDT"
    )
    assert acceptance.completed_source_evidence(payload, item)["strategy"] == "impulse"
    choice = payload["control"]["configuration"]["hour_selection"]
    choice["picks"][0]["strategy"] = "rebound"
    with pytest.raises(acceptance.AcceptanceError, match="real_scalp_evidence_incomplete"):
        acceptance.completed_source_evidence(payload, item)
    with pytest.raises(acceptance.AcceptanceError, match="completed_iteration_evidence_invalid"):
        acceptance.completed_iterations(payload, [])
    choice["picks"].pop(0)
    with pytest.raises(acceptance.AcceptanceError, match="completed_iteration_evidence_invalid"):
        acceptance.completed_iterations(payload, [])


def test_hourly_acceptance_can_account_for_ranked_trade_evidence_after_abstention():
    payload = _hourly_status()
    configuration = payload["control"]["configuration"]
    configuration["rank_fallback_on_abstain"] = True
    choice = configuration["hour_selection"]
    choice.update(ranking=choice["picks"], picks=[], reason="abstain")
    completed = acceptance.completed_iterations(payload, [])
    assert acceptance.completed_pair_counts(payload, completed) == {"SOLUSDT": 1, "XRPUSDT": 1}


def test_hourly_acceptance_counts_either_strategy_if_the_run_allows_both():
    payload = _hourly_status()
    configuration = payload["control"]["configuration"]
    configuration["hour_strategy_mode"] = "both"
    configuration["hour_selection"]["picks"][0]["strategy"] = "rebound"
    item = next(
        candidate for candidate in payload["iterations"] if candidate["symbol"] == "SOLUSDT"
    )
    assert acceptance.completed_source_evidence(payload, item)["strategy"] == "impulse"
    assert len(acceptance.completed_iterations(payload, [])) == 2


@pytest.mark.parametrize("scope", ["watch", "strategy"])
async def test_hourly_resume_rejects_changes_to_frozen_scope(tmp_path, clock, application, scope):
    args = arguments(tmp_path, resume=True)
    report = resume_report(args, clock)
    original = _hourly_status(state="running")
    report["current"] = original
    report["balances_before"] = {
        item["asset"]: item["free"] for item in _hourly_balances()["items"]
    }
    acceptance.save(args.output, report)
    changed = deepcopy(original)
    frozen = changed["control"]["configuration"]
    if scope == "watch":
        frozen["watch_symbols"].remove("ADAUSDT")
        error = "autopilot_symbol_scope_changed"
    else:
        frozen["hour_selection"]["picks"][0]["strategy"] = "rebound"
        error = "autopilot_hour_selection_changed"

    def handler(request):
        if request.url.path == "/api/v1/autopilot":
            return httpx.Response(200, json=changed)
        assert request.url.path == "/api/v1/auth/login"
        return completion_response(request)

    application(handler)
    with pytest.raises(acceptance.AcceptanceError, match=error):
        await run(args)


async def test_hourly_start_readbacks_stop_at_the_bounded_deadline(tmp_path, clock, application):
    args = arguments(tmp_path, start=True, watch_seconds=120, poll_seconds=60)
    starts = 0
    readbacks = 0

    def handler(request):
        nonlocal starts, readbacks
        path = request.url.path
        if path == "/api/v1/autopilot/start":
            starts += 1
            raise httpx.ReadTimeout("start still in progress", request=request)
        if path == "/api/v1/autopilot":
            if not starts:
                return httpx.Response(200, json=_hourly_status(state="stopped"))
            readbacks += 1
            return httpx.Response(503)
        if path == "/api/v1/account/balances":
            return httpx.Response(200, json=_hourly_balances())
        assert path == "/api/v1/auth/login"
        return completion_response(request)

    application(handler)
    with pytest.raises(acceptance.AcceptanceError, match="new_autopilot_run_not_observed"):
        await run(args)
    assert starts == 1 and readbacks > 1 and clock.seconds == 45
