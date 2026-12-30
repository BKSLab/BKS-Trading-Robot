import argparse
import json
from datetime import UTC, datetime
from decimal import Decimal
from unittest.mock import AsyncMock

import httpx
import pytest
from scripts import demo_app_smoke as smoke
from src.domain.trading.models import SpotOrderRequest
from src.services.trading import order_link_id_for
from src.services.trading.manual_exit import manual_exit_command_id

NOW = datetime.now(UTC).isoformat()
ORIGIN = "http://127.0.0.1:5175"


def args(**changes):
    return argparse.Namespace(
        **(
            {
                "allow_demo_orders": False,
                "max_notional": "10",
                "base_url": ORIGIN,
                "scenario": "cancel",
                "credentials_file": None,
                "username": "admin",
                "output": None,
            }
            | changes
        )
    )


def envelope(**values):
    return {
        "environment": "demo",
        "received_at": NOW,
        "source_time": NOW,
        "is_stale": False,
        **values,
    }


class Application:
    def __init__(self):
        self.mode = "demo"
        self.healthy = True
        self.requests = []
        self.orders = {}
        self.creates = 0
        self.lose_response = False
        self.entries_paused = False
        self.health_requires_login = False
        self.balances = {"ETH": Decimal(1), "USDT": Decimal(10000)}

    def __call__(self, request):
        self.requests.append(request)
        path = request.url.path
        code, headers = 200, {}
        if path == "/health/ready":
            if (
                self.health_requires_login
                and "bks_admin_session=session-secret-sentinel"
                not in request.headers.get("cookie", "")
            ):
                return httpx.Response(401, content=b"")
            value = {"status": "ready", "database": "ok", "trading_mode": self.mode}
        elif path.endswith("/auth/login"):
            value = {"username": "admin", "csrf_token": "csrf-secret-sentinel", "expires_at": NOW}
            headers["set-cookie"] = (
                "bks_admin_session=session-secret-sentinel; Path=/; HttpOnly; SameSite=strict"
            )
        elif path.endswith("/auth/logout"):
            code, value = 204, None
        elif path.endswith("/system/status"):
            value = envelope(
                components=[
                    {"component": name, "status": "healthy" if self.healthy else "degraded"}
                    for name in (
                        "database",
                        "execution",
                        "account_stream",
                        "reconciliation",
                        "risk_manager",
                    )
                ],
                trading={
                    "runtime_ready": self.healthy,
                    "manual_orders_enabled": True,
                    "entries_paused": self.entries_paused,
                    "can_close_positions": self.entries_paused,
                },
                limits={"max_order_notional": "10"},
            )
        elif path.endswith("/exchange/status"):
            value = envelope(database="ok", rest="ok", trading_enabled=True)
        elif path.endswith("/stream/metrics"):
            value = {
                "bybit_ws_connected": 1,
                "bybit_ws_last_message_age_seconds": 0.2,
                "market_orderbook_stale": {"ETHUSDT": 0},
            }
        elif path.endswith("/market/instruments"):
            value = envelope(
                instruments=[
                    {
                        "symbol": "ETHUSDT",
                        "status": "Trading",
                        "base_precision": 5,
                        "quote_precision": 6,
                        "min_order_qty": "0.00001",
                        "min_order_amt": "5",
                        "tick_size": "0.01",
                    }
                ]
            )
        elif path.endswith("/ticker"):
            value = envelope(ticker={"bid1_price": "2457.03", "ask1_price": "2457.04"})
        elif path.endswith("/account/balances"):
            value = envelope(
                last_sync=NOW,
                items=[
                    {"asset": asset, "free": str(amount), "locked": "0", "environment": "demo"}
                    for asset, amount in self.balances.items()
                ],
            )
        elif path.endswith("/account/summary"):
            value = envelope()
        elif path in {"/api/v1/trading/pause", "/api/v1/trading/resume"}:
            self.entries_paused = path.endswith("/pause")
            value = envelope(entries_paused=self.entries_paused)
        elif path == "/api/v1/trading/close-positions":
            assert self.entries_paused
            open_cycles = [
                item["trade_cycle"]
                for item in self.orders.values()
                if item["trade_cycle"] and item["trade_cycle"]["status"] == "OPEN"
            ]
            assert len(open_cycles) == 1
            cycle = open_cycles[0]
            buy_link = cycle["trade_cycle_id"].removeprefix("tc-")
            acquired = smoke.net_eth(smoke.fills_for(self.orders[buy_link], buy_link))
            qty = smoke.floor(acquired, Decimal("0.00001"))
            command_id = manual_exit_command_id("demo", request.headers["idempotency-key"])
            exit_key = f"manual-exit:{command_id}:{cycle['trade_cycle_id']}"
            # The fake server internally queues the allocated intent; this is
            # not another outgoing runner HTTP request.
            internal = httpx.Request(
                "POST",
                ORIGIN + "/api/v1/orders",
                json=market_request(side="Sell", qty=str(qty)),
                headers={"Idempotency-Key": exit_key},
            )
            internal_reply = self(internal).json()
            self.requests.remove(internal)
            exit_link = internal_reply["order_link_id"]
            cycle["exit_fill_ids"] = [fill["exec_id"] for fill in self.orders[exit_link]["fills"]]
            value, code = (
                envelope(
                    mode="demo",
                    items=[
                        {
                            "cycle_id": cycle["trade_cycle_id"],
                            "intent_id": internal_reply["intent_id"],
                            "status": "FILLED",
                        }
                    ],
                    errors=[],
                ),
                202,
            )
        elif path == "/api/v1/orders" and request.method == "POST":
            payload = json.loads(request.content)
            SpotOrderRequest.model_validate(payload)  # Exercise the actual DTO contract.
            link = order_link_id_for(request.headers["idempotency-key"])
            if link not in self.orders:
                self.creates += 1
                qty = Decimal(payload["qty"])
                market = payload["order_type"] == "Market"
                buy = payload["side"] == "Buy"
                fee = qty * Decimal("0.001") if buy else qty * Decimal("2457.03") * Decimal("0.001")
                fill = {
                    "exec_id": f"exec-{link}",
                    "order_id": f"exchange-{link}",
                    "order_link_id": link,
                    "environment": "demo",
                    "symbol": "ETHUSDT",
                    "side": payload["side"],
                    "price": "2457.03",
                    "qty": str(qty),
                    "fee": str(fee),
                    "fee_asset": "ETH" if buy else "USDT",
                    "exchange_time": NOW,
                    "observed_at": NOW,
                }
                status = "UNPROTECTED" if market and buy else "FILLED" if market else "ACKNOWLEDGED"
                item = {
                    "intent_id": f"intent-{self.creates}",
                    "order_link_id": link,
                    "status": status,
                    "request": payload | {"order_link_id": link},
                    "order": {
                        "order_id": f"exchange-{link}",
                        "exchange_status": "Filled" if market else "New",
                    },
                    "confirmed_filled_qty": str(qty) if market else "0",
                    "executions_complete": True,
                    "created_at": NOW,
                }
                cycle = (
                    {
                        "trade_cycle_id": f"tc-{link}",
                        "entry_fill_ids": [fill["exec_id"]],
                        "exit_fill_ids": [],
                        "status": "OPEN",
                    }
                    if market and buy
                    else None
                )
                self.orders[link] = envelope(
                    item=item, fills=[fill] if market else [], trade_cycle=cycle
                )
                if market:
                    self.balances["ETH"] += qty - fee if buy else -qty
                    self.balances["USDT"] += (
                        -qty * Decimal("2457.03") if buy else qty * Decimal("2457.03") - fee
                    )
            value = envelope(
                intent_id=self.orders[link]["item"]["intent_id"],
                order_link_id=link,
                status=self.orders[link]["item"]["status"],
            )
            code = 202
            if self.lose_response:
                raise httpx.ReadTimeout(
                    "password-secret-sentinel csrf-secret-sentinel", request=request
                )
        elif path == "/api/v1/orders":
            value = envelope(items=[value["item"] for value in self.orders.values()])
        elif path.endswith("/cancel"):
            link = path.split("/")[-2]
            self.orders[link]["item"]["status"] = "CANCELED"
            self.orders[link]["item"]["order"]["exchange_status"] = "Cancelled"
            value, code = (
                envelope(
                    intent_id=self.orders[link]["item"]["intent_id"], status="CANCEL_REQUESTED"
                ),
                202,
            )
        elif "/orders/" in path:
            link = path.rsplit("/", 1)[-1]
            value = self.orders.get(link)
            if value is None:
                code, value = 404, {"code": "NotFoundError", "message": "private-error-sentinel"}
        elif path == "/api/v1/executions":
            value = envelope(
                items=[fill for value in self.orders.values() for fill in value["fills"]]
            )
        elif path == "/api/v1/trades":
            value = envelope(
                items=[
                    value["trade_cycle"] for value in self.orders.values() if value["trade_cycle"]
                ]
            )
        elif "/trades/tc-" in path:
            link = path.removeprefix("/api/v1/trades/tc-")
            exit_ids = set(self.orders[link]["trade_cycle"]["exit_fill_ids"])
            value = envelope(
                cycle=self.orders[link]["trade_cycle"],
                entry_fills=self.orders[link]["fills"],
                exit_fills=[
                    fill
                    for item in self.orders.values()
                    for fill in item["fills"]
                    if fill["exec_id"] in exit_ids
                ],
            )
        else:
            pytest.fail(f"Unexpected application path: {path}")
        return httpx.Response(code, json=value, headers=headers)


def setup(tmp_path, app):
    owner = smoke.Ownership("fixture")
    report = smoke.Report(tmp_path / "result.json", "cancel", Decimal(10))
    client = smoke.AppClient(ORIGIN, owner, report, transport=httpx.MockTransport(app))
    runner = smoke.Runner(client, owner, report, Decimal(10))
    return runner, client, owner, report


async def ready(runner, client):
    await client.login("admin", "password-secret-sentinel")
    await runner.public_mode()
    await runner.readiness()


def market_request(side="Buy", qty="0.00324"):
    return {
        "symbol": "ETHUSDT",
        "side": side,
        "order_type": "Market",
        "qty": qty,
        "slippage_tolerance": "0.5",
    }


async def test_without_opt_in_no_credentials_client_or_network(monkeypatch):
    def forbidden(*_args, **_kwargs):
        pytest.fail("opt-in must precede credentials and network")

    monkeypatch.setattr(smoke, "credentials", forbidden)
    monkeypatch.setattr(smoke, "AppClient", forbidden)
    assert await smoke.run(args()) == {
        "status": "skipped",
        "reason": "application_demo_orders_not_authorized",
    }


@pytest.mark.parametrize(
    "origin",
    [
        "https://api.bybit.com",
        "https://api-demo.bybit.com",
        "http://127.0.0.1.evil.test:5175",
        "http://127.0.0.1:5175/x",
        "http://admin:secret@127.0.0.1:5175",
    ],
)
def test_origin_is_local_and_contains_no_credentials_or_paths(origin):
    with pytest.raises(smoke.AppSmokeError):
        smoke.base_url(origin)


@pytest.mark.parametrize("cap", ["10.01", "0", "-1", "NaN", "Infinity"])
async def test_invalid_cap_is_rejected_before_network(cap, monkeypatch):
    monkeypatch.setattr(smoke, "AppClient", lambda *_a: pytest.fail("network client created"))
    with pytest.raises(smoke.AppSmokeError):
        await smoke.run(args(allow_demo_orders=True, max_notional=cap))


@pytest.mark.parametrize("mode", ["paper", "live", "testnet"])
async def test_login_then_non_demo_mode_still_forbids_every_trading_mutation(tmp_path, mode):
    app = Application()
    app.mode = mode
    runner, client, _, _ = setup(tmp_path, app)
    try:
        await client.login("admin", "password-secret-sentinel")
        with pytest.raises(smoke.AppSmokeError, match="ready_demo_application_required"):
            await runner.public_mode()
        for path in (
            "/api/v1/orders",
            "/api/v1/orders/foreign/cancel",
            "/api/v1/trading/pause",
            "/api/v1/trading/close-positions",
        ):
            with pytest.raises(smoke.AppSmokeError, match="demo_mode_verification_required"):
                await client.request("POST", path, payload={"confirmed": True})
        posts = [request.url.path for request in app.requests if request.method == "POST"]
        assert posts == ["/api/v1/auth/login"]
        assert app.creates == 0
    finally:
        await client.http.aclose()


async def test_runtime_health_risk_and_streams_fail_closed(tmp_path, monkeypatch):
    app = Application()
    runner, client, _, _ = setup(tmp_path, app)
    try:
        await ready(runner, client)
        app.healthy = False
        monkeypatch.setattr(smoke, "POLL_SECONDS", 0.01)
        with pytest.raises(smoke.AppSmokeError, match="manual_runtime_not_ready"):
            await runner.submit("buy", market_request())
        assert app.creates == 0
    finally:
        await client.http.aclose()


async def test_transport_rejects_direct_exchange_redirects_and_unowned_cancel(tmp_path):
    app = Application()
    runner, client, _, _ = setup(tmp_path, app)
    try:
        await ready(runner, client)
        for method, path in (
            ("POST", "https://api-demo.bybit.com/v5/order/create"),
            ("POST", "/api/v1/orders/foreign/cancel"),
            ("POST", "/api/v1/trading/cancel-entries"),
            ("POST", "/api/v1/orders"),
        ):
            with pytest.raises(smoke.AppSmokeError):
                await client.http.request(method, path, json={})
        assert app.creates == 0
    finally:
        await client.http.aclose()


async def test_durable_intent_before_post_and_known_ack_replay_uses_same_app_intent(tmp_path):
    app = Application()

    def handler(request):
        if request.method == "POST" and request.url.path == "/api/v1/orders":
            stored = json.loads((tmp_path / "result.json").read_text())
            assert stored["intents"][0]["idempotency_key"] == request.headers["idempotency-key"]
            assert stored["intents"][0]["request"] == json.loads(request.content)
        return app(request)

    runner, client, owner, report = setup(tmp_path, handler)
    try:
        await ready(runner, client)
        link = await runner.submit("buy", market_request())
        assert link == order_link_id_for("bks-demo-app-fixture-buy")
        assert owner.intents[link]["idempotency_replay"] == "passed"
        assert app.creates == 1
        assert (
            sum(
                request.method == "POST" and request.url.path == "/api/v1/orders"
                for request in app.requests
            )
            == 2
        )
        for secret in (
            "password-secret-sentinel",
            "csrf-secret-sentinel",
            "session-secret-sentinel",
        ):
            assert secret not in report.rendered()
    finally:
        await client.http.aclose()


async def test_unknown_post_resolves_only_by_own_link_get_without_replay(tmp_path):
    app = Application()
    runner, client, owner, report = setup(tmp_path, app)
    try:
        await ready(runner, client)
        app.lose_response = True
        with pytest.raises(smoke.AppSmokeError, match="application_post_outcome_unknown"):
            await runner.submit("buy", market_request())
        link = next(iter(owner.intents))
        intent = owner.intents[link]
        assert intent["observed_after_unknown_post"] == "UNPROTECTED"
        assert not intent["acknowledged"] and not intent["replayed"]
        with pytest.raises(smoke.AppSmokeError, match="unknown_create_outcome_no_post_retry"):
            await client.request(
                "POST", "/api/v1/orders", payload=intent["request"], key=intent["idempotency_key"]
            )
        assert app.creates == 1
        assert (
            sum(
                request.method == "POST" and request.url.path == "/api/v1/orders"
                for request in app.requests
            )
            == 1
        )
        assert "password-secret-sentinel" not in report.rendered()
    finally:
        await client.http.aclose()


async def test_sell_cannot_spend_existing_eth_or_exceed_10_cap(tmp_path):
    app = Application()
    runner, client, _, _ = setup(tmp_path, app)
    try:
        await ready(runner, client)
        with pytest.raises(smoke.AppSmokeError, match="sell_exceeds_owned_net_journal_fills"):
            await runner.submit("sell", market_request(side="Sell", qty="0.00324"))
        with pytest.raises(smoke.AppSmokeError, match="max_notional_or_quantity_step_exceeded"):
            await runner.submit("buy", market_request(qty="0.01"))
        assert app.creates == 0
    finally:
        await client.http.aclose()


@pytest.mark.parametrize("scenario", ["cancel", "roundtrip"])
async def test_application_order_journal_balances_and_ui_end_to_end_without_bybit(
    tmp_path, scenario
):
    app = Application()
    runner, client, owner, report = setup(tmp_path, app)
    try:
        await ready(runner, client)
        await runner.scenario(scenario)
        await runner.cleanup()
        assert report.data["checks"]["balances_and_fees"]["status"] == "passed"
        assert report.data["checks"]["ui_orders_executions_summary"]["status"] == "passed"
        assert report.data["cleanup"]["status"] == "passed"
        assert report.data["cleanup"]["no_active_own_journal_orders"] is True
        if scenario == "roundtrip":
            requests = [intent["request"] for intent in owner.intents.values()]
            assert [request["side"] for request in requests] == ["Buy", "Sell"]
            assert Decimal(requests[-1]["qty"]) < Decimal(requests[0]["qty"])
            assert report.data["checks"]["allocated_close"]["status"] == "passed"
            assert report.data["checks"]["trade_cycle_accounting"]["status"] == "passed"
            assert report.data["checks"]["trade_cycle_accounting"]["fully_closed"] is False
            assert report.data["checks"]["ui_trade_cycle"]["cycle_status"] == "OPEN"
            assert app.creates == 2
        else:
            assert app.creates == 1
        assert all(
            request.url.host == "127.0.0.1" and request.url.port == 5175 for request in app.requests
        )
    finally:
        await client.http.aclose()


async def test_journal_duplicate_exec_ids_are_rejected(tmp_path):
    app = Application()
    runner, client, _, _ = setup(tmp_path, app)
    try:
        await ready(runner, client)
        link = await runner.submit("buy", market_request())
        detail = await runner.detail(link)
        detail["fills"].append(detail["fills"][0].copy())
        with pytest.raises(smoke.AppSmokeError, match="journal_execution_identity_or_duplicate"):
            smoke.fills_for(detail, link)
    finally:
        await client.http.aclose()


async def test_application_ws_checks_demo_snapshot_ticker_and_heartbeat(tmp_path, monkeypatch):
    runner, client, _, _ = setup(tmp_path, Application())
    await ready(runner, client)
    connection = AsyncMock()
    connection.recv.side_effect = [
        json.dumps(
            {
                "msg": "snapshot_begin",
                "environment": "demo",
                "symbols": [{"symbol": "ETHUSDT", "is_stale": False}],
            }
        ),
        json.dumps({"type": "market.ticker", "source": "bybit", "payload": {"symbol": "ETHUSDT"}}),
        json.dumps({"msg": "heartbeat"}),
    ]

    class Context:
        async def __aenter__(self):
            return connection

        async def __aexit__(self, *_args):
            pass

    monkeypatch.setattr(smoke, "_LocalStream", lambda *_a: Context())
    try:
        assert (await smoke.probe_stream(client))["status"] == "passed"
        assert json.loads(connection.send.await_args.args[0]) == {"op": "ping"}
    finally:
        await client.http.aclose()


async def test_global_close_is_blocked_if_any_other_open_cycle_exists(tmp_path):
    app = Application()
    runner, client, _, _ = setup(tmp_path, app)
    try:
        await ready(runner, client)
        link = await runner.submit("buy", market_request())
        await runner.confirm(link, require_fill=True)
        app.orders["foreign"] = envelope(
            item={"order_link_id": "foreign"},
            fills=[],
            trade_cycle={"trade_cycle_id": "tc-foreign", "status": "OPEN"},
        )
        with pytest.raises(smoke.AppSmokeError, match="global_close_would_include_unowned_cycles"):
            await runner.close_cycle(link)
        assert not any(
            request.url.path in {"/api/v1/trading/pause", "/api/v1/trading/close-positions"}
            for request in app.requests
        )
        assert app.creates == 1
    finally:
        await client.http.aclose()


async def test_unknown_allocated_close_only_gets_expected_exit_and_never_reposts(tmp_path):
    app = Application()

    def handler(request):
        response = app(request)
        if request.url.path == "/api/v1/trading/close-positions":
            raise httpx.ReadTimeout("password-secret-sentinel", request=request)
        return response

    runner, client, owner, report = setup(tmp_path, handler)
    try:
        await ready(runner, client)
        buy = await runner.submit("buy", market_request())
        await runner.confirm(buy, require_fill=True)
        with pytest.raises(smoke.AppSmokeError, match="application_post_outcome_unknown"):
            await runner.close_cycle(buy)
        exit_link = owner.close_command["exit_link"]
        assert owner.intents[exit_link]["observed_after_unknown_post"] == "FILLED"
        assert not owner.intents[exit_link]["acknowledged"]
        with pytest.raises(smoke.AppSmokeError, match="unknown_close_outcome_no_post_retry"):
            await client.request(
                "POST",
                "/api/v1/trading/close-positions",
                payload={"confirmed": True},
                key=owner.close_command["key"],
            )
        await runner.cleanup()
        assert report.data["cleanup"]["status"] == "passed"
        assert app.creates == 2
        assert (
            sum(request.url.path == "/api/v1/trading/close-positions" for request in app.requests)
            == 1
        )
        assert "password-secret-sentinel" not in report.rendered()
    finally:
        await client.http.aclose()


async def test_protection_conflict_is_not_bypassed_by_cleanup_sell(tmp_path):
    app = Application()

    def handler(request):
        if request.url.path == "/api/v1/trading/close-positions":
            app.requests.append(request)
            return httpx.Response(
                202,
                json=envelope(
                    mode="demo",
                    items=[],
                    errors=[{"cycle_id": "own", "reason": "PROTECTION_CONFLICT"}],
                ),
            )
        return app(request)

    runner, client, _, report = setup(tmp_path, handler)
    try:
        await ready(runner, client)
        buy = await runner.submit("buy", market_request())
        await runner.confirm(buy, require_fill=True)
        with pytest.raises(smoke.AppSmokeError, match="application_exit_rejected"):
            await runner.close_cycle(buy)
        await runner.cleanup()
        await runner.restore_controls()
        assert app.creates == 1
        assert app.entries_paused
        assert report.data["cleanup"]["status"] == "failed"
        assert report.data["checks"]["allocated_close"]["reason"] == "PROTECTION_CONFLICT"
    finally:
        await client.http.aclose()


async def test_successful_roundtrip_restores_only_its_pause(tmp_path):
    app = Application()
    runner, client, _, report = setup(tmp_path, app)
    try:
        await ready(runner, client)
        await runner.scenario("roundtrip")
        assert app.entries_paused
        await runner.cleanup()
        await runner.restore_controls()
        assert not app.entries_paused
        assert report.data["pause_restored"] is True
    finally:
        await client.http.aclose()


async def test_transient_reconciliation_health_is_polled_with_get_only(tmp_path):
    app = Application()
    status_calls = 0

    def handler(request):
        nonlocal status_calls
        if request.url.path == "/api/v1/system/status":
            status_calls += 1
            app.healthy = status_calls >= 3
        return app(request)

    runner, client, _, report = setup(tmp_path, handler)
    try:
        await ready(runner, client)
        assert status_calls == 3
        assert app.creates == 0
        assert report.data["checks"]["workers_rest_risk"]["status"] == "passed"
    finally:
        await client.http.aclose()


async def test_failed_local_intent_write_prevents_application_create(tmp_path, monkeypatch):
    app = Application()
    runner, client, _, report = setup(tmp_path, app)
    try:
        await ready(runner, client)

        def write_failed():
            raise OSError("disk error")

        monkeypatch.setattr(report, "save", write_failed)
        with pytest.raises(OSError):
            await runner.submit("buy", market_request())
        assert app.creates == 0
    finally:
        await client.http.aclose()


async def test_application_redirect_is_rejected_even_when_following_enabled(tmp_path):
    requests = []

    def handler(request):
        requests.append(request)
        return httpx.Response(302, headers={"Location": "https://api.bybit.com/v5/order/create"})

    _, client, _, _ = setup(tmp_path, handler)
    client.http.follow_redirects = True
    try:
        with pytest.raises(smoke.AppSmokeError, match="redirect_forbidden"):
            await client.get("/health/ready")
        assert len(requests) == 1
    finally:
        await client.http.aclose()


async def test_false_closed_cycle_with_base_fee_dust_is_rejected(tmp_path):
    app = Application()

    def handler(request):
        response = app(request)
        if request.url.path == "/api/v1/trading/close-positions":
            for value in app.orders.values():
                if value["trade_cycle"]:
                    value["trade_cycle"]["status"] = "CLOSED"
        return response

    runner, client, _, _ = setup(tmp_path, handler)
    try:
        await ready(runner, client)
        with pytest.raises(smoke.AppSmokeError, match="cycle_closed_with_unaccounted_dust"):
            await runner.scenario("roundtrip")
    finally:
        await client.http.aclose()


async def test_nginx_session_gate_returns_empty_401_until_local_login(tmp_path):
    app = Application()
    app.health_requires_login = True
    runner, client, owner, report = setup(tmp_path, app)
    try:
        with pytest.raises(smoke.AppSmokeError) as caught:
            await client.get("/health/ready")
        assert smoke.failure(caught.value) == {
            "status": "failed",
            "error_type": "application_api_rejected",
            "http_status": 401,
        }
        await client.login("admin", "password-secret-sentinel")
        assert not owner.demo_verified
        with pytest.raises(smoke.AppSmokeError, match="demo_mode_verification_required"):
            await client.request("POST", "/api/v1/orders", payload=market_request())
        await runner.public_mode()
        assert owner.demo_verified
        assert app.creates == 0
        assert "password-secret-sentinel" not in report.rendered()
        assert [request.url.path for request in app.requests] == [
            "/health/ready",
            "/api/v1/auth/login",
            "/health/ready",
        ]
    finally:
        await client.http.aclose()


@pytest.mark.parametrize("mode", ["demo", "live"])
async def test_run_authenticates_before_nginx_health_then_checks_demo_before_orders(
    tmp_path, monkeypatch, mode
):
    app = Application()
    app.mode = mode
    app.health_requires_login = True
    original_client = smoke.AppClient
    monkeypatch.setattr(
        smoke,
        "AppClient",
        lambda origin, owner, report: original_client(
            origin, owner, report, transport=httpx.MockTransport(app)
        ),
    )
    monkeypatch.setattr(smoke, "probe_stream", AsyncMock(return_value={"status": "passed"}))
    monkeypatch.setenv("DEMO_APP_ADMIN_PASSWORD", "password-secret-sentinel")
    value = await smoke.run(args(allow_demo_orders=True, output=tmp_path / "startup.json"))
    assert [(request.method, request.url.path) for request in app.requests[:2]] == [
        ("POST", "/api/v1/auth/login"),
        ("GET", "/health/ready"),
    ]
    assert "bks_admin_session=session-secret-sentinel" in app.requests[1].headers["cookie"]
    if mode == "demo":
        assert value.data["status"] == "passed"
        assert app.creates == 1
    else:
        assert value.data["status"] == "failed"
        assert value.data["error_type"] == "ready_demo_application_required"
        assert value.data["intents"] == []
        assert app.creates == 0
        assert len(app.requests) == 2
    assert "password-secret-sentinel" not in value.rendered()


@pytest.mark.parametrize("status", [401, 503])
async def test_non_json_http_errors_preserve_status_without_body_or_secrets(tmp_path, status):
    body = "private-nginx-error-body-sentinel"
    _, client, _, report = setup(tmp_path, lambda _request: httpx.Response(status, text=body))
    try:
        with pytest.raises(smoke.AppSmokeError) as caught:
            await client.get("/health/ready")
        assert smoke.failure(caught.value)["http_status"] == status
        assert smoke.failure(caught.value)["error_type"] == "application_api_rejected"
        assert report.data["http"][-1]["http_status"] == status
        assert body not in str(caught.value) and body not in report.rendered()
    finally:
        await client.http.aclose()


async def test_fills_first_confirmation_waits_until_raw_filled_arrives(tmp_path):
    app = Application()
    delayed_link = None
    order_reads = 0

    def handler(request):
        nonlocal order_reads
        if (
            delayed_link
            and request.method == "GET"
            and request.url.path == f"/api/v1/orders/{delayed_link}"
        ):
            order_reads += 1
            app.orders[delayed_link]["item"]["order"]["exchange_status"] = (
                "Filled" if order_reads >= 3 else None
            )
        return app(request)

    runner, client, owner, report = setup(tmp_path, handler)
    try:
        await ready(runner, client)
        delayed_link = await runner.submit("buy", market_request())
        value, fills = await runner.confirm(delayed_link, require_fill=True)
        assert order_reads == 3
        assert value["item"]["order"]["exchange_status"] == "Filled"
        assert len(fills) == 1
        assert owner.intents[delayed_link]["journal"]["confirmation"] == "passed"
        assert json.loads(report.path.read_text())["intents"][0]["journal"]["exec_ids"] == [
            fills[0].exec_id
        ]
        assert app.creates == 1
    finally:
        await client.http.aclose()


async def test_confirmation_timeout_keeps_exact_fills_and_last_raw_state(tmp_path, monkeypatch):
    app = Application()
    runner, client, owner, report = setup(tmp_path, app)
    try:
        await ready(runner, client)
        link = await runner.submit("buy", market_request())
        app.orders[link]["item"]["order"]["exchange_status"] = None
        monkeypatch.setattr(smoke, "POLL_SECONDS", 0.01)
        with pytest.raises(smoke.AppSmokeError, match="application_order_confirmation_timeout"):
            await runner.confirm(link, require_fill=True)
        evidence = owner.intents[link]["journal"]
        assert evidence["confirmation"] == "timeout"
        assert evidence["exchange_status"] is None
        assert evidence["filled_qty"] == "0.00324"
        assert evidence["exec_ids"] == [f"exec-{link}"]
        assert evidence["fills"][0]["fee"] == "0.00000324"
        assert json.loads(report.path.read_text())["intents"][0]["journal"] == evidence
        assert len(runner.known_fills[link]) == 1
    finally:
        await client.http.aclose()


async def test_cleanup_after_confirmed_buy_uses_allocated_close_never_plain_sell(tmp_path):
    app = Application()
    runner, client, owner, report = setup(tmp_path, app)
    try:
        await ready(runner, client)
        buy = await runner.submit("buy", market_request())
        await runner.confirm(buy, require_fill=True)
        await runner.cleanup()
        assert report.data["cleanup"]["status"] == "passed"
        assert report.data["checks"]["allocated_close"]["status"] == "passed"
        assert any(intent["label"] == "allocated_exit" for intent in owner.intents.values())
        assert not any(intent["label"] == "cleanup" for intent in owner.intents.values())
        create_posts = [
            request
            for request in app.requests
            if request.method == "POST" and request.url.path == "/api/v1/orders"
        ]
        assert all(json.loads(request.content)["side"] == "Buy" for request in create_posts)
        assert (
            sum(request.url.path == "/api/v1/trading/close-positions" for request in app.requests)
            == 1
        )
        assert app.creates == 2
        assert app.orders[buy]["trade_cycle"]["exit_fill_ids"]
    finally:
        await client.http.aclose()


async def test_plain_sell_is_forbidden_even_with_proven_owned_fills(tmp_path):
    app = Application()
    runner, client, owner, report = setup(tmp_path, app)
    try:
        await ready(runner, client)
        buy = await runner.submit("buy", market_request())
        await runner.confirm(buy, require_fill=True)
        payload = market_request(side="Sell", qty="0.00323")
        with pytest.raises(smoke.AppSmokeError, match="allocated_exit_api_required"):
            await runner.submit("cleanup", payload)
        planned = owner.plan("illegal-direct-sell", payload)
        report.data["intents"].append(planned)
        report.save()
        with pytest.raises(smoke.AppSmokeError, match="allocated_exit_api_required"):
            await client.request(
                "POST", "/api/v1/orders", payload=payload, key=planned["idempotency_key"]
            )
        assert app.creates == 1
    finally:
        await client.http.aclose()


async def test_cleanup_never_reposts_unknown_close_when_exit_later_cancels(tmp_path):
    app = Application()

    def handler(request):
        before = app.balances.copy()
        response = app(request)
        if request.url.path == "/api/v1/trading/close-positions":
            exit_row = next(
                value for value in app.orders.values() if value["item"]["request"]["side"] == "Sell"
            )
            exit_row["item"].update(status="CANCELED", confirmed_filled_qty="0")
            exit_row["item"]["order"]["exchange_status"] = "Cancelled"
            exit_row["fills"] = []
            app.balances = before
            raise httpx.ReadTimeout("private-error-sentinel", request=request)
        return response

    runner, client, owner, report = setup(tmp_path, handler)
    try:
        await ready(runner, client)
        buy = await runner.submit("buy", market_request())
        await runner.confirm(buy, require_fill=True)
        with pytest.raises(smoke.AppSmokeError, match="application_post_outcome_unknown"):
            await runner.close_cycle(buy)
        assert owner.close_command["attempted"]
        await runner.cleanup()
        assert report.data["cleanup"]["status"] == "failed"
        assert (
            report.data["cleanup_errors"][-1]["error_type"]
            == "allocated_close_already_attempted_get_resolution_only"
        )
        assert app.creates == 2
        assert (
            sum(request.url.path == "/api/v1/trading/close-positions" for request in app.requests)
            == 1
        )
        assert all(
            json.loads(request.content)["side"] == "Buy"
            for request in app.requests
            if request.method == "POST" and request.url.path == "/api/v1/orders"
        )
    finally:
        await client.http.aclose()


async def test_cleanup_does_not_exit_a_buy_without_complete_order_confirmation(
    tmp_path, monkeypatch
):
    app = Application()
    runner, client, _, report = setup(tmp_path, app)
    try:
        await ready(runner, client)
        buy = await runner.submit("buy", market_request())
        app.orders[buy]["item"]["order"]["exchange_status"] = None
        monkeypatch.setattr(smoke, "POLL_SECONDS", 0.01)
        await runner.cleanup()
        assert report.data["cleanup"]["status"] == "failed"
        assert (
            report.data["cleanup_errors"][-1]["error_type"]
            == "application_order_confirmation_timeout"
        )
        assert app.creates == 1
        assert not any(
            request.url.path == "/api/v1/trading/close-positions" for request in app.requests
        )
    finally:
        await client.http.aclose()
