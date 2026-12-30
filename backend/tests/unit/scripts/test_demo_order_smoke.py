import argparse
import json
from datetime import UTC, datetime
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from scripts import demo_order_smoke as smoke
from src.infrastructure.bybit.auth import BybitRequestSigner
from src.infrastructure.bybit.mappers import map_fill
from websockets.datastructures import Headers
from websockets.exceptions import InvalidStatus
from websockets.http11 import Response


def args(**changes):
    return argparse.Namespace(
        **(
            {"allow_demo_orders": False, "max_notional": "10", "scenario": "cancel", "output": None}
            | changes
        )
    )


def setup(tmp_path, handler):
    owner = smoke.Ownership("fixture")
    artifact = smoke.Artifact(tmp_path / "result.json", "cancel", Decimal(10))
    client = smoke.DemoClient(
        BybitRequestSigner("key-sentinel", "secret-sentinel"),
        owner,
        artifact,
        transport=httpx.MockTransport(handler),
    )
    stream = SimpleNamespace(wait_order=AsyncMock(), wait_fills=AsyncMock())
    runner = smoke.Runner(client, stream, owner, artifact, Decimal(10))
    runner.instrument = SimpleNamespace(
        min_order_qty=Decimal("0.00001"), min_order_amt=Decimal(5), tick_size=Decimal("0.01")
    )
    runner.step = Decimal("0.00001")
    runner.quote_step = Decimal("0.000001")
    return runner, client, owner, artifact


def buy_payload(qty="8"):
    return {
        "side": "Buy",
        "orderType": "Market",
        "qty": qty,
        "marketUnit": "quoteCoin",
        "slippageToleranceType": "Percent",
        "slippageTolerance": "0.5",
    }


def fill(link, *, side="Buy", qty="0.00325", fee="0.00000325", asset="ETH", exec_id="exec-1"):
    return {
        "execId": exec_id,
        "orderId": f"order-{link}",
        "orderLinkId": link,
        "symbol": "ETHUSDT",
        "side": side,
        "execPrice": "2457.03",
        "execQty": qty,
        "execFee": fee,
        "feeCurrency": asset,
        "execTime": str(int(datetime.now(UTC).timestamp() * 1000)),
    }


async def test_opt_in_is_checked_before_credentials_or_network(monkeypatch):
    def forbidden(*_args, **_kwargs):
        pytest.fail("credentials/network accessed before authorization")

    monkeypatch.setattr(smoke, "get_key", forbidden)
    monkeypatch.setattr(smoke, "DemoClient", forbidden)
    assert await smoke.run(args()) == {"status": "skipped", "reason": "demo_orders_not_authorized"}


@pytest.mark.parametrize("value", ["10.01", "100", "0", "-1", "NaN", "Infinity"])
async def test_invalid_notional_cap_fails_before_credentials(value, monkeypatch):
    monkeypatch.setattr(smoke, "get_key", lambda *_a: pytest.fail("credentials accessed"))
    with pytest.raises(smoke.SmokeError):
        await smoke.run(args(allow_demo_orders=True, max_notional=value))


async def test_host_paths_and_owned_cancel_are_guarded_before_wire(tmp_path):
    recorded = []

    def handle(request):
        recorded.append(request)
        return httpx.Response(200, json={"retCode": 0, "result": {}})

    _, client, owner, _ = setup(tmp_path, handle)
    link = owner.link("buy")
    owner.planned[link] = {"category": "spot", "symbol": "ETHUSDT", "orderLinkId": link}
    try:
        for url in (
            "https://api.bybit.com/v5/order/create",
            "https://api-demo.bybit.com.evil.test/v5/order/create",
            "http://api-demo.bybit.com/v5/order/create",
        ):
            with pytest.raises(smoke.SmokeError):
                await client.http.post(url, json=owner.planned[link])
        for path in ("/v5/order/cancel-all", "/v5/order/amend", "/v5/account/demo-apply-money"):
            with pytest.raises(smoke.SmokeError):
                await client.http.post(path, json=owner.planned[link])
        with pytest.raises(smoke.SmokeError, match="order_not_owned_by_run"):
            await client.http.post(
                "/v5/order/cancel",
                json={
                    "category": "spot",
                    "symbol": "ETHUSDT",
                    "orderLinkId": "bks-demo-another-run",
                },
            )
        with pytest.raises(smoke.SmokeError, match="scoped_cancel_required"):
            await client.http.post(
                "/v5/order/cancel",
                json={
                    "category": "spot",
                    "symbol": "ETHUSDT",
                    "orderLinkId": link,
                    "orderId": "foreign-priority-id",
                },
            )
        assert recorded == []
    finally:
        await client.http.aclose()


async def test_http_redirect_is_blocked_without_followup(tmp_path):
    recorded = []

    def handle(request):
        recorded.append(request)
        return httpx.Response(302, headers={"Location": "https://api.bybit.com/v5/order/create"})

    _, client, _, _ = setup(tmp_path, handle)
    client.http.follow_redirects = True
    try:
        with pytest.raises(smoke.SmokeError, match="redirect_rejected"):
            await client.get("/v5/market/tickers")
        assert len(recorded) == 1
    finally:
        await client.http.aclose()


async def test_intent_is_durable_before_post_and_create_cannot_repeat_after_unknown(tmp_path):
    requests = []
    observed = {}
    artifact_path = tmp_path / "result.json"

    def handle(request):
        requests.append(request)
        if request.method == "POST":
            payload = json.loads(request.content)
            stored = json.loads(artifact_path.read_text(encoding="utf-8"))
            assert stored["commands"][0]["status"] == "intent_recorded"
            assert stored["commands"][0]["request"] == payload
            observed.update(
                {
                    "orderLinkId": payload["orderLinkId"],
                    "orderId": "own-order",
                    "orderStatus": "New",
                }
            )
            raise httpx.ReadTimeout("key-sentinel secret-sentinel", request=request)
        assert request.url.params["orderLinkId"] == observed["orderLinkId"]
        return httpx.Response(200, json={"retCode": 0, "result": {"list": [observed]}})

    runner, client, owner, artifact = setup(tmp_path, handle)
    artifact.secrets = ("key-sentinel", "secret-sentinel")
    try:
        with pytest.raises(smoke.SmokeError, match="unknown_post_outcome"):
            await runner.submit("buy", buy_payload())
        with pytest.raises(smoke.SmokeError, match="create_retry_or_unplanned_payload"):
            await runner.submit("buy", buy_payload())
        with pytest.raises(smoke.SmokeError, match="create_retry_or_unplanned_payload"):
            await client.request("POST", "/v5/order/create", owner.planned[owner.link("buy")])
        assert sum(request.method == "POST" for request in requests) == 1
        assert artifact.data["commands"][0]["observed_after_unknown_post"] == "New"
        output = artifact_path.read_text(encoding="utf-8")
        assert "key-sentinel" not in output and "secret-sentinel" not in output
    finally:
        await client.http.aclose()


async def test_failed_intent_persistence_prevents_post(tmp_path, monkeypatch):
    requests = []
    runner, client, _, artifact = setup(tmp_path, lambda request: requests.append(request))
    monkeypatch.setattr(artifact, "save", lambda: (_ for _ in ()).throw(OSError("disk full")))
    try:
        with pytest.raises(OSError):
            await runner.submit("buy", buy_payload())
        assert requests == []
    finally:
        await client.http.aclose()


@pytest.mark.parametrize(
    "payload",
    [
        buy_payload("10.01"),
        buy_payload() | {"marketUnit": "baseCoin"},
        buy_payload() | {"symbol": "BTCUSDT"},
        buy_payload() | {"isLeverage": 1},
        buy_payload() | {"slippageTolerance": "10"},
    ],
)
async def test_invalid_creates_never_reach_network(tmp_path, payload):
    requests = []
    runner, client, _, _ = setup(tmp_path, lambda request: requests.append(request))
    try:
        with pytest.raises(smoke.SmokeError):
            await runner.submit("buy", payload)
        assert requests == []
    finally:
        await client.http.aclose()


def test_sell_quantity_uses_exact_deduplicated_fills_and_base_fee_not_wallet():
    item = map_fill(fill("bks-demo-own"), observed_at=datetime.now(UTC))
    qty = smoke.sell_quantity([item], Decimal("0.00001"))
    assert qty == Decimal("0.00324")
    assert qty < Decimal(1)  # The pre-existing demo ETH balance is never an input.
    assert smoke.floor_step(Decimal("0.00000999"), Decimal("0.00001")) == 0


async def test_oversized_sell_cannot_use_existing_wallet_eth(tmp_path):
    runner, client, _, _ = setup(tmp_path, lambda request: pytest.fail("network reached"))
    runner.fills["own"] = [map_fill(fill("own"), observed_at=datetime.now(UTC))]
    try:
        with pytest.raises(smoke.SmokeError, match="sell_exceeds_owned_net_fills"):
            await runner.submit(
                "sell",
                {
                    "side": "Sell",
                    "orderType": "Market",
                    "qty": "1",
                    "marketUnit": "baseCoin",
                    "slippageToleranceType": "Percent",
                    "slippageTolerance": "0.5",
                },
            )
    finally:
        await client.http.aclose()


def test_no_minimum_topup_or_over_cap_quantity(tmp_path):
    runner, _, _, _ = setup(tmp_path, lambda _request: None)
    with pytest.raises(smoke.SmokeError, match="below_exchange_minimum_no_topup"):
        runner.check_quantity(Decimal("0.001"), Decimal(2457))
    with pytest.raises(smoke.SmokeError, match="quantity_or_notional_cap_exceeded"):
        runner.check_quantity(Decimal("0.01"), Decimal(2457))


async def test_ws_only_collects_current_run_orders_and_exec_ids(tmp_path):
    _, client, owner, artifact = setup(tmp_path, lambda _request: None)
    link = owner.link("buy")
    owner.planned[link] = {}
    stream = smoke.DemoStream(client.signer, owner, artifact)
    stream.collect({"topic": "execution.spot", "data": [fill("foreign"), fill(link)]})
    stream.collect(
        {
            "topic": "order.spot",
            "data": [
                {"symbol": "ETHUSDT", "orderLinkId": "foreign", "orderStatus": "New"},
                {
                    "symbol": "ETHUSDT",
                    "orderLinkId": link,
                    "orderStatus": "Filled",
                    "orderId": "owned",
                    "cumExecQty": "0.00325",
                },
            ],
        }
    )
    try:
        assert len(artifact.data["ws_executions"]) == 1
        assert artifact.data["ws_executions"][0]["order_link_id"] == link
        assert len(artifact.data["ws_orders"]) == 1
        stream.connection = SimpleNamespace(send=AsyncMock())
        with pytest.raises(smoke.SmokeError, match="ws_operation_not_allowed"):
            await stream.send({"op": "order.create", "args": []})
        stream.connection.send.assert_not_called()
    finally:
        await client.http.aclose()


def test_ws_origin_and_redirect_are_pinned():
    with pytest.raises(smoke.SmokeError):
        smoke._DemoConnect("wss://stream.bybit.com/v5/private")
    connector = smoke._DemoConnect(smoke.PRIVATE_WS)
    error = connector.process_redirect(
        InvalidStatus(
            Response(302, "Found", Headers({"Location": "wss://elsewhere.invalid/private"}))
        )
    )
    assert str(error) == "redirect_rejected"


class Exchange:
    def __init__(self):
        self.orders = {}
        self.executions = {}
        self.requests = []
        self.balances = {"ETH": Decimal(1), "USDT": Decimal(10000)}

    def __call__(self, request):
        self.requests.append(request)
        path = request.url.path
        params = dict(request.url.params)
        if request.method == "POST":
            params = json.loads(request.content)
            link = params["orderLinkId"]
            if path.endswith("create"):
                status = "New" if params["orderType"] == "Limit" else "Filled"
                qty = (
                    Decimal("0.00325")
                    if params.get("marketUnit") == "quoteCoin"
                    else Decimal(params["qty"])
                )
                self.orders[link] = {
                    "orderId": f"order-{link}",
                    "orderLinkId": link,
                    "orderStatus": status,
                    "cumExecQty": "0" if status == "New" else str(qty),
                }
                self.executions[link] = []
                if status == "Filled":
                    buy = params["side"] == "Buy"
                    fee = (
                        qty * Decimal("0.001")
                        if buy
                        else qty * Decimal("2457.03") * Decimal("0.001")
                    )
                    item = fill(
                        link,
                        side=params["side"],
                        qty=str(qty),
                        fee=str(fee),
                        asset="ETH" if buy else "USDT",
                        exec_id=f"exec-{link}",
                    )
                    self.executions[link] = [
                        item,
                        item.copy(),
                    ]  # REST duplicates must be deduplicated.
                    self.balances["ETH"] += qty - fee if buy else -qty
                    self.balances["USDT"] += (
                        -qty * Decimal("2457.03") if buy else qty * Decimal("2457.03") - fee
                    )
            else:
                self.orders[link]["orderStatus"] = "Cancelled"
            result = {"orderId": f"order-{link}", "orderLinkId": link}
        elif path.endswith("instruments-info"):
            result = {
                "list": [
                    {
                        "symbol": "ETHUSDT",
                        "baseCoin": "ETH",
                        "quoteCoin": "USDT",
                        "status": "Trading",
                        "priceFilter": {"tickSize": "0.01"},
                        "lotSizeFilter": {
                            "basePrecision": "0.00001",
                            "quotePrecision": "0.000001",
                            "minOrderQty": "0.00001",
                            "minOrderAmt": "5",
                        },
                    }
                ]
            }
        elif path.endswith("tickers"):
            result = {"list": [{"bid1Price": "2457.03", "ask1Price": "2457.04"}]}
        elif path.endswith("wallet-balance"):
            result = {
                "list": [
                    {
                        "coin": [
                            {
                                "coin": asset,
                                "walletBalance": str(total),
                                "spotBorrow": "0",
                                "locked": "0",
                            }
                            for asset, total in self.balances.items()
                        ]
                    }
                ]
            }
        elif path.endswith("execution/list"):
            result = {"list": self.executions.get(params["orderLinkId"], [])}
        else:
            item = self.orders.get(params["orderLinkId"])
            result = {"list": [item] if item else []}
        return httpx.Response(200, json={"retCode": 0, "retMsg": "never-publish", "result": result})


@pytest.mark.parametrize("scenario", ["cancel", "roundtrip"])
async def test_scenarios_confirm_cleanup_fills_and_balance_deltas(tmp_path, scenario):
    exchange = Exchange()
    runner, client, owner, artifact = setup(tmp_path, exchange)
    try:
        await runner.scenario(scenario)
        await runner.cleanup()
        assert artifact.data["balance_reconciliation"] == "passed"
        assert artifact.data["cleanup"]["status"] == "passed"
        assert artifact.data["cleanup"]["no_active_own_orders"] is True
        assert artifact.data["owned_dust_below_step"] is True
        assert all(
            len(link) <= 36 and link.startswith("bks-demo-fixture-") for link in owner.planned
        )
        posts = [request for request in exchange.requests if request.method == "POST"]
        assert len(posts) == 2
        assert all(
            request.url.host == "api-demo.bybit.com" and request.url.path in smoke.POST_PATHS
            for request in posts
        )
        if scenario == "roundtrip":
            sell = json.loads(posts[-1].content)
            assert sell["qty"] == "0.00324"
            assert artifact.data["owned_residual_eth"] == "0.00000675"
            assert len(artifact.data["rest_executions"][owner.link("buy")]) == 1
    finally:
        await client.http.aclose()


async def test_unknown_unresolved_create_does_not_retry_or_sell_existing_balance(
    tmp_path, monkeypatch
):
    requests = []

    def handle(request):
        requests.append(request)
        if request.method == "POST":
            raise httpx.ReadTimeout("secret-sentinel", request=request)
        return httpx.Response(200, json={"retCode": 0, "result": {"list": []}})

    monkeypatch.setattr(smoke, "POLL_SECONDS", 0.01)
    runner, client, _, artifact = setup(tmp_path, handle)
    try:
        with pytest.raises(smoke.SmokeError, match="unknown_post_outcome"):
            await runner.submit("buy", buy_payload())
        await runner.cleanup()
        assert sum(request.method == "POST" for request in requests) == 1
        assert artifact.data["cleanup"]["status"] == "failed"
        assert artifact.data["cleanup"]["no_active_own_orders"] is False
    finally:
        await client.http.aclose()


async def test_finally_cleanup_sells_only_proven_acquisition_after_scenario_error(
    tmp_path, monkeypatch
):
    exchange = Exchange()
    keys_read = []
    original_client = smoke.DemoClient

    def credentials(_path, name):
        keys_read.append(name)
        return "fixture-demo-key" if name.endswith("API_KEY") else "fixture-demo-secret"

    def client_factory(signer, owner, artifact):
        return original_client(signer, owner, artifact, transport=httpx.MockTransport(exchange))

    async def failed_scenario(self, _name):
        await self.prepare()
        link = await self.submit("buy", buy_payload())
        await self.confirm_fills(link)
        raise smoke.SmokeError("controlled_scenario_failure")

    monkeypatch.setattr(smoke, "get_key", credentials)
    monkeypatch.setattr(smoke, "DemoClient", client_factory)
    monkeypatch.setattr(
        smoke,
        "DemoStream",
        lambda *_a: SimpleNamespace(
            open=AsyncMock(), close=AsyncMock(), wait_order=AsyncMock(), wait_fills=AsyncMock()
        ),
    )
    monkeypatch.setattr(smoke.Runner, "scenario", failed_scenario)
    result = await smoke.run(
        args(allow_demo_orders=True, scenario="roundtrip", output=tmp_path / "finally.json")
    )
    assert result.data["status"] == "failed"
    assert result.data["error_type"] == "controlled_scenario_failure"
    assert result.data["cleanup"]["status"] == "passed"
    assert result.data["owned_residual_eth"] == "0.00000675"
    assert keys_read == ["BYBIT_DEMO_API_KEY", "BYBIT_DEMO_API_SECRET"]
    posts = [
        json.loads(request.content) for request in exchange.requests if request.method == "POST"
    ]
    assert [payload["side"] for payload in posts] == ["Buy", "Sell"]
    assert posts[-1]["qty"] == "0.00324"
    assert posts[-1]["orderLinkId"].endswith("-cleanup")


async def test_rejected_api_response_does_not_expose_retmsg(tmp_path):
    def handle(_request):
        return httpx.Response(
            200, json={"retCode": 10001, "retMsg": "key-sentinel secret-sentinel", "result": {}}
        )

    runner, client, _, artifact = setup(tmp_path, handle)
    artifact.secrets = ("key-sentinel", "secret-sentinel")
    try:
        with pytest.raises(smoke.SmokeError) as caught:
            await runner.submit("buy", buy_payload())
        assert smoke.safe_error(caught.value)["retCode"] == 10001
        assert "sentinel" not in str(caught.value)
        assert "sentinel" not in artifact.rendered()
    finally:
        await client.http.aclose()
