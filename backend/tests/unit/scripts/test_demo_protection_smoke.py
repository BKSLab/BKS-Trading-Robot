"""Wire guard and durable intent invariants of the DEMO-only native-stop probe."""

import argparse
import json
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from scripts import demo_order_smoke as base
from scripts import demo_protection_smoke as smoke
from src.infrastructure.bybit.auth import BybitRequestSigner


def harness(tmp_path, handler):
    owner = base.Ownership("fixture")
    artifact = base.Artifact(tmp_path / "result.json", "native-cancel", base.CAP)
    client = smoke.ProtectionClient(
        BybitRequestSigner("fake-key", "fake-secret"),
        owner,
        artifact,
        transport=httpx.MockTransport(handler),
    )
    runner = smoke.ProtectionRunner(client, SimpleNamespace(), owner, artifact, base.CAP)
    runner.step = Decimal("0.00001")
    runner.instrument = SimpleNamespace(min_order_qty=Decimal("0.00001"), min_order_amt=Decimal(5))
    runner.ticker = AsyncMock(return_value=(Decimal(2200), Decimal(2201)))
    return runner, client, owner, artifact


async def test_probe_requires_opt_in_before_credentials(tmp_path, monkeypatch):
    monkeypatch.setattr(smoke, "credentials", lambda: pytest.fail("credentials accessed"))
    result = await smoke.run(
        argparse.Namespace(
            allow_demo_orders=False,
            scenario="native-cancel",
            output=tmp_path / "result.json",
        )
    )
    assert result["status"] == "skipped"


async def test_probe_guard_rejects_live_margin_and_foreign_cancel_before_wire(tmp_path):
    sent = []

    def handler(request):
        sent.append(request)
        return httpx.Response(200, json={"retCode": 0, "result": {}})

    _, client, owner, _ = harness(tmp_path, handler)
    link = owner.link("stop")
    owner.planned[link] = {
        "category": "spot",
        "symbol": "ETHUSDT",
        "orderFilter": "tpslOrder",
        "orderLinkId": link,
        "isLeverage": 1,
    }
    try:
        with pytest.raises(base.SmokeError, match="demo_origin_required"):
            await client.http.post(
                "https://api.bybit.com/v5/order/create", json=owner.planned[link]
            )
        with pytest.raises(base.SmokeError, match="margin_forbidden"):
            await client.http.post("/v5/order/create", json=owner.planned[link])
        with pytest.raises(base.SmokeError, match="scoped_cancel_required"):
            await client.http.post(
                "/v5/order/cancel",
                json={
                    "category": "spot",
                    "symbol": "ETHUSDT",
                    "orderLinkId": link,
                    "orderId": "foreign-higher-priority-id",
                    "orderFilter": "tpslOrder",
                },
            )
        with pytest.raises(base.SmokeError, match="operation_not_allowed"):
            await client.http.post("/v5/order/cancel-all", json={"symbol": "ETHUSDT"})
        assert not sent
    finally:
        await client.http.aclose()


async def test_native_stop_requires_owned_fill_quantity_and_persists_intent_before_wire(tmp_path):
    def handler(request):
        payload = json.loads(request.content)
        stored = json.loads((tmp_path / "result.json").read_text())
        assert stored["commands"][0]["request"] == payload
        assert stored["commands"][0]["status"] == "intent_recorded"
        raise httpx.ReadTimeout("ambiguous", request=request)

    runner, client, owner, _ = harness(tmp_path, handler)
    try:
        with pytest.raises(base.SmokeError, match="stop_exceeds_owned_net_fills"):
            await runner.native_stop_submit(Decimal("0.00358"), Decimal("2100"))
        buy = SimpleNamespace(
            side=SimpleNamespace(value="Buy"),
            qty=Decimal("0.003589"),
            fee=Decimal("0.000003589"),
            fee_asset="ETH",
        )
        runner.fills["own-buy"] = [buy]
        owner.planned["own-buy"] = {"side": "Buy"}
        with pytest.raises(base.SmokeError, match="unknown_post_outcome"):
            await runner.native_stop_submit(Decimal("0.00358"), Decimal("2100"))
        with pytest.raises(base.SmokeError, match="create_retry_or_unplanned_payload"):
            await runner.native_stop_submit(Decimal("0.00358"), Decimal("2100"))
        assert len(owner.attempted) == 1
    finally:
        await client.http.aclose()
