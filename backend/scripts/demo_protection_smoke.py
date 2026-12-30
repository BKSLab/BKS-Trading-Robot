"""Bounded DEMO-only Spot protection evidence; no account-wide cancellation.

Examples (artifact paths must be outside the repository)::

    python -m scripts.demo_protection_smoke --scenario preflight --output C:/.../preflight.json
    python -m scripts.demo_protection_smoke --allow-demo-orders --scenario attached-cancel \
        --output C:/.../attached-cancel.json

Attached children are recorded as unassociated observations unless an explicit
exchange identity contract exists. Matching timestamps/prices never establish
ownership. A create with an unknown result is never retried.
"""

import argparse
import asyncio
import json
import logging
from contextlib import suppress
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import httpx
from dotenv import get_key
from scripts import demo_order_smoke as base
from src.infrastructure.bybit.auth import BybitRequestSigner


class ProtectionTransport(httpx.AsyncBaseTransport):
    def __init__(self, owner, delegate):
        self.owner, self.delegate = owner, delegate

    async def handle_async_request(self, request):
        url, path = request.url, request.url.path
        if (
            url.scheme != "https"
            or url.host != "api-demo.bybit.com"
            or url.port not in (None, 443)
            or url.username
            or url.password
            or url.fragment
            or url.raw_path.split(b"?", 1)[0] != path.encode("ascii")
        ):
            raise base.SmokeError("demo_origin_required")
        if request.method == "GET" and path in base.GET_PATHS:
            pass
        elif request.method == "POST" and path in base.POST_PATHS:
            payload = json.loads(request.content)
            link = payload.get("orderLinkId")
            if link not in self.owner.planned:
                raise base.SmokeError("order_not_owned_by_run")
            if path.endswith("create"):
                if payload != self.owner.planned[link] or link in self.owner.attempted:
                    raise base.SmokeError("create_retry_or_unplanned_payload")
                if payload.get("category") != "spot" or payload.get("symbol") != base.SYMBOL:
                    raise base.SmokeError("spot_eth_only")
                if payload.get("isLeverage", 0) != 0:
                    raise base.SmokeError("margin_forbidden")
                self.owner.attempted.add(link)
            elif payload != {
                "category": "spot",
                "symbol": base.SYMBOL,
                "orderLinkId": link,
                "orderFilter": self.owner.planned[link]["orderFilter"],
            }:
                raise base.SmokeError("scoped_cancel_required")
        else:
            raise base.SmokeError("operation_not_allowed")
        response = await self.delegate.handle_async_request(request)
        if 300 <= response.status_code < 400:
            await response.aclose()
            raise base.SmokeError("redirect_rejected")
        return response

    async def aclose(self):
        await self.delegate.aclose()


class ProtectionClient(base.DemoClient):
    def __init__(self, signer, owner, artifact, *, transport=None):
        self.signer, self.owner, self.artifact = signer, owner, artifact
        self.http = httpx.AsyncClient(
            base_url=base.ORIGIN,
            timeout=8,
            follow_redirects=False,
            trust_env=False,
            transport=ProtectionTransport(
                owner, transport or httpx.AsyncHTTPTransport(trust_env=False)
            ),
        )


class ProtectionStream(base.DemoStream):
    def collect(self, message):
        topic = message.get("topic", "").partition(".")[0]
        if topic in {"order", "execution"}:
            for row in message.get("data", []):
                if row.get("category") == "spot" and row.get("symbol") == base.SYMBOL:
                    # Observation is deliberately distinct from an owned association.
                    self.artifact.data.setdefault(f"raw_ws_{topic}", []).append(row.copy())
                    self.artifact.save()
        super().collect(message)


class ProtectionRunner(base.Runner):
    async def snapshot(self, label):
        snapshot = {"orders": []}
        cursor = None
        for _ in range(10):
            params = {"category": "spot", "symbol": base.SYMBOL, "limit": 50, "openOnly": 0}
            if cursor:
                params["cursor"] = cursor
            result = await self.client.get("/v5/order/realtime", params)
            snapshot["orders"].extend(base.rows(result))
            next_cursor = result.get("nextPageCursor")
            if not next_cursor:
                break
            if next_cursor == cursor:
                raise base.SmokeError("order_pagination_incomplete")
            cursor = next_cursor
        else:
            raise base.SmokeError("order_pagination_incomplete")
        snapshot["balances"] = {key: str(value) for key, value in (await self.balances()).items()}
        snapshot["ticker"] = [str(value) for value in await self.ticker()]
        self.artifact.data.setdefault("snapshots", {})[label] = snapshot
        self.artifact.save()
        return snapshot

    async def preflight(self):
        await self.prepare()
        snapshot = await self.snapshot("preflight")
        prior = []
        # Read only known order harness artifacts, never arbitrary credentials files.
        paths = list((base.BACKEND.parent / ".local" / "bybit").glob("demo-*.json"))
        paths.extend(self.artifact.path.parent.glob("*.json"))
        for path in sorted(paths):
            if path == self.artifact.path:
                continue
            evidence = json.loads(path.read_text(encoding="utf-8"))
            if evidence.get("environment") != "demo" or evidence.get("symbol") != base.SYMBOL:
                continue
            cleanup = evidence.get("cleanup", {})
            commands = [
                command
                for command in evidence.get("commands", [])
                if command.get("order_link_id") and command.get("request", {}).get("side")
            ]
            prior.append(
                {
                    "artifact": str(path),
                    "status": evidence.get("status"),
                    "cleanup": cleanup,
                    "own_links": [item["order_link_id"] for item in commands],
                    "owned_residual_eth": evidence.get("owned_residual_eth"),
                }
            )
            if commands and not cleanup.get("no_active_own_orders"):
                for command in commands:
                    link = command["order_link_id"]
                    if command.get("error_type") == "api_rejected":
                        continue
                    result = await self.client.get(
                        "/v5/order/realtime",
                        {
                            "category": "spot",
                            "symbol": base.SYMBOL,
                            "orderLinkId": link,
                            "limit": 50,
                        },
                    )
                    found = [row for row in base.rows(result) if row.get("orderLinkId") == link]
                    if not found or any(
                        row.get("orderStatus") not in base.TERMINAL for row in found
                    ):
                        raise base.SmokeError("prior_cycle_requires_recovery")
        self.artifact.data["prior_harness_cycles"] = prior
        if snapshot["orders"]:
            raise base.SmokeError("existing_active_eth_orders_require_review")
        self.artifact.data["preflight"] = "passed"
        self.artifact.save()

    async def attached_submit(self):
        bid, _ = await self.ticker()
        price = base.floor_step(bid * Decimal("0.995"), self.instrument.tick_size)
        qty = base.floor_step(base.TARGET / price, self.step)
        self.check_quantity(qty, price)
        link = self.owner.link("attach")
        payload = {
            "category": "spot",
            "symbol": base.SYMBOL,
            "orderFilter": "Order",
            "isLeverage": 0,
            "orderLinkId": link,
            "side": "Buy",
            "orderType": "Limit",
            "qty": str(qty),
            "price": str(price),
            "timeInForce": "PostOnly",
            "takeProfit": str(base.floor_step(price * Decimal("1.02"), self.instrument.tick_size)),
            "stopLoss": str(base.floor_step(price * Decimal("0.98"), self.instrument.tick_size)),
            "tpOrderType": "Market",
            "slOrderType": "Market",
        }
        self.owner.planned[link] = payload.copy()
        intent = {"order_link_id": link, "request": payload, "status": "intent_recorded"}
        self.artifact.data["commands"].append(intent)
        self.artifact.save()
        try:
            result = await self.client.request("POST", "/v5/order/create", payload)
        except base.SmokeError as error:
            intent.update(base.safe_error(error))
            if error.code == "api_rejected":
                self.owner.rejected.add(link)
            self.artifact.save()
            raise
        if not result.get("orderId"):
            raise base.SmokeError("unknown_post_outcome")
        self.owner.order_ids[link] = result["orderId"]
        intent.update(status="acknowledged", order_id=result["orderId"])
        self.artifact.save()
        return link

    async def cancel(self, link):
        observed = await self.order_once(link)
        if observed is None:
            raise base.SmokeError("cancel_state_unknown")
        if observed["orderStatus"] not in base.ACTIVE:
            return
        payload = {
            "category": "spot",
            "symbol": base.SYMBOL,
            "orderLinkId": link,
            "orderFilter": self.owner.planned[link]["orderFilter"],
        }
        self.artifact.data["commands"].append(
            {
                "operation": "cancel",
                "request": payload,
                "status": "intent_recorded",
            }
        )
        self.artifact.save()
        await self.client.request("POST", "/v5/order/cancel", payload)

    async def attached_cancel(self):
        link = await self.attached_submit()
        row = await self.wait_order(link, base.ACTIVE | base.TERMINAL)
        self.artifact.data["entry_before_cancel"] = row
        await self.stream.wait_order(link, base.ACTIVE | base.TERMINAL)
        await self.snapshot("attached_before_cancel")
        await self.cancel(link)
        terminal = await self.wait_order(link, base.TERMINAL)
        self.artifact.data["entry_after_cancel"] = terminal
        fills = await self.confirm_fills(link, expect_filled=False)
        await self.snapshot("attached_after_cancel")
        if fills:
            raise base.SmokeError("unexpected_entry_fill_requires_owned_recovery")
        self.artifact.data["association_contract"] = {
            "status": "not_proven",
            "reason": "Spot parentOrderLinkId is not documented",
            "child_matching_by_price_or_time": "forbidden",
        }

    async def native_stop_submit(self, qty, trigger):
        known = [fill for fills in self.fills.values() for fill in fills]
        if qty <= 0 or qty != base.sell_quantity(known, self.step):
            raise base.SmokeError("stop_exceeds_owned_net_fills")
        bid, ask = await self.ticker()
        if not 0 < trigger < bid:
            raise base.SmokeError("stop_must_start_below_market")
        self.check_quantity(qty, ask * Decimal("1.005"))
        link = self.owner.link("stop")
        if link in self.owner.planned:
            raise base.SmokeError("create_retry_or_unplanned_payload")
        payload = {
            "category": "spot",
            "symbol": base.SYMBOL,
            "orderFilter": "tpslOrder",
            "isLeverage": 0,
            "orderLinkId": link,
            "side": "Sell",
            "orderType": "Market",
            "qty": str(qty),
            "triggerPrice": str(trigger),
        }
        self.owner.planned[link] = payload.copy()
        intent = {
            "order_link_id": link,
            "request": payload,
            "status": "intent_recorded",
            "provenance": {
                "entry_order_link_ids": [
                    key for key, value in self.owner.planned.items() if value["side"] == "Buy"
                ],
                "owned_net_quantity": str(base.sell_quantity(known, self.step)),
            },
        }
        self.artifact.data["commands"].append(intent)
        self.artifact.save()
        try:
            result = await self.client.request("POST", "/v5/order/create", payload)
        except base.SmokeError as error:
            intent.update(base.safe_error(error))
            if error.code == "api_rejected":
                self.owner.rejected.add(link)
            self.artifact.save()
            raise
        if not result.get("orderId"):
            raise base.SmokeError("unknown_post_outcome")
        self.owner.order_ids[link] = result["orderId"]
        intent.update(status="acknowledged", order_id=result["orderId"])
        self.artifact.save()
        return link

    async def native_scenario(self, *, trigger_probe=False):
        before = await self.balances()
        buy_link = await self.submit(
            "buy",
            {
                "side": "Buy",
                "orderType": "Market",
                "qty": str(base.TARGET),
                "marketUnit": "quoteCoin",
                "slippageToleranceType": "Percent",
                "slippageTolerance": "0.5",
            },
        )
        fills = await self.confirm_fills(buy_link)
        quantity = base.sell_quantity(fills, self.step)
        bid, _ = await self.ticker()
        trigger = base.floor_step(
            bid * Decimal("0.9999" if trigger_probe else "0.995"),
            self.instrument.tick_size,
        )
        stop_link = await self.native_stop_submit(quantity, trigger)
        raw_stop = await self.wait_order(stop_link, base.ACTIVE | base.TERMINAL)
        self.artifact.data["native_stop_after_create"] = raw_stop
        if (
            raw_stop.get("orderLinkId") != stop_link
            or raw_stop.get("stopOrderType") != "tpslOrder"
            or base.number(raw_stop.get("qty")) != quantity
            or base.number(raw_stop.get("triggerPrice")) != trigger
        ):
            raise base.SmokeError("native_stop_readback_mismatch")
        await self.stream.wait_order(stop_link, base.ACTIVE | base.TERMINAL)
        await self.snapshot("native_stop_confirmed")
        if trigger_probe:
            await self.confirm_fills(stop_link)
        else:
            await self.cancel(stop_link)
            await self.confirm_fills(stop_link, expect_filled=False)
        terminal = await self.wait_order(stop_link, base.TERMINAL)
        self.artifact.data["native_stop_terminal_before_app_exit"] = terminal
        await self.snapshot("native_stop_terminal")
        known = [fill for values in self.fills.values() for fill in values]
        remaining = base.sell_quantity(known, self.step)
        if remaining > 0:
            exit_link = await self.sell("close", remaining)
            await self.confirm_fills(exit_link)
        await self.check_balances(before)
        await self.snapshot("native_cycle_closed")
        self.artifact.data["native_contract"] = {
            "status": "passed",
            "filter": "tpslOrder",
            "native_identity": "exact own orderLinkId",
            "app_exit_only_after_native_terminal": True,
            "trigger_verified": trigger_probe,
        }


def credentials():
    for path in (base.BACKEND.parent / ".local/demo/backend.env", base.BACKEND / ".env"):
        key, secret = get_key(path, "BYBIT_DEMO_API_KEY"), get_key(path, "BYBIT_DEMO_API_SECRET")
        if key and secret:
            return key, secret
    raise base.SmokeError("demo_credentials_missing")


async def synchronized_signer(key, secret, artifact):
    before = datetime.now(UTC)
    async with httpx.AsyncClient(timeout=8, trust_env=False, follow_redirects=False) as clock:
        response = await clock.get(base.ORIGIN + "/v5/market/time")
    after = datetime.now(UTC)
    if response.status_code != 200:
        raise base.SmokeError("demo_clock_unavailable")
    payload = response.json()
    if payload.get("retCode") != 0:
        raise base.SmokeError("demo_clock_unavailable")
    exchange = datetime.fromtimestamp(int(payload["result"]["timeNano"]) / 1_000_000_000, UTC)
    offset = exchange - (before + (after - before) / 2)
    if abs(offset) > timedelta(seconds=30):
        raise base.SmokeError("demo_clock_skew_exceeds_limit")
    artifact.data["clock_offset_ms"] = round(offset.total_seconds() * 1000)
    return BybitRequestSigner(key, secret, utc_now=lambda: datetime.now(UTC) + offset)


async def run(args):
    if args.scenario != "preflight" and not args.allow_demo_orders:
        return {"status": "skipped", "reason": "demo_orders_not_authorized"}
    output = args.output.resolve()
    if output.is_relative_to(base.BACKEND.parent):
        raise base.SmokeError("artifact_must_be_outside_repository")
    if output.exists():
        raise base.SmokeError("artifact_exists_no_replay")
    owner = base.Ownership()
    artifact = base.Artifact(output, args.scenario, base.CAP)
    artifact.data["limitations"] = [
        "DEMO-only evidence; live prohibited",
        "Unassociated attached children never establish ownership",
    ]
    key, secret = credentials()
    artifact.secrets = (key, secret)
    signer = await synchronized_signer(key, secret, artifact)
    client = ProtectionClient(signer, owner, artifact)
    stream = ProtectionStream(signer, owner, artifact)
    runner = ProtectionRunner(client, stream, owner, artifact, base.CAP)
    try:
        artifact.save()
        await runner.preflight()
        if args.scenario != "preflight":
            await stream.open()
        if args.scenario == "attached-cancel":
            await runner.attached_cancel()
        elif args.scenario in {"native-cancel", "native-trigger"}:
            await runner.native_scenario(trigger_probe=args.scenario == "native-trigger")
        artifact.data["status"] = "passed"
    except Exception as error:
        artifact.data.update(base.safe_error(error))
    finally:
        # No blind flatten of an attached fill: its unknown children could race.
        if args.scenario in {"native-cancel", "native-trigger"}:
            with suppress(Exception):
                await runner.cleanup()
        else:
            for link in owner.planned:
                if link in owner.rejected:
                    continue
                with suppress(Exception):
                    await runner.cancel(link)
        for close in (stream.close, client.http.aclose):
            with suppress(Exception):
                await close()
        artifact.save()
    return artifact


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--allow-demo-orders", action="store_true")
    parser.add_argument(
        "--scenario",
        choices=("preflight", "attached-cancel", "native-cancel", "native-trigger"),
        default="preflight",
    )
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    logging.disable(logging.CRITICAL)
    try:
        result = asyncio.run(run(args))
        data = result.data if isinstance(result, base.Artifact) else result
        print(
            json.dumps(
                {key: data.get(key) for key in ("status", "error_type", "retCode", "preflight")}
            )
        )
        return 0 if data["status"] == "passed" else 1
    except Exception as error:
        print(json.dumps(base.safe_error(error)))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
