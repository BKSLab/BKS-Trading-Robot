"""Explicit, bounded Bybit Demo acceptance, isolated from application execution.

    python -m scripts.demo_order_smoke --allow-demo-orders --scenario cancel
    python -m scripts.demo_order_smoke --allow-demo-orders --scenario roundtrip

Only demo credentials are loaded. Every create intent is durably recorded before
its single POST attempt. This API harness does not verify the app journal/outbox,
attached protection, TP/SL, partial-fill recovery or production readiness.
"""

import argparse
import asyncio
import json
import logging
import os
import re
import uuid
from contextlib import suppress
from datetime import UTC, datetime
from decimal import ROUND_DOWN, Decimal
from pathlib import Path
from typing import Any

import httpx
from dotenv import get_key
from src.infrastructure.bybit.auth import BybitRequestSigner, serialize_json_body
from src.infrastructure.bybit.mappers import map_fill, map_instrument, map_unified_asset_balance
from src.infrastructure.bybit.ws_private import PRIVATE_TOPICS
from websockets.asyncio.client import connect
from websockets.exceptions import InvalidStatus

ORIGIN = "https://api-demo.bybit.com"
PRIVATE_WS = "wss://stream-demo.bybit.com/v5/private"
SYMBOL = "ETHUSDT"
CAP = Decimal("10")
TARGET = Decimal("8")
POLL_SECONDS = 20
GET_PATHS = frozenset(
    {
        "/v5/market/instruments-info",
        "/v5/market/tickers",
        "/v5/account/wallet-balance",
        "/v5/order/realtime",
        "/v5/order/history",
        "/v5/execution/list",
    }
)
POST_PATHS = frozenset({"/v5/order/create", "/v5/order/cancel"})
ACTIVE = frozenset({"New", "PartiallyFilled", "Untriggered", "Triggered", "Created"})
TERMINAL = frozenset({"Filled", "Cancelled", "Rejected", "Deactivated", "PartiallyFilledCanceled"})
BACKEND = Path(__file__).resolve().parents[1]


class SmokeError(Exception):
    def __init__(self, code: str, *, ret_code: int | None = None) -> None:
        self.code = code
        self.ret_code = ret_code if type(ret_code) is int else None
        super().__init__(code)


def safe_error(error: Exception) -> dict[str, Any]:
    result: dict[str, Any] = {
        "status": "failed",
        "error_type": error.code if isinstance(error, SmokeError) else "unexpected_error",
    }
    if isinstance(error, TimeoutError):
        result["error_type"] = "bounded_timeout"
    if isinstance(error, SmokeError) and error.ret_code is not None:
        result["retCode"] = error.ret_code
    return result


def number(value: Any) -> Decimal:
    try:
        result = Decimal(str(value))
    except Exception:
        raise SmokeError("invalid_number") from None
    if not result.is_finite():
        raise SmokeError("invalid_number")
    return result


def floor_step(value: Decimal, step: Decimal) -> Decimal:
    if step <= 0 or value < 0:
        raise SmokeError("invalid_quantity")
    return (value / step).to_integral_value(rounding=ROUND_DOWN) * step


def validate_cap(value: Decimal) -> Decimal:
    if not value.is_finite() or not 0 < value <= CAP:
        raise SmokeError("notional_cap_must_be_positive_and_at_most_10")
    return value


def rows(result: dict[str, Any]) -> list[dict[str, Any]]:
    values = result.get("list")
    if not isinstance(values, list) or not all(isinstance(value, dict) for value in values):
        raise SmokeError("invalid_response")
    return values


class Artifact:
    def __init__(self, path: Path, scenario: str, cap: Decimal) -> None:
        self.path = path
        self.secrets: tuple[str, ...] = ()
        self.data: dict[str, Any] = {
            "environment": "demo",
            "symbol": SYMBOL,
            "scenario": scenario,
            "max_notional_usdt": str(cap),
            "started_at": datetime.now(UTC).isoformat(),
            "status": "running",
            "commands": [],
            "http": [],
            "ws_orders": [],
            "ws_executions": [],
            "limitations": [
                "API harness; application journal/outbox not exercised",
                "TP/SL, attached orders and partial-fill recovery not accepted",
                "Demo evidence does not enable live execution",
            ],
        }

    def rendered(self) -> str:
        result = json.dumps(self.data, ensure_ascii=False, indent=2)
        for value in self.secrets:
            if value:
                result = result.replace(value, "[REDACTED]")
        return result

    def save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.path.with_suffix(self.path.suffix + ".tmp")
        with temporary.open("w", encoding="utf-8") as stream:
            stream.write(self.rendered() + "\n")
            stream.flush()
            os.fsync(stream.fileno())
        temporary.replace(self.path)


class Ownership:
    def __init__(self, run_id: str | None = None) -> None:
        self.run_id = run_id or uuid.uuid4().hex[:16]
        self.planned: dict[str, dict[str, Any]] = {}
        self.attempted: set[str] = set()
        self.rejected: set[str] = set()
        self.order_ids: dict[str, str] = {}

    def link(self, label: str) -> str:
        value = f"bks-demo-{self.run_id}-{label}"
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,36}", value):
            raise SmokeError("invalid_run_id")
        return value

    def owns(self, row: dict[str, Any], link: str | None = None) -> bool:
        candidate = row.get("orderLinkId")
        if candidate in self.planned and (link is None or candidate == link):
            return True
        return any(
            row.get("orderId") == order_id and (link is None or owned_link == link)
            for owned_link, order_id in self.order_ids.items()
        )


class _DemoTransport(httpx.AsyncBaseTransport):
    def __init__(self, owner: Ownership, delegate: httpx.AsyncBaseTransport) -> None:
        self.owner, self.delegate = owner, delegate

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        url = request.url
        path = url.path
        if (
            url.scheme != "https"
            or url.host != "api-demo.bybit.com"
            or url.port not in (None, 443)
            or url.username
            or url.password
            or url.fragment
            or url.raw_path.split(b"?", 1)[0] != path.encode("ascii")
        ):
            raise SmokeError("demo_origin_required")
        if request.method == "GET" and path in GET_PATHS:
            pass
        elif request.method == "POST" and path in POST_PATHS:
            payload = json.loads(request.content)
            link = payload.get("orderLinkId")
            if link not in self.owner.planned:
                raise SmokeError("order_not_owned_by_run")
            if path.endswith("create"):
                if payload != self.owner.planned[link] or link in self.owner.attempted:
                    raise SmokeError("create_retry_or_unplanned_payload")
                self.owner.attempted.add(link)
            elif payload != {"category": "spot", "symbol": SYMBOL, "orderLinkId": link}:
                raise SmokeError("scoped_cancel_required")
        else:
            raise SmokeError("operation_not_allowed")
        response = await self.delegate.handle_async_request(request)
        if 300 <= response.status_code < 400:
            await response.aclose()
            raise SmokeError("redirect_rejected")
        return response

    async def aclose(self) -> None:
        await self.delegate.aclose()


class DemoClient:
    def __init__(self, signer, owner, artifact, *, transport=None) -> None:
        self.signer, self.owner, self.artifact = signer, owner, artifact
        self.http = httpx.AsyncClient(
            base_url=ORIGIN,
            timeout=8,
            follow_redirects=False,
            trust_env=False,
            transport=_DemoTransport(
                owner,
                transport if transport is not None else httpx.AsyncHTTPTransport(trust_env=False),
            ),
        )

    async def request(self, method, path, params=None):
        params = params or {}
        if path not in (GET_PATHS if method == "GET" else POST_PATHS):
            raise SmokeError("operation_not_allowed")
        query = httpx.QueryParams(params) if method == "GET" else None
        body = serialize_json_body(params) if method == "POST" else ""
        headers = self.signer.rest_headers(
            query_string=str(query) if query is not None else "", json_body=body
        )
        try:
            response = await self.http.request(
                method,
                path,
                params=query,
                content=body or None,
                headers=headers | {"Content-Type": "application/json"},
            )
        except SmokeError:
            raise
        except Exception:
            raise SmokeError(
                "unknown_post_outcome" if method == "POST" else "read_transport_error"
            ) from None
        evidence = {
            "method": method,
            "path": path,
            "params": dict(params),
            "http_status": response.status_code,
        }
        self.artifact.data["http"].append(evidence)
        try:
            payload = response.json()
        except Exception:
            raise SmokeError(
                "unknown_post_outcome" if method == "POST" else "invalid_response"
            ) from None
        ret_code = payload.get("retCode") if isinstance(payload, dict) else None
        if type(ret_code) is int:
            evidence["retCode"] = ret_code
        if response.status_code != 200 or type(ret_code) is not int:
            raise SmokeError("unknown_post_outcome" if method == "POST" else "http_error")
        if ret_code != 0:
            raise SmokeError("api_rejected", ret_code=ret_code)
        result = payload.get("result")
        if not isinstance(result, dict):
            raise SmokeError("unknown_post_outcome" if method == "POST" else "invalid_response")
        return result

    async def get(self, path, params=None):
        return await self.request("GET", path, params)


class _DemoConnect(connect):
    def __init__(self, url: str) -> None:
        if url != PRIVATE_WS:
            raise SmokeError("demo_ws_origin_required")
        super().__init__(
            url,
            proxy=None,
            ping_interval=None,
            open_timeout=8,
            close_timeout=2,
            logger=logging.Logger("demo.orders.wire", level=logging.CRITICAL + 1),
        )

    def process_redirect(self, error):
        return SmokeError(
            "redirect_rejected" if isinstance(error, InvalidStatus) else "ws_transport_error"
        )


def fill_evidence(fill) -> dict[str, str]:
    return {
        "exec_id": fill.exec_id,
        "order_id": fill.order_id or "",
        "order_link_id": fill.order_link_id or "",
        "side": fill.side.value,
        "qty": str(fill.qty),
        "price": str(fill.price),
        "fee": str(fill.fee),
        "fee_asset": fill.fee_asset,
    }


class DemoStream:
    def __init__(self, signer, owner, artifact) -> None:
        self.signer, self.owner, self.artifact = signer, owner, artifact
        self.connection = None
        self.reader = None
        self.failed = False

    async def send(self, payload):
        if payload.get("op") not in {"auth", "subscribe", "ping"}:
            raise SmokeError("ws_operation_not_allowed")
        if payload["op"] == "subscribe" and payload.get("args") != list(PRIVATE_TOPICS):
            raise SmokeError("ws_subscription_not_allowed")
        await self.connection.send(json.dumps(payload))

    def collect(self, message):
        topic = message.get("topic", "").partition(".")[0]
        if topic not in {"order", "execution"}:
            return
        for row in message.get("data", []):
            if row.get("symbol") != SYMBOL or not self.owner.owns(row):
                continue
            if topic == "order":
                status = row.get("orderStatus")
                if status not in ACTIVE | TERMINAL:
                    raise SmokeError("unknown_order_status")
                self.artifact.data["ws_orders"].append(
                    {
                        "order_link_id": row.get("orderLinkId", ""),
                        "order_id": row.get("orderId", ""),
                        "status": status,
                        "filled_qty": str(number(row.get("cumExecQty", "0"))),
                    }
                )
            else:
                fill = map_fill(row, observed_at=datetime.now(UTC))
                self.artifact.data["ws_executions"].append(fill_evidence(fill))

    async def control(self, op):
        async with asyncio.timeout(8):
            while True:
                message = json.loads(await self.connection.recv())
                self.collect(message)
                if message.get("op") not in {op, "pong" if op == "ping" else op}:
                    continue
                if message.get("success") is False or (
                    op != "ping" and message.get("success") is not True
                ):
                    raise SmokeError("ws_control_rejected")
                return

    async def open(self):
        self.connection = await _DemoConnect(PRIVATE_WS)
        await self.send({"op": "auth", "args": list(self.signer.ws_auth_args())})
        await self.control("auth")
        await self.send({"op": "subscribe", "args": list(PRIVATE_TOPICS)})
        await self.control("subscribe")
        await self.send({"op": "ping"})
        await self.control("ping")
        self.artifact.data["ws_connection"] = "passed"
        self.reader = asyncio.create_task(self.read())

    async def read(self):
        try:
            while True:
                try:
                    async with asyncio.timeout(5):
                        message = json.loads(await self.connection.recv())
                except TimeoutError:
                    await self.send({"op": "ping"})
                    continue
                self.collect(message)
        except asyncio.CancelledError:
            raise
        except Exception:
            self.failed = True

    async def wait_order(self, link, statuses):
        async with asyncio.timeout(POLL_SECONDS):
            while True:
                if any(
                    row["order_link_id"] == link and row["status"] in statuses
                    for row in self.artifact.data["ws_orders"]
                ):
                    return
                if self.failed:
                    raise SmokeError("private_stream_failed")
                await asyncio.sleep(0.1)

    async def wait_fills(self, fills):
        expected = {fill.exec_id for fill in fills}
        async with asyncio.timeout(POLL_SECONDS):
            while not expected.issubset(
                {row["exec_id"] for row in self.artifact.data["ws_executions"]}
            ):
                if self.failed:
                    raise SmokeError("private_stream_failed")
                await asyncio.sleep(0.1)

    async def close(self):
        if self.reader is not None:
            self.reader.cancel()
            with suppress(asyncio.CancelledError):
                await self.reader
        if self.connection is not None:
            await self.connection.close()


def sell_quantity(fills, step: Decimal) -> Decimal:
    net = sum((fill.qty if fill.side.value == "Buy" else -fill.qty for fill in fills), Decimal(0))
    net -= sum((fill.fee for fill in fills if fill.fee_asset == "ETH"), Decimal(0))
    return floor_step(net, step)


class Runner:
    def __init__(self, client, stream, owner, artifact, cap) -> None:
        self.client, self.stream, self.owner, self.artifact, self.cap = (
            client,
            stream,
            owner,
            artifact,
            cap,
        )
        self.instrument = None
        self.step = None
        self.quote_step = None
        self.fills = {}

    async def ticker(self):
        item = rows(
            await self.client.get("/v5/market/tickers", {"category": "spot", "symbol": SYMBOL})
        )[0]
        bid, ask = number(item["bid1Price"]), number(item["ask1Price"])
        if not 0 < bid <= ask:
            raise SmokeError("invalid_ticker")
        return bid, ask

    async def prepare(self):
        item = rows(
            await self.client.get(
                "/v5/market/instruments-info", {"category": "spot", "symbol": SYMBOL}
            )
        )[0]
        self.instrument = map_instrument(item)
        self.step = number(
            item["lotSizeFilter"].get("qtyStep") or item["lotSizeFilter"]["basePrecision"]
        )
        self.quote_step = number(item["lotSizeFilter"]["quotePrecision"])
        if (
            self.instrument.symbol != SYMBOL
            or self.instrument.status != "Trading"
            or self.step <= 0
            or self.quote_step <= 0
        ):
            raise SmokeError("instrument_not_supported")
        self.artifact.data["instrument"] = {
            "qty_step": str(self.step),
            "min_order_qty": str(self.instrument.min_order_qty),
            "min_order_amt": str(self.instrument.min_order_amt),
            "tick_size": str(self.instrument.tick_size),
        }

    def check_quantity(self, qty, price):
        if qty < self.instrument.min_order_qty or qty * price < self.instrument.min_order_amt:
            raise SmokeError("below_exchange_minimum_no_topup")
        if qty != floor_step(qty, self.step) or qty * price > self.cap:
            raise SmokeError("quantity_or_notional_cap_exceeded")

    async def balances(self):
        result = await self.client.get(
            "/v5/account/wallet-balance", {"accountType": "UNIFIED", "coin": "ETH,USDT"}
        )
        values = {}
        for account in rows(result):
            for coin in account.get("coin", []):
                if coin.get("coin") in {"ETH", "USDT"}:
                    balance = map_unified_asset_balance(coin)
                    values[balance.asset] = balance.total
        if set(values) != {"ETH", "USDT"}:
            raise SmokeError("balance_assets_missing")
        return values

    async def order_once(self, link):
        if link not in self.owner.planned:
            raise SmokeError("order_not_owned_by_run")
        for path in ("/v5/order/realtime", "/v5/order/history"):
            result = await self.client.get(
                path, {"category": "spot", "symbol": SYMBOL, "orderLinkId": link, "limit": 50}
            )
            for row in rows(result):
                if self.owner.owns(row, link):
                    status = row.get("orderStatus")
                    if status not in ACTIVE | TERMINAL:
                        raise SmokeError("unknown_order_status")
                    return row
        return None

    async def wait_order(self, link, statuses):
        async with asyncio.timeout(POLL_SECONDS):
            while True:
                row = await self.order_once(link)
                if row is not None and row["orderStatus"] in statuses:
                    return row
                await asyncio.sleep(0.25)

    async def submit(self, label, payload):
        allowed = {
            "side",
            "orderType",
            "qty",
            "price",
            "timeInForce",
            "marketUnit",
            "slippageToleranceType",
            "slippageTolerance",
        }
        if set(payload) - allowed or payload.get("side") not in {"Buy", "Sell"}:
            raise SmokeError("unsupported_order_fields")
        qty = number(payload.get("qty"))
        if qty <= 0:
            raise SmokeError("invalid_quantity")
        if payload.get("orderType") == "Limit":
            if payload.get("side") != "Buy" or payload.get("timeInForce") != "PostOnly":
                raise SmokeError("only_post_only_limit_buy_allowed")
            price = number(payload.get("price"))
            if price <= 0:
                raise SmokeError("invalid_price")
            self.check_quantity(qty, price)
        elif payload.get("orderType") == "Market":
            if (
                payload.get("slippageToleranceType") != "Percent"
                or payload.get("slippageTolerance") != "0.5"
            ):
                raise SmokeError("native_slippage_limit_required")
            if payload["side"] == "Buy":
                if (
                    payload.get("marketUnit") != "quoteCoin"
                    or not self.instrument.min_order_amt <= qty <= self.cap
                ):
                    raise SmokeError("market_buy_quote_cap_required")
            else:
                known = [fill for fills in self.fills.values() for fill in fills]
                if payload.get("marketUnit") != "baseCoin" or qty > sell_quantity(known, self.step):
                    raise SmokeError("sell_exceeds_owned_net_fills")
                _, ask = await self.ticker()
                self.check_quantity(qty, ask * Decimal("1.005"))
        else:
            raise SmokeError("unsupported_order_type")
        link = self.owner.link(label)
        if link in self.owner.planned:
            raise SmokeError("create_retry_or_unplanned_payload")
        payload = {
            "category": "spot",
            "symbol": SYMBOL,
            "orderFilter": "Order",
            "orderLinkId": link,
            **payload,
        }
        self.owner.planned[link] = payload.copy()
        intent = {"order_link_id": link, "request": payload.copy(), "status": "intent_recorded"}
        self.artifact.data["commands"].append(intent)
        self.artifact.save()  # Failure here prevents dispatch; never create before durable intent.
        try:
            result = await self.client.request("POST", "/v5/order/create", payload)
        except SmokeError as error:
            intent.update(safe_error(error))
            if error.code == "api_rejected":
                self.owner.rejected.add(link)
            else:
                # Resolve by link only. Never retry the create after a lost ACK.
                with suppress(Exception):
                    resolved = await self.wait_order(link, ACTIVE | TERMINAL)
                    intent["observed_after_unknown_post"] = resolved["orderStatus"]
            self.artifact.save()
            raise
        order_id = result.get("orderId")
        if not isinstance(order_id, str) or not order_id:
            raise SmokeError("unknown_post_outcome")
        self.owner.order_ids[link] = order_id
        intent.update({"status": "acknowledged", "order_id": order_id})
        self.artifact.save()
        return link

    async def cancel(self, link):
        observed = await self.order_once(link)
        if observed is None:
            raise SmokeError("cancel_state_unknown")
        if observed["orderStatus"] not in ACTIVE:
            return
        payload = {"category": "spot", "symbol": SYMBOL, "orderLinkId": link}
        self.artifact.data["commands"].append(
            {"operation": "cancel", "request": payload, "status": "intent_recorded"}
        )
        self.artifact.save()
        await self.client.request("POST", "/v5/order/cancel", payload)

    async def executions(self, link):
        found, cursor = {}, None
        for _ in range(5):
            params = {"category": "spot", "symbol": SYMBOL, "orderLinkId": link, "limit": 100}
            if cursor:
                params["cursor"] = cursor
            result = await self.client.get("/v5/execution/list", params)
            for row in rows(result):
                if not self.owner.owns(row, link):
                    continue
                fill = map_fill(row, observed_at=datetime.now(UTC))
                if (
                    fill.symbol != SYMBOL
                    or fill.qty <= 0
                    or fill.price <= 0
                    or fill.fee < 0
                    or fill.fee_asset not in {"ETH", "USDT"}
                ):
                    raise SmokeError("invalid_execution")
                if fill.exec_id in found and fill_evidence(found[fill.exec_id]) != fill_evidence(
                    fill
                ):
                    raise SmokeError("conflicting_execution")
                found[fill.exec_id] = fill
            next_cursor = result.get("nextPageCursor")
            if not next_cursor:
                return list(found.values())
            if next_cursor == cursor:
                raise SmokeError("execution_pagination_incomplete")
            cursor = next_cursor
        raise SmokeError("execution_pagination_incomplete")

    async def confirm_fills(self, link, *, expect_filled=True, require_ws=True):
        terminal = await self.wait_order(link, TERMINAL)
        target = number(terminal.get("cumExecQty", "0"))
        async with asyncio.timeout(POLL_SECONDS):
            while True:
                fills = await self.executions(link)
                if sum((fill.qty for fill in fills), Decimal(0)) == target:
                    break
                await asyncio.sleep(0.25)
        self.fills[link] = fills
        notional = sum((fill.qty * fill.price for fill in fills), Decimal(0))
        self.artifact.data.setdefault("rest_executions", {})[link] = [
            fill_evidence(fill) for fill in fills
        ]
        self.artifact.save()
        if notional > self.cap:
            raise SmokeError("actual_fill_notional_exceeded_cap")
        if expect_filled and (terminal["orderStatus"] != "Filled" or not fills):
            raise SmokeError("market_order_not_fully_filled")
        if require_ws:
            await self.stream.wait_order(link, {terminal["orderStatus"]})
            await self.stream.wait_fills(fills)
        return fills

    async def sell(self, label, qty):
        bid, ask = await self.ticker()
        self.check_quantity(qty, ask * Decimal("1.005"))
        known = [fill for fills in self.fills.values() for fill in fills]
        if qty > sell_quantity(known, self.step):
            raise SmokeError("sell_exceeds_owned_net_fills")
        return await self.submit(
            label,
            {
                "side": "Sell",
                "orderType": "Market",
                "qty": str(qty),
                "marketUnit": "baseCoin",
                "slippageToleranceType": "Percent",
                "slippageTolerance": "0.5",
            },
        )

    async def scenario(self, name):
        await self.prepare()
        before = await self.balances()
        self.artifact.data["balances_before"] = {key: str(value) for key, value in before.items()}
        bid, ask = await self.ticker()
        target = floor_step(min(TARGET, self.cap), self.quote_step)
        if name == "cancel":
            price = floor_step(bid * Decimal("0.99"), self.instrument.tick_size)
            qty = floor_step(target / price, self.step)
            self.check_quantity(qty, price)
            link = await self.submit(
                "cancel",
                {
                    "side": "Buy",
                    "orderType": "Limit",
                    "qty": str(qty),
                    "price": str(price),
                    "timeInForce": "PostOnly",
                },
            )
            new = await self.wait_order(link, {"New"} | TERMINAL)
            if new["orderStatus"] != "New" or number(new.get("cumExecQty", "0")) != 0:
                raise SmokeError("cancel_stage_unexpected_fill_or_rejection")
            await self.stream.wait_order(link, {"New"})
            await self.cancel(link)
            terminal = await self.wait_order(link, TERMINAL)
            if (
                terminal["orderStatus"] != "Cancelled"
                or number(terminal.get("cumExecQty", "0")) != 0
            ):
                raise SmokeError("cancel_stage_unexpected_fill_or_rejection")
            await self.confirm_fills(link, expect_filled=False)
        else:
            estimated_qty = floor_step(target / (ask * Decimal("1.005")), self.step)
            self.check_quantity(estimated_qty, ask)
            if target < self.instrument.min_order_amt or target > self.cap:
                raise SmokeError("below_exchange_minimum_no_topup")
            link = await self.submit(
                "buy",
                {
                    "side": "Buy",
                    "orderType": "Market",
                    "qty": str(target),
                    "marketUnit": "quoteCoin",
                    "slippageToleranceType": "Percent",
                    "slippageTolerance": "0.5",
                },
            )
            fills = await self.confirm_fills(link)
            qty = sell_quantity(fills, self.step)
            exit_link = await self.sell("sell", qty)
            await self.confirm_fills(exit_link)
        await self.check_balances(before)

    async def check_balances(self, before):
        fills = [fill for values in self.fills.values() for fill in values]
        expected = {"ETH": Decimal(0), "USDT": Decimal(0)}
        fees = {"ETH": Decimal(0), "USDT": Decimal(0)}
        for fill in fills:
            direction = 1 if fill.side.value == "Buy" else -1
            expected["ETH"] += direction * fill.qty
            expected["USDT"] -= direction * fill.qty * fill.price
            expected[fill.fee_asset] -= fill.fee
            fees[fill.fee_asset] += fill.fee
        async with asyncio.timeout(POLL_SECONDS):
            while True:
                after = await self.balances()
                delta = {asset: after[asset] - before[asset] for asset in before}
                if (
                    abs(delta["ETH"] - expected["ETH"]) <= Decimal("0.00000001")
                    and abs(delta["USDT"] - expected["USDT"]) <= self.quote_step
                ):
                    self.artifact.data["balances_after"] = {
                        key: str(value) for key, value in after.items()
                    }
                    self.artifact.data["balance_delta"] = {
                        key: str(value) for key, value in delta.items()
                    }
                    self.artifact.data["expected_delta_from_fills_and_fees"] = {
                        key: str(value) for key, value in expected.items()
                    }
                    self.artifact.data["balance_reconciliation"] = "passed"
                    self.artifact.data["fees_by_asset"] = {
                        key: str(value) for key, value in fees.items()
                    }
                    return
                await asyncio.sleep(0.25)

    async def cleanup(self):
        """Only cancel run-owned orders; flatten only fully resolved owned fills."""
        uncertain = False
        for link in list(self.owner.planned):
            if link in self.owner.rejected:
                continue
            try:
                row = await self.wait_order(link, ACTIVE | TERMINAL)
                if row["orderStatus"] in ACTIVE:
                    await self.cancel(link)
                await self.confirm_fills(link, expect_filled=False, require_ws=False)
            except Exception as error:
                uncertain = True
                self.artifact.data.setdefault("cleanup_errors", []).append(safe_error(error))
        if not uncertain and self.instrument is not None:
            known = [fill for values in self.fills.values() for fill in values]
            remaining = sell_quantity(known, self.step)
            if remaining > 0:
                try:
                    exit_link = await self.sell("cleanup", remaining)
                    await self.confirm_fills(exit_link, require_ws=False)
                except Exception as error:
                    uncertain = True
                    self.artifact.data.setdefault("cleanup_errors", []).append(safe_error(error))
        # An unknown outcome never becomes success merely because no row was found.
        states = {}
        for link in self.owner.planned:
            if link in self.owner.rejected:
                states[link] = "Rejected"
                continue
            try:
                row = await self.order_once(link)
                states[link] = row["orderStatus"] if row else "unknown"
            except Exception:
                states[link] = "unknown"
        confirmed = all(status in TERMINAL for status in states.values())
        self.artifact.data["cleanup"] = {
            "status": "passed" if confirmed and not uncertain else "failed",
            "own_order_states": states,
            "no_active_own_orders": confirmed,
        }
        if self.instrument is not None:
            known = [fill for values in self.fills.values() for fill in values]
            net = sum(
                (fill.qty if fill.side.value == "Buy" else -fill.qty for fill in known), Decimal(0)
            ) - sum((fill.fee for fill in known if fill.fee_asset == "ETH"), Decimal(0))
            self.artifact.data["owned_residual_eth"] = str(net)
            self.artifact.data["owned_dust_below_step"] = 0 <= net < self.step
        self.artifact.save()


async def run(args) -> Artifact | dict[str, Any]:
    if not args.allow_demo_orders:
        return {"status": "skipped", "reason": "demo_orders_not_authorized"}
    cap = validate_cap(number(args.max_notional))
    owner = Ownership()
    output = (
        args.output
        or BACKEND.parent / ".local" / "bybit" / f"demo-{args.scenario}-{owner.run_id}.json"
    )
    artifact = Artifact(output, args.scenario, cap)
    key = get_key(BACKEND / ".env", "BYBIT_DEMO_API_KEY")
    secret = get_key(BACKEND / ".env", "BYBIT_DEMO_API_SECRET")
    if not key or not secret:
        raise SmokeError("demo_credentials_missing")
    artifact.secrets = (key, secret)
    signer = BybitRequestSigner(key, secret)
    client = DemoClient(signer, owner, artifact)
    stream = DemoStream(signer, owner, artifact)
    runner = Runner(client, stream, owner, artifact, cap)
    try:
        artifact.save()
        await stream.open()
        await runner.scenario(args.scenario)
        artifact.data["status"] = "passed"
    except Exception as error:
        artifact.data.update(safe_error(error))
    finally:
        try:
            await runner.cleanup()
        except Exception as error:
            artifact.data["cleanup"] = safe_error(error)
        if artifact.data.get("cleanup", {}).get("status") != "passed":
            artifact.data["status"] = "failed"
        for close in (stream.close, client.http.aclose):
            with suppress(Exception):
                await close()
        artifact.save()
    return artifact


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--allow-demo-orders", action="store_true")
    parser.add_argument("--scenario", choices=("cancel", "roundtrip"), default="cancel")
    parser.add_argument("--max-notional", default="10")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args(argv)
    logging.disable(logging.CRITICAL)
    try:
        result = asyncio.run(run(args))
        rendered = result.rendered() if isinstance(result, Artifact) else json.dumps(result)
        status = result.data["status"] if isinstance(result, Artifact) else result["status"]
    except Exception as error:
        rendered, status = json.dumps(safe_error(error)), "failed"
    print(rendered)
    return 0 if status == "passed" else 2 if status == "skipped" else 1


if __name__ == "__main__":
    raise SystemExit(main())
