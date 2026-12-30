"""Opt-in Demo acceptance through the application's authenticated order API.

    python -m scripts.demo_app_smoke --allow-demo-orders --scenario cancel \
        --credentials-file ../.local/demo/app-credentials.json

Credentials file: {"username": "admin", "password": "..."}; alternatively set
DEMO_APP_ADMIN_PASSWORD locally. Secrets, cookies and CSRF tokens are redacted.
This runner never talks directly to Bybit. Root must review it before execution.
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
from urllib.parse import quote

import httpx
from src.domain.trading.models import Fill
from src.services.trading import order_link_id_for
from websockets.asyncio.client import connect

SYMBOL = "ETHUSDT"
MAX_NOTIONAL = Decimal("10")
TARGET = Decimal("8")
POLL_SECONDS = 30
FINAL = {"FILLED", "CANCELED", "REJECTED", "UNPROTECTED"}
RAW_ACTIVE = {"New", "PartiallyFilled", "Untriggered", "Triggered", "Created"}
SERVER_CODES = {
    "TIME_SYNC",
    "STALE_MARKET_DATA",
    "PRIVATE_STREAM_LOST",
    "BALANCE_UNVERIFIED",
    "INSUFFICIENT_BALANCE",
    "UNKNOWN_SUBMISSION_PENDING",
    "UNPROTECTED_POSITION",
    "POSITION_LIMIT",
    "DAILY_LOSS_LIMIT",
    "LEVERAGE_FORBIDDEN",
    "INSTRUMENT_NOT_TRADING",
    "BELOW_MIN_QTY",
    "BELOW_MIN_NOTIONAL",
    "MAX_NOTIONAL_EXCEEDED",
    "VALIDATION_ERROR",
    "INTERNAL_ERROR",
    "DomainValidationError",
    "RuntimeUnavailableError",
    "NotFoundError",
}
GET_PATHS = {
    "/health/ready",
    "/api/v1/system/status",
    "/api/v1/exchange/status",
    "/api/v1/stream/metrics",
    "/api/v1/market/instruments",
    "/api/v1/market/ETHUSDT/ticker",
    "/api/v1/orders",
    "/api/v1/executions",
    "/api/v1/trades",
    "/api/v1/account/balances",
    "/api/v1/account/summary",
}


class AppSmokeError(Exception):
    def __init__(self, code, *, http_status=None, server_code=None):
        super().__init__(code)
        self.code = code
        self.http_status = http_status if type(http_status) is int else None
        self.server_code = server_code if server_code in SERVER_CODES else None


def failure(error):
    result = {
        "status": "failed",
        "error_type": error.code if isinstance(error, AppSmokeError) else "unexpected_error",
    }
    if isinstance(error, TimeoutError):
        result["error_type"] = "bounded_timeout"
    if isinstance(error, AppSmokeError):
        if error.http_status is not None:
            result["http_status"] = error.http_status
        if error.server_code is not None:
            result["server_code"] = error.server_code
    return result


def dec(value):
    try:
        result = Decimal(str(value))
    except Exception:
        raise AppSmokeError("invalid_number") from None
    if not result.is_finite():
        raise AppSmokeError("invalid_number")
    return result


def floor(value, step):
    if value < 0 or step <= 0:
        raise AppSmokeError("invalid_quantity")
    return (value / step).to_integral_value(rounding=ROUND_DOWN) * step


def base_url(value):
    url = httpx.URL(value)
    if (
        url.scheme != "http"
        or url.host not in {"localhost", "127.0.0.1"}
        or url.username
        or url.password
        or url.path not in {"", "/"}
        or url.query
        or url.fragment
    ):
        raise AppSmokeError("local_http_application_origin_required")
    return str(url).rstrip("/")


def demo(payload):
    if not isinstance(payload, dict) or payload.get("environment") != "demo":
        raise AppSmokeError("application_environment_must_be_demo")
    if payload.get("preview_mode") is True:
        raise AppSmokeError("preview_is_forbidden")
    return payload


class Report:
    def __init__(self, path, scenario, cap):
        self.path = Path(path)
        self.secrets = []
        self.data = {
            "environment": "demo",
            "symbol": SYMBOL,
            "scenario": scenario,
            "max_notional_usdt": str(cap),
            "status": "running",
            "started_at": datetime.now(UTC).isoformat(),
            "intents": [],
            "http": [],
            "checks": {},
            "limitations": [
                "No direct Bybit HTTP or exchange credentials used by this runner",
                "Outbox state is not exposed by HTTP; 202/readback/dispatch are API evidence",
                "App market WS contains public market channels, not private order delivery",
                "Demo acceptance does not enable live execution or certify TP/SL",
            ],
        }

    def rendered(self):
        value = json.dumps(self.data, ensure_ascii=False, indent=2)
        for secret in self.secrets:
            if secret:
                value = value.replace(secret, "[REDACTED]")
        return value

    def save(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.path.with_suffix(self.path.suffix + ".tmp")
        with temporary.open("w", encoding="utf-8") as stream:
            stream.write(self.rendered() + "\n")
            stream.flush()
            os.fsync(stream.fileno())
        temporary.replace(self.path)


class Ownership:
    def __init__(self, run_id=None):
        self.run_id = run_id or uuid.uuid4().hex[:16]
        self.intents = {}
        self.demo_verified = False
        self.execution_verified = False
        self.close_authorized = False
        self.close_command = None

    def plan(self, label, payload):
        key = f"bks-demo-app-{self.run_id}-{label}"
        link = order_link_id_for(key)
        if link in self.intents:
            raise AppSmokeError("new_create_retry_forbidden")
        intent = {
            "label": label,
            "idempotency_key": key,
            "order_link_id": link,
            "request": payload.copy(),
            "status": "planned",
            "attempted": False,
            "acknowledged": False,
            "replayed": False,
        }
        self.intents[link] = intent
        return intent

    def owns_identifier(self, identifier):
        return identifier in self.intents or any(
            intent.get("intent_id") == identifier for intent in self.intents.values()
        )


class _ApplicationOnlyTransport(httpx.AsyncBaseTransport):
    def __init__(self, origin, owner, delegate):
        self.origin, self.owner, self.delegate = httpx.URL(origin), owner, delegate

    async def handle_async_request(self, request):
        url, path = request.url, request.url.path
        if (
            (url.scheme, url.host, url.port)
            != (self.origin.scheme, self.origin.host, self.origin.port)
            or url.username
            or url.password
            or url.fragment
            or url.raw_path.split(b"?", 1)[0] != path.encode("ascii")
        ):
            raise AppSmokeError("application_origin_required")
        own_order = re.fullmatch(r"/api/v1/orders/([A-Za-z0-9_-]{1,64})(/cancel)?", path)
        own_trade = (
            path.startswith("/api/v1/trades/tc-")
            and path.removeprefix("/api/v1/trades/tc-") in self.owner.intents
        )
        if request.method == "GET":
            if (
                path not in GET_PATHS
                and not own_trade
                and not (
                    own_order and not own_order[2] and self.owner.owns_identifier(own_order[1])
                )
            ):
                raise AppSmokeError("read_path_not_allowed")
        elif request.method == "POST" and path == "/api/v1/auth/login":
            # nginx protects readiness with the same session as the UI. Login
            # grants authentication only; all trading still requires the demo gate.
            pass
        elif request.method == "POST" and self.owner.demo_verified:
            if path == "/api/v1/auth/logout" or (
                own_order and own_order[2] and self.owner.owns_identifier(own_order[1])
            ):
                pass
            elif (
                path in {"/api/v1/trading/pause", "/api/v1/trading/resume"}
                and self.owner.close_authorized
            ):
                if json.loads(request.content) != {"confirmed": True}:
                    raise AppSmokeError("confirmed_close_control_required")
            elif path == "/api/v1/trading/close-positions" and self.owner.close_authorized:
                command = self.owner.close_command
                if (
                    not command
                    or command["attempted"]
                    or request.headers.get("Idempotency-Key") != command["key"]
                    or json.loads(request.content) != {"confirmed": True}
                ):
                    raise AppSmokeError("unknown_close_outcome_no_post_retry")
                command["attempted"] = True
                self.owner.intents[command["exit_link"]]["attempted"] = True
            elif path == "/api/v1/orders" and self.owner.execution_verified:
                key = request.headers.get("Idempotency-Key", "")
                if not key.strip():
                    raise AppSmokeError("unplanned_application_order")
                link = order_link_id_for(key)
                intent = self.owner.intents.get(link)
                if intent is None or json.loads(request.content) != intent["request"]:
                    raise AppSmokeError("unplanned_application_order")
                if intent["request"].get("side") == "Sell":
                    raise AppSmokeError("allocated_exit_api_required")
                if intent["attempted"]:
                    if not intent["acknowledged"] or intent["replayed"]:
                        raise AppSmokeError("unknown_create_outcome_no_post_retry")
                    intent["replayed"] = True
                intent["attempted"] = True
            else:
                raise AppSmokeError("write_path_or_ownership_not_allowed")
        else:
            raise AppSmokeError("demo_mode_verification_required")
        response = await self.delegate.handle_async_request(request)
        if 300 <= response.status_code < 400:
            await response.aclose()
            raise AppSmokeError("redirect_forbidden")
        return response

    async def aclose(self):
        await self.delegate.aclose()


class AppClient:
    def __init__(self, origin, owner, report, *, transport=None):
        self.origin, self.owner, self.report = base_url(origin), owner, report
        self.csrf = None
        self.http = httpx.AsyncClient(
            base_url=self.origin,
            timeout=10,
            follow_redirects=False,
            trust_env=False,
            transport=_ApplicationOnlyTransport(
                self.origin,
                owner,
                transport if transport is not None else httpx.AsyncHTTPTransport(trust_env=False),
            ),
        )

    async def request(self, method, path, *, payload=None, key=None, missing_ok=False):
        headers = {
            "Origin": self.origin,
            "X-Correlation-ID": key or f"bks-demo-app-{self.owner.run_id}",
        }
        if self.csrf:
            headers["X-CSRF-Token"] = self.csrf
        if key:
            headers["Idempotency-Key"] = key
        try:
            response = await self.http.request(method, path, json=payload, headers=headers)
        except AppSmokeError:
            raise
        except Exception:
            raise AppSmokeError(
                "application_post_outcome_unknown"
                if method == "POST"
                else "application_read_failed"
            ) from None
        self.report.data["http"].append(
            {"method": method, "path": path.split("?", 1)[0], "http_status": response.status_code}
        )
        if missing_ok and response.status_code == 404:
            return None
        if response.status_code == 204:
            return {}
        if response.status_code not in {200, 202}:
            server_code = None
            with suppress(Exception):
                value = response.json()
                if isinstance(value, dict):
                    server_code = value.get("code")
            raise AppSmokeError(
                "application_api_rejected",
                http_status=response.status_code,
                server_code=server_code,
            )
        try:
            data = response.json()
        except Exception:
            raise AppSmokeError(
                "application_post_outcome_unknown" if method == "POST" else "invalid_json",
                http_status=response.status_code,
            ) from None
        if not isinstance(data, dict):
            raise AppSmokeError("invalid_response")
        return data

    async def get(self, path, **kwargs):
        return await self.request("GET", path, **kwargs)

    async def login(self, username, password):
        self.report.secrets.append(password)
        result = await self.request(
            "POST", "/api/v1/auth/login", payload={"username": username, "password": password}
        )
        csrf = result.get("csrf_token")
        token = self.http.cookies.get("bks_admin_session")
        if not isinstance(csrf, str) or not csrf or not token:
            raise AppSmokeError("authenticated_session_missing")
        self.csrf = csrf
        self.report.secrets.extend([csrf, token])


class _LocalStream(connect):
    def __init__(self, origin, cookie):
        origin = base_url(origin)
        super().__init__(
            origin.replace("http://", "ws://", 1) + "/api/v1/stream",
            origin=origin,
            additional_headers={"Cookie": f"bks_admin_session={cookie}"},
            proxy=None,
            ping_interval=None,
            open_timeout=8,
            close_timeout=2,
            logger=logging.Logger("demo.app.stream", level=logging.CRITICAL + 1),
        )

    def process_redirect(self, _error):
        return AppSmokeError("websocket_redirect_forbidden")


async def probe_stream(client):
    got_demo = got_ticker = got_heartbeat = False
    async with (
        asyncio.timeout(12),
        _LocalStream(client.origin, client.http.cookies.get("bks_admin_session")) as connection,
    ):
        await connection.send(json.dumps({"op": "ping"}))
        while not (got_demo and got_ticker and got_heartbeat):
            value = json.loads(await connection.recv())
            if value.get("msg") == "snapshot_begin":
                if value.get("environment") != "demo":
                    raise AppSmokeError("stream_environment_must_be_demo")
                if any(
                    item.get("symbol") == SYMBOL and item.get("is_stale")
                    for item in value.get("symbols", [])
                ):
                    raise AppSmokeError("stream_symbol_stale")
                got_demo = True
            if (
                value.get("type") == "market.ticker"
                and value.get("payload", {}).get("symbol") == SYMBOL
            ):
                if value.get("source") == "preview.synthetic":
                    raise AppSmokeError("preview_is_forbidden")
                got_ticker = True
            got_heartbeat |= value.get("msg") == "heartbeat"
    return {
        "status": "passed",
        "demo_snapshot": got_demo,
        "eth_ticker": got_ticker,
        "heartbeat": got_heartbeat,
    }


def fills_for(detail, link):
    item = detail.get("item", {})
    if item.get("order_link_id") != link:
        raise AppSmokeError("journal_ownership_mismatch")
    result, ids = [], set()
    for raw in detail.get("fills", []):
        fill = Fill.model_validate(raw)
        if (
            fill.environment != "demo"
            or fill.symbol != SYMBOL
            or fill.order_link_id != link
            or fill.fee_asset not in {"ETH", "USDT"}
            or fill.qty <= 0
            or fill.price <= 0
            or fill.fee < 0
            or fill.exec_id in ids
        ):
            raise AppSmokeError("journal_execution_identity_or_duplicate")
        for value in (fill.qty, fill.price, fill.fee):
            dec(value)
        ids.add(fill.exec_id)
        result.append(fill)
    return result


def net_eth(fills):
    return sum(
        (fill.qty if fill.side.value == "Buy" else -fill.qty for fill in fills), Decimal(0)
    ) - sum((fill.fee for fill in fills if fill.fee_asset == "ETH"), Decimal(0))


def terminal(detail):
    item = detail["item"]
    order = item.get("order") or {}
    return (
        item.get("status") in FINAL
        and item.get("executions_complete") is True
        and order.get("exchange_status") not in RAW_ACTIVE
    )


class Runner:
    def __init__(self, client, owner, report, cap):
        self.client, self.owner, self.report, self.cap = client, owner, report, cap
        self.instrument = None
        self.step = None
        self.known_fills = {}
        self.paused_by_run = False
        self.cleanup_blocked = False

    async def public_mode(self):
        value = await self.client.get("/health/ready")
        if (
            value.get("trading_mode") != "demo"
            or value.get("status") != "ready"
            or value.get("database") != "ok"
            or value.get("preview_mode") is True
        ):
            raise AppSmokeError("ready_demo_application_required")
        self.owner.demo_verified = True
        self.report.data["checks"]["demo_no_preview"] = {
            "status": "passed",
            "basis": "Ready demo; Settings rejects preview outside paper",
        }

    async def readiness(self, *, entry=True):
        last_error = None
        try:
            async with asyncio.timeout(POLL_SECONDS):
                while True:
                    try:
                        return await self._readiness_once(entry=entry)
                    except AppSmokeError as error:
                        if (
                            error.code
                            not in {
                                "manual_runtime_not_ready_or_entries_paused",
                                "worker_or_reconciliation_not_healthy",
                                "exchange_rest_not_ready",
                                "market_worker_not_fresh",
                            }
                            and error.http_status != 503
                        ):
                            raise
                        last_error = error
                        await asyncio.sleep(0.25)
        except TimeoutError:
            if last_error is not None:
                raise last_error from None
            raise

    async def _readiness_once(self, *, entry=True):
        status = demo(await self.client.get("/api/v1/system/status"))
        caps = status.get("trading", {})
        if (
            caps.get("runtime_ready") is not True
            or caps.get("manual_orders_enabled") is not True
            or (entry and caps.get("entries_paused") is not False)
        ):
            raise AppSmokeError("manual_runtime_not_ready_or_entries_paused")
        states = {item["component"]: item["status"] for item in status.get("components", [])}
        if any(
            states.get(component) != "healthy"
            for component in (
                "database",
                "execution",
                "account_stream",
                "reconciliation",
                "risk_manager",
            )
        ):
            raise AppSmokeError("worker_or_reconciliation_not_healthy")
        limits = status.get("limits", {})
        if dec(limits.get("max_order_notional")) <= 0:
            raise AppSmokeError("invalid_application_risk_limit")
        exchange = demo(await self.client.get("/api/v1/exchange/status"))
        if (
            exchange.get("database") != "ok"
            or exchange.get("rest") != "ok"
            or exchange.get("trading_enabled") is not True
        ):
            raise AppSmokeError("exchange_rest_not_ready")
        stream = await self.client.get("/api/v1/stream/metrics")
        if (
            stream.get("bybit_ws_connected") != 1
            or dec(stream.get("bybit_ws_last_message_age_seconds")) > 30
            or stream.get("market_orderbook_stale", {}).get(SYMBOL) != 0
        ):
            raise AppSmokeError("market_worker_not_fresh")
        self.owner.execution_verified = True
        self.report.data["checks"]["workers_rest_risk"] = {
            "status": "passed",
            "components": states,
            "configured_max_order_notional": str(dec(limits["max_order_notional"])),
        }

    async def market(self):
        if self.instrument is None:
            response = demo(await self.client.get("/api/v1/market/instruments"))
            matches = [
                item for item in response.get("instruments", []) if item.get("symbol") == SYMBOL
            ]
            if len(matches) != 1 or matches[0].get("status") != "Trading":
                raise AppSmokeError("instrument_not_trading")
            self.instrument = matches[0]
            self.step = Decimal(10) ** -int(self.instrument["base_precision"])
        ticker = demo(await self.client.get(f"/api/v1/market/{SYMBOL}/ticker"))
        if ticker.get("is_stale") is not False:
            raise AppSmokeError("market_ticker_stale")
        bid, ask = dec(ticker["ticker"]["bid1_price"]), dec(ticker["ticker"]["ask1_price"])
        if not 0 < bid <= ask:
            raise AppSmokeError("invalid_market_prices")
        return bid, ask

    def quantity(self, qty, reference):
        if qty < dec(self.instrument["min_order_qty"]) or qty * reference < dec(
            self.instrument["min_order_amt"]
        ):
            raise AppSmokeError("below_exchange_minimum_no_topup")
        if qty != floor(qty, self.step) or qty * reference > self.cap:
            raise AppSmokeError("max_notional_or_quantity_step_exceeded")

    async def detail(self, link, *, missing_ok=False):
        if link not in self.owner.intents:
            raise AppSmokeError("order_not_owned_by_run")
        value = await self.client.get(
            f"/api/v1/orders/{quote(link, safe='')}", missing_ok=missing_ok
        )
        if value is None:
            return None
        demo(value)
        item = value.get("item", {})
        if item.get("order_link_id") != link or item.get("request", {}).get("symbol") != SYMBOL:
            raise AppSmokeError("journal_ownership_mismatch")
        return value

    async def wait(self, link, predicate):
        async with asyncio.timeout(POLL_SECONDS):
            while True:
                value = await self.detail(link, missing_ok=True)
                if value is not None and predicate(value):
                    return value
                await asyncio.sleep(0.25)

    async def submit(self, label, payload):
        await self.readiness(entry=payload["side"] == "Buy")
        _, ask = await self.market()
        qty = dec(payload["qty"])
        if (
            payload.get("symbol") != SYMBOL
            or payload.get("side") not in {"Buy", "Sell"}
            or payload.get("order_filter", "Order") != "Order"
            or set(payload)
            - {
                "symbol",
                "side",
                "order_type",
                "qty",
                "price",
                "time_in_force",
                "order_filter",
                "slippage_tolerance",
            }
        ):
            raise AppSmokeError("unsupported_application_order")
        if payload["order_type"] == "Market":
            if payload.get("slippage_tolerance") != "0.5":
                raise AppSmokeError("native_slippage_required")
            self.quantity(qty, ask * Decimal("1.005"))
        elif payload["order_type"] == "Limit" and payload["side"] == "Buy":
            self.quantity(qty, dec(payload["price"]))
        else:
            raise AppSmokeError("unsupported_application_order")
        if payload["side"] == "Sell" and qty > floor(
            net_eth([fill for values in self.known_fills.values() for fill in values]), self.step
        ):
            raise AppSmokeError("sell_exceeds_owned_net_journal_fills")
        if payload["side"] == "Sell":
            raise AppSmokeError("allocated_exit_api_required")
        intent = self.owner.plan(label, payload)
        self.report.data["intents"].append(intent)
        self.report.save()
        link, key = intent["order_link_id"], intent["idempotency_key"]
        try:
            result = demo(
                await self.client.request("POST", "/api/v1/orders", payload=payload, key=key)
            )
            if result.get("order_link_id") != link or not isinstance(result.get("intent_id"), str):
                raise AppSmokeError("application_receipt_ownership_mismatch")
            intent.update(
                {"acknowledged": True, "intent_id": result["intent_id"], "status": "accepted"}
            )
        except Exception as error:
            intent.update(failure(error))
            # Only GET by the deterministic platform link resolves an unknown POST.
            if (
                not isinstance(error, AppSmokeError)
                or error.http_status is None
                or error.http_status >= 500
            ):
                with suppress(Exception):
                    found = await self.wait(link, lambda _value: True)
                    intent["observed_after_unknown_post"] = found["item"]["status"]
            else:
                intent["definitively_rejected"] = True
            self.report.save()
            raise
        readback = await self.detail(link)
        if readback["item"]["intent_id"] != result["intent_id"]:
            raise AppSmokeError("durable_intent_readback_mismatch")
        replay = demo(await self.client.request("POST", "/api/v1/orders", payload=payload, key=key))
        if (replay.get("intent_id"), replay.get("order_link_id")) != (result["intent_id"], link):
            raise AppSmokeError("idempotency_replay_created_another_intent")
        intent["idempotency_replay"] = "passed"
        self.report.save()
        return link

    async def confirm(self, link, *, require_fill):
        try:
            async with asyncio.timeout(POLL_SECONDS):
                while True:
                    value = await self.detail(link, missing_ok=True)
                    if value is not None:
                        fills = fills_for(value, link)
                        item, order = value["item"], value["item"].get("order") or {}
                        filled = sum((fill.qty for fill in fills), Decimal(0))
                        notional = sum((fill.price * fill.qty for fill in fills), Decimal(0))
                        self.known_fills[link] = fills
                        complete = terminal(value) and filled == dec(
                            item.get("confirmed_filled_qty", 0)
                        )
                        if require_fill:
                            complete = (
                                complete
                                and bool(fills)
                                and filled == dec(item["request"]["qty"])
                                and order.get("exchange_status") == "Filled"
                            )
                        self.owner.intents[link]["journal"] = {
                            "status": item["status"],
                            "exchange_status": order.get("exchange_status"),
                            "executions_complete": item.get("executions_complete"),
                            "exec_ids": [fill.exec_id for fill in fills],
                            "filled_qty": str(filled),
                            "notional": str(notional),
                            "fills": [fill.model_dump(mode="json") for fill in fills],
                            "confirmation": "passed" if complete else "pending",
                        }
                        self.report.save()
                        if notional > self.cap:
                            raise AppSmokeError("actual_fill_notional_exceeded_cap")
                        if complete:
                            return value, fills
                    await asyncio.sleep(0.25)
        except TimeoutError:
            evidence = self.owner.intents[link].setdefault("journal", {})
            evidence["confirmation"] = "timeout"
            self.report.save()
            raise AppSmokeError("application_order_confirmation_timeout") from None

    async def cancel(self, link):
        value = await self.detail(link)
        if terminal(value):
            return
        self.report.data.setdefault("cancel_intents", []).append(
            {"order_link_id": link, "status": "recorded_before_post"}
        )
        self.report.save()
        await self.client.request("POST", f"/api/v1/orders/{link}/cancel")

    async def balances(self):
        response = demo(await self.client.get("/api/v1/account/balances"))
        if response.get("is_stale") is not False or not response.get("last_sync"):
            raise AppSmokeError("application_balance_stale")
        result = {
            item["asset"]: dec(item["free"]) + dec(item["locked"])
            for item in response.get("items", [])
            if item.get("asset") in {"ETH", "USDT"}
        }
        return {asset: result.get(asset, Decimal(0)) for asset in ("ETH", "USDT")}

    async def complete_listing(self, path):
        values = []
        for offset in range(0, 500, 100):
            result = demo(await self.client.get(f"{path}?limit=100&offset={offset}"))
            page = result.get("items")
            if not isinstance(page, list):
                raise AppSmokeError("invalid_listing")
            values.extend(page)
            if len(page) < 100:
                return values
        raise AppSmokeError("ownership_listing_incomplete")

    async def close_cycle(self, buy_link):
        """Use the allocated app exit; global API is allowed only for our sole open cycle."""
        from src.services.trading.manual_exit import manual_exit_command_id

        if self.owner.close_command is not None and self.owner.close_command["attempted"]:
            raise AppSmokeError("allocated_close_already_attempted_get_resolution_only")
        cycle_id = f"tc-{buy_link}"
        await self.assert_close_scope(cycle_id)
        await self.readiness(entry=False)
        _, ask = await self.market()
        acquired = net_eth([fill for values in self.known_fills.values() for fill in values])
        qty = floor(acquired, self.step)
        self.quantity(qty, ask * Decimal("1.005"))
        command_key = f"bks-demo-app-{self.owner.run_id}-close"
        command_id = manual_exit_command_id("demo", command_key)
        exit_key = f"manual-exit:{command_id}:{cycle_id}"
        exit_link = order_link_id_for(exit_key)
        intent = {
            "label": "allocated_exit",
            "idempotency_key": exit_key,
            "order_link_id": exit_link,
            "request": {
                "symbol": SYMBOL,
                "side": "Sell",
                "order_type": "Market",
                "qty": str(qty),
                "slippage_tolerance": "0.5",
            },
            "status": "planned_for_close_api",
            "attempted": False,
            "acknowledged": False,
            "replayed": False,
            "cycle_id": cycle_id,
        }
        self.owner.intents[exit_link] = intent
        self.report.data["intents"].append(intent)
        self.owner.close_command = {
            "key": command_key,
            "cycle_id": cycle_id,
            "exit_link": exit_link,
            "attempted": False,
        }
        self.owner.close_authorized = True
        self.report.data["close_command"] = self.owner.close_command
        self.report.data["pause_intent"] = "recorded_before_post"
        self.report.save()
        try:
            state = demo(
                await self.client.request(
                    "POST", "/api/v1/trading/pause", payload={"confirmed": True}
                )
            )
        except Exception:
            self.report.data["pause_outcome"] = "unknown"
            with suppress(Exception):
                state = demo(await self.client.get("/api/v1/system/status"))
                self.paused_by_run = state.get("trading", {}).get("entries_paused") is True
            raise
        if state.get("entries_paused") is not True:
            raise AppSmokeError("entries_not_paused_before_close")
        self.paused_by_run = True
        # Pause prevents new admission. Check again for queued/in-flight foreign
        # entries before the global close command snapshots its cycle set.
        await self.assert_close_scope(cycle_id)
        try:
            response = demo(
                await self.client.request(
                    "POST",
                    "/api/v1/trading/close-positions",
                    payload={"confirmed": True},
                    key=command_key,
                )
            )
            errors = response.get("errors", [])
            if errors:
                reasons = {item.get("reason") for item in errors}
                self.cleanup_blocked = "PROTECTION_CONFLICT" in reasons
                intent["definitively_rejected"] = True
                self.report.data["checks"]["allocated_close"] = {
                    "status": "failed",
                    "reason": "PROTECTION_CONFLICT"
                    if self.cleanup_blocked
                    else "application_exit_rejected",
                }
                raise AppSmokeError("application_exit_rejected")
            items = response.get("items", [])
            if (
                response.get("mode") != "demo"
                or len(items) != 1
                or items[0].get("cycle_id") != cycle_id
            ):
                raise AppSmokeError("close_receipt_ownership_mismatch")
            intent.update(
                {
                    "intent_id": items[0]["intent_id"],
                    "acknowledged": True,
                    "status": "accepted_by_close_api",
                }
            )
        except Exception as error:
            intent.update(failure(error))
            if not intent.get("definitively_rejected"):
                with suppress(Exception):
                    value = await self.wait(exit_link, lambda _value: True)
                    intent["observed_after_unknown_post"] = value["item"]["status"]
            self.report.save()
            raise
        value = await self.detail(exit_link)
        request = value["item"]["request"]
        if (
            request.get("side") != "Sell"
            or dec(request.get("qty")) != qty
            or dec(request.get("slippage_tolerance")) != Decimal("0.5")
        ):
            with suppress(Exception):
                await self.cancel(exit_link)
            raise AppSmokeError("allocated_exit_quantity_or_slippage_mismatch")
        await self.confirm(exit_link, require_fill=True)
        self.report.data["checks"]["allocated_close"] = {
            "status": "passed",
            "cycle_id": cycle_id,
            "exit_order_link_id": exit_link,
            "qty": str(qty),
        }
        return exit_link

    async def assert_close_scope(self, cycle_id):
        trades = await self.complete_listing("/api/v1/trades")
        if {item["trade_cycle_id"] for item in trades if item.get("status") == "OPEN"} != {
            cycle_id
        }:
            raise AppSmokeError("global_close_would_include_unowned_cycles")
        orders = await self.complete_listing("/api/v1/orders")
        if any(
            item.get("order_link_id") not in self.owner.intents and not terminal({"item": item})
            for item in orders
        ):
            raise AppSmokeError("foreign_active_intent_prevents_global_close")

    async def restore_controls(self):
        if self.paused_by_run and self.report.data.get("cleanup", {}).get("status") == "passed":
            self.report.data["resume_intent"] = "recorded_before_post"
            self.report.save()
            state = demo(
                await self.client.request(
                    "POST", "/api/v1/trading/resume", payload={"confirmed": True}
                )
            )
            self.report.data["pause_restored"] = state.get("entries_paused") is False
            if not self.report.data["pause_restored"]:
                raise AppSmokeError("pause_state_not_restored")

    async def reconcile_balances(self, before):
        expected = {"ETH": Decimal(0), "USDT": Decimal(0)}
        fees = {"ETH": Decimal(0), "USDT": Decimal(0)}
        for values in self.known_fills.values():
            for fill in values:
                direction = 1 if fill.side.value == "Buy" else -1
                expected["ETH"] += direction * fill.qty
                expected["USDT"] -= direction * fill.qty * fill.price
                expected[fill.fee_asset] -= fill.fee
                fees[fill.fee_asset] += fill.fee
        async with asyncio.timeout(POLL_SECONDS):
            while True:
                after = await self.balances()
                delta = {asset: after[asset] - before[asset] for asset in before}
                if abs(delta["ETH"] - expected["ETH"]) <= Decimal("0.00000001") and abs(
                    delta["USDT"] - expected["USDT"]
                ) <= Decimal("0.000001"):
                    self.report.data["checks"]["balances_and_fees"] = {
                        "status": "passed",
                        "before": {k: str(v) for k, v in before.items()},
                        "after": {k: str(v) for k, v in after.items()},
                        "delta": {k: str(v) for k, v in delta.items()},
                        "fees": {k: str(v) for k, v in fees.items()},
                    }
                    return
                await asyncio.sleep(0.5)

    async def ui_journal(self, buy_link=None):
        listing = demo(await self.client.get("/api/v1/orders?limit=100"))
        own = [
            item
            for item in listing.get("items", [])
            if item.get("order_link_id") in self.owner.intents
        ]
        links = [item["order_link_id"] for item in own]
        accepted = {
            link
            for link, intent in self.owner.intents.items()
            if not intent.get("definitively_rejected")
        }
        if len(links) != len(set(links)) or set(links) != accepted:
            raise AppSmokeError("ui_order_listing_missing_or_duplicate")
        executions = demo(await self.client.get("/api/v1/executions?limit=100"))
        own_exec = [
            item
            for item in executions.get("items", [])
            if item.get("order_link_id") in self.owner.intents
        ]
        ids = [item["exec_id"] for item in own_exec]
        expected = {fill.exec_id for values in self.known_fills.values() for fill in values}
        if len(ids) != len(set(ids)) or set(ids) != expected:
            raise AppSmokeError("ui_execution_listing_missing_or_duplicate")
        demo(await self.client.get("/api/v1/account/summary"))
        self.report.data["checks"]["ui_orders_executions_summary"] = {
            "status": "passed",
            "own_order_count": len(own),
            "own_execution_count": len(own_exec),
        }
        if buy_link:
            cycle_id = f"tc-{buy_link}"
            trades = demo(await self.client.get("/api/v1/trades?limit=100"))
            matches = [
                item for item in trades.get("items", []) if item.get("trade_cycle_id") == cycle_id
            ]
            exit_ids = {
                fill.exec_id
                for link, values in self.known_fills.items()
                if link != buy_link
                for fill in values
            }
            async with asyncio.timeout(POLL_SECONDS):
                while True:
                    detail = demo(await self.client.get(f"/api/v1/trades/{cycle_id}"))
                    if set(detail.get("cycle", {}).get("exit_fill_ids", [])) == exit_ids:
                        break
                    await asyncio.sleep(0.25)
            entry_ids = {fill.exec_id for fill in self.known_fills[buy_link]}
            if (
                len(matches) != 1
                or set(detail.get("cycle", {}).get("entry_fill_ids", [])) != entry_ids
                or {fill["exec_id"] for fill in detail.get("entry_fills", [])} != entry_ids
            ):
                raise AppSmokeError("ui_trade_cycle_entry_mismatch")
            self.report.data["checks"]["ui_trade_cycle"] = {
                "status": "passed",
                "cycle_id": cycle_id,
                "cycle_status": detail["cycle"]["status"],
                "entry_exec_ids": sorted(entry_ids),
                "exit_exec_ids": sorted(exit_ids),
            }
            residual = net_eth([fill for values in self.known_fills.values() for fill in values])
            cycle_state = detail["cycle"]["status"]
            if cycle_state == "CLOSED" and residual != 0:
                raise AppSmokeError("cycle_closed_with_unaccounted_dust")
            if not 0 <= residual < self.step:
                raise AppSmokeError("cycle_has_sellable_residual")
            self.report.data["checks"]["trade_cycle_accounting"] = {
                "status": "passed",
                "cycle_status": cycle_state,
                "owned_residual_eth": str(residual),
                "dust_below_step": True,
                "fully_closed": cycle_state == "CLOSED",
            }

    async def scenario(self, name):
        before = await self.balances()
        bid, ask = await self.market()
        target = min(TARGET, self.cap)
        buy_link = None
        if name == "cancel":
            price = floor(bid * Decimal("0.99"), dec(self.instrument["tick_size"]))
            qty = floor(target / price, self.step)
            link = await self.submit(
                "cancel",
                {
                    "symbol": SYMBOL,
                    "side": "Buy",
                    "order_type": "Limit",
                    "qty": str(qty),
                    "price": str(price),
                    "time_in_force": "GTC",
                },
            )
            value = await self.wait(
                link,
                lambda item: bool((item["item"].get("order") or {}).get("order_id"))
                or terminal(item),
            )
            if terminal(value) or dec(value["item"]["confirmed_filled_qty"]) != 0:
                raise AppSmokeError("limit_order_filled_or_rejected_before_cancel")
            await self.cancel(link)
            value, fills = await self.confirm(link, require_fill=False)
            if value["item"]["status"] != "CANCELED" or fills:
                raise AppSmokeError("cancel_scenario_unexpected_fill")
        else:
            qty = floor(target / (ask * Decimal("1.005")), self.step)
            buy_link = await self.submit(
                "buy",
                {
                    "symbol": SYMBOL,
                    "side": "Buy",
                    "order_type": "Market",
                    "qty": str(qty),
                    "slippage_tolerance": "0.5",
                },
            )
            _, fills = await self.confirm(buy_link, require_fill=True)
            await self.close_cycle(buy_link)
        await self.reconcile_balances(before)
        await self.ui_journal(buy_link)

    async def cleanup(self):
        uncertain = self.cleanup_blocked
        for link, intent in list(self.owner.intents.items()):
            if not intent["attempted"]:
                intent["definitively_rejected"] = True
            if intent.get("definitively_rejected"):
                continue
            try:
                value = await self.wait(link, lambda _value: True)
                if not terminal(value):
                    await self.cancel(link)
                await self.confirm(link, require_fill=False)
            except Exception as error:
                uncertain = True
                self.report.data.setdefault("cleanup_errors", []).append(failure(error))
        if not uncertain and self.step is not None:
            acquired = net_eth([fill for values in self.known_fills.values() for fill in values])
            qty = floor(acquired, self.step)
            if qty > 0:
                try:
                    if (
                        self.owner.close_command is not None
                        and self.owner.close_command["attempted"]
                    ):
                        raise AppSmokeError("allocated_close_already_attempted_get_resolution_only")
                    buys = [
                        link
                        for link, intent in self.owner.intents.items()
                        if intent["request"].get("side") == "Buy" and self.known_fills.get(link)
                    ]
                    if len(buys) != 1:
                        raise AppSmokeError("cleanup_requires_one_confirmed_owned_buy_cycle")
                    await self.confirm(buys[0], require_fill=True)
                    await self.close_cycle(buys[0])
                except Exception as error:
                    uncertain = True
                    self.report.data.setdefault("cleanup_errors", []).append(failure(error))
        states = {}
        for link, intent in self.owner.intents.items():
            if intent.get("definitively_rejected"):
                states[link] = "NOT_ACCEPTED"
                continue
            with suppress(Exception):
                detail = await self.detail(link)
                if terminal(detail):
                    states[link] = detail["item"]["status"]
                    continue
            states[link] = "UNKNOWN_OR_ACTIVE"
        clean = all(state != "UNKNOWN_OR_ACTIVE" for state in states.values())
        residual = net_eth([fill for values in self.known_fills.values() for fill in values])
        dust = self.step is None or 0 <= residual < self.step
        self.report.data["cleanup"] = {
            "status": "passed" if clean and dust and not uncertain else "failed",
            "no_active_own_journal_orders": clean,
            "own_states": states,
            "owned_residual_eth": str(residual),
            "dust_below_step": dust,
        }
        self.report.save()


def credentials(args):
    try:
        if args.credentials_file:
            values = json.loads(Path(args.credentials_file).read_text(encoding="utf-8-sig"))
            username, password = values.get("username", "admin"), values["password"]
        else:
            username, password = args.username, os.environ.get("DEMO_APP_ADMIN_PASSWORD")
    except Exception:
        raise AppSmokeError("local_app_credentials_unavailable") from None
    if not isinstance(username, str) or not isinstance(password, str) or not password:
        raise AppSmokeError("local_app_credentials_unavailable")
    return username, password


async def run(args):
    if not args.allow_demo_orders:
        return {"status": "skipped", "reason": "application_demo_orders_not_authorized"}
    cap = dec(args.max_notional)
    if not 0 < cap <= MAX_NOTIONAL:
        raise AppSmokeError("max_notional_must_be_at_most_10")
    origin = base_url(args.base_url)
    owner = Ownership()
    output = (
        args.output
        or Path(__file__).resolve().parents[2]
        / ".local"
        / "bybit"
        / f"demo-app-{args.scenario}-{owner.run_id}.json"
    )
    report = Report(output, args.scenario, cap)
    client = AppClient(origin, owner, report)
    runner = Runner(client, owner, report, cap)
    try:
        report.save()
        username, password = credentials(args)
        await client.login(username, password)
        await runner.public_mode()
        await runner.readiness()
        report.data["checks"]["application_ws"] = await probe_stream(client)
        await runner.scenario(args.scenario)
        report.data["status"] = "passed"
    except Exception as error:
        report.data.update(failure(error))
    finally:
        try:
            await runner.cleanup()
        except Exception as error:
            report.data["cleanup"] = failure(error)
        if report.data.get("cleanup", {}).get("status") != "passed":
            report.data["status"] = "failed"
        try:
            await runner.restore_controls()
        except Exception as error:
            report.data["status"] = "failed"
            report.data["control_restore"] = failure(error)
        if client.csrf and owner.demo_verified:
            with suppress(Exception):
                await client.request("POST", "/api/v1/auth/logout")
        with suppress(Exception):
            await client.http.aclose()
        report.save()
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--allow-demo-orders", action="store_true")
    parser.add_argument("--scenario", choices=("cancel", "roundtrip"), default="cancel")
    parser.add_argument("--base-url", default="http://127.0.0.1:5175")
    parser.add_argument("--max-notional", default="10")
    parser.add_argument("--credentials-file", type=Path)
    parser.add_argument("--username", default="admin")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args(argv)
    logging.disable(logging.CRITICAL)
    try:
        value = asyncio.run(run(args))
        rendered = value.rendered() if isinstance(value, Report) else json.dumps(value)
        status = value.data["status"] if isinstance(value, Report) else value["status"]
    except Exception as error:
        rendered, status = json.dumps(failure(error)), "failed"
    print(rendered)
    return 0 if status == "passed" else 2 if status == "skipped" else 1


if __name__ == "__main__":
    raise SystemExit(main())
