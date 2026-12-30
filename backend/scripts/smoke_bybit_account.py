"""Bounded, opt-in mainnet account diagnostics with no exchange write path.

    python -m scripts.smoke_bybit_account --allow-network --environment live \
        --with-private-ws --with-public-ws --reconnect --output ../.local/bybit/account.json

Only BYBIT_LIVE_API_KEY and BYBIT_LIVE_API_SECRET from backend/.env are read.
The JSON contains whitelisted summaries; no credentials, identifiers or raw
exchange payloads are printed or saved. A reconnect is a controlled new session,
not acceptance of order/fill delivery or recovery from every network failure.
"""

import argparse
import asyncio
import json
import time
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

from dotenv import get_key
from src.infrastructure.bybit.auth import BybitRequestSigner
from src.infrastructure.bybit.errors import AuthError
from src.infrastructure.bybit.read_only import ReadOnlyBybitError, ReadOnlyBybitHttpClient
from src.infrastructure.bybit.ws_private import PRIVATE_TOPICS, PrivateStreamWorker
from src.infrastructure.bybit.ws_read_only import OfficialReadOnlyConnect as _OfficialConnect
from websockets.asyncio.client import ClientConnection

_ENV_PATH = Path(__file__).resolve().parents[1] / ".env"
_PRIVATE_URL = "wss://stream.bybit.com/v5/private"
_PUBLIC_URL = "wss://stream.bybit.com/v5/public/spot"
_SYMBOLS = ("BTCUSDT", "ETHUSDT")
_PUBLIC_TOPICS = tuple(f"tickers.{symbol}" for symbol in _SYMBOLS)
_WS_TIMEOUT_SECONDS = 15.0
_PERMISSIONS = {
    "Spot": frozenset({"SpotTrade"}),
    "Wallet": frozenset(
        {"AccountTransfer", "SubMemberTransfer", "SubMemberTransferList", "Withdraw"}
    ),
    "ContractTrade": frozenset({"Order", "Position"}),
    "Derivatives": frozenset({"DerivativesTrade"}),
}


def _safe_error(error: Exception) -> dict[str, Any]:
    if isinstance(error, ReadOnlyBybitError):
        result: dict[str, Any] = {"status": "failed", "error_type": error.error_type}
        if error.ret_code is not None:
            result["retCode"] = error.ret_code
        return result
    if isinstance(error, AuthError):
        return {"status": "failed", "error_type": "authentication_rejected"}
    if isinstance(error, TimeoutError):
        return {"status": "failed", "error_type": "timeout"}
    if isinstance(error, ValueError | TypeError | KeyError | ArithmeticError):
        return {"status": "error", "error_type": "invalid_response"}
    return {"status": "error", "error_type": "unexpected_error"}


def _credentials() -> tuple[str, str]:
    key = get_key(_ENV_PATH, "BYBIT_LIVE_API_KEY")
    secret = get_key(_ENV_PATH, "BYBIT_LIVE_API_SECRET")
    if not key or not secret:
        raise ValueError("missing_credentials")
    return key, secret


def _fee_number(value: Any) -> str:
    number = Decimal(value)
    if not number.is_finite() or not 0 <= number <= 1:
        raise ValueError("invalid_fee")
    return str(number)


def _summary(kind: str, result: dict[str, Any]) -> dict[str, Any]:
    if kind == "permissions":
        permissions = result.get("permissions")
        if not isinstance(permissions, dict) or result.get("readOnly") not in (0, 1):
            raise ValueError("invalid_permissions")
        return {
            "read_only": result["readOnly"] == 1,
            "permissions": {
                group: sorted(allowed.intersection(values))
                for group, allowed in _PERMISSIONS.items()
                if isinstance((values := permissions.get(group)), list)
                and all(isinstance(value, str) for value in values)
            },
        }
    if kind == "account":
        status = result.get("unifiedMarginStatus")
        if type(status) is not int or status not in (1, 3, 4, 5, 6):
            raise ValueError("invalid_account_type")
        return {"unified_margin_status": status}
    if kind == "time":
        int(result["timeNano"])
        return {}
    rows = result.get("list")
    if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
        raise ValueError("invalid_rows")
    if kind == "balances":
        coins = [coin for row in rows for coin in row.get("coin", [])]
        return {
            "wallet_count": len(rows),
            "nonzero_asset_count": sum(Decimal(coin["walletBalance"]) != 0 for coin in coins),
        }
    if kind == "fees":
        if len(rows) != 1:
            raise ValueError("missing_fee")
        return {
            "maker_fee_rate": _fee_number(rows[0]["makerFeeRate"]),
            "taker_fee_rate": _fee_number(rows[0]["takerFeeRate"]),
        }
    return {"count": len(rows), "has_more": bool(result.get("nextPageCursor"))}


async def _check_rest(
    transport: ReadOnlyBybitHttpClient,
    signer: BybitRequestSigner,
    path: str,
    params: dict[str, str | int],
    kind: str,
) -> dict[str, Any]:
    try:
        result = (
            await transport.get(path, params)
            if kind == "time"
            else await transport.get_signed(path, params, signer)
        )
        return {"status": "passed", **_summary(kind, result)}
    except Exception as error:
        return _safe_error(error)


async def _resync(transport: ReadOnlyBybitHttpClient, signer: BybitRequestSigner) -> dict[str, Any]:
    checks = []
    since = int((datetime.now(UTC) - timedelta(days=7)).timestamp() * 1000)
    checks.append(
        await _check_rest(
            transport, signer, "/v5/account/wallet-balance", {"accountType": "UNIFIED"}, "balances"
        )
    )
    for symbol in _SYMBOLS:
        for path in ("/v5/order/realtime", "/v5/execution/list"):
            params: dict[str, str | int] = {"category": "spot", "symbol": symbol, "limit": 50}
            params.update({"openOnly": 0} if path.endswith("realtime") else {"startTime": since})
            checks.append(await _check_rest(transport, signer, path, params, "rows"))
    complete = all(check["status"] == "passed" and not check.get("has_more") for check in checks)
    return {
        "status": "passed" if complete else "failed",
        "checks": checks,
        "bounded_pages": True,
    }


class _ReadOnlyConnection:
    """Allow only read-side subscription, authentication and heartbeat frames."""

    def __init__(self, connection: ClientConnection, *, private: bool) -> None:
        self._connection = connection
        self._topics = frozenset(PRIVATE_TOPICS if private else _PUBLIC_TOPICS)
        self._private = private

    async def send(self, data: str) -> None:
        payload = json.loads(data)
        if not isinstance(payload, dict):
            raise ReadOnlyBybitError("read_only_violation")
        op = payload.get("op")
        args = payload.get("args")
        allowed = (
            (op == "ping" and set(payload) == {"op"})
            or (
                op == "auth"
                and self._private
                and set(payload) == {"op", "args"}
                and isinstance(args, list)
                and len(args) == 3
            )
            or (
                op == "subscribe"
                and set(payload) == {"op", "args"}
                and isinstance(args, list)
                and all(isinstance(topic, str) and topic in self._topics for topic in args)
            )
        )
        if not allowed:
            raise ReadOnlyBybitError("read_only_violation")
        await self._connection.send(data)

    async def recv(self) -> str | bytes:
        return await self._connection.recv()


async def _receive_control(connection: _ReadOnlyConnection, op: str) -> None:
    while True:
        message = json.loads(await connection.recv())
        if isinstance(message, dict) and message.get("op") in (op, "pong" if op == "ping" else op):
            if message.get("success") is False:
                raise ReadOnlyBybitError("api_error")
            return


async def _ws_probe(
    transport: ReadOnlyBybitHttpClient,
    signer: BybitRequestSigner,
    *,
    private: bool,
    reconnect: bool,
) -> dict[str, Any]:
    url = _PRIVATE_URL if private else _PUBLIC_URL
    sessions: list[dict[str, Any]] = []
    # Reuse the production authentication/subscription implementation. Its error
    # bodies stay inside this process and are sanitized by the catch below.
    worker = PrivateStreamWorker(url, signer, auth_timeout_seconds=5)
    for _ in range(2 if reconnect else 1):
        session: dict[str, Any] = {}
        try:
            async with asyncio.timeout(_WS_TIMEOUT_SECONDS), _OfficialConnect(url) as raw:
                connection = _ReadOnlyConnection(raw, private=private)
                session["connect"] = {"status": "passed"}
                if private:
                    await worker._authenticate(connection)  # type: ignore[arg-type]
                    session["authenticate"] = {"status": "passed"}
                    await worker._subscribe(connection)  # type: ignore[arg-type]
                else:
                    await connection.send(json.dumps({"op": "subscribe", "args": _PUBLIC_TOPICS}))
                    await _receive_control(connection, "subscribe")
                session["subscribe"] = {"status": "passed"}
                await connection.send(json.dumps({"op": "ping"}))
                await _receive_control(connection, "ping")
                session["heartbeat"] = {"status": "passed"}
                if private:
                    session["rest_resync"] = await _resync(transport, signer)
                else:
                    # Confirm at least one ticker frame after subscription.
                    while True:
                        message = json.loads(await connection.recv())
                        if isinstance(message, dict) and message.get("topic") in _PUBLIC_TOPICS:
                            session["market_data"] = {"status": "passed"}
                            break
                session["status"] = (
                    "passed" if all(v["status"] == "passed" for v in session.values()) else "failed"
                )
        except Exception as error:
            session.update(_safe_error(error))
        sessions.append(session)
        if session["status"] != "passed":
            break
    return {
        "status": "passed" if all(s["status"] == "passed" for s in sessions) else "failed",
        "sessions": sessions,
        "controlled_reconnect": (
            {
                "status": "passed"
                if len(sessions) == 2 and sessions[-1]["status"] == "passed"
                else "failed"
            }
            if reconnect
            else {"status": "skipped"}
        ),
        "trade_event_delivery": {"status": "skipped", "reason": "no_exchange_writes_requested"},
    }


async def run_smoke(args: argparse.Namespace) -> dict[str, Any]:
    """Check authorization before reading credentials or creating transports."""
    if not args.allow_network:
        return {"status": "skipped", "reason": "network_not_authorized"}
    try:
        api_key, api_secret = _credentials()
    except Exception:
        return {"status": "error", "error_type": "credentials_unavailable"}
    signer = BybitRequestSigner(api_key, api_secret)
    transport = ReadOnlyBybitHttpClient()
    report: dict[str, Any] = {
        "environment": "live",
        "read_only": True,
        "checked_at": datetime.now(UTC).isoformat(),
        "rest": {},
    }
    try:
        rest = report["rest"]
        fixed = (
            ("server_time", "/v5/market/time", {}, "time"),
            ("permissions", "/v5/user/query-api", {}, "permissions"),
            ("account", "/v5/account/info", {}, "account"),
            ("balances", "/v5/account/wallet-balance", {"accountType": "UNIFIED"}, "balances"),
        )
        for name, path, params, kind in fixed:
            rest[name] = await _check_rest(transport, signer, path, params, kind)
        end_ms = int(time.time() * 1000)
        for symbol in _SYMBOLS:
            for name, path, kind in (
                ("fees", "/v5/account/fee-rate", "fees"),
                ("open_orders", "/v5/order/realtime", "rows"),
                ("order_history", "/v5/order/history", "rows"),
                ("executions", "/v5/execution/list", "rows"),
            ):
                params = {"category": "spot", "symbol": symbol}
                if kind == "rows":
                    params["limit"] = 50
                if name == "open_orders":
                    params["openOnly"] = 0
                elif name in ("order_history", "executions"):
                    params.update({"startTime": end_ms - 7 * 86_400_000, "endTime": end_ms})
                rest[f"{name}_{symbol}"] = await _check_rest(transport, signer, path, params, kind)
        for name, private, enabled in (
            ("private_ws", True, args.with_private_ws),
            ("public_ws", False, args.with_public_ws),
        ):
            report[name] = (
                await _ws_probe(transport, signer, private=private, reconnect=args.reconnect)
                if enabled
                else {"status": "skipped"}
            )
        statuses = [item["status"] for item in rest.values()]
        statuses += [report[name]["status"] for name in ("private_ws", "public_ws")]
        report["status"] = (
            "passed" if all(s in ("passed", "skipped") for s in statuses) else "failed"
        )
        return report
    finally:
        await transport.aclose()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--allow-network", action="store_true")
    parser.add_argument("--environment", choices=("live",), default="live")
    parser.add_argument("--with-private-ws", action="store_true")
    parser.add_argument("--with-public-ws", action="store_true")
    parser.add_argument("--reconnect", action="store_true")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args(argv)
    try:
        report = asyncio.run(run_smoke(args))
    except Exception as error:
        report = _safe_error(error)
    rendered = json.dumps(report, ensure_ascii=False, indent=2)
    if args.output is not None:
        try:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(rendered + "\n", encoding="utf-8")
        except OSError:
            print(json.dumps({"status": "error", "error_type": "artifact_write_error"}))
            return 1
    print(rendered)
    return 0 if report["status"] == "passed" else 2 if report["status"] == "skipped" else 1


if __name__ == "__main__":
    raise SystemExit(main())
