import argparse
import json
from unittest.mock import AsyncMock

import httpx
import pytest
from scripts import smoke_bybit_account as smoke
from src.infrastructure.bybit.auth import BybitRequestSigner
from src.infrastructure.bybit.read_only import ReadOnlyBybitError, ReadOnlyBybitHttpClient
from websockets.datastructures import Headers
from websockets.exceptions import InvalidStatus
from websockets.http11 import Response

_KEY = "private-key-sentinel-do-not-print"
_SECRET = "private-secret-sentinel-do-not-print"


def _args(**changes):
    values = {
        "allow_network": True,
        "environment": "live",
        "with_private_ws": False,
        "with_public_ws": False,
        "reconnect": False,
        "output": None,
    }
    return argparse.Namespace(**(values | changes))


async def test_network_is_disabled_before_credentials_or_transport(monkeypatch):
    def forbidden(*_args, **_kwargs):
        pytest.fail("credentials and transports must not be touched without opt-in")

    monkeypatch.setattr(smoke, "_credentials", forbidden)
    monkeypatch.setattr(smoke, "ReadOnlyBybitHttpClient", forbidden)
    assert await smoke.run_smoke(_args(allow_network=False)) == {
        "status": "skipped",
        "reason": "network_not_authorized",
    }


def test_cli_default_does_not_authorize_network(monkeypatch, capsys):
    monkeypatch.setattr(smoke, "_credentials", lambda: pytest.fail("read credentials"))
    assert smoke.main([]) == 2
    assert json.loads(capsys.readouterr().out)["status"] == "skipped"


async def test_commands_and_non_allowlisted_paths_never_reach_wire():
    requests = []

    def handle(request):
        requests.append(request)
        return httpx.Response(200, json={"retCode": 0, "result": {}})

    client = ReadOnlyBybitHttpClient(transport=httpx.MockTransport(handle))
    signer = BybitRequestSigner(_KEY, _SECRET)
    try:
        for path in (
            "/v5/order/create",
            "/v5/asset/transfer/inter-transfer",
            "https://evil.test/v5/account/info",
        ):
            with pytest.raises(ReadOnlyBybitError, match="read_only_violation"):
                await client.get_signed(path, {}, signer)
        with pytest.raises(ReadOnlyBybitError, match="read_only_violation"):
            await client.post_signed("/v5/order/create", {"qty": "1"}, signer)
        # Also guard an adapter that mistakenly accesses the underlying client.
        with pytest.raises(ReadOnlyBybitError, match="read_only_violation"):
            await client._http.post("/v5/account/info")
        with pytest.raises(ReadOnlyBybitError, match="read_only_violation"):
            await client._http.get("https://evil.test/v5/account/info")
        with pytest.raises(ReadOnlyBybitError, match="read_only_violation"):
            await client._http.get("https://api.bybit.com/v5/%61ccount/info")
        assert requests == []
    finally:
        await client.aclose()


async def test_redirect_is_rejected_even_if_http_client_follows_redirects():
    requests = []

    def handle(request):
        requests.append(request)
        return httpx.Response(302, headers={"Location": "https://evil.test/capture"})

    client = ReadOnlyBybitHttpClient(transport=httpx.MockTransport(handle))
    client._http.follow_redirects = True
    try:
        with pytest.raises(ReadOnlyBybitError, match="redirect_rejected"):
            await client.get("/v5/market/time")
        assert len(requests) == 1
    finally:
        await client.aclose()


@pytest.mark.parametrize("fault", ["api", "transport", "malformed", "http"])
async def test_exchange_errors_and_exception_strings_never_expose_credentials(fault):
    def handle(request):
        if fault == "transport":
            raise httpx.ConnectError(f"{_KEY} {_SECRET}", request=request)
        if fault == "api":
            return httpx.Response(200, json={"retCode": 10004, "retMsg": f"{_KEY} {_SECRET}"})
        if fault == "malformed":
            return httpx.Response(200, text=f"{_KEY} {_SECRET}")
        return httpx.Response(403, text=f"{_KEY} {_SECRET}")

    client = ReadOnlyBybitHttpClient(transport=httpx.MockTransport(handle))
    signer = BybitRequestSigner(_KEY, _SECRET)
    try:
        with pytest.raises(ReadOnlyBybitError) as caught:
            await client.get_signed("/v5/account/info", {}, signer)
        rendered = json.dumps(smoke._safe_error(caught.value)) + str(caught.value)
        assert _KEY not in rendered
        assert _SECRET not in rendered
        if fault == "api":
            assert caught.value.ret_code == 10004
    finally:
        await client.aclose()


async def test_success_report_only_contains_whitelisted_account_summaries(monkeypatch):
    requests = []

    def handle(request):
        requests.append(request)
        path = request.url.path
        result = {"apiKey": _KEY, "secret": _SECRET, "uid": "sensitive-account-id"}
        if path == "/v5/market/time":
            result["timeNano"] = "1800000000000000000"
        elif path.endswith("query-api"):
            result.update(
                {
                    "readOnly": 0,
                    "permissions": {"Spot": ["SpotTrade", _KEY], "Wallet": [], _SECRET: ["secret"]},
                }
            )
        elif path.endswith("account/info"):
            result["unifiedMarginStatus"] = 6
        elif path.endswith("wallet-balance"):
            result["list"] = [{"coin": [{"walletBalance": "0"}], "uid": _KEY}]
        elif path.endswith("fee-rate"):
            result["list"] = [{"makerFeeRate": "0.001", "takerFeeRate": "0.001", "note": _SECRET}]
        else:
            result["list"] = []
            result["nextPageCursor"] = ""
        return httpx.Response(200, json={"retCode": 0, "result": result})

    client = ReadOnlyBybitHttpClient(transport=httpx.MockTransport(handle))
    monkeypatch.setattr(smoke, "_credentials", lambda: (_KEY, _SECRET))
    monkeypatch.setattr(smoke, "ReadOnlyBybitHttpClient", lambda: client)
    report = await smoke.run_smoke(_args())
    assert report["status"] == "passed"
    assert len(report["rest"]) == 12
    assert len(requests) == 12
    assert all(
        request.method == "GET" and request.url.host == "api.bybit.com" for request in requests
    )
    assert report["rest"]["balances"]["nonzero_asset_count"] == 0
    assert report["rest"]["fees_BTCUSDT"]["maker_fee_rate"] == "0.001"
    rendered = json.dumps(report)
    for sensitive in (_KEY, _SECRET, "sensitive-account-id"):
        assert sensitive not in rendered
    assert report["rest"]["permissions"]["permissions"]["Spot"] == ["SpotTrade"]


@pytest.mark.parametrize(
    "op", ["order.create", "order.cancel", "order.amend", "transfer", "unsubscribe"]
)
async def test_websocket_write_frames_are_blocked_before_send(op):
    raw = AsyncMock()
    connection = smoke._ReadOnlyConnection(raw, private=True)
    with pytest.raises(ReadOnlyBybitError, match="read_only_violation"):
        await connection.send(json.dumps({"op": op, "args": []}))
    raw.send.assert_not_called()


async def test_websocket_subscription_to_unknown_topics_is_blocked():
    raw = AsyncMock()
    connection = smoke._ReadOnlyConnection(raw, private=False)
    with pytest.raises(ReadOnlyBybitError, match="read_only_violation"):
        await connection.send(json.dumps({"op": "subscribe", "args": ["order.spot"]}))
    raw.send.assert_not_called()


def test_websocket_origin_and_redirects_are_fixed():
    with pytest.raises(ReadOnlyBybitError):
        smoke._OfficialConnect("wss://evil.test/v5/private")
    connector = smoke._OfficialConnect(smoke._PRIVATE_URL)
    redirect = InvalidStatus(
        Response(302, "Found", Headers({"Location": f"https://evil.test/{_KEY}"}))
    )
    error = connector.process_redirect(redirect)
    assert str(error) == "redirect_rejected"
    assert str(connector.process_redirect(ValueError(f"{_KEY} {_SECRET}"))) == "transport_error"


async def test_private_reconnect_reauthenticates_resubscribes_and_resyncs(monkeypatch):
    connections = []

    class Connector:
        def __init__(self, url):
            assert url == smoke._PRIVATE_URL
            self.raw = AsyncMock()
            self.raw.recv.side_effect = [
                json.dumps({"op": "auth", "success": True}),
                json.dumps({"op": "subscribe", "success": True}),
                json.dumps({"op": "pong"}),
            ]
            connections.append(self.raw)

        async def __aenter__(self):
            return self.raw

        async def __aexit__(self, *_):
            await self.raw.close()

    monkeypatch.setattr(smoke, "_OfficialConnect", Connector)
    resync = AsyncMock(return_value={"status": "passed"})
    monkeypatch.setattr(smoke, "_resync", resync)
    report = await smoke._ws_probe(
        AsyncMock(), BybitRequestSigner(_KEY, _SECRET), private=True, reconnect=True
    )
    assert report["status"] == "passed"
    assert report["controlled_reconnect"]["status"] == "passed"
    assert len(report["sessions"]) == 2
    assert resync.await_count == 2
    for connection in connections:
        frames = [json.loads(call.args[0]) for call in connection.send.await_args_list]
        assert [frame["op"] for frame in frames] == ["auth", "subscribe", "ping"]
        assert frames[1]["args"] == list(smoke.PRIVATE_TOPICS)
        connection.close.assert_awaited_once()
    assert _KEY not in json.dumps(report) and _SECRET not in json.dumps(report)


async def test_failed_private_auth_is_reported_without_raw_auth_error(monkeypatch):
    class Connector:
        def __init__(self, _url):
            self.raw = AsyncMock()
            self.raw.recv.return_value = json.dumps(
                {"op": "auth", "success": False, "ret_msg": f"{_KEY} {_SECRET}"}
            )

        async def __aenter__(self):
            return self.raw

        async def __aexit__(self, *_):
            pass

    monkeypatch.setattr(smoke, "_OfficialConnect", Connector)
    report = await smoke._ws_probe(
        AsyncMock(), BybitRequestSigner(_KEY, _SECRET), private=True, reconnect=True
    )
    assert report["status"] == "failed"
    assert report["controlled_reconnect"]["status"] == "failed"
    assert report["sessions"][0]["error_type"] == "authentication_rejected"
    assert _KEY not in json.dumps(report) and _SECRET not in json.dumps(report)


def test_unexpected_error_and_missing_credentials_are_sanitized(capsys, monkeypatch):
    def missing_credentials():
        raise ValueError(f"{_KEY} {_SECRET}")

    monkeypatch.setattr(smoke, "_credentials", missing_credentials)
    assert smoke.main(["--allow-network"]) == 1
    output = capsys.readouterr().out
    assert json.loads(output)["error_type"] == "credentials_unavailable"
    assert _KEY not in output and _SECRET not in output
    assert smoke._safe_error(RuntimeError(f"{_KEY} {_SECRET}")) == {
        "status": "error",
        "error_type": "unexpected_error",
    }
