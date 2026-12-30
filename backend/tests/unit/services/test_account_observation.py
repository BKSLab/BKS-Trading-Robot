"""Account observation cannot execute commands or mutate the paper portfolio."""

import asyncio
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from pydantic import SecretStr
from src.core.observation_settings import AccountObservationSettings
from src.dependencies.account_observation import build_account_observation
from src.domain.market.models import ConnectionState, ConnectionStatus
from src.infrastructure.bybit.auth import BybitRequestSigner
from src.infrastructure.bybit.observer import (
    BybitAccountObserver as AccountObservationService,
)
from src.infrastructure.bybit.observer import (
    ObservationPrivateStreamWorker,
    ObservationReadError,
)
from src.infrastructure.bybit.read_only import ReadOnlyBybitError, ReadOnlyBybitHttpClient
from src.infrastructure.bybit.ws_private import PrivateStreamMessage
from src.infrastructure.bybit.ws_read_only import OfficialReadOnlyConnect
from websockets.datastructures import Headers
from websockets.exceptions import InvalidStatus
from websockets.http11 import Response

NOW = datetime(2026, 10, 16, 12, tzinfo=UTC)


def order(order_id: str = "order-1") -> dict:
    return {
        "orderId": order_id,
        "symbol": "BTCUSDT",
        "side": "Buy",
        "orderType": "Limit",
        "qty": "0.001",
        "price": "60000",
        "orderStatus": "New",
        "createdTime": str(int(NOW.timestamp() * 1000)),
        "updatedTime": str(int(NOW.timestamp() * 1000)),
    }


class Transport:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict]] = []
        self.responses: dict[str, dict] = {
            "/v5/account/info": {
                "unifiedMarginStatus": 6,
                "marginMode": "REGULAR_MARGIN",
                "spotHedgingStatus": "OFF",
            },
            "/v5/account/wallet-balance": {"list": [{"coin": []}]},
            "/v5/account/fee-rate": {
                "list": [{"symbol": "BTCUSDT", "makerFeeRate": "0.001", "takerFeeRate": "0.001"}]
            },
            "/v5/order/realtime": {"list": []},
            "/v5/order/history": {"list": []},
            "/v5/execution/list": {"list": []},
        }
        self.fail_path: str | None = None
        self.closed = False

    async def get_signed(self, path, params, signer):
        self.calls.append((path, params))
        if path == self.fail_path:
            raise RuntimeError("api_key=never-publish secret=never-publish")
        await asyncio.sleep(0)
        result = deepcopy(self.responses[path])
        if path == "/v5/account/fee-rate":
            result["list"][0]["symbol"] = params["symbol"]
        return result

    async def aclose(self):
        self.closed = True


class Stream:
    def __init__(self) -> None:
        self.status = ConnectionStatus(
            component="observation", state=ConnectionState.CONNECTED, last_message_at=NOW
        )
        self.metrics = SimpleNamespace(reconnects=0)
        self.connection_generation = 1
        self.events = asyncio.Queue()
        self.stopped = False

    async def run(self) -> None:
        await asyncio.Event().wait()

    async def stop(self) -> None:
        self.stopped = True


def observer(transport=None, **options):
    client = transport or Transport()
    clock = [NOW]
    service = AccountObservationService(
        enabled=True,
        transport=client,
        signer=BybitRequestSigner("test-key", "test-secret"),
        utc_now=lambda: clock[0],
        **options,
    )
    stream = Stream()
    service.attach_stream(stream)
    # This test stream begins with an already reconciled subscription.
    service._resynced_generation = stream.connection_generation
    return service, client, stream, clock


async def test_defaults_disabled_and_missing_keys_never_make_requests():
    assert AccountObservationSettings(_env_file=None).enabled is False
    disabled = AccountObservationService()
    await disabled.start()
    assert disabled.snapshot().status == "disabled"
    assert disabled.snapshot().execution_allowed is False
    missing = AccountObservationService(enabled=True)
    await missing.start()
    assert missing.snapshot().status == "unavailable"
    assert missing.snapshot().error_code == "OBSERVATION_KEYS_MISSING"


async def test_factory_reads_mainnet_independently_of_paper_and_disables_preview(monkeypatch):
    monkeypatch.setenv("BYBIT_OBSERVATION_ENABLED", "true")
    monkeypatch.setenv("BYBIT_OBSERVATION_REFRESH_SECONDS", "12")
    monkeypatch.setenv("BYBIT_OBSERVATION_STALE_AFTER_SECONDS", "45")
    config = AccountObservationSettings(_env_file=None)
    assert config.interval_seconds == 12 and config.freshness_seconds == 45
    settings = SimpleNamespace(
        observation=config,
        app=SimpleNamespace(preview_mode=False),
        bybit=SimpleNamespace(
            trading_mode="paper",
            live_trading_acknowledged=False,
            bybit_live_api_key=SecretStr("fake-live-key"),
            bybit_live_api_secret=SecretStr("fake-live-secret"),
            bybit_tracked_symbols=("BTCUSDT", "ETHUSDT"),
            bybit_http_timeout_seconds=10.0,
            bybit_http_max_concurrency=10,
            bybit_private_rest_max_pages=20,
            bybit_recv_window_ms=5000,
            bybit_ws_queue_maxsize=10000,
            bybit_ws_ping_interval_seconds=20,
            bybit_ws_watchdog_timeout_seconds=60,
        ),
    )
    service = build_account_observation(settings)
    assert service.snapshot().enabled
    assert service.snapshot().execution_allowed is False
    assert service._backend._stream._url == "wss://stream.bybit.com/v5/private"
    assert settings.bybit.trading_mode == "paper"
    assert settings.bybit.live_trading_acknowledged is False
    await service.stop()
    settings.app.preview_mode = True
    preview = build_account_observation(settings)
    assert preview.snapshot().status == "disabled"
    assert preview._backend._transport is None and preview._backend._stream is None


async def test_empty_success_is_healthy_and_history_window_is_explicit():
    service, transport, _, _ = observer()
    assert await service.synchronize()
    view = service.snapshot()
    assert view.status == "healthy"
    assert not view.is_stale
    assert view.last_sync == NOW
    assert view.balances == view.open_orders == view.recent_orders == view.executions == []
    assert view.history_complete and view.executions_complete
    assert view.history_end - view.history_start == timedelta(days=7)
    assert len(view.fee_rates) == 2
    assert all(fee.environment == "live" for fee in view.fee_rates)
    assert view.account_info.unified_margin_status == 6
    assert all(path.startswith("/v5/") for path, _ in transport.calls)
    for path, params in transport.calls:
        if path in {"/v5/order/history", "/v5/execution/list"}:
            assert params["endTime"] - params["startTime"] == 7 * 24 * 60 * 60 * 1000


async def test_unified_wallet_does_not_require_deprecated_free():
    service, transport, _, _ = observer()
    transport.responses["/v5/account/wallet-balance"] = {
        "list": [
            {"coin": [{"coin": "USDT", "walletBalance": "100", "spotBorrow": "10", "locked": "5"}]}
        ]
    }
    assert await service.synchronize()
    balance = service.snapshot().balances[0]
    assert balance.free == Decimal("85")
    assert balance.locked == Decimal("5")
    assert balance.environment == "live"


async def test_failed_refresh_retains_atomic_old_values_and_never_exposes_raw_error():
    service, transport, _, clock = observer()
    transport.responses["/v5/order/realtime"] = {"list": [order()]}
    assert await service.synchronize()
    previous = service.snapshot()
    clock[0] += timedelta(seconds=5)
    transport.responses["/v5/account/info"]["unifiedMarginStatus"] = 3
    transport.responses["/v5/order/realtime"] = {"list": []}
    transport.fail_path = "/v5/execution/list"
    assert not await service.synchronize()
    current = service.snapshot()
    assert current.status == "degraded" and current.is_stale
    assert current.last_sync == previous.last_sync
    assert current.account_info == previous.account_info
    assert current.open_orders == previous.open_orders
    assert current.error_code == "OBSERVATION_SYNC_FAILED"
    assert "never-publish" not in current.model_dump_json()


async def test_initial_failure_does_not_look_like_an_empty_account():
    service, transport, _, _ = observer()
    transport.fail_path = "/v5/account/wallet-balance"
    assert not await service.synchronize()
    view = service.snapshot()
    assert view.status == "unavailable"
    assert view.last_sync is None and view.account_info is None
    assert not view.history_complete and not view.executions_complete
    assert view.is_stale


async def test_freshness_disconnect_and_reconnect_require_successful_resync():
    service, _, stream, clock = observer()
    assert await service.synchronize()
    clock[0] += timedelta(seconds=91)
    stream.status.last_message_at = clock[0]
    assert service.snapshot().error_code == "OBSERVATION_SNAPSHOT_STALE"
    assert service.snapshot().is_stale
    stream.status.state = ConnectionState.DISCONNECTED
    assert await service.synchronize()
    assert service.snapshot().status == "degraded"
    assert service.snapshot().error_code == "OBSERVATION_STREAM_UNAVAILABLE"
    stream.metrics.reconnects += 1
    stream.connection_generation += 1
    stream.status.state = ConnectionState.DEGRADED
    await service.resync_stream()
    stream.status.state = ConnectionState.CONNECTED
    view = service.snapshot()
    assert view.status == "healthy"
    assert view.private_stream.reconnects == 1
    assert view.private_stream.last_resync_at == clock[0]


async def test_later_successful_poll_repairs_failed_initial_ws_resync():
    service, transport, stream, _ = observer()
    stream.status.state = ConnectionState.DEGRADED
    transport.fail_path = "/v5/account/info"
    with pytest.raises(ObservationReadError):
        await service.resync_stream()
    assert service.snapshot().status == "unavailable"
    transport.fail_path = None
    await service._refresh()
    assert service.snapshot().status == "healthy"
    assert service.snapshot().private_stream.last_resync_at == NOW


async def test_old_poll_finishing_after_new_subscribe_cannot_complete_new_resync():
    service, _, stream, clock = observer()
    await service.resync_stream()
    prior_resync = service.snapshot().private_stream.last_resync_at
    started, release = asyncio.Event(), asyncio.Event()
    original_read = service._read_snapshot

    async def delayed_read():
        result = await original_read()
        started.set()
        await release.wait()
        return result

    service._read_snapshot = delayed_read
    pending_poll = asyncio.create_task(service.synchronize())
    await started.wait()
    clock[0] += timedelta(seconds=1)
    stream.connection_generation += 1
    stream.status.state = ConnectionState.DEGRADED
    stream.status.last_message_at = None
    # A new subscribe acknowledgement arrives before this old REST poll finishes.
    stream.status.last_message_at = clock[0]
    release.set()
    assert await pending_poll
    view = service.snapshot()
    assert stream.status.state == ConnectionState.DEGRADED
    assert view.status == "degraded" and view.is_stale
    assert view.private_stream.last_resync_at == prior_resync
    await service.resync_stream()
    assert service.snapshot().status == "healthy"
    assert service.snapshot().private_stream.last_resync_at == clock[0]


@pytest.mark.parametrize("reconnected", [False, True])
async def test_inflight_resync_cannot_acknowledge_a_closed_or_different_connection(reconnected):
    service, _, stream, clock = observer()
    await service.resync_stream()
    original_read = service._read_snapshot
    started, release = asyncio.Event(), asyncio.Event()

    async def delayed_read():
        result = await original_read()
        started.set()
        await release.wait()
        return result

    service._read_snapshot = delayed_read
    pending_resync = asyncio.create_task(service.resync_stream())
    await started.wait()
    clock[0] += timedelta(seconds=1)
    stream.status.state = ConnectionState.DISCONNECTED
    if reconnected:
        stream.connection_generation += 1
        stream.status.state = ConnectionState.DEGRADED
        stream.status.last_message_at = clock[0]
    release.set()
    with pytest.raises(ObservationReadError, match="OBSERVATION_STREAM_CHANGED"):
        await pending_resync
    assert service.snapshot().is_stale
    assert service.snapshot().private_stream.last_resync_at == NOW


async def test_bounded_pagination_is_flagged_but_open_orders_must_be_complete():
    service, transport, _, _ = observer(max_pages=1)
    transport.responses["/v5/order/history"] = {"list": [order()], "nextPageCursor": "next"}
    transport.responses["/v5/execution/list"] = {"list": [], "nextPageCursor": "next"}
    assert await service.synchronize()
    assert not service.snapshot().history_complete
    assert not service.snapshot().executions_complete
    transport.responses["/v5/order/realtime"] = {"list": [], "nextPageCursor": "next"}
    assert not await service.synchronize()
    assert service.snapshot().error_code == "OBSERVATION_OPEN_ORDERS_INCOMPLETE"


async def test_repeated_cursor_is_failure_instead_of_false_completeness():
    service, transport, _, _ = observer()
    transport.responses["/v5/order/history"] = {"list": [], "nextPageCursor": "same"}
    assert not await service.synchronize()
    assert service.snapshot().error_code == "OBSERVATION_INVALID_RESPONSE"


async def test_events_debounce_to_rest_resync_and_stop_cancels_all_tasks():
    service, transport, stream, _ = observer(interval_seconds=60)
    await service.start()
    async with asyncio.timeout(2):
        while service.snapshot().last_sync is None:
            await asyncio.sleep(0.01)
    first_requests = len(transport.calls)
    transport.responses["/v5/order/realtime"] = {"list": [order()]}
    for _ in range(3):
        await stream.events.put(PrivateStreamMessage("order", [{}], NOW, NOW))
    async with asyncio.timeout(2):
        while service.snapshot().private_stream.last_event_at is None:
            await asyncio.sleep(0.01)
    assert service.snapshot().is_stale
    async with asyncio.timeout(2):
        while not service.snapshot().open_orders:
            await asyncio.sleep(0.01)
    assert len(transport.calls) == first_requests * 2
    tasks = list(service._tasks)
    await service.stop()
    assert stream.stopped and transport.closed
    assert all(task.done() for task in tasks)
    assert service._tasks == []


async def test_real_read_only_transport_covers_all_observer_paths_with_get_only():
    recorded = []
    fake = Transport()

    def handle(request: httpx.Request):
        recorded.append(request)
        assert request.method == "GET"
        assert request.url.host == "api.bybit.com"
        result = deepcopy(fake.responses[request.url.path])
        if request.url.path == "/v5/account/fee-rate":
            result["list"][0]["symbol"] = request.url.params["symbol"]
        return httpx.Response(
            200, json={"retCode": 0, "retMsg": "secret-never-publish", "result": result}
        )

    transport = ReadOnlyBybitHttpClient(transport=httpx.MockTransport(handle))
    service, _, _, _ = observer(transport)
    assert await service.synchronize()
    assert len(recorded) == 10
    assert all("X-BAPI-SIGN" in request.headers for request in recorded)
    with pytest.raises(ReadOnlyBybitError):
        await transport.post_signed("/v5/order/create", {}, BybitRequestSigner("a", "b"))
    assert len(recorded) == 10
    assert "secret-never-publish" not in service.snapshot().model_dump_json()
    await service.stop()


async def test_resync_failure_is_sanitized():
    service, transport, _, _ = observer()
    transport.fail_path = "/v5/account/info"
    with pytest.raises(ObservationReadError, match="^OBSERVATION_SYNC_FAILED$"):
        await service.resync_stream()


async def test_ws_auth_failure_does_not_log_or_raise_ret_msg(caplog):
    worker = ObservationPrivateStreamWorker(
        "wss://stream.bybit.com/v5/private", BybitRequestSigner("key", "secret")
    )
    connection = SimpleNamespace(
        send=AsyncMock(),
        recv=AsyncMock(return_value='{"op":"auth","success":false,"ret_msg":"sensitive-key"}'),
    )
    with pytest.raises(Exception) as error:
        await worker._authenticate(connection)
    assert "sensitive-key" not in str(error.value)
    assert error.value.__suppress_context__
    worker._handle_control({"op": "subscribe", "success": False, "ret_msg": "sensitive-key"})
    assert "sensitive-key" not in caplog.text


@pytest.mark.parametrize(
    "location",
    ["wss://other-origin.invalid/v5/private", "wss://stream.bybit.com/v5/private"],
)
def test_observer_connector_rejects_all_redirects_before_auth(location):
    worker = ObservationPrivateStreamWorker(
        "wss://stream.bybit.com/v5/private", BybitRequestSigner("key", "secret")
    )
    assert worker._connect_factory is OfficialReadOnlyConnect
    connector = worker._connect_factory(worker._url, ping_interval=None)
    result = connector.process_redirect(
        InvalidStatus(Response(302, "Found", Headers({"Location": location})))
    )
    assert isinstance(result, ReadOnlyBybitError)
    assert result.error_type == "redirect_rejected"
    assert location not in str(result)
    with pytest.raises(ReadOnlyBybitError, match="read_only_violation"):
        worker._connect_factory("wss://other-origin.invalid/v5/private")
