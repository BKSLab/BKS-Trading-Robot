"""PrivateStreamWorker tests against a local fake Bybit WS server (T2.3).

Покрытие приёмки spec §5.2–5.3: сквозная аутентификация (подпись считается
в тесте от тех же аргументов, что ушли на провод), подписки categorised-
режима (`order.spot`/`execution.spot`/`wallet`, ADR-0002 §3), reconnect
с повторной аутентификацией и переподпиской, вызов REST-сверки (on_resync)
после каждого подключения, отказ auth → reconnect, watchdog на молчащий
сервер, backpressure-метрика при полной очереди.
"""

import asyncio
import hashlib
import hmac
import json
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from unittest.mock import AsyncMock

import pytest
from src.domain.market.models import ConnectionState
from src.infrastructure.bybit.auth import BybitRequestSigner
from src.infrastructure.bybit.errors import AuthError
from src.infrastructure.bybit.ws_private import (
    PRIVATE_TOPICS,
    PrivateStreamMessage,
    PrivateStreamWorker,
    event_dedup_key,
)
from websockets.asyncio.server import Server, ServerConnection, serve

Handler = Callable[[ServerConnection], Awaitable[None]]


async def test_auth_rejection_drops_untrusted_echoed_credentials() -> None:
    connection = AsyncMock()
    connection.recv.return_value = json.dumps(
        {"op": "auth", "success": False, "ret_msg": "signed-secret-canary:test-api-key"}
    )
    worker = _worker("ws://127.0.0.1:1")
    with pytest.raises(AuthError) as caught:
        await worker._authenticate(connection)
    assert "signed-secret-canary" not in str(caught.value)
    assert "test-api-key" not in str(caught.value)


NOW = datetime(2026, 11, 1, 12, 0, 0, tzinfo=UTC)
API_KEY = "test-api-key"
API_SECRET = "test-api-secret"

EXECUTION_MESSAGE = {
    "topic": "execution.spot",
    "ts": 1760606400123,
    "data": [
        {
            "symbol": "BTCUSDT",
            "orderId": "oid-1",
            "orderLinkId": "link-1",
            "side": "Buy",
            "execId": "exec-1",
            "execPrice": "50000",
            "execQty": "0.001",
            "execFee": "0.05",
            "feeCurrency": "USDT",
            "execTime": "1760606400000",
            "isMaker": False,
        }
    ],
}


class FakePrivateServer:
    """Records auth/subscribe; per-connection behavior after subscribe."""

    def __init__(
        self,
        on_subscribed: Callable[[ServerConnection], Awaitable[None]] | None = None,
        *,
        auth_success: bool = True,
    ):
        self.connections = 0
        self.auth_args: list[list[str]] = []
        self.subscribed_args: list[list[str]] = []
        self._on_subscribed = on_subscribed
        self._auth_success = auth_success

    async def handler(self, ws: ServerConnection) -> None:
        self.connections += 1
        try:
            async for raw in ws:
                message = json.loads(raw)
                op = message.get("op")
                if op == "auth":
                    self.auth_args.append(message["args"])
                    if self._auth_success:
                        await ws.send(json.dumps({"op": "auth", "success": True, "ret_msg": ""}))
                    else:
                        await ws.send(
                            json.dumps({"op": "auth", "success": False, "ret_msg": "invalid sign"})
                        )
                elif op == "subscribe":
                    self.subscribed_args.append(message["args"])
                    await ws.send(json.dumps({"op": "subscribe", "success": True, "conn_id": "x"}))
                    if self._on_subscribed is not None:
                        await self._on_subscribed(ws)
                elif op == "ping":
                    await ws.send(json.dumps({"op": "pong"}))
        except Exception:  # fake server: client drops are expected
            return


async def _start_server(fake: FakePrivateServer) -> tuple[Server, str]:
    server = await serve(fake.handler, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]  # type: ignore[index]
    return server, f"ws://127.0.0.1:{port}"


def _worker(url: str, **overrides: object) -> PrivateStreamWorker:
    options: dict[str, object] = {
        "queue_maxsize": 100,
        "ping_interval_seconds": 30.0,
        "watchdog_timeout_seconds": 5.0,
        "backoff_initial_seconds": 0.05,
        "backoff_max_seconds": 0.2,
        "auth_timeout_seconds": 2.0,
    }
    options.update(overrides)
    signer = BybitRequestSigner(API_KEY, API_SECRET, utc_now=lambda: NOW)
    return PrivateStreamWorker(url, signer, **options)  # type: ignore[arg-type]


async def _wait_until(predicate: Callable[[], bool], timeout: float = 5.0) -> None:
    async def poll() -> None:
        while not predicate():
            await asyncio.sleep(0.01)

    await asyncio.wait_for(poll(), timeout)


async def test_authenticates_then_subscribes_to_categorised_topics() -> None:
    async def on_subscribed(ws: ServerConnection) -> None:
        await ws.send(json.dumps(EXECUTION_MESSAGE))

    fake = FakePrivateServer(on_subscribed)
    server, url = await _start_server(fake)
    worker = _worker(url)
    task = asyncio.create_task(worker.run())
    try:
        message = await asyncio.wait_for(worker.events.get(), timeout=5)

        assert len(fake.auth_args) == 1
        key, expires, sign = fake.auth_args[0]
        assert key == API_KEY
        # Подпись соответствует ТОЧНОЙ строке "GET/realtime{expires}" (ADR-0002 §3).
        expected = hmac.new(
            API_SECRET.encode(), f"GET/realtime{expires}".encode(), hashlib.sha256
        ).hexdigest()
        assert sign == expected
        assert fake.subscribed_args == [list(PRIVATE_TOPICS)]
        assert worker.status.state == ConnectionState.CONNECTED
        assert isinstance(message, PrivateStreamMessage)
        assert message.topic == "execution"
        assert message.data[0]["execId"] == "exec-1"
        assert message.exchange_time is not None
    finally:
        await worker.stop()
        await asyncio.wait_for(task, timeout=5)
        server.close()


async def test_resync_must_complete_before_health_becomes_connected() -> None:
    started = asyncio.Event()
    release = asyncio.Event()

    async def resync() -> None:
        started.set()
        await release.wait()

    fake = FakePrivateServer()
    server, url = await _start_server(fake)
    worker = _worker(url, on_resync=resync)
    task = asyncio.create_task(worker.run())
    try:
        await asyncio.wait_for(started.wait(), timeout=5)
        assert worker.status.state == ConnectionState.DEGRADED
        release.set()
        await _wait_until(lambda: worker.status.state == ConnectionState.CONNECTED)
    finally:
        release.set()
        await worker.stop()
        await asyncio.wait_for(task, timeout=5)
        server.close()


async def test_failed_resync_keeps_health_degraded_while_receiving_events() -> None:
    async def failed_resync() -> None:
        raise RuntimeError("history unavailable")

    async def send_execution(ws: ServerConnection) -> None:
        await ws.send(json.dumps(EXECUTION_MESSAGE))

    fake = FakePrivateServer(send_execution)
    server, url = await _start_server(fake)
    worker = _worker(url, on_resync=failed_resync)
    task = asyncio.create_task(worker.run())
    try:
        await asyncio.wait_for(worker.events.get(), timeout=5)
        assert worker.status.last_message_at is not None
        assert worker.status.state == ConnectionState.DEGRADED
        assert worker.metrics.resync_failures == 1
    finally:
        await worker.stop()
        await asyncio.wait_for(task, timeout=5)
        server.close()


async def test_new_connection_does_not_reuse_previous_heartbeat_before_auth() -> None:
    auth_seen = asyncio.Event()
    release = asyncio.Event()

    async def handler(ws: ServerConnection) -> None:
        await ws.recv()
        auth_seen.set()
        await release.wait()

    server = await serve(handler, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    worker = _worker(f"ws://127.0.0.1:{port}")
    worker.status.last_message_at = NOW
    task = asyncio.create_task(worker.run())
    try:
        await asyncio.wait_for(auth_seen.wait(), timeout=5)
        assert worker.status.state == ConnectionState.DEGRADED
        assert worker.status.last_message_at is None
    finally:
        release.set()
        await worker.stop()
        await asyncio.wait_for(task, timeout=5)
        server.close()


async def test_negative_subscription_ack_never_reports_connected() -> None:
    async def handler(ws: ServerConnection) -> None:
        await ws.recv()
        await ws.send(json.dumps({"op": "auth", "success": True}))
        await ws.recv()
        await ws.send(json.dumps({"op": "subscribe", "success": False}))
        await ws.wait_closed()

    server = await serve(handler, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    worker = _worker(f"ws://127.0.0.1:{port}")
    task = asyncio.create_task(worker.run())
    try:
        await _wait_until(lambda: worker.metrics.reconnects >= 1)
        assert worker.status.state != ConnectionState.CONNECTED
        assert worker.status.last_message_at is None
    finally:
        await worker.stop()
        await asyncio.wait_for(task, timeout=5)
        server.close()


async def test_reconnect_reauthenticates_resubscribes_and_resyncs() -> None:
    resync_calls = 0

    async def resync() -> None:
        nonlocal resync_calls
        resync_calls += 1

    async def drop_after_subscribe(ws: ServerConnection) -> None:
        await ws.close()

    fake = FakePrivateServer(drop_after_subscribe)
    server, url = await _start_server(fake)
    worker = _worker(url, on_resync=resync)
    task = asyncio.create_task(worker.run())
    try:
        # auth и subscribe фиксируются сервером в разных сообщениях: ждём оба.
        await _wait_until(
            lambda: len(fake.auth_args) >= 2
            and len(fake.subscribed_args) >= 2
            and worker.metrics.reconnects >= 1
        )

        assert resync_calls >= 1  # сверка после каждого успешного subscribe
    finally:
        await worker.stop()
        await asyncio.wait_for(task, timeout=5)
        server.close()


async def test_auth_rejection_triggers_reconnect_with_fresh_token() -> None:
    fake = FakePrivateServer(auth_success=False)
    server, url = await _start_server(fake)
    # Системные часы: каждая попытка auth — новый expires (токен переподписывается).
    signer = BybitRequestSigner(API_KEY, API_SECRET)
    worker = PrivateStreamWorker(
        url,
        signer,
        queue_maxsize=100,
        ping_interval_seconds=30.0,
        watchdog_timeout_seconds=5.0,
        backoff_initial_seconds=0.05,
        backoff_max_seconds=0.2,
        auth_timeout_seconds=2.0,
    )
    task = asyncio.create_task(worker.run())
    try:
        await _wait_until(lambda: worker.metrics.auth_failures >= 1)
        await _wait_until(lambda: len(fake.auth_args) >= 2)

        assert worker.metrics.reconnects >= 1
        # Каждая попытка — свой короткоживущий токен, а не повтор просроченного.
        assert fake.auth_args[0][1] != fake.auth_args[1][1]
    finally:
        await worker.stop()
        await asyncio.wait_for(task, timeout=5)
        server.close()


async def test_watchdog_reconnects_when_server_is_silent() -> None:
    fake = FakePrivateServer()  # auth ok, subscribe ok, no data
    server, url = await _start_server(fake)
    worker = _worker(url, watchdog_timeout_seconds=0.2)
    task = asyncio.create_task(worker.run())
    try:
        await _wait_until(lambda: worker.metrics.reconnects >= 1)
        assert worker.status.state in (
            ConnectionState.CONNECTED,
            ConnectionState.DISCONNECTED,
            ConnectionState.DEGRADED,
        )
    finally:
        await worker.stop()
        await asyncio.wait_for(task, timeout=5)
        server.close()


async def test_full_queue_backpressures_and_counts_never_drops() -> None:
    async def flood(ws: ServerConnection) -> None:
        for _ in range(3):
            await ws.send(json.dumps(EXECUTION_MESSAGE))

    fake = FakePrivateServer(flood)
    server, url = await _start_server(fake)
    worker = _worker(url, queue_maxsize=1)
    task = asyncio.create_task(worker.run())
    try:
        await _wait_until(lambda: worker.metrics.queue_full_waits >= 1)

        # Backpressure: consumer не читает — приём остановлен на put, события
        # не отброшены (в отличие от публичного потока: fill'и не терять молча).
        assert worker.metrics.events_emitted == 1
        assert worker.events.qsize() == 1
    finally:
        await worker.stop()
        await asyncio.wait_for(task, timeout=5)
        server.close()


async def test_malformed_messages_count_parse_errors() -> None:
    worker = _worker("ws://unused")

    await worker._handle_message("not json")
    await worker._handle_message(json.dumps(["not", "a", "dict"]))
    await worker._handle_message(json.dumps({"no": "topic"}))
    await worker._handle_message(json.dumps({"topic": "unknown.thing", "data": []}))
    await worker._handle_message(json.dumps({"topic": "execution.spot", "data": {"bad": 1}}))

    assert worker.metrics.parse_errors == 5
    assert worker.events.empty()


def test_event_dedup_keys() -> None:
    exec_item = {"execId": "exec-9"}
    assert event_dedup_key("execution", exec_item, None) == "execution:exec-9"
    assert event_dedup_key("execution", {}, None) is None

    order_item = {"orderId": "oid-1", "updatedTime": "1760606400123"}
    assert event_dedup_key("order", order_item, None) == "order:oid-1:1760606400123"
    # Повтор order-события той же версии — тот же ключ; новая версия — новый ключ.
    assert event_dedup_key("order", {"orderId": "oid-1"}, None) is None
    new_version = {"orderId": "oid-1", "updatedTime": "1760606400999"}
    assert event_dedup_key("order", new_version, None) != event_dedup_key("order", order_item, None)

    wallet_item = {"accountType": "UNIFIED", "coin": [{"coin": "BTC", "free": "0.5"}]}
    key_a = event_dedup_key("wallet", wallet_item, NOW)
    key_b = event_dedup_key("wallet", wallet_item, NOW)
    key_c = event_dedup_key("wallet", wallet_item, datetime(2026, 11, 1, 12, 0, 1, tzinfo=UTC))
    assert key_a is not None and key_a == key_b  # детерминирован
    assert key_a != key_c  # другое время биржи — другое событие

    assert event_dedup_key("unknown", {}, None) is None
