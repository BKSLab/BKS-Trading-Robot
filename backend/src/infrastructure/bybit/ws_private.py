"""Bybit V5 private WebSocket stream worker (spec §5.2–5.3, ADR-0002 §3).

One long-lived authenticated connection subscribes to the categorised
private topics `order.spot`, `execution.spot` and `wallet` (смешивать их с
All-In-One-топиками в одном subscribe нельзя — ADR-0002 §3). Authentication
follows `{"op": "auth", "args": [api_key, expires, sign]}` with
`sign = HMAC-SHA256("GET/realtime" + expires)` (T2.1) and is re-done on
every reconnect; the auth token is short-lived on purpose.

Reliability mirrors the public worker (T1.3): app-level ping ~20 s, watchdog
on `last_message_at`, reconnect with exponential backoff + jitter and full
re-subscription. Два отличия от публичного потока, требования спеки §5.3:

- события `order`/`execution` никогда не отбрасываются: bounded-очередь
  работает на backpressure (`await put`), а не на drop-oldest — при залёгшем
  consumer'е срабатывает watchdog, соединение переподключается, а пропущенное
  восстанавливается REST-сверкой через `on_resync`;
- после каждого успешного subscribe (включая первое подключение) вызывается
  `on_resync` — REST-сверка open orders / executions / balances.

Incoming messages keep their raw payload: they cross the boundary as
`PrivateStreamMessage` envelopes into a bounded queue; mapping to domain
models and the durable journal happen in the worker process
(`src/workers/private_stream_worker.py`).
"""

import asyncio
import hashlib
import json
import logging
import random
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed

from src.core.clock import UtcNow, system_utc_now
from src.domain.market.models import ConnectionState, ConnectionStatus
from src.infrastructure.bybit.auth import BybitRequestSigner
from src.infrastructure.bybit.errors import AuthError
from src.infrastructure.bybit.mappers import ms_to_utc

logger = logging.getLogger(__name__)

_COMPONENT = "bybit.ws.private"
# Categorised-режим приватных подписок (ADR-0002 §3): `wallet` — без суффикса.
PRIVATE_TOPICS: tuple[str, ...] = ("order.spot", "execution.spot", "wallet")
_KNOWN_TOPICS = frozenset({"order", "execution", "wallet"})

ResyncCallback = Callable[[], Awaitable[None]]


@dataclass
class PrivateStreamMetrics:
    """In-process counters; Prometheus export comes with the metrics layer."""

    messages_received: int = 0
    events_emitted: int = 0
    queue_full_waits: int = 0
    reconnects: int = 0
    auth_failures: int = 0
    resync_failures: int = 0
    parse_errors: int = 0


@dataclass(frozen=True)
class PrivateStreamMessage:
    """Сырое событие приватного потока, принятое с провода (не mapped).

    `topic` — нормализованный тип (`order`/`execution`/`wallet`, без
    `.spot`-суффикса); `data` — список элементов события как в payload Bybit.
    """

    topic: str
    data: list[dict[str, Any]]
    received_at: datetime
    exchange_time: datetime | None


def event_dedup_key(
    topic: str, item: Mapping[str, Any], exchange_time: datetime | None
) -> str | None:
    """Уникальный ключ события для durable-журнала; None если payload без ключа.

    fill — `execId` (спека §5.2), order — orderId + updatedTime как версия
    (у order-событий Bybit нет seq; updatedTime меняется с каждым статусом).
    У wallet-событий биржевого id нет: ключ — время биржи + SHA-256 канонического
    JSON payload (кошелёк обрабатывается редко и без записи в торговый журнал).
    """
    if topic == "execution":
        exec_id = item.get("execId")
        return f"execution:{exec_id}" if exec_id else None
    if topic == "order":
        order_id = item.get("orderId")
        updated = item.get("updatedTime")
        if order_id and updated:
            return f"order:{order_id}:{updated}"
        return None
    if topic == "wallet":
        canonical = json.dumps(item, sort_keys=True, separators=(",", ":"))
        digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:32]
        ts_part = str(int(exchange_time.timestamp() * 1000)) if exchange_time else "0"
        return f"wallet:{ts_part}:{digest}"
    return None


class PrivateStreamWorker:
    """Maintains the private WS connection and feeds a bounded raw-event queue."""

    def __init__(
        self,
        url: str,
        signer: BybitRequestSigner,
        *,
        queue_maxsize: int = 10_000,
        ping_interval_seconds: float = 20.0,
        watchdog_timeout_seconds: float = 60.0,
        backoff_initial_seconds: float = 1.0,
        backoff_max_seconds: float = 60.0,
        auth_timeout_seconds: float = 5.0,
        on_resync: ResyncCallback | None = None,
        utc_now: UtcNow = system_utc_now,
        connect_factory: Callable[..., Any] | None = None,
    ) -> None:
        self._url = url
        self._signer = signer
        self._ping_interval = ping_interval_seconds
        self._watchdog_timeout = watchdog_timeout_seconds
        self._backoff_initial = backoff_initial_seconds
        self._backoff_max = backoff_max_seconds
        self._auth_timeout = auth_timeout_seconds
        self._on_resync = on_resync
        self._utc_now = utc_now
        self._connect_factory = connect_factory
        self._queue: asyncio.Queue[PrivateStreamMessage] = asyncio.Queue(maxsize=queue_maxsize)
        self.metrics = PrivateStreamMetrics()
        self.status = ConnectionStatus(component=_COMPONENT, state=ConnectionState.DISCONNECTED)
        self._stopping = False
        self._connection: ClientConnection | None = None
        self.connection_generation = 0

    @property
    def events(self) -> "asyncio.Queue[PrivateStreamMessage]":
        """Consumer side of the bounded raw-event queue."""
        return self._queue

    async def stop(self) -> None:
        """Signal the run loop to stop and close the active connection."""
        self._stopping = True
        if self._connection is not None:
            await self._connection.close()

    async def run(self) -> None:
        """Reconnect loop: connect, authenticate, subscribe, resync, stream."""
        backoff = self._backoff_initial
        while not self._stopping:
            try:
                connector = self._connect_factory or connect
                async with connector(self._url, ping_interval=None) as connection:
                    self._connection = connection
                    self.connection_generation += 1
                    # Предыдущий heartbeat не относится к новому соединению.
                    self.status = self.status.model_copy(
                        update={"state": ConnectionState.DEGRADED, "last_message_at": None}
                    )
                    backoff = self._backoff_initial
                    await self._authenticate(connection)
                    await self._subscribe(connection)
                    resynced = await self._resync()
                    self._set_state(
                        ConnectionState.CONNECTED if resynced else ConnectionState.DEGRADED
                    )
                    await self._session(connection)
            except asyncio.CancelledError:
                raise
            except AuthError:
                # Отказ авторизации (просрочен/неверный ключ): соединение
                # всё равно переподключается — токен переподписывается заново.
                self.metrics.auth_failures += 1
                logger.warning("🔐 Private WS auth rejected; reconnecting")
            except (ConnectionClosed, OSError, TimeoutError) as error:
                logger.warning("🔌 Private WS dropped (%s); reconnecting", type(error).__name__)
            except Exception:
                logger.exception("❌ Unexpected private WS failure; reconnecting")
            finally:
                self._connection = None
            if self._stopping:
                break
            self._set_state(ConnectionState.DISCONNECTED)
            self.metrics.reconnects += 1
            delay = min(backoff * random.uniform(0.5, 1.5), self._backoff_max)
            logger.info("⏳ Private WS reconnect in %.1fs", delay)
            await asyncio.sleep(delay)
            backoff = min(backoff * 2, self._backoff_max)
        self._set_state(ConnectionState.DISCONNECTED)

    async def _authenticate(self, connection: ClientConnection) -> None:
        """Отправить op auth и дождаться подтверждения до подписки."""
        await self._signer.synchronize()
        api_key, expires, sign = self._signer.ws_auth_args()
        await connection.send(json.dumps({"op": "auth", "args": [api_key, expires, sign]}))
        while True:
            raw = await asyncio.wait_for(connection.recv(), timeout=self._auth_timeout)
            message = json.loads(raw)
            if not isinstance(message, dict) or message.get("op") != "auth":
                continue  # служебные сообщения до подтверждения auth игнорируются
            if message.get("success"):
                logger.info("🔐 Private WS authenticated")
                return
            raise AuthError("Private WS authentication rejected.")

    async def _subscribe(self, connection: ClientConnection) -> None:
        await connection.send(json.dumps({"op": "subscribe", "args": list(PRIVATE_TOPICS)}))
        async with asyncio.timeout(self._auth_timeout):
            while True:
                raw = await connection.recv()
                message = json.loads(raw)
                if not isinstance(message, dict) or message.get("op") != "subscribe":
                    await self._handle_message(raw)
                    continue
                if not message.get("success"):
                    raise ConnectionError("Private WS subscription rejected.")
                self.status.last_message_at = self._utc_now()
                logger.info("📡 Private WS subscribed to %d topics", len(PRIVATE_TOPICS))
                return

    async def _resync(self) -> bool:
        """REST-сверка после (пере)подключения; ошибка сверки не рвёт поток."""
        if self._on_resync is None:
            return True
        try:
            await self._on_resync()
            return True
        except Exception:
            self.metrics.resync_failures += 1
            logger.exception(
                "❌ Private WS resync failed; stream continues, will retry on next reconnect"
            )
            return False

    async def _session(self, connection: ClientConnection) -> None:
        ping_task = asyncio.create_task(self._ping_loop(connection))
        try:
            while not self._stopping:
                try:
                    raw = await asyncio.wait_for(connection.recv(), timeout=self._watchdog_timeout)
                except TimeoutError as error:
                    raise TimeoutError(
                        f"watchdog: no message for {self._watchdog_timeout}s"
                    ) from error
                self.metrics.messages_received += 1
                self.status.last_message_at = self._utc_now()
                await self._handle_message(raw)
        finally:
            ping_task.cancel()

    async def _ping_loop(self, connection: ClientConnection) -> None:
        """App-level heartbeat; Bybit closes silent connections."""
        while True:
            await asyncio.sleep(self._ping_interval)
            await connection.send(json.dumps({"op": "ping"}))

    async def _handle_message(self, raw: str | bytes) -> None:
        try:
            message = json.loads(raw)
        except ValueError:
            self.metrics.parse_errors += 1
            logger.warning("⚠️ Private WS non-JSON message dropped")
            return
        if not isinstance(message, dict):
            self.metrics.parse_errors += 1
            return
        if "op" in message:
            self._handle_control(message)
            return
        topic = message.get("topic")
        kind = topic.partition(".")[0] if isinstance(topic, str) else ""
        if kind not in _KNOWN_TOPICS:
            self.metrics.parse_errors += 1
            return
        data = message.get("data")
        if not isinstance(data, list) or not all(isinstance(item, dict) for item in data):
            self.metrics.parse_errors += 1
            logger.warning("⚠️ Private WS %s message has no data list", kind)
            return
        exchange_ts = message.get("ts")
        envelope = PrivateStreamMessage(
            topic=kind,
            data=data,
            received_at=self._utc_now(),
            exchange_time=ms_to_utc(exchange_ts) if exchange_ts is not None else None,
        )
        try:
            self._queue.put_nowait(envelope)
        except asyncio.QueueFull:
            # Backpressure, а не drop: consumer залёг — ждём освобождения;
            # при затяжной блокировке сработает watchdog, будет reconnect +
            # REST-сверка (спека §5.3: execution/order не терять молча).
            self.metrics.queue_full_waits += 1
            logger.warning("⚠️ Private WS event queue full; backpressuring the stream")
            while not self._stopping:
                try:
                    self._queue.put_nowait(envelope)
                    break
                except asyncio.QueueFull:
                    await asyncio.sleep(0.01)
            else:
                # Остановка процесса во время backpressure: событие остаётся
                # на бирже, REST-сверка после следующего старта его поднимет.
                return
        self.metrics.events_emitted += 1

    def _handle_control(self, message: dict[str, Any]) -> None:
        op = message.get("op")
        if op == "subscribe" and not message.get("success"):
            logger.error("❌ Private WS subscription rejected.")

    def _set_state(self, state: ConnectionState) -> None:
        self.status = self.status.model_copy(update={"state": state})
