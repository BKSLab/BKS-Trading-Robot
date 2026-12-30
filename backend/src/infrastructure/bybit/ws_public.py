"""Bybit V5 public WebSocket stream worker (spec §5.1, §5.3).

One long-lived connection subscribes to `tickers`, `publicTrade`,
`orderbook.50` and `kline.1` for every tracked symbol. Incoming messages are
mapped to domain models at this boundary and emitted as PlatformEvent
envelopes into a bounded queue for downstream consumers (market state cache,
persister, broadcaster).

Reliability rules: app-level ping (Bybit expects one every ~20 s), a watchdog
on `last_message_at`, reconnect with exponential backoff + jitter and full
re-subscription after any drop. Queue overflow never loses events silently:
the oldest event is dropped, `metrics.queue_overflows` is incremented and a
warning is logged (order book integrity after a dropped delta is restored by
the snapshot/delta engine via gap detection, T1.4).
"""

import asyncio
import contextlib
import json
import logging
import random
from dataclasses import dataclass
from datetime import datetime
from itertools import batched
from typing import Any
from uuid import uuid4

from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed

from src.core.clock import UtcNow, system_utc_now
from src.domain.events import EventChannel, EventSource, PlatformEvent
from src.domain.market.models import (
    Candle,
    ConnectionState,
    ConnectionStatus,
    OrderBookUpdate,
    PublicTrade,
    Ticker,
)
from src.infrastructure.bybit.mappers import (
    map_order_book_update,
    map_ticker,
    map_ws_candle,
    map_ws_public_trade,
    ms_to_utc,
)

logger = logging.getLogger(__name__)

_COMPONENT = "bybit.ws.public"
_ORDERBOOK_DEPTH = 50
_KLINE_INTERVAL = "1"
_SPOT_SUBSCRIBE_LIMIT = 10


@dataclass
class StreamMetrics:
    """In-process counters; Prometheus export comes with the metrics layer."""

    messages_received: int = 0
    events_emitted: int = 0
    queue_overflows: int = 0
    reconnects: int = 0
    parse_errors: int = 0


def build_public_topics(symbols: tuple[str, ...]) -> list[str]:
    """Subscription topics for every tracked symbol (spec §5.1)."""
    topics: list[str] = []
    for symbol in symbols:
        topics += [
            f"tickers.{symbol}",
            f"publicTrade.{symbol}",
            f"orderbook.{_ORDERBOOK_DEPTH}.{symbol}",
            f"kline.{_KLINE_INTERVAL}.{symbol}",
        ]
    return topics


def _topic_symbol(kind: str, tail: str) -> str:
    """Символ из топика: у orderbook/kline между kind и символом — параметр.

    Bybit topics: `tickers.SYMBOL`, `publicTrade.SYMBOL`, `orderbook.50.SYMBOL`,
    `kline.1.SYMBOL`. Брать `tail` целиком для orderbook давало бы «50.SYMBOL»,
    и книга молча не находилась бы в кэше.
    """
    if kind in ("orderbook", "kline"):
        _, _, symbol = tail.partition(".")
        return symbol or tail
    return tail


class PublicStreamWorker:
    """Maintains the public WS connection and feeds a bounded event queue."""

    def __init__(
        self,
        url: str,
        symbols: tuple[str, ...],
        *,
        queue_maxsize: int = 10_000,
        ping_interval_seconds: float = 20.0,
        watchdog_timeout_seconds: float = 60.0,
        backoff_initial_seconds: float = 1.0,
        backoff_max_seconds: float = 60.0,
        utc_now: UtcNow = system_utc_now,
    ) -> None:
        self._url = url
        self._topics = build_public_topics(symbols)
        self._ping_interval = ping_interval_seconds
        self._watchdog_timeout = watchdog_timeout_seconds
        self._backoff_initial = backoff_initial_seconds
        self._backoff_max = backoff_max_seconds
        self._utc_now = utc_now
        self._queue: asyncio.Queue[PlatformEvent[Any]] = asyncio.Queue(maxsize=queue_maxsize)
        self.metrics = StreamMetrics()
        self.status = ConnectionStatus(component=_COMPONENT, state=ConnectionState.DISCONNECTED)
        self._stopping = False
        self._connection: ClientConnection | None = None

    @property
    def events(self) -> "asyncio.Queue[PlatformEvent[Any]]":
        """Consumer side of the bounded event queue."""
        return self._queue

    async def stop(self) -> None:
        """Signal the run loop to stop and close the active connection."""
        self._stopping = True
        if self._connection is not None:
            await self._connection.close()

    async def run(self) -> None:
        """Reconnect loop: connect, subscribe, stream; back off between drops."""
        backoff = self._backoff_initial
        while not self._stopping:
            try:
                async with connect(self._url, ping_interval=None) as connection:
                    self._connection = connection
                    self._set_state(ConnectionState.CONNECTED)
                    backoff = self._backoff_initial
                    await self._subscribe(connection)
                    await self._session(connection)
            except asyncio.CancelledError:
                raise
            except (ConnectionClosed, OSError, TimeoutError) as error:
                logger.warning("🔌 Public WS dropped (%s); reconnecting", error)
            except Exception:
                logger.exception("❌ Unexpected public WS failure; reconnecting")
            finally:
                self._connection = None
            if self._stopping:
                break
            self._set_state(ConnectionState.DISCONNECTED)
            self.metrics.reconnects += 1
            delay = min(backoff * random.uniform(0.5, 1.5), self._backoff_max)
            logger.info("⏳ Public WS reconnect in %.1fs", delay)
            await asyncio.sleep(delay)
            backoff = min(backoff * 2, self._backoff_max)
        self._set_state(ConnectionState.DISCONNECTED)

    async def _subscribe(self, connection: ClientConnection) -> None:
        for topics in batched(self._topics, _SPOT_SUBSCRIBE_LIMIT):
            await connection.send(json.dumps({"op": "subscribe", "args": topics}))
        logger.info("📡 Public WS requested %d topics", len(self._topics))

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
                self._handle_message(raw)
        finally:
            ping_task.cancel()

    async def _ping_loop(self, connection: ClientConnection) -> None:
        """App-level heartbeat; Bybit closes silent connections."""
        while True:
            await asyncio.sleep(self._ping_interval)
            await connection.send(json.dumps({"op": "ping"}))

    def _handle_message(self, raw: str | bytes) -> None:
        try:
            message = json.loads(raw)
        except ValueError:
            self.metrics.parse_errors += 1
            logger.warning("⚠️ Public WS non-JSON message dropped")
            return
        if not isinstance(message, dict):
            self.metrics.parse_errors += 1
            return
        if "op" in message:
            self._handle_control(message)
            return
        topic = message.get("topic")
        if not isinstance(topic, str):
            self.metrics.parse_errors += 1
            return
        received_at = self._utc_now()
        exchange_ts = message.get("ts")
        exchange_time = ms_to_utc(exchange_ts) if exchange_ts is not None else None
        kind, _, tail = topic.partition(".")
        symbol = _topic_symbol(kind, tail)
        try:
            self._route(kind, symbol, message, received_at, exchange_time)
        except Exception:
            self.metrics.parse_errors += 1
            logger.exception("⚠️ Public WS message on %s failed to map", topic)

    def _route(
        self,
        kind: str,
        symbol: str,
        message: dict[str, Any],
        received_at: datetime,
        exchange_time: datetime | None,
    ) -> None:
        data = message.get("data")
        if kind == "tickers" and isinstance(data, dict):
            ticker = map_ticker(data, observed_at=received_at)
            self._emit(EventChannel.MARKET_TICKER, ticker, exchange_time)
        elif kind == "publicTrade" and isinstance(data, list):
            for item in data:
                trade = map_ws_public_trade(symbol, item, observed_at=received_at)
                self._emit(EventChannel.MARKET_TRADE, trade, exchange_time)
        elif kind == "orderbook" and isinstance(data, dict):
            update = map_order_book_update(
                symbol,
                str(message.get("type", "")),
                data,
                received_at=received_at,
                engine_time_ms=message.get("cts"),
            )
            self._emit(
                EventChannel.MARKET_ORDERBOOK, update, exchange_time, sequence=update.update_id
            )
        elif kind == "kline" and isinstance(data, list):
            for item in data:
                candle = map_ws_candle(symbol, item)
                self._emit(EventChannel.MARKET_KLINE, candle, exchange_time)

    def _handle_control(self, message: dict[str, Any]) -> None:
        op = message.get("op")
        if op == "subscribe" and not message.get("success"):
            logger.error("❌ Public WS subscribe rejected: %s", message.get("ret_msg"))

    def _emit(
        self,
        channel: EventChannel,
        payload: Ticker | PublicTrade | OrderBookUpdate | Candle,
        exchange_time: datetime | None,
        *,
        sequence: int | None = None,
    ) -> None:
        event = PlatformEvent(
            type=channel,
            event_id=uuid4().hex,
            timestamp_utc=self._utc_now(),
            source=EventSource.BYBIT,
            payload=payload,
            sequence=sequence,
            exchange_timestamp=exchange_time,
        )
        if self._queue.full():
            with contextlib.suppress(asyncio.QueueEmpty):  # race guard
                self._queue.get_nowait()
            self.metrics.queue_overflows += 1
            logger.warning("⚠️ Public WS event queue full; dropped the oldest event")
        self._queue.put_nowait(event)
        self.metrics.events_emitted += 1

    def _set_state(self, state: ConnectionState) -> None:
        self.status = self.status.model_copy(update={"state": state})
