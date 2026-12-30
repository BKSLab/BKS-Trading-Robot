"""PublicStreamWorker tests against a local fake Bybit WS server.

Fault coverage (T1.3 acceptance): forced disconnect with automatic
reconnect + re-subscription, watchdog on a silent server, and bounded-queue
overflow that is counted, never silent.
"""

import asyncio
import json
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from src.domain.events import EventChannel
from src.domain.market.models import (
    ConnectionState,
    OrderBookUpdate,
    PublicTrade,
    Ticker,
)
from src.infrastructure.bybit.ws_public import PublicStreamWorker, build_public_topics
from src.services.market_state import MarketStateCache
from websockets.asyncio.server import Server, ServerConnection, serve

Handler = Callable[[ServerConnection], Awaitable[None]]

TICKER_MESSAGE = {
    "topic": "tickers.BTCUSDT",
    "type": "snapshot",
    "ts": 1760606400123,
    "data": {
        "symbol": "BTCUSDT",
        "lastPrice": "65000.10",
        "bid1Price": "65000.00",
        "ask1Price": "65000.20",
        "highPrice24h": "66000",
        "lowPrice24h": "64000",
        "volume24h": "100",
        "turnover24h": "6500000",
        "price24hPcnt": "0.01",
    },
}


class FakeServer:
    """Records subscriptions; per-connection behavior is injected."""

    def __init__(self, on_subscribed: Callable[[ServerConnection], Awaitable[None]] | None = None):
        self.connections = 0
        self.subscribed_args: list[list[str]] = []
        self._on_subscribed = on_subscribed

    async def handler(self, ws: ServerConnection) -> None:
        self.connections += 1
        try:
            async for raw in ws:
                message = json.loads(raw)
                if message.get("op") == "subscribe":
                    self.subscribed_args.append(message["args"])
                    await ws.send(json.dumps({"op": "subscribe", "success": True, "conn_id": "x"}))
                    if self._on_subscribed is not None:
                        await self._on_subscribed(ws)
                elif message.get("op") == "ping":
                    await ws.send(json.dumps({"op": "pong"}))
        except Exception:  # fake server: client drops are expected
            return


async def _start_server(fake: FakeServer) -> tuple[Server, str]:
    server = await serve(fake.handler, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]  # type: ignore[index]
    return server, f"ws://127.0.0.1:{port}"


def _worker(url: str, **overrides: object) -> PublicStreamWorker:
    options: dict[str, object] = {
        "queue_maxsize": 100,
        "ping_interval_seconds": 30.0,
        "watchdog_timeout_seconds": 5.0,
        "backoff_initial_seconds": 0.05,
        "backoff_max_seconds": 0.2,
    }
    options.update(overrides)
    return PublicStreamWorker(url, ("BTCUSDT",), **options)  # type: ignore[arg-type]


async def _wait_until(predicate: Callable[[], bool], timeout: float = 5.0) -> None:
    async def poll() -> None:
        while not predicate():
            await asyncio.sleep(0.01)

    await asyncio.wait_for(poll(), timeout)


def test_build_public_topics() -> None:
    topics = build_public_topics(("BTCUSDT", "ETHUSDT"))

    assert topics == [
        "tickers.BTCUSDT",
        "publicTrade.BTCUSDT",
        "orderbook.50.BTCUSDT",
        "kline.1.BTCUSDT",
        "tickers.ETHUSDT",
        "publicTrade.ETHUSDT",
        "orderbook.50.ETHUSDT",
        "kline.1.ETHUSDT",
    ]


async def test_six_spot_pairs_use_bounded_subscribe_frames() -> None:
    pairs = ("BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "ADAUSDT", "LINKUSDT")
    fake = FakeServer()
    server, url = await _start_server(fake)
    worker = PublicStreamWorker(url, pairs)
    task = asyncio.create_task(worker.run())
    try:
        await _wait_until(lambda: len(fake.subscribed_args) == 3)
        assert [len(frame) for frame in fake.subscribed_args] == [10, 10, 4]
        topics = [topic for frame in fake.subscribed_args for topic in frame]
        assert topics == build_public_topics(pairs)
    finally:
        await worker.stop()
        await asyncio.wait_for(task, timeout=5)
        server.close()
        await server.wait_closed()


async def test_worker_subscribes_and_emits_ticker_event() -> None:
    async def on_subscribed(ws: ServerConnection) -> None:
        await ws.send(json.dumps(TICKER_MESSAGE))

    fake = FakeServer(on_subscribed)
    server, url = await _start_server(fake)
    worker = _worker(url)
    task = asyncio.create_task(worker.run())
    try:
        event = await asyncio.wait_for(worker.events.get(), timeout=5)

        assert fake.subscribed_args == [build_public_topics(("BTCUSDT",))]
        assert worker.status.state == ConnectionState.CONNECTED
        assert event.type == EventChannel.MARKET_TICKER
        payload = event.payload
        assert isinstance(payload, Ticker)
        assert payload.last_price == Decimal("65000.10")
        assert event.exchange_timestamp is not None
        assert event.event_id
    finally:
        await worker.stop()
        await asyncio.wait_for(task, timeout=5)
        server.close()


async def test_worker_routes_trades_orderbook_and_klines() -> None:
    worker = _worker("ws://unused")

    worker._handle_message(
        json.dumps(
            {
                "topic": "publicTrade.BTCUSDT",
                "type": "snapshot",
                "ts": 1760606400123,
                "data": [{"i": "1001", "T": 1760606400000, "p": "65000.1", "v": "0.5", "S": "Buy"}],
            }
        )
    )
    worker._handle_message(
        json.dumps(
            {
                "topic": "orderbook.50.BTCUSDT",
                "type": "delta",
                "ts": 1760606400456,
                "data": {
                    "s": "BTCUSDT",
                    "b": [["65000.10", "0"]],
                    "a": [["65000.20", "1.5"]],
                    "u": 777,
                    "seq": 555,
                    "cts": 1760606400400,
                },
            }
        )
    )
    worker._handle_message(
        json.dumps(
            {
                "topic": "kline.1.BTCUSDT",
                "type": "snapshot",
                "ts": 1760606400789,
                "data": [
                    {
                        "start": 1760606400000,
                        "end": 1760606459999,
                        "interval": "1",
                        "open": "65000",
                        "high": "65010",
                        "low": "64990",
                        "close": "65005",
                        "volume": "1.5",
                        "turnover": "97500",
                        "confirm": False,
                        "timestamp": 1760606400789,
                    }
                ],
            }
        )
    )

    trade_event = worker.events.get_nowait()
    assert trade_event.type == EventChannel.MARKET_TRADE
    assert isinstance(trade_event.payload, PublicTrade)
    assert trade_event.payload.trade_id == "1001"

    book_event = worker.events.get_nowait()
    assert book_event.type == EventChannel.MARKET_ORDERBOOK
    assert isinstance(book_event.payload, OrderBookUpdate)
    assert book_event.payload.is_snapshot is False
    assert book_event.payload.bids[0].qty == 0  # size 0 = level deletion
    assert book_event.sequence == 777
    assert book_event.exchange_timestamp is not None

    kline_event = worker.events.get_nowait()
    assert kline_event.type == EventChannel.MARKET_KLINE
    assert kline_event.payload.interval == "1"
    assert kline_event.payload.is_closed is False


async def test_worker_reconnects_and_resubscribes_after_server_drop() -> None:
    async def close_after_subscribe(ws: ServerConnection) -> None:
        await ws.close()

    fake = FakeServer(close_after_subscribe)
    server, url = await _start_server(fake)
    worker = _worker(url)
    task = asyncio.create_task(worker.run())
    try:
        await _wait_until(lambda: len(fake.subscribed_args) >= 2)

        assert fake.connections >= 2
        assert worker.metrics.reconnects >= 1
    finally:
        await worker.stop()
        await asyncio.wait_for(task, timeout=5)
        server.close()


async def test_watchdog_reconnects_when_server_is_silent() -> None:
    fake = FakeServer()  # accepts and acks, but never sends data
    server, url = await _start_server(fake)
    worker = _worker(url, watchdog_timeout_seconds=0.2)
    task = asyncio.create_task(worker.run())
    try:
        await _wait_until(lambda: worker.metrics.reconnects >= 1)
        assert worker.status.state in (
            ConnectionState.CONNECTED,  # already reconnected
            ConnectionState.DISCONNECTED,  # backing off
        )
    finally:
        await worker.stop()
        await asyncio.wait_for(task, timeout=5)
        server.close()


async def test_queue_overflow_is_counted_never_silent() -> None:
    async def flood(ws: ServerConnection) -> None:
        for _ in range(5):
            await ws.send(json.dumps(TICKER_MESSAGE))

    fake = FakeServer(flood)
    server, url = await _start_server(fake)
    worker = _worker(url, queue_maxsize=1)
    task = asyncio.create_task(worker.run())
    try:
        await _wait_until(lambda: worker.metrics.events_emitted >= 5)

        assert worker.metrics.queue_overflows >= 1
        assert worker.events.qsize() == 1
    finally:
        await worker.stop()
        await asyncio.wait_for(task, timeout=5)
        server.close()


def test_engine_clock_survives_snapshot_and_delta_without_reusing_missing_cts() -> None:
    received = datetime.fromtimestamp(1760606401, tz=UTC)
    worker = _worker("ws://unused", utc_now=lambda: received)
    cache = MarketStateCache(["BTCUSDT"])
    for update_id, engine_ms in enumerate((400, 420, None), start=100):
        data = {
            "s": "BTCUSDT",
            "b": [["65000.10", "1.5"]],
            "a": [["65000.20", "1.0"]],
            "u": update_id,
            "seq": update_id + 100,
        }
        message = {
            "topic": "orderbook.50.BTCUSDT",
            "type": "snapshot" if update_id == 100 else "delta",
            "ts": 1760606400456,
            "data": data,
        }
        if engine_ms is not None:
            message["cts"] = 1760606400000 + engine_ms
        worker._handle_message(json.dumps(message))
        event = worker.events.get_nowait()
        assert event.exchange_timestamp == received - timedelta(milliseconds=544)
        cache.apply_event(event)
        book = cache.book_snapshot("BTCUSDT")
        expected = (
            received - timedelta(milliseconds=1000 - engine_ms) if engine_ms is not None else None
        )
        assert book.exchange_time == expected
        assert book.received_at == received
        assert book.update_id == update_id


async def test_malformed_messages_count_parse_errors() -> None:
    worker = _worker("ws://unused")

    worker._handle_message("not json")
    worker._handle_message(json.dumps(["not", "a", "dict"]))
    worker._handle_message(json.dumps({"no": "topic"}))

    assert worker.metrics.parse_errors == 3
    assert worker.events.empty()


async def test_orderbook_and_kline_topics_resolve_symbol_skipping_params() -> None:
    """T1.9-регрессия: `orderbook.50.X`/`kline.1.X` давали символ «50.X»/«1.X»,
    и стакан молча не находился в кэше состояния."""
    worker = _worker("ws://unused")

    worker._handle_message(
        json.dumps(
            {
                "topic": "orderbook.50.BTCUSDT",
                "type": "snapshot",
                "ts": 1760606400456,
                "data": {
                    "s": "BTCUSDT",
                    "b": [["65000.10", "1.5"]],
                    "a": [["65000.20", "1.0"]],
                    "u": 1,
                    "seq": 500,
                },
            }
        )
    )
    worker._handle_message(
        json.dumps(
            {
                "topic": "kline.1.BTCUSDT",
                "type": "snapshot",
                "ts": 1760606400789,
                "data": [
                    {
                        "start": 1760606400000,
                        "end": 1760606459999,
                        "interval": "1",
                        "open": "65000",
                        "high": "65010",
                        "low": "64990",
                        "close": "65005",
                        "volume": "1.5",
                        "turnover": "97500",
                        "confirm": False,
                        "timestamp": 1760606400789,
                    }
                ],
            }
        )
    )

    book_event = worker.events.get_nowait()
    assert book_event.type == EventChannel.MARKET_ORDERBOOK
    assert isinstance(book_event.payload, OrderBookUpdate)
    assert book_event.payload.symbol == "BTCUSDT"

    kline_event = worker.events.get_nowait()
    assert kline_event.type == EventChannel.MARKET_KLINE
    assert kline_event.payload.symbol == "BTCUSDT"
