"""Fault-сценарии рыночного контура (T1.9, spec §12 M1) на mock-WS.

Связка PublicStreamWorker -> MarketStatePipeline -> MarketStateCache против
локального fake Bybit WS сервера (паттерн test_ws_public): обрыв соединения,
stale-маркировка, reconnect и восстановление снапшотом; рестарт worker'а
(свежий кэш) с восстановлением по `u=1`; дубли событий. Без live Bybit и БД.
"""

import asyncio
import json
from collections.abc import Awaitable, Callable
from datetime import timedelta
from decimal import Decimal
from typing import Any

from src.domain.events import EventChannel, PlatformEvent
from src.domain.market.models import (
    Candle,
    ConnectionState,
    PublicTrade,
)
from src.infrastructure.bybit.ws_public import PublicStreamWorker
from src.infrastructure.streaming.broadcaster import Broadcaster
from src.services.market_state import MarketStateCache
from src.services.stream_metrics import StreamMetricsTracker
from src.workers.market_state_pipeline import MarketStatePipeline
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


def _orderbook_message(update_id: int, *, snapshot: bool) -> dict:
    return {
        "topic": "orderbook.50.BTCUSDT",
        "type": "snapshot" if snapshot else "delta",
        "ts": 1760606400456,
        "data": {
            "s": "BTCUSDT",
            "b": [["65000.00", "1.5"], ["64999.00", "2.0"]],
            "a": [["65000.20", "1.0"], ["65001.00", "2.5"]],
            "u": update_id,
            "seq": 500 + update_id,
        },
    }


class FakeServer:
    """Per-connection behavior chosen by connection number."""

    def __init__(self, behave: Callable[[int, ServerConnection], Awaitable[None]]):
        self.connections = 0
        self._behave = behave

    async def handler(self, ws: ServerConnection) -> None:
        self.connections += 1
        number = self.connections
        try:
            async for raw in ws:
                message = json.loads(raw)
                if message.get("op") == "subscribe":
                    await ws.send(json.dumps({"op": "subscribe", "success": True, "conn_id": "x"}))
                    await self._behave(number, ws)
        except Exception:  # fake server: client drops are expected
            return


async def _start_server(fake: FakeServer) -> tuple[Server, str]:
    server = await serve(fake.handler, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]  # type: ignore[index]
    return server, f"ws://127.0.0.1:{port}"


def _worker(url: str, **overrides: Any) -> PublicStreamWorker:
    options: dict[str, Any] = {
        "queue_maxsize": 100,
        "ping_interval_seconds": 30.0,
        "watchdog_timeout_seconds": 5.0,
        "backoff_initial_seconds": 0.05,
        "backoff_max_seconds": 0.2,
    }
    options.update(overrides)
    return PublicStreamWorker(url, ("BTCUSDT",), **options)


def _pipeline(
    worker: PublicStreamWorker,
) -> tuple[MarketStatePipeline, MarketStateCache, Broadcaster, asyncio.Queue, StreamMetricsTracker]:
    cache = MarketStateCache(["BTCUSDT"])
    broadcaster = Broadcaster(quotes_throttle_per_second=1000.0)
    subscriber = broadcaster.subscribe("fault-test")
    tracker = StreamMetricsTracker(["BTCUSDT"], stale_after=timedelta(seconds=2))
    pipeline = MarketStatePipeline(
        worker.events,
        cache,
        broadcaster,
        status_provider=lambda: worker.status,
        status_interval_seconds=0.05,
        extra_sinks=(tracker.observe,),
    )
    return pipeline, cache, broadcaster, subscriber.queue, tracker


async def _wait_until(predicate: Callable[[], bool], timeout: float = 5.0) -> None:
    async def poll() -> None:
        while not predicate():
            await asyncio.sleep(0.01)

    await asyncio.wait_for(poll(), timeout)


async def _drain(queue: "asyncio.Queue[PlatformEvent[Any]]") -> list[PlatformEvent[Any]]:
    items = []
    while True:
        try:
            items.append(queue.get_nowait())
        except asyncio.QueueEmpty:
            return items


async def test_ws_drop_marks_state_stale_and_reconnect_heals() -> None:
    """M1-сценарий: обрыв public WS -> stale -> reconnect -> восстановление."""

    async def behave(number: int, ws: ServerConnection) -> None:
        if number == 1:
            await ws.send(json.dumps(TICKER_MESSAGE))
            await ws.send(json.dumps(_orderbook_message(1, snapshot=True)))
            await asyncio.sleep(0.1)  # дать pipeline всё применить
            await ws.close()  # обрыв соединения
        else:
            await ws.send(json.dumps(_orderbook_message(1, snapshot=True)))

    fake = FakeServer(behave)
    server, url = await _start_server(fake)
    # Длинный backoff: окно DISCONNECTED гарантированно переживает один
    # цикл сверки статуса pipeline (иначе разрыв может остаться невидимым).
    worker = _worker(url, backoff_initial_seconds=0.4, backoff_max_seconds=0.8)
    pipeline, cache, _, queue, tracker = _pipeline(worker)
    tasks = [
        asyncio.create_task(worker.run()),
        asyncio.create_task(pipeline.run()),
    ]
    try:
        # 1. Поток жив: тикер + снапшот подняли состояние.
        await _wait_until(lambda: not cache.is_stale("BTCUSDT"))
        await _wait_until(lambda: tracker.view().bybit_ws_connected == 1)
        assert tracker.view().market_orderbook_stale == {"BTCUSDT": 0}

        # 2. Обрыв: pipeline фиксирует DISCONNECTED и помечает книги stale.
        await _wait_until(
            lambda: cache.connection_statuses().get("bybit.ws.public") is not None
            and cache.connection_statuses()["bybit.ws.public"].state
            == ConnectionState.DISCONNECTED
        )
        await _wait_until(lambda: cache.book_is_stale("BTCUSDT"))
        await _wait_until(lambda: tracker.view().bybit_ws_connected == 0)
        assert tracker.view().market_orderbook_stale == {"BTCUSDT": 1}
        events = await _drain(queue)
        assert any(
            event.type == EventChannel.SYSTEM_STATUS
            and event.payload.state == ConnectionState.DISCONNECTED
            for event in events
        )

        # 3. Reconnect + свежий снапшот: состояние восстановилось без рестарта.
        await _wait_until(lambda: fake.connections >= 2)
        await _wait_until(lambda: not cache.is_stale("BTCUSDT"))
        await _wait_until(lambda: tracker.view().market_orderbook_stale == {"BTCUSDT": 0})
        events = await _drain(queue)
        assert any(event.type == EventChannel.MARKET_ORDERBOOK for event in events)
        assert any(
            event.type == EventChannel.SYSTEM_STATUS
            and event.payload.state == ConnectionState.CONNECTED
            for event in events
        )
        assert worker.metrics.reconnects >= 1
    finally:
        await worker.stop()
        await pipeline.stop()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        server.close()


async def test_worker_restart_recovers_from_fresh_snapshot() -> None:
    """Потеря состояния (новый кэш/процесс): книга поднимается сnaпшотом u=1."""

    async def behave(number: int, ws: ServerConnection) -> None:
        await ws.send(json.dumps(_orderbook_message(1, snapshot=True)))
        await ws.send(json.dumps(TICKER_MESSAGE))

    fake = FakeServer(behave)
    server, url = await _start_server(fake)
    worker = _worker(url)
    pipeline, cache, _, _, tracker = _pipeline(worker)
    tasks = [
        asyncio.create_task(worker.run()),
        asyncio.create_task(pipeline.run()),
    ]
    try:
        # "Рестарт": до первых событий кэш пустой и stale — как у нового процесса.
        assert cache.is_stale("BTCUSDT") is True
        await _wait_until(lambda: not cache.is_stale("BTCUSDT"))
        await _wait_until(lambda: tracker.view().bybit_ws_connected == 1)

        book = cache.book_snapshot("BTCUSDT")
        assert book.best_bid is not None and book.best_bid.price == Decimal("65000.00")
        assert book.update_id == 1
        assert tracker.view().market_orderbook_stale == {"BTCUSDT": 0}
    finally:
        await worker.stop()
        await pipeline.stop()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        server.close()


async def test_duplicate_events_do_not_duplicate_state() -> None:
    """Дубли WS-событий: сделки и свечи идемпотентны, дельта-дубль безопасен."""
    duplicate_trade = {
        "topic": "publicTrade.BTCUSDT",
        "type": "snapshot",
        "ts": 1760606400123,
        "data": [
            {
                "i": "trade-1001",
                "T": 1760606400000,
                "p": "65000.1",
                "v": "0.5",
                "S": "Buy",
            }
        ],
    }
    kline = {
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
                "confirm": True,
                "timestamp": 1760606400789,
            }
        ],
    }

    async def behave(number: int, ws: ServerConnection) -> None:
        await ws.send(json.dumps(TICKER_MESSAGE))
        await ws.send(json.dumps(_orderbook_message(1, snapshot=True)))
        # Каждое сообщение приходит дважды (дубль на транспорте).
        for _ in range(2):
            await ws.send(json.dumps(duplicate_trade))
            await ws.send(json.dumps(kline))

    fake = FakeServer(behave)
    server, url = await _start_server(fake)
    worker = _worker(url)
    pipeline, cache, _, queue, _ = _pipeline(worker)
    tasks = [
        asyncio.create_task(worker.run()),
        asyncio.create_task(pipeline.run()),
    ]
    try:
        await _wait_until(lambda: cache.last_candle("BTCUSDT") is not None)
        await _wait_until(lambda: len(cache.trades("BTCUSDT")) >= 1)

        trades: tuple[PublicTrade, ...] = cache.trades("BTCUSDT")
        assert [trade.trade_id for trade in trades] == ["trade-1001"]  # дедупликация
        candle: Candle | None = cache.last_candle("BTCUSDT")
        assert candle is not None and candle.open_time.timestamp() == 1760606400
        # Состояние одно на open_time: повторная свеча его не меняла.
        assert cache.is_stale("BTCUSDT") is False
    finally:
        await worker.stop()
        await pipeline.stop()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        server.close()


async def test_duplicate_orderbook_delta_is_safe_gap_not_corruption() -> None:
    """Дубль дельты стакана: движок трактует как разрыв (stale), данные чисты."""
    delta = _orderbook_message(2, snapshot=False)

    async def behave(number: int, ws: ServerConnection) -> None:
        await ws.send(json.dumps(TICKER_MESSAGE))
        await ws.send(json.dumps(_orderbook_message(1, snapshot=True)))
        await ws.send(json.dumps(delta))
        await ws.send(json.dumps(delta))  # тот же u=2 повторно
        await asyncio.sleep(0.1)
        await ws.send(json.dumps(_orderbook_message(10, snapshot=True)))  # heal

    fake = FakeServer(behave)
    server, url = await _start_server(fake)
    worker = _worker(url)
    pipeline, cache, _, _, tracker = _pipeline(worker)
    tasks = [
        asyncio.create_task(worker.run()),
        asyncio.create_task(pipeline.run()),
    ]
    try:
        await _wait_until(lambda: not cache.is_stale("BTCUSDT"))
        assert cache.book_snapshot("BTCUSDT").update_id == 10  # исцелен снапшотом
        assert tracker.view().market_orderbook_stale == {"BTCUSDT": 0}
    finally:
        await worker.stop()
        await pipeline.stop()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        server.close()
