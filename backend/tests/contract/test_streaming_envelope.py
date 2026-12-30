"""Contract test (T1.6): события из streaming pipeline проходят контракт схемы.

События пропускаются через MarketStatePipeline + Broadcaster (как в stream
worker), сериализуются в JSON и проверяются: envelope валидируется PlatformEvent,
канал есть в реестре channels.json, а сериализационная схема payload совпадает
с закоммиченным артефактом docs/contracts/<name>.schema.json (генерируется
scripts/export_contracts.py — фронтенд валидирует по нему).
"""

import asyncio
import json
import pathlib
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from src.domain.events import EventChannel, EventSource, PlatformEvent
from src.domain.market.models import (
    BookLevel,
    Candle,
    ConnectionStatus,
    OrderBook,
    OrderBookUpdate,
    PublicTrade,
    Ticker,
)
from src.infrastructure.streaming.broadcaster import Broadcaster
from src.services.market_state import MarketStateCache
from src.workers.market_state_pipeline import MarketStatePipeline

CONTRACTS_DIR = pathlib.Path(__file__).resolve().parents[3] / "docs" / "contracts"

_NOW = datetime(2026, 11, 6, tzinfo=UTC)

# Класс payload -> закоммиченный contract-артефакт.
_PAYLOAD_CONTRACT = {
    Ticker: "ticker",
    Candle: "candle",
    OrderBook: "order_book",
    PublicTrade: "public_trade",
    ConnectionStatus: "connection_status",
}


class _AutoClock:
    """Строго возрастающие часы, чтобы throttle не отбрасывал события теста."""

    def __init__(self) -> None:
        self._now = 0.0

    def __call__(self) -> float:
        self._now += 1.0
        return self._now


def _ticker() -> Ticker:
    return Ticker(
        symbol="BTCUSDT",
        last_price=Decimal("65000.10"),
        bid1_price=Decimal("65000.00"),
        ask1_price=Decimal("65000.20"),
        high_price_24h=Decimal("66000"),
        low_price_24h=Decimal("64000"),
        volume_24h=Decimal("100"),
        turnover_24h=Decimal("6500000"),
        price_change_24h=Decimal("0.01"),
        observed_at=_NOW,
    )


def _candle() -> Candle:
    return Candle(
        symbol="BTCUSDT",
        interval="1",
        open_time=_NOW,
        open=Decimal("1"),
        high=Decimal("2"),
        low=Decimal("1"),
        close=Decimal("2"),
        volume=Decimal("10"),
        turnover=Decimal("20"),
        is_closed=True,
    )


def _trade() -> PublicTrade:
    return PublicTrade(
        trade_id="t-1",
        symbol="BTCUSDT",
        price=Decimal("65000.10"),
        qty=Decimal("0.01"),
        side="Buy",
        exchange_time=_NOW,
        observed_at=_NOW,
    )


def _book_snapshot_update() -> OrderBookUpdate:
    return OrderBookUpdate(
        symbol="BTCUSDT",
        is_snapshot=True,
        bids=[BookLevel(price=Decimal("99"), qty=Decimal("1"))],
        asks=[BookLevel(price=Decimal("101"), qty=Decimal("2"))],
        update_id=100,
        sequence=None,
        exchange_time=None,
        received_at=_NOW,
    )


async def _collect_pipeline_events() -> list[PlatformEvent[Any]]:
    """Прогнать события через pipeline + broadcaster и собрать выдачу."""
    events: asyncio.Queue = asyncio.Queue()
    for payload, channel in [
        (_ticker(), EventChannel.MARKET_TICKER),
        (_book_snapshot_update(), EventChannel.MARKET_ORDERBOOK),
        (_trade(), EventChannel.MARKET_TRADE),
        (_candle(), EventChannel.MARKET_KLINE),
    ]:
        await events.put(
            PlatformEvent(
                type=channel,
                event_id=f"evt-{id(payload)}",
                timestamp_utc=_NOW,
                source=EventSource.BYBIT,
                payload=payload,
            )
        )

    broadcaster = Broadcaster(
        quotes_throttle_per_second=3.0,
        subscriber_queue_maxsize=100,
        clock=_AutoClock(),
    )
    subscriber = broadcaster.subscribe("contract-check")
    pipeline = MarketStatePipeline(
        events,
        MarketStateCache(["BTCUSDT"]),
        broadcaster,
        utc_now=lambda: _NOW,
    )

    task = asyncio.create_task(pipeline.run())
    loop = asyncio.get_running_loop()
    deadline = loop.time() + 3
    while subscriber.queue.qsize() < 4 and loop.time() < deadline:
        await asyncio.sleep(0.01)
    task.cancel()
    received = []
    while not subscriber.queue.empty():
        received.append(subscriber.queue.get_nowait())
    return received


async def test_pipeline_output_matches_event_envelope_contract() -> None:
    received = await _collect_pipeline_events()
    registry = json.loads((CONTRACTS_DIR / "channels.json").read_text(encoding="utf-8"))
    registered_channels = set(registry["channels"])

    assert len(received) == 4
    for event in received:
        raw = event.model_dump_json()
        # Envelope валидируется моделью (type/schema_version/required-поля).
        parsed = PlatformEvent[Any].model_validate_json(raw)
        assert parsed.type.value in registered_channels
        assert parsed.schema_version == registry["schema_version"]


async def test_pipeline_payloads_match_committed_schemas() -> None:
    received = await _collect_pipeline_events()

    for event in received:
        contract_name = _PAYLOAD_CONTRACT[type(event.payload)]
        committed = json.loads(
            (CONTRACTS_DIR / f"{contract_name}.schema.json").read_text(encoding="utf-8")
        )
        emitted = event.payload.__class__.model_json_schema(mode="serialization")
        assert emitted == committed, (
            f"payload schema drift: {type(event.payload).__name__} vs "
            f"contracts/{contract_name}.schema.json — run export_contracts.py"
        )
