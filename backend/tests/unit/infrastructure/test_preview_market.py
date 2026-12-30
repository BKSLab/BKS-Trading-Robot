"""Offline market contract, bounded deterministic data and an actual local fan-out."""

import asyncio
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal
from itertools import count
from unittest.mock import AsyncMock

import httpx
import pytest
from src.domain.events import EventChannel, EventSource
from src.exceptions import DomainValidationError, NotFoundError
from src.infrastructure.preview.feed import PreviewMarketFeed
from src.infrastructure.preview.market import (
    MAX_CANDLES,
    PreviewMarketGateway,
    instruments,
    reference_price,
)
from src.infrastructure.streaming.broadcaster import Broadcaster
from src.infrastructure.streaming.envelope_codec import parse_platform_event
from src.services.instrument_service import InstrumentService
from src.services.ports.bybit import BybitMarketGateway
from src.services.runtime_market import RuntimeMarketFeed

NOW = datetime(2026, 10, 15, 8, 0, 30, tzinfo=UTC)
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def _ms(value):
    return int((value - EPOCH) // timedelta(milliseconds=1))


def test_shared_instruments_are_fresh_copies_with_fixed_scenario_anchors():
    expected = instruments()
    assert [item.symbol for item in expected] == ["BTCUSDT", "ETHUSDT"]
    assert [item.base_precision for item in expected] == [6, 4]
    assert [reference_price(item.symbol) for item in expected] == [
        Decimal("67000"),
        Decimal("3500"),
    ]
    expected[0].symbol = "changed"
    assert instruments()[0].symbol == "BTCUSDT"


async def test_port_contract_is_entirely_offline_and_supports_instrument_cache(monkeypatch):
    denied = AsyncMock(
        spec=httpx.AsyncClient.request, side_effect=AssertionError("Network forbidden")
    )
    monkeypatch.setattr(httpx.AsyncClient, "request", denied)
    gateway: BybitMarketGateway = PreviewMarketGateway(utc_now=lambda: NOW)
    assert await gateway.server_time() == NOW
    metadata = await InstrumentService(
        gateway, ("BTCUSDT", "ETHUSDT"), ttl_seconds=60, utc_now=lambda: NOW
    ).get_all()
    assert metadata == instruments()
    for item in metadata:
        ticker = await gateway.ticker(item.symbol)
        book = await gateway.orderbook_snapshot(item.symbol)
        assert ticker.last_price == reference_price(item.symbol)
        assert ticker.bid1_price == book.best_bid.price and ticker.ask1_price == book.best_ask.price
        assert ticker.observed_at == book.received_at == book.exchange_time == NOW
        assert len(book.bids) == len(book.asks) == 50
        assert book.spread > 0
        for level in [*book.bids, *book.asks]:
            assert level.price % item.tick_size == 0
            assert level.qty == level.qty.quantize(Decimal(1).scaleb(-item.base_precision))
        trades = await gateway.recent_trades(item.symbol, limit=200)
        assert len(trades) == 200 and len({trade.trade_id for trade in trades}) == 200
        assert all(
            trade.exchange_time <= NOW and trade.observed_at == trade.exchange_time
            for trade in trades
        )
        assert trades == sorted(trades, key=lambda trade: trade.exchange_time, reverse=True)
        assert await gateway.candles(item.symbol, "1", _ms(NOW - timedelta(minutes=3)), _ms(NOW))
    denied.assert_not_called()


async def test_candles_are_utc_ordered_bounded_and_never_from_the_future():
    gateway = PreviewMarketGateway(utc_now=lambda: NOW)
    candles = await gateway.candles("BTCUSDT", "1", 0, _ms(NOW + timedelta(days=1)))
    assert len(candles) == MAX_CANDLES
    assert candles[-1].open_time == NOW.replace(second=0)
    assert not candles[-1].is_closed and all(candle.is_closed for candle in candles[:-1])
    assert candles == sorted(candles, key=lambda candle: candle.open_time)
    for candle in candles:
        assert candle.open_time.tzinfo == UTC and candle.open_time <= NOW
        assert candle.low <= candle.open <= candle.high
        assert candle.low <= candle.close <= candle.high
        assert candle.volume > 0 and candle.turnover > 0
    assert (
        await gateway.candles(
            "BTCUSDT", "1", _ms(NOW + timedelta(hours=1)), _ms(NOW + timedelta(hours=2))
        )
        == []
    )
    assert await gateway.candles("BTCUSDT", "1", 0, _ms(NOW)) == await gateway.candles(
        "BTCUSDT", "1", 0, _ms(NOW)
    )


@pytest.mark.parametrize("symbol", ["BTCUSDT", "ETHUSDT"])
async def test_price_evolves_with_time_within_small_synthetic_range(symbol):
    clock = [NOW]
    gateway = PreviewMarketGateway(utc_now=lambda: clock[0])
    first = await gateway.ticker(symbol)
    clock[0] += timedelta(seconds=20)
    later = await gateway.ticker(symbol)
    assert later.last_price != first.last_price
    assert (
        reference_price(symbol) * Decimal("0.999")
        <= later.last_price
        <= reference_price(symbol) * Decimal("1.001")
    )
    clock[0] = clock[0].astimezone(timezone(timedelta(hours=4)))
    assert (await gateway.server_time()).tzinfo == UTC


@pytest.mark.parametrize(
    "method,args",
    [
        ("instruments", (["UNKNOWN"],)),
        ("ticker", ("UNKNOWN",)),
        ("orderbook_snapshot", ("UNKNOWN",)),
        ("recent_trades", ("UNKNOWN",)),
        ("candles", ("UNKNOWN", "1", 0, 60_000)),
    ],
)
async def test_unknown_symbols_are_rejected(method, args):
    with pytest.raises(NotFoundError):
        await getattr(PreviewMarketGateway(utc_now=lambda: NOW), method)(*args)


@pytest.mark.parametrize(
    "method,args",
    [
        ("instruments", (["BTCUSDT"] * 3,)),
        ("orderbook_snapshot", ("BTCUSDT", 0)),
        ("orderbook_snapshot", ("BTCUSDT", 51)),
        ("recent_trades", ("BTCUSDT", 0)),
        ("recent_trades", ("BTCUSDT", 201)),
        ("candles", ("BTCUSDT", "bad", 0, 60_000)),
        ("candles", ("BTCUSDT", "1", -1, 60_000)),
        ("candles", ("BTCUSDT", "1", 60_000, 0)),
    ],
)
async def test_invalid_or_unbounded_requests_are_rejected(method, args):
    with pytest.raises(DomainValidationError):
        await getattr(PreviewMarketGateway(utc_now=lambda: NOW), method)(*args)


async def test_preview_feed_reaches_broadcaster_and_real_runtime_cache_with_explicit_provenance():
    clock = [NOW]
    gateway = PreviewMarketGateway(utc_now=lambda: clock[0])
    ticks = count()
    broadcaster = Broadcaster(quotes_throttle_per_second=5, clock=lambda: next(ticks))
    subscriber = broadcaster.subscribe("preview-test")
    cache = RuntimeMarketFeed(
        [item.symbol for item in instruments()],
        stale_after=timedelta(seconds=5),
        utc_now=lambda: clock[0],
    )
    events = []

    def publish(event):
        broadcaster.publish(event)
        cache.observe(event)
        events.append(event)

    feed = PreviewMarketFeed(gateway, publish)
    await feed.publish_once()
    assert len(events) == subscriber.queue.qsize() == 11
    assert {event.type for event in events} == {
        EventChannel.MARKET_TICKER,
        EventChannel.MARKET_ORDERBOOK,
        EventChannel.MARKET_TRADE,
        EventChannel.MARKET_KLINE,
        EventChannel.SYSTEM_STATUS,
    }
    for event in events:
        assert event.source == EventSource.PREVIEW_SYNTHETIC and event.environment == "paper"
        assert parse_platform_event(event.model_dump_json()) == event
    for item in instruments():
        assert not cache.cache.is_stale(item.symbol)
        assert cache.cache.book_snapshot(item.symbol).received_at == NOW
    assert cache.last_heartbeat_at() == NOW
    clock[0] += timedelta(seconds=1)
    events.clear()
    await feed.publish_once()
    assert len(events) == 9 and cache.last_heartbeat_at() == clock[0]
    clock[0] += timedelta(seconds=10)
    assert cache.last_heartbeat_at() is None


async def test_closed_candle_storage_runs_on_new_minutes_and_retries_without_stopping_feed():
    clock = [NOW]
    gateway = PreviewMarketGateway(utc_now=lambda: clock[0])
    events = []
    store = AsyncMock(spec=lambda candles: None)
    feed = PreviewMarketFeed(gateway, events.append, store_closed_candles=store)
    await feed.publish_once()
    assert store.await_count == 1 and len(store.await_args.args[0]) == 2
    assert all(candle.is_closed for candle in store.await_args.args[0])
    clock[0] += timedelta(seconds=1)
    await feed.publish_once()
    assert store.await_count == 1
    clock[0] = NOW.replace(minute=1, second=0)
    store.side_effect = OSError("synthetic unavailable database")
    before = len(events)
    await feed.publish_once()
    assert len(events) > before and store.await_count == 2
    clock[0] += timedelta(seconds=1)
    await feed.publish_once()
    assert store.await_count == 2
    store.side_effect = None
    clock[0] += timedelta(seconds=30)
    await feed.publish_once()
    assert store.await_count == 3
    clock[0] += timedelta(seconds=1)
    await feed.publish_once()
    assert store.await_count == 3


async def test_feed_start_is_idempotent_and_close_awaits_periodic_task():
    events = []
    published = asyncio.Event()

    def publish(event):
        events.append(event)
        if len(events) > 11:
            published.set()

    feed = PreviewMarketFeed(
        PreviewMarketGateway(utc_now=lambda: NOW), publish, interval_seconds=0.01
    )
    await asyncio.gather(feed.start(), feed.start())
    assert len(events) == 11
    await asyncio.wait_for(published.wait(), 1)
    await feed.close()
    count_after_close = len(events)
    await asyncio.sleep(0.03)
    assert len(events) == count_after_close and feed._task is None
    await feed.close()
