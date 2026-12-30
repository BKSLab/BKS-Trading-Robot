"""Unit tests for MarketStateCache and MarketStateRestore (T1.6)."""

from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from unittest.mock import AsyncMock

import pytest
from src.domain.events import EventChannel, EventSource, PlatformEvent
from src.domain.market.models import (
    BookLevel,
    Candle,
    ConnectionState,
    ConnectionStatus,
    OrderBook,
    OrderBookUpdate,
    PublicTrade,
    Ticker,
)
from src.domain.market.orderbook import StaleOrderBookError
from src.services.market_state import MarketStateCache, MarketStateRestore
from src.services.ports.bybit import BybitMarketGateway
from src.services.ports.market_data import CandleRepository

_NOW = datetime(2026, 11, 6, tzinfo=UTC)


def _ticker(symbol: str, price: str = "65000.10") -> Ticker:
    return Ticker(
        symbol=symbol,
        last_price=Decimal(price),
        bid1_price=Decimal("65000.00"),
        ask1_price=Decimal("65000.20"),
        high_price_24h=Decimal("66000"),
        low_price_24h=Decimal("64000"),
        volume_24h=Decimal("100"),
        turnover_24h=Decimal("6500000"),
        price_change_24h=Decimal("0.01"),
        observed_at=_NOW,
    )


def _trade(symbol: str, trade_id: str) -> PublicTrade:
    return PublicTrade(
        trade_id=trade_id,
        symbol=symbol,
        price=Decimal("65000.10"),
        qty=Decimal("0.01"),
        side="Buy",
        exchange_time=_NOW,
        observed_at=_NOW,
    )


def _candle(symbol: str, open_ms: int, *, is_closed: bool = True) -> Candle:
    return Candle(
        symbol=symbol,
        interval="1",
        open_time=datetime.fromtimestamp(open_ms / 1000, tz=UTC),
        open=Decimal("1"),
        high=Decimal("2"),
        low=Decimal("1"),
        close=Decimal("2"),
        volume=Decimal("10"),
        turnover=Decimal("20"),
        is_closed=is_closed,
    )


def _book_update(symbol: str, update_id: int, *, is_snapshot: bool) -> OrderBookUpdate:
    return OrderBookUpdate(
        symbol=symbol,
        is_snapshot=is_snapshot,
        bids=[BookLevel(price=Decimal("99"), qty=Decimal("1"))],
        asks=[BookLevel(price=Decimal("101"), qty=Decimal("2"))],
        update_id=update_id,
        sequence=None,
        exchange_time=None,
        received_at=_NOW,
    )


def _restored_book(symbol: str, best_bid: str) -> OrderBook:
    return OrderBook(
        symbol=symbol,
        bids=[BookLevel(price=Decimal(best_bid), qty=Decimal("1"))],
        asks=[BookLevel(price=Decimal("103"), qty=Decimal("1"))],
        update_id=1,
        sequence=None,
        exchange_time=None,
        received_at=_NOW,
    )


def _event(payload: Any) -> PlatformEvent[Any]:
    channel = {
        Ticker: EventChannel.MARKET_TICKER,
        PublicTrade: EventChannel.MARKET_TRADE,
        Candle: EventChannel.MARKET_KLINE,
        OrderBookUpdate: EventChannel.MARKET_ORDERBOOK,
    }[type(payload)]
    return PlatformEvent(
        type=channel,
        event_id="evt-1",
        timestamp_utc=_NOW,
        source=EventSource.BYBIT,
        payload=payload,
    )


class _SessionContext:
    async def __aenter__(self) -> object:
        return object()

    async def __aexit__(self, *args: object) -> bool:
        return False


class _SessionFactory:
    def __call__(self) -> _SessionContext:
        return _SessionContext()


def test_cache_is_stale_before_any_event() -> None:
    cache = MarketStateCache(["BTCUSDT"])

    assert cache.is_stale("BTCUSDT") is True
    assert cache.ticker("BTCUSDT") is None
    assert cache.book_is_stale("BTCUSDT") is True
    with pytest.raises(StaleOrderBookError):
        cache.book_snapshot("BTCUSDT")


def test_apply_ticker_and_snapshot_lift_stale() -> None:
    cache = MarketStateCache(["BTCUSDT"])

    cache.apply_event(_event(_ticker("BTCUSDT")))
    assert cache.ticker("BTCUSDT") is not None
    assert cache.is_stale("BTCUSDT") is True  # книги ещё нет

    cache.apply_event(_event(_book_update("BTCUSDT", 100, is_snapshot=True)))
    book = cache.book_snapshot("BTCUSDT")
    assert book.best_bid is not None and book.best_bid.price == Decimal("99")
    assert cache.is_stale("BTCUSDT") is False


def test_apply_orderbook_gap_marks_book_stale() -> None:
    cache = MarketStateCache(["BTCUSDT"])
    cache.apply_event(_event(_book_update("BTCUSDT", 100, is_snapshot=True)))
    cache.apply_event(_event(_book_update("BTCUSDT", 105, is_snapshot=False)))  # разрыв u

    assert cache.book_is_stale("BTCUSDT") is True
    with pytest.raises(StaleOrderBookError):
        cache.book_snapshot("BTCUSDT")
    # Следующий снапшот восстанавливает книгу.
    cache.apply_event(_event(_book_update("BTCUSDT", 200, is_snapshot=True)))
    assert cache.book_is_stale("BTCUSDT") is False


def test_trades_keeps_recent_first_with_bounded_depth() -> None:
    cache = MarketStateCache(["BTCUSDT"], max_trades=3)
    for index in range(5):
        cache.apply_event(_event(_trade("BTCUSDT", f"t-{index}")))

    trades = cache.trades("BTCUSDT")
    assert [trade.trade_id for trade in trades] == ["t-4", "t-3", "t-2"]


def test_last_candle_keeps_newest_open_time() -> None:
    cache = MarketStateCache(["BTCUSDT"])

    cache.apply_event(_event(_candle("BTCUSDT", 1_700_000_060_000)))
    cache.apply_event(_event(_candle("BTCUSDT", 1_700_000_000_000)))

    candle = cache.last_candle("BTCUSDT")
    assert candle is not None
    assert candle.open_time == datetime.fromtimestamp(1_700_000_060, tz=UTC)


def test_apply_event_ignores_untracked_symbol() -> None:
    cache = MarketStateCache(["BTCUSDT"])

    cache.apply_event(_event(_ticker("ETHUSDT")))

    assert cache.ticker("ETHUSDT") is None
    assert cache.is_stale("BTCUSDT") is True


def test_apply_restored_fills_empty_slots() -> None:
    cache = MarketStateCache(["BTCUSDT"])

    cache.apply_restored(
        "BTCUSDT",
        ticker=_ticker("BTCUSDT"),
        book=_restored_book("BTCUSDT", "98"),
        candles=[_candle("BTCUSDT", 1_700_000_000_000)],
    )

    assert cache.is_stale("BTCUSDT") is False
    assert cache.last_candle("BTCUSDT") is not None


def test_apply_restored_does_not_overwrite_live_data() -> None:
    cache = MarketStateCache(["BTCUSDT"])
    cache.apply_event(_event(_ticker("BTCUSDT", "65000.10")))
    cache.apply_event(_event(_book_update("BTCUSDT", 100, is_snapshot=True)))

    cache.apply_restored(
        "BTCUSDT",
        ticker=_ticker("BTCUSDT", "1"),
        book=_restored_book("BTCUSDT", "1"),
    )

    ticker = cache.ticker("BTCUSDT")
    assert ticker is not None and ticker.last_price == Decimal("65000.10")
    book = cache.book_snapshot("BTCUSDT")
    assert book.best_bid is not None and book.best_bid.price == Decimal("99")


def test_connection_statuses_recorded() -> None:
    cache = MarketStateCache(["BTCUSDT"])
    status = ConnectionStatus(component="bybit.ws.public", state=ConnectionState.CONNECTED)

    cache.update_connection(status)

    assert cache.connection_statuses()["bybit.ws.public"] == status


async def test_restore_fills_cache_from_gateway_and_repository() -> None:
    gateway = AsyncMock(spec=BybitMarketGateway)
    gateway.ticker.return_value = _ticker("BTCUSDT")
    gateway.orderbook_snapshot.return_value = _restored_book("BTCUSDT", "98")
    candles = AsyncMock(spec=CandleRepository)
    candles.get_candles.return_value = [_candle("BTCUSDT", 1_700_000_000_000)]
    restore = MarketStateRestore(
        gateway,
        _SessionFactory(),  # type: ignore[arg-type]
        lambda session: candles,
        candle_limit=60,
        utc_now=lambda: _NOW,
    )
    cache = MarketStateCache(["BTCUSDT"])

    summary = await restore.restore(cache, ["BTCUSDT"])

    assert summary.failures == {}
    assert summary.candles_read == {"BTCUSDT": 1}
    assert cache.is_stale("BTCUSDT") is False
    assert cache.last_candle("BTCUSDT") is not None


async def test_restore_continues_after_symbol_failure() -> None:
    gateway = AsyncMock(spec=BybitMarketGateway)

    async def _ticker_or_raise(symbol: str) -> Ticker:
        if symbol == "BTCUSDT":
            raise RuntimeError("bybit down")
        return _ticker(symbol)

    gateway.ticker.side_effect = _ticker_or_raise
    gateway.orderbook_snapshot.return_value = _restored_book("ETHUSDT", "98")
    candles = AsyncMock(spec=CandleRepository)
    candles.get_candles.return_value = []
    restore = MarketStateRestore(
        gateway,
        _SessionFactory(),  # type: ignore[arg-type]
        lambda session: candles,
        utc_now=lambda: _NOW,
    )
    cache = MarketStateCache(["BTCUSDT", "ETHUSDT"])

    summary = await restore.restore(cache, ["BTCUSDT", "ETHUSDT"])

    assert "BTCUSDT" in summary.failures
    assert "ETHUSDT" in summary.books
    assert cache.is_stale("ETHUSDT") is False
    assert cache.is_stale("BTCUSDT") is True


def test_mark_books_stale_marks_all_books_until_snapshot() -> None:
    """T1.9: разрыв потока делает снапшоты книг недоступными для решений."""
    cache = MarketStateCache(["BTCUSDT", "ETHUSDT"])
    cache.apply_event(_event(_ticker("BTCUSDT")))
    cache.apply_event(_event(_ticker("ETHUSDT")))
    cache.apply_event(_event(_book_update("BTCUSDT", 100, is_snapshot=True)))
    cache.apply_event(_event(_book_update("ETHUSDT", 100, is_snapshot=True)))
    assert cache.is_stale("BTCUSDT") is False

    cache.mark_books_stale()

    assert cache.book_is_stale("BTCUSDT") is True
    assert cache.book_is_stale("ETHUSDT") is True
    with pytest.raises(StaleOrderBookError):
        cache.book_snapshot("BTCUSDT")
    # Восстановление — только свежим снапшотом: дельту движок отвергнет.
    cache.apply_event(_event(_book_update("BTCUSDT", 101, is_snapshot=False)))
    assert cache.book_is_stale("BTCUSDT") is True
    cache.apply_event(_event(_book_update("BTCUSDT", 1, is_snapshot=True)))
    assert cache.book_is_stale("BTCUSDT") is False


def test_duplicate_trades_are_ignored_by_trade_id() -> None:
    """T1.9: дубль сделки (повторное событие с тем же trade_id) не дублирует."""
    cache = MarketStateCache(["BTCUSDT"])
    trade = _trade("BTCUSDT", "t-1")

    cache.apply_event(_event(trade))
    cache.apply_event(_event(trade))  # тот же trade_id повторно

    assert [item.trade_id for item in cache.trades("BTCUSDT")] == ["t-1"]
