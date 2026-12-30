"""Unit tests for MarketQueryService (T1.7): источники, свежесть, метаданные."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any
from unittest.mock import AsyncMock

import pytest
from src.core.settings import TradingMode
from src.domain.market.models import (
    BookLevel,
    Candle,
    OrderBook,
    PublicTrade,
    Ticker,
)
from src.exceptions import NotFoundError
from src.services.market_query_service import MarketQueryService
from src.services.ports.bybit import BybitMarketGateway
from src.services.ports.market_data import CandleRepository

_NOW = datetime(2026, 11, 6, 12, 0, 0, tzinfo=UTC)
_STALE_AFTER = timedelta(seconds=120)


def _ticker(observed_at: datetime = _NOW) -> Ticker:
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
        observed_at=observed_at,
    )


def _candle(open_time: datetime) -> Candle:
    return Candle(
        symbol="BTCUSDT",
        interval="1",
        open_time=open_time,
        open=Decimal("1"),
        high=Decimal("2"),
        low=Decimal("1"),
        close=Decimal("2"),
        volume=Decimal("10"),
        turnover=Decimal("20"),
        is_closed=True,
    )


def _book(exchange_time: datetime | None) -> OrderBook:
    return OrderBook(
        symbol="BTCUSDT",
        bids=[BookLevel(price=Decimal("99"), qty=Decimal("1"))],
        asks=[BookLevel(price=Decimal("101"), qty=Decimal("1"))],
        update_id=1,
        sequence=None,
        exchange_time=exchange_time,
        received_at=_NOW,
    )


def _trade(exchange_time: datetime) -> PublicTrade:
    return PublicTrade(
        trade_id="t-1",
        symbol="BTCUSDT",
        price=Decimal("65000.10"),
        qty=Decimal("0.01"),
        side="Buy",
        exchange_time=exchange_time,
        observed_at=_NOW,
    )


class _FakeSession:
    """Минимальная сессия: SELECT 1 проходит."""

    async def execute(self, statement: object) -> None:
        return None


class _SessionContext:
    def __init__(self, session: object) -> None:
        self._session = session

    async def __aenter__(self) -> object:
        return self._session

    async def __aexit__(self, *args: object) -> bool:
        return False


class _SessionFactory:
    def __init__(self, session: object | None = None) -> None:
        self._session = session or _FakeSession()

    def __call__(self) -> _SessionContext:
        return _SessionContext(self._session)


def _service(
    gateway: Any,
    candles: Any,
    *,
    session: object | None = None,
    utc_now: Any = lambda: _NOW,
) -> MarketQueryService:
    return MarketQueryService(
        gateway,
        _SessionFactory(session),  # type: ignore[arg-type]
        lambda s: candles,
        symbols=("BTCUSDT",),
        trading_mode=TradingMode.PAPER,
        stale_after=_STALE_AFTER,
        utc_now=utc_now,
    )


def _mocks() -> tuple[Any, Any]:
    gateway = AsyncMock(spec=BybitMarketGateway)
    candles = AsyncMock(spec=CandleRepository)
    return gateway, candles


async def test_ticker_fresh_and_stale_branches() -> None:
    gateway, candles = _mocks()
    service = _service(gateway, candles)
    gateway.ticker.return_value = _ticker(_NOW)

    fresh = await service.get_ticker("BTCUSDT")
    assert fresh.is_stale is False
    assert fresh.source_time == _NOW
    assert fresh.environment == "paper"

    gateway.ticker.return_value = _ticker(_NOW - timedelta(minutes=10))
    stale = await service.get_ticker("BTCUSDT")
    assert stale.is_stale is True


async def test_untracked_symbol_raises_not_found() -> None:
    gateway, candles = _mocks()
    service = _service(gateway, candles)

    with pytest.raises(NotFoundError):
        await service.get_ticker("PEPEUSDT")

    gateway.ticker.assert_not_awaited()


async def test_candles_window_defaults_to_last_limit() -> None:
    gateway, candles = _mocks()
    service = _service(gateway, candles)
    candles.get_candles.return_value = [_candle(_NOW - timedelta(minutes=1))]

    view = await service.get_candles("BTCUSDT", "1", start=None, end=None, limit=200)

    assert view.is_stale is False  # свеча закрылась в _NOW
    assert view.source_time == _NOW
    candles.get_candles.assert_awaited_once()
    args = candles.get_candles.await_args
    assert args.args[0] == "BTCUSDT" and args.args[1] == "1"
    assert (args.args[3] - args.args[2]) == timedelta(minutes=200)
    assert args.kwargs["limit"] == 200


async def test_candles_empty_or_old_are_stale() -> None:
    gateway, candles = _mocks()
    service = _service(gateway, candles)

    candles.get_candles.return_value = []
    empty = await service.get_candles("BTCUSDT", "1", start=None, end=None, limit=10)
    assert empty.candles == []
    assert empty.source_time is None
    assert empty.is_stale is True

    candles.get_candles.return_value = [_candle(_NOW - timedelta(hours=2))]
    old = await service.get_candles("BTCUSDT", "1", start=None, end=None, limit=10)
    assert old.is_stale is True
    assert old.source_time == _NOW - timedelta(hours=2) + timedelta(minutes=1)


async def test_candles_reject_unknown_interval() -> None:
    gateway, candles = _mocks()
    service = _service(gateway, candles)

    with pytest.raises(Exception, match="Unknown Bybit kline interval"):
        await service.get_candles("BTCUSDT", "X", start=None, end=None, limit=10)


async def test_orderbook_uses_exchange_time_with_received_fallback() -> None:
    gateway, candles = _mocks()
    service = _service(gateway, candles)

    gateway.orderbook_snapshot.return_value = _book(exchange_time=_NOW - timedelta(seconds=5))
    view = await service.get_orderbook("BTCUSDT", depth=50)
    assert view.is_stale is False
    assert view.source_time == _NOW - timedelta(seconds=5)

    gateway.orderbook_snapshot.return_value = _book(exchange_time=None)
    fallback = await service.get_orderbook("BTCUSDT", depth=10)
    assert fallback.source_time == _NOW
    gateway.orderbook_snapshot.assert_awaited_with("BTCUSDT", depth=10)


async def test_trades_empty_are_stale() -> None:
    gateway, candles = _mocks()
    service = _service(gateway, candles)

    gateway.recent_trades.return_value = []
    empty = await service.get_trades("BTCUSDT", limit=60)
    assert empty.is_stale is True
    assert empty.source_time is None

    gateway.recent_trades.return_value = [_trade(_NOW - timedelta(seconds=3))]
    fresh = await service.get_trades("BTCUSDT", limit=60)
    assert fresh.is_stale is False
    assert fresh.source_time == _NOW - timedelta(seconds=3)


async def test_exchange_status_all_healthy() -> None:
    gateway, candles = _mocks()
    candles.get_candles.return_value = [_candle(_NOW - timedelta(seconds=30))]
    service = _service(gateway, candles)
    gateway.ticker.return_value = _ticker()

    view = await service.get_exchange_status()

    assert view.environment == "paper"
    assert view.trading_enabled is False
    assert view.database == "ok"
    assert view.rest == "ok"
    assert view.rest_latency_ms is not None
    assert view.stream == "live"
    assert view.is_stale is False


async def test_exchange_status_degraded_branches() -> None:
    gateway, candles = _mocks()
    candles.get_candles.return_value = []

    class _FailingSessionContext:
        async def __aenter__(self) -> object:
            raise RuntimeError("db down")

        async def __aexit__(self, *args: object) -> bool:
            return False

    class _FailingSessionFactory:
        def __call__(self) -> _FailingSessionContext:
            return _FailingSessionContext()

    service = MarketQueryService(
        gateway,
        _FailingSessionFactory(),  # type: ignore[arg-type]
        lambda s: candles,
        symbols=("BTCUSDT",),
        trading_mode=TradingMode.PAPER,
        stale_after=_STALE_AFTER,
        utc_now=lambda: _NOW,
    )
    gateway.ticker.side_effect = RuntimeError("rest down")

    view = await service.get_exchange_status()

    assert view.database == "unavailable"
    assert view.rest == "unavailable"
    assert view.rest_latency_ms is None
    assert view.stream == "unknown"
    assert view.source_time is None
    assert view.is_stale is True
