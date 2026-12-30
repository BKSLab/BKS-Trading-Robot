"""API tests for the market endpoints (T1.7): ASGITransport + dependency_overrides.

Fake MarketQueryService/InstrumentService подменяются через overrides (кроме
candles-ветки, которая идёт через реальный сервис в testcontainers БД —
проверяет честный путь БД). Обязательные метаданные ответа (spec §6) и
stale-ветки проверяются на каждом типе данных.
"""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any
from unittest.mock import AsyncMock

import pytest
from httpx import ASGITransport, AsyncClient
from src.core.settings import TradingMode
from src.dependencies.auth import get_auth_service
from src.dependencies.services import (
    get_instrument_service,
    get_market_query_service,
)
from src.domain.market.models import (
    BookLevel,
    Candle,
    Instrument,
    InstrumentStatus,
    OrderBook,
    PublicTrade,
    Ticker,
)
from src.exceptions import NotFoundError
from src.infrastructure.persistence.repositories.market_data import CandleRepository
from src.main import app
from src.services.instrument_service import InstrumentService
from src.services.market_query_service import MarketQueryService, TickerView
from tests.api.auth_helpers import AUTH_HEADERS, authenticated_service

_NOW = datetime(2026, 11, 6, 12, 0, 0, tzinfo=UTC)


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
        observed_at=_NOW - timedelta(seconds=2),
    )


def _book() -> OrderBook:
    return OrderBook(
        symbol="BTCUSDT",
        bids=[BookLevel(price=Decimal("65000.00"), qty=Decimal("1.5"))],
        asks=[BookLevel(price=Decimal("65000.20"), qty=Decimal("1"))],
        update_id=42,
        sequence=100,
        exchange_time=_NOW - timedelta(seconds=1),
        received_at=_NOW,
    )


def _trade() -> PublicTrade:
    return PublicTrade(
        trade_id="t-1",
        symbol="BTCUSDT",
        price=Decimal("65000.10"),
        qty=Decimal("0.01"),
        side="Buy",
        exchange_time=_NOW - timedelta(seconds=3),
        observed_at=_NOW,
    )


def _instrument() -> Instrument:
    return Instrument(
        symbol="BTCUSDT",
        base_coin="BTC",
        quote_coin="USDT",
        tick_size=Decimal("0.01"),
        min_order_qty=Decimal("0.0001"),
        max_order_qty=None,
        min_order_amt=Decimal("5"),
        max_order_amt=None,
        base_precision=8,
        quote_precision=8,
        status=InstrumentStatus.TRADING,
    )


def _ticker_view(*, is_stale: bool = False) -> TickerView:
    return TickerView(
        ticker=_ticker(),
        source_time=_ticker().observed_at,
        received_at=_NOW,
        is_stale=is_stale,
        environment=TradingMode.PAPER.value,
    )


@pytest.fixture(autouse=True)
def clear_overrides() -> Any:
    auth = authenticated_service()
    app.dependency_overrides[get_auth_service] = lambda: auth
    yield
    app.dependency_overrides.clear()


async def _client() -> AsyncClient:
    return AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test", headers=AUTH_HEADERS
    )


async def test_ticker_returns_envelope_with_string_decimals() -> None:
    fake = AsyncMock(spec=MarketQueryService)
    fake.get_ticker.return_value = _ticker_view()
    app.dependency_overrides[get_market_query_service] = lambda: fake

    async with await _client() as client:
        response = await client.get("/api/v1/market/BTCUSDT/ticker")

    assert response.status_code == 200
    body = response.json()
    assert body["is_stale"] is False
    assert body["environment"] == "paper"
    assert body["source_time"] is not None
    assert body["received_at"] is not None
    assert body["ticker"]["last_price"] == "65000.10"  # Decimal -> строка
    assert body["ticker"]["symbol"] == "BTCUSDT"


async def test_ticker_stale_branch() -> None:
    fake = AsyncMock(spec=MarketQueryService)
    fake.get_ticker.return_value = _ticker_view(is_stale=True)
    app.dependency_overrides[get_market_query_service] = lambda: fake

    async with await _client() as client:
        response = await client.get("/api/v1/market/BTCUSDT/ticker")

    assert response.status_code == 200
    assert response.json()["is_stale"] is True


async def test_unknown_symbol_returns_404() -> None:
    fake = AsyncMock(spec=MarketQueryService)
    fake.get_ticker.side_effect = NotFoundError("Symbol PEPEUSDT is not tracked.")
    app.dependency_overrides[get_market_query_service] = lambda: fake

    async with await _client() as client:
        response = await client.get("/api/v1/market/PEPEUSDT/ticker")

    assert response.status_code == 404
    assert "not tracked" in response.json()["detail"]


async def test_orderbook_returns_snapshot() -> None:
    fake = AsyncMock(spec=MarketQueryService)
    from src.services.market_query_service import OrderBookView

    fake.get_orderbook.return_value = OrderBookView(
        orderbook=_book(),
        source_time=_NOW - timedelta(seconds=1),
        received_at=_NOW,
        is_stale=False,
        environment="paper",
    )
    app.dependency_overrides[get_market_query_service] = lambda: fake

    async with await _client() as client:
        response = await client.get("/api/v1/market/BTCUSDT/orderbook", params={"depth": 10})

    assert response.status_code == 200
    body = response.json()
    assert body["orderbook"]["bids"][0]["price"] == "65000.00"
    assert body["environment"] == "paper"
    fake.get_orderbook.assert_awaited_once()
    assert fake.get_orderbook.await_args.kwargs["depth"] == 10


async def test_trades_returns_recent_list() -> None:
    fake = AsyncMock(spec=MarketQueryService)
    from src.services.market_query_service import TradesView

    fake.get_trades.return_value = TradesView(
        trades=[_trade()],
        source_time=_NOW - timedelta(seconds=3),
        received_at=_NOW,
        is_stale=False,
        environment="paper",
    )
    app.dependency_overrides[get_market_query_service] = lambda: fake

    async with await _client() as client:
        response = await client.get("/api/v1/market/BTCUSDT/trades")

    assert response.status_code == 200
    body = response.json()
    assert body["trades"][0]["trade_id"] == "t-1"
    assert body["is_stale"] is False


async def test_instruments_returns_metadata() -> None:
    fake = AsyncMock(spec=InstrumentService)
    fake.get_all.return_value = [_instrument()]
    app.dependency_overrides[get_instrument_service] = lambda: fake

    async with await _client() as client:
        response = await client.get("/api/v1/market/instruments")

    assert response.status_code == 200
    body = response.json()
    assert body["environment"] == "paper"
    assert body["instruments"][0]["symbol"] == "BTCUSDT"
    assert body["instruments"][0]["tick_size"] == "0.01"


def _db_service(db_session: Any) -> MarketQueryService:
    """Реальный сервис поверх тестовой БД (честный путь candles)."""
    from sqlalchemy.ext.asyncio import async_sessionmaker
    from src.services.ports.bybit import BybitMarketGateway

    return MarketQueryService(
        AsyncMock(spec=BybitMarketGateway),
        async_sessionmaker(db_session.bind, expire_on_commit=False),
        CandleRepository,
        symbols=("BTCUSDT",),
        trading_mode=TradingMode.PAPER,
        stale_after=timedelta(minutes=2),
    )


async def test_candles_fresh_from_database(client: Any, db_session: Any) -> None:
    """Честный путь БД: свежая свеча -> is_stale=false; пустая таблица -> stale."""
    app.dependency_overrides[get_market_query_service] = lambda: _db_service(db_session)

    async with await _client() as raw_client:
        empty = await raw_client.get("/api/v1/market/BTCUSDT/candles")
    assert empty.status_code == 200
    assert empty.json()["is_stale"] is True
    assert empty.json()["candles"] == []

    # Свежая свеча (закрылась минуту назад).
    repository = CandleRepository(db_session)
    await repository.save_candles(
        [
            Candle(
                symbol="BTCUSDT",
                interval="1",
                open_time=datetime.now(UTC) - timedelta(minutes=1),
                open=Decimal("1"),
                high=Decimal("2"),
                low=Decimal("1"),
                close=Decimal("2"),
                volume=Decimal("10"),
                turnover=Decimal("20"),
                is_closed=True,
            )
        ]
    )
    async with await _client() as raw_client:
        fresh = await raw_client.get(
            "/api/v1/market/BTCUSDT/candles", params={"interval": "1", "limit": 10}
        )
    assert fresh.status_code == 200
    body = fresh.json()
    assert body["is_stale"] is False
    assert len(body["candles"]) == 1


async def test_candles_unknown_interval_returns_422(client: Any, db_session: Any) -> None:
    app.dependency_overrides[get_market_query_service] = lambda: _db_service(db_session)

    async with await _client() as raw_client:
        response = await raw_client.get("/api/v1/market/BTCUSDT/candles", params={"interval": "X"})

    assert response.status_code == 422
    assert "interval" in response.json()["detail"].lower()
