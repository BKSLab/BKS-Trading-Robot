"""Чтение рыночных данных для публичного API (T1.7).

Backend-процесс не видит in-memory кэш stream worker'а (ADR-0003/ADR-0004):
- ticker/orderbook/trades — живой on-demand запрос к Bybit REST через порт
  `BybitMarketGateway`;
- candles — история из CandleRepository (БД, T1.5);
- exchange/status — самодиагностика: БД, REST (latency через ticker), свежесть
  потока worker'а по последним свечам в БД.

Каждый ответ несёт честные метаданные: `source_time` (время данных у источника),
`received_at` (когда платформа получила данные), `is_stale` (старше порога
актуальности — настраивается), `environment` (торговый режим). Если живых
данных нет — они не имитируются: пусто + is_stale=true.

Сервис зависит только от портов; сессия БД открывается коротко на вызов.
"""

import logging
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.core.clock import UtcNow, system_utc_now
from src.core.settings import TradingMode
from src.domain.market.intervals import interval_to_ms
from src.domain.market.models import Candle, OrderBook, PublicTrade, Ticker
from src.exceptions import NotFoundError
from src.services.ports.bybit import BybitMarketGateway
from src.services.ports.market_data import CandleRepository

logger = logging.getLogger(__name__)

CandleRepositoryFactory = Callable[[AsyncSession], CandleRepository]

# Канонический интервал для оценки свежести потока worker'а: свечи пишутся
# из WS kline.1 (T1.5), поэтому по ним видно, жив ли поток.
_STREAM_INTERVAL = "1"


@dataclass
class TickerView:
    """Тикер + метаданные ответа API."""

    ticker: Ticker
    source_time: datetime | None
    received_at: datetime
    is_stale: bool
    environment: str


@dataclass
class CandlesView:
    """Свечи из БД + метаданные ответа API."""

    candles: list[Candle]
    interval: str
    source_time: datetime | None
    received_at: datetime
    is_stale: bool
    environment: str


@dataclass
class OrderBookView:
    """Снимок стакана + метаданные ответа API."""

    orderbook: OrderBook
    source_time: datetime | None
    received_at: datetime
    is_stale: bool
    environment: str


@dataclass
class TradesView:
    """Последние сделки + метаданные ответа API."""

    trades: list[PublicTrade]
    source_time: datetime | None
    received_at: datetime
    is_stale: bool
    environment: str


@dataclass
class ExchangeStatusView:
    """Сводный статус платформы для /api/v1/exchange/status."""

    environment: str
    trading_enabled: bool
    database: str
    rest: str
    rest_latency_ms: float | None
    stream: str
    source_time: datetime | None
    received_at: datetime
    is_stale: bool


class MarketQueryService:
    """Use-case'ы чтения рынка для API: gateway/БД -> view с метаданными."""

    def __init__(
        self,
        gateway: BybitMarketGateway,
        session_factory: async_sessionmaker[AsyncSession],
        candles_repository: CandleRepositoryFactory,
        *,
        symbols: Sequence[str],
        trading_mode: TradingMode,
        stale_after: timedelta,
        utc_now: UtcNow = system_utc_now,
    ) -> None:
        self._gateway = gateway
        self._session_factory = session_factory
        self._candles_repository = candles_repository
        self._symbols = tuple(symbols)
        self._environment = trading_mode.value
        self._trading_enabled = trading_mode != TradingMode.PAPER
        self._stale_after = stale_after
        self._utc_now = utc_now

    # Блок market endpoints

    async def get_ticker(self, symbol: str) -> TickerView:
        """Нормализованный тикер пары (живой REST-запрос)."""
        self._ensure_tracked(symbol)
        ticker = await self._gateway.ticker(symbol)
        received_at = self._utc_now()
        return TickerView(
            ticker=ticker,
            source_time=ticker.observed_at,
            received_at=received_at,
            is_stale=self._is_stale(ticker.observed_at, received_at),
            environment=self._environment,
        )

    async def get_candles(
        self,
        symbol: str,
        interval: str,
        *,
        start: datetime | None,
        end: datetime | None,
        limit: int,
    ) -> CandlesView:
        """Свечи из БД; без явного окна — последние `limit` свечей до now."""
        self._ensure_tracked(symbol)
        interval_ms = interval_to_ms(interval)
        received_at = self._utc_now()
        effective_end = end or received_at
        effective_start = start or effective_end - timedelta(milliseconds=interval_ms * limit)
        async with self._session_factory() as session:
            candles = await self._candles_repository(session).get_candles(
                symbol, interval, effective_start, effective_end, limit=limit
            )
        source_time = (
            candles[-1].open_time + timedelta(milliseconds=interval_ms) if candles else None
        )
        return CandlesView(
            candles=candles,
            interval=interval,
            source_time=source_time,
            received_at=received_at,
            is_stale=self._is_stale(source_time, received_at),
            environment=self._environment,
        )

    async def get_orderbook(self, symbol: str, *, depth: int) -> OrderBookView:
        """Текущая валидная копия стакана (живой снапшот REST)."""
        self._ensure_tracked(symbol)
        book = await self._gateway.orderbook_snapshot(symbol, depth=depth)
        received_at = self._utc_now()
        source_time = book.exchange_time or book.received_at
        return OrderBookView(
            orderbook=book,
            source_time=source_time,
            received_at=received_at,
            is_stale=self._is_stale(source_time, received_at),
            environment=self._environment,
        )

    async def get_trades(self, symbol: str, *, limit: int) -> TradesView:
        """Последние публичные сделки (живой REST-запрос, не архив)."""
        self._ensure_tracked(symbol)
        trades = await self._gateway.recent_trades(symbol, limit=limit)
        received_at = self._utc_now()
        source_time = max((trade.exchange_time for trade in trades), default=None)
        return TradesView(
            trades=trades,
            source_time=source_time,
            received_at=received_at,
            is_stale=source_time is None or self._is_stale(source_time, received_at),
            environment=self._environment,
        )

    # Блок exchange/status

    async def get_exchange_status(self) -> ExchangeStatusView:
        """Сводный статус: БД, REST (latency), свежесть потока worker'а."""
        received_at = self._utc_now()
        database = await self._probe_database()
        rest, latency_ms = await self._probe_rest()
        stream, source_time = await self._probe_stream(received_at)
        return ExchangeStatusView(
            environment=self._environment,
            trading_enabled=self._trading_enabled,
            database=database,
            rest=rest,
            rest_latency_ms=latency_ms,
            stream=stream,
            source_time=source_time,
            received_at=received_at,
            is_stale=stream != "live",
        )

    # Блок приватных методов

    def _ensure_tracked(self, symbol: str) -> None:
        """404 для символа вне отслеживаемого набора (фейковые данные не имитируем)."""
        if symbol not in self._symbols:
            raise NotFoundError(f"Symbol {symbol} is not tracked by the platform.")

    def _is_stale(self, source_time: datetime | None, received_at: datetime) -> bool:
        """True, когда данные старше порога актуальности или источник пуст."""
        if source_time is None:
            return True
        return (received_at - source_time) > self._stale_after

    async def _probe_database(self) -> str:
        """ok, когда тривиальный запрос к PostgreSQL проходит."""
        try:
            async with self._session_factory() as session:
                await session.execute(text("SELECT 1"))
        except Exception:
            logger.warning("⚠️ Exchange status: БД недоступна")
            return "unavailable"
        return "ok"

    async def _probe_rest(self) -> tuple[str, float | None]:
        """ok + latency_ms через живой тикер первого символа; unavailable при отказе."""
        if not self._symbols:
            return "unavailable", None
        started = time.monotonic()
        try:
            await self._gateway.ticker(self._symbols[0])
        except Exception as error:
            logger.warning("⚠️ Exchange status: REST недоступен (%s)", error)
            return "unavailable", None
        return "ok", round((time.monotonic() - started) * 1000, 3)

    async def _probe_stream(
        self, received_at: datetime
    ) -> tuple[str, datetime | None]:
        """Свежесть потока worker'а по последней свече в БД.

        live — свеча не старше порога; stale — свечи есть, но старые;
        unknown — в БД нет ни одной свечи (worker не писал / backfill не делали).
        """
        interval_ms = interval_to_ms(_STREAM_INTERVAL)
        window = received_at - (self._stale_after + timedelta(milliseconds=2 * interval_ms))
        latest: datetime | None = None
        for symbol in self._symbols:
            try:
                async with self._session_factory() as session:
                    candles = await self._candles_repository(session).get_candles(
                        symbol, _STREAM_INTERVAL, window, received_at, limit=1
                    )
            except Exception as error:
                logger.warning(
                    "⚠️ Exchange status: свечи %s недоступны (%s)", symbol, error
                )
                continue
            if candles:
                candidate = candles[-1].open_time
                latest = candidate if latest is None else max(latest, candidate)
        if latest is None:
            return "unknown", None
        if self._is_stale(latest + timedelta(milliseconds=interval_ms), received_at):
            return "stale", latest
        return "live", latest
