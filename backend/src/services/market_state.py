"""Оперативный снапшот рынка в памяти с восстановлением из БД/REST (T1.6).

`MarketStateCache` — единое актуальное состояние по каждой паре: тикер,
локальная книга заявок (движок T1.4), последние сделки и последняя свеча,
плюс статусы подключений. До первого живого события или восстановленного
снимка состояние помечено stale и для решений не используется.

`MarketStateRestore` поднимает стартовую картину конкурентно по символам
(REST: тикер + снапшот стакана; БД: последние свечи из CandleRepository)
и не блокирует старт worker'а — вызывается отдельной задачей. Восстановленные
данные не перетирают уже живые: применяются только в пустые слоты.
"""

import asyncio
import logging
from collections import deque
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.core.clock import UtcNow, system_utc_now
from src.domain.events import EventChannel, PlatformEvent
from src.domain.market.intervals import interval_to_ms
from src.domain.market.models import (
    Candle,
    ConnectionStatus,
    OrderBook,
    OrderBookUpdate,
    PublicTrade,
    Ticker,
)
from src.domain.market.orderbook import (
    LocalOrderBook,
    OrderBookGapError,
    StaleOrderBookError,
)
from src.services.ports.bybit import BybitMarketGateway
from src.services.ports.market_data import CandleRepository

logger = logging.getLogger(__name__)

CandleRepositoryFactory = Callable[[AsyncSession], CandleRepository]

# Консервативный лимит конкурентности restore: те же 600 запросов / 5 с / IP.
_MAX_RESTORE_CONCURRENCY = 3


@dataclass
class SymbolMarketState:
    """Состояние одной пары: тикер, книга, последние сделки, последняя свеча."""

    book: LocalOrderBook
    trades: deque[PublicTrade]
    ticker: Ticker | None = None
    last_candle: Candle | None = None
    seen_trade_ids: set[str] = field(default_factory=set)


@dataclass
class RestoreSummary:
    """Итоги восстановления: что заполнено по символам и где были ошибки."""

    tickers: list[str] = field(default_factory=list)
    books: list[str] = field(default_factory=list)
    candles_read: dict[str, int] = field(default_factory=dict)
    failures: dict[str, str] = field(default_factory=dict)


class MarketStateCache:
    """In-memory снапшот рынка; обновляется событиями WS и данными restore."""

    def __init__(
        self,
        symbols: Sequence[str],
        *,
        max_trades: int = 100,
    ) -> None:
        self._states = {
            symbol: SymbolMarketState(
                book=LocalOrderBook(symbol),
                trades=deque(maxlen=max_trades),
            )
            for symbol in symbols
        }
        self._connections: dict[str, ConnectionStatus] = {}

    # Блок чтения состояния

    def symbols(self) -> list[str]:
        """Отслеживаемые символы."""
        return list(self._states)

    def ticker(self, symbol: str) -> Ticker | None:
        """Последний известный тикер пары; None до первого события."""
        state = self._states.get(symbol)
        return state.ticker if state else None

    def book_snapshot(self, symbol: str) -> OrderBook:
        """Текущая локальная книга; StaleOrderBookError, пока книга неживая."""
        state = self._require(symbol)
        return state.book.snapshot()

    def book_is_stale(self, symbol: str) -> bool:
        """True, пока книга не восстановлена (нет снапшота или был разрыв)."""
        state = self._states.get(symbol)
        return state is None or state.book.is_stale

    def trades(self, symbol: str) -> tuple[PublicTrade, ...]:
        """Последние сделки пары от новых к старым (глубина — max_trades)."""
        state = self._require(symbol)
        return tuple(state.trades)

    def flow_window_continuous(self, symbol: str, start: datetime | None) -> bool | None:
        """Only sources that track delivery can certify the flow window."""
        return None

    def clear_trades(self) -> None:
        """A disconnected stream cannot establish a continuous order-flow window."""
        for state in self._states.values():
            state.trades.clear()
            state.seen_trade_ids.clear()

    def last_candle(self, symbol: str) -> Candle | None:
        """Последняя известная свеча пары (живая или восстановленная)."""
        state = self._states.get(symbol)
        return state.last_candle if state else None

    def is_stale(self, symbol: str) -> bool:
        """True, пока нет тикера или книга неживая — пара непригодна для решений."""
        state = self._states.get(symbol)
        if state is None:
            return True
        return state.ticker is None or state.book.is_stale

    def connection_statuses(self) -> dict[str, ConnectionStatus]:
        """Статусы подключений по компонентам (bybit.ws.public и др.)."""
        return dict(self._connections)

    # Блок обновления событиями WS

    def apply_event(self, event: PlatformEvent[Any]) -> None:
        """Применить событие WS к снапшоту; неизвестные каналы игнорируются.

        Разрыв последовательности стакана помечает книгу stale: восстановит
        следующий снапшот (движок T1.4), до этого книга для решений недоступна.
        """
        payload = event.payload
        if event.type == EventChannel.MARKET_TICKER and isinstance(payload, Ticker):
            self._set_ticker(payload)
        elif event.type == EventChannel.MARKET_TRADE and isinstance(payload, PublicTrade):
            self._add_trade(payload)
        elif event.type == EventChannel.MARKET_KLINE and isinstance(payload, Candle):
            self._set_candle(payload)
        elif event.type == EventChannel.MARKET_ORDERBOOK and isinstance(payload, OrderBookUpdate):
            self._apply_book_update(payload)

    # Блок восстановленных данных (только в пустые слоты)

    def apply_restored(
        self,
        symbol: str,
        *,
        ticker: Ticker | None = None,
        book: OrderBook | None = None,
        candles: Sequence[Candle] = (),
    ) -> None:
        """Заполнить состояние данными restore, не перетирая живые данные.

        Тикер применяется, только если живого ещё нет; книга — только если
        stale (иначе живой поток уже дальше восстановленного снимка).
        """
        state = self._states.get(symbol)
        if state is None:
            return
        if ticker is not None and state.ticker is None:
            self._set_ticker(ticker)
        if book is not None and state.book.is_stale:
            self._apply_book_update(
                OrderBookUpdate(
                    symbol=symbol,
                    is_snapshot=True,
                    bids=list(book.bids),
                    asks=list(book.asks),
                    update_id=book.update_id,
                    sequence=book.sequence,
                    exchange_time=book.exchange_time,
                    received_at=book.received_at,
                )
            )
        for candle in candles:
            self._set_candle(candle)

    def update_connection(self, status: ConnectionStatus) -> None:
        """Записать статус подключения компонента."""
        self._connections[status.component] = status

    def mark_books_stale(self) -> None:
        """Пометить все книги stale (разрыв потока, T1.9).

        Живой поток всегда выдаёт снапшот после переподписки, поэтому книги
        восстанавливаются сами; до этого момента снапшоты для решений недоступны.
        """
        for state in self._states.values():
            state.book.force_stale()

    # Блок приватных методов

    def _require(self, symbol: str) -> SymbolMarketState:
        """Состояние пары или KeyError для символа вне набора."""
        try:
            return self._states[symbol]
        except KeyError:
            raise KeyError(f"Symbol {symbol} is not tracked by the cache.") from None

    def _set_ticker(self, ticker: Ticker) -> None:
        state = self._states.get(ticker.symbol)
        if state is not None:
            state.ticker = ticker

    def _add_trade(self, trade: PublicTrade) -> None:
        state = self._states.get(trade.symbol)
        if state is None:
            return
        if trade.trade_id in state.seen_trade_ids:
            return  # дубликат события: состояние не меняется (T1.9)
        state.trades.appendleft(trade)
        state.seen_trade_ids.add(trade.trade_id)
        maxlen = state.trades.maxlen
        if maxlen and len(state.seen_trade_ids) > maxlen * 2:
            # Окно ид немного шире буфера сделок: без потери дедупликации
            # на границе eviction держим только ид реально живых записей.
            state.seen_trade_ids = {item.trade_id for item in state.trades}

    def _set_candle(self, candle: Candle) -> None:
        state = self._states.get(candle.symbol)
        if state is None:
            return
        current = state.last_candle
        if current is None or candle.open_time >= current.open_time:
            state.last_candle = candle

    def _apply_book_update(self, update: OrderBookUpdate) -> None:
        state = self._states.get(update.symbol)
        if state is None:
            return
        try:
            state.book.apply(update)
        except (StaleOrderBookError, OrderBookGapError) as error:
            # Штатно: ждём снапшот, книга восстановится сама (T1.4).
            logger.warning("⚠️ Market state: книга %s (%s)", update.symbol, error)


class MarketStateRestore:
    """Стартовое восстановление кэша: REST (тикер/стакан) + БД (свечи)."""

    def __init__(
        self,
        gateway: BybitMarketGateway,
        session_factory: async_sessionmaker[AsyncSession],
        candles_repository: CandleRepositoryFactory,
        *,
        interval: str = "1",
        candle_limit: int = 60,
        utc_now: UtcNow = system_utc_now,
    ) -> None:
        self._gateway = gateway
        self._session_factory = session_factory
        self._candles_repository = candles_repository
        self._interval = interval
        self._candle_limit = candle_limit
        self._utc_now = utc_now
        self._semaphore = asyncio.Semaphore(_MAX_RESTORE_CONCURRENCY)

    async def restore(self, cache: MarketStateCache, symbols: Sequence[str]) -> RestoreSummary:
        """Восстановить кэш по символам; частичный отказ не роняет остальных.

        Выполняется как отдельная задача: старт worker'а не ждёт её завершения,
        stale-флаги снимаются по мере применения данных.
        """
        summary = RestoreSummary()

        async def _one(symbol: str) -> tuple[str, Exception | None]:
            try:
                async with self._semaphore:
                    await self._restore_symbol(cache, symbol, summary)
                return symbol, None
            except Exception as error:  # собираем ошибки по-символьно
                return symbol, error

        results = await asyncio.gather(*(_one(symbol) for symbol in symbols))
        for symbol, error in results:
            if error is not None:
                summary.failures[symbol] = str(error)
                logger.warning("⚠️ Market state restore: %s пропущен (%s)", symbol, error)
        restored = len(symbols) - len(summary.failures)
        logger.info(
            "✅ Market state restore: восстановлено %s из %s символов",
            restored,
            len(symbols),
        )
        return summary

    async def _restore_symbol(
        self, cache: MarketStateCache, symbol: str, summary: RestoreSummary
    ) -> None:
        """Один символ: тикер и книга из REST, свечи из БД (параллельно)."""
        candles_end = self._utc_now() + timedelta(milliseconds=interval_to_ms(self._interval))
        candles_start = candles_end - timedelta(
            milliseconds=interval_to_ms(self._interval) * self._candle_limit
        )

        async def _load_candles() -> list[Candle]:
            async with self._session_factory() as session:
                return await self._candles_repository(session).get_candles(
                    symbol, self._interval, candles_start, candles_end
                )

        ticker, book, candles = await asyncio.gather(
            self._gateway.ticker(symbol),
            self._gateway.orderbook_snapshot(symbol),
            _load_candles(),
        )
        cache.apply_restored(symbol, ticker=ticker, book=book, candles=candles)
        summary.tickers.append(symbol)
        summary.books.append(symbol)
        summary.candles_read[symbol] = len(candles)
        logger.info(
            "💾 Market state restore: %s (тикер, книга, свечей=%s)",
            symbol,
            len(candles),
        )
