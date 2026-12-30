"""Рыночный кэш торгового runtime из подтверждённых событий bridge (T2.10).

Полные снимки bridge не являются биржевыми дельтами: пропуски между ними
допустимы. Старые снимки не обновляют свежесть и не откатывают цены. Paper
использует здоровье этого feed; demo — отдельный heartbeat приватного WS.
"""

from collections import Counter
from collections.abc import Sequence
from datetime import datetime, timedelta
from typing import Any

from src.core.clock import UtcNow, system_utc_now
from src.domain.common import TradingEnvironment
from src.domain.events import EventChannel, PlatformEvent
from src.domain.market.models import (
    Candle,
    ConnectionState,
    ConnectionStatus,
    OrderBook,
    OrderBookUpdate,
    PublicTrade,
    Ticker,
)
from src.domain.market.orderbook import StaleOrderBookError
from src.services.market_state import MarketStateCache
from src.services.time_sync import TimeSyncError

_TRADE_CLOCK_TOLERANCE = timedelta(milliseconds=250)


class _FreshMarketCache(MarketStateCache):
    """Проверять возраст книги при чтении, даже если новые события замолчали."""

    def __init__(
        self,
        symbols: Sequence[str],
        *,
        stale_after: timedelta,
        utc_now: UtcNow,
        exchange_now: UtcNow | None = None,
        max_trades: int = 100,
    ) -> None:
        super().__init__(symbols, max_trades=max_trades)
        self.book_times: dict[str, datetime] = {}
        self.flow_epoch = utc_now()
        self._dropped_trade_through: dict[str, datetime] = {}
        self._stale_after = stale_after
        self._utc_now = utc_now
        self._exchange_now = exchange_now

    def is_current(
        self,
        source_time: datetime | None,
        *,
        allowed_future: timedelta = timedelta(0),
        exchange: bool = False,
    ) -> bool:
        try:
            now = self._exchange_now() if exchange and self._exchange_now else self._utc_now()
        except TimeSyncError:
            return False
        return source_time is not None and -allowed_future <= now - source_time <= self._stale_after

    def is_stale(self, symbol: str) -> bool:
        ticker = self.ticker(symbol)
        return (
            super().is_stale(symbol)
            or ticker is None
            or not self.is_current(ticker.observed_at)
            or not self._book_is_current(symbol)
        )

    def _book_is_current(self, symbol: str) -> bool:
        try:
            self.book_snapshot(symbol)
        except (StaleOrderBookError, KeyError):
            return False
        return True

    def book_snapshot(self, symbol: str) -> OrderBook:
        book = super().book_snapshot(symbol)
        if not self.is_current(book.received_at) or (
            book.exchange_time is not None
            and not self.is_current(book.exchange_time, exchange=True)
        ):
            raise StaleOrderBookError(f"{symbol}: runtime book is stale.")
        # book_times can use local receipt for the paper heartbeat. Preserve
        # missing engine timestamps for the stricter order admission checks.
        return book

    def flow_window_continuous(self, symbol: str, start: datetime | None) -> bool:
        dropped = self._dropped_trade_through.get(symbol)
        return (
            start is not None
            and symbol in self._states
            and start > self.flow_epoch
            and (dropped is None or start > dropped)
        )

    def trades(self, symbol: str) -> tuple[PublicTrade, ...]:
        # A buffered trade becomes visible only after its exchange timestamp.
        now = self._utc_now()
        return tuple(trade for trade in super().trades(symbol) if trade.exchange_time <= now)

    def reset_flow(self, at: datetime) -> None:
        self.flow_epoch = max(at, self.flow_epoch)
        self._dropped_trade_through.clear()
        self.clear_trades()

    def _add_trade(self, trade: PublicTrade) -> None:
        state = self._states.get(trade.symbol)
        if (
            state is not None
            and state.trades
            and len(state.trades) == state.trades.maxlen
            and trade.trade_id not in state.seen_trade_ids
        ):
            evicted = state.trades[-1].exchange_time
            previous = self._dropped_trade_through.get(trade.symbol, evicted)
            self._dropped_trade_through[trade.symbol] = max(previous, evicted)
        super()._add_trade(trade)


class RuntimeMarketFeed:
    """Синхронный observer StreamHub, не выполняющий сеть и торговые команды."""

    def __init__(
        self,
        symbols: Sequence[str],
        *,
        stale_after: timedelta,
        utc_now: UtcNow = system_utc_now,
        exchange_now: UtcNow | None = None,
        max_trades: int = 100,
    ) -> None:
        if stale_after <= timedelta(0):
            raise ValueError("stale_after must be positive.")
        self._symbols = frozenset(symbols)
        self._utc_now = utc_now
        self._cache = _FreshMarketCache(
            symbols,
            stale_after=stale_after,
            utc_now=utc_now,
            exchange_now=exchange_now,
            max_trades=max_trades,
        )
        self.cache: MarketStateCache = self._cache
        self._book_versions: dict[str, tuple[datetime, int]] = {}
        self._status_versions: dict[tuple[str, str | None], datetime] = {}
        self._private_status: dict[TradingEnvironment, ConnectionStatus] = {}
        self._book_gap_at: datetime | None = None
        self.bridge_generation = 0
        self.bridge_gap_counts: Counter[str] = Counter()

    def mark_bridge_gap(self, reason: str) -> None:
        """Fence every tracked pair when transport cannot identify the lost scope."""
        now = self._utc_now()
        self.bridge_generation += 1
        self.bridge_gap_counts[reason] += 1
        self._book_gap_at = max(now, self._book_gap_at or now)
        self._cache.reset_flow(now)
        self._cache.mark_books_stale()

    def observe(self, event: PlatformEvent[Any]) -> None:
        """Применить типизированный market/system event без отката версии."""
        payload = event.payload
        if event.type == EventChannel.SYSTEM_STATUS and isinstance(payload, ConnectionStatus):
            self._observe_status(event, payload)
            return
        if getattr(payload, "symbol", None) not in self._symbols:
            return
        if event.type == EventChannel.MARKET_ORDERBOOK and isinstance(payload, OrderBook):
            self._observe_book(event, payload)
        elif event.type == EventChannel.MARKET_TICKER and isinstance(payload, Ticker):
            current = self.cache.ticker(payload.symbol)
            if self._cache.is_current(payload.observed_at) and (
                current is None or payload.observed_at > current.observed_at
            ):
                self.cache.apply_event(event)
        elif event.type == EventChannel.MARKET_TRADE and isinstance(payload, PublicTrade):
            if (
                self._cache.is_current(
                    payload.exchange_time, allowed_future=_TRADE_CLOCK_TOLERANCE, exchange=True
                )
                and payload.exchange_time >= self._cache.flow_epoch
                and payload.observed_at >= self._cache.flow_epoch
            ):
                self.cache.apply_event(event)
        elif event.type == EventChannel.MARKET_KLINE and isinstance(payload, Candle):
            current_candle = self.cache.last_candle(payload.symbol)
            if payload.open_time <= self._utc_now() and not (
                current_candle is not None
                and current_candle.open_time == payload.open_time
                and current_candle.is_closed
            ):
                self.cache.apply_event(event)

    def last_heartbeat_at(self) -> datetime | None:
        """Paper: время фактов, только когда хотя бы одна пара действительно свежая."""
        times = []
        for symbol in self._symbols:
            ticker = self.cache.ticker(symbol)
            if ticker is not None and not self.cache.is_stale(symbol):
                times.append(min(ticker.observed_at, self._cache.book_times[symbol]))
        return max(times, default=None)

    def private_last_heartbeat_at(self, environment: TradingEnvironment) -> datetime | None:
        """Demo/testnet: только типизированный heartbeat именно нужной среды."""
        status = self._private_status.get(environment)
        if (
            status is None
            or status.state != ConnectionState.CONNECTED
            or not self._cache.is_current(status.last_message_at)
        ):
            return None
        return status.last_message_at

    def _observe_book(self, event: PlatformEvent[Any], book: OrderBook) -> None:
        source_time = book.exchange_time or book.received_at
        version = (source_time, book.update_id or book.sequence or 0)
        previous = self._book_versions.get(book.symbol)
        if (
            not self._cache.is_current(book.received_at)
            or not self._cache.is_current(source_time, exchange=book.exchange_time is not None)
            or (
                self._book_gap_at is not None
                and min(source_time, book.received_at) <= self._book_gap_at
            )
            or (previous is not None and version <= previous)
        ):
            return
        update = OrderBookUpdate(
            symbol=book.symbol,
            is_snapshot=True,
            bids=book.bids,
            asks=book.asks,
            update_id=book.update_id,
            sequence=book.sequence,
            exchange_time=book.exchange_time,
            received_at=book.received_at,
        )
        self.cache.apply_event(event.model_copy(update={"payload": update}))
        self._cache.book_times[book.symbol] = source_time
        self._book_versions[book.symbol] = version

    def _observe_status(self, event: PlatformEvent[Any], status: ConnectionStatus) -> None:
        if status.component not in {"bybit.ws.public", "bybit.ws.private"}:
            return
        if not self._cache.is_current(event.timestamp_utc):
            return
        key = (
            status.component,
            event.environment if status.component == "bybit.ws.private" else None,
        )
        previous = self._status_versions.get(key)
        if previous is not None and event.timestamp_utc <= previous:
            return
        self._status_versions[key] = event.timestamp_utc
        if status.component == "bybit.ws.public":
            previous_status = self.cache.connection_statuses().get(status.component)
            if status.state != ConnectionState.CONNECTED or (
                previous_status is None or previous_status.state != ConnectionState.CONNECTED
            ):
                self._cache.reset_flow(event.timestamp_utc)
            self.cache.update_connection(status)
            if status.state != ConnectionState.CONNECTED:
                self.cache.mark_books_stale()
        elif status.component == "bybit.ws.private" and event.environment is not None:
            self._private_status[event.environment] = status
