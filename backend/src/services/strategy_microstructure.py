"""Bounded capture of reconstructed books and trades observed by the backend."""

from collections import deque
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from src.core.clock import UtcNow, system_utc_now
from src.domain.common import UtcDatetime
from src.domain.events import EventChannel, EventSource, PlatformEvent
from src.domain.market.models import ConnectionState, ConnectionStatus, OrderBook, PublicTrade
from src.domain.strategies.orderbook_imbalance import WINDOW
from src.services.time_sync import TimeSyncError

_BOOK_RETENTION = timedelta(seconds=61)
_MAX_BOOKS = 4096
_MAX_TRADES = 20000
_MAX_CLOCK_LEAD = timedelta(milliseconds=500)


class StrategyMicrostructureWindow(BaseModel):
    """One observation of a generation, serializable for deterministic strategy replay."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    symbol: str
    as_of: UtcDatetime
    exchange_as_of: UtcDatetime | None = None
    books: tuple[OrderBook, ...] = Field(max_length=_MAX_BOOKS)
    trades: tuple[PublicTrade, ...] = Field(max_length=_MAX_TRADES)
    book_continuous: bool
    trade_continuous: bool

    @property
    def book(self) -> OrderBook | None:
        return self.books[-1] if self.books else None


@dataclass
class _SymbolBuffer:
    books: deque[OrderBook] = field(default_factory=deque)
    trades: deque[PublicTrade] = field(default_factory=deque)
    trade_ids: set[str] = field(default_factory=set)
    newest_trade_observed: datetime | None = None
    dropped_trade_through: datetime | None = None

    def evict_trade(self) -> None:
        trade = self.trades.popleft()
        self.trade_ids.discard(trade.trade_id)
        self.dropped_trade_through = max(
            trade.exchange_time, self.dropped_trade_through or trade.exchange_time
        )


class StrategyMicrostructureCollector:
    """Consume typed market events on the StreamHub observer's event loop."""

    def __init__(
        self,
        symbols: Sequence[str],
        *,
        utc_now: UtcNow = system_utc_now,
        exchange_now: UtcNow | None = None,
        max_books: int = _MAX_BOOKS,
        max_trades: int = _MAX_TRADES,
        trade_window: timedelta = WINDOW,
    ) -> None:
        if not 0 < max_books <= _MAX_BOOKS or not 0 < max_trades <= _MAX_TRADES:
            raise ValueError("Microstructure capacities exceed supported bounds.")
        if trade_window < WINDOW:
            raise ValueError("Trade retention must cover the five-second strategy window.")
        self._buffers = {symbol: _SymbolBuffer() for symbol in symbols}
        self._max_books = max_books
        self._max_trades = max_trades
        self._trade_window = trade_window
        self._trade_retention = trade_window + timedelta(seconds=1)
        self._utc_now = utc_now
        self._exchange_now = exchange_now
        self._clock_unavailable = False
        self._state: ConnectionState | None = None
        self._last_status_at: datetime | None = None
        self._gap_at: datetime | None = None

    def mark_bridge_gap(self, _reason: str, *, at: datetime | None = None) -> None:
        """Fence buffered observations when the bridge signals missing events."""
        self._reset(at if at is not None else self._utc_now())

    def _reset(self, at: datetime) -> None:
        if self._gap_at is not None and at <= self._gap_at:
            return
        self._gap_at = at
        self._buffers = {symbol: _SymbolBuffer() for symbol in self._buffers}

    def observe(self, event: PlatformEvent[Any]) -> None:
        """Receive worker-reconstructed books, public trades and public WS status."""
        payload = event.payload
        if event.type == EventChannel.SYSTEM_STATUS and isinstance(payload, ConnectionStatus):
            self._observe_status(event.timestamp_utc, payload)
            return
        if event.source != EventSource.BYBIT or self._state != ConnectionState.CONNECTED:
            return
        symbol = getattr(payload, "symbol", None)
        if not isinstance(symbol, str) or symbol not in self._buffers:
            return
        if event.type not in {EventChannel.MARKET_ORDERBOOK, EventChannel.MARKET_TRADE}:
            return
        offset = timedelta(0)
        if self._exchange_now is not None:
            local = self._utc_now()
            try:
                offset = self._exchange_now() - local
            except TimeSyncError:
                if not self._clock_unavailable:
                    self._reset(local)
                    self._clock_unavailable = True
                return
            if self._clock_unavailable:
                self._reset(local)
                self._clock_unavailable = False
        buffer = self._buffers[symbol]
        if event.type == EventChannel.MARKET_ORDERBOOK and isinstance(payload, OrderBook):
            self._observe_book(buffer, payload, offset)
        elif event.type == EventChannel.MARKET_TRADE and isinstance(payload, PublicTrade):
            self._observe_trade(buffer, payload, offset)

    def _observe_status(self, at: datetime, status: ConnectionStatus) -> None:
        if status.component != "bybit.ws.public" or (
            self._last_status_at is not None and at <= self._last_status_at
        ):
            return
        self._last_status_at = at
        if self._state != status.state:
            self._reset(at)
        self._state = status.state

    def _observe_book(self, buffer: _SymbolBuffer, book: OrderBook, offset: timedelta) -> None:
        source_time = book.exchange_time or book.received_at + offset
        if (
            self._gap_at is not None and min(source_time - offset, book.received_at) <= self._gap_at
        ) or source_time - (book.received_at + offset) > _MAX_CLOCK_LEAD:
            return
        previous = buffer.books[-1] if buffer.books else None
        if previous is not None:
            previous_time = previous.exchange_time or previous.received_at + offset
            if source_time < previous_time or book.received_at < previous.received_at:
                return
            update, last_update = book.update_id, previous.update_id
            snapshot = book.update_id == 1 or book.is_snapshot is True
            if (
                update == last_update
                and book.sequence == previous.sequence
                and source_time == previous_time
                and book.received_at == previous.received_at
            ):
                return
            if snapshot:
                buffer.books.clear()
            elif update is not None and update == last_update:
                return
            elif update is not None and last_update is not None and update != last_update + 1:
                # Another complete book can seed a fresh window after a detected loss.
                buffer.books.clear()
            elif (
                book.sequence is not None
                and previous.sequence is not None
                and book.sequence < previous.sequence
            ):
                buffer.books.clear()
        buffer.books.append(book)
        cutoff = source_time - _BOOK_RETENTION
        while (
            len(buffer.books) > self._max_books
            or (buffer.books[0].exchange_time or buffer.books[0].received_at + offset) < cutoff
        ):
            buffer.books.popleft()

    def _observe_trade(self, buffer: _SymbolBuffer, trade: PublicTrade, offset: timedelta) -> None:
        if (
            (
                self._gap_at is not None
                and min(trade.exchange_time - offset, trade.observed_at) <= self._gap_at
            )
            or trade.exchange_time - (trade.observed_at + offset) > _MAX_CLOCK_LEAD
            or trade.trade_id in buffer.trade_ids
        ):
            return
        newest = max(trade.observed_at, buffer.newest_trade_observed or trade.observed_at)
        buffer.newest_trade_observed = newest
        cutoff = newest - self._trade_retention
        if trade.observed_at < cutoff:
            return
        buffer.trades.append(trade)
        buffer.trade_ids.add(trade.trade_id)
        while len(buffer.trades) > self._max_trades or buffer.trades[0].observed_at < cutoff:
            buffer.evict_trade()

    def snapshot(
        self,
        symbol: str,
        as_of: datetime,
        *,
        trade_window: timedelta = WINDOW,
        exchange_as_of: datetime | None = None,
    ) -> StrategyMicrostructureWindow:
        """Capture the ordered market inputs actually available by `as_of`."""
        if not timedelta(0) < trade_window <= self._trade_window:
            raise ValueError("Requested trade window exceeds retention or is not positive.")
        buffer = self._buffers[symbol]
        if self._exchange_now is not None and (exchange_as_of is None or self._clock_unavailable):
            return StrategyMicrostructureWindow(
                symbol=symbol,
                as_of=as_of,
                books=(),
                trades=(),
                book_continuous=False,
                trade_continuous=False,
            )
        exchange_cutoff = exchange_as_of or as_of
        offset = exchange_cutoff - as_of
        start = as_of - trade_window
        exchange_start = exchange_cutoff - trade_window
        books = tuple(
            book
            for book in buffer.books
            if exchange_cutoff - _BOOK_RETENTION
            <= (book.exchange_time or book.received_at + offset)
            <= exchange_cutoff
            and book.received_at <= as_of
        )
        trades = tuple(
            sorted(
                (
                    trade
                    for trade in buffer.trades
                    if exchange_start < trade.exchange_time <= exchange_cutoff
                    and trade.observed_at <= as_of
                ),
                key=lambda trade: (trade.exchange_time, trade.observed_at),
            )
        )
        connected = self._state == ConnectionState.CONNECTED and self._gap_at is not None
        start_after_gap = self._gap_at is not None and start >= self._gap_at
        dropped_through = buffer.dropped_trade_through
        tape_retained = dropped_through is None or dropped_through <= exchange_start
        return StrategyMicrostructureWindow(
            symbol=symbol,
            as_of=as_of,
            exchange_as_of=exchange_as_of,
            books=books,
            trades=trades,
            book_continuous=connected and bool(books),
            trade_continuous=connected and start_after_gap and tape_retained,
        )
