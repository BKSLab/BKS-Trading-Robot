"""Local order book engine: snapshot/delta application with gap detection.

Protocol rules (Bybit-спека §5.1, ADR-0002 §2):
- `snapshot` (or `u=1`, a service-restart reset) replaces the whole book;
- `delta` carries absolute sizes per price level; size 0 deletes the level;
- `u` must continue as `last_u + 1` — any skip means missed data, so the
  book goes `stale` and stays unusable until the next fresh snapshot.
"""

from datetime import datetime
from decimal import Decimal

from src.domain.market.models import BookLevel, OrderBook, OrderBookUpdate
from src.exceptions import DomainError, DomainValidationError


class OrderBookGapError(DomainError):
    """Delta sequence broke; the book is stale until the next snapshot."""


class StaleOrderBookError(DomainError):
    """The book is stale (no data yet, sequence gap, or forced reset)."""


class LocalOrderBook:
    """Maintains the local copy of one symbol's order book from WS updates."""

    def __init__(self, symbol: str, *, max_depth: int = 50) -> None:
        self._symbol = symbol
        self._max_depth = max_depth
        self._bids: dict[Decimal, Decimal] = {}
        self._asks: dict[Decimal, Decimal] = {}
        self._last_update_id: int | None = None
        self._last_sequence: int | None = None
        self._received_at: datetime | None = None
        self._exchange_time: datetime | None = None
        self._stale = True  # no data yet

    @property
    def symbol(self) -> str:
        return self._symbol

    @property
    def is_stale(self) -> bool:
        """True while the book must not be used for decisions."""
        return self._stale

    @property
    def last_update_id(self) -> int | None:
        return self._last_update_id

    @property
    def received_at(self) -> datetime | None:
        return self._received_at

    def force_stale(self) -> None:
        """Пометить книгу stale без потери данных (разрыв потока, T1.9).

        Данные остаются для диагностики, но snapshot()/apply(delta) отказывают,
        пока следующий снапшот не восстановит книгу.
        """
        self._stale = True

    def apply(self, update: OrderBookUpdate) -> None:
        """Apply one WS update; raises OrderBookGapError on a sequence gap."""
        if update.symbol != self._symbol:
            raise DomainValidationError(
                f"Order book update for {update.symbol} cannot feed the {self._symbol} book."
            )
        if update.is_snapshot or update.update_id == 1:
            self._reset(update)
            return
        if self._stale or self._last_update_id is None:
            self._stale = True
            raise StaleOrderBookError(
                f"{self._symbol}: delta while stale (or before any snapshot); "
                "waiting for a snapshot."
            )
        if update.update_id is None or update.update_id != self._last_update_id + 1:
            self._stale = True
            raise OrderBookGapError(
                f"{self._symbol}: update id gap (expected {self._last_update_id + 1}, "
                f"got {update.update_id}); stale until the next snapshot."
            )
        self._apply_levels(self._bids, update.bids)
        self._apply_levels(self._asks, update.asks)
        self._last_update_id = update.update_id
        self._last_sequence = update.sequence
        self._received_at = update.received_at
        self._exchange_time = update.exchange_time
        self._trim()

    def snapshot(self) -> OrderBook:
        """Current book as an invariant-checked model; forbidden when stale."""
        if self._stale or self._received_at is None:
            raise StaleOrderBookError(
                f"{self._symbol}: order book is stale; do not use it for decisions."
            )
        return OrderBook(
            symbol=self._symbol,
            bids=self._sorted_levels(self._bids, reverse=True),
            asks=self._sorted_levels(self._asks, reverse=False),
            update_id=self._last_update_id,
            sequence=self._last_sequence,
            exchange_time=self._exchange_time,
            received_at=self._received_at,
        )

    def _reset(self, update: OrderBookUpdate) -> None:
        self._bids = {level.price: level.qty for level in update.bids if level.qty > 0}
        self._asks = {level.price: level.qty for level in update.asks if level.qty > 0}
        self._last_update_id = update.update_id
        self._last_sequence = update.sequence
        self._received_at = update.received_at
        self._exchange_time = update.exchange_time
        self._stale = False
        self._trim()

    def _apply_levels(self, side: dict[Decimal, Decimal], levels: list[BookLevel]) -> None:
        for level in levels:
            if level.qty == 0:
                side.pop(level.price, None)
            else:
                side[level.price] = level.qty

    def _trim(self) -> None:
        self._bids = self._top(self._bids, reverse=True)
        self._asks = self._top(self._asks, reverse=False)

    def _top(self, side: dict[Decimal, Decimal], *, reverse: bool) -> dict[Decimal, Decimal]:
        levels = self._sorted_levels(side, reverse=reverse)[: self._max_depth]
        return {level.price: level.qty for level in levels}

    @staticmethod
    def _sorted_levels(side: dict[Decimal, Decimal], *, reverse: bool) -> list[BookLevel]:
        return [
            BookLevel(price=price, qty=qty) for price, qty in sorted(side.items(), reverse=reverse)
        ]
