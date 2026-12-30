"""Market domain models: instruments, quotes, candles, trades, order book.

All monetary values are Decimal and serialize to strings; all timestamps are
UTC-aware (see `src/domain/common.py`).
"""

from datetime import datetime, timedelta
from decimal import Decimal
from enum import StrEnum
from typing import Any, cast

from pydantic import (
    BaseModel,
    Field,
    SerializerFunctionWrapHandler,
    model_serializer,
    model_validator,
)

from src.core.clock import system_utc_now
from src.domain.common import UtcDatetime, WireDecimal
from src.domain.trading.enums import OrderSide


class InstrumentStatus(StrEnum):
    """Instrument trading status (Bybit `status` wire values)."""

    TRADING = "Trading"
    PRE_LAUNCH = "PreLaunch"
    SETTLING = "Settling"
    CLOSED = "Closed"
    PRE_CLOSED = "PreClosed"


class ConnectionState(StrEnum):
    """Connectivity state of a long-lived external connection."""

    CONNECTED = "CONNECTED"
    DEGRADED = "DEGRADED"
    STALE = "STALE"
    DISCONNECTED = "DISCONNECTED"


class Instrument(BaseModel):
    """Spot instrument metadata from instruments-info (cached by the platform)."""

    symbol: str = Field(description="Unified symbol, e.g. BTCUSDT.", examples=["BTCUSDT"])
    base_coin: str = Field(description="Base asset.", examples=["BTC"])
    quote_coin: str = Field(description="Quote asset.", examples=["USDT"])
    tick_size: WireDecimal = Field(
        description="Price step (priceFilter.tickSize).", examples=["0.01"]
    )
    min_order_qty: WireDecimal = Field(
        description="Minimum order quantity (lotSizeFilter.minOrderQty).", examples=["0.0001"]
    )
    max_order_qty: WireDecimal | None = Field(
        default=None, description="Maximum order quantity (lotSizeFilter.maxOrderQty)."
    )
    min_order_amt: WireDecimal = Field(
        description="Minimum order notional in quote currency (lotSizeFilter.minOrderAmt).",
        examples=["5"],
    )
    max_order_amt: WireDecimal | None = Field(
        default=None, description="Maximum order notional (lotSizeFilter.maxOrderAmt)."
    )
    base_precision: int = Field(
        description="Decimal precision of base quantity (lotSizeFilter.basePrecision).",
        examples=["8"],
    )
    quote_precision: int = Field(
        description="Decimal precision of quote amount (lotSizeFilter.quotePrecision).",
        examples=["8"],
    )
    status: InstrumentStatus = Field(description="Instrument trading status.")


class Ticker(BaseModel):
    """Best-known ticker snapshot for one symbol."""

    symbol: str = Field(examples=["BTCUSDT"])
    last_price: WireDecimal = Field(examples=["65000.12"])
    bid1_price: WireDecimal | None = Field(default=None, description="Best bid at snapshot time.")
    ask1_price: WireDecimal | None = Field(default=None, description="Best ask at snapshot time.")
    high_price_24h: WireDecimal = Field(description="24h high.")
    low_price_24h: WireDecimal = Field(description="24h low.")
    volume_24h: WireDecimal = Field(description="24h traded base volume.")
    turnover_24h: WireDecimal = Field(description="24h traded quote volume.")
    price_change_24h: WireDecimal = Field(
        description="24h price change as a fraction (0.01 = +1%).", examples=["-0.0156"]
    )
    observed_at: UtcDatetime = Field(description="When the platform observed the tick (UTC).")


class Candle(BaseModel):
    """OHLCV candle; `is_closed` mirrors the Bybit `confirm` flag."""

    symbol: str = Field(examples=["BTCUSDT"])
    interval: str = Field(description="Kline interval, e.g. 1, 5, 15, 60.", examples=["1"])
    open_time: UtcDatetime = Field(description="Candle open time (UTC).")
    open: WireDecimal
    high: WireDecimal
    low: WireDecimal
    close: WireDecimal
    volume: WireDecimal = Field(description="Traded base volume.")
    turnover: WireDecimal | None = Field(default=None, description="Traded quote volume.")
    is_closed: bool = Field(default=False, description="True when the candle is finalized.")


class PublicTrade(BaseModel):
    """Single public execution (taker side) from the publicTrade stream."""

    trade_id: str = Field(description="Exchange trade id (deduplication key).")
    symbol: str = Field(examples=["BTCUSDT"])
    price: WireDecimal
    qty: WireDecimal
    side: OrderSide = Field(description="Taker side of the trade.")
    exchange_time: UtcDatetime = Field(description="Exchange trade timestamp (UTC).")
    observed_at: UtcDatetime = Field(description="Platform receive timestamp (UTC).")


class BookLevel(BaseModel):
    """One order book level: absolute price and size."""

    price: WireDecimal
    qty: WireDecimal


class OrderBook(BaseModel):
    """Local order book snapshot with derived metrics.

    Level ordering is an invariant: bids descending, asks ascending — a
    violation means a mapper/book-build bug and must fail fast.
    """

    symbol: str = Field(examples=["BTCUSDT"])
    bids: list[BookLevel]
    asks: list[BookLevel]
    update_id: int | None = Field(
        default=None, description="Bybit `u` (update id); 1 = full reset."
    )
    sequence: int | None = Field(default=None, description="Bybit `seq` (cross-sequence).")
    exchange_time: UtcDatetime | None = Field(
        default=None, description="Matching-engine time `cts` when known (UTC)."
    )
    received_at: UtcDatetime = Field(description="Platform receive timestamp (UTC).")
    is_snapshot: bool | None = Field(default=None, description="A full exchange WS snapshot.")

    @model_serializer(mode="wrap")
    def omit_unknown_snapshot(  # type: ignore[no-untyped-def]
        self, handler: SerializerFunctionWrapHandler
    ):
        """Retain the historical wire shape when the reset marker is absent."""
        # A return annotation makes Pydantic replace the book's schema with a generic dict.
        payload = cast(dict[str, Any], handler(self))
        if self.is_snapshot is None:
            payload.pop("is_snapshot", None)
        return payload

    @model_validator(mode="after")
    def validate_level_ordering(self) -> "OrderBook":
        """Bids descending, asks ascending; empty side is allowed (partial book)."""
        if any(self.bids[i].price < self.bids[i + 1].price for i in range(len(self.bids) - 1)):
            raise ValueError("Bids must be sorted by price descending.")
        if any(self.asks[i].price > self.asks[i + 1].price for i in range(len(self.asks) - 1)):
            raise ValueError("Asks must be sorted by price ascending.")
        return self

    @property
    def best_bid(self) -> BookLevel | None:
        """Top bid level, None when the bid side is empty."""
        return self.bids[0] if self.bids else None

    @property
    def best_ask(self) -> BookLevel | None:
        """Top ask level, None when the ask side is empty."""
        return self.asks[0] if self.asks else None

    @property
    def spread(self) -> Decimal | None:
        """best_ask - best_bid; None when a side is empty."""
        if self.best_bid is None or self.best_ask is None:
            return None
        return self.best_ask.price - self.best_bid.price

    @property
    def spread_bps(self) -> Decimal | None:
        """Spread in basis points relative to mid price; None when unavailable."""
        spread = self.spread
        mid = self.mid_price
        if spread is None or mid is None or mid == 0:
            return None
        return spread * Decimal(10_000) / mid

    @property
    def mid_price(self) -> Decimal | None:
        """Mid price; None when a side is empty."""
        if self.best_bid is None or self.best_ask is None:
            return None
        return (self.best_ask.price + self.best_bid.price) / Decimal(2)

    def imbalance(self, depth: int) -> Decimal | None:
        """Volume imbalance over the top `depth` levels: (bid - ask) / (bid + ask).

        +1 = only bids, -1 = only asks, 0 = balanced; None when both sides
        are empty within the depth.
        """
        bid_volume = sum((level.qty for level in self.bids[:depth]), Decimal(0))
        ask_volume = sum((level.qty for level in self.asks[:depth]), Decimal(0))
        total = bid_volume + ask_volume
        if total == 0:
            return None
        return (bid_volume - ask_volume) / total

    def age(self, now: datetime) -> timedelta:
        """Age of the snapshot relative to `now` (both UTC-aware)."""
        return now - self.received_at

    def is_stale(self, max_age: timedelta, now: datetime | None = None) -> bool:
        """True when the snapshot is older than `max_age`.

        `now` is injectable for tests; production callers pass the injected
        clock or leave None to use the system UTC clock.
        """
        reference = now if now is not None else system_utc_now()
        return self.age(reference) > max_age


class OrderBookUpdate(BaseModel):
    """One orderbook WS message (snapshot or delta) for the market.orderbook channel.

    Unlike `OrderBook` (a complete, invariant-checked book), an update carries
    only the levels present in the message — for deltas this is a partial,
    not necessarily sorted set applied by price key (engine: T1.4).
    """

    symbol: str = Field(examples=["BTCUSDT"])
    is_snapshot: bool = Field(description="True for full snapshots, False for deltas.")
    bids: list[BookLevel] = Field(description="Levels as received; size 0 deletes the level.")
    asks: list[BookLevel] = Field(description="Levels as received; size 0 deletes the level.")
    update_id: int | None = Field(default=None, description="Bybit `u`; 1 = full reset.")
    sequence: int | None = Field(default=None, description="Bybit `seq` (cross-sequence).")
    exchange_time: UtcDatetime | None = Field(
        default=None, description="Matching-engine time `cts` when known (UTC)."
    )
    received_at: UtcDatetime = Field(description="Platform receive timestamp (UTC).")


class OrderBookMetrics(BaseModel):
    """Компактная агрегированная запись состояния стакана для хранения.

    Хранятся только производные метрики, не сырые уровни: таблица остаётся
    маленькой при высокой частоте обновлений, retention-политика задаётся
    настройкой (T1.5). Поля зеркалят derived-свойства `OrderBook`.
    """

    symbol: str = Field(examples=["BTCUSDT"])
    received_at: UtcDatetime = Field(description="Platform receive timestamp (UTC).")
    best_bid_price: WireDecimal | None = Field(
        default=None, description="Best bid at snapshot time."
    )
    best_ask_price: WireDecimal | None = Field(
        default=None, description="Best ask at snapshot time."
    )
    mid_price: WireDecimal | None = Field(
        default=None, description="Mid price; None when a side is empty."
    )
    spread_bps: WireDecimal | None = Field(
        default=None, description="Spread in basis points relative to mid price."
    )
    imbalance: WireDecimal | None = Field(
        default=None, description="Volume imbalance over the top levels: (bid - ask) / (bid + ask)."
    )
    update_id: int | None = Field(default=None, description="Bybit `u` of the source snapshot.")

    @classmethod
    def from_order_book(cls, book: "OrderBook", *, depth: int) -> "OrderBookMetrics":
        """Build a compact record from a full, invariant-checked book snapshot."""
        best_bid = book.best_bid
        best_ask = book.best_ask
        return cls(
            symbol=book.symbol,
            received_at=book.received_at,
            best_bid_price=best_bid.price if best_bid else None,
            best_ask_price=best_ask.price if best_ask else None,
            mid_price=book.mid_price,
            spread_bps=book.spread_bps,
            imbalance=book.imbalance(depth),
            update_id=book.update_id,
        )


class ConnectionStatus(BaseModel):
    """Observed state of one long-lived connection (WS/REST feed)."""

    component: str = Field(
        description="Connection name, e.g. bybit.ws.public.", examples=["bybit.ws.public"]
    )
    state: ConnectionState
    last_message_at: UtcDatetime | None = Field(
        default=None, description="Last received message time (UTC)."
    )
    detail: str | None = Field(default=None, description="Human-readable detail, no secrets.")
