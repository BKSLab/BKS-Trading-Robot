"""Bounded deterministic synthetic market data; no transport or credentials exist here."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal

from src.core.clock import UtcNow, system_utc_now
from src.domain.market.intervals import interval_to_ms
from src.domain.market.models import (
    BookLevel,
    Candle,
    Instrument,
    InstrumentStatus,
    OrderBook,
    PublicTrade,
    Ticker,
)
from src.domain.trading.enums import OrderSide
from src.exceptions import DomainValidationError, NotFoundError

MAX_CANDLES = 1000
MAX_BOOK_DEPTH = 50
MAX_RECENT_TRADES = 200
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_MILLISECOND = timedelta(milliseconds=1)
_SECOND = timedelta(seconds=1)
_PRICES = {"BTCUSDT": Decimal("67000.00"), "ETHUSDT": Decimal("3500.00")}
_TICK = Decimal("0.01")


def instruments() -> list[Instrument]:
    """Shared immutable-by-copy metadata for both the preview seed and runtime."""
    return [
        Instrument(
            symbol="BTCUSDT",
            base_coin="BTC",
            quote_coin="USDT",
            tick_size=_TICK,
            min_order_qty=Decimal("0.0001"),
            min_order_amt=Decimal("5"),
            base_precision=6,
            quote_precision=8,
            status=InstrumentStatus.TRADING,
        ),
        Instrument(
            symbol="ETHUSDT",
            base_coin="ETH",
            quote_coin="USDT",
            tick_size=_TICK,
            min_order_qty=Decimal("0.001"),
            min_order_amt=Decimal("5"),
            base_precision=4,
            quote_precision=8,
            status=InstrumentStatus.TRADING,
        ),
    ]


def reference_price(symbol: str) -> Decimal:
    """Fixed scenario anchors; these are artificial values, never exchange quotes."""
    try:
        return _PRICES[symbol]
    except KeyError:
        raise NotFoundError("Symbol is not available in the offline preview.") from None


def _utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise DomainValidationError("Preview clock must be timezone aware.")
    return value.astimezone(UTC)


def _price(symbol: str, at: datetime) -> Decimal:
    # A small triangular wave avoids floats/randomness and is reproducible on restart.
    phase = int((_utc(at) - _EPOCH) // _SECOND) % 120
    triangle = phase if phase <= 60 else 120 - phase
    factor = Decimal(1) + Decimal(triangle - 30) / Decimal(30_000)
    return (reference_price(symbol) * factor).quantize(_TICK)


class PreviewMarketGateway:
    """BybitMarketGateway implementation composed only with APP_PREVIEW_MODE=true."""

    def __init__(self, *, utc_now: UtcNow = system_utc_now) -> None:
        self._utc_now = utc_now

    async def server_time(self) -> datetime:
        return _utc(self._utc_now())

    async def instruments(self, symbols: list[str]) -> list[Instrument]:
        metadata = {item.symbol: item for item in instruments()}
        if len(symbols) > len(metadata):
            raise DomainValidationError("Preview exposes two spot instruments only.")
        for symbol in symbols:
            reference_price(symbol)
        return [metadata[symbol] for symbol in symbols]

    async def ticker(self, symbol: str) -> Ticker:
        now = await self.server_time()
        base, price = reference_price(symbol), _price(symbol, now)
        half_spread = (base * Decimal("0.00001")).quantize(_TICK)
        volume = Decimal("1234.5") if symbol == "BTCUSDT" else Decimal("56789")
        return Ticker(
            symbol=symbol,
            last_price=price,
            bid1_price=price - half_spread,
            ask1_price=price + half_spread,
            high_price_24h=base * Decimal("1.02"),
            low_price_24h=base * Decimal("0.98"),
            volume_24h=volume,
            turnover_24h=volume * price,
            price_change_24h=(price - base) / base,
            observed_at=now,
        )

    async def orderbook_snapshot(self, symbol: str, depth: int = 50) -> OrderBook:
        if not 1 <= depth <= MAX_BOOK_DEPTH:
            raise DomainValidationError("Preview book depth must be between 1 and 50.")
        now = await self.server_time()
        base, price = reference_price(symbol), _price(symbol, now)
        half_spread = (base * Decimal("0.00001")).quantize(_TICK)
        price_step = Decimal("0.50") if symbol == "BTCUSDT" else Decimal("0.05")
        quantity = Decimal("0.02") if symbol == "BTCUSDT" else Decimal("0.5")
        quantity_step = Decimal("0.000001") if symbol == "BTCUSDT" else Decimal("0.0001")
        sequence = int((now - _EPOCH) // _MILLISECOND) + 1
        return OrderBook(
            symbol=symbol,
            bids=[
                BookLevel(
                    price=price - half_spread - price_step * level,
                    qty=(quantity * (1 + Decimal(level) / 10)).quantize(quantity_step),
                )
                for level in range(depth)
            ],
            asks=[
                BookLevel(
                    price=price + half_spread + price_step * level,
                    qty=(quantity * (1 + Decimal(level) / 12)).quantize(quantity_step),
                )
                for level in range(depth)
            ],
            update_id=sequence,
            sequence=sequence,
            exchange_time=now,
            received_at=now,
        )

    async def recent_trades(self, symbol: str, limit: int = 60) -> list[PublicTrade]:
        reference_price(symbol)
        if not 1 <= limit <= MAX_RECENT_TRADES:
            raise DomainValidationError("Preview trade limit must be between 1 and 200.")
        now = await self.server_time()
        second = int((now - _EPOCH) // _SECOND)
        quantum = Decimal("0.0001") if symbol == "BTCUSDT" else Decimal("0.0025")
        trades = []
        for index in range(limit):
            at = _EPOCH + _SECOND * (second - index)
            trades.append(
                PublicTrade(
                    trade_id=f"preview-{symbol}-{second - index}",
                    symbol=symbol,
                    price=_price(symbol, at),
                    qty=quantum * ((second - index) % 9 + 1),
                    side=OrderSide.BUY if (second - index) % 2 else OrderSide.SELL,
                    exchange_time=at,
                    observed_at=at,
                )
            )
        return trades

    def _candle(self, symbol: str, interval: str, opening_ms: int, now_ms: int) -> Candle:
        step = interval_to_ms(interval)
        start = _EPOCH + _MILLISECOND * opening_ms
        final_ms = min(opening_ms + step - 1, now_ms)
        opening, close = _price(symbol, start), _price(symbol, _EPOCH + _MILLISECOND * final_ms)
        samples = [opening, close]
        if final_ms - opening_ms >= 120_000:
            base = reference_price(symbol)
            samples.extend([base * Decimal("1.001"), base * Decimal("0.999")])
        else:
            # At most two turning points in the triangular price wave.
            first_turn = ((opening_ms // 60_000) + 1) * 60_000
            samples.extend(
                _price(symbol, _EPOCH + _MILLISECOND * turn)
                for turn in range(first_turn, final_ms + 1, 60_000)
            )
        high, low = max(samples), min(samples)
        elapsed = max(1, min(step, now_ms - opening_ms + 1))
        full_volume = Decimal("4.2") if symbol == "BTCUSDT" else Decimal("80")
        volume = (full_volume * Decimal(elapsed) / step).quantize(Decimal("0.000001"))
        return Candle(
            symbol=symbol,
            interval=interval,
            open_time=start,
            open=opening,
            high=high,
            low=low,
            close=close,
            volume=volume,
            turnover=volume * close,
            is_closed=opening_ms + step <= now_ms,
        )

    async def candles(self, symbol: str, interval: str, start_ms: int, end_ms: int) -> list[Candle]:
        """Synthetic OHLCV in [start,end), latest 1000 at most; never future inputs."""
        reference_price(symbol)
        step = interval_to_ms(interval)
        if start_ms < 0 or end_ms <= start_ms:
            raise DomainValidationError("Preview candles require a valid nonnegative time window.")
        now_ms = int(((await self.server_time()) - _EPOCH) // _MILLISECOND)
        end = min(end_ms, now_ms + 1)
        first = ((start_ms + step - 1) // step) * step
        if first >= end:
            return []
        last = ((end - 1) // step) * step
        first = max(first, last - (MAX_CANDLES - 1) * step)
        return [
            self._candle(symbol, interval, opening, now_ms)
            for opening in range(first, last + 1, step)
        ]
