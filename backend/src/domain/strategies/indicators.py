"""Indicators for chronologically ordered, closed market data."""

from collections.abc import Sequence
from decimal import Decimal
from itertools import pairwise

from src.domain.market.models import Candle

ZERO = Decimal(0)
ONE = Decimal(1)
HUNDRED = Decimal(100)

type DecimalSeries = tuple[Decimal | None, ...]


def _smooth(values: Sequence[Decimal], period: int, *, wilder: bool) -> DecimalSeries:
    if period < 1:
        raise ValueError("Indicator period must be positive")
    if len(values) < period:
        return (None,) * len(values)
    current = sum(values[:period], ZERO) / period
    series: list[Decimal | None] = [None] * (period - 1) + [current]
    alpha = Decimal(2) / (period + 1)
    for value in values[period:]:
        if wilder:
            current = (current * (period - 1) + value) / period
        else:
            current = alpha * value + (ONE - alpha) * current
        series.append(current)
    return tuple(series)


def ema(values: Sequence[Decimal], period: int) -> DecimalSeries:
    """EMA aligned with the input values, seeded by the first period's mean."""
    return _smooth(values, period, wilder=False)


def atr(candles: Sequence[Candle], period: int = 14) -> DecimalSeries:
    """Wilder ATR. The first true range is high minus low without a prior close."""
    true_ranges: list[Decimal] = []
    previous_close: Decimal | None = None
    for candle in candles:
        true_range = candle.high - candle.low
        if previous_close is not None:
            true_range = max(
                true_range, abs(candle.high - previous_close), abs(candle.low - previous_close)
            )
        true_ranges.append(true_range)
        previous_close = candle.close
    return _smooth(true_ranges, period, wilder=True)


def rsi(values: Sequence[Decimal], period: int = 14) -> DecimalSeries:
    """Wilder RSI seeded by the first period's price changes."""
    changes = [right - left for left, right in pairwise(values)]
    gains = _smooth([max(change, ZERO) for change in changes], period, wilder=True)
    losses = _smooth([max(-change, ZERO) for change in changes], period, wilder=True)
    result: list[Decimal | None] = [None] if values else []
    for gain, loss in zip(gains, losses, strict=True):
        if gain is None or loss is None:
            result.append(None)
        elif loss == ZERO:
            result.append(HUNDRED if gain > ZERO else Decimal(50))
        else:
            result.append(HUNDRED - HUNDRED / (ONE + gain / loss))
    return tuple(result)


def rvol(volumes: Sequence[Decimal], period: int = 20) -> DecimalSeries:
    """Each volume divided by the mean over the preceding period."""
    if period < 1:
        raise ValueError("Indicator period must be positive")
    window_sum = ZERO
    result: list[Decimal | None] = []
    for index, volume in enumerate(volumes):
        result.append(
            volume / (window_sum / period) if index >= period and window_sum > 0 else None
        )
        window_sum += volume
        if index >= period:
            window_sum -= volumes[index - period]
    return tuple(result)


def rolling_vwap(candles: Sequence[Candle], period: int = 240) -> DecimalSeries:
    """Trailing quote turnover per unit of base volume, including the current candle."""
    if period < 1:
        raise ValueError("Indicator period must be positive")
    volume_sum = turnover_sum = ZERO
    unavailable = 0
    result: list[Decimal | None] = []
    for index, candle in enumerate(candles):
        volume_sum += candle.volume
        turnover_sum += candle.turnover or ZERO
        unavailable += candle.turnover is None and candle.volume > ZERO
        if index >= period:
            leaving = candles[index - period]
            volume_sum -= leaving.volume
            turnover_sum -= leaving.turnover or ZERO
            unavailable -= leaving.turnover is None and leaving.volume > ZERO
        value = None
        if index >= period - 1 and not unavailable and volume_sum > ZERO and turnover_sum > ZERO:
            value = turnover_sum / volume_sum
        result.append(value)
    return tuple(result)


def return_pct(value: Decimal, base: Decimal) -> Decimal:
    """Percentage change from a positive reference price."""
    return HUNDRED * (value / base - ONE)
