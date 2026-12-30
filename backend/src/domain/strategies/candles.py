"""Deterministic LONG setups evaluated on finalized minute candles."""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from functools import cached_property
from typing import Final

from pydantic import BaseModel, ConfigDict, Field, model_validator

from src.domain.market.models import Candle
from src.domain.strategies.contracts import (
    FeatureValue,
    StrategyContext,
    StrategyEvaluation,
    StrategyId,
)
from src.domain.strategies.contracts import StrategyStatus as Status
from src.domain.strategies.indicators import (
    HUNDRED,
    ZERO,
    DecimalSeries,
    atr,
    ema,
    return_pct,
    rolling_vwap,
    rsi,
    rvol,
)
from src.domain.strategies.quality import trade_imbalance

_MINUTE = timedelta(minutes=1)
_BPS = Decimal(10_000)

type Features = dict[str, FeatureValue]
type Proposal = tuple[Decimal, Decimal, Decimal]


class CandleParameters(BaseModel):
    """Version 1 research thresholds. ATR multiples, percent and bps are explicit in names."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    ema_fast: int = Field(default=9, ge=2)
    ema_mid: int = Field(default=20, ge=2)
    ema_slow: int = Field(default=50, ge=2, le=490)
    atr_period: int = Field(default=14, ge=2, le=490)
    rsi_period: int = Field(default=14, ge=2, le=498)
    rvol_lookback: int = Field(default=20, ge=2, le=499)
    trade_window_seconds: int = Field(default=30, gt=0)
    microtrend_min_slope_pct: Decimal = Field(default=Decimal("0.03"), ge=0)
    microtrend_min_rvol: Decimal = Field(default=Decimal("0.80"), gt=0)
    microtrend_max_extension_atr: Decimal = Field(default=Decimal("0.80"), gt=0)
    pullback_min_retracement_atr: Decimal = Field(default=Decimal("0.6"), gt=0)
    pullback_max_retracement_atr: Decimal = Field(default=Decimal("1.8"), gt=0)
    pullback_min_resistance_distance_atr: Decimal = Field(default=Decimal("0.5"), ge=0)
    pullback_min_rvol: Decimal = Field(default=Decimal("0.9"), gt=0)
    range_lookback: int = Field(default=20, ge=2)
    range_min_width_ticks: int = Field(default=3, ge=1)
    range_max_width_atr: Decimal = Field(default=Decimal("3.0"), gt=0)
    range_max_width_pct: Decimal = Field(default=Decimal("0.9"), gt=0)
    range_min_central_fraction: Decimal = Field(default=Decimal("0.70"), gt=0, le=1)
    range_min_rvol: Decimal = Field(default=Decimal("1.30"), gt=0)
    range_target_r: Decimal = Field(default=Decimal("1.7"), ge=Decimal("1.5"), le=2)
    retest_breakout_min_rvol: Decimal = Field(default=Decimal("1.2"), gt=0)
    retest_confirm_min_rvol: Decimal = Field(default=Decimal("0.8"), gt=0)
    max_retest_wait_bars: int = Field(default=8, gt=0)
    max_confirm_wait_bars: int = Field(default=3, gt=0)
    rolling_vwap_bars: int = Field(default=240, ge=2, le=498)
    vwap_excursion_atr: Decimal = Field(default=Decimal("-0.8"), lt=0)
    vwap_max_ema_gap_pct: Decimal = Field(default=Decimal("0.30"), gt=0)
    vwap_max_slow_slope_pct: Decimal = Field(default=Decimal("0.20"), gt=0)
    vwap_max_down_slope_pct: Decimal = Field(default=Decimal("0.10"), gt=0)
    vwap_max_atrpct_ratio: Decimal = Field(default=Decimal("1.5"), gt=1)
    vwap_target_buffer_bps: Decimal = Field(default=Decimal("1"), ge=0, lt=_BPS)

    @model_validator(mode="after")
    def validate_ordered_thresholds(self) -> "CandleParameters":
        if not self.ema_fast < self.ema_mid < self.ema_slow:
            raise ValueError("EMA periods must satisfy ema_fast < ema_mid < ema_slow")
        if self.pullback_min_retracement_atr > self.pullback_max_retracement_atr:
            raise ValueError("Pullback retracement bounds are reversed")
        retest_history = max(self.range_lookback, self.rvol_lookback, self.atr_period - 1)
        if retest_history + self.max_retest_wait_bars + self.max_confirm_wait_bars >= 500:
            raise ValueError("Retest lookback and wait windows must fit the candle snapshot")
        return self


@dataclass(frozen=True)
class _CandleSeries:
    candles: tuple[Candle, ...]
    parameters: CandleParameters

    @cached_property
    def closes(self) -> tuple[Decimal, ...]:
        return tuple(candle.close for candle in self.candles)

    @cached_property
    def fast(self) -> DecimalSeries:
        return ema(self.closes, self.parameters.ema_fast)

    @cached_property
    def mid(self) -> DecimalSeries:
        return ema(self.closes, self.parameters.ema_mid)

    @cached_property
    def slow(self) -> DecimalSeries:
        return ema(self.closes, self.parameters.ema_slow)

    @cached_property
    def atr(self) -> DecimalSeries:
        return atr(self.candles, self.parameters.atr_period)

    @cached_property
    def rvol(self) -> DecimalSeries:
        return rvol(tuple(candle.volume for candle in self.candles), self.parameters.rvol_lookback)

    @cached_property
    def rsi(self) -> DecimalSeries:
        return rsi(self.closes, self.parameters.rsi_period)

    @cached_property
    def vwap(self) -> DecimalSeries:
        return rolling_vwap(self.candles, self.parameters.rolling_vwap_bars)


@dataclass(frozen=True)
class _Snapshot:
    context: StrategyContext
    parameters: CandleParameters

    @cached_property
    def minute(self) -> _CandleSeries:
        return _CandleSeries(self.context.candles_1m, self.parameters)

    @cached_property
    def five_minutes(self) -> _CandleSeries:
        return _CandleSeries(self.context.candles_5m, self.parameters)

    @cached_property
    def flow(self) -> Decimal | None:
        return trade_imbalance(self.context, self.parameters.trade_window_seconds)

    @cached_property
    def entry(self) -> Decimal:
        book = self.context.book
        if (
            book is not None
            and self.context.book_continuous
            and book.symbol == self.context.symbol
            and book.received_at <= self.context.as_of
            and (book.exchange_time is None or book.exchange_time <= self.context.as_of)
        ):
            bid, ask = book.best_bid, book.best_ask
            if (
                bid is not None
                and ask is not None
                and ZERO < bid.price < ask.price
                and min(bid.qty, ask.qty) > ZERO
            ):
                return ask.price
        return self.minute.candles[-1].close


def _validate_candles(
    candles: tuple[Candle, ...], context: StrategyContext, minutes: int
) -> str | None:
    interval = timedelta(minutes=minutes)
    previous: datetime | None = None
    for candle in candles:
        if not candle.is_closed or candle.open_time + interval > context.as_of:
            return "CANDLE_NOT_CLOSED"
        if candle.symbol != context.symbol or candle.interval != str(minutes):
            return "INVALID_CANDLE"
        if (
            candle.open_time.minute % minutes
            or candle.open_time.second
            or candle.open_time.microsecond
        ):
            return "INVALID_CANDLE_TIMESTAMP"
        if not (ZERO < candle.low <= min(candle.open, candle.close) <= candle.high):
            return "INVALID_CANDLE"
        if (
            candle.high < max(candle.open, candle.close)
            or candle.volume < ZERO
            or (candle.turnover is not None and candle.turnover < ZERO)
        ):
            return "INVALID_CANDLE"
        if previous is not None and candle.open_time - previous != interval:
            return f"CANDLE_GAP_{minutes}M"
        previous = candle.open_time
    return None


def _result(
    snapshot: _Snapshot,
    strategy_id: StrategyId,
    status: Status,
    *reasons: str,
    features: Features | None = None,
    proposal: Proposal | None = None,
    origin: datetime | None = None,
    expires_at: datetime | None = None,
) -> StrategyEvaluation:
    entry, stop, target = proposal if proposal is not None else (None, None, None)
    setup_id = None
    if origin is not None:
        setup_id = f"{snapshot.context.symbol}:{strategy_id}:{origin.isoformat()}"
    return StrategyEvaluation(
        strategy_id=strategy_id,
        symbol=snapshot.context.symbol,
        evaluated_at=snapshot.context.as_of,
        status=status,
        reason_codes=reasons,
        features=features or {},
        setup_id=setup_id,
        proposed_entry=entry,
        proposed_stop=stop,
        proposed_target=target,
        expires_at=expires_at,
    )


def _ready(
    snapshot: _Snapshot,
    strategy_id: StrategyId,
    features: Features,
    stop: Decimal,
    target: Decimal,
    *reasons: str,
    origin: datetime | None = None,
) -> StrategyEvaluation:
    signal = snapshot.minute.candles[-1]
    expires_at = signal.open_time + 2 * _MINUTE
    origin = origin or signal.open_time
    if snapshot.context.as_of >= expires_at:
        return _result(
            snapshot,
            strategy_id,
            Status.EXPIRED,
            "SIGNAL_EXPIRED",
            features=features,
            origin=origin,
            expires_at=expires_at,
        )
    if not ZERO < stop < snapshot.entry < target:
        return _result(
            snapshot,
            strategy_id,
            Status.REJECTED,
            "INVALID_PROPOSAL",
            features=features,
            origin=origin,
            expires_at=expires_at,
        )
    return _result(
        snapshot,
        strategy_id,
        Status.READY,
        *reasons,
        features=features,
        proposal=(snapshot.entry, stop, target),
        origin=origin,
        expires_at=expires_at,
    )


def _microtrend(snapshot: _Snapshot) -> StrategyEvaluation:
    strategy_id: Final = "microtrend"
    series = snapshot.minute
    candles = series.candles
    p = snapshot.parameters
    if len(candles) < 100:
        return _result(snapshot, strategy_id, Status.WARMUP, "INSUFFICIENT_HISTORY")
    fast, mid, slow = series.fast[-1], series.mid[-1], series.slow[-1]
    prev_fast, prev_mid, past_mid = series.fast[-2], series.mid[-2], series.mid[-6]
    current_atr, prev_atr, relative_volume = series.atr[-1], series.atr[-2], series.rvol[-1]
    if (
        fast is None
        or mid is None
        or slow is None
        or prev_fast is None
        or prev_mid is None
        or past_mid is None
        or not current_atr
        or not prev_atr
        or relative_volume is None
    ):
        return _result(snapshot, strategy_id, Status.WARMUP, "INSUFFICIENT_HISTORY")
    signal, previous = candles[-1], candles[-2]
    swing_low = min(candles[-3].low, previous.low)
    slope = return_pct(mid, past_mid)
    extension = (signal.close - fast) / current_atr
    features: Features = {
        "ema_fast": fast,
        "ema_mid": mid,
        "ema_slow": slow,
        "atr": current_atr,
        "rvol": relative_volume,
        "trend_gap_pct": return_pct(fast, mid),
        "slope20_pct": slope,
        "pull_to_ema9_pct": return_pct(swing_low, prev_fast),
        "extension_atr": extension,
        "trade_imbalance": snapshot.flow,
    }
    reasons: list[str] = []
    if not fast > mid > slow or slope < p.microtrend_min_slope_pct:
        return _result(
            snapshot, strategy_id, Status.NOT_APPLICABLE, "NOT_GENTLE_UPTREND", features=features
        )
    if (
        not prev_mid - Decimal("0.20") * prev_atr
        <= swing_low
        <= prev_fast + Decimal("0.15") * prev_atr
    ):
        reasons.append("EMA_TOUCH_NOT_FOUND")
    if signal.close <= max(signal.open, fast, previous.high):
        reasons.append("RECOVERY_NOT_CONFIRMED")
    if relative_volume < p.microtrend_min_rvol:
        reasons.append("LOW_RVOL")
    if snapshot.flow is not None and snapshot.flow < Decimal("-0.10"):
        reasons.append("SELL_PRESSURE")
    if extension > p.microtrend_max_extension_atr:
        reasons.append("OVEREXTENDED")
    if reasons:
        return _result(snapshot, strategy_id, Status.REJECTED, *reasons, features=features)
    stop = min(swing_low, signal.low) - Decimal("0.20") * current_atr
    target = snapshot.entry + Decimal("1.5") * (snapshot.entry - stop)
    flow_reason = () if snapshot.flow is not None else ("TRADE_CONFIRMATION_UNAVAILABLE",)
    return _ready(snapshot, strategy_id, features, stop, target, "PATTERN_READY", *flow_reason)


def _pullback(snapshot: _Snapshot) -> StrategyEvaluation:
    strategy_id: Final = "pullback"
    series, higher = snapshot.minute, snapshot.five_minutes
    candles = series.candles
    p = snapshot.parameters
    invalid = _validate_candles(higher.candles, snapshot.context, 5)
    if invalid:
        return _result(snapshot, strategy_id, Status.REJECTED, invalid)
    if min(len(candles), len(higher.candles)) < 100:
        return _result(snapshot, strategy_id, Status.WARMUP, "INSUFFICIENT_HISTORY")
    latest_5m_close = higher.candles[-1].open_time + 5 * _MINUTE
    if snapshot.context.as_of - latest_5m_close >= 5 * _MINUTE:
        return _result(snapshot, strategy_id, Status.REJECTED, "STALE_5M_CANDLE")
    mid, slow, prev_mid = series.mid[-1], series.slow[-1], series.mid[-2]
    mid5, slow5, past_mid5 = higher.mid[-1], higher.slow[-1], higher.mid[-4]
    current_atr, prev_atr, relative_volume = series.atr[-1], series.atr[-2], series.rvol[-1]
    if (
        mid is None
        or slow is None
        or prev_mid is None
        or mid5 is None
        or slow5 is None
        or past_mid5 is None
        or not current_atr
        or not prev_atr
        or series.slow[-5] is None
    ):
        return _result(snapshot, strategy_id, Status.WARMUP, "INSUFFICIENT_HISTORY")
    signal, previous = candles[-1], candles[-2]
    correction = candles[-5:-1]
    swing_low = min(candle.low for candle in correction)
    recent_high = max(candle.high for candle in candles[-11:-2])
    retracement = (recent_high - swing_low) / prev_atr
    entry = snapshot.entry
    distance = (recent_high - entry) / current_atr
    features: Features = {
        "ema_mid_1m": mid,
        "ema_slow_1m": slow,
        "ema_mid_5m": mid5,
        "ema_slow_5m": slow5,
        "slope_mid_5m_pct": return_pct(mid5, past_mid5),
        "atr": current_atr,
        "rvol": relative_volume,
        "recent_high": recent_high,
        "swing_low": swing_low,
        "retracement_atr": retracement,
        "resistance_distance_atr": distance,
        "trade_imbalance": snapshot.flow,
    }
    if not (mid > slow and mid5 > slow5 and mid5 > past_mid5):
        return _result(
            snapshot, strategy_id, Status.NOT_APPLICABLE, "NOT_STRONG_UPTREND", features=features
        )
    reasons: list[str] = []
    if not p.pullback_min_retracement_atr <= retracement <= p.pullback_max_retracement_atr:
        reasons.append("RETRACEMENT_OUT_OF_RANGE")
    if any(
        c.close < level
        for c, level in zip(correction, series.slow[-5:-1], strict=True)
        if level is not None
    ):
        reasons.append("CLOSED_BELOW_SLOW_EMA")
    if swing_low > prev_mid + Decimal("0.20") * prev_atr:
        reasons.append("EMA_TOUCH_NOT_FOUND")
    if signal.close <= max(signal.open, previous.high, mid):
        reasons.append("RECOVERY_NOT_CONFIRMED")
    if not (
        (relative_volume is not None and relative_volume >= p.pullback_min_rvol)
        or (snapshot.flow is not None and snapshot.flow >= Decimal("0.15"))
    ):
        reasons.append("VOLUME_OR_TRADE_FLOW_NOT_CONFIRMED")
    if distance < p.pullback_min_resistance_distance_atr:
        reasons.append("REJECTED_NEAR_RESISTANCE")
    if reasons:
        return _result(snapshot, strategy_id, Status.REJECTED, *reasons, features=features)
    stop = swing_low - Decimal("0.20") * current_atr
    target = min(recent_high, entry + Decimal("1.7") * (entry - stop))
    return _ready(snapshot, strategy_id, features, stop, target, "PATTERN_READY")


@dataclass(frozen=True)
class _Range:
    high: Decimal
    low: Decimal
    central_fraction: Decimal

    @property
    def width(self) -> Decimal:
        return self.high - self.low

    @property
    def width_pct(self) -> Decimal:
        return HUNDRED * self.width / ((self.high + self.low) / 2)


def _range_at(candles: tuple[Candle, ...], index: int, lookback: int) -> _Range:
    prior = candles[index - lookback : index]
    high = max(candle.high for candle in prior)
    low = min(candle.low for candle in prior)
    margin = (high - low) * Decimal("0.10")
    central = sum(low + margin <= candle.close <= high - margin for candle in prior)
    return _Range(high, low, Decimal(central) / len(prior))


def _is_consolidation(bounds: _Range, atr_before: Decimal, p: CandleParameters) -> bool:
    return (
        bounds.width / atr_before <= p.range_max_width_atr
        and bounds.width_pct <= p.range_max_width_pct
        and bounds.central_fraction >= p.range_min_central_fraction
    )


def _breakout_buffer(tick: Decimal, current_atr: Decimal) -> Decimal:
    return max(2 * tick, Decimal("0.10") * current_atr)


def _upper_wick(candle: Candle) -> Decimal | None:
    height = candle.high - candle.low
    return (candle.high - max(candle.open, candle.close)) / height if height > ZERO else None


def _prior_range_breakout(snapshot: _Snapshot, tick: Decimal) -> datetime | None:
    """An occupied consolidation window cannot supply a second independent breakout."""
    series = snapshot.minute
    p = snapshot.parameters
    count = len(series.candles)
    for index in range(max(p.range_lookback, count - 1 - p.range_lookback), count - 1):
        before, current, volume = series.atr[index - 1], series.atr[index], series.rvol[index]
        if not before or not current or volume is None or volume < p.range_min_rvol:
            continue
        candle = series.candles[index]
        wick = _upper_wick(candle)
        if candle.close <= candle.open or wick is None or wick > Decimal("0.40"):
            continue
        bounds = _range_at(series.candles, index, p.range_lookback)
        if (
            bounds.width >= tick * p.range_min_width_ticks
            and _is_consolidation(bounds, before, p)
            and candle.close > bounds.high + _breakout_buffer(tick, current)
        ):
            return candle.open_time
    return None


def _book_notional_imbalance(snapshot: _Snapshot) -> Decimal | None:
    book = snapshot.context.book
    if (
        book is None
        or not snapshot.context.book_continuous
        or book.symbol != snapshot.context.symbol
    ):
        return None
    bids, asks = book.bids[:10], book.asks[:10]
    if not bids or not asks or bids[0].price >= asks[0].price:
        return None
    if any(level.price <= ZERO or level.qty <= ZERO for level in (*bids, *asks)):
        return None
    bid = sum((level.price * level.qty for level in bids), ZERO)
    ask = sum((level.price * level.qty for level in asks), ZERO)
    return (bid - ask) / (bid + ask)


def _range_breakout(snapshot: _Snapshot) -> StrategyEvaluation:
    strategy_id: Final = "range_breakout"
    series = snapshot.minute
    candles = series.candles
    p = snapshot.parameters
    if len(candles) < max(80, p.range_lookback + 1):
        return _result(snapshot, strategy_id, Status.WARMUP, "INSUFFICIENT_HISTORY")
    current_atr, prev_atr, relative_volume = series.atr[-1], series.atr[-2], series.rvol[-1]
    if not current_atr or not prev_atr or relative_volume is None:
        return _result(snapshot, strategy_id, Status.WARMUP, "INSUFFICIENT_HISTORY")
    bounds = _range_at(candles, len(candles) - 1, p.range_lookback)
    signal = candles[-1]
    wick = _upper_wick(signal)
    book_imbalance = _book_notional_imbalance(snapshot)
    features: Features = {
        "range_high": bounds.high,
        "range_low": bounds.low,
        "range_width_pct": bounds.width_pct,
        "range_width_atr": bounds.width / prev_atr,
        "central_fraction": bounds.central_fraction,
        "atr": current_atr,
        "rvol": relative_volume,
        "upper_wick_fraction": wick,
        "trade_imbalance": snapshot.flow,
        "book_imbalance_10": book_imbalance,
    }
    if not _is_consolidation(bounds, prev_atr, p):
        return _result(
            snapshot, strategy_id, Status.NOT_APPLICABLE, "NO_CONSOLIDATION", features=features
        )
    tick = snapshot.context.tick_size
    if tick is None or tick <= ZERO:
        return _result(
            snapshot, strategy_id, Status.REJECTED, "MISSING_TICK_SIZE", features=features
        )
    if bounds.width < tick * p.range_min_width_ticks:
        return _result(
            snapshot, strategy_id, Status.REJECTED, "RANGE_TOO_NARROW", features=features
        )
    buffer = _breakout_buffer(tick, current_atr)
    features["breakout_buffer"] = buffer
    if signal.close <= bounds.high + buffer:
        return _result(
            snapshot, strategy_id, Status.NOT_APPLICABLE, "NO_BREAKOUT", features=features
        )
    reasons: list[str] = []
    if signal.close <= signal.open or wick is None or wick > Decimal("0.40"):
        reasons.append("WEAK_BREAKOUT_CANDLE")
    if relative_volume < p.range_min_rvol:
        reasons.append("LOW_RVOL")
    if snapshot.flow is None:
        reasons.append("NO_TRADES")
    elif snapshot.flow < Decimal("0.10"):
        reasons.append("INSUFFICIENT_BUY_FLOW")
    if book_imbalance is None:
        reasons.append("INVALID_BOOK")
    elif book_imbalance < Decimal("-0.10"):
        reasons.append("BOOK_SELL_PRESSURE")
    if snapshot.entry <= bounds.high:
        reasons.append("ENTRY_BELOW_BREAKOUT_LEVEL")
    repeated = _prior_range_breakout(snapshot, tick)
    if repeated is not None:
        reasons.append("REPEATED_RANGE_BREAKOUT")
    if reasons:
        return _result(
            snapshot,
            strategy_id,
            Status.REJECTED,
            *reasons,
            features=features,
            origin=repeated or signal.open_time,
        )
    stop = bounds.high - Decimal("0.25") * current_atr
    target = snapshot.entry + p.range_target_r * (snapshot.entry - stop)
    return _ready(snapshot, strategy_id, features, stop, target, "PATTERN_READY")


@dataclass
class _Retest:
    level: Decimal
    origin: datetime
    expires_at: datetime
    swing_low: Decimal
    touched_at: datetime | None = None

    @property
    def features(self) -> Features:
        return {
            "level": self.level,
            "breakout_at": (self.origin + _MINUTE).isoformat(),
            "retest_started_at": self.touched_at.isoformat() if self.touched_at else None,
            "swing_low": self.swing_low,
            "window_expires_at": self.expires_at.isoformat(),
        }


def _waiting_retest(
    snapshot: _Snapshot, setup: _Retest, phase: str, reason: str
) -> StrategyEvaluation:
    expired = snapshot.context.as_of >= setup.expires_at
    return _result(
        snapshot,
        "breakout_retest",
        Status.EXPIRED if expired else Status.CANDIDATE,
        "RETEST_EXPIRED" if expired else reason,
        features=setup.features | {"phase": "RESET" if expired else phase},
        origin=setup.origin,
        expires_at=setup.expires_at,
    )


def _breakout_level(
    series: _CandleSeries, index: int, tick: Decimal, current_atr: Decimal
) -> Decimal | None:
    p = series.parameters
    value = series.rvol[index]
    if value is None or value < p.retest_breakout_min_rvol:
        return None
    level = max(c.high for c in series.candles[index - p.range_lookback : index])
    return (
        level if series.candles[index].close > level + _breakout_buffer(tick, current_atr) else None
    )


def _retest_confirmation(
    snapshot: _Snapshot, setup: _Retest, current_atr: Decimal
) -> StrategyEvaluation:
    strategy_id: Final = "breakout_retest"
    series = snapshot.minute
    signal, previous = series.candles[-1], series.candles[-2]
    volume = series.rvol[-1]
    flow = snapshot.flow
    features = setup.features
    features.update(
        {"atr": current_atr, "rvol": volume, "trade_imbalance": flow, "phase": "WAIT_CONFIRM"}
    )
    reasons: list[str] = []
    if signal.close <= max(signal.open, previous.high, setup.level):
        reasons.append("RECOVERY_NOT_CONFIRMED")
    if volume is None or volume < snapshot.parameters.retest_confirm_min_rvol:
        reasons.append("LOW_RVOL")
    if flow is None:
        reasons.append("NO_TRADES")
    elif flow < Decimal("0.05"):
        reasons.append("INSUFFICIENT_BUY_FLOW")
    if snapshot.entry <= setup.level:
        reasons.append("ENTRY_BELOW_BREAKOUT_LEVEL")
    if reasons:
        expired = snapshot.context.as_of >= setup.expires_at
        if expired:
            features["phase"] = "RESET"
        return _result(
            snapshot,
            strategy_id,
            Status.EXPIRED if expired else Status.CANDIDATE,
            "RETEST_EXPIRED" if expired else "WAIT_CONFIRM",
            *reasons,
            features=features,
            origin=setup.origin,
            expires_at=setup.expires_at,
        )
    stop = min(setup.swing_low, setup.level - Decimal("0.30") * current_atr)
    target = snapshot.entry + Decimal("1.5") * (snapshot.entry - stop)
    features["phase"] = "READY"
    return _ready(
        snapshot, strategy_id, features, stop, target, "RETEST_CONFIRMED", origin=setup.origin
    )


def _breakout_retest(snapshot: _Snapshot) -> StrategyEvaluation:
    strategy_id: Final = "breakout_retest"
    series, p = snapshot.minute, snapshot.parameters
    candles = series.candles
    start = max(p.range_lookback, p.rvol_lookback, p.atr_period - 1)
    if len(candles) <= start:
        return _result(snapshot, strategy_id, Status.WARMUP, "INSUFFICIENT_HISTORY")
    tick = snapshot.context.tick_size
    if tick is None or tick <= ZERO:
        return _result(snapshot, strategy_id, Status.REJECTED, "MISSING_TICK_SIZE")
    setup: _Retest | None = None
    for index in range(start, len(candles)):
        candle = candles[index]
        closed_at = candle.open_time + _MINUTE
        latest = index == len(candles) - 1
        current_atr = series.atr[index]
        if setup is not None and closed_at > setup.expires_at:
            setup = None
        if not current_atr:
            continue
        if setup is None:
            level = _breakout_level(series, index, tick, current_atr)
            if level is not None:
                setup = _Retest(
                    level,
                    candle.open_time,
                    closed_at + p.max_retest_wait_bars * _MINUTE,
                    candle.low,
                )
                if latest:
                    return _waiting_retest(snapshot, setup, "WAIT_RETEST", "BREAKOUT_SEEN")
            continue
        setup.swing_low = min(setup.swing_low, candle.low)
        if candle.close < setup.level - Decimal("0.20") * current_atr:
            if latest:
                return _result(
                    snapshot,
                    strategy_id,
                    Status.REJECTED,
                    "RETEST_REJECTED",
                    "CLOSED_BELOW_BREAKOUT_LEVEL",
                    features=setup.features | {"phase": "RESET"},
                    origin=setup.origin,
                    expires_at=setup.expires_at,
                )
            setup = None
            continue
        if setup.touched_at is not None:
            if latest:
                return _retest_confirmation(snapshot, setup, current_atr)
            continue
        lower = setup.level - Decimal("0.35") * current_atr
        upper = setup.level + Decimal("0.20") * current_atr
        if lower <= candle.low <= upper:
            setup.touched_at = closed_at
            setup.expires_at = closed_at + p.max_confirm_wait_bars * _MINUTE
            if latest:
                return _waiting_retest(snapshot, setup, "WAIT_CONFIRM", "RETEST_TOUCHED")
        elif latest:
            return _waiting_retest(snapshot, setup, "WAIT_RETEST", "WAIT_RETEST")
    return _result(snapshot, strategy_id, Status.NOT_APPLICABLE, "WAIT_BREAKOUT")


def _vwap_reversion(snapshot: _Snapshot) -> StrategyEvaluation:
    strategy_id: Final = "vwap_reversion"
    series, p = snapshot.minute, snapshot.parameters
    candles = series.candles
    if len(candles) < max(p.rolling_vwap_bars + 2, 11):
        return _result(snapshot, strategy_id, Status.WARMUP, "INSUFFICIENT_HISTORY")
    deviations: list[Decimal] = []
    for candle, vwap, atr_value in zip(
        candles[-3:], series.vwap[-3:], series.atr[-3:], strict=True
    ):
        if vwap is None or not atr_value:
            return _result(snapshot, strategy_id, Status.WARMUP, "VWAP_OR_ATR_UNAVAILABLE")
        deviations.append((candle.close - vwap) / atr_value)
    mid, past_mid = series.mid[-1], series.mid[-6]
    slow, past_slow = series.slow[-1], series.slow[-11]
    current_atr, past_atr = series.atr[-1], series.atr[-11]
    rsi_now, rsi_before, vwap = series.rsi[-1], series.rsi[-2], series.vwap[-1]
    if (
        mid is None
        or past_mid is None
        or slow is None
        or past_slow is None
        or not current_atr
        or not past_atr
        or rsi_now is None
        or rsi_before is None
        or vwap is None
    ):
        return _result(snapshot, strategy_id, Status.WARMUP, "INSUFFICIENT_HISTORY")
    candle, previous = candles[-1], candles[-2]
    gap = return_pct(mid, slow)
    slope = return_pct(slow, past_slow)
    mid_slope = return_pct(mid, past_mid)
    atr_pct = HUNDRED * current_atr / candle.close
    atr_pct_ratio = atr_pct / (HUNDRED * past_atr / candles[-11].close)
    relative_volume = series.rvol[-1]
    features: Features = {
        "rolling_vwap": vwap,
        "dev_atr": deviations[-1],
        "prior_dev_atr": deviations[-2],
        "min_dev_atr": min(deviations),
        "ema_gap_pct": gap,
        "ema_slow_slope_pct": slope,
        "ema_mid_slope_pct": mid_slope,
        "atr_pct": atr_pct,
        "atr_pct_ratio": atr_pct_ratio,
        "rsi": rsi_now,
        "prior_rsi": rsi_before,
        "trade_imbalance": snapshot.flow,
        "rvol": relative_volume,
    }
    if snapshot.context.news_shock:
        return _result(snapshot, strategy_id, Status.REJECTED, "NEWS_SHOCK", features=features)
    if (
        abs(gap) > p.vwap_max_ema_gap_pct
        or abs(slope) > p.vwap_max_slow_slope_pct
        or mid_slope < -p.vwap_max_down_slope_pct
    ):
        return _result(
            snapshot, strategy_id, Status.NOT_APPLICABLE, "NOT_NEUTRAL_REGIME", features=features
        )
    if atr_pct_ratio > p.vwap_max_atrpct_ratio:
        return _result(snapshot, strategy_id, Status.NOT_APPLICABLE, "ATR_SURGE", features=features)
    if min(deviations) > p.vwap_excursion_atr:
        return _result(
            snapshot, strategy_id, Status.NOT_APPLICABLE, "NO_VWAP_EXCURSION", features=features
        )
    reasons: list[str] = []
    if deviations[-1] <= deviations[-2] or candle.close <= max(candle.open, previous.high):
        reasons.append("RECOVERY_NOT_CONFIRMED")
    if rsi_before >= 40 or rsi_now <= rsi_before:
        reasons.append("RSI_RECOVERY_NOT_CONFIRMED")
    if snapshot.flow is None:
        reasons.append("NO_TRADES")
    elif snapshot.flow < ZERO:
        reasons.append("SELL_PRESSURE")
    if relative_volume is None or relative_volume < Decimal("0.7"):
        reasons.append("LOW_RVOL")
    target = vwap * (1 - p.vwap_target_buffer_bps / _BPS)
    if target <= snapshot.entry:
        reasons.append("REJECTED_NO_EDGE")
    if reasons:
        return _result(snapshot, strategy_id, Status.REJECTED, *reasons, features=features)
    stop = min(c.low for c in candles[-3:]) - Decimal("0.20") * current_atr
    return _ready(snapshot, strategy_id, features, stop, target, "PATTERN_READY")


_EVALUATORS: dict[StrategyId, Callable[[_Snapshot], StrategyEvaluation]] = {
    "microtrend": _microtrend,
    "pullback": _pullback,
    "range_breakout": _range_breakout,
    "breakout_retest": _breakout_retest,
    "vwap_reversion": _vwap_reversion,
}
CANDLE_IDS = tuple(_EVALUATORS)


def evaluate_candles(
    context: StrategyContext, parameters: CandleParameters
) -> tuple[StrategyEvaluation, ...]:
    """Evaluate the five candle strategies using one shared set of indicator series."""
    snapshot = _Snapshot(context, parameters)
    invalid = _validate_candles(context.candles_1m, context, 1)
    if invalid:
        return tuple(
            _result(snapshot, strategy, Status.REJECTED, invalid) for strategy in CANDLE_IDS
        )
    return tuple(evaluate(snapshot) for evaluate in _EVALUATORS.values())


def evaluate_candle(
    context: StrategyContext, parameters: CandleParameters, strategy_id: StrategyId
) -> StrategyEvaluation:
    """Evaluate an individual candle strategy."""
    evaluate = _EVALUATORS[strategy_id]
    snapshot = _Snapshot(context, parameters)
    invalid = _validate_candles(context.candles_1m, context, 1)
    if invalid:
        return _result(snapshot, strategy_id, Status.REJECTED, invalid)
    return evaluate(snapshot)
