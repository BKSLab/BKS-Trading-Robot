"""Pure numerical DEMO scalp hypotheses, without model calls or exchange commands."""

from collections.abc import Sequence
from datetime import datetime, timedelta
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal, localcontext
from itertools import pairwise
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, PrivateAttr, model_validator

from src.core.scalping_settings import ScalpSettings
from src.domain.common import UtcDatetime, WireDecimal, ensure_utc
from src.domain.market.models import Candle, Instrument, InstrumentStatus, OrderBook, PublicTrade
from src.domain.trading.enums import OrderSide

_BPS = Decimal(10000)
_MIN_CANDLES = 30
_ATR_PERIOD = 14
_EMA_PERIOD = 20
_CANDLE_PREDICATES = (
    "green",
    "impulse_breakout_previous5_high",
    "impulse_above_ema20",
    "impulse_volume_threshold",
    "rebound_prior_decline",
    "rebound_breakout_previous_high",
    "rebound_volume_threshold",
)
ScalpStrategy = Literal["impulse", "rebound"]


class ScalpProposal(BaseModel):
    """Maximum IOC entry and native stop/application target prices, in exchange steps."""

    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=False)

    quote_notional: WireDecimal = Field(gt=0)
    entry_price: WireDecimal = Field(gt=0)
    stop_loss: WireDecimal = Field(gt=0)
    take_profit: WireDecimal = Field(gt=0)
    base_quantity: WireDecimal = Field(gt=0)

    @model_validator(mode="after")
    def validate_geometry(self) -> "ScalpProposal":
        if not self.stop_loss < self.entry_price < self.take_profit:
            raise ValueError("A long scalp requires stop < entry < target.")
        return self


class ScalpEvaluation(BaseModel):
    """An expiring, immutable observation; a BUY is still subject to execution guards."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    action: Literal["buy", "no_trade"]
    strategy: ScalpStrategy | None
    as_of: UtcDatetime
    valid_until: UtcDatetime
    reason_codes: list[str]
    features: dict[str, Any]
    proposed_trade: ScalpProposal | None
    _replay_inputs: bytes | None = PrivateAttr(default=None)
    _replay_skip_reason: str | None = PrivateAttr(default=None)

    @property
    def replay_inputs(self) -> bytes | None:
        return self._replay_inputs

    @property
    def replay_skip_reason(self) -> str:
        return self._replay_skip_reason or "decision_inputs_unavailable"

    def with_replay_inputs(
        self, inputs: bytes | None, *, reason: str | None = None
    ) -> "ScalpEvaluation":
        observation = self.model_copy()
        observation._replay_inputs = inputs
        observation._replay_skip_reason = reason
        return observation

    @model_validator(mode="after")
    def validate_action(self) -> "ScalpEvaluation":
        if self.action == "buy":
            if self.strategy is None or self.proposed_trade is None:
                raise ValueError("A BUY requires a numerical strategy and proposal.")
            if self.valid_until <= self.as_of:
                raise ValueError("A BUY must have a remaining signal lifetime.")
        elif self.proposed_trade is not None:
            raise ValueError("A no_trade observation must not contain an order proposal.")
        return self


def _finite(value: Decimal, *, positive: bool = False) -> bool:
    return value.is_finite() and (value > 0 if positive else value >= 0)


def _floor(value: Decimal, step: Decimal) -> Decimal:
    return (value / step).to_integral_value(rounding=ROUND_FLOOR) * step


def _ceil(value: Decimal, step: Decimal) -> Decimal:
    return (value / step).to_integral_value(rounding=ROUND_CEILING) * step


def candle_history_reasons(symbol: str, candles: Sequence[Candle], through: datetime) -> list[str]:
    ordered = sorted(candles, key=lambda bar: bar.open_time)
    now = through
    reasons: list[str] = []
    if len(ordered) < _MIN_CANDLES:
        reasons.append("scalp_candle_history_insufficient")
    if any(bar.symbol != symbol or bar.interval != "1" for bar in ordered):
        reasons.append("scalp_candle_scope_invalid")
    if any(not bar.is_closed for bar in ordered):
        reasons.append("scalp_candle_not_closed")
    if any(bar.open_time + timedelta(minutes=1) > now for bar in ordered):
        reasons.append("scalp_candle_future")
    if any(bar.open_time.second or bar.open_time.microsecond for bar in ordered):
        reasons.append("scalp_candle_alignment_invalid")
    if any(
        right.open_time - left.open_time != timedelta(minutes=1)
        for left, right in pairwise(ordered)
    ):
        reasons.append("scalp_candle_gap")
    for bar in ordered:
        if (
            not all(
                _finite(value, positive=True) for value in (bar.open, bar.high, bar.low, bar.close)
            )
            or not _finite(bar.volume)
            or (bar.turnover is not None and not _finite(bar.turnover))
            or not bar.low <= min(bar.open, bar.close) <= max(bar.open, bar.close) <= bar.high
        ):
            reasons.append("scalp_candle_values_invalid")
            break
    return reasons


def _candle_features(
    symbol: str,
    candles: Sequence[Candle],
    now: datetime,
    policy: ScalpSettings,
    features: dict[str, Any],
    reasons: list[str],
    preferred_strategy: ScalpStrategy | None = None,
) -> tuple[Decimal | None, ScalpStrategy | None, datetime | None]:
    ordered = sorted(candles, key=lambda bar: bar.open_time)
    history_reasons = candle_history_reasons(symbol, ordered, now)
    reasons.extend(history_reasons)
    features["candle_count"] = len(ordered)
    features["candle_predicates"] = dict.fromkeys(_CANDLE_PREDICATES)
    features["candle_thresholds"] = {
        "impulse_volume_multiple": policy.impulse_volume_multiple,
        "rebound_volume_multiple": policy.rebound_volume_multiple,
        "rebound_max_prior5_change_bps": -policy.rebound_decline_bps,
    }
    breakout_bars = policy.impulse_breakout_bars
    custom_breakout = breakout_bars != 5
    if custom_breakout:
        features.update(impulse_breakout_bars=breakout_bars, impulse_breakout_high=None)
        features["candle_predicates"]["impulse_breakout_previous_window_high"] = None
    if history_reasons:
        return None, None, None
    current = ordered[-1]
    closed_at = current.open_time + timedelta(minutes=1)
    features.update(
        signal_bar_open_time=current.open_time.isoformat(),
        signal_bar_closed_at=closed_at.isoformat(),
        candle_age_seconds=(now - closed_at).total_seconds(),
    )
    if now - closed_at > timedelta(seconds=policy.max_candle_age_seconds):
        reasons.append("scalp_candle_stale")
    ranges = [ordered[0].high - ordered[0].low]
    ranges.extend(
        max(bar.high - bar.low, abs(bar.high - previous.close), abs(bar.low - previous.close))
        for previous, bar in pairwise(ordered)
    )
    atr = sum(ranges[:_ATR_PERIOD], Decimal(0)) / _ATR_PERIOD
    for true_range in ranges[_ATR_PERIOD:]:
        atr = (atr * (_ATR_PERIOD - 1) + true_range) / _ATR_PERIOD
    ema = sum((bar.close for bar in ordered[:_EMA_PERIOD]), Decimal(0)) / _EMA_PERIOD
    alpha = Decimal(2) / (_EMA_PERIOD + 1)
    for bar in ordered[_EMA_PERIOD:]:
        ema += alpha * (bar.close - ema)
    atr_bps = atr / current.close * _BPS
    volume_mean = sum((bar.volume for bar in ordered[-21:-1]), Decimal(0)) / 20
    prior5_change = (ordered[-2].close / ordered[-7].close - 1) * _BPS
    previous5_high = max(bar.high for bar in ordered[-6:-1])
    breakout_high = (
        max(bar.high for bar in ordered[-(breakout_bars + 1) : -1])
        if custom_breakout
        else previous5_high
    )
    previous_high = ordered[-2].high
    predicates = {
        "green": current.close > current.open,
        "impulse_breakout_previous5_high": current.close > previous5_high,
        "impulse_above_ema20": current.close > ema,
        "impulse_volume_threshold": (
            current.volume >= policy.impulse_volume_multiple * volume_mean
            if volume_mean > 0
            else None
        ),
        "rebound_prior_decline": prior5_change <= -policy.rebound_decline_bps,
        "rebound_breakout_previous_high": current.close > previous_high,
        "rebound_volume_threshold": (
            current.volume >= policy.rebound_volume_multiple * volume_mean
            if volume_mean > 0
            else None
        ),
    }
    breakout_passed = current.close > breakout_high
    if custom_breakout:
        features["impulse_breakout_high"] = breakout_high
        predicates["impulse_breakout_previous_window_high"] = breakout_passed
    impulse = breakout_passed and all(
        predicates[key] is True
        for key in ("green", "impulse_above_ema20", "impulse_volume_threshold")
    )
    rebound = predicates["green"] and all(predicates[key] is True for key in _CANDLE_PREDICATES[4:])
    features.update(
        atr14=atr,
        atr_bps=atr_bps,
        ema20=ema,
        signal_bar_open=current.open,
        signal_bar_high=current.high,
        signal_bar_low=current.low,
        signal_bar_close=current.close,
        signal_body_ratio=(
            abs(current.close - current.open) / (current.high - current.low)
            if current.high > current.low
            else None
        ),
        signal_close_location=(
            (current.close - current.low) / (current.high - current.low)
            if current.high > current.low
            else None
        ),
        previous5_high=previous5_high,
        previous_high=previous_high,
        prior20_volume_mean=volume_mean,
        current_volume=current.volume,
        volume_multiple=current.volume / volume_mean if volume_mean > 0 else None,
        prior5_change_bps=prior5_change,
        impulse=impulse,
        rebound=rebound,
        candle_predicates=predicates,
    )
    if volume_mean == 0:
        reasons.append("scalp_volume_baseline_unavailable")
    if atr_bps > policy.max_atr_bps:
        reasons.append("scalp_atr_too_high")
    strategy: ScalpStrategy | None = None
    if impulse and rebound:
        strategy = preferred_strategy or "impulse"
    elif impulse or rebound:
        strategy = "impulse" if impulse else "rebound"
    if strategy is None:
        reasons.append("scalp_no_signal")
    return atr_bps, strategy, closed_at


def _book_features(
    symbol: str,
    book: OrderBook,
    now: datetime,
    notional: Decimal,
    policy: ScalpSettings,
    features: dict[str, Any],
    reasons: list[str],
) -> Decimal | None:
    if book.symbol != symbol:
        reasons.append("scalp_book_scope_invalid")
    if book.exchange_time is None:
        reasons.append("scalp_book_source_time_missing")
    for stamp in (book.exchange_time, book.received_at):
        if stamp is None:
            continue
        if stamp > now:
            reasons.append("scalp_book_future")
        elif now - stamp > timedelta(seconds=policy.max_book_age_seconds):
            reasons.append("scalp_book_stale")
    features.update(
        book_source_at=book.exchange_time.isoformat() if book.exchange_time else None,
        book_received_at=book.received_at.isoformat(),
    )
    bids, asks = book.bids[:5], book.asks[:5]
    if len(bids) < 5 or len(asks) < 5:
        reasons.append("scalp_book_depth_insufficient")
    if not bids or not asks:
        return None
    if (
        any(
            not _finite(level.price, positive=True) or not _finite(level.qty, positive=True)
            for level in [*bids, *asks]
        )
        or any(left.price <= right.price for left, right in pairwise(bids))
        or any(left.price >= right.price for left, right in pairwise(asks))
    ):
        reasons.append("scalp_book_values_invalid")
        return None
    if bids[0].price >= asks[0].price:
        reasons.append("scalp_book_crossed")
        return None
    bid_quote = sum((level.price * level.qty for level in bids), Decimal(0))
    ask_quote = sum((level.price * level.qty for level in asks), Decimal(0))
    bid_qty = sum((level.qty for level in bids), Decimal(0))
    ask_qty = sum((level.qty for level in asks), Decimal(0))
    imbalance = (bid_qty - ask_qty) / (bid_qty + ask_qty)
    midpoint = (bids[0].price + asks[0].price) / 2
    spread = (asks[0].price - bids[0].price) / midpoint * _BPS
    features.update(
        best_bid=bids[0].price,
        best_ask=asks[0].price,
        bid_depth_quote=bid_quote,
        ask_depth_quote=ask_quote,
        book_imbalance=imbalance,
        spread_bps=spread,
    )
    if imbalance < policy.min_book_imbalance:
        reasons.append("scalp_book_sell_pressure")
    if spread > policy.max_spread_bps:
        reasons.append("scalp_spread_too_wide")
    if _finite(notional, positive=True) and min(bid_quote, ask_quote) < (
        policy.min_depth_multiple * notional
    ):
        reasons.append("scalp_book_liquidity_insufficient")
    return asks[0].price


def _flow_features(
    symbol: str,
    trades: Sequence[PublicTrade],
    now: datetime,
    policy: ScalpSettings,
    features: dict[str, Any],
    reasons: list[str],
    flow_continuity: bool | None,
) -> None:
    cutoff = now - timedelta(seconds=policy.flow_window_seconds)
    eligible = []
    identifiers = set()
    for trade in trades:
        if trade.symbol != symbol:
            reasons.append("scalp_flow_scope_invalid")
            continue
        if trade.trade_id in identifiers or not trade.trade_id:
            reasons.append("scalp_flow_duplicate")
            continue
        identifiers.add(trade.trade_id)
        if trade.exchange_time > now or trade.observed_at > now:
            reasons.append("scalp_flow_future")
            continue
        if not _finite(trade.price, positive=True) or not _finite(trade.qty, positive=True):
            reasons.append("scalp_flow_values_invalid")
            continue
        eligible.append(trade)
    covered = (
        flow_continuity is not False
        and bool(eligible)
        and min(trade.exchange_time for trade in eligible) <= cutoff
    )
    window = [trade for trade in eligible if cutoff <= trade.exchange_time <= now]
    total = sum((trade.price * trade.qty for trade in window), Decimal(0))
    buys = sum(
        (trade.price * trade.qty for trade in window if trade.side == OrderSide.BUY), Decimal(0)
    )
    ratio = buys / total if total > 0 else None
    features.update(
        flow_window_start=cutoff.isoformat(),
        flow_window_covered=covered,
        flow_continuity=flow_continuity,
        flow_trade_count=len(window),
        flow_quote=total,
        flow_buy_quote=buys,
        flow_buy_ratio=ratio,
    )
    if flow_continuity is False:
        reasons.append("scalp_flow_continuity_unavailable")
    elif not covered:
        reasons.append("scalp_flow_window_incomplete")
    if len(window) < policy.min_flow_trades:
        reasons.append("scalp_flow_trades_insufficient")
    if ratio is None or ratio < policy.flow_buy_ratio:
        reasons.append("scalp_flow_buy_pressure_insufficient")


def _instrument_valid(symbol: str, instrument: Instrument, reasons: list[str]) -> bool:
    valid = (
        instrument.symbol == symbol
        and instrument.status == InstrumentStatus.TRADING
        and 0 <= instrument.base_precision <= 18
        and 0 <= instrument.quote_precision <= 18
        and _finite(instrument.tick_size, positive=True)
        and _finite(instrument.min_order_qty, positive=True)
        and _finite(instrument.min_order_amt, positive=True)
        and all(
            value is None or _finite(value, positive=True)
            for value in (instrument.max_order_qty, instrument.max_order_amt)
        )
    )
    if not valid:
        reasons.append("scalp_instrument_invalid")
    return valid


def _proposal(
    ask: Decimal,
    atr_bps: Decimal,
    notional: Decimal,
    instrument: Instrument,
    taker_fee: Decimal,
    policy: ScalpSettings,
    features: dict[str, Any],
    reasons: list[str],
) -> ScalpProposal | None:
    tick = instrument.tick_size
    step = Decimal(1).scaleb(-instrument.base_precision)
    entry = _ceil(ask * (1 + policy.entry_slippage_bps / _BPS), tick)
    quantity = _floor(notional / entry, step)
    spent = quantity * entry
    tp_distance = min(policy.tp_max_bps, max(policy.tp_min_bps, 2 * atr_bps))
    sl_distance = min(policy.sl_max_bps, max(policy.sl_min_bps, atr_bps))
    target = _ceil(entry * (1 + tp_distance / _BPS), tick)
    stop = _floor(entry * (1 - sl_distance / _BPS), tick)
    features.update(
        entry_price=entry,
        base_quantity=quantity,
        entry_cost_quote=spent,
        take_profit=target,
        stop_loss=stop,
    )
    if quantity <= 0 or spent <= 0:
        reasons.append("scalp_entry_below_qty_step")
        return None
    if quantity < instrument.min_order_qty or spent < instrument.min_order_amt:
        reasons.append("scalp_entry_below_minimum")
    if (instrument.max_order_qty is not None and quantity > instrument.max_order_qty) or (
        instrument.max_order_amt is not None and spent > instrument.max_order_amt
    ):
        reasons.append("scalp_entry_above_maximum")
    gross_target_bps = (target / entry - 1) * _BPS
    stop_distance_bps = (1 - stop / entry) * _BPS
    target_exit = _floor(target * (1 - policy.exit_slippage_bps / _BPS), tick)
    stop_exit = _floor(stop * (1 - policy.exit_slippage_bps / _BPS), tick)
    if (
        not 0 < stop < entry < target
        or target_exit <= entry
        or stop_exit <= 0
        or gross_target_bps > policy.tp_max_bps
        or stop_distance_bps > policy.sl_max_bps
    ):
        reasons.append("scalp_price_geometry_invalid")
        return None
    # Taker BUY commission is paid in base; the subsequent SELL pays commission in quote.
    # The unsellable base residue remains an asset and is marked at the same exit price.
    buy_fee_base = quantity * taker_fee
    received_base = quantity - buy_fee_base
    sellable = _floor(received_base, step)
    dust = received_base - sellable
    unspent = notional - spent
    target_cash = sellable * target_exit * (1 - taker_fee)
    stop_cash = sellable * stop_exit * (1 - taker_fee)
    target_nav = unspent + target_cash + dust * target_exit
    stop_nav = unspent + stop_cash + dust * stop_exit
    net_target_bps = (target_nav - notional) / spent * _BPS
    features.update(
        gross_target_bps=gross_target_bps,
        stop_distance_bps=stop_distance_bps,
        target_exit_price=target_exit,
        stop_exit_price=stop_exit,
        buy_fee_base=buy_fee_base,
        sellable_base_quantity=sellable,
        retained_dust_base=dust,
        unspent_quote=unspent,
        target_cash_quote=target_cash,
        target_nav_quote=target_nav,
        stop_nav_quote=stop_nav,
        net_target_bps=net_target_bps,
        net_stop_bps=(stop_nav - notional) / spent * _BPS,
    )
    if sellable < instrument.min_order_qty or sellable * stop_exit < instrument.min_order_amt:
        reasons.append("scalp_exit_below_minimum")
    if net_target_bps < policy.min_net_target_bps:
        reasons.append("scalp_net_target_insufficient")
    return ScalpProposal(
        quote_notional=spent,
        entry_price=entry,
        stop_loss=stop,
        take_profit=target,
        base_quantity=quantity,
    )


def evaluate_scalp(
    *,
    symbol: str,
    candles: Sequence[Candle],
    book: OrderBook,
    trades: Sequence[PublicTrade],
    instrument: Instrument,
    maker_fee: Decimal,
    taker_fee: Decimal,
    now: datetime,
    notional: Decimal,
    settings: ScalpSettings,
    flow_continuity: bool | None = None,
    preferred_strategy: ScalpStrategy | None = None,
) -> ScalpEvaluation:
    """Evaluate already observed data; target NAV is a scenario, never a forecast.

    EMA20 starts with the first20-close mean; ATR14 starts with the first14 true
    ranges (first range is high-low), followed by Wilder smoothing. Net target
    basis points use actual rounded entry cost; unused quote and retained dust
    are included in ending NAV. A fresh book is required again by execution.
    """
    now = ensure_utc(now)
    reasons: list[str] = []
    features: dict[str, Any] = dict.fromkeys(
        [
            "atr14",
            "atr_bps",
            "ema20",
            "prior20_volume_mean",
            "current_volume",
            "volume_multiple",
            "prior5_change_bps",
            "impulse",
            "rebound",
            "signal_bar_open_time",
            "signal_bar_closed_at",
            "candle_age_seconds",
            "best_bid",
            "best_ask",
            "bid_depth_quote",
            "ask_depth_quote",
            "book_imbalance",
            "spread_bps",
            "net_target_bps",
            "net_stop_bps",
            "sellable_base_quantity",
            "retained_dust_base",
        ]
    )
    features.update(symbol=symbol, maker_fee=maker_fee, taker_fee=taker_fee)
    valid_until = now + timedelta(seconds=settings.ttl_seconds)
    notional_valid = _finite(notional, positive=True)
    fees_valid = all(_finite(fee) and fee < 1 for fee in (maker_fee, taker_fee))
    if not notional_valid:
        reasons.append("scalp_notional_invalid")
    if not fees_valid:
        reasons.append("scalp_fee_rates_invalid")
    with localcontext() as context:
        context.prec = 80
        atr_bps, strategy, closed_at = _candle_features(
            symbol, candles, now, settings, features, reasons, preferred_strategy
        )
        if closed_at is not None:
            valid_until = min(
                valid_until, closed_at + timedelta(seconds=settings.max_candle_age_seconds)
            )
        if valid_until <= now:
            reasons.append("scalp_signal_expired")
        quality_reasons: list[str] = []
        ask = _book_features(symbol, book, now, notional, settings, features, quality_reasons)
        _flow_features(symbol, trades, now, settings, features, quality_reasons, flow_continuity)
        reasons.extend(quality_reasons)
        geometry_reasons: list[str] = []
        instrument_valid = _instrument_valid(symbol, instrument, geometry_reasons)
        proposal = None
        if (
            notional_valid
            and fees_valid
            and instrument_valid
            and ask is not None
            and atr_bps is not None
        ):
            proposal = _proposal(
                ask, atr_bps, notional, instrument, taker_fee, settings, features, geometry_reasons
            )
        reasons.extend(geometry_reasons)
        features["funnel_v1"] = {
            "data_available": closed_at is not None and valid_until > now,
            "candle_setup": (strategy is not None) if closed_at is not None else None,
            "flow_book": not quality_reasons,
            "cost_geometry": (
                False
                if geometry_reasons
                or not notional_valid
                or not fees_valid
                or "scalp_atr_too_high" in reasons
                else (True if proposal is not None else None)
            ),
        }
    accepted = not reasons and strategy is not None and proposal is not None
    return ScalpEvaluation(
        action="buy" if accepted else "no_trade",
        strategy=strategy,
        as_of=now,
        valid_until=valid_until,
        reason_codes=list(dict.fromkeys(reasons)),
        features=features,
        proposed_trade=proposal if accepted else None,
    )
