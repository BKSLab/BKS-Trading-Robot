"""Versioned reconstruction of the numerical decision from the observed inputs."""

import hashlib
import json
from collections import Counter
from collections.abc import Sequence
from datetime import datetime
from decimal import Decimal
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from src.core.scalping_settings import ScalpSettings
from src.domain.autopilot import AutopilotSymbol
from src.domain.common import UtcDatetime, WireDecimal
from src.domain.market.models import Candle, Instrument, OrderBook, PublicTrade
from src.domain.scalping import ScalpEvaluation, ScalpStrategy, evaluate_scalp


def canonical(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def digest(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def decision_trade_window(
    trades: Sequence[PublicTrade], symbol: str, now: datetime, start: datetime
) -> tuple[PublicTrade, ...]:
    """Keep the complete decision window and one valid older continuity anchor.

    Preserve malformed and repeated rows so evaluating the window reports the
    same rejections and in the same order as evaluating the full rolling cache.
    """
    counts = Counter(trade.trade_id for trade in trades)
    anchor = None
    window = []
    for trade in trades:
        if (
            trade.exchange_time >= start
            or trade.observed_at > now
            or trade.symbol != symbol
            or not trade.trade_id
            or counts[trade.trade_id] > 1
            or not trade.price.is_finite()
            or not trade.qty.is_finite()
            or trade.price <= 0
            or trade.qty <= 0
        ):
            window.append(trade)
        elif anchor is None:
            anchor = trade
            window.append(trade)
    return tuple(window)


class ScalpReplayInputs(BaseModel):
    model_config = ConfigDict(extra="forbid")

    version: Literal[1] = 1
    symbol: AutopilotSymbol
    candles: list[Candle] = Field(max_length=60)
    candle_source: Literal["bybit_public_rest_1m"] = "bybit_public_rest_1m"
    book: OrderBook
    trades: tuple[PublicTrade, ...]
    instrument: Instrument
    maker_fee: WireDecimal
    taker_fee: WireDecimal
    fee_environment: Literal["demo"] = "demo"
    now: UtcDatetime
    verified_history_cutoff: UtcDatetime
    notional: WireDecimal
    scalp: dict[str, Any]
    # None means continuity was not observed on this source.
    flow_continuity: bool | None = None
    preferred_strategy: ScalpStrategy | None = None

    def evaluate(
        self,
        *,
        impulse_volume_multiple: Decimal | None = None,
        impulse_breakout_bars: int | None = None,
    ) -> ScalpEvaluation:
        values = self.scalp.copy()
        # Older archives predate the configurable window and always used five closed bars.
        values.setdefault("impulse_breakout_bars", 5)
        if values.keys() != ScalpSettings.model_fields.keys():
            raise ValueError("Replay requires all settings from the frozen decision policy.")
        if impulse_volume_multiple is not None:
            values["impulse_volume_multiple"] = impulse_volume_multiple
        if impulse_breakout_bars is not None:
            values["impulse_breakout_bars"] = impulse_breakout_bars
        # _env_file is supported by BaseSettings at runtime, but omitted by the mypy plugin.
        settings = ScalpSettings(_env_file=None, **values)  # type: ignore[call-arg]
        return evaluate_scalp(
            symbol=self.symbol,
            candles=self.candles,
            book=self.book,
            trades=self.trades,
            instrument=self.instrument,
            maker_fee=self.maker_fee,
            taker_fee=self.taker_fee,
            now=self.now,
            notional=self.notional,
            settings=settings,
            flow_continuity=self.flow_continuity,
            preferred_strategy=self.preferred_strategy,
        )
