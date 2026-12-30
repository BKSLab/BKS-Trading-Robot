"""Immutable snapshots and decisions shared by online evaluation and replay."""

from decimal import Decimal
from enum import StrEnum
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from src.domain.common import UtcDatetime, WireDecimal
from src.domain.market.models import Candle, Instrument, OrderBook, PublicTrade

type StrategyId = Literal[
    "microtrend",
    "pullback",
    "range_breakout",
    "breakout_retest",
    "vwap_reversion",
    "orderbook_imbalance",
]
type FeatureValue = Decimal | str | int | bool | None
type LegacyStrategyId = Literal["impulse", "rebound"]
type TradingStrategyId = StrategyId | LegacyStrategyId

STRATEGY_IDS: tuple[StrategyId, ...] = (
    "microtrend",
    "pullback",
    "range_breakout",
    "breakout_retest",
    "vwap_reversion",
    "orderbook_imbalance",
)
LEGACY_STRATEGY_IDS: tuple[LegacyStrategyId, ...] = ("impulse", "rebound")


class StrategyStatus(StrEnum):
    WARMUP = "warmup"
    NOT_APPLICABLE = "not_applicable"
    CANDIDATE = "candidate"
    READY = "ready"
    REJECTED = "rejected"
    EXPIRED = "expired"


class StrategyContext(BaseModel):
    """One observation of a pair, with independent candle, book and tape provenance."""

    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=False)

    symbol: str
    as_of: UtcDatetime
    exchange_as_of: UtcDatetime | None = None
    candles_1m: tuple[Candle, ...] = Field(default=(), max_length=500)
    candles_5m: tuple[Candle, ...] = Field(default=(), max_length=500)
    book: OrderBook | None = None
    books: tuple[OrderBook, ...] = Field(default=(), max_length=4096)
    trades: tuple[PublicTrade, ...] = Field(default=(), max_length=20000)
    legacy_trades: tuple[PublicTrade, ...] | None = Field(default=None, max_length=20000)
    legacy_trade_continuous: bool | None = None
    tick_size: WireDecimal | None = None
    taker_fee: WireDecimal | None = None
    maker_fee: WireDecimal | None = None
    instrument: Instrument | None = None
    notional: WireDecimal | None = None
    book_continuous: bool = False
    trade_continuous: bool = False
    news_shock: bool = False
    news_context_stale: bool = False
    reference_stale: bool = False


class StrategyEvaluation(BaseModel):
    """A proposed LONG or a diagnostic decision from a versioned strategy."""

    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=False)

    strategy_id: TradingStrategyId
    version: str = "1.0"
    symbol: str
    evaluated_at: UtcDatetime
    status: StrategyStatus
    direction: Literal["LONG"] | None = None
    reason_codes: tuple[str, ...] = ()
    features: dict[str, FeatureValue] = Field(default_factory=dict)
    setup_id: str | None = None
    proposed_entry: WireDecimal | None = None
    proposed_stop: WireDecimal | None = None
    proposed_target: WireDecimal | None = None
    expires_at: UtcDatetime | None = None

    @model_validator(mode="before")
    @classmethod
    def direction_for_proposal(cls, value: Any) -> Any:
        """Record LONG for every proposed entry in this spot-only version."""
        if (
            isinstance(value, dict)
            and value.get("proposed_entry") is not None
            and value.get("direction") is None
        ):
            return {**value, "direction": "LONG"}
        return value
