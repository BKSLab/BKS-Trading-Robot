"""Read-only coverage and deterministic ranking over historical raw scalp decisions."""

from collections.abc import Iterable, Sequence
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, StrictBool, model_validator

from src.domain.autopilot import AutopilotIteration, AutopilotSymbol
from src.domain.common import UtcDatetime, ensure_utc

RECENT_SIGNAL_WINDOW = timedelta(hours=1)
MIN_RECENT_SIGNAL_MINUTES = 30
MAX_RECENT_SIGNAL_ROWS = 6 * 60 * 60
_MISSING_FACTS = frozenset(
    {
        "scalp_book_scope_invalid",
        "scalp_book_source_time_missing",
        "scalp_book_future",
        "scalp_book_stale",
        "scalp_book_depth_insufficient",
        "scalp_book_values_invalid",
        "scalp_book_crossed",
        "scalp_flow_scope_invalid",
        "scalp_flow_duplicate",
        "scalp_flow_future",
        "scalp_flow_values_invalid",
        "scalp_flow_continuity_unavailable",
        "scalp_flow_window_incomplete",
        "scalp_instrument_invalid",
        "scalp_notional_invalid",
        "scalp_fee_rates_invalid",
    }
)
_Positive = Annotated[Decimal, Field(gt=0, allow_inf_nan=False)]


class RecentScalpPoll(BaseModel):
    """Minimum immutable facts needed for one observation's history coverage."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    symbol: AutopilotSymbol
    created_at: UtcDatetime
    observed_at: UtcDatetime | None
    bar_open_time: UtcDatetime | None
    raw_action: Literal["buy", "no_trade"] | None
    data_available: StrictBool | None
    cost_geometry: StrictBool | None
    flow_continuity: StrictBool | None
    flow_window_covered: StrictBool | None
    spread_bps: _Positive | None
    bid_depth_quote: _Positive | None
    ask_depth_quote: _Positive | None
    reason_codes: tuple[str, ...] | None

    @model_validator(mode="after")
    def check_raw_buy(self) -> "RecentScalpPoll":
        if self.raw_action == "buy" and (
            self.data_available is False
            or self.cost_geometry is False
            or self.flow_continuity is False
            or self.flow_window_covered is False
            or self.reason_codes
        ):
            raise ValueError("A raw BUY conflicts with its recorded scalp checks.")
        return self

    @classmethod
    def from_iteration(cls, iteration: AutopilotIteration) -> "RecentScalpPoll | None":
        """Project persisted API exports using the same scope as the live SQL read."""
        if iteration.environment != "demo" or iteration.metadata.get("source") != "scalp_v1":
            return None
        decision = iteration.decision or {}
        features = decision.get("features") or {}
        if not isinstance(features, dict):
            raise ValueError("Malformed raw scalp features.")
        stages = features.get("funnel_v1") or {}
        if not isinstance(stages, dict):
            raise ValueError("Malformed scalp funnel checks.")
        return cls(
            symbol=iteration.symbol,
            created_at=iteration.created_at,
            observed_at=decision.get("as_of"),
            bar_open_time=features.get("signal_bar_open_time"),
            raw_action=decision.get("action"),
            data_available=stages.get("data_available"),
            cost_geometry=stages.get("cost_geometry"),
            flow_continuity=features.get("flow_continuity"),
            flow_window_covered=features.get("flow_window_covered"),
            spread_bps=features.get("spread_bps"),
            bid_depth_quote=features.get("bid_depth_quote"),
            ask_depth_quote=features.get("ask_depth_quote"),
            reason_codes=decision.get("reason_codes"),
        )


class ScalpSignalCoverage(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    symbol: AutopilotSymbol
    observed_minutes: int = Field(ge=0, le=60, strict=True)
    raw_buy_minutes: int = Field(ge=0, le=60, strict=True)
    last_closed_at: UtcDatetime | None = None

    @model_validator(mode="after")
    def check_counts(self) -> "ScalpSignalCoverage":
        if self.raw_buy_minutes > self.observed_minutes or (
            (self.last_closed_at is None) != (self.observed_minutes == 0)
        ):
            raise ValueError("Inconsistent scalp minute coverage.")
        return self


ScalpRankMethod = Literal["movement_to_cost", "recent_raw_buy_minutes"]
ScalpHistoryStatus = Literal[
    "sufficient", "insufficient_coverage", "unavailable", "no_eligible_pairs"
]


class ScalpRecentHistory(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    window_start: UtcDatetime
    cutoff: UtcDatetime
    status: ScalpHistoryStatus
    coverage: tuple[ScalpSignalCoverage, ...] = Field(default=(), max_length=6)


def _closed_at(poll: RecentScalpPoll, start: datetime, cutoff: datetime) -> datetime | None:
    bar, observed = poll.bar_open_time, poll.observed_at
    if (
        bar is None
        or observed is None
        or bar.second
        or bar.microsecond
        or not start <= poll.created_at <= observed < cutoff
        or poll.raw_action is None
        or poll.data_available is not True
        or poll.cost_geometry is None
        or poll.flow_continuity is not True
        or poll.flow_window_covered is not True
        or poll.spread_bps is None
        or poll.bid_depth_quote is None
        or poll.ask_depth_quote is None
        or poll.reason_codes is None
        or not _MISSING_FACTS.isdisjoint(poll.reason_codes)
    ):
        return None
    closed_at = bar + timedelta(minutes=1)
    return closed_at if start <= closed_at <= observed else None


def summarize_recent_signals(
    symbols: Sequence[AutopilotSymbol], polls: Iterable[RecentScalpPoll], cutoff: datetime
) -> tuple[ScalpSignalCoverage, ...]:
    """Count unique closed minutes per pair, keeping BUY if any usable poll passed."""
    cutoff = ensure_utc(cutoff)
    start = cutoff - RECENT_SIGNAL_WINDOW
    covered: dict[AutopilotSymbol, dict[datetime, bool]] = {symbol: {} for symbol in symbols}
    for poll in polls:
        if poll.symbol not in covered:
            continue
        candle_close = _closed_at(poll, start, cutoff)
        if candle_close is None:
            continue
        existing = covered[poll.symbol]
        existing[candle_close] = existing.get(candle_close, False) or poll.raw_action == "buy"
    return tuple(
        ScalpSignalCoverage(
            symbol=symbol,
            observed_minutes=len(minutes),
            raw_buy_minutes=sum(minutes.values()),
            last_closed_at=max(minutes, default=None),
        )
        for symbol, minutes in covered.items()
    )


def coverage_is_current(coverage: Sequence[ScalpSignalCoverage], cutoff: datetime) -> bool:
    cutoff = ensure_utc(cutoff)
    return bool(coverage) and all(
        row.observed_minutes >= MIN_RECENT_SIGNAL_MINUTES
        and row.last_closed_at is not None
        and cutoff - RECENT_SIGNAL_WINDOW <= row.last_closed_at < cutoff
        for row in coverage
    )


def recent_rank_key(
    *,
    symbol: AutopilotSymbol,
    raw_buy_minutes: int,
    spread_bps: Decimal | None,
    minimum_depth_quote: Decimal | None,
    movement_to_cost: Decimal | None,
) -> tuple[int, Decimal, Decimal, Decimal, str]:
    return (
        -raw_buy_minutes,
        spread_bps if spread_bps is not None else Decimal("Infinity"),
        -(minimum_depth_quote or Decimal(0)),
        -(movement_to_cost or Decimal(0)),
        symbol,
    )
