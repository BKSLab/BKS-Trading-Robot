"""Read-only hourly selection from the same numerical market facts as scalp signals."""

import asyncio
import re
from collections.abc import Awaitable, Callable, Sequence
from datetime import datetime, timedelta
from decimal import ROUND_FLOOR, Decimal, localcontext
from statistics import median
from typing import Annotated, Literal, Protocol

from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from src.core.autopilot_settings import AutopilotSettings
from src.core.clock import UtcNow, system_utc_now
from src.domain.autopilot import AutopilotSymbol
from src.domain.common import UtcDatetime, WireDecimal
from src.domain.context import ContextSnapshot
from src.domain.context.pipeline import ContextEventView, MarketContextPayload
from src.domain.scalp_selection_history import (
    RECENT_SIGNAL_WINDOW,
    ScalpHistoryStatus,
    ScalpRankMethod,
    ScalpRecentHistory,
    ScalpSignalCoverage,
    coverage_is_current,
    recent_rank_key,
)
from src.domain.scalping import ScalpEvaluation, ScalpStrategy
from src.exceptions import AppError
from src.services.scalping import ScalpMarketObservation

ScalpSelectionModelStatus = Literal[
    "not_requested",
    "success",
    "unavailable",
    "provider_error",
    "invalid_response",
    "budget_blocked",
]
ScalpSelectionReason = Literal[
    "selected",
    "abstain",
    "no_eligible_pairs",
    "model_unavailable",
    "model_error",
    "invalid_response",
    "budget_unavailable",
]
_KNOWN_MODEL_REASONS: dict[ScalpSelectionModelStatus, ScalpSelectionReason] = {
    "not_requested": "no_eligible_pairs",
    "success": "abstain",
    "unavailable": "model_unavailable",
    "provider_error": "model_error",
    "invalid_response": "invalid_response",
    "budget_blocked": "budget_unavailable",
}
# Hourly viability only checks usable data and execution cost. A temporary
# direction or absence of a particular candle setup belongs in the short loop.
_DIRECTIONAL = frozenset(
    {
        "scalp_no_signal",
        "scalp_book_sell_pressure",
        "scalp_flow_buy_pressure_insufficient",
    }
)
_BPS = Decimal(10000)
_REPORT_PRECISION = Decimal("0.0001")
_SafeReason = Annotated[str, Field(min_length=1, max_length=80)]
ScalpRecentSignalReader = Callable[
    [Sequence[AutopilotSymbol], datetime], Awaitable[tuple[ScalpSignalCoverage, ...]]
]


class ScalpSelectionPick(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    symbol: AutopilotSymbol
    strategy: ScalpStrategy


class ScalpSelectionAnswer(BaseModel):
    """The provider can choose only pair/strategy labels or an empty list."""

    model_config = ConfigDict(extra="forbid")

    picks: list[ScalpSelectionPick] = Field(max_length=2)

    @model_validator(mode="after")
    def check_unique_symbols(self) -> "ScalpSelectionAnswer":
        if len({pick.symbol for pick in self.picks}) != len(self.picks):
            raise ValueError("A pair may appear only once.")
        return self


class ScalpSelectionCandidate(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    symbol: AutopilotSymbol
    as_of: UtcDatetime
    eligible: bool = False
    reason_codes: tuple[_SafeReason, ...] = Field(default=(), max_length=40)
    candle_count: int | None = Field(default=None, ge=0)
    suggested_strategy: ScalpStrategy | None = None
    observed_setup: ScalpStrategy | None = None
    horizon_minutes: int | None = Field(default=None, ge=1)
    target_notional: WireDecimal | None = None
    taker_fee: WireDecimal | None = None
    spread_bps: WireDecimal | None = None
    bid_depth_quote: WireDecimal | None = None
    ask_depth_quote: WireDecimal | None = None
    flow_trade_count: int | None = Field(default=None, ge=0)
    flow_quote: WireDecimal | None = None
    flow_buy_ratio: WireDecimal | None = None
    book_imbalance: WireDecimal | None = None
    prior5_change_bps: WireDecimal | None = None
    net_target_bps: WireDecimal | None = None
    movement_bps: WireDecimal | None = None
    round_trip_cost_bps: WireDecimal | None = None
    movement_to_cost: WireDecimal | None = None
    recent_signal_history: ScalpSignalCoverage | None = None
    recent_history_comparable: bool = False


class ScalpSelectionNews(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    symbol: AutopilotSymbol
    snapshot_id: int = Field(ge=1)
    as_of: UtcDatetime
    generated_at: UtcDatetime
    valid_until: UtcDatetime
    health: Literal["ok", "degraded", "stale", "insufficient_data"]
    market_risk: Literal["unknown", "normal", "elevated"]
    upcoming_topics: tuple[str, ...]
    recent_topics: tuple[str, ...]
    trend_kinds: tuple[str, ...]


ScalpNewsReader = Callable[
    [Sequence[AutopilotSymbol], datetime], Awaitable[tuple[ScalpSelectionNews, ...]]
]


def selection_news(
    snapshot: ContextSnapshot, symbol: AutopilotSymbol, cutoff: datetime
) -> ScalpSelectionNews | None:
    """Leave publication text and instructions outside the selection prompt."""
    generated = snapshot.generated_at
    if (
        snapshot.id is None
        or generated is None
        or symbol not in snapshot.symbols
        or not snapshot.as_of <= generated <= cutoff < snapshot.valid_until
    ):
        return None
    try:
        payload = MarketContextPayload.model_validate(snapshot.payload)
    except ValidationError:
        return None
    if payload.health.overall in {"stale", "insufficient_data"}:
        return None

    def topics(events: Sequence[ContextEventView]) -> tuple[str, ...]:
        return tuple(
            dict.fromkeys(
                view.event.event_type
                for view in events
                if view.event.observed_at <= cutoff
                and view.event.status != "retracted"
                and (view.event.published_at is None or view.event.published_at <= cutoff)
                and (not view.event.symbols or symbol in view.event.symbols)
                and re.fullmatch(r"[a-z][a-z0-9_]{0,47}", view.event.event_type)
            )
        )[:6]

    return ScalpSelectionNews(
        symbol=symbol,
        snapshot_id=snapshot.id,
        as_of=snapshot.as_of,
        generated_at=generated,
        valid_until=snapshot.valid_until,
        health=payload.health.overall,
        market_risk=payload.market_regime_context.risk_level,
        upcoming_topics=topics(payload.upcoming_events),
        recent_topics=topics(payload.recent_events),
        trend_kinds=tuple(
            dict.fromkeys(
                trend.kind
                for trend in payload.trends
                if trend.as_of <= cutoff and (not trend.symbols or symbol in trend.symbols)
            )
        ),
    )


class ScalpHourSelection(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    picks: tuple[ScalpSelectionPick, ...] = Field(default=(), max_length=2)
    ranking: tuple[ScalpSelectionPick, ...] = Field(default=(), max_length=2)
    candidates: tuple[ScalpSelectionCandidate, ...] = Field(default=(), max_length=6)
    selected_at: UtcDatetime
    model: str | None = Field(default=None, max_length=200)
    reason: ScalpSelectionReason
    model_attempted: bool = False
    model_status: ScalpSelectionModelStatus = "not_requested"
    rank_method: ScalpRankMethod = "movement_to_cost"
    recent_history: ScalpRecentHistory | None = None
    news_context: tuple[ScalpSelectionNews, ...] | None = None
    cost_amount: WireDecimal | None = None
    cost_currency: str | None = Field(default=None, pattern=r"^[A-Z]{3}$")


class ScalpSelectionCall(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    picks: tuple[ScalpSelectionPick, ...] = Field(default=(), max_length=2)
    status: ScalpSelectionModelStatus
    attempted: bool = False
    cost_amount: WireDecimal | None = None
    cost_currency: str | None = Field(default=None, pattern=r"^[A-Z]{3}$")


class ScalpSelectionModelPort(Protocol):
    @property
    def model_id(self) -> str: ...

    async def choose(
        self,
        ranked: Sequence[ScalpSelectionCandidate],
        *,
        news: Sequence[ScalpSelectionNews] | None = None,
        excluded: Sequence[ScalpSelectionCandidate] = (),
    ) -> ScalpSelectionCall: ...


class ScalpSelectionFacts(Protocol):
    async def observe_market(
        self, symbol: str, policy: AutopilotSettings
    ) -> ScalpMarketObservation | ScalpEvaluation: ...


def _decimal(features: dict[str, object], key: str) -> Decimal | None:
    value = features.get(key)
    return value if isinstance(value, Decimal) and value.is_finite() else None


def _rounded(value: Decimal | None) -> Decimal | None:
    if value is None:
        return None
    with localcontext() as context:
        context.prec = 100
        return value.quantize(_REPORT_PRECISION)


def _cost_bps(
    observation: ScalpMarketObservation, evaluation: ScalpEvaluation, policy: AutopilotSettings
) -> Decimal | None:
    bid = observation.book.best_bid
    tick = observation.instrument.tick_size
    entry = _decimal(evaluation.features, "entry_cost_quote")
    qty = _decimal(evaluation.features, "sellable_base_quantity")
    dust = _decimal(evaluation.features, "retained_dust_base")
    fee = observation.fee.taker_fee_rate
    if bid is None or entry is None or entry <= 0 or qty is None or dust is None or tick <= 0:
        return None
    # Value the no-move round trip at the current bid less modeled exit
    # slippage. Mark residual base at the same price as the signal evaluator.
    slippage = 1 - policy.scalp.exit_slippage_bps / _BPS
    exit_price = (bid.price * slippage / tick).to_integral_value(rounding=ROUND_FLOOR) * tick
    if (
        exit_price <= 0
        or qty < observation.instrument.min_order_qty
        or qty * exit_price < observation.instrument.min_order_amt
        or (
            observation.instrument.max_order_qty is not None
            and qty > observation.instrument.max_order_qty
        )
        or (
            observation.instrument.max_order_amt is not None
            and qty * exit_price > observation.instrument.max_order_amt
        )
    ):
        return None
    return (entry - (qty * (1 - fee) + dust) * exit_price) * _BPS / entry


def _screen(
    symbol: AutopilotSymbol,
    policy: AutopilotSettings,
    observation: ScalpMarketObservation | ScalpEvaluation,
) -> ScalpSelectionCandidate:
    if isinstance(observation, ScalpEvaluation):
        return ScalpSelectionCandidate(
            symbol=symbol, as_of=observation.as_of, reason_codes=tuple(observation.reason_codes)
        )
    reasons = []
    if len(observation.candles) != 60:
        reasons.append("selection_requires_60_closed_candles")
    elif max(candle.open_time for candle in observation.candles) != (
        observation.history_cutoff - timedelta(minutes=1)
    ):
        reasons.append("scalp_candle_latest_missing")
    if observation.flow_continuity is not True:
        reasons.append("scalp_flow_continuity_unavailable")
    if (
        observation.instrument.quote_coin != "USDT"
        or observation.instrument.base_coin != symbol.removesuffix("USDT")
    ):
        reasons.append("scalp_instrument_scope_invalid")
    if reasons:
        return ScalpSelectionCandidate(
            symbol=symbol,
            as_of=observation.as_of,
            candle_count=len(observation.candles),
            reason_codes=tuple(reasons),
        )
    evaluation = observation.evaluate(symbol, policy)
    features = evaluation.features
    reasons = [reason for reason in evaluation.reason_codes if reason not in _DIRECTIONAL]
    flow_quote = _decimal(features, "flow_quote")
    if flow_quote is not None and flow_quote < policy.target_notional:
        reasons.append("flow_quote_below_target_notional")
    horizon = max(1, (policy.max_hold_seconds + 59) // 60)
    change = _decimal(features, "prior5_change_bps")
    movement_bps = round_trip_cost_bps = movement_to_cost = None
    if not reasons:
        with localcontext() as context:
            context.prec = 80
            costs = _cost_bps(observation, evaluation, policy)
            if costs is None or costs <= 0:
                reasons.append("round_trip_cost_unavailable")
            else:
                history = sorted(observation.candles, key=lambda candle: candle.open_time)
                motion = median(
                    (max(candle.high for candle in window) - min(candle.low for candle in window))
                    * _BPS
                    / window[0].open
                    for window in (
                        history[offset : offset + horizon]
                        for offset in range(len(history) - horizon + 1)
                    )
                )
                score = motion / costs
                movement_bps = _rounded(motion)
                round_trip_cost_bps = _rounded(costs)
                movement_to_cost = _rounded(score)
    suggested = evaluation.strategy or (
        "rebound"
        if change is not None and change <= -policy.scalp.rebound_decline_bps
        else "impulse"
    )
    count = features.get("flow_trade_count")
    return ScalpSelectionCandidate(
        symbol=symbol,
        as_of=observation.as_of,
        eligible=not reasons,
        reason_codes=tuple(dict.fromkeys(reasons)),
        candle_count=len(observation.candles),
        suggested_strategy=suggested if not reasons else None,
        observed_setup=evaluation.strategy,
        horizon_minutes=horizon,
        target_notional=policy.target_notional,
        taker_fee=observation.fee.taker_fee_rate,
        spread_bps=_rounded(_decimal(features, "spread_bps")),
        bid_depth_quote=_rounded(_decimal(features, "bid_depth_quote")),
        ask_depth_quote=_rounded(_decimal(features, "ask_depth_quote")),
        flow_trade_count=count if isinstance(count, int) else None,
        flow_quote=_rounded(flow_quote),
        flow_buy_ratio=_rounded(_decimal(features, "flow_buy_ratio")),
        book_imbalance=_rounded(_decimal(features, "book_imbalance")),
        prior5_change_bps=_rounded(change),
        net_target_bps=_rounded(_decimal(features, "net_target_bps")),
        movement_bps=movement_bps,
        round_trip_cost_bps=round_trip_cost_bps,
        movement_to_cost=movement_to_cost,
    )


class ScalpHourSelector:
    """Compare the same observations numerically and through one bounded model call."""

    def __init__(
        self,
        signals: ScalpSelectionFacts,
        model: ScalpSelectionModelPort | None,
        *,
        recent_signals: ScalpRecentSignalReader | None = None,
        news: ScalpNewsReader | None = None,
        utc_now: UtcNow = system_utc_now,
    ) -> None:
        self._signals = signals
        self._model = model
        self._recent_signals = recent_signals
        self._news = news
        self._now = utc_now

    async def _read_news(
        self, symbols: Sequence[AutopilotSymbol], cutoff: datetime
    ) -> tuple[ScalpSelectionNews, ...]:
        if self._news is None:
            return ()
        try:
            async with asyncio.timeout(2):
                rows = await self._news(symbols, cutoff)
        except (AppError, TimeoutError, OSError):
            return ()
        return tuple(
            row
            for row in rows
            if row.symbol in symbols and row.as_of <= row.generated_at <= cutoff < row.valid_until
        )

    async def _read_recent_signals(
        self, symbols: Sequence[AutopilotSymbol], cutoff: datetime
    ) -> tuple[ScalpSignalCoverage, ...] | None:
        if self._recent_signals is None:
            return None
        try:
            async with asyncio.timeout(2):
                result = tuple(
                    ScalpSignalCoverage.model_validate(row)
                    for row in await self._recent_signals(symbols, cutoff)
                )
            received = {item.symbol for item in result}
            if len(result) != len(received) or not received.issubset(symbols):
                return None
            if any(
                item.last_closed_at is not None
                and not (cutoff - RECENT_SIGNAL_WINDOW <= item.last_closed_at < cutoff)
                for item in result
            ):
                return None
            return result
        except (AppError, OSError, ValueError, TypeError):
            return None

    @staticmethod
    def _recent_key(
        candidate: ScalpSelectionCandidate,
    ) -> tuple[int, Decimal, Decimal, Decimal, str]:
        coverage = candidate.recent_signal_history
        assert coverage is not None
        depth = (
            min(candidate.bid_depth_quote, candidate.ask_depth_quote)
            if candidate.bid_depth_quote is not None and candidate.ask_depth_quote is not None
            else None
        )
        return recent_rank_key(
            symbol=candidate.symbol,
            raw_buy_minutes=coverage.raw_buy_minutes,
            spread_bps=candidate.spread_bps,
            minimum_depth_quote=depth,
            movement_to_cost=candidate.movement_to_cost,
        )

    async def select(self, policy: AutopilotSettings) -> ScalpHourSelection:
        async def read(symbol: AutopilotSymbol) -> ScalpSelectionCandidate:
            observation = await self._signals.observe_market(symbol, policy)
            if isinstance(observation, ScalpEvaluation) and (
                "scalp_fee_unavailable" in observation.reason_codes
            ):
                await asyncio.sleep(0.25)
                observation = await self._signals.observe_market(symbol, policy)
            return _screen(symbol, policy, observation)

        cutoff = self._now()
        history = None
        if policy.rank_by_recent_signals:
            history = await self._read_recent_signals(policy.watch_symbols, cutoff)
        news = (
            await self._read_news(policy.watch_symbols, cutoff)
            if policy.selection_review_seconds
            else None
        )
        candidates = tuple(await asyncio.gather(*(read(s) for s in policy.watch_symbols)))
        rank_method: ScalpRankMethod = "movement_to_cost"
        recent_history = None
        if policy.rank_by_recent_signals:
            eligible = {row.symbol for row in candidates if row.eligible}
            coverage_by_symbol = {row.symbol: row for row in history or ()}
            usable = eligible.issubset(coverage_by_symbol) and coverage_is_current(
                [coverage_by_symbol[symbol] for symbol in eligible], cutoff
            )
            history_status: ScalpHistoryStatus = (
                "unavailable"
                if history is None
                else "no_eligible_pairs"
                if not eligible
                else "sufficient"
                if usable
                else "insufficient_coverage"
            )
            if usable:
                rank_method = "recent_raw_buy_minutes"
            recent_history = ScalpRecentHistory(
                window_start=cutoff - RECENT_SIGNAL_WINDOW,
                cutoff=cutoff,
                status=history_status,
                coverage=history or (),
            )
            candidates = tuple(
                row.model_copy(
                    update={
                        "recent_signal_history": coverage_by_symbol.get(row.symbol),
                        "recent_history_comparable": usable and row.eligible,
                    }
                )
                for row in candidates
            )
        ranked = [candidate for candidate in candidates if candidate.eligible]
        if rank_method == "recent_raw_buy_minutes":
            ranked.sort(key=self._recent_key)
        else:
            ranked.sort(key=lambda row: (-(row.movement_to_cost or Decimal(0)), row.symbol))
        ranking = tuple(
            ScalpSelectionPick(symbol=row.symbol, strategy=row.suggested_strategy)
            for row in ranked[:2]
            if row.suggested_strategy is not None
        )
        selected_at = self._now()
        model = self._model
        call = ScalpSelectionCall(status="not_requested")
        if ranked:
            if model is None:
                call = ScalpSelectionCall(status="unavailable")
            elif news is None:
                call = await model.choose(ranked)
            else:
                call = await model.choose(
                    ranked, news=news, excluded=tuple(row for row in candidates if not row.eligible)
                )
        symbols = {row.symbol for row in ranked}
        picks = call.picks
        status = call.status
        if status != "success":
            picks = ()
        elif len({pick.symbol for pick in picks}) != len(picks) or any(
            pick.symbol not in symbols for pick in picks
        ):
            status, picks = "invalid_response", ()
        return ScalpHourSelection(
            picks=picks,
            ranking=ranking,
            candidates=candidates,
            selected_at=selected_at,
            model=model.model_id if model is not None else None,
            reason="selected" if status == "success" and picks else _KNOWN_MODEL_REASONS[status],
            model_attempted=call.attempted,
            model_status=status,
            rank_method=rank_method,
            recent_history=recent_history,
            news_context=news,
            cost_amount=call.cost_amount,
            cost_currency=call.cost_currency,
        )
