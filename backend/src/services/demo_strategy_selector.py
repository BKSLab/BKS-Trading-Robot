"""Single, budgeted strategy decision for one DEMO half-hour window."""

import json
from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import datetime, timedelta
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError
from sqlalchemy.exc import SQLAlchemyError

from src.core.autopilot_settings import AutopilotSettings
from src.core.clock import UtcNow, system_utc_now
from src.core.strategy_settings import StrategyResearchSettings
from src.domain.common import UtcDatetime, WireDecimal
from src.domain.market.models import Candle, OrderBook
from src.domain.strategies.contracts import LEGACY_STRATEGY_IDS, StrategyContext, TradingStrategyId
from src.exceptions import AppError
from src.exceptions.llm import LlmApiRequestError
from src.services.scalp_selection import ScalpSelectionModelStatus, ScalpSelectionReason
from src.services.strategy_selector import StrategyPick, StrategySelectionAnswer

SelectionInputs = Callable[
    [], tuple[Mapping[str, StrategyContext], Mapping[str, dict[str, Any] | None]]
]
RecentReady = Callable[[str, TradingStrategyId, datetime], int]
CandidateBook = Callable[[str, int], OrderBook | None]


def _candle_columns(rows: Sequence[Candle]) -> list[list[str]]:
    return [
        [
            row.open_time.isoformat(),
            str(row.open),
            str(row.high),
            str(row.low),
            str(row.close),
            str(row.volume),
        ]
        for row in rows
    ]


class WindowNews(BaseModel, frozen=True):
    """Only dated classifications may cross the provider boundary."""

    snapshot_id: int = Field(ge=1)
    as_of: UtcDatetime
    generated_at: UtcDatetime | None = None
    valid_until: UtcDatetime
    risk: Literal["unknown", "normal", "elevated"]
    trends: tuple[
        Literal[
            "operational_alert",
            "macro_upcoming",
            "news_burst",
            "market_sentiment_change",
            "stale_data",
        ],
        ...,
    ]
    news_shock: bool


class WindowCandidate(BaseModel, frozen=True):
    symbol: str
    as_of: UtcDatetime
    allowed_strategies: tuple[TradingStrategyId, ...]
    spread_bps: WireDecimal
    imbalance_top5: WireDecimal | None
    news: WindowNews | None
    ready_last_15m: dict[TradingStrategyId, int] = Field(default_factory=dict)


class WindowModelAnswer(StrategySelectionAnswer):
    """Cost comes from the response envelope, outside the model-generated JSON."""

    cost_amount: WireDecimal | None = None
    cost_currency: str | None = None


class DemoStrategySelection(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    picks: tuple[StrategyPick, ...] = Field(max_length=2)
    fallback_picks: tuple[StrategyPick, ...] = Field(default=(), max_length=2)
    selected_at: UtcDatetime
    data_asof: UtcDatetime
    model: str
    reason: ScalpSelectionReason
    model_status: ScalpSelectionModelStatus
    model_attempted: bool
    candidates: tuple[WindowCandidate, ...]
    cost_amount: WireDecimal | None
    cost_currency: str | None


def _candidate(
    context: StrategyContext,
    raw_news: dict[str, Any] | None,
    policy: StrategyResearchSettings,
    cutoff: datetime,
    book_reader: CandidateBook | None,
) -> WindowCandidate | None:
    book = (
        book_reader(context.symbol, policy.max_book_age_ms)
        if book_reader is not None
        else context.book
    )
    quote_at = cutoff if book_reader is not None else context.as_of
    age = timedelta(seconds=policy.reference_max_age_seconds)
    if (
        context.reference_stale
        or context.news_context_stale
        or context.news_shock
        or not timedelta(0) <= cutoff - context.as_of <= age
        or not context.candles_1m
        or not context.book_continuous
        or book is None
        or book.symbol != context.symbol
        or not timedelta(0)
        <= quote_at - book.received_at
        <= timedelta(milliseconds=policy.max_book_age_ms)
        or (
            book_reader is None and book.exchange_time is not None and book.exchange_time > quote_at
        )
        or book.spread_bps is None
        or not 0 < book.spread_bps <= policy.max_spread_bps
    ):
        return None
    close = context.candles_1m[-1].open_time + timedelta(minutes=1)
    if cutoff - close > age:
        return None
    for minutes, bars in ((1, context.candles_1m[-12:]), (5, context.candles_5m[-4:])):
        if any(
            row.symbol != context.symbol
            or row.interval != str(minutes)
            or not row.is_closed
            or row.open_time + timedelta(minutes=minutes) > context.as_of
            for row in bars
        ):
            return None
    news = None
    if raw_news is not None:
        try:
            news = WindowNews.model_validate(raw_news)
        except ValidationError:
            return None
        if (
            news.news_shock
            or (news.risk == "elevated" and "news_burst" in news.trends)
            or not news.as_of
            <= (news.generated_at or news.as_of)
            <= context.as_of
            <= cutoff
            < news.valid_until
        ):
            return None
    allowed = (*policy.active, *(LEGACY_STRATEGY_IDS if policy.observe_legacy else ()))
    if book_reader is not None and "orderbook_imbalance" in allowed:
        fee = context.taker_fee
        if (
            fee is None
            or policy.orderbook.target_bps
            < fee * 20_000 + 2 * policy.slippage_bps_per_side + policy.min_net_bps
            or book_reader(context.symbol, policy.orderbook.max_book_age_ms) is None
        ):
            allowed = tuple(strategy for strategy in allowed if strategy != "orderbook_imbalance")
    if not allowed:
        return None
    return WindowCandidate(
        symbol=context.symbol,
        as_of=context.as_of,
        allowed_strategies=allowed,
        spread_bps=book.spread_bps,
        imbalance_top5=book.imbalance(5),
        news=news,
    )


class DemoStrategyWindowSelector:
    """The DB reservation serializes concurrent callers across processes."""

    def __init__(
        self,
        research: StrategyResearchSettings,
        inputs: SelectionInputs,
        choose: Callable[[str], Awaitable[WindowModelAnswer]],
        reserve: Callable[[datetime, int], Awaitable[bool]],
        *,
        model: str,
        max_input_bytes: int,
        recent_ready: RecentReady | None = None,
        book_reader: CandidateBook | None = None,
        utc_now: UtcNow = system_utc_now,
    ) -> None:
        self._research, self._inputs = research, inputs
        self._choose, self._reserve = choose, reserve
        self._model, self._max_input_bytes, self._now = model, max_input_bytes, utc_now
        self._recent_ready, self._book_reader = recent_ready, book_reader

    def _candidates(
        self, policy: AutopilotSettings, cutoff: datetime
    ) -> list[tuple[WindowCandidate, StrategyContext]]:
        contexts, news = self._inputs()
        candidates = []
        for symbol in policy.watch_symbols:
            context = contexts.get(symbol)
            if context is None or context.symbol != symbol:
                continue
            candidate = _candidate(
                context,
                news.get(symbol),
                self._research.for_symbol(symbol),
                cutoff,
                self._book_reader,
            )
            if candidate is not None:
                if self._recent_ready is not None:
                    counts = {
                        strategy: self._recent_ready(symbol, strategy, cutoff)
                        for strategy in candidate.allowed_strategies
                    }
                    allowed = candidate.allowed_strategies
                    if policy.rank_by_recent_signals and len(allowed) > 1:
                        allowed = tuple(strategy for strategy in allowed if counts[strategy])
                    if not allowed:
                        continue
                    candidate = candidate.model_copy(
                        update={"allowed_strategies": allowed, "ready_last_15m": counts}
                    )
                candidates.append((candidate, context))
        return candidates

    def ready(self, policy: AutopilotSettings) -> bool:
        """Report data readiness without reserving or calling the model."""
        return bool(self._candidates(policy, self._now()))

    async def select(self, policy: AutopilotSettings) -> DemoStrategySelection:
        cutoff = self._now()
        candidates: dict[str, WindowCandidate] = {}
        answer: WindowModelAnswer | None = None
        interval = policy.selection_review_seconds

        def finish(
            status: ScalpSelectionModelStatus,
            reason: ScalpSelectionReason,
            picks: tuple[StrategyPick, ...] = (),
        ) -> DemoStrategySelection:
            now = self._now()
            fallback: tuple[StrategyPick, ...] = ()
            if (
                policy.rank_fallback_on_abstain
                and (status in {"invalid_response", "provider_error"} or reason == "abstain")
                and cutoff <= now < cutoff + timedelta(seconds=interval)
            ):
                ranked = []
                for candidate, _ in self._candidates(policy, now):
                    original = candidates.get(candidate.symbol)
                    if original is None:
                        continue
                    for strategy in candidate.allowed_strategies:
                        if strategy in original.allowed_strategies:
                            ranked.append(
                                (
                                    -candidate.ready_last_15m.get(strategy, 0),
                                    candidate.spread_bps,
                                    candidate.symbol,
                                    strategy,
                                )
                            )
                chosen: dict[str, StrategyPick] = {}
                for _, _, symbol, strategy in sorted(ranked):
                    if symbol not in chosen:
                        chosen[symbol] = StrategyPick(symbol=symbol, strategy=strategy)
                    if len(chosen) == 2:
                        break
                fallback = tuple(chosen.values())
            return DemoStrategySelection(
                selected_at=now,
                data_asof=cutoff,
                model=self._model,
                model_status=status,
                reason=reason,
                picks=picks,
                fallback_picks=fallback,
                model_attempted=status in {"success", "provider_error", "invalid_response"},
                candidates=tuple(candidates.values()),
                cost_amount=answer.cost_amount if answer else None,
                cost_currency=answer.cost_currency if answer else None,
            )

        if not (
            policy.all_strategy_demo and self._research.enabled and self._research.selector_enabled
        ):
            return finish("unavailable", "model_unavailable")
        pairs = []
        for candidate, context in self._candidates(policy, cutoff):
            candidates[candidate.symbol] = candidate
            pairs.append(
                {
                    **candidate.model_dump(mode="json"),
                    "minutes": _candle_columns(context.candles_1m[-12:]),
                    "five_minutes": _candle_columns(context.candles_5m[-4:]),
                }
            )
        if not pairs:
            return finish("not_requested", "no_eligible_pairs")
        payload = json.dumps({"pairs": pairs}, separators=(",", ":"))
        if len(payload.encode("utf-8")) > self._max_input_bytes:
            return finish("unavailable", "model_unavailable")
        try:
            reserved = await self._reserve(cutoff, int(cutoff.timestamp()) // interval)
        except (AppError, SQLAlchemyError, OSError, TimeoutError):
            reserved = False
        if not reserved:
            return finish("budget_blocked", "budget_unavailable")
        try:
            answer = await self._choose(payload)
        except LlmApiRequestError as error:
            if error.code == "llm_invalid_response":
                return finish("invalid_response", "invalid_response")
            return finish("provider_error", "model_error")
        except (AppError, OSError, TimeoutError):
            return finish("provider_error", "model_error")
        picks = answer.picks
        if (
            len(picks) > 2
            or len({pick.symbol for pick in picks}) != len(picks)
            or any(
                pick.symbol not in candidates
                or pick.strategy not in candidates[pick.symbol].allowed_strategies
                for pick in picks
            )
            or not cutoff <= self._now() < cutoff + timedelta(seconds=interval)
        ):
            return finish("invalid_response", "invalid_response")
        if self._book_reader is not None:
            current = {
                candidate.symbol: candidate.allowed_strategies
                for candidate, _ in self._candidates(policy, self._now())
            }
            picks = tuple(pick for pick in picks if pick.strategy in current.get(pick.symbol, ()))
        return finish("success", "selected" if picks else "abstain", picks)
