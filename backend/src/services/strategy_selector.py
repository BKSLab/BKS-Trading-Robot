"""Validate time-bounded LLM choices for the experimental strategy observer."""

import asyncio
import json
from collections.abc import Awaitable, Callable, Mapping
from datetime import datetime, timedelta
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from src.core.clock import UtcNow, system_utc_now
from src.core.strategy_settings import StrategyResearchSettings
from src.domain.common import UtcDatetime
from src.domain.scalp_replay import canonical, digest
from src.domain.strategies.contracts import LEGACY_STRATEGY_IDS, StrategyContext, TradingStrategyId


class StrategyPick(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    symbol: str
    strategy: TradingStrategyId


class StrategySelectionAnswer(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    picks: tuple[StrategyPick, ...] = Field(max_length=48)


class StrategySelection(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    selection_id: str
    data_asof: UtcDatetime
    activated_at: UtcDatetime
    valid_until: UtcDatetime
    picks: tuple[StrategyPick, ...]

    def for_symbol(self, symbol: str) -> tuple[TradingStrategyId, ...]:
        """Return the allowed strategy IDs for one pair."""
        return tuple(pick.strategy for pick in self.picks if pick.symbol == symbol)


class StrategySelector:
    """Refresh research labels using one reserved provider call per slot."""

    def __init__(
        self,
        policy: StrategyResearchSettings,
        choose: Callable[[str], Awaitable[StrategySelectionAnswer | None]],
        reserve: Callable[[datetime, int], Awaitable[bool]],
        *,
        utc_now: UtcNow = system_utc_now,
    ) -> None:
        self._policy, self._choose, self._reserve, self._now = policy, choose, reserve, utc_now
        self._selection: StrategySelection | None = None
        self._lock = asyncio.Lock()

    def current(
        self, as_of: datetime, *, signal_at: datetime | None = None
    ) -> StrategySelection | None:
        """Use the active decision only if it was already available at the market event."""
        decision = self._selection
        event_at = as_of if signal_at is None else signal_at
        if (
            decision is not None
            and decision.activated_at <= event_at <= as_of < decision.valid_until
        ):
            return decision
        return None

    def _allowed(self, symbol: str) -> tuple[TradingStrategyId, ...]:
        legacy = LEGACY_STRATEGY_IDS if self._policy.observe_legacy else ()
        return (*self._policy.for_symbol(symbol).active, *legacy)

    async def refresh(
        self,
        contexts: Mapping[str, StrategyContext],
        news: Mapping[str, dict[str, Any] | None],
    ) -> StrategySelection | None:
        """Fetch one plan for eligible pairs without granting execution authority."""
        async with self._lock:
            now = self._now()
            interval = self._policy.selector_interval_seconds
            ready = [
                context
                for context in contexts.values()
                if timedelta(0)
                <= now - context.as_of
                <= timedelta(seconds=self._policy.reference_max_age_seconds)
                and context.candles_1m
                and context.book is not None
                and context.book_continuous
                and not context.reference_stale
                and not context.news_context_stale
                and not context.news_shock
                and self._allowed(context.symbol)
            ]
            if not ready:
                return None
            slot = int(now.timestamp()) // interval
            if not await self._reserve(now, slot):
                return None
            payload = []
            for context in sorted(ready, key=lambda row: row.symbol):
                payload.append(
                    {
                        "symbol": context.symbol,
                        "allowed_strategies": self._allowed(context.symbol),
                        "as_of": context.as_of.isoformat(),
                        "minutes": [
                            row.model_dump(mode="json") for row in context.candles_1m[-12:]
                        ],
                        "five_minutes": [
                            row.model_dump(mode="json") for row in context.candles_5m[-4:]
                        ],
                        "news": news.get(context.symbol),
                    }
                )
            answer = await self._choose(
                json.dumps(
                    {"pairs": payload},
                    separators=(",", ":"),
                )
            )
            if answer is None:
                return None
            allowed = {
                (row.symbol, strategy) for row in ready for strategy in self._allowed(row.symbol)
            }
            requested = {(pick.symbol, pick.strategy) for pick in answer.picks}
            if len(requested) != len(answer.picks) or not requested.issubset(allowed):
                return None
            activated = self._now()
            expires = now + timedelta(seconds=interval)
            as_of = max(row.as_of for row in ready)
            if not as_of <= now <= activated < expires:
                return None
            self._selection = StrategySelection(
                selection_id=digest(canonical({"slot": slot, "picks": sorted(requested)})),
                data_asof=as_of,
                activated_at=activated,
                valid_until=expires,
                picks=answer.picks,
            )
            return self._selection
