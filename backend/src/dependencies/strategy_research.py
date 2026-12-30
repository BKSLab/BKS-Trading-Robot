"""Compose the optional Polza observer and the strategy catalog."""

from collections.abc import Awaitable, Callable
from datetime import datetime
from urllib.parse import urlsplit

import httpx
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.clients.llm import LlmClient
from src.core.settings import Settings
from src.domain.strategies.contracts import STRATEGY_IDS
from src.exceptions import AppError
from src.infrastructure.persistence.repositories.llm import reserve_selector_attempt
from src.services.strategy_evaluation import strategy_configuration_hash
from src.services.strategy_selector import StrategySelectionAnswer, StrategySelector

STRATEGY_GUIDANCE = (
    "Use the supplied candle facts and dated news classifications. Favor microtrend for gentle "
    "uptrends, pullback for established uptrends with correction, range_breakout for compression, "
    "breakout_retest after recent breaks, vwap_reversion for sideways markets after a deviation, "
    "orderbook_imbalance for highly liquid cases, impulse for sharp continuation and rebound for "
    "recovery after a decline. Never propose orders or risk changes. "
    'Return JSON {"picks":[{"symbol":"...","strategy":"..."}]} with IDs allowed for each pair. '
    "An empty list is a valid response."
)
_PROMPT = (
    "Choose zero or more valid (symbol, strategy) combinations for short-lived observation. "
    + STRATEGY_GUIDANCE
)


def strategy_catalog(settings: Settings) -> dict[str, object]:
    """Expose the active policy and calculation parameters of each strategy."""
    policy = settings.strategies
    return {
        "symbols": list(settings.bybit.bybit_tracked_symbols),
        "config_hash": strategy_configuration_hash(
            policy, settings.autopilot.scalp, settings.autopilot.target_notional
        ),
        "shadow_all_pairs": policy.shadow_all_pairs,
        "strategies": [
            {
                "strategy_id": name,
                "version": "scalp_v1",
                "mode": "legacy",
                "enabled": settings.autopilot.enabled,
                "shadow_enabled": policy.enabled and policy.observe_legacy,
                "parameters": settings.autopilot.scalp.model_dump(mode="json"),
            }
            for name in ("impulse", "rebound")
        ]
        + [
            {
                "strategy_id": name,
                "version": "1.0",
                "mode": (
                    "demo"
                    if settings.autopilot.all_strategy_demo
                    else "shadow_only"
                    if name == "orderbook_imbalance"
                    else "shadow"
                ),
                "enabled": policy.enabled and name in policy.active,
                "symbols": [
                    symbol
                    for symbol in settings.bybit.bybit_tracked_symbols
                    if name in policy.for_symbol(symbol).active
                ],
                "parameters": (
                    policy.orderbook if name == "orderbook_imbalance" else policy.candle
                ).model_dump(mode="json"),
            }
            for name in STRATEGY_IDS
        ],
    }


def selector_resources(
    settings: Settings,
    sessions: async_sessionmaker[AsyncSession],
    transport: httpx.AsyncClient,
    *,
    direct_answer: bool = False,
) -> tuple[LlmClient, Callable[[datetime, int], Awaitable[bool]]]:
    """Share one-attempt transport and the durable Polza selector budget."""
    research, llm = settings.strategies, settings.llm
    endpoint = urlsplit(llm.api_url)
    if (
        llm.provider != "polza"
        or endpoint.scheme != "https"
        or endpoint.hostname not in {"polza.ai", "api.polza.ai"}
        or llm.api_key is None
        or not llm.api_key.get_secret_value().strip()
    ):
        raise ValueError("The strategy research selector requires configured Polza access.")
    client = LlmClient(
        httpx_client=transport,
        url=llm.api_url,
        model=llm.model_decision,
        headers={"Authorization": "Bearer " + llm.api_key.get_secret_value()},
        timeout=min(llm.timeout_seconds, 24),
        retries=1,
        extra_payload={"reasoning": {"enabled": False}} if direct_answer else None,
    )

    async def reserve(at: datetime, slot: int) -> bool:
        if llm.request_cost_ceiling > llm.run_budget:
            return False
        async with sessions() as session, session.begin():
            return await reserve_selector_attempt(
                session,
                provider=llm.provider,
                currency=llm.budget_currency,
                now=at,
                slot=slot,
                requested_amount=llm.request_cost_ceiling,
                daily_budget=llm.daily_budget,
                max_daily_requests=llm.max_daily_requests,
                selector_max_calls_per_day=research.selector_max_calls_per_day,
            )

    return client, reserve


def build_strategy_selector(
    settings: Settings,
    sessions: async_sessionmaker[AsyncSession],
    transport: httpx.AsyncClient,
) -> StrategySelector | None:
    """Enable periodic selection only for the research profile."""
    research, llm = settings.strategies, settings.llm
    if not research.selector_enabled or settings.autopilot.all_strategy_demo:
        return None
    client, reserve = selector_resources(settings, sessions, transport)

    async def choose(payload: str) -> StrategySelectionAnswer | None:
        if len(payload.encode("utf-8")) > llm.max_input_bytes:
            return None
        try:
            result = await client.get_llm_response_with_metadata(
                payload,
                _PROMPT,
                schema=StrategySelectionAnswer,
                max_completion_tokens=min(llm.max_output_tokens, 2000),
            )
        except AppError:
            return None
        return result.output if isinstance(result.output, StrategySelectionAnswer) else None

    return StrategySelector(research, choose, reserve)
