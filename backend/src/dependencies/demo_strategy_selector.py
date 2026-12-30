"""Bind the DEMO window selector to the shared Polza transport and budget."""

import httpx
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.core.settings import Settings
from src.dependencies.strategy_research import STRATEGY_GUIDANCE, selector_resources
from src.exceptions.llm import LlmApiRequestError
from src.services.demo_strategy_selector import (
    CandidateBook,
    DemoStrategyWindowSelector,
    RecentReady,
    SelectionInputs,
    WindowModelAnswer,
)
from src.services.strategy_selector import StrategySelectionAnswer

_PROMPT = (
    "Choose zero, one or two distinct symbols, one allowed strategy per symbol, "
    "for the next 30 minutes of long-only DEMO trading. Prefer abstention to weak signals. "
    "Use ready_last_15m as evidence of recent setup activity. Missing news is unknown. "
    "Each candle lists UTC open_time, open, high, low, close, volume. "
    "Output the JSON choice immediately. " + STRATEGY_GUIDANCE
)


def build_demo_strategy_selector(
    settings: Settings,
    sessions: async_sessionmaker[AsyncSession],
    transport: httpx.AsyncClient,
    inputs: SelectionInputs,
    *,
    recent_ready: RecentReady | None = None,
    book_reader: CandidateBook | None = None,
) -> DemoStrategyWindowSelector:
    research, llm = settings.strategies, settings.llm
    if not (
        settings.autopilot.all_strategy_demo
        and research.enabled
        and research.selector_enabled
        and llm.model_decision.startswith("deepseek/")
    ):
        raise ValueError("DEMO strategy windows require an enabled DeepSeek selector.")
    client, reserve = selector_resources(settings, sessions, transport, direct_answer=True)

    async def choose(payload: str) -> WindowModelAnswer:
        result = await client.get_llm_response_with_metadata(
            payload,
            _PROMPT,
            schema=StrategySelectionAnswer,
            max_completion_tokens=min(llm.max_output_tokens, 2000),
        )
        if not isinstance(result.output, StrategySelectionAnswer):
            raise LlmApiRequestError(code="llm_invalid_response")
        return WindowModelAnswer(
            picks=result.output.picks,
            cost_amount=result.cost_amount,
            cost_currency=result.cost_currency,
        )

    return DemoStrategyWindowSelector(
        research,
        inputs,
        choose,
        reserve,
        model=llm.model_decision,
        max_input_bytes=llm.max_input_bytes,
        recent_ready=recent_ready,
        book_reader=book_reader,
    )
