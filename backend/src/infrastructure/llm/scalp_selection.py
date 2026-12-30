"""One bounded Polza request for the hourly selection only."""

import asyncio
import json
from collections.abc import Awaitable, Callable, Sequence
from decimal import Decimal
from urllib.parse import urlsplit

import httpx

from src.clients.llm import LlmClient
from src.core.llm_settings import LlmSettings
from src.exceptions import AppError
from src.exceptions.llm import LlmApiRequestError, LlmBudgetError
from src.services.scalp_selection import (
    ScalpSelectionAnswer,
    ScalpSelectionCall,
    ScalpSelectionCandidate,
    ScalpSelectionNews,
)

SCALP_SELECTION_MODEL = "deepseek/deepseek-v4.1-flash-1214"
_SELECTION_PROMPT = (
    "Choose zero, one or two distinct spot USDT pairs to WATCH for the next hour. "
    "Choose an impulse or rebound watch strategy for each selected pair. "
    "The input is numeric observations with past movement relative to round-trip costs, "
    "recent order flow and depth. When recent_history_comparable is true, use recent distinct "
    "raw BUY minutes to prioritize among qualified pairs. Break ties with lower spread, "
    "greater minimum book depth, then higher movement to cost. When it is false, compare "
    "movement to cost on the current data. This is a watchlist, never an order or prediction. "
    "Consider whether the potential movement justifies round-trip costs when choosing a strategy. "
    "Use only symbols listed in the input. If none are suitable, abstain with an empty list. "
    'Return exactly a JSON object with a picks array, e.g. {"picks":[]}. Each item must have '
    'only "symbol" (an input symbol) and "strategy" ("impulse" or "rebound"). No prose or prices.'
)
_SELECTION_TIMEOUT_SECONDS = 24
# Polza counts DeepSeek reasoning against the same budget as the final JSON.
_SELECTION_MAX_COMPLETION_TOKENS = 2000
_REVIEW_PROMPT = (
    _SELECTION_PROMPT.replace("the next hour", "the next 30 minutes")
    + " The JSON input contains qualified candidates, excluded pairs, and optional dated "
    "market news summaries. Never pick an excluded pair. Use impulse for directional "
    "continuation and rebound for a recovery after a decline. Assess market regime and pair "
    "conditions together. Pair-specific news applies only to its named symbol. Missing news "
    "means unknown coverage. An empty picks array means no new entries for this window."
)
SelectionReservation = Callable[[Decimal, str], Awaitable[None]]


class ScalpSelectionModel:
    """Optional model adapter sharing the configured provider connection pool."""

    def __init__(
        self,
        transport: httpx.AsyncClient,
        settings: LlmSettings,
        *,
        reserve: SelectionReservation | None = None,
    ) -> None:
        self._settings = settings
        self._reserve = reserve
        self._client = None
        endpoint = urlsplit(settings.api_url)
        if (
            settings.provider == "polza"
            and self.model_id == SCALP_SELECTION_MODEL
            and endpoint.scheme == "https"
            and endpoint.hostname in {"polza.ai", "api.polza.ai"}
            and settings.api_key is not None
            and settings.api_key.get_secret_value().strip()
        ):
            self._client = LlmClient(
                httpx_client=transport,
                url=settings.api_url,
                model=self.model_id,
                headers={"Authorization": "Bearer " + settings.api_key.get_secret_value()},
                timeout=min(settings.timeout_seconds, _SELECTION_TIMEOUT_SECONDS),
                retries=1,
            )

    @property
    def model_id(self) -> str:
        return self._settings.model_decision

    async def choose(
        self,
        ranked: Sequence[ScalpSelectionCandidate],
        *,
        news: Sequence[ScalpSelectionNews] | None = None,
        excluded: Sequence[ScalpSelectionCandidate] = (),
    ) -> ScalpSelectionCall:
        if not ranked:
            return ScalpSelectionCall(status="not_requested")
        if self._client is None:
            return ScalpSelectionCall(status="unavailable")
        settings = self._settings
        ceiling = settings.request_cost_ceiling
        if ceiling > min(settings.daily_budget, settings.run_budget):
            return ScalpSelectionCall(status="budget_blocked")
        if len(ranked) + len(excluded) > 6:
            return ScalpSelectionCall(status="invalid_response")
        candidates = [
            row.model_dump(
                mode="json",
                exclude={"eligible", "reason_codes"}
                | (set() if row.recent_history_comparable else {"recent_signal_history"}),
            )
            for row in ranked
        ]
        content = json.dumps(
            candidates
            if news is None
            else {
                "qualified": candidates,
                "excluded": [
                    {"symbol": row.symbol, "reasons": row.reason_codes} for row in excluded
                ],
                "news": [row.model_dump(mode="json") for row in news],
            },
            separators=(",", ":"),
            allow_nan=False,
        )
        if len(content.encode()) > settings.max_input_bytes:
            return ScalpSelectionCall(status="invalid_response")
        attempted = False

        async def before_attempt(attempt: int) -> None:
            nonlocal attempted
            if attempt != 1 or attempted:
                raise LlmBudgetError()
            if self._reserve is not None:
                await self._reserve(ceiling, settings.budget_currency)
            attempted = True

        try:
            async with asyncio.timeout(min(settings.timeout_seconds, _SELECTION_TIMEOUT_SECONDS)):
                result = await self._client.get_llm_response_with_metadata(
                    content,
                    _SELECTION_PROMPT if news is None else _REVIEW_PROMPT,
                    schema=ScalpSelectionAnswer,
                    max_completion_tokens=min(
                        settings.max_output_tokens, _SELECTION_MAX_COMPLETION_TOKENS
                    ),
                    before_attempt=before_attempt,
                )
        except (LlmBudgetError, AppError):
            return ScalpSelectionCall(status="budget_blocked", attempted=attempted)
        except LlmApiRequestError as error:
            return ScalpSelectionCall(
                status="invalid_response"
                if error.code == "llm_invalid_response"
                else "provider_error",
                attempted=attempted,
            )
        except TimeoutError:
            return ScalpSelectionCall(status="provider_error", attempted=attempted)
        if not isinstance(result.output, ScalpSelectionAnswer):
            return ScalpSelectionCall(status="invalid_response", attempted=attempted)
        return ScalpSelectionCall(
            status="success",
            attempted=attempted,
            picks=tuple(result.output.picks),
            cost_amount=result.cost_amount,
            cost_currency=result.cost_currency,
        )
