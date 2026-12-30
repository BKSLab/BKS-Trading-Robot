"""Chat Completions client adapted from vera_rag_service/LLM_CLIENT_REFERENCE.md.

The reference request/extraction/retry interface is retained. Logging excludes
provider bodies and validation input; permanent 4xx errors fail immediately.
"""

import asyncio
import functools
import logging
import random
import re
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Any, Generic, TypeVar, get_args

import httpx
from pydantic import BaseModel, ValidationError
from pydantic_core.core_schema import ErrorType

from src.exceptions.llm import LlmApiRequestError, LlmClientContentError, LlmClientRequestError

logger = logging.getLogger(__name__)
PydanticModel = TypeVar("PydanticModel", bound=BaseModel)
ResponseValue = TypeVar("ResponseValue")
BeforeAttempt = Callable[[int], Awaitable[None]]
_VALIDATION_ERROR_TYPES = frozenset(get_args(ErrorType))
_MAX_VALIDATION_ISSUES = 5
_MAX_VALIDATION_PATH_LENGTH = 128


@dataclass(frozen=True)
class LlmClientResult(Generic[ResponseValue]):
    """Aggregate telemetry; unknown attempts never become zero-cost requests."""

    output: ResponseValue
    latency_ms: int
    attempts: int
    tokens_input: int | None
    tokens_output: int | None
    cost_amount: Decimal | None
    cost_currency: str | None


def _token_count(value: object) -> int | None:
    return value if type(value) is int and value >= 0 else None


@dataclass
class _CallTelemetry:
    attempts: int = 0
    tokens_input: int | None = 0
    tokens_output: int | None = 0
    cost_amount: Decimal | None = Decimal(0)
    cost_currency: str | None = None

    def record(self, response: dict[str, Any] | None) -> None:
        usage = response.get("usage") if response else None
        if not isinstance(usage, dict):
            self.tokens_input = self.tokens_output = self.cost_amount = None
            self.cost_currency = None
            return
        tokens_input = _token_count(usage.get("prompt_tokens", usage.get("input_tokens")))
        tokens_output = _token_count(usage.get("completion_tokens", usage.get("output_tokens")))
        self.tokens_input = (
            self.tokens_input + tokens_input
            if self.tokens_input is not None and tokens_input is not None
            else None
        )
        self.tokens_output = (
            self.tokens_output + tokens_output
            if self.tokens_output is not None and tokens_output is not None
            else None
        )
        if "cost_rub" in usage:
            # Polza's cost_rub explicitly names RUB; cost is an alias, not another charge.
            currency, raw_cost = "RUB", usage["cost_rub"]
        else:
            currency = usage.get("cost_currency", usage.get("currency"))
            raw_cost = usage.get("cost")
        if (
            not isinstance(currency, str)
            or re.fullmatch(r"[A-Z]{3}", currency) is None
            or not isinstance(raw_cost, str | float | int | Decimal)
            or isinstance(raw_cost, bool)
        ):
            self.cost_amount = self.cost_currency = None
            return
        try:
            cost = Decimal(str(raw_cost))
        except InvalidOperation:
            self.cost_amount = self.cost_currency = None
            return
        if not cost.is_finite() or cost < 0:
            self.cost_amount = self.cost_currency = None
            return
        if self.cost_currency is not None and self.cost_currency != currency:
            self.cost_amount = self.cost_currency = None
            return
        if self.cost_amount is not None:
            self.cost_amount += cost
            self.cost_currency = currency


def _validation_issues(error: ValidationError, schema: type[BaseModel]) -> list[dict[str, str]]:
    """Keep bounded native error codes and trusted schema fields, never input keys."""
    document = schema.model_json_schema()
    field_names = {
        name
        for definition in (document, *document.get("$defs", {}).values())
        for name in definition.get("properties", {})
    }
    issues = []
    native_issues = error.errors(include_url=False, include_context=False, include_input=False)
    for issue in native_issues[:_MAX_VALIDATION_ISSUES]:
        path = (
            ".".join(
                str(part) if isinstance(part, int) else part if part in field_names else "*"
                for part in issue["loc"][:8]
            )[:_MAX_VALIDATION_PATH_LENGTH]
            or "$"
        )
        error_type = issue["type"] if issue["type"] in _VALIDATION_ERROR_TYPES else "unknown"
        issues.append({"path": path, "type": error_type})
    return issues


class LlmClient:
    """Reusable HTTPX client for OpenAI-compatible Chat Completions APIs."""

    DEFAULT_TIMEOUT_SECONDS = 90
    DEFAULT_RETRIES = 3
    DEFAULT_RETRY_DELAY = 1.0
    DEFAULT_MAX_RETRY_DELAY = 30.0
    JITTER_RATIO = 0.1

    def __init__(
        self,
        httpx_client: httpx.AsyncClient,
        model: str,
        url: str,
        headers: dict[str, str],
        temperature: float | None = None,
        stream: bool = False,
        timeout: float = DEFAULT_TIMEOUT_SECONDS,
        retries: int = DEFAULT_RETRIES,
        delay: float = DEFAULT_RETRY_DELAY,
        max_delay: float = DEFAULT_MAX_RETRY_DELAY,
        extra_payload: dict[str, Any] | None = None,
    ) -> None:
        self.httpx_client = httpx_client
        self.model = model
        self.url = url
        self.headers = headers
        self.temperature = temperature
        self.stream = stream
        self.timeout = timeout
        self.retries = retries
        self.delay = delay
        self.max_delay = max_delay
        self.extra_payload = extra_payload or {}

    def _get_backoff_delay(self, attempt: int) -> float:
        base = min(self.max_delay, self.delay * (2.0 ** (attempt - 1)))
        return base + base * self.JITTER_RATIO * random.random()

    async def _send_request_to_llm(self, payload: dict[str, Any]) -> dict[str, Any]:
        try:
            response = await self.httpx_client.post(
                self.url,
                headers=self.headers,
                json=payload,
                timeout=self.timeout,
            )
            response.raise_for_status()
        except httpx.HTTPStatusError as error:
            code = error.response.status_code
            raise LlmClientRequestError(
                f"HTTP {code}",
                retryable=code == 429 or code >= 500,
            ) from None
        except httpx.RequestError as error:
            raise LlmClientRequestError(type(error).__name__) from None
        try:
            data = response.json()
        except ValueError:
            raise LlmClientContentError("Invalid JSON response envelope") from None
        if not isinstance(data, dict):
            raise LlmClientContentError("Invalid response envelope")
        return data

    def _extract_content(self, response: dict[str, Any]) -> str:
        try:
            content = response["choices"][0]["message"]["content"]
        except (KeyError, IndexError, TypeError):
            raise LlmClientContentError("Missing message content") from None
        if not isinstance(content, str) or not content.strip():
            raise LlmClientContentError("Empty message content")
        return content

    def _extract_validated(
        self, response: dict[str, Any], schema: type[PydanticModel]
    ) -> PydanticModel:
        content = self._extract_content(response)
        try:
            return schema.model_validate_json(content)
        except ValidationError as error:
            logger.warning(
                "LLM schema validation failed error_count=%s issues=%s",
                error.error_count(),
                _validation_issues(error, schema),
            )
            raise LlmClientContentError("Response failed schema validation") from None

    async def _fetch_with_retries(
        self,
        payload: dict[str, Any],
        extractor: Callable[[dict[str, Any]], ResponseValue],
        *,
        before_attempt: BeforeAttempt | None = None,
        telemetry: _CallTelemetry | None = None,
    ) -> ResponseValue:
        last_error: Exception | None = None
        for attempt in range(1, self.retries + 1):
            if before_attempt is not None:
                await before_attempt(attempt)
            response_received = False
            if telemetry is not None:
                telemetry.attempts = attempt
            try:
                response = await self._send_request_to_llm(payload)
                response_received = True
                if telemetry is not None:
                    telemetry.record(response)
                return extractor(response)
            except LlmClientContentError as error:
                if telemetry is not None and not response_received:
                    telemetry.record(None)
                last_error = error
                logger.warning(
                    "LLM content validation failed attempt=%s/%s reason=%s",
                    attempt,
                    self.retries,
                    error,
                )
            except LlmClientRequestError as error:
                if telemetry is not None:
                    telemetry.record(None)
                last_error = error
                logger.warning(
                    "LLM request failed attempt=%s/%s reason=%s", attempt, self.retries, error
                )
                if not error.retryable:
                    raise LlmApiRequestError(
                        str(error), retryable=False, attempts=attempt
                    ) from None
            if attempt < self.retries:
                await asyncio.sleep(self._get_backoff_delay(attempt))
        code = (
            "llm_invalid_response"
            if isinstance(last_error, LlmClientContentError)
            else "llm_unavailable"
        )
        raise LlmApiRequestError(str(last_error), attempts=self.retries, code=code) from None

    async def get_llm_response(
        self,
        content: str,
        prompt: str,
        model: str | None = None,
        schema: type[PydanticModel] | None = None,
        max_completion_tokens: int = 6000,
    ) -> str | PydanticModel:
        """Return text or a validated model using the reference client interface."""
        return await self._request_response(content, prompt, model, schema, max_completion_tokens)

    async def get_llm_response_with_metadata(
        self,
        content: str,
        prompt: str,
        model: str | None = None,
        schema: type[PydanticModel] | None = None,
        max_completion_tokens: int = 6000,
        *,
        before_attempt: BeforeAttempt | None = None,
    ) -> LlmClientResult[str | PydanticModel]:
        """Return validated output and safe telemetry for all transport attempts."""
        telemetry = _CallTelemetry()
        started = time.monotonic()
        output = await self._request_response(
            content,
            prompt,
            model,
            schema,
            max_completion_tokens,
            before_attempt=before_attempt,
            telemetry=telemetry,
        )
        return LlmClientResult(
            output=output,
            latency_ms=max(0, round((time.monotonic() - started) * 1000)),
            attempts=telemetry.attempts,
            tokens_input=telemetry.tokens_input,
            tokens_output=telemetry.tokens_output,
            cost_amount=telemetry.cost_amount,
            cost_currency=telemetry.cost_currency,
        )

    async def _request_response(
        self,
        content: str,
        prompt: str,
        model: str | None,
        schema: type[PydanticModel] | None,
        max_completion_tokens: int,
        *,
        before_attempt: BeforeAttempt | None = None,
        telemetry: _CallTelemetry | None = None,
    ) -> str | PydanticModel:
        payload: dict[str, Any] = {
            "model": model or self.model,
            "messages": [
                {"role": "system", "content": prompt},
                {"role": "user", "content": content},
            ],
            "max_completion_tokens": max_completion_tokens,
            "stream": self.stream,
        }
        if self.temperature is not None:
            payload["temperature"] = self.temperature
        if schema:
            payload["response_format"] = {"type": "json_object"}
        payload.update(self.extra_payload)
        extractor = (
            functools.partial(self._extract_validated, schema=schema)
            if schema
            else self._extract_content
        )
        return await self._fetch_with_retries(
            payload, extractor, before_attempt=before_attempt, telemetry=telemetry
        )
