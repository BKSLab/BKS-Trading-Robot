"""Bounded prompt invocation with per-transport-attempt admission."""

import asyncio
import hashlib
import json
from datetime import datetime
from decimal import Decimal
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from src.clients.llm import LlmClient
from src.core.llm_settings import LlmSettings
from src.domain.common import UtcDatetime
from src.domain.llm import (
    EvidenceId,
    LlmAttemptReservation,
    LlmPromptMetadata,
    LlmSymbol,
    PromptCallResult,
    PromptKey,
)
from src.exceptions.llm import LlmApiRequestError, LlmInputError, LlmUnavailableError
from src.infrastructure.llm.prompts import PROMPTS, get_prompt
from src.services.ports.llm import BeforeLlmAttempt


class _InputBoundary(BaseModel):
    model_config = ConfigDict(extra="ignore")

    symbol: LlmSymbol
    as_of: UtcDatetime
    valid_until: UtcDatetime
    evidence_ids: list[EvidenceId] = Field(max_length=200)


def _json_default(value: object) -> str:
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, Decimal) and value.is_finite():
        return str(value)
    raise ValueError("Unsupported input value")


def _check_shape(value: object) -> None:
    remaining = [(value, 0)]
    nodes = 0
    while remaining:
        item, depth = remaining.pop()
        nodes += 1
        if depth > 20 or nodes > 20000:
            raise LlmInputError("llm_input_too_large")
        if isinstance(item, dict):
            if any(not isinstance(key, str) for key in item):
                raise LlmInputError()
            remaining.extend((child, depth + 1) for child in item.values())
        elif isinstance(item, list):
            remaining.extend((child, depth + 1) for child in item)
        elif not isinstance(item, str | int | float | bool | Decimal | datetime | type(None)):
            raise LlmInputError()


def _input_boundary(input_payload: dict[str, Any]) -> _InputBoundary:
    try:
        boundary = _InputBoundary.model_validate(input_payload)
    except ValidationError:
        raise LlmInputError() from None
    if boundary.valid_until <= boundary.as_of:
        raise LlmInputError()
    if len(set(boundary.evidence_ids)) != len(boundary.evidence_ids):
        raise LlmInputError()
    return boundary


def _validate_references(payload: object, allowed: set[int], *, expected_symbol: str) -> None:
    if isinstance(payload, dict):
        for key, item in payload.items():
            if key == "evidence_ids" and isinstance(item, list):
                if len(item) != len(set(item)) or any(value not in allowed for value in item):
                    raise ValueError("Output contains invalid evidence references")
            elif key == "symbol" and item != expected_symbol:
                raise ValueError("Output changed the input symbol")
            _validate_references(item, allowed, expected_symbol=expected_symbol)
    elif isinstance(payload, list):
        for item in payload:
            _validate_references(item, allowed, expected_symbol=expected_symbol)


def _model_id(settings: LlmSettings, prompt_key: PromptKey) -> str:
    value = getattr(settings, f"model_{prompt_key}")
    if not isinstance(value, str):
        raise ValueError("Invalid model configuration")
    return value


def prompt_registry(settings: LlmSettings) -> list[LlmPromptMetadata]:
    """Build safe registry metadata even when no provider resources exist."""
    return [
        LlmPromptMetadata(
            prompt_key=definition.prompt_key,
            title=definition.title,
            model_id=_model_id(settings, definition.prompt_key),
            prompt_version=definition.version,
        )
        for definition in PROMPTS
    ]


def configuration_hash(settings: LlmSettings) -> str:
    """Hash effective instructions and public settings without an API key or client."""
    payload = {
        "settings": settings.model_dump(mode="json", exclude={"api_key"}),
        "prompts": [
            {
                **metadata.model_dump(mode="json"),
                "system_prompt": definition.system_prompt(),
            }
            for metadata, definition in zip(prompt_registry(settings), PROMPTS, strict=True)
        ],
    }
    encoded = json.dumps(payload, sort_keys=True, ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def cache_identity(settings: LlmSettings, prompt_key: PromptKey) -> str:
    """Identify response semantics independently of credentials and admission limits."""
    payload = {
        "provider": settings.provider,
        "api_url": settings.api_url,
        "model_id": _model_id(settings, prompt_key),
        "max_output_tokens": settings.max_output_tokens,
        "system_prompt": get_prompt(prompt_key).system_prompt(),
    }
    encoded = json.dumps(payload, sort_keys=True, ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


class StructuredPromptRunner:
    """Use static system prompts, strict JSON schemas and a shared concurrency limit."""

    def __init__(
        self, client: LlmClient, settings: LlmSettings, *, semaphore: asyncio.Semaphore
    ) -> None:
        self._client = client
        self._settings = settings
        self._semaphore = semaphore

    def registry(self) -> list[LlmPromptMetadata]:
        """Return prompt order, versions and per-call models without credentials."""
        return prompt_registry(self._settings)

    def configuration_hash(self) -> str:
        """Hash effective instructions and public settings; never include the API key."""
        return configuration_hash(self._settings)

    def cache_identity(self, prompt_key: PromptKey) -> str:
        """Invalidate cached output when this prompt's effective request changes."""
        return cache_identity(self._settings, prompt_key)

    def validate_output(
        self, prompt_key: PromptKey, payload: dict[str, Any], input_payload: dict[str, Any]
    ) -> dict[str, Any]:
        """Revalidate cached or provider output against the current facts without HTTP."""
        boundary = _input_boundary(input_payload)
        definition = get_prompt(prompt_key)
        try:
            output = definition.schema.model_validate(payload)
            result: dict[str, Any] = output.model_dump(mode="json")
            _validate_references(
                result, set(boundary.evidence_ids), expected_symbol=boundary.symbol
            )
            valid_until = getattr(output, "valid_until", None)
            as_of = getattr(output, "as_of", boundary.as_of)
            if (
                not isinstance(valid_until, datetime)
                or valid_until <= boundary.as_of
                or valid_until > boundary.valid_until
                or as_of != boundary.as_of
            ):
                raise ValueError("Output changed the input validity interval")
        except (ValidationError, ValueError, TypeError):
            raise LlmApiRequestError(
                "Response failed context validation", retryable=False, code="llm_invalid_response"
            ) from None
        return result

    async def run(
        self,
        prompt_key: PromptKey,
        input_payload: dict[str, Any],
        *,
        before_attempt: BeforeLlmAttempt,
    ) -> PromptCallResult:
        """Reserve every attempt before HTTP and never retain a database connection."""
        if not self._settings.enabled:
            raise LlmUnavailableError()
        boundary = _input_boundary(input_payload)
        _check_shape(input_payload)
        try:
            content = json.dumps(
                input_payload,
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
                allow_nan=False,
                default=_json_default,
            )
        except (ValueError, TypeError, OverflowError):
            raise LlmInputError() from None
        if len(content.encode("utf-8")) > self._settings.max_input_bytes:
            raise LlmInputError("llm_input_too_large")
        definition = get_prompt(prompt_key)
        model_id = self._model_id(prompt_key)

        async def reserve(attempt: int) -> None:
            await before_attempt(
                LlmAttemptReservation(
                    prompt_key=prompt_key,
                    model_id=model_id,
                    attempt=attempt,
                    reservation_amount=self._settings.request_cost_ceiling,
                    currency=self._settings.budget_currency,
                )
            )

        try:
            async with asyncio.timeout(self._settings.run_timeout_seconds):
                async with self._semaphore:
                    response = await self._client.get_llm_response_with_metadata(
                        content,
                        definition.system_prompt()
                        + "\nAPP_BOUNDARY_JSON:\n"
                        + boundary.model_dump_json(),
                        model=model_id,
                        schema=definition.schema,
                        max_completion_tokens=self._settings.max_output_tokens,
                        before_attempt=reserve,
                    )
        except TimeoutError:
            raise LlmApiRequestError("LLM operation timeout", code="llm_timeout") from None
        if not isinstance(response.output, BaseModel):
            raise LlmApiRequestError("Missing structured output", code="llm_invalid_response")
        output_payload = self.validate_output(
            prompt_key, response.output.model_dump(mode="json"), input_payload
        )
        return PromptCallResult(
            output_payload=output_payload,
            latency_ms=response.latency_ms,
            tokens_input=response.tokens_input,
            tokens_output=response.tokens_output,
            cost_usd=response.cost_amount if response.cost_currency == "USD" else None,
            cost_amount=response.cost_amount,
            cost_currency=response.cost_currency,
            attempts=response.attempts,
        )

    def _model_id(self, prompt_key: PromptKey) -> str:
        return _model_id(self._settings, prompt_key)
