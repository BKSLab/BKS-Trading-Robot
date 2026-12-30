"""LLM invocation and per-attempt budget boundaries."""

from collections.abc import Awaitable, Callable
from typing import Any, Protocol

from src.domain.llm import LlmAttemptReservation, LlmPromptMetadata, PromptCallResult, PromptKey

BeforeLlmAttempt = Callable[[LlmAttemptReservation], Awaitable[None]]


class PromptRunner(Protocol):
    def registry(self) -> list[LlmPromptMetadata]: ...

    def configuration_hash(self) -> str: ...

    def cache_identity(self, prompt_key: PromptKey) -> str: ...

    def validate_output(
        self, prompt_key: PromptKey, payload: dict[str, Any], input_payload: dict[str, Any]
    ) -> dict[str, Any]: ...

    async def run(
        self,
        prompt_key: PromptKey,
        input_payload: dict[str, Any],
        *,
        before_attempt: BeforeLlmAttempt,
    ) -> PromptCallResult: ...
