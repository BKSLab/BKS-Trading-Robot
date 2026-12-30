"""LLM request/content boundaries adapted from LLM_CLIENT_REFERENCE.md."""


class LlmClientRequestError(Exception):
    """One transport attempt failed; safe diagnostic only."""

    def __init__(self, message: str, *, retryable: bool = True) -> None:
        super().__init__(message)
        self.retryable = retryable


class LlmClientContentError(Exception):
    """One response is empty or fails JSON/schema validation."""


class LlmApiRequestError(Exception):
    """Final client failure with no provider data in the public diagnostic."""

    status_code = 502
    detail = "Не удалось выполнить AI-анализ. Материал сохранён для повторной обработки."
    code = "llm_unavailable"

    def __init__(
        self,
        error_details: str = "LLM unavailable",
        *,
        retryable: bool = True,
        attempts: int = 0,
        code: str = "llm_unavailable",
    ) -> None:
        super().__init__(self.detail)
        self.error_details = error_details
        self.retryable = retryable
        self.attempts = attempts
        self.code = code


class LlmInputError(Exception):
    status_code = 422
    detail = "Входные данные AI-анализа не прошли проверку."
    code = "llm_input_invalid"

    def __init__(self, code: str = "llm_input_invalid") -> None:
        super().__init__(self.detail)
        self.code = code


class LlmBudgetError(Exception):
    status_code = 503
    detail = "Не удалось проверить бюджет AI-анализа."
    code = "llm_budget_error"


class LlmBudgetExceededError(LlmBudgetError):
    status_code = 429
    detail = "Достигнут лимит запросов или бюджета AI-анализа."
    code = "llm_budget_exceeded"


class LlmUnavailableError(Exception):
    status_code = 503
    detail = "AI-анализ выключен или не настроен."
    code = "llm_unavailable"
