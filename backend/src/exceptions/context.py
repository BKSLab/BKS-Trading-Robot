"""Безопасный контракт ошибок source adapters для ingestion service."""

from src.exceptions.base import InfrastructureError


class NewsFetchError(InfrastructureError):
    """Ошибка fetch с кодом и ограниченной политикой повторных попыток."""

    def __init__(
        self,
        code: str,
        *,
        retryable: bool = False,
        retry_after: float | None = None,
    ) -> None:
        self.code = code
        self.retryable = retryable
        self.retry_after = retry_after
        super().__init__(f"Context source fetch failed: {code}.")
