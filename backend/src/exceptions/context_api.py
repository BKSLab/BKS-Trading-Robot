"""Client-safe conflicts and throttling for context administration."""

from src.exceptions import AppError


class ContextConflictError(AppError):
    status_code = 409


class ContextCheckRateLimitError(AppError):
    status_code = 429
