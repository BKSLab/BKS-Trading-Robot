"""Public exception hierarchy of the application."""

from src.exceptions.base import (
    AppError,
    BackfillError,
    ConfigurationError,
    DomainError,
    DomainValidationError,
    DuplicateOrderIntentError,
    EntriesPausedError,
    InfrastructureError,
    InvalidOrderTransitionError,
    NotFoundError,
    RepositoryError,
    RiskCheckRejected,
    SubmissionOutcomeUnknownError,
)

__all__ = [
    "AppError",
    "BackfillError",
    "ConfigurationError",
    "DomainError",
    "DomainValidationError",
    "DuplicateOrderIntentError",
    "EntriesPausedError",
    "InfrastructureError",
    "InvalidOrderTransitionError",
    "NotFoundError",
    "RepositoryError",
    "RiskCheckRejected",
    "SubmissionOutcomeUnknownError",
]
