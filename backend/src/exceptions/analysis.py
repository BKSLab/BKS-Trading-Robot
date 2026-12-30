"""Safe adapter failure contract for observation-only analysis."""

from src.exceptions import AppError


class AnalysisProviderError(AppError):
    status_code = 502
