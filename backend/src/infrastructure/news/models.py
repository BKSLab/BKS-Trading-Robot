"""Bounded raw fetch contracts; normalization and scheduling are separate."""

from pydantic import BaseModel, ConfigDict, Field


class FetchPolicy(BaseModel):
    """Явные лимиты одного worker; worst case: attempts*timeout + retry pauses."""

    model_config = ConfigDict(frozen=True)

    max_response_bytes: int = Field(default=1_048_576, ge=1)
    max_timeout_seconds: float = Field(default=30, gt=0, allow_inf_nan=False)
    max_redirects: int = Field(default=3, ge=0, le=10)
    max_attempts: int = Field(default=3, ge=1, le=10)
    backoff_seconds: float = Field(default=0.5, ge=0, allow_inf_nan=False)
    max_retry_delay_seconds: float = Field(default=30, ge=0, allow_inf_nan=False)
    jitter_fraction: float = Field(default=0.2, ge=0, le=1, allow_inf_nan=False)
    circuit_failure_threshold: int = Field(default=3, ge=1)
    circuit_cooldown_seconds: float = Field(default=60, gt=0, allow_inf_nan=False)
    per_host_concurrency: int = Field(default=2, ge=1)
    max_connections: int = Field(default=16, ge=1)
