"""Explicit, bounded LLM resources and per-attempt currency budgets."""

from decimal import Decimal
from typing import Annotated
from urllib.parse import urlsplit

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

BudgetAmount = Annotated[Decimal, Field(ge=0, allow_inf_nan=False)]


class LlmSettings(BaseSettings):
    """Disabled by default; retry count includes the initial HTTP attempt."""

    model_config = SettingsConfigDict(
        env_prefix="LLM_", env_file=".env", extra="ignore", hide_input_in_errors=True
    )

    enabled: bool = False
    api_url: str = "https://polza.ai/api/v1/chat/completions"
    api_key: SecretStr | None = Field(default=None, repr=False)
    provider: str = Field(default="polza", min_length=1, max_length=100)
    model_news_extract: str = "qwen/qwen3-30b-a3b-instruct-2507"
    model_news_match: str = "qwen/qwen3-30b-a3b-instruct-2507"
    model_news_summary: str = "qwen/qwen3-30b-a3b-instruct-2507"
    model_situation: str = "deepseek/deepseek-v4.1-flash-1214"
    model_decision: str = "deepseek/deepseek-v4.1-flash-1214"
    model_explanation: str = "qwen/qwen3-30b-a3b-instruct-2507"
    timeout_seconds: float = Field(default=45, gt=0, le=120, allow_inf_nan=False)
    run_timeout_seconds: float = Field(default=300, gt=0, le=600, allow_inf_nan=False)
    max_concurrency: int = Field(default=2, ge=1, le=16)
    retries: int = Field(default=3, ge=1, le=5)
    retry_delay_seconds: float = Field(default=1, ge=0, le=30, allow_inf_nan=False)
    max_retry_delay_seconds: float = Field(default=10, ge=0, le=60, allow_inf_nan=False)
    max_input_bytes: int = Field(default=65536, ge=1024, le=262144)
    max_output_tokens: int = Field(default=2000, ge=64, le=16384)
    budget_currency: str = Field(default="RUB", pattern=r"^[A-Z]{3}$")
    daily_budget: BudgetAmount = Decimal("500")
    run_budget: BudgetAmount = Decimal("90")
    request_cost_ceiling: BudgetAmount = Decimal("5")
    proposal_fee_reserve_rate: Decimal = Field(
        default=Decimal("0.002"), ge=0, le=1, allow_inf_nan=False
    )
    max_daily_requests: int = Field(default=200, ge=1, le=100000)
    max_queue_size: int = Field(default=100, ge=1, le=10000)
    cache_ttl_seconds: int = Field(default=300, ge=0, le=86400)
    worker_poll_seconds: float = Field(default=2, gt=0, le=60, allow_inf_nan=False)
    lease_seconds: float = Field(default=660, gt=0, le=3600, allow_inf_nan=False)

    @field_validator("api_url")
    @classmethod
    def validate_api_url(cls, value: str) -> str:
        parts = urlsplit(value)
        if parts.scheme not in {"http", "https"} or not parts.hostname:
            raise ValueError("LLM_API_URL must be an absolute HTTP(S) URL")
        if (
            parts.username is not None
            or parts.password is not None
            or parts.fragment
            or parts.query
        ):
            raise ValueError(
                "LLM_API_URL cannot contain credentials, query parameters or fragments"
            )
        return value

    @field_validator(
        "model_news_extract",
        "model_news_match",
        "model_news_summary",
        "model_situation",
        "model_decision",
        "model_explanation",
    )
    @classmethod
    def validate_model_id(cls, value: str) -> str:
        if not value.strip() or len(value) > 200:
            raise ValueError("Model ID must contain 1 to 200 non-blank characters")
        return value

    @model_validator(mode="after")
    def validate_resource_order(self) -> "LlmSettings":
        if self.run_timeout_seconds < self.timeout_seconds:
            raise ValueError("run_timeout_seconds must cover one request timeout")
        if self.lease_seconds <= self.run_timeout_seconds:
            raise ValueError("lease_seconds must exceed run_timeout_seconds")
        if self.request_cost_ceiling <= 0:
            raise ValueError("request_cost_ceiling must be positive")
        return self
