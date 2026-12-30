"""Private, bounded LLM journal API; configuration responses contain no credentials."""

from pydantic import BaseModel, ConfigDict, Field

from src.domain.common import UtcDatetime, WireDecimal
from src.domain.llm import LlmEnvironment, LlmPromptMetadata, LlmRun, LlmSymbol


class LlmCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    snapshot_id: int = Field(gt=0, strict=True, description="Durable context snapshot id.")
    symbol: LlmSymbol = Field(description="Supported spot symbol.")


class LlmRunResponse(BaseModel):
    run: LlmRun
    received_at: UtcDatetime


class LlmCreateResponse(LlmRunResponse):
    is_replay: bool


class LlmRunsResponse(BaseModel):
    items: list[LlmRun]
    limit: int
    offset: int
    environment: LlmEnvironment
    received_at: UtcDatetime


class LlmConfigLimits(BaseModel):
    timeout_seconds: float
    run_timeout_seconds: float
    max_output_tokens: int
    max_concurrency: int
    daily_budget: WireDecimal
    run_budget: WireDecimal
    budget_currency: str
    max_daily_requests: int


class LlmConfigResponse(BaseModel):
    enabled: bool
    configured: bool
    provider: str
    prompts: list[LlmPromptMetadata]
    limits: LlmConfigLimits
    received_at: UtcDatetime
