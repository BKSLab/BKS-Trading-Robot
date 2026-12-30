"""Safe mock-analysis contracts; production provider selection is intentionally absent."""

from decimal import Decimal
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from src.domain.common import TradingEnvironment, UtcDatetime, WireDecimal
from src.domain.context.pipeline import MarketContextPayload

AnalysisStatus = Literal["mock_observation", "insufficient_data", "stale", "invalid", "failed"]


class AnalysisInput(BaseModel):
    """Bounded structured facts, never arbitrary instructions or trade commands."""

    model_config = ConfigDict(extra="forbid", frozen=True)
    schema_version: Literal["1"] = "1"
    snapshot_id: int = Field(ge=1)
    symbol: Literal["BTCUSDT", "ETHUSDT"]
    as_of: UtcDatetime
    valid_until: UtcDatetime
    source_input_hash: str
    context: MarketContextPayload | None = None
    limitations: list[str] = Field(default_factory=list, max_length=20)

    @model_validator(mode="after")
    def forbid_trading_commands(self) -> "AnalysisInput":
        """Known command fields are invalid at any structured context depth."""

        def contains(value: object) -> bool:
            if isinstance(value, dict):
                return any(
                    key
                    in {
                        "place_order",
                        "order_size",
                        "stop_loss_override",
                        "disable_risk",
                        "submit_order",
                        "trading_command",
                    }
                    or contains(item)
                    for key, item in value.items()
                )
            return isinstance(value, list) and any(contains(item) for item in value)

        if self.context is not None and contains(self.context.model_dump(mode="json")):
            raise ValueError("Trading commands are forbidden in analysis context.")
        return self


class AnalysisResult(BaseModel):
    """Strict observation-only output: additional fields and trading permission are invalid."""

    model_config = ConfigDict(extra="forbid", frozen=True)
    schema_version: Literal["1"] = "1"
    status: AnalysisStatus
    as_of: UtcDatetime
    valid_until: UtcDatetime
    summary: str = Field(min_length=1, max_length=4000)
    evidence_ids: list[int] = Field(default_factory=list, max_length=200)
    limitations: list[str] = Field(default_factory=list, max_length=20)
    execution_allowed: Literal[False] = False


class AnalysisRun(BaseModel):
    """Reproducible input/output journal entry; measured costs may be unavailable."""

    model_config = ConfigDict(extra="forbid", from_attributes=True)
    analysis_run_id: str
    snapshot_id: int
    environment: TradingEnvironment
    symbol: Literal["BTCUSDT", "ETHUSDT"]
    mode: Literal["mock"] = "mock"
    provider: Literal["mock"] = "mock"
    model_id: None = None
    prompt_version: None = None
    analysis_version: Literal["mock-1"] = "mock-1"
    input_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    input: AnalysisInput
    result: AnalysisResult
    generated_at: UtcDatetime
    latency_ms: int | None = Field(default=None, ge=0)
    prompt_tokens: int | None = Field(default=None, ge=0)
    completion_tokens: int | None = Field(default=None, ge=0)
    cost_usd: WireDecimal | None = Field(default=None, ge=Decimal(0))
    error_code: str | None = None
    correlation_id: str | None = None
    execution_allowed: Literal[False] = False


class AnalysisPolicy(BaseModel):
    model_config = ConfigDict(frozen=True)
    max_input_bytes: int = Field(ge=1024, le=1048576)
    max_result_chars: int = Field(ge=100, le=16000)
    mock_timeout_seconds: float = Field(gt=0, le=60, allow_inf_nan=False)
