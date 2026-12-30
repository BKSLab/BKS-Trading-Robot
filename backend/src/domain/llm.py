"""Strict LLM audit contracts; a model response never authorizes execution."""

from dataclasses import dataclass
from decimal import Decimal
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, StrictInt, model_validator

from src.domain.common import UtcDatetime, WireDecimal

PromptKey = Literal[
    "news_extract", "news_match", "news_summary", "situation", "decision", "explanation"
]
LlmEnvironment = Literal["paper", "demo", "live"]
LlmSymbol = Literal["BTCUSDT", "ETHUSDT"]
LlmAction = Literal["buy", "sell", "hold", "no_trade"]
EvidenceId = Annotated[StrictInt, Field(gt=0)]
PositiveAmount = Annotated[WireDecimal, Field(gt=Decimal(0), allow_inf_nan=False)]


class LlmModel(BaseModel):
    """Reject unknown response fields and non-finite monetary values."""

    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)


class LlmInput(LlmModel):
    """Journaled facts and restrictions, all treated as untrusted model input."""

    schema_version: Literal["1"] = "1"
    snapshot_id: int = Field(gt=0, strict=True)
    symbol: LlmSymbol
    environment: LlmEnvironment
    as_of: UtcDatetime
    valid_until: UtcDatetime
    market_source: Literal["preview_synthetic", "bybit_public", "unavailable"]
    context: dict[str, Any] = Field(max_length=200)
    market: dict[str, Any] = Field(max_length=200)
    portfolio: dict[str, Any] = Field(max_length=200)
    limits: dict[str, Any] = Field(max_length=200)
    limitations: list[str] = Field(default_factory=list, max_length=50)
    evidence_ids: list[EvidenceId] = Field(default_factory=list, max_length=200)

    @model_validator(mode="after")
    def validate_evidence(self) -> "LlmInput":
        if len(set(self.evidence_ids)) != len(self.evidence_ids):
            raise ValueError("evidence_ids must be unique")
        return self


class TradeProposal(LlmModel):
    """Spot proposal in input symbol units; leverage is not an accepted field."""

    quote_notional: PositiveAmount
    base_quantity: PositiveAmount | None
    entry_price: PositiveAmount
    stop_loss: PositiveAmount
    take_profit: PositiveAmount


class LlmDecision(LlmModel):
    action: LlmAction
    confidence: float = Field(ge=0, le=1, strict=True)
    reason: str = Field(min_length=1, max_length=2000, strict=True)
    evidence_ids: list[EvidenceId] = Field(max_length=200)
    valid_until: UtcDatetime
    proposed_trade: TradeProposal | None

    @model_validator(mode="after")
    def validate_proposal(self) -> "LlmDecision":
        if self.action in {"buy", "sell"} and self.proposed_trade is None:
            raise ValueError("buy/sell requires proposed_trade")
        if self.action in {"hold", "no_trade"} and self.proposed_trade is not None:
            raise ValueError("hold/no_trade requires a null proposed_trade")
        return self


class LlmValidationCheck(LlmModel):
    code: str = Field(min_length=1, max_length=100)
    label: str = Field(min_length=1, max_length=300)
    passed: bool = Field(strict=True)


class LlmValidation(LlmModel):
    accepted_action: LlmAction
    reason_codes: list[str] = Field(max_length=50)
    checks: list[LlmValidationCheck] = Field(max_length=100)
    execution_allowed: Literal[False] = False


class LlmPromptMetadata(LlmModel):
    prompt_key: PromptKey
    title: str
    model_id: str
    prompt_version: str


class LlmStage(LlmPromptMetadata):
    status: Literal["pending", "running", "completed", "cached", "failed", "skipped"]
    started_at: UtcDatetime | None = None
    finished_at: UtcDatetime | None = None
    latency_ms: int | None = Field(default=None, ge=0)
    input_payload: dict[str, Any] | None = None
    output_payload: dict[str, Any] | None = None
    error_code: str | None = Field(default=None, max_length=100)
    tokens_input: int | None = Field(default=None, ge=0)
    tokens_output: int | None = Field(default=None, ge=0)
    cost_usd: WireDecimal | None = Field(default=None, ge=Decimal(0))
    cost_amount: WireDecimal | None = Field(default=None, ge=Decimal(0))
    cost_currency: str | None = Field(default=None, pattern=r"^[A-Z]{3}$")
    reserved_amount: WireDecimal | None = Field(default=None, ge=Decimal(0))
    reserved_currency: str | None = Field(default=None, pattern=r"^[A-Z]{3}$")
    cost_estimated: bool = False
    attempts: int = Field(default=0, ge=0)


class LlmRun(LlmModel):
    run_id: str = Field(min_length=1, max_length=64)
    environment: LlmEnvironment
    snapshot_id: int = Field(gt=0, strict=True)
    symbol: LlmSymbol
    status: Literal["queued", "running", "completed", "failed"]
    requested_at: UtcDatetime
    started_at: UtcDatetime | None = None
    finished_at: UtcDatetime | None = None
    as_of: UtcDatetime
    valid_until: UtcDatetime
    input_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    configuration_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    input_payload: LlmInput
    stages: list[LlmStage] = Field(default_factory=list, max_length=6)
    decision: LlmDecision | None = None
    validation: LlmValidation | None = None
    error_code: str | None = Field(default=None, max_length=100)
    execution_allowed: Literal[False] = False


@dataclass(frozen=True)
class LlmAttemptReservation:
    """Conservative reservation made before one transport attempt."""

    prompt_key: PromptKey
    model_id: str
    attempt: int
    reservation_amount: Decimal
    currency: str


@dataclass(frozen=True)
class PromptCallResult:
    """Safe structured output and telemetry with no provider headers or bodies."""

    output_payload: dict[str, Any]
    latency_ms: int
    tokens_input: int | None
    tokens_output: int | None
    cost_usd: Decimal | None
    attempts: int
    cost_estimated: bool = False
    cost_amount: Decimal | None = None
    cost_currency: str | None = None
