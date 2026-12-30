"""Private mock-only analysis and no-trade decision HTTP contracts."""

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from src.domain.analysis import AnalysisRun
from src.domain.common import TradingEnvironment, UtcDatetime
from src.domain.decisions import Decision, Signal


class MockAnalysisRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    snapshot_id: int = Field(ge=1, description="Exact durable context snapshot to analyze.")
    symbol: Literal["BTCUSDT", "ETHUSDT"] = Field(description="Symbol covered by the snapshot.")


class MockAnalysisResponse(BaseModel):
    mode: Literal["mock"] = Field(
        default="mock", description="Local deterministic mock; no LLM provider."
    )
    execution_allowed: Literal[False] = Field(
        default=False, description="This operation can never trade."
    )
    analysis: AnalysisRun = Field(
        description="Journaled bounded input, versions and observation/error."
    )
    signal: Signal = Field(description="Context observation, never a directional trading signal.")
    decision: Decision = Field(
        description="Mandatory no_trade decision and explicit downstream trace."
    )
    is_replay: bool = Field(description="Same input/version returned an existing immutable run.")
    is_stale: bool = Field(
        description="The recorded result is expired or lacks valid current data."
    )
    received_at: UtcDatetime = Field(description="Server UTC response time.")


class AnalysisResponse(BaseModel):
    analysis: AnalysisRun = Field(description="Exact immutable journal entry.")
    is_stale: bool = Field(description="Recorded result is expired or unavailable.")
    received_at: UtcDatetime = Field(description="Server UTC response time.")


class AnalysisRunsResponse(BaseModel):
    items: list[AnalysisRun] = Field(description="Current environment's mock analysis journal.")
    limit: int = Field(description="Bounded page size.")
    offset: int = Field(description="Page offset.")
    environment: TradingEnvironment = Field(description="Execution environment of the journal.")
    received_at: UtcDatetime = Field(description="Server UTC response time.")


class DecisionsResponse(BaseModel):
    items: list[Decision] = Field(
        description="Stored no_trade decisions in the current environment."
    )
    limit: int = Field(description="Bounded page size.")
    offset: int = Field(description="Page offset.")
    environment: TradingEnvironment = Field(description="Execution environment of the journal.")
    received_at: UtcDatetime = Field(description="Server UTC response time.")


class DecisionResponse(BaseModel):
    decision: Decision = Field(description="Exact no_trade decision.")
    signal: Signal = Field(description="Input observation and analysis/snapshot provenance.")
    received_at: UtcDatetime = Field(description="Server UTC response time.")
