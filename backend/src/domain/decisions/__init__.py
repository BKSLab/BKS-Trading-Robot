"""Decision audit contracts; the unapproved strategy can only refuse a trade."""

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from src.domain.analysis import AnalysisStatus
from src.domain.common import TradingEnvironment, UtcDatetime, WireDecimal


class Signal(BaseModel):
    """Context observation linked to a journaled mock analysis, not a buy/sell signal."""

    model_config = ConfigDict(extra="forbid", from_attributes=True)
    signal_id: str
    environment: TradingEnvironment
    symbol: Literal["BTCUSDT", "ETHUSDT"]
    snapshot_id: int
    analysis_run_id: str
    input_hash: str
    observed_at: UtcDatetime
    kind: Literal["context_observation"] = "context_observation"
    analysis_status: AnalysisStatus
    execution_allowed: Literal[False] = False


class DecisionTrace(BaseModel):
    """Explicit downstream links; no-trade decisions have no fabricated fills or PnL."""

    model_config = ConfigDict(extra="forbid")
    risk_check_id: int | None = None
    order_intent_id: str | None = None
    order_link_id: str | None = None
    exchange_order_id: str | None = None
    fill_exec_ids: list[str] = Field(default_factory=list)
    trade_cycle_id: str | None = None
    realized_pnl: WireDecimal | None = None


class Decision(BaseModel):
    """Stored strategy refusal; action/permission cannot be changed by an analysis response."""

    model_config = ConfigDict(extra="forbid", from_attributes=True)
    decision_id: str
    signal_id: str
    snapshot_id: int
    analysis_run_id: str
    environment: TradingEnvironment
    symbol: Literal["BTCUSDT", "ETHUSDT"]
    created_at: UtcDatetime
    action: Literal["no_trade"] = "no_trade"
    outcome: Literal["not_executed"] = "not_executed"
    engine_mode: Literal["stub"] = "stub"
    strategy_version: Literal["no-trade-stub-v1"] = "no-trade-stub-v1"
    execution_allowed: Literal[False] = False
    reason_codes: list[str] = Field(min_length=1, max_length=20)
    input_hash: str
    trace: DecisionTrace = Field(default_factory=DecisionTrace)
    correlation_id: str | None = None
