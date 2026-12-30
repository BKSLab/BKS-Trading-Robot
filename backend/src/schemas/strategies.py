"""Read-only strategy catalog, journal and monitoring contracts."""

from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, JsonValue, StringConstraints

from src.domain.common import UtcDatetime, WireDecimal
from src.domain.strategies.contracts import StrategyEvaluation, TradingStrategyId

type MatrixStrategyId = TradingStrategyId
type MatrixStatus = Literal["ENABLED", "OBSERVING", "CANDIDATE", "READY", "BLOCKED", "OFF"]
type MetricsWindow = Literal["1h", "24h", "7d"]
type MarketSymbol = Annotated[str, StringConstraints(pattern=r"^[A-Z0-9]{2,20}$")]


class StrategyDefinition(BaseModel):
    strategy_id: MatrixStrategyId
    version: str
    mode: Literal["shadow", "shadow_only", "legacy", "demo"]
    enabled: bool
    parameters: dict[str, JsonValue] = Field(default_factory=dict)
    symbols: tuple[MarketSymbol, ...] | None = None
    shadow_enabled: bool = False


class StrategyCatalog(BaseModel):
    symbols: tuple[MarketSymbol, ...]
    strategies: tuple[StrategyDefinition, ...]
    config_hash: str | None = None
    shadow_all_pairs: bool = False


class EvaluationDiagnostics(BaseModel):
    """Optional measured stages; null means that the stage was not evaluated."""

    setup_found: bool | None = None
    candle_confirmed: bool | None = None
    microstructure_confirmed: bool | None = None
    cost_gate_passed: bool | None = None
    selected_by_llm: bool | None = None
    risk_allowed: bool | None = None
    order_sent: bool | None = None
    filled: bool | None = None
    stage_reason_codes: dict[str, str] = Field(default_factory=dict)


class EvaluationReplay(BaseModel):
    """Reference to a local capture, using only the archive's basename."""

    replayable: bool
    archive: Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9_][A-Za-z0-9_.-]*$")] | None = (
        None
    )
    sha256: Annotated[str, StringConstraints(pattern=r"^[a-f0-9]{64}$")] | None = None
    reason: str | None = None


class EvaluationDelivery(BaseModel):
    evaluation_finished_at: UtcDatetime | None = None
    journal_committed_at: UtcDatetime | None = None
    published_at: UtcDatetime | None = None
    notified_at: UtcDatetime | None = None
    wake_at: UtcDatetime | None = None
    read_at: UtcDatetime | None = None
    invalidated_at: UtcDatetime | None = None
    terminal_reason: str | None = None
    commit_to_publish_ms: float | None = Field(default=None, ge=0, allow_inf_nan=False)
    commit_to_read_ms: float | None = Field(default=None, ge=0, allow_inf_nan=False)
    publish_to_read_ms: float | None = Field(default=None, ge=0, allow_inf_nan=False)
    publish_to_wake_ms: float | None = Field(default=None, ge=0, allow_inf_nan=False)
    notify_to_wake_ms: float | None = Field(default=None, ge=0, allow_inf_nan=False)
    wake_to_read_ms: float | None = Field(default=None, ge=0, allow_inf_nan=False)
    publish_remaining_ms: float | None = Field(default=None, allow_inf_nan=False)
    read_remaining_ms: float | None = Field(default=None, allow_inf_nan=False)
    invalidation_remaining_ms: float | None = Field(default=None, allow_inf_nan=False)


class EvaluationProvenance(BaseModel):
    """Allowlist of journal provenance fields safe to expose to operators."""

    delivery: EvaluationDelivery | None = None
    book_exchange_at: UtcDatetime | None = None
    book_received_at: UtcDatetime | None = None

    data_asof: UtcDatetime | None = None
    selector_id: str | None = None
    selection_data_asof: UtcDatetime | None = None
    selection_activated_at: UtcDatetime | None = None
    selection_valid_until: UtcDatetime | None = None
    news_context_id: str | None = None
    selected: bool | None = None
    signal_id: str | None = None
    signal_group: str | None = None
    trade_id: str | None = None
    execution_result: str | None = None
    risk_check: str | None = None
    replay: EvaluationReplay | None = None
    feature_latency_ms: float | None = Field(default=None, ge=0, allow_inf_nan=False)
    signal_latency_ms: float | None = Field(default=None, ge=0, allow_inf_nan=False)
    stale_data_seconds: float | None = Field(default=None, ge=0, allow_inf_nan=False)
    fee_bps: WireDecimal | None = None
    slippage_bps: WireDecimal | None = None
    net_pnl: WireDecimal | None = None
    holding_seconds: float | None = Field(default=None, ge=0, allow_inf_nan=False)
    entry_filled_at: UtcDatetime | None = None
    closed_at: UtcDatetime | None = None
    diagnostics: EvaluationDiagnostics = Field(default_factory=EvaluationDiagnostics)


class StrategyJournalItem(StrategyEvaluation):
    model_config = ConfigDict(from_attributes=True)

    id: int
    event_key: str
    config_hash: str
    data_source: str
    shadow_all_pairs: bool
    provenance: EvaluationProvenance


class StrategyMatrixCell(BaseModel):
    symbol: MarketSymbol
    strategy_id: MatrixStrategyId
    status: MatrixStatus | None
    reason_codes: tuple[str, ...] = ()
    evaluated_at: UtcDatetime | None = None
    expires_at: UtcDatetime | None = None
    shadow: bool = False
    shadow_all_pairs: bool = False


class StrategyMatrixResponse(StrategyCatalog):
    cells: list[StrategyMatrixCell]
    received_at: UtcDatetime
    is_stale: bool = False


class StrategyHistoryResponse(BaseModel):
    items: list[StrategyJournalItem]
    next_before_id: int | None = None
    received_at: UtcDatetime
    is_stale: bool = False


class StrategyStageCounts(BaseModel):
    observed: int = 0
    passed: int = 0
    main_reason: str | None = None


class StrategyMetricsRow(BaseModel):
    strategy_id: MatrixStrategyId
    symbol: str
    evaluation_count: int
    sample_evaluation_count: int = Field(
        description="Rows used for sampled latency and trade statistics."
    )
    candidate_count: int
    ready_count: int
    blocked_by_reason: dict[str, int]
    signal_count: int
    signals_per_hour: float | None = None
    trades_count: int
    fill_rate: float | None = None
    fee_bps: WireDecimal | None = None
    slippage_bps: WireDecimal | None = None
    net_pnl: WireDecimal | None = None
    expectancy_net: WireDecimal | None = None
    profit_factor: WireDecimal | None = None
    win_rate: float | None = None
    avg_win: WireDecimal | None = None
    avg_loss: WireDecimal | None = None
    max_drawdown: WireDecimal | None = None
    median_holding_time: float | None = None
    time_in_market: float | None = None
    p95_feature_latency: float | None = None
    p95_signal_latency: float | None = None
    p95_delivery_latency: float | None = None
    stale_data_seconds: float | None = None
    selector_coverage: float | None = None
    stages: dict[str, StrategyStageCounts]


class StrategyMetricsResponse(BaseModel):
    window: MetricsWindow
    since: UtcDatetime
    through: UtcDatetime
    sample_since: UtcDatetime = Field(
        description="Earliest sampled evaluation, or window start for an uncapped sample."
    )
    sample_truncated: bool
    rows: list[StrategyMetricsRow]
    received_at: UtcDatetime
    is_stale: bool = False
