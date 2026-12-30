"""ORM persistence models (imported here so Base.metadata sees them all)."""

from src.db.models.analysis import AnalysisRunRecord
from src.db.models.autopilot import AutopilotControlRecord, AutopilotIterationRecord
from src.db.models.candles import CandleRecord
from src.db.models.context import (
    ContextEventEvidenceRecord,
    ContextEventRecord,
    ContextEventRevisionRecord,
    ContextJobRecord,
    ContextMetricSampleRecord,
    ContextRawItemRecord,
    ContextSnapshotRecord,
    ContextSourceRecord,
    ContextUpdateRecord,
)
from src.db.models.context_observation import ContextObservationRecord
from src.db.models.decisions import DecisionRecord, SignalRecord
from src.db.models.llm import (
    LlmRequestKeyRecord,
    LlmReservationRecord,
    LlmRunRecord,
    LlmStageCacheRecord,
)
from src.db.models.manual_exit import ManualExitAllocationRecord, ManualExitCommandRecord
from src.db.models.operations import PortfolioEquityRecord, TradingControlRecord
from src.db.models.orderbook_metrics import OrderBookMetricsRecord
from src.db.models.paper import PaperStateRecord
from src.db.models.runtime import AdminSessionRecord, SubmissionOutboxRecord
from src.db.models.strategy_evaluations import (
    StrategyEvaluationRecord,
    StrategySelectorAttemptRecord,
)
from src.db.models.trading import (
    ExchangeOrderRecord,
    FillRecord,
    OrderIntentRecord,
    PrivateStreamEventRecord,
    ProtectionRecord,
    RiskEventRecord,
    TradeCycleRecord,
    TradingAuditRecord,
)

__all__ = [
    "AdminSessionRecord",
    "AnalysisRunRecord",
    "AutopilotControlRecord",
    "AutopilotIterationRecord",
    "CandleRecord",
    "ContextEventEvidenceRecord",
    "ContextEventRecord",
    "ContextEventRevisionRecord",
    "ContextJobRecord",
    "ContextMetricSampleRecord",
    "ContextObservationRecord",
    "ContextRawItemRecord",
    "ContextSnapshotRecord",
    "ContextSourceRecord",
    "ContextUpdateRecord",
    "DecisionRecord",
    "ExchangeOrderRecord",
    "FillRecord",
    "LlmRequestKeyRecord",
    "LlmReservationRecord",
    "LlmRunRecord",
    "LlmStageCacheRecord",
    "ManualExitAllocationRecord",
    "ManualExitCommandRecord",
    "OrderBookMetricsRecord",
    "OrderIntentRecord",
    "PaperStateRecord",
    "PortfolioEquityRecord",
    "PrivateStreamEventRecord",
    "ProtectionRecord",
    "RiskEventRecord",
    "SignalRecord",
    "StrategyEvaluationRecord",
    "StrategySelectorAttemptRecord",
    "SubmissionOutboxRecord",
    "TradeCycleRecord",
    "TradingAuditRecord",
    "TradingControlRecord",
]
