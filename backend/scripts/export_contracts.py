"""Export JSON Schemas of all domain models and the event envelope.

Generates machine-readable contracts for the frontend into `docs/contracts/`.
Regenerate after changing domain models:

    cd backend
    python scripts/export_contracts.py

Generated files are committed as the contract artifact (frontend relies on
them); the script fails if the output directory is missing or unwritable.
"""

import json
import sys
from pathlib import Path
from typing import Any

BACKEND_ROOT = Path(__file__).resolve().parents[1]
REPO_ROOT = BACKEND_ROOT.parent
OUTPUT_DIR = REPO_ROOT / "docs" / "contracts"

sys.path.insert(0, str(BACKEND_ROOT))

from src.domain.events import CHANNELS, EVENT_SCHEMA_VERSION, PlatformEvent  # noqa: E402
from src.domain.market.models import (  # noqa: E402
    BookLevel,
    Candle,
    ConnectionStatus,
    Instrument,
    OrderBook,
    PublicTrade,
    Ticker,
)
from src.domain.trading.models import (  # noqa: E402
    AssetBalance,
    ExchangeOrder,
    FeeRate,
    Fill,
    OrderIntent,
    ProtectionStatus,
    SpotOrderRequest,
    SubmissionAck,
    TradeCycle,
)

# Concrete envelope instantiation: payload is a real model so the exported
# envelope schema carries a meaningful payload $ref instead of a generic.
from src.domain.trading.models import ExchangeOrder as _EnvelopePayload  # noqa: E402
from src.schemas.account_observation import AccountObservationResponse  # noqa: E402
from src.schemas.analysis_api import (  # noqa: E402
    AnalysisResponse,
    AnalysisRunsResponse,
    DecisionResponse,
    DecisionsResponse,
    MockAnalysisRequest,
    MockAnalysisResponse,
)
from src.schemas.autopilot import AutopilotStatusResponse  # noqa: E402
from src.schemas.context_api import (  # noqa: E402
    ContextHealthResponse,
    EventsResponse,
    SnapshotResponse,
    SnapshotsResponse,
    SourcesResponse,
    TrendsResponse,
)
from src.schemas.llm_api import (  # noqa: E402
    LlmConfigResponse,
    LlmCreateRequest,
    LlmCreateResponse,
    LlmRunResponse,
    LlmRunsResponse,
)
from src.schemas.manual_exit import (  # noqa: E402
    ClosePositionsCommand,
    ClosePositionsResponse,
)
from src.schemas.portfolio import PortfolioSummaryResponse, TradeDetailResponse  # noqa: E402
from src.schemas.system import (  # noqa: E402
    AuditResponse,
    BulkCommandResponse,
    ConfirmedCommand,
    MetricsResponse,
    SystemStatusResponse,
    TradingControlResponse,
)
from src.schemas.trading_api import (  # noqa: E402
    BalancesResponse,
    CancelResponse,
    ExecutionsResponse,
    LoginRequest,
    OrderReceipt,
    OrderResponse,
    OrdersResponse,
    SessionResponse,
    TradeCyclesResponse,
)

EnvelopeExample = PlatformEvent[_EnvelopePayload]

MODELS: dict[str, Any] = {
    "instrument": Instrument,
    "ticker": Ticker,
    "candle": Candle,
    "public_trade": PublicTrade,
    "book_level": BookLevel,
    "order_book": OrderBook,
    "connection_status": ConnectionStatus,
    "spot_order_request": SpotOrderRequest,
    "submission_ack": SubmissionAck,
    "order_intent": OrderIntent,
    "exchange_order": ExchangeOrder,
    "fill": Fill,
    "trade_cycle": TradeCycle,
    "asset_balance": AssetBalance,
    "fee_rate": FeeRate,
    "protection_status": ProtectionStatus,
    "platform_event": EnvelopeExample,
    "api_login_request": LoginRequest,
    "api_session_response": SessionResponse,
    "api_order_receipt": OrderReceipt,
    "api_orders_response": OrdersResponse,
    "api_order_response": OrderResponse,
    "api_executions_response": ExecutionsResponse,
    "api_trade_cycles_response": TradeCyclesResponse,
    "api_balances_response": BalancesResponse,
    "api_account_observation": AccountObservationResponse,
    "api_cancel_response": CancelResponse,
    "api_portfolio_summary": PortfolioSummaryResponse,
    "api_trade_detail": TradeDetailResponse,
    "api_mock_analysis_request": MockAnalysisRequest,
    "api_mock_analysis_response": MockAnalysisResponse,
    "api_analysis_run": AnalysisResponse,
    "api_analysis_runs": AnalysisRunsResponse,
    "api_decision": DecisionResponse,
    "api_decisions": DecisionsResponse,
    "api_llm_create_request": LlmCreateRequest,
    "api_llm_create_response": LlmCreateResponse,
    "api_llm_run": LlmRunResponse,
    "api_llm_runs": LlmRunsResponse,
    "api_llm_config": LlmConfigResponse,
    "api_autopilot_status": AutopilotStatusResponse,
    "api_system_status": SystemStatusResponse,
    "api_trading_control": TradingControlResponse,
    "api_confirmed_command": ConfirmedCommand,
    "api_close_positions_command": ClosePositionsCommand,
    "api_close_positions_response": ClosePositionsResponse,
    "api_bulk_command": BulkCommandResponse,
    "api_audit": AuditResponse,
    "api_metrics": MetricsResponse,
    "api_context_events": EventsResponse,
    "api_context_health": ContextHealthResponse,
    "api_context_snapshot": SnapshotResponse,
    "api_context_snapshots": SnapshotsResponse,
    "api_context_sources": SourcesResponse,
    "api_context_trends": TrendsResponse,
}


def main() -> None:
    """Write one <name>.schema.json per model plus the channel registry."""
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    for name, model in MODELS.items():
        # Serialization-mode schema: this is the wire contract consumers
        # (frontend) validate against — Decimal as string, datetime as ISO.
        schema = model.model_json_schema(mode="serialization")
        target = OUTPUT_DIR / f"{name}.schema.json"
        target.write_text(json.dumps(schema, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    registry = {
        "schema_version": EVENT_SCHEMA_VERSION,
        "schema_version_policy": (
            "Integer major as a string. Breaking change (field removal/rename, "
            "type or semantics change) bumps the major; adding an optional "
            "field is backward compatible and does not. See "
            "src/domain/events.py docstring."
        ),
        "channels": list(CHANNELS),
    }
    (OUTPUT_DIR / "channels.json").write_text(
        json.dumps(registry, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    print(f"Exported {len(MODELS)} model schemas + channels.json to {OUTPUT_DIR}")


if __name__ == "__main__":
    main()
