"""Operator status, independent confirmations and command receipts."""

from typing import Any, Literal

from pydantic import BaseModel, Field

from src.domain.common import UtcDatetime, WireDecimal
from src.domain.portfolio import TradingControlState
from src.schemas.common import MarketDataEnvelope


class ConfirmedCommand(BaseModel):
    confirmed: Literal[True] = Field(description="Explicit confirmation for this command.")


class SystemComponent(BaseModel):
    component: str
    status: Literal["healthy", "degraded", "unavailable", "not_configured"]
    last_message_at: UtcDatetime | None = None
    detail: str | None = None


class TradingCapabilities(BaseModel):
    entries_paused: bool
    manual_orders_enabled: bool
    runtime_ready: bool
    can_resume: bool
    can_cancel_entries: bool
    can_close_positions: bool = False
    reason: str | None = None


class TradingLimitsResponse(BaseModel):
    max_order_notional: WireDecimal
    max_open_positions: int
    max_daily_loss: WireDecimal
    verified_eth_demo_entry_max_order_notional: WireDecimal | None = None


class SystemStatusResponse(MarketDataEnvelope):
    components: list[SystemComponent]
    trading: TradingCapabilities
    limits: TradingLimitsResponse


class TradingControlResponse(MarketDataEnvelope, TradingControlState):
    pass


class CommandItem(BaseModel):
    intent_id: str
    status: str


class CommandError(BaseModel):
    intent_id: str
    reason: str


class BulkCommandResponse(MarketDataEnvelope):
    items: list[CommandItem]
    errors: list[CommandError]


class AuditResponse(MarketDataEnvelope):
    items: list[dict[str, Any]]


class MetricsResponse(MarketDataEnvelope):
    metrics: dict[str, float | None]
    unavailable: list[str]
    scope: str = "backend_process_and_durable_journal"
