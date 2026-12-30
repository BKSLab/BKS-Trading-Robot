"""Read-only mainnet account snapshot, isolated from the trading portfolio."""

from typing import Literal

from pydantic import BaseModel, Field

from src.domain.common import UtcDatetime
from src.domain.trading.models import AssetBalance, ExchangeOrder, FeeRate, Fill


class ObservedAccountInfo(BaseModel):
    unified_margin_status: int | None = None
    margin_mode: str | None = None
    spot_hedging_status: str | None = None


class ObservationPrivateStream(BaseModel):
    state: Literal["disconnected", "connected", "degraded"] = "disconnected"
    last_message_at: UtcDatetime | None = None
    last_event_at: UtcDatetime | None = None
    last_resync_at: UtcDatetime | None = None
    reconnects: int = 0


class AccountObservationResponse(BaseModel):
    enabled: bool = False
    environment: Literal["live"] = "live"
    execution_allowed: Literal[False] = False
    status: Literal["disabled", "starting", "healthy", "degraded", "unavailable"] = "disabled"
    is_stale: bool = True
    last_sync: UtcDatetime | None = None
    error_code: str | None = None
    account_info: ObservedAccountInfo | None = None
    balances: list[AssetBalance] = Field(
        default_factory=list,
        max_length=500,
        description=(
            "Unified wallet balances. free = walletBalance - spotBorrow - locked; "
            "this is owned cash excluding spot locks, not margin buying power."
        ),
    )
    fee_rates: list[FeeRate] = Field(default_factory=list, max_length=100)
    open_orders: list[ExchangeOrder] = Field(default_factory=list, max_length=500)
    recent_orders: list[ExchangeOrder] = Field(default_factory=list, max_length=500)
    executions: list[Fill] = Field(default_factory=list, max_length=500)
    history_complete: bool = Field(
        default=False,
        description=(
            "All pages of history currently exposed by Bybit for tracked symbols were read. "
            "Bybit retains cancelled/rejected/deactivated orders for 24 hours only."
        ),
    )
    executions_complete: bool = Field(
        default=False,
        description="All execution pages for tracked symbols in the window were read.",
    )
    history_window_days: Literal[7] = 7
    history_start: UtcDatetime | None = None
    history_end: UtcDatetime | None = None
    private_stream: ObservationPrivateStream = Field(default_factory=ObservationPrivateStream)
