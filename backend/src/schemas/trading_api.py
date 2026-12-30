"""DTO торгового API: Decimal остаётся строкой, mode и свежесть явные."""

from datetime import datetime
from decimal import Decimal
from typing import Literal

from pydantic import BaseModel, Field, SecretStr

from src.domain.common import WireDecimal
from src.domain.trading.enums import InternalOrderStatus
from src.domain.trading.models import (
    AssetBalance,
    ExchangeOrder,
    Fill,
    SpotOrderRequest,
    TradeCycle,
)
from src.schemas.common import MarketDataEnvelope


class LoginRequest(BaseModel):
    username: str = Field(
        min_length=1, max_length=200, description="Administrator username.", examples=["admin"]
    )
    password: SecretStr = Field(
        min_length=1,
        max_length=1024,
        description="Administrator password; never logged.",
        examples=["********"],
    )


class SessionResponse(BaseModel):
    username: str = Field(description="Authenticated administrator.", examples=["admin"])
    csrf_token: str = Field(
        description="Send in X-CSRF-Token on mutation requests.", examples=["opaque-csrf-token"]
    )
    expires_at: datetime = Field(
        description="Absolute session expiry, UTC.", examples=["2026-11-06T20:00:00Z"]
    )


class OrderReceipt(MarketDataEnvelope):
    intent_id: str = Field(description="Durable local intent id.", examples=["intent-uuid"])
    order_link_id: str = Field(
        description="Exchange idempotency identifier.", examples=["ol0123456789"]
    )
    status: InternalOrderStatus | Literal["PENDING_RECONCILIATION"] = Field(
        description="PENDING on creation; replay returns recorded status.",
        examples=["PENDING_SUBMISSION"],
    )


class OrderItem(BaseModel):
    intent_id: str = Field(description="Local intent id.", examples=["intent-uuid"])
    order_link_id: str = Field(description="Exchange client id.", examples=["ol0123456789"])
    status: InternalOrderStatus | Literal["PENDING_RECONCILIATION"] = Field(
        description="Confirmed platform lifecycle status.", examples=["ACKNOWLEDGED"]
    )
    request: SpotOrderRequest = Field(description="Accepted platform order parameters.")
    order: ExchangeOrder | None = Field(
        default=None,
        description="Raw exchange snapshot; use item.status as the reconciled UI state.",
    )
    confirmed_filled_qty: WireDecimal = Field(
        default=Decimal(0),
        description="Quantity backed by durable execution rows.",
        examples=["0.001"],
    )
    executions_complete: bool = Field(
        description="Journal executions cover the observed filled quantity.",
        examples=[False],
    )
    created_at: datetime = Field(
        description="Intent creation UTC.", examples=["2026-11-06T12:00:00Z"]
    )


class OrdersResponse(MarketDataEnvelope):
    items: list[OrderItem] = Field(description="Page of current-environment intents.")
    limit: int = Field(description="Requested page size.", examples=[50])
    offset: int = Field(description="Requested page offset.", examples=[0])


class OrderResponse(MarketDataEnvelope):
    item: OrderItem = Field(description="Intent and latest confirmed exchange status.")
    fills: list[Fill] = Field(description="Confirmed executions, deduplicated by execId.")
    trade_cycle: TradeCycle | None = Field(default=None, description="Related logical trade cycle.")


class ExecutionsResponse(MarketDataEnvelope):
    items: list[Fill] = Field(description="Confirmed execution page.")


class TradeCyclesResponse(MarketDataEnvelope):
    items: list[TradeCycle] = Field(description="Logical trade cycles with costs and PnL.")


class BalancesResponse(MarketDataEnvelope):
    items: list[AssetBalance] = Field(description="Cached balances, never API credentials.")
    last_sync: datetime | None = Field(
        default=None, description="Last successful balance sync UTC."
    )


class CancelResponse(MarketDataEnvelope):
    intent_id: str = Field(
        description="Local intent receiving cancellation.", examples=["intent-uuid"]
    )
    status: str = Field(
        description="CANCELED locally or CANCEL_REQUESTED pending confirmation.",
        examples=["CANCEL_REQUESTED"],
    )
