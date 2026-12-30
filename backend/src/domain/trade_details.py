"""Complete per-cycle execution facts, independent of journal pagination."""

from pydantic import BaseModel, Field

from src.domain.common import WireDecimal
from src.domain.trading.models import ExchangeOrder, Fill, OrderIntent, ProtectionStatus, TradeCycle


class AssetFee(BaseModel):
    asset: str
    total: WireDecimal


class TradeDetail(BaseModel):
    cycle: TradeCycle
    entry_fills: list[Fill]
    exit_fills: list[Fill]
    orders: list[OrderIntent]
    exchange_orders: list[ExchangeOrder] = Field(default_factory=list)
    protection: list[ProtectionStatus]
    fills_complete: bool
    entry_qty: WireDecimal | None
    exit_qty: WireDecimal | None
    entry_avg_price: WireDecimal | None
    exit_avg_price: WireDecimal | None
    fees: list[AssetFee]
    decision_id: str | None = None
