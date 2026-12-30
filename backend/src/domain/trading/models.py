"""Trading domain models: order intents, exchange orders, fills, cycles.

The three entities stay strictly separate: `OrderIntent` (намерение платформы,
записывается до сетевого вызова), `ExchangeOrder` (биржевая заявка) и `Fill`
(фактическое исполнение). `TradeCycle` логически объединяет вход, выходы и
затраты. Все денежные значения — Decimal (сериализуются строками), все
временные метки — UTC-aware (см. `src/domain/common.py`).
"""

from decimal import Decimal
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from src.domain.common import TradingEnvironment, UtcDatetime, WireDecimal
from src.domain.trading.enums import (
    InternalOrderStatus,
    OrderFilter,
    OrderSide,
    OrderType,
    ProtectionState,
    TimeInForce,
    TpSlOrderType,
    TradeCycleStatus,
)


class OrderAdmissionGuard(BaseModel):
    """Immutable original proposal boundaries rechecked before the only create attempt."""

    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)
    source: Literal["autopilot_v1", "scalp_v1"] = "autopilot_v1"
    llm_run_id: str | None = Field(default=None, min_length=1, max_length=64)
    signal_id: str | None = Field(default=None, min_length=1, max_length=64)
    valid_until: UtcDatetime
    flow_window_start: UtcDatetime | None = None
    entry_price: WireDecimal = Field(gt=0)
    stop_loss: WireDecimal = Field(gt=0)
    take_profit: WireDecimal = Field(gt=0)
    max_price_deviation_percent: WireDecimal = Field(gt=0, le=1)
    max_market_age_seconds: float = Field(default=3, gt=0, le=120)
    max_spread_bps: WireDecimal = Field(default=Decimal("3"), ge=0, le=100)
    min_net_target_bps: WireDecimal = Field(default=Decimal("8"), ge=0, le=1000)
    exit_slippage_bps: WireDecimal = Field(default=Decimal("1"), ge=0, le=100)

    @model_validator(mode="after")
    def validate_source_identity(self) -> "OrderAdmissionGuard":
        if self.source == "autopilot_v1":
            valid = (
                self.llm_run_id is not None
                and self.signal_id is None
                and self.flow_window_start is None
            )
        else:
            valid = self.signal_id is not None and self.llm_run_id is None
        if not valid:
            raise ValueError("An admission guard requires exactly its source's durable identity.")
        if self.flow_window_start is not None and self.flow_window_start >= self.valid_until:
            raise ValueError("An admission guard's original flow predates its expiry.")
        return self


class SpotOrderRequest(BaseModel):
    """Validated spot order request accepted by the trading gateway.

    Corresponds to POST /v5/order/create for `category=spot` (ADR-0002):
    attached takeProfit/stopLoss work only for Spot Limit; `marketUnit` is
    deliberately absent (not supported for TP/SL and conditional orders).
    """

    symbol: str = Field(examples=["BTCUSDT"])
    side: OrderSide
    order_type: OrderType
    qty: WireDecimal = Field(description="Order quantity in base currency.", examples=["0.001"])
    price: WireDecimal | None = Field(default=None, description="Limit price; required for Limit.")
    time_in_force: TimeInForce = TimeInForce.GTC
    order_link_id: str | None = Field(
        default=None,
        description="Client-generated idempotency key (platform generates one before sending).",
    )
    order_filter: OrderFilter = OrderFilter.ORDER
    admission_guard: OrderAdmissionGuard | None = None
    trigger_price: WireDecimal | None = Field(
        default=None, gt=0, description="Native standalone Spot stop trigger price."
    )
    take_profit: WireDecimal | None = Field(default=None, description="Take-profit trigger price.")
    stop_loss: WireDecimal | None = Field(default=None, description="Stop-loss trigger price.")
    tp_order_type: TpSlOrderType | None = Field(
        default=None, description="Protection order type for take profit."
    )
    sl_order_type: TpSlOrderType | None = Field(
        default=None, description="Protection order type for stop loss."
    )
    tp_limit_price: WireDecimal | None = Field(
        default=None, description="Limit price of the TP order when tp_order_type=Limit."
    )
    sl_limit_price: WireDecimal | None = Field(
        default=None, description="Limit price of the SL order when sl_order_type=Limit."
    )
    slippage_tolerance: WireDecimal | None = Field(
        default=None,
        ge=Decimal("0.01"),
        le=Decimal("10"),
        decimal_places=2,
        description="Exchange-enforced percentage slippage for plain Market orders.",
    )

    @model_validator(mode="after")
    def validate_order_shape(self) -> "SpotOrderRequest":
        """Enforce the Bybit spot rules the platform relies on (ADR-0002)."""
        if self.order_type == OrderType.LIMIT and self.price is None:
            raise ValueError("Limit order requires price.")
        if self.order_type == OrderType.MARKET and self.price is not None:
            raise ValueError("Market order must not carry a limit price.")
        has_attached_protection = self.take_profit is not None or self.stop_loss is not None
        if self.admission_guard is not None and (
            self.side != OrderSide.BUY
            or self.order_type != OrderType.LIMIT
            or self.order_filter != OrderFilter.ORDER
            or self.trigger_price is not None
            or self.price != self.admission_guard.entry_price
            or not self.admission_guard.stop_loss
            < self.admission_guard.entry_price
            < self.admission_guard.take_profit
        ):
            raise ValueError("An admission guard requires the original plain Limit Buy proposal.")
        if (
            self.admission_guard is not None
            and self.admission_guard.source == "scalp_v1"
            and self.time_in_force != TimeInForce.IOC
        ):
            raise ValueError("A scalp entry requires an IOC Limit Buy.")
        if self.trigger_price is not None and (
            self.side != OrderSide.SELL
            or self.order_type != OrderType.MARKET
            or self.order_filter not in (OrderFilter.TP_SL, OrderFilter.STOP_ORDER)
            or has_attached_protection
            or self.slippage_tolerance is not None
            or any(
                value is not None
                for value in (
                    self.tp_order_type,
                    self.sl_order_type,
                    self.tp_limit_price,
                    self.sl_limit_price,
                )
            )
        ):
            raise ValueError("Standalone protection requires a native Market Sell stop.")
        if self.slippage_tolerance is not None and (
            self.order_type != OrderType.MARKET
            or self.order_filter != OrderFilter.ORDER
            or has_attached_protection
            or any(
                value is not None
                for value in (
                    self.tp_order_type,
                    self.sl_order_type,
                    self.tp_limit_price,
                    self.sl_limit_price,
                )
            )
        ):
            raise ValueError("Slippage tolerance requires a plain Market order.")
        if has_attached_protection and self.order_filter not in (
            OrderFilter.ORDER,
            OrderFilter.TP_SL,
        ):
            raise ValueError(
                "Attached take_profit/stop_loss require orderFilter Order or tpslOrder."
            )
        for label, tp_type, limit_price in (
            ("take_profit", self.tp_order_type, self.tp_limit_price),
            ("stop_loss", self.sl_order_type, self.sl_limit_price),
        ):
            if tp_type == TpSlOrderType.LIMIT and limit_price is None:
                raise ValueError(f"{tp_type.value} {label} requires its limit price.")
        return self


class SubmissionAck(BaseModel):
    """Result of a submission attempt to the execution gateway."""

    accepted: bool
    environment: TradingEnvironment | None = Field(default=None, description="Trading environment.")
    order_id: str | None = Field(default=None, description="Exchange order id when acknowledged.")
    order_link_id: str | None = None
    reject_reason: str | None = Field(default=None, description="Safe, non-sensitive reason.")


class OrderIntent(BaseModel):
    """Platform order intent: recorded in PostgreSQL BEFORE any network call."""

    intent_id: str = Field(description="Platform-internal id (PK of the intent journal).")
    environment: TradingEnvironment | None = Field(default=None, description="Trading environment.")
    order_link_id: str = Field(
        description="Client idempotency key sent to Bybit; generated before the network call."
    )
    request: SpotOrderRequest
    status: InternalOrderStatus = InternalOrderStatus.PENDING_SUBMISSION
    correlation_id: str | None = Field(default=None, description="Trace id of the operation.")
    created_at: UtcDatetime


class ExchangeOrder(BaseModel):
    """Exchange order state mirrored from Bybit (never optimistic)."""

    environment: TradingEnvironment | None = Field(default=None, description="Trading environment.")
    order_id: str | None = Field(
        default=None, description="Exchange order id; None until the exchange acknowledges."
    )
    order_link_id: str
    symbol: str
    side: OrderSide
    order_type: OrderType
    qty: WireDecimal
    price: WireDecimal | None = None
    filled_qty: WireDecimal = Decimal(0)
    avg_fill_price: WireDecimal | None = None
    status: InternalOrderStatus
    exchange_status: str | None = Field(default=None, description="Original exchange order status.")
    stop_order_type: str | None = Field(default=None, description="Exchange protective order type.")
    trigger_price: WireDecimal | None = Field(
        default=None, description="Conditional trigger price."
    )
    take_profit: WireDecimal | None = Field(default=None, description="Attached take-profit price.")
    stop_loss: WireDecimal | None = Field(default=None, description="Attached stop-loss price.")
    tp_limit_price: WireDecimal | None = Field(default=None, description="Native TP limit price.")
    sl_limit_price: WireDecimal | None = Field(default=None, description="Native SL limit price.")
    order_filter: OrderFilter | None = Field(
        default=None,
        description="Explicit supported order filter; never inferred from stop_order_type.",
    )
    leaves_qty: WireDecimal | None = Field(default=None, description="Remaining order quantity.")
    oco_trigger_by: str | None = Field(default=None, description="Exchange OCO trigger state.")
    created_at: UtcDatetime
    updated_at: UtcDatetime
    exchange_updated_at: UtcDatetime | None = Field(
        default=None,
        description="Exchange order timestamp; absent until an exchange snapshot is observed.",
    )


class Fill(BaseModel):
    """Fact of execution; `exec_id` is the platform-wide deduplication key."""

    exec_id: str
    environment: TradingEnvironment | None = Field(default=None, description="Trading environment.")
    order_id: str | None = None
    order_link_id: str | None = None
    symbol: str
    side: OrderSide
    price: WireDecimal
    qty: WireDecimal
    fee: WireDecimal = Field(description="Fee in fee_asset (spot: execFee).")
    fee_asset: str = Field(examples=["USDT"])
    is_maker: bool | None = Field(default=None, description="Maker side when known.")
    exchange_time: UtcDatetime = Field(description="Exchange execution timestamp (UTC).")
    observed_at: UtcDatetime = Field(description="Platform receive timestamp (UTC).")


class TradeCycle(BaseModel):
    """Logical trade cycle unifying entry, exits and costs."""

    trade_cycle_id: str
    environment: TradingEnvironment | None = Field(default=None, description="Trading environment.")
    symbol: str
    side: OrderSide
    entry_fill_ids: list[str] = Field(default_factory=list)
    exit_fill_ids: list[str] = Field(default_factory=list)
    fees_total: WireDecimal = Decimal(0)
    realized_pnl: WireDecimal | None = Field(
        default=None, description="Realized PnL in quote currency; None until closed."
    )
    status: TradeCycleStatus = TradeCycleStatus.OPEN
    opened_at: UtcDatetime
    closed_at: UtcDatetime | None = None


class AssetBalance(BaseModel):
    """Free/locked balance of one asset (spot wallet)."""

    asset: str = Field(examples=["BTC"])
    environment: TradingEnvironment | None = Field(default=None, description="Trading environment.")
    free: WireDecimal
    locked: WireDecimal

    @property
    def total(self) -> Decimal:
        """free + locked."""
        return self.free + self.locked


class FeeRate(BaseModel):
    """Maker/taker fee rates for one symbol (fractions, 0.001 = 0.1%)."""

    symbol: str
    environment: TradingEnvironment | None = Field(default=None, description="Trading environment.")
    maker_fee_rate: WireDecimal = Field(examples=["0.001"])
    taker_fee_rate: WireDecimal = Field(examples=["0.001"])


class ProtectionStatus(BaseModel):
    """State of protective (TP/SL) orders attached to an entry."""

    entry_id: str
    environment: TradingEnvironment | None = Field(default=None, description="Trading environment.")
    state: ProtectionState
    protection_order_ids: list[str] = Field(
        default_factory=list, description="Bound exit order ids."
    )
    association_verified: bool = Field(default=False, description="Child association has evidence.")
    evidence_reference: str | None = Field(default=None, description="Reference to demo evidence.")
    entry_qty: WireDecimal = Field(default=Decimal(0), description="Confirmed entry base quantity.")
    exited_qty: WireDecimal = Field(
        default=Decimal(0), description="Confirmed exited base quantity."
    )
    checked_at: UtcDatetime | None = Field(default=None, description="Last actual verification.")
    stop_price: WireDecimal | None = None
    take_profit_price: WireDecimal | None = None
    protected_qty: WireDecimal | None = Field(
        default=None, description="Entry volume covered by confirmed protection."
    )
    confirmed_quantity_step: WireDecimal | None = Field(default=None, gt=0)
    detail: str | None = Field(default=None, description="Human-readable detail, no secrets.")
