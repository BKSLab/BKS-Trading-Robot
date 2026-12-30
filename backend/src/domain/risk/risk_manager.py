"""Риск-менеджер: конфигурируемые лимиты и fail-closed проверки (спека §11).

RiskManager — чистое доменное ядро без I/O: TradingService собирает факты
(`RiskContext`) из рыночного состояния, журнала и аккаунта и передаёт их
сюда. Любое сомнение в факте — это отказ ДО сетевого вызова: проверки
fail-closed, платформа никогда не «догадывается», что условия безопасны.

Лимиты (спека §11, значения конфигурационные, не инвестиционные рекомендации):
максимальный размер заявки, одна логическая открытая позиция, максимальный
дневной реализованный убыток, запрет плеча. Минимальный ордер биржи
несовместим с лимитом — отказ, а НЕ автоматическое увеличение суммы.
"""

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from enum import StrEnum

from pydantic import BaseModel, Field

from src.domain.market.models import Instrument, InstrumentStatus
from src.domain.trading.enums import OrderSide
from src.domain.trading.models import AssetBalance
from src.exceptions import RiskCheckRejected


class RiskRejectionReason(StrEnum):
    """Машиночитаемый код отказа риск-менеджера — пишется в `risk_events.reason`."""

    TIME_SYNC = "TIME_SYNC"
    STALE_MARKET_DATA = "STALE_MARKET_DATA"
    PRIVATE_STREAM_LOST = "PRIVATE_STREAM_LOST"
    BALANCE_UNVERIFIED = "BALANCE_UNVERIFIED"
    INSUFFICIENT_BALANCE = "INSUFFICIENT_BALANCE"
    UNKNOWN_SUBMISSION_PENDING = "UNKNOWN_SUBMISSION_PENDING"
    UNPROTECTED_POSITION = "UNPROTECTED_POSITION"
    POSITION_LIMIT = "POSITION_LIMIT"
    DAILY_LOSS_LIMIT = "DAILY_LOSS_LIMIT"
    LEVERAGE_FORBIDDEN = "LEVERAGE_FORBIDDEN"
    INSTRUMENT_NOT_TRADING = "INSTRUMENT_NOT_TRADING"
    BELOW_MIN_QTY = "BELOW_MIN_QTY"
    BELOW_MIN_NOTIONAL = "BELOW_MIN_NOTIONAL"
    MAX_NOTIONAL_EXCEEDED = "MAX_NOTIONAL_EXCEEDED"
    PROPOSAL_EXPIRED = "PROPOSAL_EXPIRED"
    PROPOSAL_PRICE_MOVED = "PROPOSAL_PRICE_MOVED"
    PROPOSAL_EXIT_CROSSED = "PROPOSAL_EXIT_CROSSED"
    SIGNAL_UNVERIFIED = "SIGNAL_UNVERIFIED"
    SCALP_SPREAD_TOO_WIDE = "SCALP_SPREAD_TOO_WIDE"
    SCALP_NET_TARGET_TOO_LOW = "SCALP_NET_TARGET_TOO_LOW"


def retryable_pre_submission_rejection(reason: str) -> bool:
    """Only changing platform/account facts keep an unattempted intent queued."""
    return reason in {
        "ENTRIES_PAUSED",
        RiskRejectionReason.TIME_SYNC,
        RiskRejectionReason.STALE_MARKET_DATA,
        RiskRejectionReason.PRIVATE_STREAM_LOST,
        RiskRejectionReason.BALANCE_UNVERIFIED,
        RiskRejectionReason.INSUFFICIENT_BALANCE,
        RiskRejectionReason.UNKNOWN_SUBMISSION_PENDING,
        RiskRejectionReason.UNPROTECTED_POSITION,
        RiskRejectionReason.POSITION_LIMIT,
        RiskRejectionReason.INSTRUMENT_NOT_TRADING,
    }


class RiskLimits(BaseModel):
    """Конфигурируемые лимиты риск-менеджера (дефолты — спека §11 для MVP)."""

    max_order_notional: Decimal = Field(
        default=Decimal("10"), gt=0, description="Максимальный размер заявки в валюте котировки."
    )
    verified_eth_demo_entry_max_order_notional: Decimal | None = Field(default=None, gt=0, le=15)
    max_open_positions: int = Field(
        default=1, ge=1, description="Максимум логических открытых позиций."
    )
    max_daily_loss: Decimal = Field(
        default=Decimal("1"), gt=0, description="Максимальный дневной реализованный убыток."
    )
    leverage_allowed: bool = Field(
        default=False, description="MVP: плечо запрещено структурно (spot-only, спека §1)."
    )
    quote_asset: str = Field(default="USDT", description="Валюта котировки для оценки лимитов.")
    day_start_hour_utc: int = Field(
        default=0, ge=0, le=23, description="Час UTC, с которого начинается торговый день."
    )


@dataclass
class RiskContext:
    """Факты о команде и состоянии платформы для одной риск-проверки.

    Собирается TradingService; `None`/False в фактах трактуется как
    «неподтверждено» и режет команду fail-closed. Денежные значения — Decimal.
    """

    symbol: str
    side: OrderSide
    qty: Decimal
    notional: Decimal
    instrument: Instrument
    opens_new_position: bool
    market_data_fresh: bool
    private_stream_healthy: bool
    balances_verified: bool
    balances: tuple[AssetBalance, ...]
    estimated_taker_fee: Decimal
    open_positions: int
    daily_realized_pnl: Decimal
    unknown_submission_pending: bool
    time_sync_ok: bool
    unprotected_entry: bool = False
    uses_leverage: bool = False
    now: datetime | None = None
    closes_owned_cycle: bool = False
    verified_eth_demo_entry: bool = False


class RiskManager:
    """Fail-closed проверки спеки §11; любой запрет — исключение до сети."""

    def __init__(self, limits: RiskLimits) -> None:
        self._limits = limits

    @property
    def limits(self) -> RiskLimits:
        """Лимиты, которыми менеджер режет команды (нужны вызывающему коду)."""
        return self._limits

    def check_new_order(self, context: RiskContext) -> None:
        """Проверить новую заявку; порядок проверок = порядок запретов спеки §11.

        Raises:
            RiskCheckRejected: команда отклонена; `reason` — код проверки.
        """
        self._check_time_sync(context)
        self.check_proposal(context)

    def check_proposal(self, context: RiskContext) -> None:
        """Validate a spot proposal without certifying the execution clock.

        This read-only check grants no execution permission. Dispatch must use
        ``check_new_order`` with a fresh, independently verified clock and facts.

        Raises:
            RiskCheckRejected: A platform fact or configured risk limit rejects the proposal.
        """
        self._check_market_data(context)
        self._check_private_stream(context)
        self._check_balances(context)
        self._check_unknown_submission(context)
        if context.opens_new_position and context.unprotected_entry:
            self._reject(
                RiskRejectionReason.UNPROTECTED_POSITION,
                "An existing entry has no confirmed protection.",
            )
        self._check_position_limit(context)
        self._check_daily_loss(context)
        self._check_leverage(context)
        self._check_instrument_and_notional(context)

    # Блок проверок состояния платформы (спека §11, fail-closed)

    def _check_time_sync(self, context: RiskContext) -> None:
        if not context.time_sync_ok:
            self._reject(RiskRejectionReason.TIME_SYNC, "Clock drift beyond the exchange window.")

    def _check_market_data(self, context: RiskContext) -> None:
        if not context.market_data_fresh:
            self._reject(
                RiskRejectionReason.STALE_MARKET_DATA,
                f"Market data for {context.symbol} is stale or missing.",
            )

    def _check_private_stream(self, context: RiskContext) -> None:
        if not context.private_stream_healthy:
            self._reject(
                RiskRejectionReason.PRIVATE_STREAM_LOST,
                "Private WS stream is lost; execution cannot be tracked.",
            )

    def _check_unknown_submission(self, context: RiskContext) -> None:
        if context.unknown_submission_pending:
            self._reject(
                RiskRejectionReason.UNKNOWN_SUBMISSION_PENDING,
                "A previous order has UNKNOWN_SUBMISSION; reconcile before retrying.",
            )

    # Блок проверок средств и лимитов

    def _check_balances(self, context: RiskContext) -> None:
        if not context.balances_verified:
            self._reject(
                RiskRejectionReason.BALANCE_UNVERIFIED,
                "Free balance could not be verified against the exchange.",
            )
        free = self._free_balance(context)
        if context.side == OrderSide.BUY:
            # Покупка: notional + оценка taker-комиссии; округление вверх запрещено,
            # поэтому бюджет проверяется с запасом на комиссию.
            required = context.notional * (Decimal(1) + context.estimated_taker_fee)
            if free < required:
                self._reject(
                    RiskRejectionReason.INSUFFICIENT_BALANCE,
                    f"Free {context.instrument.quote_coin} {free} < required {required} "
                    f"(notional {context.notional} + fee estimate).",
                )
        elif free < context.qty:
            self._reject(
                RiskRejectionReason.INSUFFICIENT_BALANCE,
                f"Free {context.instrument.base_coin} {free} < order qty {context.qty}.",
            )

    def _check_position_limit(self, context: RiskContext) -> None:
        if context.opens_new_position and (
            context.open_positions >= self._limits.max_open_positions
        ):
            self._reject(
                RiskRejectionReason.POSITION_LIMIT,
                f"Open positions {context.open_positions} >= limit "
                f"{self._limits.max_open_positions}.",
            )

    def _check_daily_loss(self, context: RiskContext) -> None:
        if not self._proven_exit(context) and (
            context.daily_realized_pnl <= -self._limits.max_daily_loss
        ):
            self._reject(
                RiskRejectionReason.DAILY_LOSS_LIMIT,
                f"Daily realized PnL {context.daily_realized_pnl} reached the loss limit "
                f"-{self._limits.max_daily_loss}.",
            )

    def _check_leverage(self, context: RiskContext) -> None:
        if context.uses_leverage and not self._limits.leverage_allowed:
            self._reject(
                RiskRejectionReason.LEVERAGE_FORBIDDEN,
                "Leverage/margin orders are forbidden (spot-only MVP).",
            )

    def _check_instrument_and_notional(self, context: RiskContext) -> None:
        instrument = context.instrument
        if instrument.status != InstrumentStatus.TRADING:
            self._reject(
                RiskRejectionReason.INSTRUMENT_NOT_TRADING,
                f"Instrument status is {instrument.status}.",
            )
        if context.qty < instrument.min_order_qty:
            self._reject(
                RiskRejectionReason.BELOW_MIN_QTY,
                f"Qty {context.qty} < minOrderQty {instrument.min_order_qty}.",
            )
        if context.notional < instrument.min_order_amt:
            # Минимум биржи несовместим с лимитом/суммой — отказ, НЕ увеличение.
            self._reject(
                RiskRejectionReason.BELOW_MIN_NOTIONAL,
                f"Notional {context.notional} < minOrderAmt {instrument.min_order_amt}.",
            )
        order_cap = self._limits.max_order_notional
        if (
            self._limits.verified_eth_demo_entry_max_order_notional is not None
            and context.verified_eth_demo_entry
            and context.side == OrderSide.BUY
            and context.symbol == "ETHUSDT"
            and context.opens_new_position
        ):
            order_cap = self._limits.verified_eth_demo_entry_max_order_notional
        if not self._proven_exit(context) and context.notional > order_cap:
            self._reject(
                RiskRejectionReason.MAX_NOTIONAL_EXCEEDED,
                f"Notional {context.notional} > limit {order_cap}.",
            )

    # Блок приватных методов

    @staticmethod
    def _proven_exit(context: RiskContext) -> bool:
        return (
            context.closes_owned_cycle
            and context.side == OrderSide.SELL
            and not context.opens_new_position
        )

    def _free_balance(self, context: RiskContext) -> Decimal:
        """Свободный остаток нужного актива; 0, когда актива нет в ответе."""
        asset = (
            context.instrument.quote_coin
            if context.side == OrderSide.BUY
            else context.instrument.base_coin
        )
        for balance in context.balances:
            if balance.asset == asset:
                return balance.free
        return Decimal(0)

    def _reject(self, reason: RiskRejectionReason, detail: str) -> None:
        raise RiskCheckRejected(reason=reason.value, detail=detail)
