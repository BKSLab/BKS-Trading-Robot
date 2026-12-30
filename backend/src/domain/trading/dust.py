"""Explicit bounded residual policy; dust remains owned exposure in its OPEN cycle."""

from dataclasses import dataclass
from datetime import datetime
from decimal import ROUND_DOWN, Decimal, localcontext

from src.domain.market.models import Instrument, InstrumentStatus
from src.exceptions import DomainValidationError


@dataclass(frozen=True)
class BoundedDustPolicy:
    enabled: bool = False
    max_cycle_quote: Decimal = Decimal(0)
    max_total_quote: Decimal = Decimal(0)
    candidate_limit: int = 100

    def __post_init__(self) -> None:
        if not 1 <= self.candidate_limit <= 1000:
            raise DomainValidationError("Dust candidate limit must be between 1 and 1000.")
        if self.enabled and (
            not self.max_cycle_quote.is_finite()
            or not self.max_total_quote.is_finite()
            or not 0 < self.max_cycle_quote <= self.max_total_quote
        ):
            raise DomainValidationError(
                "Enabled dust policy requires explicit positive quote caps."
            )


@dataclass(frozen=True)
class DustAllowance:
    cycle_id: str
    entry_order_link_id: str
    symbol: str
    remaining: Decimal
    quote_value: Decimal
    reason: str
    observed_at: datetime
    cash_in: Decimal
    cash_out: Decimal
    fees: Decimal
    realized_pnl: Decimal


@dataclass(frozen=True)
class DustSnapshot:
    allowances: tuple[DustAllowance, ...] = ()
    total_quote: Decimal = Decimal(0)
    realized_pnl: Decimal = Decimal(0)
    reason: str | None = None


def residual_dust_reason(
    quantity: Decimal, instrument: Instrument, price: Decimal, policy: BoundedDustPolicy
) -> str | None:
    """Only a positive, capped residual below current SELL minimums is dust."""
    if (
        not policy.enabled
        or instrument.status != InstrumentStatus.TRADING
        or not 0 <= instrument.base_precision <= 18
        or not quantity.is_finite()
        or not price.is_finite()
        or quantity <= 0
        or price <= 0
        or quantity * price > policy.max_cycle_quote
        or instrument.min_order_qty <= 0
        or instrument.min_order_amt <= 0
    ):
        return None
    with localcontext() as context:
        context.prec = 80
        step = Decimal(1).scaleb(-instrument.base_precision)
        sellable = (quantity / step).to_integral_value(rounding=ROUND_DOWN) * step
    if sellable == 0:
        return "BELOW_QTY_STEP"
    if sellable < instrument.min_order_qty:
        return "BELOW_MIN_QTY"
    if sellable * price < instrument.min_order_amt:
        return "BELOW_MIN_NOTIONAL"
    return None
