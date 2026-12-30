"""Instrument metadata cache and filter-safe order sizing (application layer).

The exchange is the source of truth for `tickSize`/`lotSizeFilter`; this
service caches them with a TTL and refreshes on demand (spec §9). All sizing
helpers are pure Decimal functions with directed rounding: quantity always
rounds DOWN (never trade more than available/budgeted); price rounds towards
"not worse than intended" — buy DOWN (never pay more per unit), sell UP
(never sell cheaper). Rounding therefore can never exceed a given budget.
"""

import asyncio
import logging
from datetime import datetime, timedelta
from decimal import ROUND_DOWN, ROUND_UP, Decimal

from src.core.clock import UtcNow, system_utc_now
from src.domain.market.models import Instrument, InstrumentStatus
from src.domain.trading.enums import OrderSide
from src.exceptions import DomainValidationError
from src.services.ports.bybit import BybitMarketGateway

logger = logging.getLogger(__name__)


def round_to_step(value: Decimal, step: Decimal, rounding: str) -> Decimal:
    """Round `value` to a whole multiple of `step` in the given direction."""
    if step <= 0:
        raise DomainValidationError(f"Step must be positive, got {step}.")
    return (value / step).to_integral_value(rounding=rounding) * step


def round_quantity_down(instrument: Instrument, quantity: Decimal) -> Decimal:
    """Quantity rounded DOWN to the base precision step of the instrument."""
    step = Decimal(1).scaleb(-instrument.base_precision)
    return round_to_step(quantity, step, ROUND_DOWN)


def round_price(instrument: Instrument, price: Decimal, side: OrderSide) -> Decimal:
    """Price rounded to tickSize: buy DOWN, sell UP — never worse than intended."""
    rounding = ROUND_DOWN if side == OrderSide.BUY else ROUND_UP
    return round_to_step(price, instrument.tick_size, rounding)


def max_quantity_for_budget(instrument: Instrument, price: Decimal, budget: Decimal) -> Decimal:
    """Largest precision-valid quantity whose notional fits the budget."""
    if price <= 0:
        raise DomainValidationError(f"Price must be positive, got {price}.")
    return round_quantity_down(instrument, budget / price)


def validate_order_constraints(instrument: Instrument, price: Decimal, quantity: Decimal) -> None:
    """Fail fast on any lotSizeFilter/priceFilter/status violation."""
    violations: list[str] = []
    if instrument.status != InstrumentStatus.TRADING:
        violations.append(f"instrument status is {instrument.status}, not Trading")
    if quantity < instrument.min_order_qty:
        violations.append(f"quantity {quantity} < minOrderQty {instrument.min_order_qty}")
    if instrument.max_order_qty is not None and quantity > instrument.max_order_qty:
        violations.append(f"quantity {quantity} > maxOrderQty {instrument.max_order_qty}")
    notional = price * quantity
    if notional < instrument.min_order_amt:
        violations.append(f"notional {notional} < minOrderAmt {instrument.min_order_amt}")
    if instrument.max_order_amt is not None and notional > instrument.max_order_amt:
        violations.append(f"notional {notional} > maxOrderAmt {instrument.max_order_amt}")
    if violations:
        raise DomainValidationError(
            f"Order violates {instrument.symbol} filters: {'; '.join(violations)}."
        )


class InstrumentService:
    """TTL cache of instrument metadata backed by the market gateway."""

    def __init__(
        self,
        gateway: BybitMarketGateway,
        symbols: tuple[str, ...],
        *,
        ttl_seconds: float,
        utc_now: UtcNow = system_utc_now,
    ) -> None:
        self._gateway = gateway
        self._symbols = symbols
        self._ttl = timedelta(seconds=ttl_seconds)
        self._utc_now = utc_now
        self._cache: dict[str, tuple[Instrument, datetime]] = {}
        self._lock = asyncio.Lock()

    async def get(self, symbol: str) -> Instrument:
        """Instrument metadata, fetching from the exchange when missing/expired."""
        cached = self.current(symbol)
        if cached is not None:
            return cached
        async with self._lock:
            # Re-check inside the lock: a concurrent caller may have fetched.
            cached = self.current(symbol)
            if cached is not None:
                return cached
            fetched = await self._gateway.instruments([symbol])
            instrument = fetched[0]
            self._cache[symbol] = (instrument, self._utc_now())
            return instrument

    def current(self, symbol: str, *, max_age: timedelta | None = None) -> Instrument | None:
        """Return verified filters without I/O."""
        cached = self._cache.get(symbol)
        limit = self._ttl if max_age is None else min(self._ttl, max_age)
        if cached is None or not timedelta(0) <= self._utc_now() - cached[1] <= limit:
            return None
        return cached[0]

    async def get_all(self) -> list[Instrument]:
        """Metadata for every tracked symbol."""
        return [await self.get(symbol) for symbol in self._symbols]

    async def refresh(self) -> list[Instrument]:
        """Forced reload of all tracked symbols (e.g. after an exchange reject)."""
        async with self._lock:
            fetched = await self._gateway.instruments(list(self._symbols))
            now = self._utc_now()
            for instrument in fetched:
                self._cache[instrument.symbol] = (instrument, now)
        logger.info("🔄 Instrument metadata refreshed for %s", ", ".join(self._symbols))
        return fetched
