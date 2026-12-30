"""InstrumentService tests: directed rounding, filter validation, TTL cache."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from src.domain.market.models import Instrument, InstrumentStatus
from src.domain.trading.enums import OrderSide
from src.exceptions import DomainValidationError
from src.infrastructure.bybit.errors import ValidationError
from src.services.instrument_service import (
    InstrumentService,
    max_quantity_for_budget,
    round_price,
    round_quantity_down,
    round_to_step,
    validate_order_constraints,
)

NOW = datetime(2026, 10, 12, 12, 0, 0, tzinfo=UTC)


def _instrument(**overrides: object) -> Instrument:
    values: dict[str, object] = {
        "symbol": "BTCUSDT",
        "base_coin": "BTC",
        "quote_coin": "USDT",
        "tick_size": "0.1",
        "min_order_qty": "0.000001",
        "max_order_qty": "100",
        "min_order_amt": "5",
        "max_order_amt": "8000000",
        "base_precision": 6,
        "quote_precision": 8,
        "status": "Trading",
    }
    values.update(overrides)
    return Instrument(**values)  # type: ignore[arg-type]


class _FakeGateway:
    """Counts calls; serves one instrument per requested symbol."""

    def __init__(self) -> None:
        self.calls = 0

    async def instruments(self, symbols: list[str]) -> list[Instrument]:
        self.calls += 1
        return [_instrument(symbol=symbol) for symbol in symbols]


def _service(
    gateway: _FakeGateway, *, ttl_seconds: float = 3600.0, now: datetime = NOW
) -> InstrumentService:
    clock = lambda: now  # noqa: E731
    return InstrumentService(
        gateway, ("BTCUSDT", "ETHUSDT"), ttl_seconds=ttl_seconds, utc_now=clock
    )


def test_round_to_step_directions() -> None:
    assert round_to_step(Decimal("65000.17"), Decimal("0.1"), "ROUND_DOWN") == Decimal("65000.1")
    assert round_to_step(Decimal("65000.11"), Decimal("0.1"), "ROUND_UP") == Decimal("65000.2")


def test_round_to_step_rejects_non_positive_step() -> None:
    with pytest.raises(DomainValidationError):
        round_to_step(Decimal("1"), Decimal("0"), "ROUND_DOWN")


def test_round_quantity_down_to_base_precision() -> None:
    instrument = _instrument()
    assert round_quantity_down(instrument, Decimal("0.123456789")) == Decimal("0.123456")
    # Exact multiples stay untouched.
    assert round_quantity_down(instrument, Decimal("0.000001")) == Decimal("0.000001")


def test_round_price_buy_down_sell_up() -> None:
    instrument = _instrument()
    assert round_price(instrument, Decimal("65000.17"), OrderSide.BUY) == Decimal("65000.1")
    assert round_price(instrument, Decimal("65000.11"), OrderSide.SELL) == Decimal("65000.2")


def test_max_quantity_for_budget_never_exceeds_budget() -> None:
    instrument = _instrument()
    budget = Decimal("50")
    price = Decimal("82593.13")

    quantity = max_quantity_for_budget(instrument, price, budget)

    assert quantity * price <= budget
    # One more precision step must overflow the budget.
    step = Decimal("0.000001")
    assert (quantity + step) * price > budget


def test_validate_order_constraints_accepts_boundary_minimums() -> None:
    instrument = _instrument(min_order_qty="0.000048", min_order_amt="5")
    # Exactly minOrderQty / exactly minOrderAmt are valid (boundary inclusive).
    validate_order_constraints(instrument, Decimal("104167"), Decimal("0.000048"))
    validate_order_constraints(instrument, Decimal("100000"), Decimal("0.00005"))


def test_validate_order_constraints_collects_violations() -> None:
    instrument = _instrument()

    with pytest.raises(DomainValidationError, match="minOrderQty"):
        validate_order_constraints(instrument, Decimal("65000"), Decimal("0.0000001"))
    with pytest.raises(DomainValidationError, match="minOrderAmt"):
        validate_order_constraints(instrument, Decimal("1000"), Decimal("0.000001"))
    with pytest.raises(DomainValidationError, match="maxOrderQty"):
        validate_order_constraints(instrument, Decimal("1"), Decimal("101"))
    with pytest.raises(DomainValidationError, match="maxOrderAmt"):
        validate_order_constraints(instrument, Decimal("8000001"), Decimal("1"))


def test_validate_order_constraints_rejects_non_trading_status() -> None:
    instrument = _instrument(status=InstrumentStatus.CLOSED)

    with pytest.raises(DomainValidationError, match="not Trading"):
        validate_order_constraints(instrument, Decimal("65000"), Decimal("0.001"))


async def test_cache_serves_repeated_get_without_refetch() -> None:
    gateway = _FakeGateway()
    service = _service(gateway)

    first = await service.get("BTCUSDT")
    second = await service.get("BTCUSDT")

    assert first is second
    assert gateway.calls == 1


async def test_cache_refetches_after_ttl_expiry() -> None:
    gateway = _FakeGateway()
    service = _service(gateway, ttl_seconds=60)

    await service.get("BTCUSDT")
    service._utc_now = lambda: NOW + timedelta(seconds=61)
    await service.get("BTCUSDT")

    assert gateway.calls == 2


async def test_refresh_forces_reload_of_all_tracked_symbols() -> None:
    gateway = _FakeGateway()
    service = _service(gateway)

    await service.get("BTCUSDT")
    instruments = await service.refresh()

    assert {item.symbol for item in instruments} == {"BTCUSDT", "ETHUSDT"}
    assert gateway.calls == 2  # initial get + one bulk refresh


async def test_get_unknown_symbol_propagates_gateway_error() -> None:
    class _RejectingGateway:
        async def instruments(self, symbols: list[str]) -> list[Instrument]:
            raise ValidationError(f"Bybit has no spot instrument '{symbols[0]}'")

    service = _service(_RejectingGateway())  # type: ignore[arg-type]

    with pytest.raises(ValidationError, match="NOPE"):
        await service.get("NOPE")
