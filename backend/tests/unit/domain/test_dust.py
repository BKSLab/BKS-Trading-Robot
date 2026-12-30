"""A residual only becomes dust under explicit caps and current exchange minimums."""

from decimal import Decimal

import pytest
from src.domain.trading.dust import BoundedDustPolicy, residual_dust_reason
from src.exceptions import DomainValidationError
from tests.unit.domain.test_risk_manager import _instrument


def test_dust_is_disabled_and_requires_explicit_positive_caps() -> None:
    assert (
        residual_dust_reason(
            Decimal("0.00005"), _instrument(base_precision=4), Decimal("100"), BoundedDustPolicy()
        )
        is None
    )
    with pytest.raises(DomainValidationError):
        BoundedDustPolicy(enabled=True)
    with pytest.raises(DomainValidationError):
        BoundedDustPolicy(enabled=True, max_cycle_quote=Decimal("1"), max_total_quote=Decimal(".5"))


@pytest.mark.parametrize(
    "qty,price,minimum,expected",
    [
        (".00005", "100", "5", "BELOW_QTY_STEP"),
        (".0001", "100", "5", "BELOW_MIN_NOTIONAL"),
        (".0005", "100", ".01", None),
        (".001", "101", "5", None),
        ("0", "100", "5", None),
        (".00005", "0", "5", None),
    ],
)
def test_dust_never_rounds_up_or_overrides_a_cap_or_sellable_quantity(
    qty, price, minimum, expected
):
    policy = BoundedDustPolicy(
        enabled=True, max_cycle_quote=Decimal(".1"), max_total_quote=Decimal(".5")
    )
    assert (
        residual_dust_reason(
            Decimal(qty),
            _instrument(base_precision=4, min_order_amt=minimum),
            Decimal(price),
            policy,
        )
        == expected
    )
