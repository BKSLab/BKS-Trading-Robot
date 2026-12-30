"""Unified owned cash is displayed separately from execution buying power."""

from decimal import Decimal

import httpx
import pytest
from src.infrastructure.bybit.account import BybitAccountClient
from src.infrastructure.bybit.auth import BybitRequestSigner
from src.infrastructure.bybit.client import BybitHttpClient
from src.infrastructure.bybit.errors import BybitApiError
from src.infrastructure.bybit.mappers import map_unified_asset_balance


def coin(**changes):
    return {
        "coin": "BTC",
        "walletBalance": "2",
        "locked": "0.1",
        "spotBorrow": "0",
        "borrowAmount": "0",
        "accruedInterest": "0",
        "bonus": "0",
        "totalOrderIM": "0",
        "totalPositionIM": "0",
        **changes,
    }


def test_owned_cash_uses_wallet_and_borrow_even_if_legacy_free_is_present():
    result = map_unified_asset_balance(coin(spotBorrow="0.5", free="999"))
    assert result.free == Decimal("1.4")
    assert result.locked == Decimal("0.1")
    assert result.total == Decimal("1.5")


def test_owned_cash_keeps_liabilities_visible():
    result = map_unified_asset_balance(coin(spotBorrow="3"))
    assert result.total == Decimal("-1")


@pytest.mark.parametrize("field", ["walletBalance", "spotBorrow", "locked"])
@pytest.mark.parametrize("value", [None, "", "NaN", "Infinity"])
def test_missing_or_non_finite_numbers_cannot_be_shown_as_zero(field, value):
    with pytest.raises(BybitApiError):
        map_unified_asset_balance(coin(**{field: value}))


@pytest.mark.parametrize(
    "changes",
    [
        {field: "0.1"}
        for field in (
            "spotBorrow",
            "borrowAmount",
            "accruedInterest",
            "bonus",
            "totalOrderIM",
            "totalPositionIM",
        )
    ]
    + [{"totalPositionIM": ""}, {"locked": "3"}],
)
async def test_cash_execution_rejects_unverified_margin_buying_power(changes):
    async with httpx.AsyncClient(
        base_url="https://api.bybit.com",
        transport=httpx.MockTransport(
            lambda request: httpx.Response(
                200,
                json={
                    "retCode": 0,
                    "result": {"list": [{"coin": [coin(**changes)]}]},
                },
            )
        ),
    ) as http:
        client = BybitAccountClient(BybitHttpClient(http), BybitRequestSigner("test", "fixture"))
        with pytest.raises(BybitApiError):
            await client.balances()
