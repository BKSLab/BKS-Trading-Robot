"""Bybit V5 private account REST client (T2.2; spec §4.2, ADR-0002 §4).

Read-only account side of `BybitAccountGateway` (src/services/ports/bybit.py):
spot balances and per-symbol fee rates. Requests are signed with
`BybitRequestSigner` (T2.1) through the shared `BybitHttpClient`, so envelope
validation, error mapping and rate-limit handling are identical to the public
client. Keys and signatures never leave the signer (spec §3, §8.8).
"""

import asyncio
from typing import Any

from src.core.clock import UtcNow, system_utc_now
from src.domain.trading.models import AssetBalance, FeeRate
from src.infrastructure.bybit.auth import BybitRequestSigner
from src.infrastructure.bybit.client import BybitHttpClient
from src.infrastructure.bybit.errors import BybitApiError, ValidationError
from src.infrastructure.bybit.mappers import (
    map_asset_balance,
    map_fee_rate,
    map_unified_asset_balance,
    parse_required_decimal,
)

_CATEGORY = "spot"
# wallet-balance требует тип счёта; платформа spot-only на unified-аккаунте
# (Bybit выдаёт новые аккаунты unified, demo trading работает на unified).
_DEFAULT_ACCOUNT_TYPE = "UNIFIED"
_FEE_REQUEST_SPACING_SECONDS = 0.25


class BybitAccountClient:
    """Private account reads: balances and fee rates (spot)."""

    def __init__(
        self,
        transport: BybitHttpClient,
        signer: BybitRequestSigner,
        *,
        account_type: str = _DEFAULT_ACCOUNT_TYPE,
        utc_now: UtcNow = system_utc_now,
    ) -> None:
        self._transport = transport
        self._signer = signer
        self._account_type = account_type
        self._utc_now = utc_now
        self._fee_slot = asyncio.Lock()
        self._next_fee_request = 0.0

    async def balances(self) -> list[AssetBalance]:
        """Free/locked balances of all assets (spot wallet, spec §4.2)."""
        result = await self._transport.get_signed(
            "/v5/account/wallet-balance",
            {"accountType": self._account_type},
            self._signer,
        )
        balances: list[AssetBalance] = []
        for account in self._result_list(result, "/v5/account/wallet-balance"):
            coins = account.get("coin")
            if not isinstance(coins, list):
                raise BybitApiError("Bybit REST /v5/account/wallet-balance: coin list missing")
            if self._account_type == "UNIFIED":
                # The execution gateway is cash-only. Unified collateral,
                # loans and derivative reservations need another buying-power
                # model; a displayed owned balance must not authorize a trade.
                for coin in coins:
                    for field in (
                        "spotBorrow",
                        "borrowAmount",
                        "accruedInterest",
                        "bonus",
                        "totalOrderIM",
                        "totalPositionIM",
                    ):
                        value = parse_required_decimal(coin.get(field), field)
                        if not value.is_finite() or value != 0:
                            raise BybitApiError(
                                "Unified cash-only execution cannot verify borrowed, "
                                "bonus or margin-reserved assets."
                            )
                    balance = map_unified_asset_balance(coin)
                    if balance.free < 0:
                        raise BybitApiError("Unified cash-only balance is over-reserved.")
                    balances.append(balance)
            else:
                balances.extend(map_asset_balance(coin) for coin in coins)
        return balances

    async def fee_rate(self, symbol: str) -> FeeRate:
        """Maker/taker fee rates for the symbol (fractions, 0.001 = 0.1%)."""
        # Six cache misses can arrive together; this endpoint allows five requests per second.
        loop = asyncio.get_running_loop()
        async with self._fee_slot:
            delay = self._next_fee_request - loop.time()
            if delay > 0:
                await asyncio.sleep(delay)
            self._next_fee_request = loop.time() + _FEE_REQUEST_SPACING_SECONDS
        result = await self._transport.get_signed(
            "/v5/account/fee-rate",
            {"category": _CATEGORY, "symbol": symbol},
            self._signer,
        )
        items = self._result_list(result, "/v5/account/fee-rate")
        if not items:
            raise ValidationError(f"Bybit returned no fee rate for '{symbol}'")
        return map_fee_rate(items[0])

    def _result_list(self, result: dict[str, Any], path: str) -> list[Any]:
        items = result.get("list")
        if not isinstance(items, list):
            raise BybitApiError(f"Bybit REST {path} payload has no 'list' array")
        return items
