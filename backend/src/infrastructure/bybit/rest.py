"""Bybit V5 public market REST client (read-only, no API key required).

Implements `BybitMarketGateway` (src/services/ports/bybit.py) per the backend
spec §4.1: instruments, tickers, paged OHLCV history, order book snapshots
and recent trades. All payloads cross the boundary through `mappers`, so
callers receive domain models with Decimal values and UTC timestamps.

Kline fetches (backfill-путь, T1.9) retry with backoff: 429/retCode 10006 —
по `retry_after`, когда биржа его дала, иначе экспоненциально; 5xx и
транспортные сбои — экспоненциально. Auth/Validation не повторяются:
запрос отклонён, повтор не изменит ответ.
"""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from datetime import datetime
from typing import Any

from src.core.clock import UtcNow, system_utc_now
from src.domain.market.models import Candle, Instrument, OrderBook, PublicTrade, Ticker
from src.infrastructure.bybit.client import BybitHttpClient
from src.infrastructure.bybit.errors import (
    AuthError,
    BybitApiError,
    RateLimited,
    TransportError,
    ValidationError,
)
from src.infrastructure.bybit.mappers import (
    map_candle,
    map_instrument,
    map_order_book,
    map_public_trade,
    map_ticker,
    ms_to_utc,
)

logger = logging.getLogger(__name__)

_CATEGORY = "spot"
# Bybit kline hard limit per request (ADR-0002; spec §4.1 pagination).
_KLINE_PAGE_LIMIT = 1000
# Потолок backoff между повторами kline-запросов.
_KLINE_RETRY_MAX_SECONDS = 30.0

Sleeper = Callable[[float], Awaitable[None]]


class BybitRestClient:
    """Read-only market data gateway backed by Bybit V5 REST."""

    def __init__(
        self,
        transport: BybitHttpClient,
        *,
        max_kline_pages: int = 20,
        kline_max_attempts: int = 3,
        kline_retry_base_seconds: float = 1.0,
        sleeper: Sleeper = asyncio.sleep,
        utc_now: UtcNow = system_utc_now,
    ) -> None:
        self._transport = transport
        self._max_kline_pages = max_kline_pages
        self._kline_max_attempts = kline_max_attempts
        self._kline_retry_base = kline_retry_base_seconds
        self._sleeper = sleeper
        self._utc_now = utc_now

    async def server_time(self) -> datetime:
        """Exchange server time; used to detect local clock drift (spec §3, T2.1)."""
        result = await self._transport.get("/v5/market/time", params={})
        return ms_to_utc(int(result["timeNano"]) // 1_000_000)

    async def instruments(self, symbols: list[str]) -> list[Instrument]:
        """Instrument metadata (filters, precision, status) for the symbols."""
        instruments: list[Instrument] = []
        for symbol in symbols:
            result = await self._transport.get(
                "/v5/market/instruments-info",
                params={"category": _CATEGORY, "symbol": symbol},
            )
            items = self._result_list(result, "/v5/market/instruments-info")
            if not items:
                raise ValidationError(f"Bybit has no spot instrument '{symbol}'")
            instruments.append(map_instrument(items[0]))
        return instruments

    async def ticker(self, symbol: str) -> Ticker:
        """Latest ticker snapshot for the symbol."""
        result = await self._transport.get(
            "/v5/market/tickers", params={"category": _CATEGORY, "symbol": symbol}
        )
        items = self._result_list(result, "/v5/market/tickers")
        if not items:
            raise ValidationError(f"Bybit returned no spot ticker for '{symbol}'")
        return map_ticker(items[0], observed_at=self._utc_now())

    async def candles(self, symbol: str, interval: str, start_ms: int, end_ms: int) -> list[Candle]:
        """Historical OHLCV candles in [start_ms, end_ms), ascending, deduped.

        Bybit pages newest-first with a hard limit of 1000 rows per request,
        so long spans are paged backwards by `end`; `max_kline_pages` guards
        against runaway loops on unexpected exchange behaviour.
        """
        if start_ms >= end_ms:
            raise ValidationError(f"candles: empty range start_ms={start_ms} >= end_ms={end_ms}")
        collected: dict[int, Candle] = {}
        page_end = end_ms - 1  # Bybit treats `end` as inclusive
        for _ in range(self._max_kline_pages):
            result = await self._get_klines_with_retry(
                symbol, interval, start_ms, page_end
            )
            rows = self._result_list(result, "/v5/market/kline")
            if not rows:
                break
            page = [map_candle(symbol, interval, row) for row in rows]
            for candle in page:
                collected[int(candle.open_time.timestamp() * 1000)] = candle
            earliest_ms = min(collected)
            if len(rows) < _KLINE_PAGE_LIMIT or earliest_ms <= start_ms:
                break
            page_end = earliest_ms - 1
        return sorted(
            (candle for ms, candle in collected.items() if start_ms <= ms < end_ms),
            key=lambda candle: candle.open_time,
        )

    async def orderbook_snapshot(self, symbol: str, depth: int = 50) -> OrderBook:
        """Full order book snapshot used for bootstrap and recovery."""
        result = await self._transport.get(
            "/v5/market/orderbook",
            params={"category": _CATEGORY, "symbol": symbol, "limit": depth},
        )
        return map_order_book(symbol, result, received_at=self._utc_now())

    async def recent_trades(self, symbol: str, limit: int = 60) -> list[PublicTrade]:
        """Latest public trades only; not a historical archive (spec §4.1)."""
        result = await self._transport.get(
            "/v5/market/recent-trade",
            params={"category": _CATEGORY, "symbol": symbol, "limit": limit},
        )
        observed_at = self._utc_now()
        return [
            map_public_trade(symbol, item, observed_at=observed_at)
            for item in self._result_list(result, "/v5/market/recent-trade")
        ]

    def _result_list(self, result: dict[str, Any], path: str) -> list[Any]:
        items = result.get("list")
        if not isinstance(items, list):
            raise BybitApiError(f"Bybit REST {path} payload has no 'list' array")
        return items

    async def _get_klines_with_retry(
        self, symbol: str, interval: str, start_ms: int, end_ms: int
    ) -> dict[str, Any]:
        """Одна страница klines с retry/backoff (T1.9: 429/5xx на backfill).

        Повтор идемпотентен: страница читается заново, дедупликация по
        open_time внутри `candles` съедает любые пересечения.
        """
        backoff = self._kline_retry_base
        for attempt in range(1, self._kline_max_attempts + 1):
            try:
                return await self._transport.get(
                    "/v5/market/kline",
                    params={
                        "category": _CATEGORY,
                        "symbol": symbol,
                        "interval": interval,
                        "start": start_ms,
                        "end": end_ms,
                        "limit": _KLINE_PAGE_LIMIT,
                    },
                )
            except (AuthError, ValidationError):
                raise  # запрос отклонён — повтор не изменит ответ
            except RateLimited as error:
                if attempt >= self._kline_max_attempts:
                    raise
                delay = error.retry_after if error.retry_after is not None else backoff
                logger.warning(
                    "⚠️ kline %s: rate limited, retry %s/%s in %.1fs",
                    symbol,
                    attempt + 1,
                    self._kline_max_attempts,
                    delay,
                )
                await self._sleeper(delay)
            except (TransportError, BybitApiError) as error:
                if attempt >= self._kline_max_attempts:
                    raise
                logger.warning(
                    "⚠️ kline %s: %s, retry %s/%s in %.1fs",
                    symbol,
                    type(error).__name__,
                    attempt + 1,
                    self._kline_max_attempts,
                    backoff,
                )
                await self._sleeper(backoff)
            backoff = min(backoff * 2, _KLINE_RETRY_MAX_SECONDS)
        raise AssertionError("unreachable: the loop either returns or raises")
