"""Bybit gateway protocols: contracts infrastructure adapters must satisfy.

Реализации (demo/testnet/live REST+WS, paper-симулятор) живут в
`src/infrastructure/`; application-код зависит только от этих Protocol.
Все модели — доменные (Decimal, UTC); адаптеры переводят сырые ответы Bybit
в них на своей границе.
"""

from collections.abc import Awaitable, Callable
from datetime import datetime
from decimal import Decimal
from typing import Protocol, runtime_checkable

from src.domain.market.models import Candle, Instrument, OrderBook, PublicTrade, Ticker
from src.domain.trading.enums import OrderFilter
from src.domain.trading.models import (
    AssetBalance,
    ExchangeOrder,
    FeeRate,
    Fill,
    ProtectionStatus,
    SpotOrderRequest,
    SubmissionAck,
)


class BybitMarketGateway(Protocol):
    """Read-only public market data (REST bootstrap/recovery)."""

    async def server_time(self) -> datetime:
        """Exchange server time (UTC); used by the time-sync guard (T2.1)."""
        ...

    async def instruments(self, symbols: list[str]) -> list[Instrument]:
        """Instrument metadata (filters, precision, status) for the symbols."""
        ...

    async def candles(self, symbol: str, interval: str, start_ms: int, end_ms: int) -> list[Candle]:
        """Historical OHLCV candles in [start_ms, end_ms) (UTC ms)."""
        ...

    async def ticker(self, symbol: str) -> Ticker:
        """Latest ticker snapshot for the symbol."""
        ...

    async def orderbook_snapshot(self, symbol: str, depth: int = 50) -> OrderBook:
        """Full order book snapshot used for bootstrap and recovery."""
        ...

    async def recent_trades(self, symbol: str, limit: int = 60) -> list[PublicTrade]:
        """Latest public trades; не исторический архив (spec §4.1)."""
        ...


OrderSendObserver = Callable[[bool], None] | None
BeforeOrderSend = Callable[[], OrderSendObserver | Awaitable[OrderSendObserver]]
"""Run final admission, optionally returning a synchronous POST-start observer."""


@runtime_checkable
class GuardedTradingGateway(Protocol):
    """Run a local admission check after transport waits, before the only create POST."""

    async def submit_guarded(
        self, order: SpotOrderRequest, *, before_send: BeforeOrderSend
    ) -> SubmissionAck: ...


@runtime_checkable
class ExactOrderReadGateway(Protocol):
    """Resolve a known exchange id even when ordinary order snapshots omit it."""

    async def read_order_by_id(
        self,
        symbol: str,
        *,
        order_id: str,
        order_filter: OrderFilter,
        terminal_status: str | None = None,
    ) -> ExchangeOrder | None: ...


class BybitTradingGateway(Protocol):
    """Command side: order submission, amendment, cancellation, recovery reads."""

    async def submit(self, order: SpotOrderRequest) -> SubmissionAck:
        """Submit an order; `order_link_id` idempotency must be preserved."""
        ...

    async def amend(
        self,
        *,
        order_link_id: str,
        symbol: str,
        qty: Decimal | None = None,
        price: Decimal | None = None,
    ) -> SubmissionAck:
        """Amend an open order (only supported changes, spec §4.2).

        `qty`/`price` = None означают «не изменять»; передаётся хотя бы одно.
        """
        ...

    async def cancel(
        self,
        order_id: str | None,
        order_link_id: str | None,
        symbol: str,
        *,
        order_filter: OrderFilter = OrderFilter.ORDER,
    ) -> SubmissionAck:
        """Cancel by exchange id or client id (at least one must be given)."""
        ...

    async def open_orders(self, symbol: str) -> list[ExchangeOrder]:
        """Currently open exchange orders (reconciliation source)."""
        ...

    async def order_history(
        self, symbol: str, *, limit: int = 50, cursor: str | None = None
    ) -> tuple[list[ExchangeOrder], str | None]:
        """Завершённые/исторические заявки; `(page, nextPageCursor)` для paging.

        Reconciliation source (spec §8.3–8.4): сверка после рестарта и разрешение
        UNKNOWN_SUBMISSION по `orderLinkId`. `None` курсор — последняя страница.
        """
        ...

    async def executions(self, symbol: str, since_ms: int | None = None) -> list[Fill]:
        """Execution history; `exec_id` deduplicates replays."""
        ...


class BybitAccountGateway(Protocol):
    """Private read-only account data."""

    async def balances(self) -> list[AssetBalance]:
        """Free/locked balances of all assets."""
        ...

    async def fee_rate(self, symbol: str) -> FeeRate:
        """Maker/taker fee rates for the symbol."""
        ...


class SpotExitManager(Protocol):
    """Управление защитой входа (TP/SL) после его исполнения.

    Штатный путь (ADR-0002): лимитный вход с прикреплёнными TP/SL; защита
    после Market Buy — только отдельным tpslOrder после подтверждения fill.
    """

    async def protect_entry(
        self,
        entry_id: str,
        stop_price: Decimal,
        take_profit_price: Decimal | None,
    ) -> ProtectionStatus:
        """Attach/place protective orders for the entry; confirm they exist."""
        ...

    async def reconcile_protection(self, entry_id: str) -> ProtectionStatus:
        """Re-check the protection state from the exchange (after restarts)."""
        ...
