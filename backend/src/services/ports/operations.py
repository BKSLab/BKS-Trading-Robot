"""Persistence boundary for portfolio observations and operator commands."""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any, Protocol

from sqlalchemy.ext.asyncio import AsyncSession

from src.domain.common import TradingEnvironment
from src.domain.portfolio import EquityPoint, TradingControlState
from src.domain.trade_details import TradeDetail


@dataclass(frozen=True)
class PortfolioStatistics:
    realized_pnl: Decimal
    closed_trades: int
    wins: int
    losses: int
    win_total: Decimal
    loss_total: Decimal
    fees_usdt: Decimal | None
    fees_complete: bool


class OperationsRepository(Protocol):
    async def trade_facts(self, identifier: str) -> TradeDetail | None: ...

    async def statistics(self, start: datetime, end: datetime) -> PortfolioStatistics: ...

    async def equity_points(
        self, start: datetime, end: datetime, limit: int
    ) -> list[EquityPoint]: ...

    async def save_equity(self, point: EquityPoint, bucket: datetime) -> None: ...

    async def controls(self) -> TradingControlState: ...

    async def set_paused(self, paused: bool, actor: str, now: datetime) -> TradingControlState: ...

    async def set_autopilot_paused(self, paused: bool, now: datetime) -> None: ...

    async def hold_position_pause(self, iteration_id: str, now: datetime) -> None: ...

    async def entry_pause_reason(self) -> str | None: ...

    async def cancel_candidates(self, limit: int) -> list[str]: ...

    async def audit(self, limit: int, offset: int) -> list[dict[str, Any]]: ...

    async def metrics(self, now: datetime) -> dict[str, float | None]: ...


OperationsRepositoryFactory = Callable[[AsyncSession, TradingEnvironment], OperationsRepository]
