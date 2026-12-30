"""Portfolio facts and explicit limits of journal-based performance."""

from datetime import datetime
from decimal import Decimal

from pydantic import BaseModel, Field

from src.domain.common import UtcDatetime, WireDecimal


class ValuedBalance(BaseModel):
    asset: str
    free: WireDecimal
    locked: WireDecimal
    value_usdt: WireDecimal | None
    price_time: UtcDatetime | None
    is_stale: bool


class EquityPoint(BaseModel):
    time: UtcDatetime
    equity_usdt: WireDecimal
    drawdown_pct: WireDecimal = Decimal(0)


class PortfolioSummary(BaseModel):
    """Closed-cycle returns and observed account equity are separate facts."""

    start: UtcDatetime
    end: UtcDatetime
    method: str = "closed_cycles_v1"
    balances: list[ValuedBalance] = Field(default_factory=list)
    equity_usdt: WireDecimal | None = None
    realized_pnl: WireDecimal = Decimal(0)
    fees_paid_usdt: WireDecimal | None = None
    fees_complete: bool = False
    closed_trades: int = 0
    win_rate: WireDecimal | None = None
    average_win: WireDecimal | None = None
    average_loss: WireDecimal | None = None
    profit_factor: WireDecimal | None = None
    equity_curve: list[EquityPoint] = Field(default_factory=list)
    max_drawdown_pct: WireDecimal | None = None
    history_complete: bool = True


class TradingControlState(BaseModel):
    entries_paused: bool = False
    updated_at: datetime | None = None
