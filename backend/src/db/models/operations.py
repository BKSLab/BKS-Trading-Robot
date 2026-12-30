"""Observed equity and durable entry-pause state, scoped to execution mode."""

from datetime import datetime
from decimal import Decimal

from sqlalchemy import CheckConstraint, DateTime, Index, Numeric, String, false
from sqlalchemy.orm import Mapped, mapped_column

from src.db.base import Base
from src.db.models.trading import FillRecord, TradeCycleRecord

Index(
    "ix_trade_cycles_environment_closed", TradeCycleRecord.environment, TradeCycleRecord.closed_at
)
Index("ix_fills_environment_time", FillRecord.environment, FillRecord.exchange_time)


class PortfolioEquityRecord(Base):
    __tablename__ = "portfolio_equity_samples"
    __table_args__ = (
        CheckConstraint("equity_usdt >= 0", name="ck_portfolio_equity_nonnegative"),
        Index("ix_portfolio_equity_mode_time", "environment", "sampled_at"),
    )

    environment: Mapped[str] = mapped_column(
        String(8), primary_key=True, doc="Execution mode.", comment="paper/demo/testnet/live."
    )
    bucket_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        primary_key=True,
        doc="UTC sampling bucket.",
        comment="Unique environment/bucket; never used as observation time.",
    )
    sampled_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        doc="Actual observation UTC.",
        comment="Retains exact valuation time without backdating.",
    )
    equity_usdt: Mapped[Decimal] = mapped_column(
        Numeric(38, 18),
        nullable=False,
        doc="Observed account equity in USDT.",
        comment="Only verified balances with fresh conversion quotes; never reconstructed.",
    )


class TradingControlRecord(Base):
    __tablename__ = "trading_control_state"

    environment: Mapped[str] = mapped_column(
        String(8), primary_key=True, doc="Execution mode.", comment="Independent pause per mode."
    )
    entries_paused: Mapped[bool] = mapped_column(
        nullable=False, doc="Block new BUY submissions.", comment="Does not cancel or sell."
    )
    operator_paused: Mapped[bool] = mapped_column(server_default=false(), nullable=False)
    autopilot_paused: Mapped[bool] = mapped_column(server_default=false(), nullable=False)
    position_pause_iteration_id: Mapped[str | None] = mapped_column(String(64))
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        doc="UTC operator change.",
        comment="Committed atomically with audit.",
    )
