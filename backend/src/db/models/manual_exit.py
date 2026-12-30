"""Durable explicit paper/demo close commands and cycle allocation."""

from datetime import datetime
from decimal import Decimal

from sqlalchemy import CheckConstraint, DateTime, ForeignKey, Index, Numeric, String, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from src.db.base import Base


class ManualExitCommandRecord(Base):
    __tablename__ = "manual_exit_commands"
    __table_args__ = (
        CheckConstraint("environment IN ('paper', 'demo')", name="ck_manual_exit_execution_mode"),
    )

    command_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    environment: Mapped[str] = mapped_column(String(8), nullable=False)
    cycle_ids: Mapped[list[str]] = mapped_column(JSONB, nullable=False)
    errors: Mapped[dict[str, str]] = mapped_column(JSONB, nullable=False, default=dict)
    actor: Mapped[str] = mapped_column(String(100), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class ManualExitAllocationRecord(Base):
    __tablename__ = "manual_exit_allocations"
    __table_args__ = (
        CheckConstraint("requested_qty > 0", name="ck_manual_exit_positive_qty"),
        CheckConstraint(
            "quantity_step IS NULL OR quantity_step > 0", name="ck_manual_exit_quantity_step"
        ),
        Index(
            "uq_manual_exit_active_cycle",
            "cycle_id",
            unique=True,
            postgresql_where=text("active"),
        ),
        Index("uq_manual_exit_command_cycle", "command_id", "cycle_id", unique=True),
    )

    intent_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("order_intents.intent_id"), primary_key=True
    )
    cycle_id: Mapped[str] = mapped_column(
        String(100), ForeignKey("trade_cycles.trade_cycle_id"), nullable=False
    )
    command_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("manual_exit_commands.command_id"), nullable=False
    )
    requested_qty: Mapped[Decimal] = mapped_column(Numeric(38, 18), nullable=False)
    quantity_step: Mapped[Decimal | None] = mapped_column(Numeric(38, 18), nullable=True)
    active: Mapped[bool] = mapped_column(nullable=False, default=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    released_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
