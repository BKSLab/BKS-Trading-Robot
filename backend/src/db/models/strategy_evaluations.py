"""Append-only strategy evaluations with durable identities and precise payloads."""

from datetime import date, datetime
from decimal import Decimal

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    Date,
    DateTime,
    Index,
    Numeric,
    String,
    UniqueConstraint,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from src.db.base import Base


class StrategyEvaluationRecord(Base):
    __tablename__ = "strategy_evaluations"
    __table_args__ = (
        UniqueConstraint(
            "strategy_id",
            "symbol",
            "config_hash",
            "data_source",
            "event_key",
            name="uq_strategy_evaluation_event",
        ),
        Index("ix_strategy_evaluations_time", "evaluated_at", "id"),
        Index("ix_strategy_evaluations_symbol_time", "symbol", "evaluated_at", "id"),
        Index("ix_strategy_evaluations_status_time", "status", "evaluated_at", "id"),
        Index(
            "ix_strategy_evaluations_pair_time",
            "strategy_id",
            "symbol",
            "evaluated_at",
            "id",
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    strategy_id: Mapped[str] = mapped_column(String(32))
    symbol: Mapped[str] = mapped_column(String(20))
    evaluated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    status: Mapped[str] = mapped_column(String(24))
    event_key: Mapped[str] = mapped_column(String(180))
    config_hash: Mapped[str] = mapped_column(String(64))
    data_source: Mapped[str] = mapped_column(String(100))
    shadow_all_pairs: Mapped[bool] = mapped_column(Boolean)
    evaluation: Mapped[dict[str, object]] = mapped_column(JSONB)
    provenance: Mapped[dict[str, object]] = mapped_column(JSONB)


class StrategySelectorAttemptRecord(Base):
    __tablename__ = "strategy_selector_attempts"
    __table_args__ = (
        CheckConstraint("reserved_amount > 0", name="ck_strategy_selector_attempt_positive"),
        Index("ix_strategy_selector_attempts_provider_day", "provider", "currency", "budget_day"),
    )

    provider: Mapped[str] = mapped_column(String(32), primary_key=True)
    budget_day: Mapped[date] = mapped_column(Date, primary_key=True)
    slot: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    currency: Mapped[str] = mapped_column(String(3))
    reserved_amount: Mapped[Decimal] = mapped_column(Numeric(20, 8))
