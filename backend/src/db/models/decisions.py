"""Signals and mandatory no-trade decisions with explicit downstream trace links."""

from datetime import datetime
from typing import Any

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    String,
    UniqueConstraint,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from src.db.base import Base


class SignalRecord(Base):
    __tablename__ = "signals"
    __table_args__ = (UniqueConstraint("analysis_run_id", name="uq_signal_analysis_run"),)

    signal_id: Mapped[str] = mapped_column(
        String(64),
        primary_key=True,
        doc="Observation id.",
        comment="Stable signal id for one analysis run.",
    )
    environment: Mapped[str] = mapped_column(
        String(8), nullable=False, doc="Environment.", comment="Journal environment."
    )
    symbol: Mapped[str] = mapped_column(
        String(16), nullable=False, doc="MVP symbol.", comment="BTCUSDT or ETHUSDT."
    )
    snapshot_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("context_snapshots.id"),
        nullable=False,
        doc="Snapshot id.",
        comment="Exact context provenance.",
    )
    analysis_run_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("analysis_runs.analysis_run_id"),
        nullable=False,
        doc="Analysis run.",
        comment="One signal per mock-analysis run.",
    )
    input_hash: Mapped[str] = mapped_column(
        String(64), nullable=False, doc="Input hash.", comment="Analysis input SHA256."
    )
    observed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        doc="Signal observation time.",
        comment="Actual UTC creation time.",
    )
    analysis_status: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        doc="Observation outcome.",
        comment="Validated analysis status, never a trade side.",
    )

    def __repr__(self) -> str:
        return f"<SignalRecord(id={self.signal_id!r})>"


class DecisionRecord(Base):
    __tablename__ = "decisions"
    __table_args__ = (
        UniqueConstraint("analysis_run_id", name="uq_decision_analysis_run"),
        CheckConstraint(
            "action = 'no_trade' AND execution_allowed = false", name="ck_decision_no_trade_only"
        ),
        Index("ix_decision_environment_created", "environment", "created_at"),
    )

    decision_id: Mapped[str] = mapped_column(
        String(64), primary_key=True, doc="Decision id.", comment="Immutable no-trade decision id."
    )
    signal_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("signals.signal_id"),
        nullable=False,
        doc="Signal id.",
        comment="Observation which caused this decision.",
    )
    snapshot_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("context_snapshots.id"),
        nullable=False,
        doc="Snapshot id.",
        comment="Context provenance.",
    )
    analysis_run_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("analysis_runs.analysis_run_id"),
        nullable=False,
        doc="Analysis run.",
        comment="Reproducible input/output journal reference.",
    )
    environment: Mapped[str] = mapped_column(
        String(8),
        nullable=False,
        doc="Environment.",
        comment="Independent journal per trading environment.",
    )
    symbol: Mapped[str] = mapped_column(
        String(16), nullable=False, doc="Symbol.", comment="MVP instrument."
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        doc="Decision time.",
        comment="Actual UTC decision time.",
    )
    action: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        doc="Refusal action.",
        comment="Only no_trade is supported before strategy approval.",
    )
    strategy_version: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        doc="Stub version.",
        comment="No production strategy is selected.",
    )
    execution_allowed: Mapped[bool] = mapped_column(
        Boolean, nullable=False, doc="Trade permission.", comment="Always false in this contract."
    )
    reason_codes: Mapped[list[str]] = mapped_column(
        JSONB,
        nullable=False,
        doc="Refusal reasons.",
        comment="Structured non-sensitive reason codes.",
    )
    input_hash: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        doc="Analysis input hash.",
        comment="SHA256 for journal reproducibility.",
    )
    trace: Mapped[dict[str, Any]] = mapped_column(
        JSONB,
        nullable=False,
        doc="Execution trace links.",
        comment="Risk/order/fill/PnL links stay empty for no_trade.",
    )
    correlation_id: Mapped[str | None] = mapped_column(
        String(128), nullable=True, doc="Trace id.", comment="Operator request correlation id."
    )

    def __repr__(self) -> str:
        return f"<DecisionRecord(id={self.decision_id!r}, action={self.action!r})>"
