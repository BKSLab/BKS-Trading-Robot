"""Immutable, environment-scoped local mock-analysis journal."""

from datetime import datetime
from typing import Any

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    UniqueConstraint,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from src.db.base import Base


class AnalysisRunRecord(Base):
    __tablename__ = "analysis_runs"
    __table_args__ = (
        UniqueConstraint(
            "environment", "input_hash", "analysis_version", name="uq_analysis_input_version"
        ),
        CheckConstraint(
            "mode = 'mock' AND execution_allowed = false", name="ck_analysis_mock_only"
        ),
        Index("ix_analysis_environment_generated", "environment", "generated_at"),
    )

    analysis_run_id: Mapped[str] = mapped_column(
        String(64), primary_key=True, doc="Analysis id.", comment="Immutable analysis run id."
    )
    snapshot_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("context_snapshots.id"),
        nullable=False,
        doc="Input snapshot.",
        comment="Exact durable input snapshot.",
    )
    environment: Mapped[str] = mapped_column(
        String(8),
        nullable=False,
        doc="Execution environment.",
        comment="Scopes the journal; grants no trading permission.",
    )
    symbol: Mapped[str] = mapped_column(
        String(16), nullable=False, doc="MVP symbol.", comment="BTCUSDT or ETHUSDT."
    )
    mode: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        doc="Analysis mode.",
        comment="mock only until an approved LLM specification.",
    )
    analysis_version: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        doc="Mock contract version.",
        comment="Part of the deduplication key.",
    )
    input_hash: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        doc="Input SHA256.",
        comment="Hash of bounded structured input, including snapshot identity.",
    )
    input_payload: Mapped[dict[str, Any]] = mapped_column(
        JSONB,
        nullable=False,
        doc="Validated input.",
        comment="Bounded structured context; no credential fields.",
    )
    result_payload: Mapped[dict[str, Any]] = mapped_column(
        JSONB,
        nullable=False,
        doc="Validated result.",
        comment="Observation/error only; invalid raw responses are not stored.",
    )
    generated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        doc="Actual generation time.",
        comment="UTC journal creation time.",
    )
    latency_ms: Mapped[int | None] = mapped_column(
        Integer,
        nullable=True,
        doc="Measured latency.",
        comment="Actual elapsed mock-analysis milliseconds, null if unmeasured.",
    )
    error_code: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
        doc="Safe error code.",
        comment="No raw provider errors or bodies.",
    )
    correlation_id: Mapped[str | None] = mapped_column(
        String(128),
        nullable=True,
        doc="HTTP trace id.",
        comment="Connects operator request, run and decision.",
    )
    execution_allowed: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        doc="Trade permission.",
        comment="Always false for this mock contract.",
    )

    def __repr__(self) -> str:
        return f"<AnalysisRunRecord(id={self.analysis_run_id!r}, mode={self.mode!r})>"
