"""Durable DEMO control and idempotent, CAS-versioned autopilot iterations."""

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
from src.domain.autopilot import SCALP_SYMBOLS


class AutopilotControlRecord(Base):
    """One DEMO control; updates fence API requests and background polling."""

    __tablename__ = "autopilot_controls"
    __table_args__ = (
        CheckConstraint("environment = 'demo'", name="ck_autopilot_control_demo"),
        CheckConstraint(
            "status IN ('stopped', 'running', 'paused', 'completed', 'failed')",
            name="ck_autopilot_control_status",
        ),
        CheckConstraint("enabled = (status = 'running')", name="ck_autopilot_control_enabled"),
        CheckConstraint(
            "status <> 'running' OR (run_id IS NOT NULL AND started_at IS NOT NULL)",
            name="ck_autopilot_control_running",
        ),
        CheckConstraint("version >= 0", name="ck_autopilot_control_version"),
        CheckConstraint(
            "max_completed_cycles BETWEEN 1 AND 100", name="ck_autopilot_control_cycles"
        ),
        CheckConstraint(
            "stopped_at IS NULL OR started_at IS NULL OR stopped_at >= started_at",
            name="ck_autopilot_control_times",
        ),
    )

    environment: Mapped[str] = mapped_column(
        String(8), primary_key=True, doc="Environment.", comment="DEMO only, database enforced."
    )
    enabled: Mapped[bool] = mapped_column(
        Boolean, nullable=False, doc="Entry enabled.", comment="False stops new entries only."
    )
    status: Mapped[str] = mapped_column(
        String(16), nullable=False, doc="Control state.", comment="Durable operator control."
    )
    run_id: Mapped[str | None] = mapped_column(
        String(64), nullable=True, doc="Current run.", comment="Changes only on explicit start."
    )
    started_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, doc="Start UTC.", comment="Run budget begins here."
    )
    stopped_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, doc="Stop UTC.", comment="Does not erase open work."
    )
    next_analysis_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        doc="Next analysis UTC.",
        comment="Durable schedule.",
    )
    max_completed_cycles: Mapped[int] = mapped_column(
        Integer, nullable=False, doc="Cycle limit.", comment="Bound for this particular run."
    )
    configuration_hash: Mapped[str | None] = mapped_column(
        String(64), nullable=True, doc="Configuration hash.", comment="Canonical policy SHA256."
    )
    configuration: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, doc="Configuration.", comment="Exact bounded policy without secrets."
    )
    last_error: Mapped[str | None] = mapped_column(
        String(2000), nullable=True, doc="Last safe error.", comment="No raw provider payloads."
    )
    version: Mapped[int] = mapped_column(
        Integer, nullable=False, doc="CAS version.", comment="Increments on every control mutation."
    )

    def __repr__(self) -> str:
        return f"<AutopilotControlRecord(environment={self.environment!r}, status={self.status!r})>"


class AutopilotIterationRecord(Base):
    """Audit for one scheduled analysis and, at most, one execution identity."""

    __tablename__ = "autopilot_iterations"
    __table_args__ = (
        CheckConstraint("environment = 'demo'", name="ck_autopilot_iteration_demo"),
        CheckConstraint(
            f"symbol IN ({', '.join(repr(symbol) for symbol in sorted(SCALP_SYMBOLS))})",
            name="ck_autopilot_iteration_symbol",
        ),
        CheckConstraint(
            "status IN ('scheduled', 'analyzing', 'awaiting_llm', 'validating', "
            "'submitting', 'monitoring', 'completed', 'skipped', 'failed')",
            name="ck_autopilot_iteration_status",
        ),
        CheckConstraint("version >= 0", name="ck_autopilot_iteration_version"),
        CheckConstraint("updated_at >= created_at", name="ck_autopilot_iteration_updated"),
        CheckConstraint(
            "finished_at IS NULL OR finished_at >= created_at",
            name="ck_autopilot_iteration_finished",
        ),
        UniqueConstraint(
            "environment", "idempotency_key", name="uq_autopilot_iteration_idempotency"
        ),
        UniqueConstraint(
            "environment", "symbol", "scheduled_at", name="uq_autopilot_iteration_schedule"
        ),
        UniqueConstraint("environment", "order_intent_id", name="uq_autopilot_iteration_intent"),
        UniqueConstraint("environment", "trade_cycle_id", name="uq_autopilot_iteration_cycle"),
        Index("ix_autopilot_iterations_run_created", "environment", "run_id", "created_at"),
        Index("ix_autopilot_iterations_status", "environment", "status"),
    )

    iteration_id: Mapped[str] = mapped_column(
        String(64), primary_key=True, doc="Iteration id.", comment="Stable audit identity."
    )
    idempotency_key: Mapped[str] = mapped_column(
        String(128),
        nullable=False,
        doc="Polling key.",
        comment="Retries reuse this exact identity.",
    )
    run_id: Mapped[str] = mapped_column(
        String(64), nullable=False, doc="Run id.", comment="History survives a control reset."
    )
    environment: Mapped[str] = mapped_column(
        String(8), nullable=False, doc="Environment.", comment="DEMO only, database enforced."
    )
    symbol: Mapped[str] = mapped_column(
        String(20), nullable=False, doc="Symbol.", comment="Instrument of this scheduled analysis."
    )
    scheduled_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, doc="Scheduled UTC.", comment="Unique time slot."
    )
    status: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        doc="Iteration phase.",
        comment="CAS-protected processing phase.",
    )
    snapshot_id: Mapped[int | None] = mapped_column(
        BigInteger,
        ForeignKey("context_snapshots.id", ondelete="RESTRICT"),
        nullable=True,
        doc="Snapshot id.",
        comment="Append-only exact input link.",
    )
    llm_run_id: Mapped[str | None] = mapped_column(
        String(64),
        ForeignKey("llm_runs.run_id", ondelete="RESTRICT"),
        nullable=True,
        doc="LLM run id.",
        comment="Observation audit link, never an execution permission.",
    )
    decision: Mapped[dict[str, Any] | None] = mapped_column(
        JSONB, nullable=True, doc="LLM decision.", comment="Validated decision at execution review."
    )
    action: Mapped[str | None] = mapped_column(
        String(16), nullable=True, doc="Accepted action.", comment="Coordinator policy result."
    )
    reason_codes: Mapped[list[str]] = mapped_column(
        JSONB, nullable=False, doc="Reason codes.", comment="Safe machine-readable policy audit."
    )
    order_intent_id: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
        doc="Reserved entry intent.",
        comment="May precede journal insertion; immutable once reserved, no FK by design.",
    )
    trade_cycle_id: Mapped[str | None] = mapped_column(
        String(64),
        ForeignKey("trade_cycles.trade_cycle_id", ondelete="RESTRICT"),
        nullable=True,
        doc="Trade cycle id.",
        comment="Actual owned cycle, immutable once linked.",
    )
    proposal: Mapped[dict[str, Any] | None] = mapped_column(
        JSONB,
        nullable=True,
        doc="Execution proposal.",
        comment="Bounded separately validated plan.",
    )
    audit_metadata: Mapped[dict[str, Any]] = mapped_column(
        "metadata",
        JSONB,
        nullable=False,
        doc="Metadata.",
        comment="Safe bounded coordinator facts.",
    )
    error_code: Mapped[str | None] = mapped_column(
        String(100), nullable=True, doc="Error code.", comment="No upstream error bodies."
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        doc="Created UTC.",
        comment="Immutable creation time.",
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        doc="Updated UTC.",
        comment="Last successful mutation.",
    )
    finished_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, doc="Finished UTC.", comment="Terminal audit time."
    )
    version: Mapped[int] = mapped_column(
        Integer, nullable=False, doc="CAS version.", comment="Rejects stale workers after recovery."
    )

    def __repr__(self) -> str:
        return f"<AutopilotIterationRecord(id={self.iteration_id!r}, status={self.status!r})>"
