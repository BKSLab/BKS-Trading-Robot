"""Durable LLM queue, validated stage cache and conservative cost reservations."""

from datetime import date, datetime
from decimal import Decimal
from typing import Any

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    Date,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    Numeric,
    String,
    UniqueConstraint,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from src.db.base import Base


class LlmRequestKeyRecord(Base):
    """A stable request identity may alias a content-deduplicated observation run."""

    __tablename__ = "llm_request_keys"
    environment: Mapped[str] = mapped_column(String(8), primary_key=True)
    request_key: Mapped[str] = mapped_column(String(64), primary_key=True)
    run_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("llm_runs.run_id", ondelete="CASCADE"), nullable=False
    )


class LlmRunRecord(Base):
    """A queue item and its bounded validated journal, fenced against stale workers."""

    __tablename__ = "llm_runs"
    __table_args__ = (
        UniqueConstraint(
            "environment", "input_hash", "configuration_hash", name="uq_llm_run_input_config"
        ),
        CheckConstraint("execution_allowed = false", name="ck_llm_run_observation_only"),
        CheckConstraint(
            "status IN ('queued', 'running', 'completed', 'failed')", name="ck_llm_run_status"
        ),
        CheckConstraint("fence >= 0", name="ck_llm_run_fence"),
        Index("ix_llm_runs_environment_requested", "environment", "requested_at"),
        Index("ix_llm_runs_status_lease", "status", "lease_until"),
    )

    run_id: Mapped[str] = mapped_column(
        String(64), primary_key=True, doc="Run id.", comment="Stable LLM journal identity."
    )
    snapshot_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("context_snapshots.id", ondelete="RESTRICT"),
        nullable=False,
        doc="Input snapshot.",
        comment="Durable snapshot underlying the exact LLM input.",
    )
    environment: Mapped[str] = mapped_column(
        String(8), nullable=False, doc="Environment.", comment="Isolated journal environment."
    )
    input_hash: Mapped[str] = mapped_column(
        String(64), nullable=False, doc="Input hash.", comment="SHA256 of canonical exact input."
    )
    configuration_hash: Mapped[str] = mapped_column(
        String(64), nullable=False, doc="Configuration hash.", comment="Prompt and policy identity."
    )
    status: Mapped[str] = mapped_column(
        String(16), nullable=False, doc="Queue status.", comment="Durable processing state."
    )
    requested_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        doc="Requested UTC.",
        comment="Queue ordering time.",
    )
    payload: Mapped[dict[str, Any]] = mapped_column(
        JSONB,
        nullable=False,
        doc="Validated run.",
        comment="Bounded private inputs and stage outputs.",
    )
    execution_allowed: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        doc="Execution permission.",
        comment="Always false, database enforced.",
    )
    lease_owner: Mapped[str | None] = mapped_column(
        String(64), nullable=True, doc="Worker owner.", comment="Current lease holder identity."
    )
    lease_until: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        doc="Lease expiry.",
        comment="Expired work is resumable.",
    )
    fence: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        doc="Fencing token.",
        comment="Increments on each claim.",
    )

    def __repr__(self) -> str:
        return f"<LlmRunRecord(id={self.run_id!r}, status={self.status!r})>"


class LlmStageCacheRecord(Base):
    """Validated output for one exact stage input and immutable prompt identity."""

    __tablename__ = "llm_stage_cache"
    __table_args__ = (Index("ix_llm_stage_cache_expires", "expires_at"),)

    cache_key: Mapped[str] = mapped_column(
        String(64),
        primary_key=True,
        doc="Cache hash.",
        comment="Input, model, prompt and schema hash.",
    )
    output_payload: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, doc="Validated output.", comment="No raw or malformed provider body."
    )
    expires_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        doc="Expiry UTC.",
        comment="Cache reuse ends strictly.",
    )

    def __repr__(self) -> str:
        return f"<LlmStageCacheRecord(key={self.cache_key!r})>"


class LlmReservationRecord(Base):
    """An append-only cost ceiling, reserved before every possible transport attempt."""

    __tablename__ = "llm_reservations"
    __table_args__ = (
        CheckConstraint("reserved_amount > 0", name="ck_llm_reservation_positive"),
        CheckConstraint(
            "actual_amount IS NULL OR actual_amount >= 0", name="ck_llm_reservation_actual"
        ),
        Index("ix_llm_reservations_provider_day", "provider", "currency", "budget_day"),
        Index("ix_llm_reservations_run", "run_id"),
    )

    id: Mapped[int] = mapped_column(
        BigInteger,
        primary_key=True,
        autoincrement=True,
        doc="Reservation id.",
        comment="Attempt id.",
    )
    run_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("llm_runs.run_id", ondelete="RESTRICT"),
        nullable=False,
        doc="Run id.",
        comment="Owner of the cost reservation.",
    )
    provider: Mapped[str] = mapped_column(
        String(100), nullable=False, doc="Provider.", comment="Global daily budget namespace."
    )
    budget_day: Mapped[date] = mapped_column(
        Date, nullable=False, doc="UTC budget day.", comment="Does not reset after process restart."
    )
    prompt_key: Mapped[str] = mapped_column(
        String(32), nullable=False, doc="Prompt key.", comment="Stage that reserved the request."
    )
    model_id: Mapped[str] = mapped_column(
        String(200), nullable=False, doc="Model id.", comment="Resolved model for this attempt."
    )
    currency: Mapped[str] = mapped_column(
        String(3), nullable=False, doc="Budget currency.", comment="Explicit provider currency."
    )
    reserved_amount: Mapped[Decimal] = mapped_column(
        Numeric(20, 8),
        nullable=False,
        doc="Reserved amount.",
        comment="No refund on unknown outcome.",
    )
    actual_amount: Mapped[Decimal | None] = mapped_column(
        Numeric(20, 8),
        nullable=True,
        doc="Reported cost.",
        comment="Null when actual cost is absent.",
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        doc="Created UTC.",
        comment="Reserved before transport.",
    )

    def __repr__(self) -> str:
        return f"<LlmReservationRecord(id={self.id!r}, run={self.run_id!r})>"
