"""Latest actual projection measurement shared by the worker and API processes."""

from datetime import datetime

from sqlalchemy import Boolean, CheckConstraint, DateTime, Float, Integer
from sqlalchemy.orm import Mapped, mapped_column

from src.db.base import Base


class ContextObservationRecord(Base):
    __tablename__ = "context_observations"
    __table_args__ = (
        CheckConstraint("id = 1", name="ck_context_observation_singleton"),
        CheckConstraint(
            "duration_seconds >= 0 AND duration_seconds < 'Infinity'::float8",
            name="ck_context_observation_duration",
        ),
    )

    id: Mapped[int] = mapped_column(
        Integer,
        primary_key=True,
        autoincrement=False,
        doc="Singleton key.",
        comment="Latest projection observation, key 1.",
    )
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        doc="Pass start UTC.",
        comment="Actual projection start UTC.",
    )
    finished_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        doc="Observation UTC.",
        comment="Actual projection finish UTC.",
    )
    duration_seconds: Mapped[float] = mapped_column(
        Float(53),
        doc="Monotonic elapsed seconds.",
        comment="Measured elapsed seconds, including failed passes.",
    )
    succeeded: Mapped[bool] = mapped_column(
        Boolean,
        doc="Pass completed successfully.",
        comment="False for failure or lost lease.",
    )

    def __repr__(self) -> str:
        return f"<ContextObservationRecord(succeeded={self.succeeded})>"
