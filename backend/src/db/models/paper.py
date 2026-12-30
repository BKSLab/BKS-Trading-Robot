"""Durable authoritative paper account, separate from the trading read model."""

from datetime import datetime
from typing import Any

from sqlalchemy import BigInteger, CheckConstraint, DateTime, Integer, String
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from src.db.base import Base


class PaperStateRecord(Base):
    __tablename__ = "paper_execution_state"
    __table_args__ = (
        CheckConstraint("environment = 'paper'", name="ck_paper_state_environment"),
        CheckConstraint("revision > 0", name="ck_paper_state_revision"),
        CheckConstraint("schema_version > 0", name="ck_paper_state_schema_version"),
        CheckConstraint(
            "octet_length(snapshot::text) <= 9437184", name="ck_paper_state_snapshot_size"
        ),
    )

    environment: Mapped[str] = mapped_column(
        String(8), primary_key=True, doc="Среда счёта.", comment="Только локальный paper-счёт."
    )
    revision: Mapped[int] = mapped_column(
        BigInteger, doc="Версия записи.", comment="CAS защита от устаревшего владельца счёта."
    )
    schema_version: Mapped[int] = mapped_column(
        Integer, doc="Версия снимка.", comment="Неизвестный формат блокирует восстановление."
    )
    snapshot: Mapped[dict[str, Any]] = mapped_column(
        JSONB, doc="Полный снимок.", comment="Балансы, заявки, fills и израсходованная ликвидность."
    )
    snapshot_sha256: Mapped[str] = mapped_column(
        String(64), doc="Контрольная сумма.", comment="SHA256 канонического JSON без float."
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), doc="Время фиксации.", comment="UTC durable paper mutation."
    )

    def __repr__(self) -> str:
        return f"<PaperStateRecord(environment={self.environment!r}, revision={self.revision})>"
