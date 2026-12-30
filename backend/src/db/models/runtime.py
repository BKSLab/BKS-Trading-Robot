"""Серверные сессии администратора и durable-очередь отправки T2.10."""

from datetime import datetime

from sqlalchemy import DateTime, ForeignKey, Index, String
from sqlalchemy.orm import Mapped, mapped_column

from src.db.base import Base


class AdminSessionRecord(Base):
    """В БД хранится только SHA256 непрозрачного cookie token."""

    __tablename__ = "admin_sessions"
    __table_args__ = (Index("ix_admin_sessions_expires_at", "expires_at"),)

    token_hash: Mapped[str] = mapped_column(
        String(64), primary_key=True, doc="Хеш сессии.", comment="SHA256 случайного cookie token."
    )
    csrf_token: Mapped[str] = mapped_column(
        String(64), doc="CSRF token.", comment="Случайный токен проверки mutation-запросов."
    )
    credential_version: Mapped[str] = mapped_column(
        String(64),
        doc="Версия учётных данных.",
        comment="Хеш конфигурации для отзыва при смене пароля.",
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), doc="Создание сессии.", comment="UTC создания сессии."
    )
    expires_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), doc="Истечение сессии.", comment="Абсолютный срок действия UTC."
    )


class SubmissionOutboxRecord(Base):
    """QUEUED ещё не отправлялся; STARTED никогда не повторяется вслепую."""

    __tablename__ = "submission_outbox"
    __table_args__ = (Index("ix_submission_outbox_state_created_at", "state", "created_at"),)

    intent_id: Mapped[str] = mapped_column(
        ForeignKey("order_intents.intent_id", ondelete="CASCADE"),
        primary_key=True,
        doc="Intent задания.",
        comment="Намерение, созданное одной транзакцией с заданием.",
    )
    state: Mapped[str] = mapped_column(
        String(12),
        doc="Состояние задания.",
        comment="QUEUED/STARTED/DONE; STARTED не переотправляется.",
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), doc="Постановка в очередь.", comment="UTC постановки задания."
    )
    started_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        doc="Начало попытки.",
        comment="UTC durable claim перед единственным POST.",
    )
