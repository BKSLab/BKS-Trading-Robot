"""Durable-журнал сырых событий приватного WS Bybit (T2.3, spec §5.3).

Одна запись — одно событие `order`/`execution`/`wallet` с уникальным ключом
дедупликации (fill — `execId`, order — orderId+updatedTime, wallet — хеш
payload + время биржи). Событие вставляется ДО обработки, `processed_at`
ставится после; рестарт между приёмом и обработкой восстанавливается
докруткой строк с `processed_at IS NULL`.

Revision ID: 0004_private_stream_events
Revises: 0003_trading_journal
Create Date: 2026-11-20

"""
from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

# revision identifiers, used by Alembic.
revision: str = "0004_private_stream_events"
down_revision: str | None = "0003_trading_journal"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "private_stream_events",
        sa.Column(
            "event_key",
            sa.String(length=128),
            nullable=False,
            comment="Ключ дедупликации события (execId / orderId+updatedTime / хеш wallet).",
        ),
        sa.Column(
            "topic",
            sa.String(length=16),
            nullable=False,
            comment="Тип события: order/execution/wallet.",
        ),
        sa.Column(
            "payload",
            JSONB,
            nullable=False,
            comment="Сырой payload элемента события.",
        ),
        sa.Column(
            "received_at",
            sa.DateTime(timezone=True),
            nullable=False,
            comment="Время получения события платформой (UTC).",
        ),
        sa.Column(
            "processed_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="Время обработки (UTC); NULL — ещё не обработано.",
        ),
        sa.PrimaryKeyConstraint("event_key"),
    )
    # Точка входа восстановления: незакрытые события после рестарта.
    op.create_index(
        "ix_private_stream_events_processed_at",
        "private_stream_events",
        ["processed_at"],
    )


def downgrade() -> None:
    op.drop_index(
        "ix_private_stream_events_processed_at", table_name="private_stream_events"
    )
    op.drop_table("private_stream_events")
