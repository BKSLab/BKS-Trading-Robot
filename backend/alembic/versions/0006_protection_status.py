"""Durable Spot TP/SL status and observed order protection metadata (T2.8).

DDL only; missing historical protection is verified by the application.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision: str = "0006_protection_status"
down_revision: str | None = "0005_trading_environment"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Добавить снимок проверки защиты и наблюдаемые поля защитных заявок."""
    op.add_column(
        "exchange_orders",
        sa.Column(
            "protection_metadata",
            JSONB,
            nullable=True,
            comment="TP/SL metadata; Decimal сохранены строками, NULL у старых снимков.",
        ),
    )
    op.create_table(
        "protection_status",
        sa.Column(
            "entry_id",
            sa.String(36),
            sa.ForeignKey("order_intents.order_link_id"),
            primary_key=True,
            comment="PK и FK на order_intents.order_link_id.",
        ),
        sa.Column(
            "environment",
            sa.String(8),
            nullable=True,
            comment="paper/demo/testnet/live; NULL учитывается консервативно.",
        ),
        sa.Column(
            "state",
            sa.String(30),
            nullable=False,
            comment="UNPROTECTED/PENDING_CONFIRMATION/PROTECTED.",
        ),
        sa.Column(
            "association_verified",
            sa.Boolean(),
            nullable=False,
            comment="False блокирует новую позицию при ненулевом остатке.",
        ),
        sa.Column(
            "entry_qty",
            sa.Numeric(38, 18),
            nullable=False,
            comment="Объём BUY-входа в базовом активе.",
        ),
        sa.Column(
            "exited_qty",
            sa.Numeric(38, 18),
            nullable=False,
            comment="Объём выхода в базовом активе; произвольные SELL не учитываются.",
        ),
        sa.Column(
            "checked_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="UTC; NULL пока проверка не выполнялась.",
        ),
        sa.Column(
            "payload",
            JSONB,
            nullable=False,
            comment="Сериализованный typed ProtectionStatus, Decimal сохранены строками.",
        ),
    )
    op.create_index(
        "ix_protection_status_outstanding_environment",
        "protection_status",
        ["environment"],
        postgresql_where=sa.text(
            "entry_qty > exited_qty AND (state != 'PROTECTED' OR association_verified IS false)"
        ),
    )
    op.create_index(
        "ix_order_intents_environment_side",
        "order_intents",
        ["environment", "side"],
    )
    op.create_index(
        "ix_trade_cycles_closed_entry_fill_ids",
        "trade_cycles",
        ["entry_fill_ids"],
        postgresql_using="gin",
        postgresql_where=sa.text("status = 'CLOSED'"),
    )


def downgrade() -> None:
    """Удалить хранение проверки, сохранив остальной торговый журнал."""
    op.drop_index("ix_trade_cycles_closed_entry_fill_ids", table_name="trade_cycles")
    op.drop_index("ix_order_intents_environment_side", table_name="order_intents")
    op.drop_index("ix_protection_status_outstanding_environment", table_name="protection_status")
    op.drop_table("protection_status")
    op.drop_column("exchange_orders", "protection_metadata")
