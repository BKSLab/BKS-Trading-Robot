"""Сохранение режима исполнения в торговом журнале (T2.9).

Исторические записи остаются с NULL: режим нельзя восстанавливать догадкой.
Миграция содержит только DDL.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0005_trading_environment"
down_revision: str | None = "0004_private_stream_events"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLES = ("order_intents", "exchange_orders", "fills", "trade_cycles")


def upgrade() -> None:
    """Добавить обратно совместимую маркировку новых записей."""
    for table in _TABLES:
        op.add_column(
            table,
            sa.Column(
                "environment",
                sa.String(8),
                nullable=True,
                comment="paper/demo/testnet/live; NULL у старых записей.",
            ),
        )


def downgrade() -> None:
    """Удалить маркировку среды без изменения торговых данных."""
    for table in reversed(_TABLES):
        op.drop_column(table, "environment")
