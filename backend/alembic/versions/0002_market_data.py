"""Market data persistence tables: candles and orderbook_metrics (T1.5).

DDL only; backfill/seed живут в отдельных operational-командах.
`candles` дедуплицируется естественным ключом (symbol, interval, open_time);
`orderbook_metrics` — компактные агрегаты с индексом под retention-очистку.

Revision ID: 0002_market_data
Revises: 0001_initial
Create Date: 2026-11-06

"""
from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "0002_market_data"
down_revision: str | None = "0001_initial"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_NUMERIC = sa.Numeric(38, 18)


def upgrade() -> None:
    op.create_table(
        "candles",
        sa.Column(
            "id",
            sa.BigInteger(),
            sa.Identity(),
            nullable=False,
            comment="Суррогатный ключ записи.",
        ),
        sa.Column(
            "symbol",
            sa.String(length=20),
            nullable=False,
            comment="Символ инструмента, напр. BTCUSDT.",
        ),
        sa.Column(
            "interval",
            sa.String(length=10),
            nullable=False,
            comment="Интервал свечи в нотации Bybit.",
        ),
        sa.Column(
            "open_time",
            sa.DateTime(timezone=True),
            nullable=False,
            comment="Время открытия свечи (UTC), часть естественного ключа.",
        ),
        sa.Column("open", _NUMERIC, nullable=False, comment="Цена открытия."),
        sa.Column("high", _NUMERIC, nullable=False, comment="Максимальная цена свечи."),
        sa.Column("low", _NUMERIC, nullable=False, comment="Минимальная цена свечи."),
        sa.Column("close", _NUMERIC, nullable=False, comment="Цена закрытия."),
        sa.Column("volume", _NUMERIC, nullable=False, comment="Объём в базовой валюте."),
        sa.Column(
            "turnover",
            _NUMERIC,
            nullable=True,
            comment="Оборот в котируемой валюте; NULL, если биржа не прислала.",
        ),
        sa.Column(
            "is_closed",
            sa.Boolean(),
            nullable=False,
            comment="True для финализированной свечи.",
        ),
        sa.Column(
            "recorded_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
            comment="Время записи строки в БД.",
        ),
        sa.UniqueConstraint(
            "symbol",
            "interval",
            "open_time",
            name="uq_candles_symbol_interval_open_time",
        ),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_table(
        "orderbook_metrics",
        sa.Column(
            "id",
            sa.BigInteger(),
            sa.Identity(),
            nullable=False,
            comment="Суррогатный ключ записи.",
        ),
        sa.Column(
            "symbol",
            sa.String(length=20),
            nullable=False,
            comment="Символ инструмента, напр. BTCUSDT.",
        ),
        sa.Column(
            "received_at",
            sa.DateTime(timezone=True),
            nullable=False,
            comment="Время получения снимка (UTC); по этой колонке работает retention.",
        ),
        sa.Column(
            "best_bid_price",
            _NUMERIC,
            nullable=True,
            comment="Лучший биды на момент снимка; NULL при пустой стороне.",
        ),
        sa.Column(
            "best_ask_price",
            _NUMERIC,
            nullable=True,
            comment="Лучший аск на момент снимка; NULL при пустой стороне.",
        ),
        sa.Column(
            "mid_price",
            _NUMERIC,
            nullable=True,
            comment="Средняя цена best bid/ask; NULL при пустой стороне.",
        ),
        sa.Column(
            "spread_bps",
            _NUMERIC,
            nullable=True,
            comment="Спред в базисных пунктах от mid; NULL при пустой стороне.",
        ),
        sa.Column(
            "imbalance",
            _NUMERIC,
            nullable=True,
            comment="Дисбаланс объёмов топ-уровней в [-1, 1]; NULL при нулевых объёмах.",
        ),
        sa.Column(
            "update_id",
            sa.BigInteger(),
            nullable=True,
            comment="Bybit update id исходного снимка.",
        ),
        sa.PrimaryKeyConstraint("id"),
    )
    # Cleanup идёт по received_at без фильтра по символу — индекс одиночный.
    op.create_index(
        "ix_orderbook_metrics_received_at",
        "orderbook_metrics",
        ["received_at"],
    )


def downgrade() -> None:
    op.drop_index("ix_orderbook_metrics_received_at", table_name="orderbook_metrics")
    op.drop_table("orderbook_metrics")
    op.drop_table("candles")
