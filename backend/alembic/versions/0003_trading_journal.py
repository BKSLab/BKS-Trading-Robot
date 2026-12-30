"""Trading journal persistence tables: intents, orders, fills, cycles (T2.5).

DDL only; reconciler и seed живут в отдельных операционных командах.
Сущности строго разделены (спека §7): `order_intents` (до сетевого вызова),
`exchange_orders` (1→1 по orderLinkId после ACK), `fills` (execId глобально
уникален). `trade_cycles` ссылается на fills JSONB-массивами; `risk_events` —
журнал отказов риск-менеджера; `trading_audit` — аудит торговых команд.

Revision ID: 0003_trading_journal
Revises: 0002_market_data
Create Date: 2026-10-14

"""
from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

# revision identifiers, used by Alembic.
revision: str = "0003_trading_journal"
down_revision: str | None = "0002_market_data"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_NUMERIC = sa.Numeric(38, 18)


def upgrade() -> None:
    op.create_table(
        "order_intents",
        sa.Column(
            "intent_id",
            sa.String(length=64),
            nullable=False,
            comment="Внутренний id намерения платформы.",
        ),
        sa.Column(
            "order_link_id",
            sa.String(length=36),
            nullable=False,
            comment="orderLinkId: клиентский ключ идемпотентности, до 36 символов.",
        ),
        sa.Column(
            "symbol",
            sa.String(length=20),
            nullable=False,
            comment="Символ инструмента, напр. BTCUSDT.",
        ),
        sa.Column("side", sa.String(length=8), nullable=False, comment="Сторона ордера."),
        sa.Column(
            "order_type",
            sa.String(length=10),
            nullable=False,
            comment="Тип ордера (Limit/Market).",
        ),
        sa.Column("qty", _NUMERIC, nullable=False, comment="Объём в базовой валюте."),
        sa.Column(
            "price",
            _NUMERIC,
            nullable=True,
            comment="Лимитная цена; NULL для Market.",
        ),
        sa.Column(
            "time_in_force",
            sa.String(length=10),
            nullable=False,
            comment="Time in force (GTC/IOC/FOK).",
        ),
        sa.Column(
            "order_filter",
            sa.String(length=20),
            nullable=False,
            comment="Bybit orderFilter (Order/tpslOrder/StopOrder).",
        ),
        sa.Column(
            "take_profit",
            _NUMERIC,
            nullable=True,
            comment="Триггер take-profit; NULL если не задан.",
        ),
        sa.Column(
            "stop_loss",
            _NUMERIC,
            nullable=True,
            comment="Триггер stop-loss; NULL если не задан.",
        ),
        sa.Column(
            "tp_order_type",
            sa.String(length=10),
            nullable=True,
            comment="Тип TP-ордера (Market/Limit); NULL если не задан.",
        ),
        sa.Column(
            "sl_order_type",
            sa.String(length=10),
            nullable=True,
            comment="Тип SL-ордера (Market/Limit); NULL если не задан.",
        ),
        sa.Column(
            "tp_limit_price",
            _NUMERIC,
            nullable=True,
            comment="Лимитная цена TP-ордера; NULL если не задан.",
        ),
        sa.Column(
            "sl_limit_price",
            _NUMERIC,
            nullable=True,
            comment="Лимитная цена SL-ордера; NULL если не задан.",
        ),
        sa.Column(
            "status",
            sa.String(length=30),
            nullable=False,
            comment="Внутренний статус жизненного цикла (PENDING_SUBMISSION и т.д.).",
        ),
        sa.Column(
            "correlation_id",
            sa.String(length=64),
            nullable=True,
            comment="Trace id операции; NULL если не задан.",
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            comment="Время создания намерения (UTC).",
        ),
        sa.PrimaryKeyConstraint("intent_id"),
        sa.UniqueConstraint("order_link_id", name="uq_order_intents_order_link_id"),
    )
    # Reconciler ищет зависшие/неподтверждённые намерения по статусу.
    op.create_index("ix_order_intents_status", "order_intents", ["status"])

    op.create_table(
        "exchange_orders",
        sa.Column(
            "order_link_id",
            sa.String(length=36),
            nullable=False,
            comment="orderLinkId намерения; PK и FK на order_intents.",
        ),
        sa.Column(
            "order_id",
            sa.String(length=64),
            nullable=True,
            comment="Биржевой orderId; NULL до подтверждения биржей.",
        ),
        sa.Column(
            "symbol",
            sa.String(length=20),
            nullable=False,
            comment="Символ инструмента, напр. BTCUSDT.",
        ),
        sa.Column("side", sa.String(length=8), nullable=False, comment="Сторона ордера."),
        sa.Column(
            "order_type",
            sa.String(length=10),
            nullable=False,
            comment="Тип ордера (Limit/Market).",
        ),
        sa.Column("qty", _NUMERIC, nullable=False, comment="Объём в базовой валюте."),
        sa.Column(
            "price",
            _NUMERIC,
            nullable=True,
            comment="Лимитная цена; NULL для Market.",
        ),
        sa.Column(
            "filled_qty",
            _NUMERIC,
            nullable=False,
            comment="Исполненный объём (только подтверждённый).",
        ),
        sa.Column(
            "avg_fill_price",
            _NUMERIC,
            nullable=True,
            comment="Средняя цена исполнения; NULL пока нет fills.",
        ),
        sa.Column(
            "status",
            sa.String(length=30),
            nullable=False,
            comment="Внутренний статус жизненного цикла.",
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            comment="Время появления заявки (UTC).",
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            comment="Время последнего обновления заявки (UTC).",
        ),
        sa.ForeignKeyConstraint(
            ["order_link_id"],
            ["order_intents.order_link_id"],
        ),
        sa.PrimaryKeyConstraint("order_link_id"),
        sa.UniqueConstraint("order_id", name="uq_exchange_orders_order_id"),
    )

    op.create_table(
        "fills",
        sa.Column(
            "exec_id",
            sa.String(length=64),
            nullable=False,
            comment="Bybit execId; глобально уникален, ключ дедупликации.",
        ),
        sa.Column(
            "order_id",
            sa.String(length=64),
            nullable=True,
            comment="Биржевой orderId; NULL если неизвестен.",
        ),
        sa.Column(
            "order_link_id",
            sa.String(length=36),
            nullable=True,
            comment="orderLinkId заявки; NULL если неизвестен.",
        ),
        sa.Column(
            "symbol",
            sa.String(length=20),
            nullable=False,
            comment="Символ инструмента, напр. BTCUSDT.",
        ),
        sa.Column("side", sa.String(length=8), nullable=False, comment="Сторона ордера."),
        sa.Column("price", _NUMERIC, nullable=False, comment="Цена исполнения."),
        sa.Column(
            "qty",
            _NUMERIC,
            nullable=False,
            comment="Исполненный объём в базовой валюте.",
        ),
        sa.Column("fee", _NUMERIC, nullable=False, comment="Комиссия в валюте fee_asset."),
        sa.Column(
            "fee_asset",
            sa.String(length=20),
            nullable=False,
            comment="Валюта комиссии, напр. USDT.",
        ),
        sa.Column(
            "is_maker",
            sa.Boolean(),
            nullable=True,
            comment="True если исполнение мейкерское; NULL если неизвестно.",
        ),
        sa.Column(
            "exchange_time",
            sa.DateTime(timezone=True),
            nullable=False,
            comment="Время исполнения по данным биржи (UTC).",
        ),
        sa.Column(
            "observed_at",
            sa.DateTime(timezone=True),
            nullable=False,
            comment="Время получения события платформой (UTC).",
        ),
        sa.PrimaryKeyConstraint("exec_id"),
    )
    op.create_index("ix_fills_order_link_id", "fills", ["order_link_id"])
    op.create_index("ix_fills_exchange_time", "fills", ["exchange_time"])

    op.create_table(
        "trade_cycles",
        sa.Column(
            "trade_cycle_id",
            sa.String(length=64),
            nullable=False,
            comment="Внутренний id торговой сделки.",
        ),
        sa.Column(
            "symbol",
            sa.String(length=20),
            nullable=False,
            comment="Символ инструмента, напр. BTCUSDT.",
        ),
        sa.Column(
            "side",
            sa.String(length=8),
            nullable=False,
            comment="Сторона входа (Buy/Sell).",
        ),
        sa.Column(
            "entry_fill_ids",
            JSONB,
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
            comment="exec_id входных fills сделки (JSONB-массив).",
        ),
        sa.Column(
            "exit_fill_ids",
            JSONB,
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
            comment="exec_id выходных fills сделки (JSONB-массив).",
        ),
        sa.Column(
            "fees_total",
            _NUMERIC,
            nullable=False,
            comment="Суммарная комиссия сделки.",
        ),
        sa.Column(
            "realized_pnl",
            _NUMERIC,
            nullable=True,
            comment="Реализованный PnL; NULL пока сделка открыта.",
        ),
        sa.Column(
            "status",
            sa.String(length=20),
            nullable=False,
            comment="Статус сделки (OPEN/CLOSED).",
        ),
        sa.Column(
            "opened_at",
            sa.DateTime(timezone=True),
            nullable=False,
            comment="Время открытия сделки (UTC).",
        ),
        sa.Column(
            "closed_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="Время закрытия сделки (UTC); NULL пока открыта.",
        ),
        sa.PrimaryKeyConstraint("trade_cycle_id"),
    )

    op.create_table(
        "risk_events",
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
            nullable=True,
            comment="Символ инструмента; NULL если отказ не привязан к символу.",
        ),
        sa.Column(
            "reason",
            sa.String(length=255),
            nullable=False,
            comment="Причина отказа (безопасное сообщение, без секретов).",
        ),
        sa.Column(
            "context",
            JSONB,
            nullable=True,
            comment="Контекст проверки (лимиты, балансы) в JSON; NULL если пуст.",
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            comment="Время отказа (UTC).",
        ),
        sa.PrimaryKeyConstraint("id"),
    )
    # Записи только добавляются; индекс под выборку последних отказов.
    op.create_index("ix_risk_events_created_at", "risk_events", ["created_at"])

    op.create_table(
        "trading_audit",
        sa.Column(
            "id",
            sa.BigInteger(),
            sa.Identity(),
            nullable=False,
            comment="Суррогатный ключ записи.",
        ),
        sa.Column(
            "actor",
            sa.String(length=64),
            nullable=False,
            comment="Инициатор команды (user:<id>, api, system, reconciler).",
        ),
        sa.Column(
            "action",
            sa.String(length=64),
            nullable=False,
            comment="Тип команды (place_order, cancel_order, cancel_all и т.д.).",
        ),
        sa.Column(
            "payload",
            JSONB,
            nullable=True,
            comment="Параметры команды в JSON (без секретов и подписей).",
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            comment="Время команды (UTC).",
        ),
        sa.PrimaryKeyConstraint("id"),
    )
    # Записи только добавляются; индекс под выборку последних команд.
    op.create_index("ix_trading_audit_created_at", "trading_audit", ["created_at"])


def downgrade() -> None:
    op.drop_index("ix_trading_audit_created_at", table_name="trading_audit")
    op.drop_table("trading_audit")
    op.drop_index("ix_risk_events_created_at", table_name="risk_events")
    op.drop_table("risk_events")
    op.drop_table("trade_cycles")
    op.drop_index("ix_fills_exchange_time", table_name="fills")
    op.drop_index("ix_fills_order_link_id", table_name="fills")
    op.drop_table("fills")
    op.drop_table("exchange_orders")
    op.drop_index("ix_order_intents_status", table_name="order_intents")
    op.drop_table("order_intents")
