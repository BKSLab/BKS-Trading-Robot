"""ORM-модели торгового журнала (T2.5).

Три сущности строго разделены (спека §7): `order_intents` — намерение платформы,
записывается ДО сетевого вызова; `exchange_orders` — биржевая заявка (1→1 к
намерению по `order_link_id`, появляется после ACK); `fills` — факты исполнения
(1→N к заявке), `exec_id` — платформенный ключ дедупликации. `trade_cycles`
логически объединяет вход, выходы и затраты по массивам fill id (JSONB).
`risk_events` — журнал отказов риск-менеджера; `trading_audit` — аудит команд.
"""

from datetime import datetime
from decimal import Decimal
from typing import Any

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Identity,
    Index,
    Numeric,
    String,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from src.db.base import Base

_NUMERIC = Numeric(38, 18)


class OrderIntentRecord(Base):
    """Намерение платформы: записано в PostgreSQL до сетевого вызова Bybit."""

    __tablename__ = "order_intents"

    environment: Mapped[str | None] = mapped_column(
        String(8),
        nullable=True,
        doc="Режим исполнения.",
        comment="paper/demo/testnet/live; NULL у старых записей.",
    )

    __table_args__ = (
        # Reconciler ищет зависшие/неподтверждённые намерения по статусу.
        Index("ix_order_intents_status", "status"),
        Index("ix_order_intents_environment_side", "environment", "side"),
        CheckConstraint(
            "trigger_price IS NULL OR (trigger_price > 0 AND side = 'Sell' "
            "AND order_type = 'Market' AND order_filter IN ('tpslOrder', 'StopOrder') "
            "AND take_profit IS NULL AND stop_loss IS NULL AND slippage_tolerance IS NULL "
            "AND tp_order_type IS NULL AND sl_order_type IS NULL "
            "AND tp_limit_price IS NULL AND sl_limit_price IS NULL)",
            name="ck_order_intents_native_trigger",
        ),
        CheckConstraint(
            "slippage_tolerance IS NULL OR (slippage_tolerance BETWEEN 0.01 AND 10 "
            "AND order_type = 'Market' AND order_filter = 'Order' "
            "AND take_profit IS NULL AND stop_loss IS NULL "
            "AND tp_order_type IS NULL AND sl_order_type IS NULL "
            "AND tp_limit_price IS NULL AND sl_limit_price IS NULL)",
            name="ck_order_intents_slippage",
        ),
    )

    intent_id: Mapped[str] = mapped_column(
        String(64),
        primary_key=True,
        doc="Внутренний id намерения (PK журнала намерений).",
        comment="Внутренний id намерения платформы.",
    )
    order_link_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        unique=True,
        doc="Клиентский ключ идемпотентности, отправляется в Bybit.",
        comment="orderLinkId: клиентский ключ идемпотентности, до 36 символов.",
    )
    symbol: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
        doc="Символ инструмента.",
        comment="Символ инструмента, напр. BTCUSDT.",
    )
    side: Mapped[str] = mapped_column(
        String(8), nullable=False, doc="Сторона (Buy/Sell).", comment="Сторона ордера."
    )
    order_type: Mapped[str] = mapped_column(
        String(10),
        nullable=False,
        doc="Тип ордера (Limit/Market).",
        comment="Тип ордера (Limit/Market).",
    )
    qty: Mapped[Decimal] = mapped_column(
        _NUMERIC, nullable=False, doc="Объём в базовой валюте.", comment="Объём в базовой валюте."
    )
    trigger_price: Mapped[Decimal | None] = mapped_column(_NUMERIC, nullable=True)
    admission_guard: Mapped[dict[str, Any] | None] = mapped_column(JSONB, nullable=True)
    price: Mapped[Decimal | None] = mapped_column(
        _NUMERIC,
        nullable=True,
        doc="Лимитная цена; NULL для Market.",
        comment="Лимитная цена; NULL для Market.",
    )
    time_in_force: Mapped[str] = mapped_column(
        String(10),
        nullable=False,
        doc="Time in force (GTC/IOC/FOK).",
        comment="Time in force (GTC/IOC/FOK).",
    )
    order_filter: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
        doc="Bybit orderFilter (Order/tpslOrder/StopOrder).",
        comment="Bybit orderFilter (Order/tpslOrder/StopOrder).",
    )
    take_profit: Mapped[Decimal | None] = mapped_column(
        _NUMERIC,
        nullable=True,
        doc="Триггер take-profit; NULL если не задан.",
        comment="Триггер take-profit; NULL если не задан.",
    )
    stop_loss: Mapped[Decimal | None] = mapped_column(
        _NUMERIC,
        nullable=True,
        doc="Триггер stop-loss; NULL если не задан.",
        comment="Триггер stop-loss; NULL если не задан.",
    )
    tp_order_type: Mapped[str | None] = mapped_column(
        String(10),
        nullable=True,
        doc="Тип TP-ордера (Market/Limit); NULL если не задан.",
        comment="Тип TP-ордера (Market/Limit); NULL если не задан.",
    )
    sl_order_type: Mapped[str | None] = mapped_column(
        String(10),
        nullable=True,
        doc="Тип SL-ордера (Market/Limit); NULL если не задан.",
        comment="Тип SL-ордера (Market/Limit); NULL если не задан.",
    )
    tp_limit_price: Mapped[Decimal | None] = mapped_column(
        _NUMERIC,
        nullable=True,
        doc="Лимитная цена TP-ордера; NULL для Market или если не задан.",
        comment="Лимитная цена TP-ордера; NULL если не задан.",
    )
    sl_limit_price: Mapped[Decimal | None] = mapped_column(
        _NUMERIC,
        nullable=True,
        doc="Лимитная цена SL-ордера; NULL для Market или если не задан.",
        comment="Лимитная цена SL-ордера; NULL если не задан.",
    )
    slippage_tolerance: Mapped[Decimal | None] = mapped_column(
        Numeric(4, 2),
        nullable=True,
        doc="Exchange-enforced market slippage percentage; NULL uses exchange default.",
    )
    status: Mapped[str] = mapped_column(
        String(30),
        nullable=False,
        doc="Внутренний статус жизненного цикла.",
        comment="Внутренний статус жизненного цикла (PENDING_SUBMISSION и т.д.).",
    )
    correlation_id: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
        doc="Trace id операции; NULL если не задан.",
        comment="Trace id операции; NULL если не задан.",
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        doc="Время создания намерения (UTC).",
        comment="Время создания намерения (UTC).",
    )

    def __repr__(self) -> str:
        return (
            f"<OrderIntentRecord(intent_id='{self.intent_id}', "
            f"order_link_id='{self.order_link_id}', status='{self.status}')>"
        )


class ExchangeOrderRecord(Base):
    """Биржевая заявка, отражённая из Bybit; 1→1 к намерению по order_link_id."""

    __tablename__ = "exchange_orders"

    environment: Mapped[str | None] = mapped_column(
        String(8),
        nullable=True,
        doc="Режим исполнения.",
        comment="paper/demo/testnet/live; NULL у старых записей.",
    )

    protection_metadata: Mapped[dict[str, Any] | None] = mapped_column(
        JSONB,
        nullable=True,
        doc="Наблюдаемые биржевые поля условных ордеров и нативной TP/SL.",
        comment="TP/SL metadata; Decimal сохранены строками, NULL у старых снимков.",
    )

    order_link_id: Mapped[str] = mapped_column(
        String(36),
        ForeignKey("order_intents.order_link_id"),
        primary_key=True,
        doc="Связь с намерением (тот же orderLinkId).",
        comment="orderLinkId намерения; PK и FK на order_intents.",
    )
    order_id: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
        unique=True,
        doc="Биржевой orderId; NULL до подтверждения биржей.",
        comment="Биржевой orderId; NULL до подтверждения биржей.",
    )
    symbol: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
        doc="Символ инструмента.",
        comment="Символ инструмента, напр. BTCUSDT.",
    )
    side: Mapped[str] = mapped_column(
        String(8), nullable=False, doc="Сторона (Buy/Sell).", comment="Сторона ордера."
    )
    order_type: Mapped[str] = mapped_column(
        String(10),
        nullable=False,
        doc="Тип ордера (Limit/Market).",
        comment="Тип ордера (Limit/Market).",
    )
    qty: Mapped[Decimal] = mapped_column(
        _NUMERIC, nullable=False, doc="Объём в базовой валюте.", comment="Объём в базовой валюте."
    )
    price: Mapped[Decimal | None] = mapped_column(
        _NUMERIC,
        nullable=True,
        doc="Лимитная цена; NULL для Market.",
        comment="Лимитная цена; NULL для Market.",
    )
    filled_qty: Mapped[Decimal] = mapped_column(
        _NUMERIC,
        nullable=False,
        doc="Исполненный объём (только подтверждённый).",
        comment="Исполненный объём (только подтверждённый).",
    )
    avg_fill_price: Mapped[Decimal | None] = mapped_column(
        _NUMERIC,
        nullable=True,
        doc="Средняя цена исполнения; NULL пока нет fills.",
        comment="Средняя цена исполнения; NULL пока нет fills.",
    )
    status: Mapped[str] = mapped_column(
        String(30),
        nullable=False,
        doc="Внутренний статус жизненного цикла.",
        comment="Внутренний статус жизненного цикла.",
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        doc="Время появления заявки (UTC).",
        comment="Время появления заявки (UTC).",
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        doc="Время последнего обновления заявки (UTC).",
        comment="Время последнего обновления заявки (UTC).",
    )

    def __repr__(self) -> str:
        return (
            f"<ExchangeOrderRecord(order_link_id='{self.order_link_id}', "
            f"order_id='{self.order_id}', status='{self.status}')>"
        )


class FillRecord(Base):
    """Факт исполнения; exec_id глобально уникален и ключ дедупликации."""

    __tablename__ = "fills"

    environment: Mapped[str | None] = mapped_column(
        String(8),
        nullable=True,
        doc="Режим исполнения.",
        comment="paper/demo/testnet/live; NULL у старых записей.",
    )

    __table_args__ = (
        Index("ix_fills_order_link_id", "order_link_id"),
        Index("ix_fills_exchange_time", "exchange_time"),
    )

    exec_id: Mapped[str] = mapped_column(
        String(64),
        primary_key=True,
        doc="Bybit execId; платформенный ключ дедупликации.",
        comment="Bybit execId; глобально уникален, ключ дедупликации.",
    )
    order_id: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
        doc="Биржевой orderId; NULL если неизвестен на момент записи.",
        comment="Биржевой orderId; NULL если неизвестен.",
    )
    order_link_id: Mapped[str | None] = mapped_column(
        String(36),
        nullable=True,
        doc="orderLinkId заявки; NULL если неизвестен на момент записи.",
        comment="orderLinkId заявки; NULL если неизвестен.",
    )
    symbol: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
        doc="Символ инструмента.",
        comment="Символ инструмента, напр. BTCUSDT.",
    )
    side: Mapped[str] = mapped_column(
        String(8), nullable=False, doc="Сторона (Buy/Sell).", comment="Сторона ордера."
    )
    price: Mapped[Decimal] = mapped_column(
        _NUMERIC, nullable=False, doc="Цена исполнения.", comment="Цена исполнения."
    )
    qty: Mapped[Decimal] = mapped_column(
        _NUMERIC,
        nullable=False,
        doc="Исполненный объём в базовой валюте.",
        comment="Исполненный объём в базовой валюте.",
    )
    fee: Mapped[Decimal] = mapped_column(
        _NUMERIC,
        nullable=False,
        doc="Комиссия в валюте fee_asset (spot: execFee).",
        comment="Комиссия в валюте fee_asset.",
    )
    fee_asset: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
        doc="Валюта комиссии.",
        comment="Валюта комиссии, напр. USDT.",
    )
    is_maker: Mapped[bool | None] = mapped_column(
        Boolean,
        nullable=True,
        doc="True если исполнение мейкерское; NULL если неизвестно.",
        comment="True если исполнение мейкерское; NULL если неизвестно.",
    )
    exchange_time: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        doc="Время исполнения по данным биржи (UTC).",
        comment="Время исполнения по данным биржи (UTC).",
    )
    observed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        doc="Время получения события платформой (UTC).",
        comment="Время получения события платформой (UTC).",
    )

    def __repr__(self) -> str:
        return f"<FillRecord(exec_id='{self.exec_id}', symbol='{self.symbol}', qty={self.qty})>"


class TradeCycleRecord(Base):
    """Логическая торговая сделка: вход, выходы и затраты."""

    __tablename__ = "trade_cycles"
    __table_args__ = (
        Index(
            "ix_trade_cycles_closed_entry_fill_ids",
            "entry_fill_ids",
            postgresql_using="gin",
            postgresql_where=text("status = 'CLOSED'"),
        ),
    )

    environment: Mapped[str | None] = mapped_column(
        String(8),
        nullable=True,
        doc="Режим исполнения.",
        comment="paper/demo/testnet/live; NULL у старых записей.",
    )

    trade_cycle_id: Mapped[str] = mapped_column(
        String(64),
        primary_key=True,
        doc="Внутренний id торговой сделки.",
        comment="Внутренний id торговой сделки.",
    )
    symbol: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
        doc="Символ инструмента.",
        comment="Символ инструмента, напр. BTCUSDT.",
    )
    side: Mapped[str] = mapped_column(
        String(8),
        nullable=False,
        doc="Сторона входа (Buy/Sell).",
        comment="Сторона входа (Buy/Sell).",
    )
    entry_fill_ids: Mapped[list[str]] = mapped_column(
        JSONB,
        nullable=False,
        server_default=text("'[]'::jsonb"),
        doc="exec_id входных fills сделки.",
        comment="exec_id входных fills сделки (JSONB-массив).",
    )
    exit_fill_ids: Mapped[list[str]] = mapped_column(
        JSONB,
        nullable=False,
        server_default=text("'[]'::jsonb"),
        doc="exec_id выходных fills сделки.",
        comment="exec_id выходных fills сделки (JSONB-массив).",
    )
    fees_total: Mapped[Decimal] = mapped_column(
        _NUMERIC,
        nullable=False,
        doc="Суммарная комиссия сделки в котируемой валюте.",
        comment="Суммарная комиссия сделки.",
    )
    realized_pnl: Mapped[Decimal | None] = mapped_column(
        _NUMERIC,
        nullable=True,
        doc="Реализованный PnL в котируемой валюте; NULL пока сделка открыта.",
        comment="Реализованный PnL; NULL пока сделка открыта.",
    )
    status: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
        doc="Статус сделки (OPEN/CLOSED).",
        comment="Статус сделки (OPEN/CLOSED).",
    )
    opened_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        doc="Время открытия сделки (UTC).",
        comment="Время открытия сделки (UTC).",
    )
    closed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        doc="Время закрытия сделки (UTC); NULL пока открыта.",
        comment="Время закрытия сделки (UTC); NULL пока открыта.",
    )

    def __repr__(self) -> str:
        return (
            f"<TradeCycleRecord(trade_cycle_id='{self.trade_cycle_id}', "
            f"symbol='{self.symbol}', status='{self.status}')>"
        )


class ProtectionRecord(Base):
    """Последняя подтверждённая проверка защиты платформенного BUY-входа."""

    __tablename__ = "protection_status"
    __table_args__ = (
        Index(
            "ix_protection_status_outstanding_environment",
            "environment",
            postgresql_where=text(
                "entry_qty > exited_qty AND (state != 'PROTECTED' OR association_verified IS false)"
            ),
        ),
    )

    entry_id: Mapped[str] = mapped_column(
        String(36),
        ForeignKey("order_intents.order_link_id"),
        primary_key=True,
        doc="orderLinkId входа платформы, чья защита проверялась.",
        comment="PK и FK на order_intents.order_link_id.",
    )
    environment: Mapped[str | None] = mapped_column(
        String(8),
        nullable=True,
        doc="Режим исполнения входа.",
        comment="paper/demo/testnet/live; NULL учитывается консервативно.",
    )
    state: Mapped[str] = mapped_column(
        String(30),
        nullable=False,
        doc="Состояние подтверждения защиты.",
        comment="UNPROTECTED/PENDING_CONFIRMATION/PROTECTED.",
    )
    association_verified: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        doc="Подтверждена ли принадлежность защитных ордеров этому входу.",
        comment="False блокирует новую позицию при ненулевом остатке.",
    )
    entry_qty: Mapped[Decimal] = mapped_column(
        _NUMERIC,
        nullable=False,
        doc="Подтверждённый исполненный объём входа.",
        comment="Объём BUY-входа в базовом активе.",
    )
    exited_qty: Mapped[Decimal] = mapped_column(
        _NUMERIC,
        nullable=False,
        doc="Подтверждённый исполненный объём связанных выходов.",
        comment="Объём выхода в базовом активе; произвольные SELL не учитываются.",
    )
    checked_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        doc="Время фактической проверки защиты.",
        comment="UTC; NULL пока проверка не выполнялась.",
    )
    payload: Mapped[dict[str, Any]] = mapped_column(
        JSONB,
        nullable=False,
        doc="Полный ProtectionStatus для восстановления после рестарта.",
        comment="Сериализованный typed ProtectionStatus, Decimal сохранены строками.",
    )

    def __repr__(self) -> str:
        return f"<ProtectionRecord(entry_id='{self.entry_id}', state='{self.state}')>"


class RiskEventRecord(Base):
    """Журнал отказов риск-менеджера: причина и контекст проверки."""

    __tablename__ = "risk_events"

    __table_args__ = (
        # Записи только добавляются; индекс под выборку последних отказов.
        Index("ix_risk_events_created_at", "created_at"),
    )

    id: Mapped[int] = mapped_column(
        BigInteger,
        Identity(),
        primary_key=True,
        doc="Суррогатный ключ записи.",
        comment="Суррогатный ключ записи.",
    )
    symbol: Mapped[str | None] = mapped_column(
        String(20),
        nullable=True,
        doc="Символ инструмента; NULL если отказ не привязан к символу.",
        comment="Символ инструмента; NULL если отказ не привязан к символу.",
    )
    reason: Mapped[str] = mapped_column(
        String(255),
        nullable=False,
        doc="Причина отказа (безопасное сообщение, без секретов).",
        comment="Причина отказа (безопасное сообщение, без секретов).",
    )
    context: Mapped[dict[str, Any] | None] = mapped_column(
        JSONB,
        nullable=True,
        doc="Контекст проверки (лимиты, балансы) в JSON.",
        comment="Контекст проверки (лимиты, балансы) в JSON; NULL если пуст.",
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        doc="Время отказа (UTC).",
        comment="Время отказа (UTC).",
    )

    def __repr__(self) -> str:
        return f"<RiskEventRecord(id={self.id}, reason='{self.reason}')>"


class TradingAuditRecord(Base):
    """Аудит торговых команд: кто, что и когда инициировал."""

    __tablename__ = "trading_audit"

    __table_args__ = (
        # Записи только добавляются; индекс под выборку последних команд.
        Index("ix_trading_audit_created_at", "created_at"),
    )

    id: Mapped[int] = mapped_column(
        BigInteger,
        Identity(),
        primary_key=True,
        doc="Суррогатный ключ записи.",
        comment="Суррогатный ключ записи.",
    )
    actor: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        doc="Инициатор команды (user:<id>, api, system, reconciler).",
        comment="Инициатор команды (user:<id>, api, system, reconciler).",
    )
    action: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        doc="Тип команды (place_order, cancel_order, cancel_all и т.д.).",
        comment="Тип команды (place_order, cancel_order, cancel_all и т.д.).",
    )
    payload: Mapped[dict[str, Any] | None] = mapped_column(
        JSONB,
        nullable=True,
        doc="Параметры команды в JSON (без секретов и подписей).",
        comment="Параметры команды в JSON (без секретов и подписей).",
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        doc="Время команды (UTC).",
        comment="Время команды (UTC).",
    )

    def __repr__(self) -> str:
        return f"<TradingAuditRecord(id={self.id}, actor='{self.actor}', action='{self.action}')>"


class PrivateStreamEventRecord(Base):
    """Durable-журнал сырых событий приватного WS (T2.3, spec §5.3).

    Каждая запись — одно событие `order`/`execution`/`wallet` с уникальным
    ключом дедупликации (fill — `execId`, order — orderId+updatedTime).
    Событие вставляется ДО обработки; `processed_at` ставится после. Рестарт
    между приёмом и обработкой восстанавливается докруткой строк с
    `processed_at IS NULL`; сырой payload остаётся в `payload` навсегда.
    """

    __tablename__ = "private_stream_events"

    __table_args__ = (
        # Точка входа восстановления: незакрытые события после рестарта.
        Index("ix_private_stream_events_processed_at", "processed_at"),
    )

    event_key: Mapped[str] = mapped_column(
        String(128),
        primary_key=True,
        doc="Ключ дедупликации: execution:{execId} | order:{orderId}:{updatedTime} "
        "| wallet:{ts}:{hash}.",
        comment="Ключ дедупликации события (execId / orderId+updatedTime / хеш wallet).",
    )
    topic: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        doc="Тип события: order/execution/wallet.",
        comment="Тип события: order/execution/wallet.",
    )
    payload: Mapped[dict[str, Any]] = mapped_column(
        JSONB,
        nullable=False,
        doc="Сырой payload элемента события (без секретов — приватный поток не несёт ключей).",
        comment="Сырой payload элемента события.",
    )
    received_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        doc="Время получения события платформой (UTC).",
        comment="Время получения события платформой (UTC).",
    )
    processed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        doc="Время обработки (UTC); NULL — событие ещё не обработано.",
        comment="Время обработки (UTC); NULL — ещё не обработано.",
    )

    def __repr__(self) -> str:
        return f"<PrivateStreamEventRecord(event_key='{self.event_key}', topic='{self.topic}')>"
