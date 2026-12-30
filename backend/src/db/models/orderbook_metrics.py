"""ORM-модель агрегированных метрик стакана (T1.5).

Компактная таблица: только производные метрики снимка, без сырых уровней.
Retention-политика — конфигурируемый срок хранения с периодической очисткой
(см. MarketDataSettings); индекс по received_at обслуживает cleanup-DELETE.
"""

from datetime import datetime
from decimal import Decimal

from sqlalchemy import BigInteger, DateTime, Identity, Index, Numeric, String
from sqlalchemy.orm import Mapped, mapped_column

from src.db.base import Base

_NUMERIC = Numeric(38, 18)


class OrderBookMetricsRecord(Base):
    """Агрегированные метрики стакана на момент снимка (не каждый тик)."""

    __tablename__ = "orderbook_metrics"

    __table_args__ = (
        # Cleanup идёт по received_at без фильтра по символу, поэтому индекс —
        # одиночный, а не составной.
        Index("ix_orderbook_metrics_received_at", "received_at"),
    )

    id: Mapped[int] = mapped_column(
        BigInteger,
        Identity(),
        primary_key=True,
        doc="Суррогатный ключ записи.",
        comment="Суррогатный ключ записи.",
    )
    symbol: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
        doc="Унифицированный символ инструмента.",
        comment="Символ инструмента, напр. BTCUSDT.",
    )
    received_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        doc="Время получения снимка платформой (UTC).",
        comment="Время получения снимка (UTC); по этой колонке работает retention.",
    )
    best_bid_price: Mapped[Decimal | None] = mapped_column(
        _NUMERIC,
        nullable=True,
        doc="Лучший биды на момент снимка.",
        comment="Лучший биды на момент снимка; NULL при пустой стороне.",
    )
    best_ask_price: Mapped[Decimal | None] = mapped_column(
        _NUMERIC,
        nullable=True,
        doc="Лучший аск на момент снимка.",
        comment="Лучший аск на момент снимка; NULL при пустой стороне.",
    )
    mid_price: Mapped[Decimal | None] = mapped_column(
        _NUMERIC,
        nullable=True,
        doc="Средняя цена (mid).",
        comment="Средняя цена best bid/ask; NULL при пустой стороне.",
    )
    spread_bps: Mapped[Decimal | None] = mapped_column(
        _NUMERIC,
        nullable=True,
        doc="Спред в базисных пунктах от mid.",
        comment="Спред в базисных пунктах от mid; NULL при пустой стороне.",
    )
    imbalance: Mapped[Decimal | None] = mapped_column(
        _NUMERIC,
        nullable=True,
        doc="Дисбаланс объёмов топ-уровней: (bid - ask) / (bid + ask).",
        comment="Дисбаланс объёмов топ-уровней в [-1, 1]; NULL при нулевых объёмах.",
    )
    update_id: Mapped[int | None] = mapped_column(
        BigInteger,
        nullable=True,
        doc="Bybit `u` исходного снимка.",
        comment="Bybit update id исходного снимка.",
    )

    def __repr__(self) -> str:
        return (
            f"<OrderBookMetricsRecord(symbol='{self.symbol}', "
            f"received_at={self.received_at})>"
        )
