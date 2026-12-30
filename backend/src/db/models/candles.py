"""ORM-модель исторических свечей (T1.5).

Уникальность `(symbol, interval, open_time)` — естественный ключ свечи и основа
дедупликации при повторном backfill / записи закрытых свечей из WS.
"""

from datetime import datetime
from decimal import Decimal

from sqlalchemy import BigInteger, DateTime, Identity, Numeric, String, UniqueConstraint, func
from sqlalchemy.orm import Mapped, mapped_column

from src.db.base import Base

# Единый тип для цен и объёмов: запас целых знаков огромен, 18 дробных знаков
# покрывают и BTC (~2 знака), и дешёвые альткоины (до 8+ знаков у Bybit).
_NUMERIC = Numeric(38, 18)


class CandleRecord(Base):
    """Закрытая или обновляемая OHLCV-свеча одного инструмента и интервала."""

    __tablename__ = "candles"

    __table_args__ = (
        UniqueConstraint(
            "symbol",
            "interval",
            "open_time",
            name="uq_candles_symbol_interval_open_time",
        ),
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
    interval: Mapped[str] = mapped_column(
        String(10),
        nullable=False,
        doc="Интервал свечи в нотации Bybit (1, 5, 60, D, ...).",
        comment="Интервал свечи в нотации Bybit.",
    )
    open_time: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        doc="Время открытия свечи (UTC).",
        comment="Время открытия свечи (UTC), часть естественного ключа.",
    )
    open: Mapped[Decimal] = mapped_column(
        _NUMERIC, nullable=False, doc="Цена открытия.", comment="Цена открытия."
    )
    high: Mapped[Decimal] = mapped_column(
        _NUMERIC, nullable=False, doc="Максимум свечи.", comment="Максимальная цена свечи."
    )
    low: Mapped[Decimal] = mapped_column(
        _NUMERIC, nullable=False, doc="Минимум свечи.", comment="Минимальная цена свечи."
    )
    close: Mapped[Decimal] = mapped_column(
        _NUMERIC, nullable=False, doc="Цена закрытия.", comment="Цена закрытия."
    )
    volume: Mapped[Decimal] = mapped_column(
        _NUMERIC, nullable=False, doc="Объём в базовой валюте.", comment="Объём в базовой валюте."
    )
    turnover: Mapped[Decimal | None] = mapped_column(
        _NUMERIC,
        nullable=True,
        doc="Оборот в котируемой валюте; None, если биржа не прислала.",
        comment="Оборот в котируемой валюте; NULL, если биржа не прислала.",
    )
    is_closed: Mapped[bool] = mapped_column(
        nullable=False,
        doc="True для финализированной свечи (backfill/WS confirm).",
        comment="True для финализированной свечи.",
    )
    recorded_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
        doc="Время записи строки в БД (UTC).",
        comment="Время записи строки в БД.",
    )

    def __repr__(self) -> str:
        return (
            f"<CandleRecord(symbol='{self.symbol}', interval='{self.interval}', "
            f"open_time={self.open_time})>"
        )
