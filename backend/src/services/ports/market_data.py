"""Порты хранения рыночных данных (T1.5).

Контракты, которым следуют реализации в
`src/infrastructure/persistence/repositories/`. Дедупликация свечей —
ответственность реализации: повторный backfill и повторная запись закрытой
свечи из WS не должны создавать дубликатов по (symbol, interval, open_time).
"""

from collections.abc import Sequence
from datetime import datetime
from typing import Protocol, runtime_checkable

from src.domain.market.models import Candle, OrderBookMetrics


@runtime_checkable
class CandleRepository(Protocol):
    """Хранение OHLCV-свечей."""

    async def save_candles(self, candles: Sequence[Candle], *, commit: bool = True) -> int:
        """Идемпотентно сохранить свечи; вернуть число обработанных записей."""
        ...

    async def get_candles(
        self,
        symbol: str,
        interval: str,
        start: datetime,
        end: datetime,
        *,
        limit: int = 1000,
    ) -> list[Candle]:
        """Свечи в [start, end) по возрастанию open_time."""
        ...

    async def get_latest_open_time(self, symbol: str, interval: str) -> datetime | None:
        """Время открытия самой свежей сохранённой свечи (точка resume)."""
        ...


@runtime_checkable
class OrderBookMetricsRepository(Protocol):
    """Хранение агрегированных метрик стакана с retention-политикой."""

    async def save_metrics(
        self, metrics: Sequence[OrderBookMetrics], *, commit: bool = True
    ) -> int:
        """Сохранить записи метрик; вернуть число вставленных строк."""
        ...

    async def delete_older_than(self, cutoff: datetime) -> int:
        """Удалить записи старше cutoff (UTC); вернуть число удалённых строк."""
        ...
