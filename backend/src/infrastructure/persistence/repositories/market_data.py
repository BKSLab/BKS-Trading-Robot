"""Реализации репозиториев рыночных данных (порты — services/ports/market_data.py).

Дедупликация свечей достигается INSERT ... ON CONFLICT по естественному ключу
(symbol, interval, open_time): повторный backfill обновляет OHLCV существующей
строки, а не плодит дубликаты. Ошибки БД перехватываются, сессия откачивается,
наружу уходит RepositoryError.
"""

import logging
from collections.abc import Sequence
from datetime import datetime
from itertools import batched

from sqlalchemy import delete, func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from src.db.models import CandleRecord, OrderBookMetricsRecord
from src.domain.market.models import Candle, OrderBookMetrics
from src.exceptions import RepositoryError
from src.services.ports.market_data import (
    CandleRepository as CandleRepositoryPort,
)
from src.services.ports.market_data import (
    OrderBookMetricsRepository as OrderBookMetricsRepositoryPort,
)

logger = logging.getLogger(__name__)


def _candle_values(candle: Candle) -> dict[str, object]:
    """Domain Candle -> колонки CandleRecord."""
    return {
        "symbol": candle.symbol,
        "interval": candle.interval,
        "open_time": candle.open_time,
        "open": candle.open,
        "high": candle.high,
        "low": candle.low,
        "close": candle.close,
        "volume": candle.volume,
        "turnover": candle.turnover,
        "is_closed": candle.is_closed,
    }


def _metrics_values(metrics: OrderBookMetrics) -> dict[str, object]:
    """Domain OrderBookMetrics -> колонки OrderBookMetricsRecord."""
    return {
        "symbol": metrics.symbol,
        "received_at": metrics.received_at,
        "best_bid_price": metrics.best_bid_price,
        "best_ask_price": metrics.best_ask_price,
        "mid_price": metrics.mid_price,
        "spread_bps": metrics.spread_bps,
        "imbalance": metrics.imbalance,
        "update_id": metrics.update_id,
    }


def _row_to_candle(row: CandleRecord) -> Candle:
    """CandleRecord -> доменная модель (turnover не бывает None у сохранённых)."""
    return Candle(
        symbol=row.symbol,
        interval=row.interval,
        open_time=row.open_time,
        open=row.open,
        high=row.high,
        low=row.low,
        close=row.close,
        volume=row.volume,
        turnover=row.turnover,
        is_closed=row.is_closed,
    )


class CandleRepository(CandleRepositoryPort):
    """Хранение OHLCV-свечей с идемпотентным upsert по естественному ключу."""

    SAVE_BATCH_SIZE = 500

    def __init__(self, db_session: AsyncSession) -> None:
        self.db_session = db_session

    async def save_candles(
        self, candles: Sequence[Candle], *, commit: bool = True
    ) -> int:
        """Идемпотентно сохранить свечи; вернуть число обработанных записей.

        Повторная вставка той же свечи обновляет её OHLCV (backfill после WS
        или наоборот), дубликатов не возникает.
        """
        total = 0
        for batch in batched(candles, self.SAVE_BATCH_SIZE):
            stmt = pg_insert(CandleRecord).values([_candle_values(c) for c in batch])
            stmt = stmt.on_conflict_do_update(
                index_elements=["symbol", "interval", "open_time"],
                set_={
                    "open": stmt.excluded.open,
                    "high": stmt.excluded.high,
                    "low": stmt.excluded.low,
                    "close": stmt.excluded.close,
                    "volume": stmt.excluded.volume,
                    "turnover": stmt.excluded.turnover,
                    "is_closed": stmt.excluded.is_closed,
                },
            )
            try:
                await self.db_session.execute(stmt)
            except SQLAlchemyError as error:
                await self.db_session.rollback()
                logger.error(
                    "❌ candles: batch save failed (symbol=%s, rows=%s)",
                    batch[0].symbol,
                    len(batch),
                    exc_info=True,
                )
                raise RepositoryError("Failed to save candles.") from error
            total += len(batch)
            logger.info("💾 candles: upserted %s rows (symbol=%s)", len(batch), batch[0].symbol)
        if commit:
            await self.db_session.commit()
        else:
            await self.db_session.flush()
        return total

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
        stmt = (
            select(CandleRecord)
            .where(
                CandleRecord.symbol == symbol,
                CandleRecord.interval == interval,
                CandleRecord.open_time >= start,
                CandleRecord.open_time < end,
            )
            .order_by(CandleRecord.open_time)
            .limit(limit)
        )
        try:
            rows = (await self.db_session.scalars(stmt)).all()
        except SQLAlchemyError as error:
            logger.error(
                "❌ candles: read failed (symbol=%s, interval=%s)",
                symbol,
                interval,
                exc_info=True,
            )
            raise RepositoryError("Failed to read candles.") from error
        logger.info(
            "📋 candles: fetched %s rows (symbol=%s, interval=%s)",
            len(rows),
            symbol,
            interval,
        )
        return [_row_to_candle(row) for row in rows]

    async def get_latest_open_time(self, symbol: str, interval: str) -> datetime | None:
        """Время открытия самой свежей сохранённой свечи (точка resume)."""
        stmt = select(func.max(CandleRecord.open_time)).where(
            CandleRecord.symbol == symbol,
            CandleRecord.interval == interval,
        )
        try:
            return (await self.db_session.scalar(stmt)) or None
        except SQLAlchemyError as error:
            logger.error(
                "❌ candles: latest open_time failed (symbol=%s, interval=%s)",
                symbol,
                interval,
                exc_info=True,
            )
            raise RepositoryError("Failed to read latest candle time.") from error


class OrderBookMetricsRepository(OrderBookMetricsRepositoryPort):
    """Хранение метрик стакана и выполнение retention-очистки."""

    SAVE_BATCH_SIZE = 500

    def __init__(self, db_session: AsyncSession) -> None:
        self.db_session = db_session

    async def save_metrics(
        self, metrics: Sequence[OrderBookMetrics], *, commit: bool = True
    ) -> int:
        """Сохранить записи метрик; вернуть число вставленных строк."""
        total = 0
        for batch in batched(metrics, self.SAVE_BATCH_SIZE):
            try:
                await self.db_session.execute(
                    pg_insert(OrderBookMetricsRecord),
                    [_metrics_values(item) for item in batch],
                )
            except SQLAlchemyError as error:
                await self.db_session.rollback()
                logger.error(
                    "❌ orderbook_metrics: batch save failed (symbol=%s, rows=%s)",
                    batch[0].symbol,
                    len(batch),
                    exc_info=True,
                )
                raise RepositoryError("Failed to save order book metrics.") from error
            total += len(batch)
            logger.info(
                "💾 orderbook_metrics: inserted %s rows (symbol=%s)",
                len(batch),
                batch[0].symbol,
            )
        if commit:
            await self.db_session.commit()
        else:
            await self.db_session.flush()
        return total

    async def delete_older_than(self, cutoff: datetime) -> int:
        """Удалить записи старше cutoff (UTC); вернуть число удалённых строк."""
        stmt = delete(OrderBookMetricsRecord).where(OrderBookMetricsRecord.received_at < cutoff)
        try:
            result = await self.db_session.execute(stmt)
            await self.db_session.commit()
        except SQLAlchemyError as error:
            await self.db_session.rollback()
            logger.error("❌ orderbook_metrics: retention cleanup failed", exc_info=True)
            raise RepositoryError("Failed to clean up order book metrics.") from error
        deleted = result.rowcount or 0
        if deleted:
            logger.info(
                "🧹 orderbook_metrics: retention removed %s rows older than %s",
                deleted,
                cutoff,
            )
        return deleted

