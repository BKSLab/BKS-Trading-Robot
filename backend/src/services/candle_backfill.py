"""Backfill исторических свечей через REST с дедупликацией (T1.5).

Сервис забирает OHLCV у market gateway (Bybit REST, пагинация внутри gateway)
и идемпотентно сохраняет через порт CandleRepository: повторный прогон того же
диапазона обновляет существующие строки по (symbol, interval, open_time),
дубликатов не возникает. Resume-точка берётся из хранилища, чтобы не тянуть
уже сохранённую историю повторно.
"""

import asyncio
import logging
from dataclasses import dataclass, field

from src.core.clock import UtcNow, system_utc_now
from src.domain.market.intervals import interval_to_ms
from src.exceptions import BackfillError
from src.services.ports.bybit import BybitMarketGateway
from src.services.ports.market_data import CandleRepository

logger = logging.getLogger(__name__)

# Конкурентность между символами ограничена консервативно: у Bybit публичный
# лимит 600 запросов / 5 с / IP, и бюджет делится с другими потребителями.
_MAX_SYMBOL_CONCURRENCY = 3


@dataclass
class BackfillSummary:
    """Итоги загрузки: число сохранённых свечей по символам и ошибки."""

    saved: dict[str, int] = field(default_factory=dict)
    failures: dict[str, str] = field(default_factory=dict)

    @property
    def total_saved(self) -> int:
        """Суммарное число обработанных свечей."""
        return sum(self.saved.values())


class CandleBackfillService:
    """Историческая загрузка свечей: gateway -> репозиторий (идемпотентно)."""

    def __init__(
        self,
        gateway: BybitMarketGateway,
        candles: CandleRepository,
        *,
        utc_now: UtcNow = system_utc_now,
    ) -> None:
        self._gateway = gateway
        self._candles = candles
        self._utc_now = utc_now
        self._semaphore = asyncio.Semaphore(_MAX_SYMBOL_CONCURRENCY)

    async def backfill_symbol(
        self,
        symbol: str,
        interval: str,
        start_ms: int,
        end_ms: int,
        *,
        resume: bool = True,
    ) -> int:
        """Загрузить свечи символа за [start_ms, end_ms); вернуть число записей.

        При `resume=True` загрузка продолжается после самой свежей сохранённой
        свечи (перекрытие на один интервал — дедупликация это съедает).
        """
        if start_ms >= end_ms:
            raise BackfillError(f"Empty backfill range for {symbol}: {start_ms} >= {end_ms}.")
        effective_start = start_ms
        if resume:
            latest = await self._candles.get_latest_open_time(symbol, interval)
            if latest is not None:
                resume_ms = int(latest.timestamp() * 1000) + interval_to_ms(interval)
                effective_start = max(start_ms, resume_ms)
                if effective_start >= end_ms:
                    logger.info(
                        "✅ backfill %s %s: история уже актуальна (latest=%s)",
                        symbol,
                        interval,
                        latest,
                    )
                    return 0
        async with self._semaphore:
            logger.info(
                "🔍 backfill %s %s: загрузка [%s, %s)",
                symbol,
                interval,
                effective_start,
                end_ms,
            )
            fetched = await self._gateway.candles(symbol, interval, effective_start, end_ms)
        saved = await self._candles.save_candles(fetched)
        logger.info(
            "💾 backfill %s %s: сохранено %s свечей (загружено %s)",
            symbol,
            interval,
            saved,
            len(fetched),
        )
        return saved

    async def backfill_symbols(
        self,
        symbols: list[str],
        interval: str,
        start_ms: int,
        end_ms: int,
        *,
        resume: bool = True,
    ) -> BackfillSummary:
        """Загрузить несколько символов конкурентно; частичный отказ не роняет остальных.

        Исключение поднимается только когда не загрузился ни один символ.
        """
        summary = BackfillSummary()

        async def _one(symbol: str) -> tuple[str, int | Exception]:
            try:
                return symbol, await self.backfill_symbol(
                    symbol, interval, start_ms, end_ms, resume=resume
                )
            except Exception as error:  # собираем ошибки по-символьно
                return symbol, error

        results = await asyncio.gather(*(_one(symbol) for symbol in symbols))
        for symbol, outcome in results:
            if isinstance(outcome, Exception):
                summary.failures[symbol] = str(outcome)
                logger.warning(
                    "⚠️ backfill %s %s: символ пропущен (%s)",
                    symbol,
                    interval,
                    outcome,
                )
            else:
                summary.saved[symbol] = outcome
        if not summary.saved:
            raise BackfillError(
                f"Backfill failed for all symbols: {sorted(summary.failures)}.",
            )
        return summary
