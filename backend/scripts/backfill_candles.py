"""Backfill исторических свечей из Bybit REST в PostgreSQL (T1.5).

Operational-команда (вне Alembic): повторный запуск идемпотентен —
дедупликация по (symbol, interval, open_time) в репозитории.

    cd backend
    python scripts/backfill_candles.py --interval 1 --days 7
    python scripts/backfill_candles.py --symbols BTCUSDT ETHUSDT --since 2026-01-01
"""

import argparse
import asyncio
import logging
import sys
from datetime import UTC, datetime
from pathlib import Path

BACKEND_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BACKEND_ROOT))

import httpx  # noqa: E402
from src.core.logging import setup_logging  # noqa: E402
from src.core.settings import get_settings  # noqa: E402
from src.db.session import async_session_factory  # noqa: E402
from src.infrastructure.bybit.client import BybitHttpClient  # noqa: E402
from src.infrastructure.bybit.rest import BybitRestClient  # noqa: E402
from src.infrastructure.persistence.repositories.market_data import CandleRepository  # noqa: E402
from src.services.candle_backfill import CandleBackfillService  # noqa: E402

logger = logging.getLogger("backfill_candles")


def _parse_args() -> argparse.Namespace:
    """Аргументы командной строки backfill."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--symbols",
        nargs="*",
        default=None,
        help="Символы (по умолчанию — из настроек).",
    )
    parser.add_argument(
        "--interval", default="1", help="Интервал Bybit (по умолчанию 1)."
    )
    parser.add_argument(
        "--days", type=float, default=7.0, help="Глубина истории в сутках (по умолчанию 7)."
    )
    parser.add_argument(
        "--since",
        default=None,
        help="Старт в ISO-формате, напр. 2026-01-01 (перекрывает --days).",
    )
    parser.add_argument(
        "--no-resume",
        action="store_true",
        help="Пропуск сохранённой истории при выборе стартовой точки.",
    )
    return parser.parse_args()


async def main() -> None:
    """Прогнать backfill и вывести итог."""
    setup_logging()
    args = _parse_args()
    settings = get_settings()
    symbols = args.symbols or list(settings.bybit.bybit_tracked_symbols)
    if args.since:
        start_ms = int(datetime.fromisoformat(args.since).replace(tzinfo=UTC).timestamp() * 1000)
    else:
        start_ms = int((datetime.now(UTC).timestamp() - args.days * 86_400) * 1000)
    end_ms = int(datetime.now(UTC).timestamp() * 1000)

    async with httpx.AsyncClient(
        base_url=settings.bybit.environment.rest_base_url,
        timeout=settings.bybit.bybit_http_timeout_seconds,
    ) as http:
        gateway = BybitRestClient(
            BybitHttpClient(http),
            max_kline_pages=settings.bybit.bybit_klines_max_pages,
        )
        async with async_session_factory() as session:
            service = CandleBackfillService(gateway, CandleRepository(session))
            summary = await service.backfill_symbols(
                symbols,
                args.interval,
                start_ms,
                end_ms,
                resume=not args.no_resume,
            )
    logger.info(
        "✅ backfill завершён: сохранено %s свечей, символы=%s, ошибки=%s",
        summary.total_saved,
        sorted(summary.saved),
        summary.failures or "нет",
    )


if __name__ == "__main__":
    asyncio.run(main())
