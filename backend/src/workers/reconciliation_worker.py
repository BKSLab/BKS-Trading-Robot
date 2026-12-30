"""Reconciliation worker process: `python -m src.workers.reconciliation_worker`.

Отдельный процесс (docker-compose сервис `reconciliation-worker`, T2.7): после
старта выполняет полную сверку журнала с биржей (спека §8.4 — активные
ордера, история, fills, баланс), далее периодически восстанавливает известные
ордера и разрешает UNKNOWN_SUBMISSION (§8.3 — проверка по `orderLinkId`/
истории/fills перед любым повтором). Торговых команд здесь нет: только чтение
через порты и идемпотентная запись журнала тем же репозиторием, что и private stream.

В paper-режиме у платформы нет биржевого счёта: процесс логирует это и
завершается (paper-сверку подключит T2.9).
"""

import asyncio
import logging
from collections.abc import Callable
from contextlib import suppress
from typing import cast

from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.core.clock import UtcNow, system_utc_now
from src.core.logging import setup_logging
from src.core.settings import Settings, TradingMode, get_settings
from src.db.session import async_session_factory
from src.domain.common import TradingEnvironment
from src.exceptions import AppError
from src.infrastructure.bybit.account import BybitAccountClient
from src.infrastructure.bybit.auth import BybitRequestSigner
from src.infrastructure.bybit.client import BybitHttpClient
from src.infrastructure.bybit.orders import BybitOrderClient
from src.infrastructure.bybit.private_clients import execution_signer
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from src.services.ports.bybit import BybitAccountGateway, BybitTradingGateway
from src.services.ports.trading import (
    TradingJournalRepository as TradingJournalRepositoryPort,
)
from src.services.time_sync import VerifiedExchangeClock
from src.services.trading.reconciliation import ReconcileReport, ReconciliationService

logger = logging.getLogger(__name__)

JournalFactory = Callable[[AsyncSession], TradingJournalRepositoryPort]


class ReconciliationWorker:
    """Startup-сверка и периодическое восстановление торгового журнала."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        journal_factory: JournalFactory,
        trading_gateway: BybitTradingGateway,
        account_gateway: BybitAccountGateway,
        symbols: tuple[str, ...],
        *,
        interval_seconds: float,
        environment: TradingEnvironment | None = None,
        startup_reconcile: bool = True,
        utc_now: UtcNow = system_utc_now,
    ) -> None:
        self._session_factory = session_factory
        self._journal_factory = journal_factory
        self._trading_gateway = trading_gateway
        self._account_gateway = account_gateway
        self._symbols = symbols
        self._interval = interval_seconds
        self._environment = environment
        self._startup_reconcile = startup_reconcile
        self._utc_now = utc_now
        self._stopping = False
        self._stop_event = asyncio.Event()
        self.last_report: ReconcileReport | None = None

    async def run_once(self) -> ReconcileReport:
        """Один прогон восстановления всех статусов на свежей сессии БД."""
        async with self._session_factory() as session:
            service = self._service(session)
            report = await service.reconcile_orders()
        self.last_report = report
        return report

    async def startup_reconcile(self) -> ReconcileReport:
        """Полная сверка журнала с биржей, повторяемая при незавершённом старте."""
        async with self._session_factory() as session:
            service = self._service(session)
            report = await service.reconcile_on_startup()
        self.last_report = report
        return report

    async def run(self) -> None:
        """Повторять незавершённую startup-сверку и переживать временные отказы."""
        startup_pending = self._startup_reconcile
        while not self._stopping:
            try:
                if startup_pending:
                    report = await self.startup_reconcile()
                    startup_pending = bool(
                        report.errors or report.unresolved or not report.balance_verified
                    )
                    logger.info(
                        "🔁 Reconciliation worker: startup reconcile "
                        "(pending=%s, orders=%s, fills=%s, unresolved=%s, errors=%s)",
                        startup_pending,
                        report.orders_mirrored,
                        report.fills_appended,
                        report.unresolved,
                        report.errors,
                    )
                if not startup_pending and not self._stopping:
                    report = await self.run_once()
                    logger.info(
                        "🔁 Reconciliation worker: cycle done "
                        "(unknown_resolved=%s, unresolved=%s, errors=%s)",
                        report.unknown_resolved,
                        report.unresolved,
                        report.errors,
                    )
            except (AppError, SQLAlchemyError, OSError) as error:
                logger.error(
                    "❌ Reconciliation worker: cycle failed; retrying (error_type=%s)",
                    type(error).__name__,
                )
            if self._stopping:
                break
            with suppress(TimeoutError):
                await asyncio.wait_for(self._stop_event.wait(), timeout=self._interval)

    async def stop(self) -> None:
        """Остановить цикл после текущей итерации."""
        self._stopping = True
        self._stop_event.set()

    def _service(self, session: AsyncSession) -> ReconciliationService:
        """Собрать ReconciliationService на сессии этого прогона."""
        return ReconciliationService(
            self._trading_gateway,
            self._account_gateway,
            self._journal_factory(session),
            self._symbols,
            environment=self._environment,
            utc_now=self._utc_now,
        )


def _signer_for(
    settings: Settings, *, clock: VerifiedExchangeClock | None = None
) -> BybitRequestSigner:
    """Ключи и подпись строго окружения, заданного trading_mode (ADR-0002)."""
    return execution_signer(settings.bybit, clock=clock)


async def main() -> None:
    setup_logging()
    settings = get_settings()
    if settings.bybit.trading_mode == TradingMode.PAPER:
        # Paper-режим не имеет биржевого счёта: сверять нечего (paper — T2.9).
        logger.info("🔁 Reconciliation worker: paper mode, nothing to do")
        return

    http = BybitHttpClient.for_environment(
        settings.bybit.environment,
        timeout_seconds=settings.bybit.bybit_http_timeout_seconds,
        max_concurrency=settings.bybit.bybit_http_max_concurrency,
    )
    signer = _signer_for(settings, clock=http.exchange_clock)
    worker = ReconciliationWorker(
        async_session_factory,
        TradingJournalRepository,
        BybitOrderClient(http, signer, max_pages=settings.bybit.bybit_private_rest_max_pages),
        BybitAccountClient(http, signer),
        settings.bybit.bybit_tracked_symbols,
        interval_seconds=settings.bybit.bybit_reconciliation_interval_seconds,
        environment=cast(TradingEnvironment, settings.bybit.trading_mode.value),
    )
    logger.info(
        "🔁 Reconciliation worker starting (mode=%s, symbols=%s, interval=%ss)",
        settings.bybit.trading_mode,
        ",".join(settings.bybit.bybit_tracked_symbols),
        settings.bybit.bybit_reconciliation_interval_seconds,
    )
    try:
        await worker.run()
    except KeyboardInterrupt:  # pragma: no cover - process shutdown
        logger.info("🛑 Reconciliation worker shutting down")
    finally:
        await worker.stop()
        await http.aclose()


if __name__ == "__main__":
    asyncio.run(main())
