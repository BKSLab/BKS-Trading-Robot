"""Отдельный APScheduler процесс: python -m src.workers.news_scheduler.

Registry/health/jobs принадлежат PostgreSQL. Этот модуль не импортируется ASGI;
session-level advisory lease допускает только одного активного scheduler.
"""

import asyncio
import logging
import signal
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from typing import Any

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from sqlalchemy.exc import SQLAlchemyError

from src.core.clock import UtcNow, system_utc_now
from src.core.logging import setup_logging
from src.core.settings import NewsSettings, get_settings
from src.exceptions import AppError
from src.services.context_ingestion import NewsIngestionService
from src.services.ports.context import ContextRepository as ContextRepositoryPort
from src.services.ports.context import SchedulerLease

logger = logging.getLogger(__name__)


class NewsScheduler:
    """Динамические interval jobs, singleton lease и отмена активных загрузок."""

    def __init__(
        self,
        ingestion: NewsIngestionService,
        scheduler: AsyncIOScheduler,
        lease: SchedulerLease,
        config: NewsSettings,
        *,
        project: Callable[[], Awaitable[None]],
        utc_now: UtcNow = system_utc_now,
    ) -> None:
        self._ingestion, self._scheduler = ingestion, scheduler
        self._lease, self._config, self._utc_now = lease, config, utc_now
        self._project = project
        self._active = False
        self._stopping = False
        self.stopped = asyncio.Event()
        self._refresh_lock = asyncio.Lock()
        self._stop_lock = asyncio.Lock()
        self._signatures: dict[int, tuple[object, ...]] = {}
        self._collections: set[asyncio.Task[Any]] = set()
        self._heartbeat_task: asyncio.Task[None] | None = None

    async def start(self) -> bool:
        """Запустить jobs только после получения выделенного PG lease."""
        if self._active:
            return True
        if not await self._lease.acquire():
            return False
        self._active = True
        try:
            await self._ingestion.recover_running()
            await self.refresh()
            if not self._active:
                return False
            self._scheduler.add_job(
                self.refresh,
                "interval",
                seconds=self._config.refresh_seconds,
                id="news-registry",
                max_instances=1,
                coalesce=True,
                misfire_grace_time=None,
                replace_existing=True,
            )
            self._scheduler.start()
            self._heartbeat_task = asyncio.create_task(self._heartbeat())
        except BaseException:
            await self.stop()
            raise
        logger.info("🚀 News scheduler acquired singleton lease")
        return True

    async def refresh(self) -> None:
        """Применить изменения enabled/interval/config без перезапуска worker."""
        async with self._refresh_lock:
            if not self._active or self._stopping:
                return
            if not await self._lease_is_valid():
                await self.stop()
                return
            await self._ingestion.recover_running()
            await self._ingestion.refresh_health()
            enabled = {
                source.id: source
                for source in await self._ingestion.sources()
                if source.enabled and source.id is not None
            }
            for source_id in self._signatures.keys() - enabled.keys():
                self._scheduler.remove_job(f"news-source-{source_id}")
                del self._signatures[source_id]
            for source_id, source in enabled.items():
                signature = (
                    source.poll_interval_seconds,
                    source.timeout_seconds,
                    source.kind,
                    source.url,
                    repr(source.parser_config),
                    source.credential_ref,
                )
                if self._signatures.get(source_id) == signature:
                    continue
                previous = await self._ingestion.latest_job(source_id)
                self._scheduler.add_job(
                    self.collect,
                    "interval",
                    seconds=source.poll_interval_seconds,
                    args=(source_id,),
                    id=f"news-source-{source_id}",
                    next_run_time=self._ingestion.next_due(source, previous),
                    max_instances=1,
                    coalesce=True,
                    misfire_grace_time=None,
                    replace_existing=True,
                )
                self._signatures[source_id] = signature
            await self.project()

    async def project(self) -> None:
        """Recover durable raw independently of a source's next successful fetch."""
        if not self._active or self._stopping:
            return
        task = asyncio.current_task()
        assert task is not None
        tracked = task in self._collections
        self._collections.add(task)
        try:
            if await self._lease_is_valid():
                await self._project()
        except asyncio.CancelledError:
            raise
        except Exception as error:
            logger.error("❌ Context projection failed (error_type=%s)", type(error).__name__)
        finally:
            if not tracked:
                self._collections.discard(task)

    async def collect(self, source_id: int) -> None:
        """Проверить владение до сети; локальный сбой не останавливает scheduler."""
        if not self._active or self._stopping:
            return
        task = asyncio.current_task()
        assert task is not None
        self._collections.add(task)
        try:
            if not await self._lease_is_valid():
                # Не ждать собственную отмену в stop().
                self._collections.discard(task)
                await self.stop()
                return
            await self._ingestion.collect_source(source_id)
            await self.project()
        except asyncio.CancelledError:
            raise
        except Exception as error:
            logger.error(
                "❌ News source job failed (source_id=%s, error_type=%s)",
                source_id,
                type(error).__name__,
            )
        finally:
            self._collections.discard(task)

    async def stop(self) -> None:
        """Сначала запретить новые jobs и отменить fetch, затем освободить lease."""
        async with self._stop_lock:
            if self.stopped.is_set():
                return
            self._stopping = True
            self._active = False
            if self._scheduler.running:
                self._scheduler.pause()
            current = asyncio.current_task()
            heartbeat = self._heartbeat_task
            if heartbeat is not None and heartbeat is not current:
                heartbeat.cancel()
                await asyncio.gather(heartbeat, return_exceptions=True)
            pending = tuple(task for task in self._collections if task is not current)
            for task in pending:
                task.cancel()
            if pending:
                # Ingestion завершает cancelled job в короткой DB сессии.
                _, remaining = await asyncio.wait(
                    pending, timeout=self._config.shutdown_grace_seconds
                )
                for task in remaining:
                    task.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
            try:
                await self._lease.close()
            finally:
                if self._scheduler.running:
                    self._scheduler.shutdown(wait=False)
                self.stopped.set()

    async def _lease_is_valid(self) -> bool:
        try:
            async with asyncio.timeout(self._config.lease_check_seconds):
                return await self._lease.verify()
        except (AppError, SQLAlchemyError, OSError, TimeoutError):
            return False

    async def _heartbeat(self) -> None:
        while not self._stopping:
            await asyncio.sleep(self._config.lease_check_seconds)
            if not await self._lease_is_valid():
                logger.error("❌ News scheduler lost singleton lease; stopping fetches")
                await self.stop()
                return


async def main() -> None:
    """Собрать process clients; все seed источники остаются disabled до smoke."""
    from src.db.session import async_session_factory, engine
    from src.infrastructure.news import FetchPolicy, NewsFetcher
    from src.infrastructure.news.credentials import MappingCredentialProvider
    from src.infrastructure.news.source_registry import SourceAdapterRegistry
    from src.infrastructure.persistence.news_lease import NewsSchedulerLease
    from src.infrastructure.persistence.repositories.context import ContextRepository
    from src.infrastructure.persistence.repositories.context_observation import (
        ContextObservationRepository,
    )
    from src.infrastructure.persistence.repositories.context_pipeline import (
        ContextPipelineRepository,
    )
    from src.services.context_normalization import EventNormalizationService
    from src.services.context_snapshot import ContextProjectionService, MarketContextService
    from src.services.ports.context_pipeline import ContextProjectionObservation

    settings = get_settings()
    config = settings.news
    setup_logging()
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    fetcher = NewsFetcher(
        FetchPolicy(
            max_response_bytes=config.http_max_response_bytes,
            max_timeout_seconds=config.http_timeout_seconds,
            max_redirects=config.http_max_redirects,
            max_attempts=1,
            backoff_seconds=config.retry_backoff_seconds,
            max_retry_delay_seconds=config.max_retry_delay_seconds,
            jitter_fraction=config.retry_jitter_fraction,
            circuit_failure_threshold=config.circuit_failure_threshold,
            circuit_cooldown_seconds=config.circuit_cooldown_seconds,
            per_host_concurrency=config.http_per_host_concurrency,
            max_connections=config.http_max_connections,
        )
    )

    @asynccontextmanager
    async def repositories() -> AsyncIterator[ContextRepositoryPort]:
        async with async_session_factory() as session:
            yield ContextRepository(
                session, notify_channel=settings.streaming.streaming_notify_channel
            )

    lease = NewsSchedulerLease(engine)
    key = config.coingecko_demo_api_key
    provider = MappingCredentialProvider(
        {"COINGECKO_DEMO_API_KEY": key} if key is not None and key.get_secret_value() else {}
    )
    service = NewsIngestionService(
        repositories,
        SourceAdapterRegistry(fetcher, credential_provider=provider).adapters_by_kind(),
        config,
        lease_valid=lease.verify,
    )

    @asynccontextmanager
    async def pipeline_repositories() -> AsyncIterator[ContextPipelineRepository]:
        async with async_session_factory() as session:
            yield ContextPipelineRepository(session)

    async def observe_projection(observation: ContextProjectionObservation) -> None:
        async with async_session_factory() as session:
            await ContextObservationRepository(session).save(observation)

    projection = ContextProjectionService(
        EventNormalizationService(pipeline_repositories, config.pipeline),
        MarketContextService(pipeline_repositories, config.pipeline),
        lease_valid=lease.verify,
        observer=observe_projection,
    )
    worker = NewsScheduler(
        service, AsyncIOScheduler(timezone="UTC"), lease, config, project=projection.run_once
    )
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()

    def request_stop(*_: Any) -> None:
        loop.call_soon_threadsafe(stop.set)

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, request_stop)
        except NotImplementedError:
            signal.signal(sig, request_stop)
    try:
        if not await worker.start():
            logger.warning("⚠️ News scheduler already owned by another process")
            return
        stopped = asyncio.create_task(stop.wait())
        lost = asyncio.create_task(worker.stopped.wait())
        try:
            await asyncio.wait((stopped, lost), return_when=asyncio.FIRST_COMPLETED)
        finally:
            stopped.cancel()
            lost.cancel()
            await asyncio.gather(stopped, lost, return_exceptions=True)
    finally:
        try:
            await worker.stop()
        finally:
            try:
                await fetcher.aclose()
            finally:
                await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
