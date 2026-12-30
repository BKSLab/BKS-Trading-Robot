"""Bounded collection: durable попытки, short raw ingestion и source health.

Нормализация/метрики/детекторы сюда не входят. Адаптер worker выполняет одну
сетевую попытку; сервис фиксирует retry до ожидания и не удерживает DB session.
"""

import asyncio
import hashlib
import json
import logging
import math
import random
import time
from collections.abc import Awaitable, Callable, Mapping
from contextlib import AbstractAsyncContextManager
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from uuid import uuid4

from pydantic import BaseModel

from src.core.clock import UtcNow, system_utc_now
from src.core.settings import NewsSettings
from src.domain.context import ContextJob, ContextRawItem, ContextSource
from src.domain.context.fetch import FetchBatch
from src.domain.context.models import SourceHealth
from src.domain.events import EventChannel, EventSource, PlatformEvent
from src.domain.market.models import ConnectionState, ConnectionStatus
from src.exceptions.context import NewsFetchError
from src.services.ports.context import ContextRepository, SourceAdapter

logger = logging.getLogger(__name__)
RepositoryFactory = Callable[[], AbstractAsyncContextManager[ContextRepository]]


class NewsIngestionService:
    """Коллектор одного источника; разные источники изолированы друг от друга."""

    def __init__(
        self,
        repositories: RepositoryFactory,
        adapters: Mapping[str, SourceAdapter],
        config: NewsSettings,
        *,
        lease_valid: Callable[[], Awaitable[bool]],
        utc_now: UtcNow = system_utc_now,
        monotonic: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        random_value: Callable[[], float] = random.random,
    ) -> None:
        self._repositories = repositories
        self._adapters = adapters
        self._config = config
        self._utc_now, self._monotonic = utc_now, monotonic
        self._sleep, self._random = sleep, random_value
        self._lease_valid = lease_valid
        self._active: set[int] = set()

    async def sources(self) -> list[ContextSource]:
        """Прочитать актуальный registry для построения расписаний."""
        async with self._repositories() as repository:
            return await repository.list_sources()

    async def latest_job(self, source_id: int) -> ContextJob | None:
        """Восстановить deferred retry после перезапуска процесса."""
        async with self._repositories() as repository:
            return await repository.latest_job(source_id)

    def next_due(self, source: ContextSource, job: ContextJob | None) -> datetime:
        """Schedule collection from durable jobs, independently of admission checks."""
        now = self._utc_now()
        due = (
            (job.finished_at or job.started_at) + timedelta(seconds=source.poll_interval_seconds)
            if job is not None
            else now
        )
        if job is not None and job.next_retry_at is not None:
            due = max(due, job.next_retry_at)
        return max(now, due)

    async def collect_source(self, source_id: int) -> ContextJob | None:
        """Не допускать overlap; durable running записывается до первого fetch."""
        if source_id in self._active:
            return None
        self._active.add(source_id)
        job: ContextJob | None = None
        started = self._monotonic()
        try:
            if not await self._lease_valid():
                return None
            async with self._repositories() as repository:
                source = await repository.get_source(source_id, for_update=True)
                if source is None or not source.enabled:
                    return None
                previous = await repository.latest_job(source_id)
                if previous is not None and previous.status == "running":
                    return None
                if self.next_due(source, previous) > self._utc_now():
                    return None
                if not await self._lease_valid():
                    return None
                job = await repository.save_job(
                    ContextJob(source_id=source_id, started_at=self._utc_now())
                )
            adapter = self._adapters.get(source.kind)
            if adapter is None:
                return await self._complete(
                    source, job, started, error=NewsFetchError("adapter_unavailable")
                )
            while True:
                if not await self._lease_valid():
                    return await self._cancel_job(job, started, "lease_lost")
                try:
                    async with asyncio.timeout(
                        min(source.timeout_seconds, self._config.http_timeout_seconds)
                    ):
                        batch = await adapter.fetch(
                            source, since=source.last_success_at if previous is not None else None
                        )
                except TimeoutError:
                    failure = NewsFetchError("deadline_exceeded", retryable=True)
                except NewsFetchError as error:
                    failure = error
                except Exception as error:
                    # Неожиданный parser/plugin сбой не останавливает другие
                    # источники и не сохраняет provider text с URL/credentials.
                    logger.error(
                        "❌ Context adapter failed (source_id=%s, error_type=%s)",
                        source_id,
                        type(error).__name__,
                    )
                    failure = NewsFetchError("adapter_error")
                else:
                    if not await self._lease_valid():
                        return await self._cancel_job(job, started, "lease_lost")
                    try:
                        return await self._complete(source, job, started, batch=batch)
                    except NewsFetchError as error:
                        failure = error

                delay = self._retry_delay(job.attempts, failure)
                if delay is None:
                    return await self._complete(source, job, started, error=failure)
                retry_at = self._future(delay)
                job = job.model_copy(update={"error": failure.code, "next_retry_at": retry_at})
                async with self._repositories() as repository:
                    assert job.id is not None
                    if not await repository.lock_running_job(job.id):
                        return job
                    job = await repository.save_job(job)
                await self._sleep(delay)
                async with self._repositories() as repository:
                    current = await repository.get_source(source_id)
                    if (
                        current is None
                        or not current.enabled
                        or self._identity(current) != (self._identity(source))
                    ):
                        return await self._cancel_job(job, started, "source_changed")
                    assert job.id is not None
                    if not await repository.lock_running_job(job.id):
                        return job
                    job = job.model_copy(
                        update={"attempts": job.attempts + 1, "next_retry_at": None}
                    )
                    job = await repository.save_job(job)
        except asyncio.CancelledError:
            if job is not None:
                await self._cancel_job(job, started, "cancelled")
            raise
        finally:
            self._active.discard(source_id)

    async def recover_running(self) -> None:
        """Новый владелец singleton lease завершает прерванные durable jobs."""
        async with self._repositories() as repository:
            jobs = await repository.running_jobs()
        for job in jobs:
            if job.source_id in self._active:
                continue
            async with self._repositories() as repository:
                source = await repository.get_source(job.source_id)
            if source is not None:
                await self._complete(
                    source, job, self._monotonic(), error=NewsFetchError("interrupted")
                )

    async def refresh_health(self) -> None:
        """Возраст данных меняет health даже без нового сетевого ответа."""
        for source in await self.sources():
            if not source.enabled:
                continue
            assert source.id is not None
            async with self._repositories() as repository:
                current = await repository.get_source(source.id, for_update=True)
                if current is None or not current.enabled:
                    continue
                if not await self._lease_valid():
                    return
                health = self._health(current)
                if health != current.health_status:
                    updated = current.model_copy(
                        update={"health_status": health, "updated_at": self._utc_now()}
                    )
                    await self._save_health(repository, current, updated)

    async def _complete(
        self,
        source: ContextSource,
        job: ContextJob,
        started: float,
        *,
        batch: FetchBatch | None = None,
        error: NewsFetchError | None = None,
    ) -> ContextJob:
        if not await self._lease_valid():
            return await self._cancel_job(job, started, "lease_lost")
        if (
            batch is not None
            and batch.not_modified
            and (source.last_success_at is None or not (source.etag or source.last_modified))
        ):
            batch = None
            error = NewsFetchError("unverified_not_modified")
        now = self._utc_now()
        latency = max(0, int((self._monotonic() - started) * 1000))
        changes: dict[str, object] = {"last_checked_at": now, "updated_at": now}
        if batch is not None:
            changes.update(
                last_success_at=now,
                consecutive_errors=0,
                # Partial raw rows полезны, но не подтверждают полный cache:
                # следующий poll обязан заново получить содержимое через 200.
                etag=None if batch.partial else batch.document.etag,
                last_modified=None if batch.partial else batch.document.last_modified,
                last_error="partial_response" if batch.partial else None,
                health_status="degraded" if batch.partial else "healthy",
            )
            if batch.partial:
                changes["last_error_at"] = now
            job = job.model_copy(
                update={
                    "status": "partial" if batch.partial else "success",
                    "finished_at": now,
                    "latency_ms": latency,
                    "error": "partial_response" if batch.partial else None,
                    "next_retry_at": None,
                }
            )
        else:
            assert error is not None
            changes.update(
                last_error_at=now,
                last_error=error.code,
                consecutive_errors=source.consecutive_errors + 1,
            )
            if error.code == "unverified_not_modified":
                changes.update(etag=None, last_modified=None)
            failed = source.model_copy(update=changes)
            changes["health_status"] = self._health(failed)
            retry_delay = max(
                source.poll_interval_seconds,
                error.retry_after or 0,
                self._config.circuit_cooldown_seconds if error.code == "circuit_open" else 0,
            )
            job = job.model_copy(
                update={
                    "status": "failed",
                    "finished_at": now,
                    "latency_ms": latency,
                    "error": error.code,
                    "next_retry_at": self._future(retry_delay),
                }
            )
        updated = source.model_copy(update=changes)
        raw_items = self._raw_items(source, batch) if batch is not None else []
        async with self._repositories() as repository:
            assert job.id is not None
            if not await repository.lock_running_job(job.id):
                return job
            current = await repository.get_source(job.source_id, for_update=True)
            if current is not None and self._identity(current) == self._identity(source):
                await self._save_health(repository, current, updated, commit=False)
            await repository.append_raw_items(raw_items, commit=False)
            result = await repository.save_job(job)
        logger.info(
            "💾 Context collection (source_id=%s, status=%s, attempts=%s, latency_ms=%s)",
            job.source_id,
            job.status,
            job.attempts,
            latency,
        )
        return result

    async def _save_health(
        self,
        repository: ContextRepository,
        previous: ContextSource,
        updated: ContextSource,
        *,
        commit: bool = True,
    ) -> None:
        alert = updated.priority == "P0" and previous.health_status != updated.health_status
        await repository.save_source_health(updated, commit=commit and not alert)
        if alert:
            state = {
                "healthy": ConnectionState.CONNECTED,
                "degraded": ConnectionState.DEGRADED,
                "stale": ConnectionState.STALE,
                "unavailable": ConnectionState.DISCONNECTED,
            }[updated.health_status]
            event: PlatformEvent[BaseModel] = PlatformEvent(
                type=EventChannel.SYSTEM_STATUS,
                event_id=str(uuid4()),
                timestamp_utc=self._utc_now(),
                source=EventSource.NEWS,
                payload=ConnectionStatus(
                    component=f"context.source.{updated.id}",
                    state=state,
                    last_message_at=updated.last_success_at,
                    detail=f"Context source {updated.health_status}.",
                ),
            )
            await repository.publish_status(event, commit=commit)

    async def _cancel_job(self, job: ContextJob, started: float, reason: str) -> ContextJob:
        job = job.model_copy(
            update={
                "status": "failed",
                "finished_at": self._utc_now(),
                "error": reason,
                "latency_ms": max(0, int((self._monotonic() - started) * 1000)),
                "next_retry_at": self._utc_now(),
            }
        )
        async with self._repositories() as repository:
            assert job.id is not None
            if not await repository.lock_running_job(job.id):
                return job
            return await repository.save_job(job)

    def _health(self, source: ContextSource) -> SourceHealth:
        if (
            source.last_success_at is None
            or source.last_error == "adapter_unavailable"
            or source.consecutive_errors >= self._config.unavailable_after_errors
        ):
            return "unavailable"
        reference = source.last_success_at or source.created_at
        if (
            reference is not None
            and (self._utc_now() - reference).total_seconds()
            > source.poll_interval_seconds * self._config.stale_after_intervals
        ):
            return "stale"
        return "degraded" if source.last_error or source.consecutive_errors else "healthy"

    def _retry_delay(self, attempt: int, error: NewsFetchError) -> float | None:
        if not error.retryable or attempt >= self._config.max_attempts:
            return None
        if error.retry_after is not None:
            if not math.isfinite(error.retry_after) or error.retry_after < 0:
                return None
            return (
                error.retry_after
                if error.retry_after <= self._config.max_retry_delay_seconds
                else None
            )
        return float(
            min(
                self._config.max_retry_delay_seconds,
                self._config.retry_backoff_seconds
                * 2 ** (attempt - 1)
                * (1 + self._config.retry_jitter_fraction * self._random()),
            )
        )

    def _future(self, delay: float) -> datetime:
        try:
            return self._utc_now() + timedelta(seconds=delay)
        except OverflowError:
            return datetime.max.replace(tzinfo=UTC)

    @staticmethod
    def _identity(source: ContextSource) -> tuple[object, ...]:
        return source.kind, source.url, source.parser_config, source.credential_ref

    def _raw_items(self, source: ContextSource, batch: FetchBatch) -> list[ContextRawItem]:
        assert source.id is not None
        result = []
        for item in batch.items:
            if len(item.source_url) > 2048 or (
                item.external_id is not None and len(item.external_id) > 512
            ):
                raise NewsFetchError("raw_item_invalid")
            try:
                payload_text = json.dumps(
                    item.data,
                    sort_keys=True,
                    ensure_ascii=False,
                    default=self._raw_json,
                    allow_nan=False,
                )
                if len(payload_text.encode()) > self._config.raw_parser_max_bytes:
                    raise NewsFetchError("raw_payload_too_large")
                payload = json.loads(payload_text)
            except (ValueError, TypeError, RecursionError) as error:
                raise NewsFetchError("raw_item_invalid") from error
            title = item.title[:1024] if item.title else None
            excerpt = (
                item.description[: self._config.raw_excerpt_chars] if item.description else None
            )
            raw = {
                "source_url": item.source_url,
                "external_id": item.external_id,
                "title": title,
                "description": excerpt,
                "parser_payload": payload,
            }
            digest = hashlib.sha256(
                json.dumps(raw, sort_keys=True, ensure_ascii=False, allow_nan=False).encode()
            ).hexdigest()
            result.append(
                ContextRawItem(
                    source_id=source.id,
                    external_id=item.external_id,
                    source_url=item.source_url,
                    title=title,
                    description=excerpt,
                    content_hash=digest,
                    ingestion_key=hashlib.sha256(
                        f"{item.external_id or item.source_url}|{digest}".encode()
                    ).hexdigest(),
                    parser_payload=payload,
                    fetched_at=batch.document.fetched_at,
                    http_status=batch.document.status_code,
                )
            )
        return result

    @staticmethod
    def _raw_json(value: object) -> str:
        if isinstance(value, Decimal):
            if not value.is_finite():
                raise ValueError("Non-finite metric")
            return str(value)
        if isinstance(value, datetime):
            if value.tzinfo is None or value.utcoffset() is None:
                raise ValueError("Naive raw timestamp")
            return value.astimezone(UTC).isoformat()
        if isinstance(value, date):
            return value.isoformat()
        raise TypeError("Unsupported raw field")
