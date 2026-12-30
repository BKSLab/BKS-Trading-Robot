"""Check and enable only the nine public sources in the isolated PAPER preview.

    docker compose -f docker-compose.preview.yml exec backend \
        python -m scripts.configure_preview_news

An explicit --poll-seconds 60 supports a bounded two-pass acceptance run. Run
again without that option afterwards to restore the catalog's normal intervals.
Existing source URLs/parsers are never overwritten. No dotenv is loaded here.
"""

import argparse
import asyncio
import json
import logging
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import timedelta
from pathlib import Path

from scripts.seed_context_sources import seed_context_sources
from sqlalchemy import func, select
from src.core.settings import get_settings
from src.domain.context import ContextSource
from src.exceptions import DomainValidationError
from src.exceptions.context_api import ContextCheckRateLimitError, ContextConflictError
from src.infrastructure.news.sources import source_catalog
from src.infrastructure.persistence.repositories.context_api import ContextAdminRepository
from src.infrastructure.persistence.repositories.context_pipeline import ContextPipelineRepository
from src.services.context_api import ContextApiService
from src.services.context_snapshot import ContextPipelineReadService

ACTOR = "preview-news-setup"


def require_preview_environment() -> None:
    """Refuse the main environment before settings or a database are opened."""
    if (
        os.environ.get("APP_PREVIEW_MODE", "").lower() != "true"
        or os.environ.get("TRADING_MODE") != "paper"
        or os.environ.get("POSTGRES_DB") != "bks_trading_preview"
        or Path(".env").exists()
    ):
        raise RuntimeError("News setup requires the isolated bks_trading_preview PAPER profile.")


async def configure_sources(
    service: ContextApiService,
    sources: list[ContextSource],
    *,
    poll_seconds: int | None = None,
    actor: str = ACTOR,
    continue_on_admission_error: bool = False,
) -> list[dict[str, object]]:
    """Recheck admission, preserve owner fetch config and audit every enabled flag."""
    defaults = {source.name: source for source in source_catalog()}
    optional = {source.name for source in source_catalog(include_optional=True)} - defaults.keys()
    current = {source.name: source for source in sources}
    # Validate the whole intended set before changing any owner settings.
    for name, expected in defaults.items():
        source = current.get(name)
        if source is None or any(
            getattr(source, key) != getattr(expected, key)
            for key in ("kind", "url", "parser_config", "credential_ref")
        ):
            raise RuntimeError(f"Catalog source missing or owner-modified: {name}")
    for name in sorted(optional & current.keys()):
        source = current[name]
        assert source.id is not None
        if source.enabled:
            await service.patch_source(source.id, {"enabled": False}, actor=actor)
    results = []
    for name, expected in defaults.items():
        source = current[name]
        assert source.id is not None
        interval = poll_seconds if poll_seconds is not None else expected.poll_interval_seconds
        try:
            if source.poll_interval_seconds != interval:
                await service.patch_source(
                    source.id, {"poll_interval_seconds": interval}, actor=actor
                )
            checked = await service.check_source(source.id, actor=actor)
            enabled = checked.status == "healthy"
            await service.patch_source(source.id, {"enabled": enabled}, actor=actor)
            result: dict[str, object] = {
                "source": name,
                "health": checked.status,
                "http_status": checked.http_status,
                "items": checked.item_count,
                "error": checked.error_code,
                "enabled": enabled,
                "poll_interval_seconds": interval,
            }
        except (DomainValidationError, ContextCheckRateLimitError, ContextConflictError) as error:
            if not continue_on_admission_error:
                raise
            # DEMO may use the remaining public context; a rejected source stays disabled.
            await service.patch_source(source.id, {"enabled": False}, actor=actor)
            result = {
                "source": name,
                "health": "unavailable",
                "http_status": None,
                "items": 0,
                "error": type(error).__name__,
                "enabled": False,
                "poll_interval_seconds": interval,
            }
        results.append(result)
        print(json.dumps(result, ensure_ascii=False), flush=True)
    return results


async def run(poll_seconds: int | None) -> None:
    """Use existing source services with the actual database identity checked first."""
    require_preview_environment()
    from src.db.session import async_session_factory, engine
    from src.dependencies.context import build_context_source_resources

    settings = get_settings()
    fetcher = None
    try:
        async with engine.connect() as connection:
            if await connection.scalar(select(func.current_database())) != "bks_trading_preview":
                raise RuntimeError("Connected database is not bks_trading_preview.")
        async with async_session_factory() as session:
            await seed_context_sources(session)
        async with async_session_factory() as session:
            sources = await ContextAdminRepository(session).list_sources(100, 0)

        @asynccontextmanager
        async def repositories() -> AsyncIterator[ContextPipelineRepository]:
            async with async_session_factory() as session:
                yield ContextPipelineRepository(session)

        fetcher, access, registry = build_context_source_resources(settings)
        service = ContextApiService(
            async_session_factory,
            ContextAdminRepository,
            access,
            registry,
            ContextPipelineReadService(repositories, settings.news.pipeline),
            check_cooldown=timedelta(seconds=settings.news.refresh_seconds),
        )
        results = await configure_sources(service, sources, poll_seconds=poll_seconds)
        if not all(result["enabled"] for result in results):
            raise RuntimeError("Some sources failed admission; their collection remains disabled.")
    finally:
        if fetcher is not None:
            await fetcher.aclose()
        await engine.dispose()


def main() -> None:
    """Configure the preview without printing credentials or exception details."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--poll-seconds", type=int)
    args = parser.parse_args()
    if args.poll_seconds is not None and args.poll_seconds < 60:
        parser.error("--poll-seconds must be at least 60")
    logging.basicConfig(level=logging.WARNING)
    try:
        asyncio.run(run(args.poll_seconds))
    except Exception as error:
        print(json.dumps({"status": "error", "error_type": type(error).__name__}))
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
