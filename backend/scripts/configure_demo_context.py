"""Check and enable healthy public context sources in the isolated DEMO profile.

    docker compose -f docker-compose.demo.yml exec backend \
        python -m scripts.configure_demo_context

Existing URLs and parsers are preserved. Optional feeds remain disabled. Partial
public coverage is reported explicitly; at least one healthy source is required.
No dotenv is loaded, no provider credentials are added and no orders are sent.
"""

import asyncio
import json
import logging
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import timedelta
from pathlib import Path

from scripts.configure_preview_news import configure_sources
from scripts.seed_context_sources import seed_context_sources
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncEngine
from src.core.settings import TradingMode, get_settings
from src.domain.context import ContextSource
from src.infrastructure.persistence.repositories.context_api import ContextAdminRepository
from src.infrastructure.persistence.repositories.context_pipeline import ContextPipelineRepository
from src.services.context_api import ContextApiService
from src.services.context_snapshot import ContextPipelineReadService

ACTOR = "demo-context-setup"
DATABASE = "bks_trading_demo"


def require_demo_environment() -> None:
    """Refuse other profiles before loading settings or the database engine."""
    if (
        os.environ.get("TRADING_MODE") != "demo"
        or os.environ.get("POSTGRES_DB") != DATABASE
        or os.environ.get("APP_PREVIEW_MODE", "").lower() != "false"
        or os.environ.get("BYBIT_OBSERVATION_ENABLED", "").lower() != "false"
        or Path(".env").exists()
    ):
        raise RuntimeError("Context setup requires the isolated bks_trading_demo DEMO profile.")


async def require_demo_database(engine: AsyncEngine) -> None:
    """The actual connected database must match before any seed or setting writes."""
    async with engine.connect() as connection:
        if await connection.scalar(select(func.current_database())) != DATABASE:
            raise RuntimeError("Connected database is not bks_trading_demo.")


async def configure_demo_sources(
    service: ContextApiService, sources: list[ContextSource]
) -> dict[str, object]:
    """Admit every baseline source independently without weakening source validation."""
    results = await configure_sources(
        service, sources, actor=ACTOR, continue_on_admission_error=True
    )
    healthy = sum(result["enabled"] is True and result["health"] == "healthy" for result in results)
    limitations = [
        f"{result['source']}: {result['health']} ({result['error'] or 'admission_not_healthy'})"
        for result in results
        if not result["enabled"]
    ]
    report: dict[str, object] = {
        "status": "ready" if healthy == len(results) else "limited" if healthy else "unavailable",
        "environment": "demo",
        "database": DATABASE,
        "enabled_sources": healthy,
        "total_sources": len(results),
        "limitations": limitations,
    }
    print(json.dumps(report, ensure_ascii=False), flush=True)
    if healthy == 0:
        raise RuntimeError("At least one healthy public DEMO context source is required.")
    return report


async def run() -> None:
    """Reuse real admission services only after both profile and database guards pass."""
    require_demo_environment()
    settings = get_settings()
    if (
        settings.bybit.trading_mode != TradingMode.DEMO
        or settings.db.postgres_db != DATABASE
        or settings.app.preview_mode
        or settings.observation.enabled
    ):
        raise RuntimeError("Loaded settings differ from the isolated DEMO context profile.")
    from src.db.session import async_session_factory, engine
    from src.dependencies.context import build_context_source_resources

    fetcher = None
    try:
        await require_demo_database(engine)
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
        await configure_demo_sources(service, sources)
    finally:
        if fetcher is not None:
            await fetcher.aclose()
        await engine.dispose()


def main() -> None:
    """Print bounded JSON reports and fixed exception types, never secret values."""
    logging.basicConfig(level=logging.WARNING)
    try:
        asyncio.run(run())
    except Exception as error:
        print(json.dumps({"status": "error", "error_type": type(error).__name__}))
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
