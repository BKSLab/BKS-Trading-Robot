"""Insert the disabled public source catalog without fetching any URL.

    cd backend
    python -m scripts.seed_context_sources
    python -m scripts.seed_context_sources --include-optional

Repeat execution preserves every existing source setting and health field.
Source availability, parser rules and access terms are verified separately in T4.4.
"""

import argparse
import asyncio
import logging

from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession
from src.db.models import ContextSourceRecord
from src.infrastructure.news.sources import source_catalog

logger = logging.getLogger(__name__)


async def seed_context_sources(db_session: AsyncSession, *, include_optional: bool = False) -> int:
    """Добавить отсутствующие записи каталога; существующие не изменяются.

    Все новые источники выключены и не имеют успешной проверки. Имя является
    естественным ключом ORM; изменения владельца и health не перезаписываются.
    Опциональные источники добавляются только при include_optional=True.

    Returns:
        Число добавленных источников; повторный запуск возвращает ноль.
    """
    values = [
        source.model_dump(exclude={"id", "created_at", "updated_at"})
        | {
            "enabled": False,
            "health_status": "unavailable",
        }
        for source in source_catalog(include_optional=include_optional)
    ]
    statement = (
        pg_insert(ContextSourceRecord)
        .values(values)
        .on_conflict_do_nothing(constraint="uq_context_sources_name")
        .returning(ContextSourceRecord.id)
    )
    try:
        inserted_ids = (await db_session.scalars(statement)).all()
        await db_session.commit()
    except Exception:
        await db_session.rollback()
        raise
    logger.info("💾 context_sources: added %s disabled sources", len(inserted_ids))
    return len(inserted_ids)


async def main() -> None:
    """Заполнить реестр в настроенной PostgreSQL, не обращаясь к источникам."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--include-optional",
        action="store_true",
        help="Include disabled optional sources with prerequisites or unavailable access.",
    )
    arguments = parser.parse_args()
    from src.db.session import async_session_factory, engine

    logging.basicConfig(level=logging.INFO)
    try:
        async with async_session_factory() as session:
            await seed_context_sources(session, include_optional=arguments.include_optional)
    finally:
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
