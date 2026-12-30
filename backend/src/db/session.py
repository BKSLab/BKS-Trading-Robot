"""Async engine and session factory (module-level, configured from settings)."""

from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from src.core.settings import get_settings

settings = get_settings()

engine = create_async_engine(
    url=settings.db.database_url,
    pool_size=settings.db.pool_size,
    max_overflow=settings.db.max_overflow,
    pool_timeout=settings.db.pool_timeout,
    pool_pre_ping=True,
    pool_recycle=settings.db.pool_recycle,
)

async_session_factory = async_sessionmaker(engine, expire_on_commit=False)
