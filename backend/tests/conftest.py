"""Shared fixtures: required PostgreSQL testcontainer and an API client
backed by the test database via dependency_overrides."""

import os
from collections.abc import AsyncGenerator, Iterator

# Test environment is set before any application import (settings are read
# at module import time). Paper mode needs no Bybit keys.
os.environ.setdefault("POSTGRES_HOST", "localhost")
os.environ.setdefault("POSTGRES_PORT", "5435")
os.environ.setdefault("POSTGRES_PASSWORD", "test-password")
# Unit/PG suites never contact the paid model endpoint from local .env.
os.environ["LLM_ENABLED"] = "false"
# Private account observation is opt-in only in its dedicated tests/smoke.
os.environ["BYBIT_OBSERVATION_ENABLED"] = "false"
# WS heartbeat: короткий интервал, чтобы тест /api/v1/stream не ждал 15 с.
os.environ.setdefault("STREAMING_WS_HEARTBEAT_INTERVAL_SECONDS", "0.3")
os.environ.setdefault("STREAMING_WS_CLIENT_TIMEOUT_SECONDS", "5")

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy import delete
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from src.db.base import Base
from src.dependencies.db_session import get_session_factory
from src.main import app
from testcontainers.postgres import PostgresContainer

# PostgreSQL is mandatory: SQLite cannot prove the production SQL semantics.


@pytest.fixture(scope="session")
def postgres_url() -> Iterator[str]:
    """Start PostgreSQL or fail explicitly when its prerequisites are absent."""
    try:
        container = PostgresContainer("postgres:16-alpine")
        container.start()
    except Exception as error:
        pytest.fail(
            "PostgreSQL integration tests require a working Docker daemon and "
            f"the postgres:16-alpine image (startup failed: {type(error).__name__}). "
            "No SQLite fallback is supported.",
            pytrace=False,
        )
    try:
        yield container.get_connection_url().replace("psycopg2", "asyncpg")
    finally:
        container.stop()


@pytest_asyncio.fixture
async def db_engine(postgres_url: str) -> AsyncGenerator:
    """Per-test engine: asyncpg connections bind to the test's event loop.

    Session-scoped engines break on pytest-asyncio 0.25+ because tests and
    session-scoped fixtures run on different loops; engine creation is cheap
    (the container itself stays session-scoped).
    """
    engine = create_async_engine(postgres_url)
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    yield engine
    await engine.dispose()


@pytest_asyncio.fixture
async def session_factory(
    db_engine,
) -> AsyncGenerator[async_sessionmaker[AsyncSession], None]:
    yield async_sessionmaker(db_engine, expire_on_commit=False)


async def _wipe_tables(session_factory: async_sessionmaker[AsyncSession]) -> None:
    """Delete all rows from every mapped table (reverse dependency order)."""
    async with session_factory() as session:
        for table in reversed(Base.metadata.sorted_tables):
            await session.execute(delete(table))
        await session.commit()


@pytest_asyncio.fixture
async def db_session(
    session_factory: async_sessionmaker[AsyncSession],
) -> AsyncGenerator[AsyncSession, None]:
    """Per-test session; tables are wiped after the test for isolation."""
    async with session_factory() as session:
        yield session
    await _wipe_tables(session_factory)


@pytest_asyncio.fixture
async def client(
    session_factory: async_sessionmaker[AsyncSession],
) -> AsyncGenerator[AsyncClient, None]:
    """ASGI client with the test database behind dependency_overrides."""

    def test_session_factory() -> async_sessionmaker[AsyncSession]:
        return session_factory

    app.dependency_overrides[get_session_factory] = test_session_factory
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as test_client:
        yield test_client
    app.dependency_overrides.clear()
    await _wipe_tables(session_factory)
