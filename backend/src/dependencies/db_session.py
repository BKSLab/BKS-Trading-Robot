"""Level 0 dependencies: database session and session factory."""

from collections.abc import AsyncGenerator
from typing import Annotated

from fastapi import Depends
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.db.session import async_session_factory


async def get_session_factory() -> async_sessionmaker[AsyncSession]:
    """Yield the process-wide session factory (overridable in tests)."""
    return async_session_factory


SessionFactoryDep = Annotated[async_sessionmaker[AsyncSession], Depends(get_session_factory)]


async def get_db_session(
    session_factory: SessionFactoryDep,
) -> AsyncGenerator[AsyncSession, None]:
    """Yield a request-scoped async session."""
    async with session_factory() as session:
        yield session


DbSessionDep = Annotated[AsyncSession, Depends(get_db_session)]
