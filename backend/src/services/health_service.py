"""Health checks of critical dependencies (application layer)."""

import logging

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

logger = logging.getLogger(__name__)


class HealthService:
    """Readiness probes for critical dependencies (currently PostgreSQL)."""

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def database_is_up(self) -> bool:
        """True when a trivial query against PostgreSQL succeeds."""
        try:
            async with self._session_factory() as session:
                await session.execute(text("SELECT 1"))
        except Exception:
            logger.exception("❌ Readiness check failed: database is unreachable")
            return False
        return True
