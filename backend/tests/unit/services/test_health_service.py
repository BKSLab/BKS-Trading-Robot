"""Unit tests for the readiness service (no database required)."""

from unittest.mock import AsyncMock, MagicMock

from src.services.health_service import HealthService


def _factory(context_fails: bool) -> MagicMock:
    factory = MagicMock()
    context = factory.return_value
    if context_fails:
        context.__aenter__ = AsyncMock(side_effect=ConnectionError("database is down"))
    else:
        session = MagicMock()
        session.execute = AsyncMock()
        context.__aenter__ = AsyncMock(return_value=session)
    context.__aexit__ = AsyncMock(return_value=False)
    return factory


async def test_database_is_up_returns_true_when_query_succeeds() -> None:
    service = HealthService(session_factory=_factory(context_fails=False))

    assert await service.database_is_up() is True


async def test_database_is_up_returns_false_when_connection_fails() -> None:
    service = HealthService(session_factory=_factory(context_fails=True))

    assert await service.database_is_up() is False
