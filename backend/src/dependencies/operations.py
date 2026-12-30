"""Compose portfolio/control services with explicit repository factories."""

from typing import Annotated, cast

from fastapi import Depends, Request

from src.core.settings import get_settings
from src.dependencies.db_session import SessionFactoryDep
from src.dependencies.trading import TradingRuntimeDep
from src.domain.common import TradingEnvironment
from src.infrastructure.persistence.repositories.operations import OperationsRepository
from src.services.operations import OperationsService
from src.services.portfolio import PortfolioService
from src.services.ports.context_api import ContextQueries
from src.services.runtime import RuntimeUnavailableError


def get_operations(sessions: SessionFactoryDep, runtime: TradingRuntimeDep) -> OperationsService:
    settings = get_settings()
    return OperationsService(
        sessions,
        OperationsRepository,
        runtime,
        environment=cast(TradingEnvironment, settings.bybit.trading_mode.value),
        command_limit=settings.trading.bulk_command_limit,
    )


def get_portfolio(request: Request) -> PortfolioService:
    """Return the observer composed once by lifespan, without detached fake market state."""
    service = getattr(request.app.state, "portfolio", None)
    if service is not None:
        return cast(PortfolioService, service)
    raise RuntimeUnavailableError("Portfolio observer is not initialized.")


def get_context_observer(request: Request) -> ContextQueries | None:
    """An optional read-only subsystem observation, never a replacement runtime."""
    return cast(ContextQueries | None, getattr(request.app.state, "context_queries", None))


OperationsDep = Annotated[OperationsService, Depends(get_operations)]
PortfolioDep = Annotated[PortfolioService, Depends(get_portfolio)]
ContextObserverDep = Annotated[ContextQueries | None, Depends(get_context_observer)]
