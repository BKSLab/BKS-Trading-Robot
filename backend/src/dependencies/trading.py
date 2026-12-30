"""DI торгового runtime и read model; реальные ресурсы создаёт lifespan."""

from typing import Annotated, cast

from fastapi import Depends, Request

from src.core.settings import get_settings
from src.dependencies.db_session import SessionFactoryDep
from src.domain.common import TradingEnvironment
from src.infrastructure.persistence.repositories.trading_api import TradingApiRepository
from src.services.runtime import RuntimeUnavailableError, TradingQueryService, TradingRuntime


def get_trading_runtime(request: Request) -> TradingRuntime:
    """Вернуть process-wide runtime без создания второго simulator."""
    runtime = getattr(request.app.state, "trading_runtime", None)
    if runtime is None:
        raise RuntimeUnavailableError("Trading runtime is not initialized.")
    return cast(TradingRuntime, runtime)


def get_trading_queries(sessions: SessionFactoryDep) -> TradingQueryService:
    """Фабрика чтения собственной среды без биржевых запросов."""
    return TradingQueryService(
        sessions,
        cast(TradingEnvironment, get_settings().bybit.trading_mode.value),
        repository_factory=TradingApiRepository,
    )


TradingRuntimeDep = Annotated[TradingRuntime, Depends(get_trading_runtime)]
TradingQueriesDep = Annotated[TradingQueryService, Depends(get_trading_queries)]
