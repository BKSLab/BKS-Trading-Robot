"""Explicit local mock/journal composition; production LLM dependencies do not exist."""

from typing import Annotated, cast

from fastapi import Depends, Request

from src.core.settings import get_settings
from src.dependencies.db_session import SessionFactoryDep
from src.domain.analysis import AnalysisPolicy
from src.domain.common import TradingEnvironment
from src.infrastructure.analysis.mock import MockAnalysisAdapter
from src.infrastructure.persistence.repositories.analysis import AnalysisRepository
from src.infrastructure.persistence.repositories.decisions import DecisionRepository
from src.services.analysis import AnalysisService
from src.services.context_snapshot import ContextPipelineReadService, PromptContextProvider
from src.services.decisions import DecisionQueryService, StrategyEngine
from src.services.runtime import RuntimeUnavailableError


def get_analysis_service(request: Request, sessions: SessionFactoryDep) -> AnalysisService:
    """Use the required configured context reader and an explicit deterministic mock."""
    reads = getattr(request.app.state, "context_queries", None)
    if reads is None:
        raise RuntimeUnavailableError("Context runtime is not configured.")
    settings = get_settings()
    queries = cast(ContextPipelineReadService, reads)
    return AnalysisService(
        sessions,
        AnalysisRepository,
        DecisionRepository,
        queries,
        PromptContextProvider(queries),
        MockAnalysisAdapter(),
        StrategyEngine(),
        AnalysisPolicy(**settings.analysis.model_dump()),
        environment=cast(TradingEnvironment, settings.bybit.trading_mode.value),
    )


def get_decision_queries(sessions: SessionFactoryDep) -> DecisionQueryService:
    """Read the configured environment without an execution/runtime dependency."""
    return DecisionQueryService(
        sessions,
        DecisionRepository,
        cast(TradingEnvironment, get_settings().bybit.trading_mode.value),
    )


AnalysisServiceDep = Annotated[AnalysisService, Depends(get_analysis_service)]
DecisionQueriesDep = Annotated[DecisionQueryService, Depends(get_decision_queries)]
