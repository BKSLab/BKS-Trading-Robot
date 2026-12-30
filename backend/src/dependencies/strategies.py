"""Compose monitoring reads without holding sessions across WebSocket sends."""

from typing import Annotated

from fastapi import Depends
from starlette.requests import HTTPConnection

from src.dependencies.db_session import SessionFactoryDep
from src.domain.autopilot import SCALP_SYMBOLS
from src.domain.strategies.contracts import STRATEGY_IDS
from src.infrastructure.persistence.repositories.strategy_evaluations import (
    StrategyEvaluationRepository,
)
from src.schemas.strategies import StrategyCatalog, StrategyDefinition
from src.services.strategy_monitor import StrategyMonitor

_DISABLED_CATALOG = StrategyCatalog(
    symbols=SCALP_SYMBOLS,
    strategies=(
        StrategyDefinition(strategy_id="impulse", version="1.0", enabled=False, mode="legacy"),
        StrategyDefinition(strategy_id="rebound", version="1.0", enabled=False, mode="legacy"),
        *(
            StrategyDefinition(
                strategy_id=strategy_id,
                version="1.0",
                enabled=False,
                mode="shadow_only" if strategy_id == "orderbook_imbalance" else "shadow",
            )
            for strategy_id in STRATEGY_IDS
        ),
    ),
)


def get_strategy_monitor(
    connection: HTTPConnection,
    sessions: SessionFactoryDep,
) -> StrategyMonitor:
    """Use the effective catalog and existing DEMO coordinator from application state."""
    state = connection.app.state
    catalog = StrategyCatalog.model_validate(getattr(state, "strategy_catalog", _DISABLED_CATALOG))
    return StrategyMonitor(
        sessions,
        catalog,
        getattr(state, "autopilot", None),
        repository=StrategyEvaluationRepository,
    )


StrategyMonitorDep = Annotated[StrategyMonitor, Depends(get_strategy_monitor)]
