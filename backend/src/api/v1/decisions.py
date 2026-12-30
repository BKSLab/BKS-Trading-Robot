"""Authenticated no-trade decision timeline and provenance."""

from typing import Annotated, Any

from fastapi import APIRouter, Path, Query

from src.core.clock import system_utc_now
from src.dependencies.analysis import DecisionQueriesDep
from src.dependencies.auth import AdminDep
from src.schemas.analysis_api import DecisionResponse, DecisionsResponse

router = APIRouter(prefix="/api/v1/decisions", tags=["decisions"])
ERRORS: dict[int | str, dict[str, Any]] = {
    401: {"description": "Administrator session required."},
    404: {"description": "Decision not found in this environment."},
    422: {"description": "Invalid page or id."},
}


@router.get(
    "",
    response_model=DecisionsResponse,
    operation_id="listDecisions",
    summary="Read no-trade decision timeline",
    description="Read journaled refusals with signal, snapshot and analysis links.",
    response_description="Private decision page.",
    responses=ERRORS,
)
async def decisions(
    admin: AdminDep,
    service: DecisionQueriesDep,
    limit: Annotated[int, Query(ge=1, le=100)] = 50,
    offset: Annotated[int, Query(ge=0, le=10000)] = 0,
) -> DecisionsResponse:
    """Read decisions; this endpoint cannot evaluate a strategy or submit an order."""
    return DecisionsResponse(
        items=await service.list(limit, offset),
        limit=limit,
        offset=offset,
        environment=service.environment,
        received_at=system_utc_now(),
    )


@router.get(
    "/{decision_id}",
    response_model=DecisionResponse,
    operation_id="getDecision",
    summary="Read exact no-trade decision",
    description="Recover the stored observation/refusal and explicit downstream trace.",
    response_description="Exact signal and no_trade decision.",
    responses=ERRORS,
)
async def decision(
    decision_id: Annotated[str, Path(max_length=64)], admin: AdminDep, service: DecisionQueriesDep
) -> DecisionResponse:
    """Recover the decision's auditable input links without fabricating execution/PnL."""
    signal, result = await service.get(decision_id)
    return DecisionResponse(signal=signal, decision=result, received_at=system_utc_now())
