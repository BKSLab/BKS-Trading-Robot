"""Explicit private mock operation; observation-only results never authorize orders."""

from typing import Annotated, Any

from fastapi import APIRouter, Path, Query

from src.core.clock import system_utc_now
from src.core.logging import get_correlation_id
from src.dependencies.analysis import AnalysisServiceDep
from src.dependencies.auth import AdminDep, MutationAdminDep
from src.schemas.analysis_api import (
    AnalysisResponse,
    AnalysisRunsResponse,
    MockAnalysisRequest,
    MockAnalysisResponse,
)

router = APIRouter(prefix="/api/v1/analysis", tags=["mock-analysis"])
ERRORS: dict[int | str, dict[str, Any]] = {
    401: {"description": "Administrator session required."},
    403: {"description": "Trusted Origin and CSRF token required."},
    404: {"description": "Snapshot or run not found in this environment."},
    422: {"description": "Invalid bounded snapshot/symbol request."},
    503: {"description": "Context runtime unavailable."},
}


@router.post(
    "/mock",
    response_model=MockAnalysisResponse,
    operation_id="runMockAnalysis",
    summary="Journal local mock analysis and no-trade decision",
    description=(
        "Analyze one durable snapshot using a deterministic local mock. "
        "No LLM or execution call exists."
    ),
    response_description="Deduplicated mock input/result, signal and mandatory no_trade decision.",
    responses=ERRORS,
)
async def mock_analysis(
    body: MockAnalysisRequest, admin: MutationAdminDep, service: AnalysisServiceDep
) -> MockAnalysisResponse:
    """Explicitly journal a mock observation and a refusal to trade."""
    result = await service.mock(
        body.snapshot_id, body.symbol, actor=admin.username, correlation_id=get_correlation_id()
    )
    return MockAnalysisResponse(
        analysis=result.analysis,
        signal=result.signal,
        decision=result.decision,
        is_replay=result.is_replay,
        is_stale=service.is_stale(result.analysis),
        received_at=system_utc_now(),
    )


@router.get(
    "/runs",
    response_model=AnalysisRunsResponse,
    operation_id="listAnalysisRuns",
    summary="Read mock analysis journal",
    description="Read bounded input/output/version records in the current environment.",
    response_description="Private mock-analysis page.",
    responses=ERRORS,
)
async def list_runs(
    admin: AdminDep,
    service: AnalysisServiceDep,
    limit: Annotated[int, Query(ge=1, le=50)] = 20,
    offset: Annotated[int, Query(ge=0, le=10000)] = 0,
) -> AnalysisRunsResponse:
    """Read local mock runs without triggering any analysis or external call."""
    return AnalysisRunsResponse(
        items=await service.list(limit, offset),
        limit=limit,
        offset=offset,
        environment=service.environment,
        received_at=system_utc_now(),
    )


@router.get(
    "/runs/{analysis_run_id}",
    response_model=AnalysisResponse,
    operation_id="getAnalysisRun",
    summary="Read exact mock analysis input/result",
    description="Recover the immutable bounded snapshot input and mock versions.",
    response_description="Exact private analysis run.",
    responses=ERRORS,
)
async def get_run(
    analysis_run_id: Annotated[str, Path(max_length=64)],
    admin: AdminDep,
    service: AnalysisServiceDep,
) -> AnalysisResponse:
    """Read one journal entry and its current freshness indicator."""
    run = await service.get(analysis_run_id)
    return AnalysisResponse(
        analysis=run, is_stale=service.is_stale(run), received_at=system_utc_now()
    )
