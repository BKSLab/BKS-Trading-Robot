"""Private LLM observation commands and journal; no execution API is reachable here."""

import logging
from typing import Annotated, Any

from fastapi import APIRouter, HTTPException, Path, Query, status

from src.core.clock import system_utc_now
from src.dependencies.auth import AdminDep, MutationAdminDep
from src.dependencies.llm import LlmServiceDep
from src.exceptions.llm import LlmInputError, LlmUnavailableError
from src.schemas.llm_api import (
    LlmConfigResponse,
    LlmCreateRequest,
    LlmCreateResponse,
    LlmRunResponse,
    LlmRunsResponse,
)

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/api/v1/llm", tags=["llm"])
ERRORS: dict[int | str, dict[str, Any]] = {
    401: {"description": "Administrator session required."},
    403: {"description": "Trusted Origin and CSRF token required for mutation."},
    404: {"description": "Snapshot or run not found in this environment."},
    422: {"description": "Invalid bounded input, symbol or pagination."},
    503: {"description": "LLM is disabled, unconfigured or its queue is full."},
}


@router.post(
    "/runs",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=LlmCreateResponse,
    operation_id="createLlmRun",
    summary="Queue an observation-only LLM analysis",
    description="Journal bounded snapshot facts for all six LLM stages; never submit an order.",
    response_description="Durable queued run, or its exact input/configuration replay.",
    responses=ERRORS,
)
async def create_run(
    body: LlmCreateRequest, admin: MutationAdminDep, service: LlmServiceDep
) -> LlmCreateResponse:
    """Enqueue a bounded input after admin, Origin and CSRF checks."""
    logger.info("🚀 Queue LLM snapshot %s for %s.", body.snapshot_id, body.symbol)
    try:
        run, replay = await service.create(body.snapshot_id, body.symbol)
    except (LlmInputError, LlmUnavailableError) as error:
        raise HTTPException(status_code=error.status_code, detail=error.detail) from error
    logger.info("✅ LLM run %s queued; replay=%s.", run.run_id, replay)
    return LlmCreateResponse(run=run, is_replay=replay, received_at=system_utc_now())


@router.get(
    "/runs",
    response_model=LlmRunsResponse,
    operation_id="listLlmRuns",
    summary="Read the private LLM journal",
    description="Read a bounded page of exact LLM inputs, outputs, errors and validation results.",
    response_description="Runs isolated to the configured environment.",
    responses=ERRORS,
)
async def list_runs(
    admin: AdminDep,
    service: LlmServiceDep,
    limit: Annotated[int, Query(ge=1, le=50, description="Maximum runs returned.")] = 20,
    offset: Annotated[int, Query(ge=0, le=10000, description="Journal page offset.")] = 0,
) -> LlmRunsResponse:
    """Read validated journal data without requiring a configured model provider."""
    logger.info("🚀 Read LLM journal limit=%s offset=%s.", limit, offset)
    runs = await service.list(limit, offset)
    logger.info("✅ Read %s LLM journal runs.", len(runs))
    return LlmRunsResponse(
        items=runs,
        limit=limit,
        offset=offset,
        environment=service.environment,
        received_at=system_utc_now(),
    )


@router.get(
    "/runs/{run_id}",
    response_model=LlmRunResponse,
    operation_id="getLlmRun",
    summary="Read exact LLM input and stage results",
    description="Read one private observation-only run, including durable partial progress.",
    response_description="Exact journaled LLM run.",
    responses=ERRORS,
)
async def get_run(
    run_id: Annotated[str, Path(min_length=1, max_length=64, description="Durable LLM run id.")],
    admin: AdminDep,
    service: LlmServiceDep,
) -> LlmRunResponse:
    """Read one run within the configured environment."""
    logger.info("🚀 Read LLM run %s.", run_id)
    run = await service.get(run_id)
    logger.info("✅ Read LLM run %s.", run_id)
    return LlmRunResponse(run=run, received_at=system_utc_now())


@router.get(
    "/config",
    response_model=LlmConfigResponse,
    operation_id="getLlmConfig",
    summary="Read safe LLM configuration",
    description="Read prompt/model routing and explicit limits without API keys or provider URLs.",
    response_description="Allowlisted non-secret LLM settings, available even while disabled.",
    responses=ERRORS,
)
async def get_config(admin: AdminDep, service: LlmServiceDep) -> LlmConfigResponse:
    """Read model/prompt metadata and budgets without making a provider call."""
    logger.info("🚀 Read safe LLM configuration.")
    result = service.config()
    logger.info("✅ Read safe LLM configuration.")
    return result
