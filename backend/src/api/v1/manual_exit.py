"""Explicit owned paper/demo exits; protected cycles require separate resolution."""

from typing import Annotated, Any

from fastapi import APIRouter, Header

from src.core.clock import system_utc_now
from src.core.logging import get_correlation_id
from src.dependencies.auth import MutationAdminDep
from src.dependencies.manual_exit import ManualExitDep
from src.schemas.manual_exit import (
    ClosePositionError,
    ClosePositionItem,
    ClosePositionsCommand,
    ClosePositionsResponse,
)

router = APIRouter(prefix="/api/v1/trading", tags=["trading"])
ERRORS: dict[int | str, dict[str, Any]] = {
    401: {"description": "Administrator session required."},
    403: {"description": "Origin/CSRF rejected."},
    422: {"description": "Invalid confirmation, mode, pause or Idempotency-Key."},
    503: {"description": "Runtime, reconciliation or database unavailable."},
}


@router.post(
    "/close-positions",
    status_code=202,
    response_model=ClosePositionsResponse,
    responses=ERRORS,
    summary="Explicitly close owned paper/demo cycles",
    operation_id="closePaperPositions",
    description="Requires paused entries. Persists per-cycle SELL intent, queue and allocation; "
    "risk failures and protection conflicts are reported individually. No exchange POST.",
    response_description="Durable queued intents or individual failures; execution needs fills.",
)
async def close_positions(
    command: ClosePositionsCommand,
    admin: MutationAdminDep,
    service: ManualExitDep,
    idempotency_key: Annotated[
        str,
        Header(
            alias="Idempotency-Key",
            min_length=1,
            max_length=200,
            description="Retry reuses the same fixed cycle set and never submits another exit.",
        ),
    ],
) -> ClosePositionsResponse:
    result = await service.close(
        idempotency_key,
        actor=admin.username,
        correlation_id=get_correlation_id(),
        cycle_id=command.cycle_id,
        retry_preflight_failures=command.cycle_id is not None,
    )
    return ClosePositionsResponse(
        environment=service.environment,
        mode=service.environment,
        received_at=system_utc_now(),
        is_stale=False,
        items=[
            ClosePositionItem(cycle_id=item.cycle_id, intent_id=item.intent_id, status=item.status)
            for item in result.items
        ],
        errors=[
            ClosePositionError(cycle_id=item.cycle_id, intent_id=item.intent_id, reason=item.reason)
            for item in result.errors
        ],
    )
