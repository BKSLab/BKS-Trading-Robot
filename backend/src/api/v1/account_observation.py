"""Authenticated reads of a background-produced mainnet account snapshot."""

from fastapi import APIRouter, Depends

from src.dependencies.account_observation import AccountObservationDep
from src.dependencies.auth import require_admin
from src.schemas.account_observation import AccountObservationResponse

router = APIRouter(
    prefix="/api/v1/account",
    tags=["account"],
    dependencies=[Depends(require_admin)],
    responses={401: {"description": "Administrator session required."}},
)


@router.get(
    "/observation",
    response_model=AccountObservationResponse,
    operation_id="getAccountObservation",
    summary="Read-only mainnet account snapshot",
    description=(
        "Reads the background observer's cached snapshot without exchange requests. "
        "Execution remains disabled. Order history and executions cover the last seven days "
        "for the configured tracked symbols; completeness flags describe bounded pagination."
    ),
)
async def get_observation(service: AccountObservationDep) -> AccountObservationResponse:
    return service.snapshot()
