"""Service health endpoints: liveness and readiness.

Readiness checks critical dependencies (PostgreSQL) and reports 503 while
they are unavailable, so an orchestrator can keep the pod out of rotation.
"""

import logging

from fastapi import APIRouter, Response, status
from pydantic import BaseModel, Field

from src.core.settings import TradingMode, get_settings
from src.dependencies.services import HealthServiceDep

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/health", tags=["health"])


class LivenessResponse(BaseModel):
    status: str = Field(description="Process is alive.", examples=["ok"])


class ReadinessResponse(BaseModel):
    status: str = Field(description="Service readiness.", examples=["ready"])
    trading_mode: TradingMode = Field(
        description="Configured trading environment.", examples=["paper"]
    )
    database: str = Field(description="PostgreSQL availability.", examples=["ok"])


@router.get(
    "/live",
    response_model=LivenessResponse,
    summary="Liveness probe",
    description="Returns 200 while the process is running; no dependency checks.",
    response_description="Process is alive.",
    operation_id="getHealthLive",
)
async def get_health_live() -> LivenessResponse:
    """Report process liveness."""
    return LivenessResponse(status="ok")


@router.get(
    "/ready",
    response_model=ReadinessResponse,
    summary="Readiness probe",
    description=(
        "Checks critical dependencies (PostgreSQL). "
        "Returns 503 while the database is unreachable."
    ),
    response_description="Service is ready to serve traffic.",
    operation_id="getHealthReady",
    responses={
        status.HTTP_503_SERVICE_UNAVAILABLE: {
            "description": "A critical dependency is unavailable.",
            "model": ReadinessResponse,
        },
    },
)
async def get_health_ready(
    response: Response,
    health_service: HealthServiceDep,
) -> ReadinessResponse:
    """Report readiness based on critical dependency checks."""
    settings = get_settings()
    if not await health_service.database_is_up():
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
        return ReadinessResponse(
            status="not_ready", trading_mode=settings.bybit.trading_mode, database="unavailable"
        )
    return ReadinessResponse(
        status="ready", trading_mode=settings.bybit.trading_mode, database="ok"
    )
