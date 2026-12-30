"""Роутер `/api/v1/exchange` — сводный статус платформы (T1.7, spec §6)."""

import logging

from fastapi import APIRouter, Depends, status

from src.dependencies.auth import require_admin
from src.dependencies.services import MarketQueryServiceDep
from src.schemas.market import ExchangeStatusResponse

logger = logging.getLogger(__name__)

router = APIRouter(
    prefix="/api/v1/exchange",
    tags=["exchange"],
    dependencies=[Depends(require_admin)],
    responses={401: {"description": "Administrator session required."}},
)


@router.get(
    "/status",
    response_model=ExchangeStatusResponse,
    summary="Статус платформы и подключений",
    description=(
        "Trading environment and mode, PostgreSQL and public exchange REST "
        "availability (with latency), market stream freshness from the latest "
        "candles in the database. All timestamps are UTC."
    ),
    response_description="Сводный статус: окружение, зависимости, свежесть потока.",
    operation_id="getExchangeStatus",
    responses={
        status.HTTP_500_INTERNAL_SERVER_ERROR: {
            "description": "Внутренняя ошибка при обращении к зависимостям.",
            "content": {"application/json": {"example": {"detail": "Failed to read candles."}}},
        },
    },
)
async def get_exchange_status(
    service: MarketQueryServiceDep,
) -> ExchangeStatusResponse:
    """Собрать сводный статус платформы."""
    logger.info("🚀 Запрос GET /api/v1/exchange/status")
    view = await service.get_exchange_status()
    logger.info(
        "✅ GET /api/v1/exchange/status: db=%s rest=%s stream=%s",
        view.database,
        view.rest,
        view.stream,
    )
    return ExchangeStatusResponse(
        environment=view.environment,
        trading_enabled=view.trading_enabled,
        database=view.database,
        rest=view.rest,
        rest_latency_ms=view.rest_latency_ms,
        stream=view.stream,
        source_time=view.source_time,
        received_at=view.received_at,
        is_stale=view.is_stale,
    )
