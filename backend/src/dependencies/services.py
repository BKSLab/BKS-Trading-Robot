"""DI factories for application services."""

from __future__ import annotations

from datetime import timedelta
from typing import Annotated, cast

from fastapi import Depends, Request
from starlette.requests import HTTPConnection

from src.core.settings import get_settings
from src.dependencies.db_session import SessionFactoryDep
from src.infrastructure.persistence.repositories.market_data import CandleRepository
from src.infrastructure.streaming.hub import StreamHub
from src.services.health_service import HealthService
from src.services.instrument_service import InstrumentService
from src.services.market_query_service import MarketQueryService
from src.services.ports.bybit import BybitMarketGateway
from src.services.stream_metrics import StreamMetricsTracker


def get_health_service(session_factory: SessionFactoryDep) -> HealthService:
    """Build the health service over the request session factory."""
    return HealthService(session_factory)


def get_market_gateway(request: Request) -> BybitMarketGateway:
    """Process-wide read-only Bybit market client created in lifespan."""
    return cast(BybitMarketGateway, request.app.state.bybit_market)


def get_instrument_service(request: Request) -> InstrumentService:
    """Process-wide instrument metadata cache created in lifespan."""
    return cast(InstrumentService, request.app.state.instrument_service)


def get_stream_hub(connection: HTTPConnection) -> StreamHub:
    """Process-wide stream hub (bridge relay + local fan-out) from lifespan."""
    return cast(StreamHub, connection.app.state.stream_hub)


def get_stream_metrics(request: Request) -> StreamMetricsTracker:
    """M1-метрики потока (T1.9); без lifespan — свежий пустой трекер."""
    tracker = getattr(request.app.state, "stream_metrics", None)
    if tracker is None:
        tracker = StreamMetricsTracker((), stale_after=timedelta.max)
    return cast(StreamMetricsTracker, tracker)


def get_market_query_service(
    session_factory: SessionFactoryDep,
    gateway: MarketGatewayDep,
) -> MarketQueryService:
    """Build the market query service over the gateway and the candles repository."""
    settings = get_settings()
    return MarketQueryService(
        gateway,
        session_factory,
        CandleRepository,
        symbols=settings.bybit.bybit_tracked_symbols,
        trading_mode=settings.bybit.trading_mode,
        stale_after=timedelta(
            seconds=settings.market_data.market_data_stale_after_seconds
        ),
    )


HealthServiceDep = Annotated[HealthService, Depends(get_health_service)]
MarketGatewayDep = Annotated[BybitMarketGateway, Depends(get_market_gateway)]
InstrumentServiceDep = Annotated[InstrumentService, Depends(get_instrument_service)]
MarketQueryServiceDep = Annotated[MarketQueryService, Depends(get_market_query_service)]
StreamHubDep = Annotated[StreamHub, Depends(get_stream_hub)]
StreamMetricsDep = Annotated[StreamMetricsTracker, Depends(get_stream_metrics)]
