"""Application entry point: run with `hypercorn src.main:app` from `backend/`."""

import asyncio
import logging
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager, suppress
from datetime import datetime, timedelta
from typing import Any, cast

from fastapi import FastAPI, Request, Response, status
from fastapi.exception_handlers import request_validation_exception_handler
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from src.api.v1.account_observation import router as account_observation_router
from src.api.v1.analysis import router as analysis_router
from src.api.v1.auth import router as auth_router
from src.api.v1.autopilot import router as autopilot_router
from src.api.v1.context import router as context_router
from src.api.v1.decisions import router as decisions_router
from src.api.v1.exchange import router as exchange_router
from src.api.v1.health import router as health_router
from src.api.v1.llm import router as llm_router
from src.api.v1.manual_exit import router as manual_exit_router
from src.api.v1.market import router as market_router
from src.api.v1.operations import router as operations_router
from src.api.v1.strategies import router as strategies_router
from src.api.v1.stream import router as stream_router
from src.api.v1.trading import router as trading_router
from src.core.logging import (
    CORRELATION_ID_HEADER,
    bind_correlation_id,
    get_correlation_id,
    setup_logging,
)
from src.core.metrics import MetricsRegistry
from src.core.settings import get_settings
from src.db.session import async_session_factory, engine
from src.dependencies.account_observation import build_account_observation
from src.dependencies.autopilot import build_autopilot
from src.dependencies.context import build_context_source_resources
from src.dependencies.llm_runtime import build_llm_resources
from src.dependencies.runtime import build_trading_runtime
from src.dependencies.strategy_research import build_strategy_selector, strategy_catalog
from src.domain.common import TradingEnvironment
from src.domain.context.pipeline import MarketContextPayload
from src.domain.events import EventSource, PlatformEvent
from src.domain.market.models import Candle
from src.exceptions import AppError
from src.infrastructure.bybit.client import BybitHttpClient
from src.infrastructure.bybit.rest import BybitRestClient
from src.infrastructure.persistence.repositories.admin_sessions import AdminSessionRepository
from src.infrastructure.persistence.repositories.context_pipeline import ContextPipelineRepository
from src.infrastructure.persistence.repositories.market_data import CandleRepository
from src.infrastructure.persistence.repositories.operations import OperationsRepository
from src.infrastructure.persistence.repositories.strategy_evaluations import (
    StrategyEvaluationRepository,
)
from src.infrastructure.persistence.strategy_replay import StrategyReplayArchive
from src.infrastructure.preview.feed import PreviewMarketFeed
from src.infrastructure.preview.market import PreviewMarketGateway
from src.infrastructure.streaming.broadcaster import Broadcaster
from src.infrastructure.streaming.hub import StreamHub
from src.infrastructure.streaming.notify_bridge import NotifyListener
from src.services.auth import AdminAuthService
from src.services.context_snapshot import ContextPipelineReadService
from src.services.instrument_service import InstrumentService
from src.services.portfolio import PortfolioService
from src.services.ports.bybit import BybitMarketGateway
from src.services.runtime_market import RuntimeMarketFeed
from src.services.strategy_microstructure import StrategyMicrostructureCollector
from src.services.strategy_observer import StrategyObserver
from src.services.stream_metrics import StreamMetricsTracker
from src.services.stream_snapshot import StreamSnapshotProvider
from src.services.time_sync import TimeSyncError

setup_logging()
settings = get_settings()
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    """Log startup and dispose the DB pool on shutdown.

    The database is deliberately NOT probed here: the process must start in
    paper mode without PostgreSQL and report its state via /health/ready.
    """
    logger.info(
        "🚀 Starting %s (trading_mode=%s)",
        settings.app.name,
        settings.bybit.trading_mode,
    )
    # One process-wide Bybit HTTP transport (spec §2); read-only market data
    # needs no API key. Public demo streams reuse mainnet data (ADR-0002).
    rest_metrics = MetricsRegistry()
    bybit_transport = BybitHttpClient.for_environment(
        settings.bybit.environment,
        timeout_seconds=settings.bybit.bybit_http_timeout_seconds,
        max_concurrency=settings.bybit.bybit_http_max_concurrency,
        metrics=rest_metrics,
    )
    market_gateway: BybitMarketGateway
    if settings.app.preview_mode:
        preview_gateway = PreviewMarketGateway()
        market_gateway = preview_gateway
    else:
        preview_gateway = None
        market_gateway = BybitRestClient(
            bybit_transport, max_kline_pages=settings.bybit.bybit_klines_max_pages
        )
    app.state.bybit_market = market_gateway
    app.state.instrument_service = InstrumentService(
        app.state.bybit_market,
        settings.bybit.bybit_tracked_symbols,
        ttl_seconds=settings.bybit.bybit_instruments_ttl_seconds,
    )
    # Streaming hub (T1.8): слушает bridge worker -> backend (ADR-0003) и
    # раздаёт события WS-подключениям через локальный fan-out. Слушатель
    # сам переживает недоступность PostgreSQL (backend стартует без БД).
    snapshot_provider = StreamSnapshotProvider(
        app.state.bybit_market,
        async_session_factory,
        CandleRepository,
        trading_mode=settings.bybit.trading_mode,
        stale_after=timedelta(seconds=settings.market_data.market_data_stale_after_seconds),
        event_source=EventSource.PREVIEW_SYNTHETIC
        if settings.app.preview_mode
        else EventSource.BYBIT,
    )
    # M1-метрики потока (T1.9, spec §10): трекер наблюдает ретрансляцию
    # bridge -> broadcaster и питает read-only эндпоинт /api/v1/stream/metrics.
    stream_metrics = StreamMetricsTracker(
        settings.bybit.bybit_tracked_symbols,
        stale_after=timedelta(seconds=settings.market_data.market_data_stale_after_seconds),
        component="preview.synthetic" if settings.app.preview_mode else "bybit.ws.public",
    )
    runtime_feed = RuntimeMarketFeed(
        settings.bybit.bybit_tracked_symbols,
        stale_after=timedelta(seconds=settings.risk.risk_data_max_age_seconds),
        max_trades=(
            20000 if settings.autopilot.signal_mode != "llm" or settings.strategies.enabled else 100
        ),
        exchange_now=bybit_transport.exchange_clock.now
        if settings.autopilot.all_strategy_demo
        else None,
    )
    strategy_symbols = tuple(
        symbol
        for symbol in settings.bybit.bybit_tracked_symbols
        if (market_policy := settings.strategies.for_symbol(symbol)).active
        or market_policy.observe_legacy
    )
    strategy_collector = (
        StrategyMicrostructureCollector(
            strategy_symbols,
            trade_window=timedelta(seconds=max(5, settings.strategies.candle.trade_window_seconds)),
            exchange_now=bybit_transport.exchange_clock.now
            if settings.autopilot.all_strategy_demo
            else None,
        )
        if settings.strategies.enabled
        else None
    )
    strategy_observer: StrategyObserver | None = None
    app.state.strategy_catalog = strategy_catalog(settings)

    def observe_runtime(event: PlatformEvent[Any]) -> None:
        stream_metrics.observe(event)
        runtime_feed.observe(event)
        if strategy_collector is not None:
            strategy_collector.observe(event)
        if strategy_observer is not None:
            strategy_observer.observe(event)

    def mark_bridge_gap(reason: str) -> None:
        runtime_feed.mark_bridge_gap(reason)
        if strategy_collector is not None:
            strategy_collector.mark_bridge_gap(reason)

    broadcaster = Broadcaster(
        quotes_throttle_per_second=settings.streaming.streaming_quotes_throttle_per_second,
        subscriber_queue_maxsize=settings.streaming.streaming_subscriber_queue_maxsize,
    )
    stream_hub = StreamHub(
        broadcaster=broadcaster,
        snapshot_provider=snapshot_provider,
        listener=None
        if settings.app.preview_mode
        else NotifyListener(
            settings.db.database_url.replace("postgresql+asyncpg", "postgresql"),
            channel=settings.streaming.streaming_notify_channel,
            on_gap=mark_bridge_gap,
        ),
        observer=observe_runtime,
    )
    app.state.stream_hub = stream_hub
    app.state.stream_metrics = stream_metrics
    app.state.rest_metrics = rest_metrics
    app.state.admin_auth = AdminAuthService(
        async_session_factory,
        settings.auth,
        repository_factory=AdminSessionRepository,
    )
    trading_runtime = build_trading_runtime(
        settings,
        async_session_factory,
        runtime_feed,
        app.state.instrument_service,
        app.state.bybit_market,
        bybit_transport,
    )
    app.state.trading_runtime = trading_runtime
    portfolio = PortfolioService(
        async_session_factory,
        OperationsRepository,
        trading_runtime,
        runtime_feed.cache,
        environment=cast(TradingEnvironment, settings.bybit.trading_mode.value),
        max_age=timedelta(seconds=settings.risk.risk_data_max_age_seconds),
        sample_seconds=settings.trading.portfolio_sample_seconds,
        max_points=settings.trading.portfolio_history_max_points,
    )
    app.state.portfolio = portfolio
    app.state.runtime_market_feed = runtime_feed
    context_fetcher, source_policy, source_checker = build_context_source_resources(settings)

    @asynccontextmanager
    async def pipeline_repositories() -> AsyncGenerator[ContextPipelineRepository, None]:
        async with async_session_factory() as session:
            yield ContextPipelineRepository(session)

    app.state.context_source_policy = source_policy
    app.state.context_source_checker = source_checker
    app.state.context_queries = ContextPipelineReadService(
        pipeline_repositories, settings.news.pipeline
    )
    llm_resources = build_llm_resources(
        settings,
        async_session_factory,
        app.state.context_queries,
        runtime_feed.cache,
        trading_runtime,
        app.state.instrument_service,
        history_market=app.state.bybit_market,
    )
    if strategy_collector is not None:

        async def strategy_news(symbol: str, as_of: datetime) -> dict[str, Any] | None:
            try:
                snapshot = await app.state.context_queries.latest_snapshot(
                    symbols=(symbol,), as_of=as_of
                )
                if (
                    snapshot is None
                    or snapshot.generated_at is None
                    or not snapshot.as_of <= snapshot.generated_at <= as_of < snapshot.valid_until
                ):
                    return None
                context = MarketContextPayload.model_validate(snapshot.payload)
            except (AppError, ValueError):
                return None
            risk = context.market_regime_context.risk_level
            trends = sorted({row.kind for row in context.trends if row.as_of <= as_of})
            return {
                "snapshot_id": snapshot.id,
                "risk": risk,
                "trends": trends,
                "news_shock": risk == "elevated" and "news_burst" in trends,
                "as_of": snapshot.as_of.isoformat(),
                "generated_at": snapshot.generated_at.isoformat(),
                "valid_until": snapshot.valid_until.isoformat(),
            }

        selector = build_strategy_selector(settings, async_session_factory, llm_resources.transport)
        replay_directory = settings.strategies.replay_directory
        capture = StrategyReplayArchive(replay_directory).write if replay_directory else None
        strategy_observer = StrategyObserver(
            settings.strategies,
            strategy_symbols,
            market_gateway,
            bybit_transport.exchange_clock,
            app.state.instrument_service,
            trading_runtime.fee_rate,
            async_session_factory,
            strategy_collector,
            news=strategy_news,
            legacy_policy=settings.autopilot.scalp,
            legacy_notional=settings.autopilot.target_notional,
            legacy_market=runtime_feed.cache,
            journal=StrategyEvaluationRepository,
            capture=capture,
            selector=selector,
            retain_signals=settings.autopilot.all_strategy_demo,
        )
    app.state.llm_service = llm_resources.service
    llm_resources.worker.start()
    await stream_hub.start()
    preview_feed = None
    if preview_gateway is not None:

        def publish_preview(event: PlatformEvent[Any]) -> None:
            broadcaster.publish(event)
            observe_runtime(event)

        async def store_preview_candles(candles: list[Candle]) -> None:
            async with async_session_factory() as session:
                await CandleRepository(session).save_candles(candles)

        preview_feed = PreviewMarketFeed(
            preview_gateway, publish_preview, store_closed_candles=store_preview_candles
        )
        await preview_feed.start()
    await trading_runtime.start()
    if strategy_observer is not None:
        strategy_observer.start()
    autopilot = build_autopilot(
        settings,
        async_session_factory,
        trading_runtime,
        llm_resources.service,
        runtime_feed.cache,
        app.state.instrument_service,
        app.state.context_queries,
        history_market=app.state.bybit_market,
        history_clock=bybit_transport.exchange_clock,
        llm_transport=llm_resources.transport,
        strategy_observer=strategy_observer,
    )
    app.state.autopilot = autopilot
    if strategy_observer is not None and settings.autopilot.all_strategy_demo:
        strategy_observer.set_signal_listener(autopilot.signal_committed)
    autopilot.start_worker()
    account_observation = build_account_observation(settings)
    app.state.account_observation = account_observation
    await account_observation.start()
    portfolio_task = asyncio.create_task(portfolio.run_sampler(), name="portfolio-equity-sampler")
    clock_task = None
    if settings.autopilot.all_strategy_demo:

        async def refresh_exchange_clock() -> None:
            while True:
                try:
                    await bybit_transport.exchange_clock.synchronize(refresh_before_seconds=10)
                except TimeSyncError as error:
                    logger.warning("DEMO market clock unavailable (%s)", error.reason)
                await asyncio.sleep(5)

        clock_task = asyncio.create_task(refresh_exchange_clock(), name="demo-market-clock")
    try:
        yield
    finally:
        if strategy_observer is not None:
            await strategy_observer.close()
        await autopilot.close()
        await account_observation.stop()
        await llm_resources.close()
        portfolio_task.cancel()
        if clock_task is not None:
            clock_task.cancel()
            with suppress(asyncio.CancelledError):
                await clock_task
        with suppress(asyncio.CancelledError):
            await portfolio_task
        await trading_runtime.stop()
        if preview_feed is not None:
            await preview_feed.close()
        await stream_hub.stop()
        await bybit_transport.aclose()
        await context_fetcher.aclose()
        await engine.dispose()
    logger.info("✅ Shutdown complete")


app = FastAPI(
    title=settings.app.name,
    lifespan=lifespan,
    docs_url=None,
    redoc_url=None,
    openapi_url=None,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=list(settings.app.cors_origins),
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
    expose_headers=[CORRELATION_ID_HEADER],
)


@app.middleware("http")
async def correlation_id_middleware(
    request: Request, call_next: Callable[[Request], Awaitable[Response]]
) -> Response:
    """Bind a correlation id to the request context and echo it in the response."""
    correlation_id = bind_correlation_id(request.headers.get(CORRELATION_ID_HEADER))
    response = await call_next(request)
    response.headers[CORRELATION_ID_HEADER] = correlation_id
    if _private_api(request):
        response.headers["Cache-Control"] = "no-store"
    return response


def _private_api(request: Request) -> bool:
    return request.url.path.startswith(
        (
            "/api/v1/auth/",
            "/api/v1/orders",
            "/api/v1/executions",
            "/api/v1/trades",
            "/api/v1/account/",
            "/api/v1/trading/",
            "/api/v1/system/",
            "/api/v1/context",
            "/api/v1/analysis",
            "/api/v1/llm",
            "/api/v1/autopilot",
            "/api/v1/strategies",
            "/api/v1/decisions",
            "/api/v1/events",
        )
    )


def _private_error(code: str, detail: str, details: Any = None) -> dict[str, Any]:
    return {
        "code": code,
        "message": detail,
        "detail": detail,
        "details": details if details is not None else {},
        "trace_id": get_correlation_id(),
    }


@app.exception_handler(RequestValidationError)
async def validation_error_handler(request: Request, exc: RequestValidationError) -> Response:
    """Стандартный error envelope приватного API без эха паролей/input."""
    if not _private_api(request):
        return await request_validation_exception_handler(request, exc)
    return JSONResponse(
        status_code=422,
        content=_private_error(
            "VALIDATION_ERROR",
            "Request validation failed.",
            [
                {"location": list(error["loc"]), "type": error["type"], "message": error["msg"]}
                for error in exc.errors()
            ],
        ),
    )


@app.exception_handler(AppError)
async def app_error_handler(request: Request, exc: AppError) -> JSONResponse:
    """Map domain/infrastructure errors to HTTP; internal causes stay in logs."""
    if exc.status_code >= status.HTTP_500_INTERNAL_SERVER_ERROR:
        logger.error("❌ %s on %s: %s", type(exc).__name__, request.url.path, exc)
    content = (
        _private_error(getattr(exc, "reason", type(exc).__name__), exc.detail)
        if _private_api(request)
        else {"detail": exc.detail}
    )
    return JSONResponse(status_code=exc.status_code, content=content)


@app.exception_handler(Exception)
async def unexpected_error_handler(request: Request, exc: Exception) -> JSONResponse:
    """Last-resort handler: never leak internals to the client."""
    logger.exception("❌ Unexpected error on %s", request.url.path)
    return JSONResponse(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        content=_private_error("INTERNAL_ERROR", "Internal server error")
        if _private_api(request)
        else {"detail": "Internal server error"},
    )


app.include_router(health_router)
app.include_router(account_observation_router)
app.include_router(exchange_router)
app.include_router(market_router)
app.include_router(stream_router)
app.include_router(auth_router)
app.include_router(trading_router)
app.include_router(operations_router)
app.include_router(manual_exit_router)
app.include_router(context_router)
app.include_router(analysis_router)
app.include_router(llm_router)
app.include_router(autopilot_router)
app.include_router(strategies_router)
app.include_router(decisions_router)
