"""Authenticated portfolio and independent operator commands (T3.6/T3.8)."""

from datetime import timedelta
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Path, Query, Request

from src.core.clock import system_utc_now
from src.core.settings import get_settings
from src.dependencies.auth import AdminDep, MutationAdminDep
from src.dependencies.operations import ContextObserverDep, OperationsDep, PortfolioDep
from src.dependencies.trading import TradingRuntimeDep
from src.domain.common import UtcDatetime
from src.exceptions import AppError, DomainValidationError
from src.schemas.portfolio import PortfolioSummaryResponse, TradeDetailResponse
from src.schemas.system import (
    AuditResponse,
    BulkCommandResponse,
    CommandError,
    CommandItem,
    ConfirmedCommand,
    MetricsResponse,
    SystemComponent,
    SystemStatusResponse,
    TradingCapabilities,
    TradingControlResponse,
    TradingLimitsResponse,
)

router = APIRouter(prefix="/api/v1", tags=["operations"])
ERRORS: dict[int | str, dict[str, Any]] = {
    401: {"description": "Administrator session required."},
    403: {"description": "Origin/CSRF rejected."},
    422: {"description": "Invalid or unconfirmed command."},
    503: {"description": "Database or trading runtime unavailable."},
}


def _metadata() -> dict[str, Any]:
    return dict(
        environment=get_settings().bybit.trading_mode.value,
        received_at=system_utc_now(),
        is_stale=False,
    )


@router.get(
    "/account/summary",
    response_model=PortfolioSummaryResponse,
    responses=ERRORS,
    summary="Read portfolio performance",
    operation_id="getAccountSummary",
    description="Closed cycles and observed equity; UTC half-open interval, at most 90 days.",
    response_description="Verified balances, fee completeness and performance methodology.",
)
async def account_summary(
    admin: AdminDep,
    service: PortfolioDep,
    period: Literal["day", "7d", "30d", "custom"] = "day",
    start: UtcDatetime | None = None,
    end: UtcDatetime | None = None,
) -> PortfolioSummaryResponse:
    """Return exact Decimal aggregates and explicit missing historical observations."""
    now = system_utc_now()
    until = end or now
    if period == "custom":
        if start is None or end is None:
            raise DomainValidationError("Custom interval requires start and end UTC.")
        since = start
    elif start is not None or end is not None:
        raise DomainValidationError("Use period=custom with explicit UTC bounds.")
    else:
        since = (
            now.replace(hour=0, minute=0, second=0, microsecond=0)
            if period == "day"
            else (now - timedelta(days=7 if period == "7d" else 30))
        )
    summary = await service.summary(since, until)
    return PortfolioSummaryResponse(
        **summary.model_dump(),
        environment=get_settings().bybit.trading_mode.value,
        received_at=now,
        is_stale=summary.equity_usdt is None,
        source_time=min(
            (item.price_time for item in summary.balances if item.price_time), default=None
        ),
    )


@router.get(
    "/trades/{identifier}",
    response_model=TradeDetailResponse,
    responses={**ERRORS, 404: {"description": "Trade not found in this environment."}},
    summary="Read complete trade details",
    operation_id="getTradeCycleDetails",
    description="Read all referenced entry/exit fills, orders and observed protection.",
    response_description="Exact execution-based quantities/prices or explicit incomplete facts.",
)
async def trade_detail(
    identifier: Annotated[str, Path(min_length=1, max_length=100)],
    admin: AdminDep,
    service: PortfolioDep,
) -> TradeDetailResponse:
    """Read a full cycle without guessing averages from a paginated execution list."""
    detail = await service.trade_detail(identifier)
    return TradeDetailResponse(**detail.model_dump(), **_metadata())


@router.get(
    "/system/status",
    response_model=SystemStatusResponse,
    responses=ERRORS,
    summary="Read operator status",
    operation_id="getSystemStatus",
    description="Actual local runtime observations and effective capabilities; no external probes.",
    response_description="Mode-scoped control state, component observations and configured limits.",
)
async def system_status(
    admin: AdminDep,
    service: OperationsDep,
    runtime: TradingRuntimeDep,
    context: ContextObserverDep,
) -> SystemStatusResponse:
    """Report observed state; missing strategy/LLM is explicitly not configured."""
    settings = get_settings()
    state = await service.controls()
    heartbeat, balance_at = runtime.public_health()
    now = system_utc_now()
    fresh = heartbeat is not None and timedelta(0) <= now - heartbeat <= timedelta(
        seconds=settings.risk.risk_private_stream_max_silence_seconds
    )
    enabled = runtime.is_ready and runtime.manual_enabled
    reconciliation_fresh = (
        runtime.reconciliation_healthy
        and runtime.last_reconciled_at is not None
        and timedelta(0)
        <= now - runtime.last_reconciled_at
        <= timedelta(seconds=settings.risk.risk_data_max_age_seconds)
    )
    ingestion = SystemComponent(component="ingestion", status="not_configured")
    if context is not None:
        try:
            health = await context.source_health(now)
            ingestion = SystemComponent(
                component="ingestion",
                status="healthy" if health.overall == "ok" else "degraded",
                last_message_at=max(
                    (item.last_success_at for item in health.sources if item.last_success_at),
                    default=None,
                ),
                detail=f"Source coverage: {health.overall}.",
            )
        except AppError:
            ingestion = SystemComponent(component="ingestion", status="unavailable")
    return SystemStatusResponse(
        **_metadata(),
        components=[
            SystemComponent(component="database", status="healthy"),
            SystemComponent(
                component="execution",
                status="healthy" if runtime.is_ready else "unavailable",
                last_message_at=balance_at,
            ),
            SystemComponent(
                component="market_stream" if service.environment == "paper" else "account_stream",
                status="healthy" if fresh else "degraded",
                last_message_at=heartbeat,
            ),
            SystemComponent(
                component="reconciliation",
                status="healthy" if reconciliation_fresh else "degraded",
                last_message_at=runtime.last_reconciled_at,
                detail="Last successful complete reconciliation; failures do not advance it.",
            ),
            SystemComponent(
                component="strategy",
                status="healthy" if settings.autopilot.enabled else "not_configured",
                detail="Bounded DEMO LLM policy configured; see autopilot control."
                if settings.autopilot.enabled else "Autonomous execution is not configured.",
            ),
            SystemComponent(
                component="llm",
                status=("healthy" if settings.llm.api_key else "unavailable")
                if settings.llm.enabled else "not_configured",
                detail="Provider configured with separate request and spending limits."
                if settings.llm.enabled else "LLM is disabled.",
            ),
            ingestion,
            SystemComponent(
                component="risk_manager",
                status="healthy",
                detail="Configured; every command independently validates current risk facts.",
            ),
        ],
        trading=TradingCapabilities(
            entries_paused=state.entries_paused,
            manual_orders_enabled=runtime.manual_enabled,
            runtime_ready=runtime.is_ready,
            can_resume=enabled,
            can_cancel_entries=runtime.is_ready,
            can_close_positions=(
                service.environment in ("paper", "demo")
                and state.entries_paused
                and enabled
                and reconciliation_fresh
            ),
            reason=None
            if enabled
            else "Trading commands require enabled configuration and ready runtime.",
        ),
        limits=TradingLimitsResponse(
            max_order_notional=settings.risk.risk_max_order_notional,
            max_open_positions=settings.risk.risk_max_open_positions,
            max_daily_loss=settings.risk.risk_max_daily_loss,
            verified_eth_demo_entry_max_order_notional=(
                settings.verified_eth_demo_entry_max_order_notional
            ),
        ),
    )


@router.post(
    "/trading/pause",
    response_model=TradingControlResponse,
    responses=ERRORS,
    summary="Pause new entries",
    operation_id="pauseTrading",
    description="Persist entry pause and audit; existing orders and protection are preserved.",
    response_description="Committed pause; already STARTED submissions may still complete.",
)
async def pause(
    command: ConfirmedCommand, request: Request, admin: MutationAdminDep, service: OperationsDep
) -> TradingControlResponse:
    """Pause entries independently of exchange availability."""
    state = await service.pause(True, actor=admin.username)
    autopilot = getattr(request.app.state, "autopilot", None)
    if autopilot is not None and autopilot.configured:
        control = await autopilot.control()
        if control is not None and control.enabled:
            await autopilot.command("pause", actor=admin.username)
    return TradingControlResponse(**state.model_dump(), **_metadata())


@router.post(
    "/trading/resume",
    response_model=TradingControlResponse,
    responses=ERRORS,
    summary="Resume configured entries",
    operation_id="resumeTrading",
    description="Clear the operator pause when runtime and manual commands are available.",
    response_description="Committed operator resume. Other admission pauses may still apply.",
)
async def resume(
    command: ConfirmedCommand, admin: MutationAdminDep, service: OperationsDep
) -> TradingControlResponse:
    """Resume does not change configuration or risk limits."""
    state = await service.pause(False, actor=admin.username)
    return TradingControlResponse(**state.model_dump(), **_metadata())


@router.post(
    "/trading/cancel-entries",
    response_model=BulkCommandResponse,
    responses=ERRORS,
    summary="Cancel own entry orders",
    operation_id="cancelEntryOrders",
    description="Bounded cancellation of normal BUY entries, preserving exit/protective orders.",
    response_description="Per-command receipts; an exchange request is not final cancellation.",
)
async def cancel_entries(
    command: ConfirmedCommand, admin: MutationAdminDep, service: OperationsDep
) -> BulkCommandResponse:
    """Report partial errors individually; do not turn cancellation into a sale."""
    items, errors = await service.cancel_entries(actor=admin.username)
    return BulkCommandResponse(
        **_metadata(),
        items=[CommandItem(intent_id=key, status=value) for key, value in items],
        errors=[CommandError(intent_id=key, reason=value) for key, value in errors],
    )


@router.get(
    "/events",
    response_model=AuditResponse,
    responses=ERRORS,
    summary="Read operator audit",
    operation_id="listOperatorEvents",
    description="Read a bounded mode-scoped page of operator actions.",
    response_description="Durable journal entries; no credentials.",
)
async def events(
    admin: AdminDep,
    service: OperationsDep,
    limit: Annotated[int, Query(ge=1, le=100)] = 50,
    offset: Annotated[int, Query(ge=0, le=10000)] = 0,
) -> AuditResponse:
    """Read durable pause/resume and later operator actions."""
    return AuditResponse(**_metadata(), items=await service.audit(limit, offset))


@router.get(
    "/system/metrics",
    response_model=MetricsResponse,
    responses=ERRORS,
    summary="Export observed metrics",
    operation_id="getSystemMetrics",
    description="Authenticated JSON metrics; absent observations remain null.",
    response_description="Backend-process market/HTTP observations and durable journal aggregates.",
)
async def metrics(request: Request, admin: AdminDep, service: OperationsDep) -> MetricsResponse:
    """Export measured values without exposing credentials, raw URLs or private payloads."""
    values = await service.metrics()
    stream = getattr(request.app.state, "stream_metrics", None)
    if stream is not None:
        stream.view()
        values.update(stream.registry.collect())
    rest = getattr(request.app.state, "rest_metrics", None)
    if rest is not None:
        values.update(rest.collect())
    return MetricsResponse(
        **_metadata(),
        metrics=values,
        unavailable=sorted(key for key, value in values.items() if value is None),
    )
