"""Приватный API собственных ордеров, фактических fills и аккаунта (T2.10)."""

import logging
from decimal import Decimal
from typing import Annotated, Any

from fastapi import APIRouter, Header, Path, Query

from src.core.clock import system_utc_now
from src.core.logging import get_correlation_id
from src.core.settings import get_settings
from src.dependencies.auth import AdminDep, MutationAdminDep
from src.dependencies.trading import TradingQueriesDep, TradingRuntimeDep
from src.domain.trading.models import ExchangeOrder, OrderIntent, SpotOrderRequest
from src.schemas.trading_api import (
    BalancesResponse,
    CancelResponse,
    ExecutionsResponse,
    OrderItem,
    OrderReceipt,
    OrderResponse,
    OrdersResponse,
    TradeCyclesResponse,
)
from src.services.runtime import confirmed_order_status

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/api/v1", tags=["trading"])
ERRORS: dict[int | str, dict[str, Any]] = {
    401: {"description": "Administrator session required."},
    403: {"description": "Untrusted Origin, CSRF failure or risk rejection."},
    404: {"description": "Intent not found in this environment."},
    409: {"description": "Order state conflicts with command."},
    422: {"description": "Invalid order parameters or missing Idempotency-Key."},
    503: {"description": "Runtime, exchange or database unavailable."},
}
Limit = Annotated[int, Query(ge=1, le=100, description="Maximum records per page.")]
Offset = Annotated[int, Query(ge=0, le=10000, description="Page offset.")]
OrderId = Annotated[str, Path(max_length=64, description="Local intent id or orderLinkId.")]


def _metadata() -> dict[str, Any]:
    return {
        "environment": get_settings().bybit.trading_mode.value,
        "received_at": system_utc_now(),
        "is_stale": False,
    }


def _item(intent: OrderIntent, order: ExchangeOrder | None, confirmed_qty: Decimal) -> OrderItem:
    status, complete = confirmed_order_status(intent, order, confirmed_qty)
    return OrderItem(
        intent_id=intent.intent_id,
        order_link_id=intent.order_link_id,
        status=status,
        request=intent.request,
        order=order,
        created_at=intent.created_at,
        confirmed_filled_qty=confirmed_qty,
        executions_complete=complete,
    )


@router.post(
    "/orders",
    status_code=202,
    response_model=OrderReceipt,
    summary="Accept order intent",
    description="Validate risk and persist intent/outbox atomically before any exchange POST.",
    response_description="Durable PENDING_SUBMISSION intent; replay returns its recorded state.",
    operation_id="createOrderIntent",
    responses=ERRORS,
)
async def create_order(
    request: SpotOrderRequest,
    admin: MutationAdminDep,
    runtime: TradingRuntimeDep,
    queries: TradingQueriesDep,
    idempotency_key: Annotated[
        str,
        Header(
            alias="Idempotency-Key",
            min_length=1,
            max_length=200,
            description="Required unique command key; retries return the same intent.",
        ),
    ],
) -> OrderReceipt:
    """Принять намерение без оптимистичного ACK/FILLED и без POST в запросе."""
    logger.info("🚀 POST /api/v1/orders")
    intent = await runtime.prepare(
        request,
        actor=admin.username,
        key=idempotency_key,
        correlation_id=get_correlation_id(),
    )
    logger.info("✅ order intent accepted (intent_id=%s)", intent.intent_id)
    entry = await queries.order(intent.intent_id)
    observed_status, _ = confirmed_order_status(
        intent,
        entry.order,
        sum((fill.qty for fill in entry.fills), Decimal(0)),
    )
    return OrderReceipt(
        intent_id=intent.intent_id,
        order_link_id=intent.order_link_id,
        status=observed_status,
        source_time=intent.created_at,
        **_metadata(),
    )


@router.get(
    "/orders",
    response_model=OrdersResponse,
    summary="List own order journal",
    description="Read a bounded page of local intents and confirmed exchange snapshots.",
    response_description="Orders in the configured environment.",
    operation_id="listOrders",
    responses=ERRORS,
)
async def list_orders(
    admin: AdminDep,
    service: TradingQueriesDep,
    limit: Limit = 50,
    offset: Offset = 0,
) -> OrdersResponse:
    """Читать журнал, не запрашивая Bybit из браузерного request."""
    rows = await service.orders(limit, offset)
    return OrdersResponse(
        items=[_item(intent, order, quantity) for intent, order, quantity in rows],
        limit=limit,
        offset=offset,
        **_metadata(),
    )


@router.get(
    "/orders/{identifier}",
    response_model=OrderResponse,
    summary="Read order details",
    description="Read intent, exchange snapshot, deduplicated executions and trade cycle.",
    response_description="Order journal in this environment.",
    operation_id="getOrder",
    responses=ERRORS,
)
async def get_order(
    identifier: OrderId, admin: AdminDep, service: TradingQueriesDep
) -> OrderResponse:
    """Вернуть подтверждённые факты одного намерения."""
    entry = await service.order(identifier)
    return OrderResponse(
        item=_item(entry.intent, entry.order, sum((fill.qty for fill in entry.fills), Decimal(0))),
        fills=entry.fills,
        trade_cycle=entry.trade_cycle,
        source_time=entry.order.updated_at if entry.order else entry.intent.created_at,
        **_metadata(),
    )


@router.post(
    "/orders/{identifier}/cancel",
    status_code=202,
    response_model=CancelResponse,
    summary="Request order cancellation",
    description="Cancel a queued command locally or request exchange cancellation.",
    response_description="Local cancellation or pending cancellation command.",
    operation_id="cancelOrder",
    responses=ERRORS,
)
async def cancel_order(
    identifier: OrderId,
    admin: MutationAdminDep,
    runtime: TradingRuntimeDep,
) -> CancelResponse:
    """Отменить без оптимистичного CANCELED для биржевой заявки."""
    intent_id, command_status = await runtime.cancel(identifier, actor=admin.username)
    return CancelResponse(intent_id=intent_id, status=command_status, **_metadata())


@router.get(
    "/executions",
    response_model=ExecutionsResponse,
    summary="Read confirmed executions",
    description="Read actual fills and fees from the local durable journal.",
    response_description="Execution page.",
    operation_id="listExecutions",
    responses=ERRORS,
)
async def executions(
    admin: AdminDep,
    service: TradingQueriesDep,
    limit: Limit = 50,
    offset: Offset = 0,
) -> ExecutionsResponse:
    """Читать фактические исполнения; один ACK не создаёт fill."""
    return ExecutionsResponse(items=await service.executions(limit, offset), **_metadata())


@router.get(
    "/trades",
    response_model=TradeCyclesResponse,
    summary="Read logical trade cycles",
    description="Read journaled entry/exit cycles, fees and realized PnL.",
    response_description="Trade cycle page.",
    operation_id="listTradeCycles",
    responses=ERRORS,
)
async def trades(
    admin: AdminDep,
    service: TradingQueriesDep,
    limit: Limit = 50,
    offset: Offset = 0,
) -> TradeCyclesResponse:
    """Читать логические сделки текущего режима."""
    return TradeCyclesResponse(items=await service.trades(limit, offset), **_metadata())


@router.get(
    "/account/balances",
    response_model=BalancesResponse,
    summary="Read cached account balances",
    description="Read runtime account cache with last successful sync and explicit freshness.",
    response_description="Balances without credentials.",
    operation_id="getAccountBalances",
    responses=ERRORS,
)
async def balances(admin: AdminDep, runtime: TradingRuntimeDep) -> BalancesResponse:
    """Вернуть кеш единственного authoritative аккаунта процесса."""
    items, synced, stale = runtime.balances()
    metadata = _metadata()
    metadata["is_stale"] = stale
    return BalancesResponse(items=items, last_sync=synced, source_time=synced, **metadata)
