"""Bybit V5 private order/execution REST client (T2.2 read side; T2.6 commands; spec §4.2).

Query side of `BybitTradingGateway` (src/services/ports/bybit.py): open
orders, order history and executions (fills). These endpoints are the REST
fallback for bootstrap/reconciliation when the private WS stream is
unavailable (spec §5.3).

Command side (T2.6): submit/amend/cancel поверх того же подписанного
транспорта (`post_signed`, POST /v5/order/*). Специфика спота (ADR-0002 §5):
`marketUnit=baseCoin` всегда указывается явно для market-ордеров (qty
платформы — в базовой валюте), `timeInForce` — только для Limit, прикреплённые
TP/SL — только к Spot Limit. Spot-only: `isLeverage` никогда не отправляется
(плечо запрещено, риск-домен).

All payloads cross the boundary through `mappers`, so callers receive domain
models: Decimal values, UTC timestamps, internal order statuses via
`map_bybit_status` (BYBIT_TO_INTERNAL, T2.4). `execId` stays the fill
deduplication key (spec §5.2).

Rate limits (ADR-0002 §6): create/cancel — 10/с (spot 20/с), order
realtime/history/execution list — 50/с, fee-rate — 5/с per UID; the shared
semaphore in `BybitHttpClient` keeps the process comfortably below.
"""

from decimal import Decimal
from typing import Any

from src.core.clock import UtcNow, system_utc_now
from src.domain.trading.enums import OrderFilter, OrderType
from src.domain.trading.models import ExchangeOrder, Fill, SpotOrderRequest, SubmissionAck
from src.infrastructure.bybit.auth import BybitRequestSigner
from src.infrastructure.bybit.client import BybitHttpClient
from src.infrastructure.bybit.errors import BybitApiError, ValidationError
from src.infrastructure.bybit.mappers import (
    map_exchange_order,
    map_fill,
    map_submission_ack,
)
from src.services.ports.bybit import BeforeOrderSend

_CATEGORY = "spot"
# Лимиты Bybit: order/realtime и order/history — до 50 на страницу,
# execution/list — до 100 (ADR-0002 §6, спека §4.2).
_OPEN_ORDERS_LIMIT = 50
_ORDER_HISTORY_LIMIT = 50
_EXECUTIONS_LIMIT = 100


def _order_create_payload(order: SpotOrderRequest) -> dict[str, Any]:
    """SpotOrderRequest -> тело POST /v5/order/create (ADR-0002 §5).

    Специфика спота: `marketUnit=baseCoin` для market-ордеров (qty платформы —
    в базовой валюте, трактовка явная, не дефолт quoteCoin), `timeInForce` —
    только для Limit, `orderFilter` — всегда явно, TP/SL-поля — только когда
    заданы (прикреплённые TP/SL валидны только для Spot Limit).
    """
    payload: dict[str, Any] = {
        "category": _CATEGORY,
        "symbol": order.symbol,
        "side": order.side.value,
        "orderType": order.order_type.value,
        "qty": str(order.qty),
        "orderLinkId": order.order_link_id,
        "orderFilter": order.order_filter.value,
    }
    if order.order_type == OrderType.LIMIT:
        payload["timeInForce"] = order.time_in_force.value
        payload["price"] = str(order.price)
    elif order.order_filter == OrderFilter.ORDER:
        payload["marketUnit"] = "baseCoin"
        if order.slippage_tolerance is not None:
            payload["slippageToleranceType"] = "Percent"
            payload["slippageTolerance"] = str(order.slippage_tolerance)
    if order.trigger_price is not None:
        payload["triggerPrice"] = str(order.trigger_price)
    if order.take_profit is not None:
        payload["takeProfit"] = str(order.take_profit)
    if order.stop_loss is not None:
        payload["stopLoss"] = str(order.stop_loss)
    if order.tp_order_type is not None:
        payload["tpOrderType"] = order.tp_order_type.value
    if order.sl_order_type is not None:
        payload["slOrderType"] = order.sl_order_type.value
    if order.tp_limit_price is not None:
        payload["tpLimitPrice"] = str(order.tp_limit_price)
    if order.sl_limit_price is not None:
        payload["slLimitPrice"] = str(order.sl_limit_price)
    return payload


class BybitOrderClient:
    """Private order reads: open orders, history, executions (spot)."""

    def __init__(
        self,
        transport: BybitHttpClient,
        signer: BybitRequestSigner,
        *,
        utc_now: UtcNow = system_utc_now,
        max_pages: int = 20,
    ) -> None:
        if max_pages < 1:
            raise ValueError("max_pages must be positive")
        self._transport = transport
        self._signer = signer
        self._utc_now = utc_now
        self._max_pages = max_pages

    async def open_orders(self, symbol: str) -> list[ExchangeOrder]:
        """Currently open exchange orders incl. untriggered TP/SL (openOnly=0).

        Bootstrap/reconciliation source per spec §4.2; сверка с orderLinkId
        разрешает UNKNOWN_SUBMISSION без слепых повторов (спека §8.3).
        """
        items = await self._read_paginated(
            "/v5/order/realtime",
            {
                "category": _CATEGORY,
                "symbol": symbol,
                "openOnly": 0,
                "limit": _OPEN_ORDERS_LIMIT,
            },
        )
        by_id: dict[str, ExchangeOrder] = {}
        for item in items:
            order = map_exchange_order(item)
            key = order.order_id or order.order_link_id
            previous = by_id.get(key)
            if previous is None or order.updated_at >= previous.updated_at:
                by_id[key] = order
        return list(by_id.values())

    async def order_history(
        self,
        symbol: str,
        *,
        limit: int = _ORDER_HISTORY_LIMIT,
        cursor: str | None = None,
    ) -> tuple[list[ExchangeOrder], str | None]:
        """Завершённые/исторические заявки (spec §4.2).

        Returns the page plus `nextPageCursor` for forward paging; None means
        the last page. One page is one exchange request — pacing stays with
        the caller (50/с per UID, ADR-0002 §6).
        """
        result = await self._transport.get_signed(
            "/v5/order/history",
            {"category": _CATEGORY, "symbol": symbol, "limit": limit, "cursor": cursor},
            self._signer,
        )
        orders = [
            map_exchange_order(item) for item in self._result_list(result, "/v5/order/history")
        ]
        next_cursor = result.get("nextPageCursor")
        return orders, next_cursor if isinstance(next_cursor, str) and next_cursor else None

    async def read_order_by_id(
        self,
        symbol: str,
        *,
        order_id: str,
        order_filter: OrderFilter,
        terminal_status: str | None = None,
    ) -> ExchangeOrder | None:
        """Exact realtime first, then include terminal states omitted by ordinary history."""
        params = {
            "category": _CATEGORY,
            "symbol": symbol,
            "orderId": order_id,
            "orderFilter": order_filter.value,
        }
        statuses = dict.fromkeys((terminal_status, "Cancelled", "Rejected", "Deactivated"))
        reads = [
            ("/v5/order/realtime", None),
            *(("/v5/order/history", status) for status in statuses if status is not None),
        ]
        for path, status in reads:
            result = await self._transport.get_signed(
                path, {**params, "orderStatus": status}, self._signer
            )
            rows = self._result_list(result, path)
            if not rows:
                continue
            if len(rows) != 1:
                raise BybitApiError("Bybit exact order read returned multiple orders.")
            order = map_exchange_order(rows[0])
            if (
                order.order_id != order_id
                or order.symbol != symbol
                or (status is not None and order.exchange_status != status)
            ):
                raise BybitApiError("Bybit exact order read returned conflicting facts.")
            return order
        return None

    async def executions(
        self,
        symbol: str,
        since_ms: int | None = None,
        *,
        limit: int = _EXECUTIONS_LIMIT,
    ) -> list[Fill]:
        """Фактические исполнения с комиссиями (spec §4.2; `execId` дедуплицирует повторы).

        `since_ms` фильтрует по `execTime` биржи (UTC ms). Хвост читается по
        cursor: одинаковое время нескольких fills не теряет исполнения.
        """
        items = await self._read_paginated(
            "/v5/execution/list",
            {
                "category": _CATEGORY,
                "symbol": symbol,
                "limit": limit,
                "startTime": since_ms,
            },
        )
        observed_at = self._utc_now()
        by_id: dict[str, Fill] = {}
        for item in items:
            fill = map_fill(item, observed_at=observed_at)
            by_id.setdefault(fill.exec_id, fill)
        return list(by_id.values())

    async def _read_paginated(self, path: str, params: dict[str, Any]) -> list[Any]:
        """Вернуть полную выборку или ошибку; неполный снимок не считается сверкой."""
        items: list[Any] = []
        cursor: str | None = None
        seen_cursors: set[str] = set()
        for _ in range(self._max_pages):
            result = await self._transport.get_signed(
                path, {**params, "cursor": cursor}, self._signer
            )
            items.extend(self._result_list(result, path))
            next_cursor = result.get("nextPageCursor")
            if next_cursor is None or next_cursor == "":
                return items
            if not isinstance(next_cursor, str) or next_cursor in seen_cursors:
                raise BybitApiError(f"Bybit REST {path} returned an invalid/repeated cursor")
            seen_cursors.add(next_cursor)
            cursor = next_cursor
        raise BybitApiError(f"Bybit REST {path} exceeded the configured pagination limit")

    # Блок команд (T2.6): submit/amend/cancel — POST /v5/order/* (spec §4.2)

    async def submit(self, order: SpotOrderRequest) -> SubmissionAck:
        """POST /v5/order/create: спотовая заявка; orderLinkId — идемпотентность (§8).

        Подтверждает только принятие биржей; исполнение — по private WS/сверке.
        """
        result = await self._transport.post_signed(
            "/v5/order/create", _order_create_payload(order), self._signer
        )
        return map_submission_ack(result, order_link_id=order.order_link_id)

    async def submit_guarded(
        self, order: SpotOrderRequest, *, before_send: BeforeOrderSend
    ) -> SubmissionAck:
        """Keep the final local quote/TTL check behind synchronization and admission waits."""
        result = await self._transport.post_signed(
            "/v5/order/create",
            _order_create_payload(order),
            self._signer,
            before_request=before_send,
        )
        return map_submission_ack(result, order_link_id=order.order_link_id)

    async def amend(
        self,
        *,
        order_link_id: str,
        symbol: str,
        qty: Decimal | None = None,
        price: Decimal | None = None,
    ) -> SubmissionAck:
        """POST /v5/order/amend: только поддерживаемые изменения (цена/объём).

        Хотя бы один из `qty`/`price` обязан быть задан; None = «не менять».
        """
        if qty is None and price is None:
            raise ValidationError("Amend requires at least one of qty or price.")
        payload: dict[str, Any] = {
            "category": _CATEGORY,
            "symbol": symbol,
            "orderLinkId": order_link_id,
        }
        if qty is not None:
            payload["qty"] = str(qty)
        if price is not None:
            payload["price"] = str(price)
        result = await self._transport.post_signed("/v5/order/amend", payload, self._signer)
        return map_submission_ack(result, order_link_id=order_link_id)

    async def cancel(
        self,
        order_id: str | None,
        order_link_id: str | None,
        symbol: str,
        *,
        order_filter: OrderFilter = OrderFilter.ORDER,
    ) -> SubmissionAck:
        """POST /v5/order/cancel: отмена конкретной заявки по id или orderLinkId."""
        if order_id is None and order_link_id is None:
            raise ValidationError("Cancel requires order_id or order_link_id.")
        payload: dict[str, Any] = {
            "category": _CATEGORY,
            "symbol": symbol,
            "orderFilter": order_filter.value,
        }
        if order_id is not None:
            payload["orderId"] = order_id
        if order_link_id is not None:
            payload["orderLinkId"] = order_link_id
        result = await self._transport.post_signed("/v5/order/cancel", payload, self._signer)
        return map_submission_ack(result, order_link_id=order_link_id)

    def _result_list(self, result: dict[str, Any], path: str) -> list[Any]:
        items = result.get("list")
        if not isinstance(items, list):
            raise BybitApiError(f"Bybit REST {path} payload has no 'list' array")
        return items
