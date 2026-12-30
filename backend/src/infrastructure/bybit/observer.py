"""GET-only Bybit account observer and private stream infrastructure adapter."""

import asyncio
from collections.abc import Awaitable, Mapping
from contextlib import suppress
from datetime import datetime, timedelta
from decimal import InvalidOperation
from typing import Any, Protocol

from websockets.asyncio.client import ClientConnection

from src.core.clock import UtcNow, system_utc_now
from src.domain.market.models import ConnectionState
from src.domain.trading.models import AssetBalance, ExchangeOrder, FeeRate, Fill
from src.infrastructure.bybit.auth import BybitRequestSigner
from src.infrastructure.bybit.errors import AuthError, BybitApiError
from src.infrastructure.bybit.mappers import (
    map_exchange_order,
    map_fee_rate,
    map_fill,
    map_unified_asset_balance,
)
from src.infrastructure.bybit.read_only import ReadOnlyBybitError
from src.infrastructure.bybit.ws_private import PrivateStreamWorker
from src.infrastructure.bybit.ws_read_only import OfficialReadOnlyConnect
from src.schemas.account_observation import (
    AccountObservationResponse,
    ObservationPrivateStream,
    ObservedAccountInfo,
)

_MAX_ITEMS = 500


class ObservationTransport(Protocol):
    async def get_signed(
        self, path: str, params: Mapping[str, Any], signer: BybitRequestSigner
    ) -> dict[str, Any]: ...

    async def aclose(self) -> None: ...


class ObservationReadError(Exception):
    """A fixed code only: the upstream payload never reaches logs or API."""


class ObservationPrivateStreamWorker(PrivateStreamWorker):
    """Reuse connection/reconnect handling with safe observer error messages."""

    def __init__(self, url: str, signer: BybitRequestSigner, **kwargs: Any) -> None:
        kwargs["connect_factory"] = OfficialReadOnlyConnect
        super().__init__(url, signer, **kwargs)

    async def _authenticate(self, connection: ClientConnection) -> None:
        try:
            await super()._authenticate(connection)
        except AuthError:
            raise AuthError("OBSERVATION_STREAM_AUTH_FAILED") from None

    async def _handle_message(self, raw: str | bytes) -> None:
        try:
            await super()._handle_message(raw)
        except Exception:
            raise ConnectionError("OBSERVATION_STREAM_INVALID_RESPONSE") from None

    def _handle_control(self, message: dict[str, Any]) -> None:
        # The base worker logs the raw ret_msg of a rejected subscription.
        if message.get("op") == "subscribe" and not message.get("success"):
            self._set_state(ConnectionState.DEGRADED)


def _items(result: dict[str, Any]) -> list[dict[str, Any]]:
    rows = result.get("list")
    if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
        raise ObservationReadError("OBSERVATION_INVALID_RESPONSE")
    return rows


class BybitAccountObserver:
    """Publishes an atomic, bounded snapshot from a dedicated GET-only client."""

    def __init__(
        self,
        *,
        enabled: bool = False,
        transport: ObservationTransport | None = None,
        signer: BybitRequestSigner | None = None,
        symbols: tuple[str, ...] = ("BTCUSDT", "ETHUSDT"),
        interval_seconds: float = 30.0,
        freshness_seconds: float = 90.0,
        max_pages: int = 20,
        utc_now: UtcNow = system_utc_now,
    ) -> None:
        self._transport = transport
        self._signer = signer
        self._symbols = tuple(dict.fromkeys(symbols))[:100]
        self._interval = interval_seconds
        self._freshness = freshness_seconds
        self._max_pages = max_pages
        self._utc_now = utc_now
        self._stream: PrivateStreamWorker | None = None
        self._last_event_at: datetime | None = None
        self._last_resync_at: datetime | None = None
        self._resynced_generation: int | None = None
        self._failed_resync_generation: int | None = None
        self._events_seen = 0
        self._events_applied = 0
        self._sync_lock = asyncio.Lock()
        self._refresh_requested = asyncio.Event()
        self._tasks: list[asyncio.Task[None]] = []
        self._stopping = False
        self._snapshot = AccountObservationResponse(
            enabled=enabled,
            status="starting" if enabled else "disabled",
        )
        if enabled and (transport is None or signer is None):
            self._snapshot.status = "unavailable"
            self._snapshot.error_code = "OBSERVATION_KEYS_MISSING"

    def attach_stream(self, stream: PrivateStreamWorker) -> None:
        self._stream = stream

    def snapshot(self) -> AccountObservationResponse:
        """No network or database calls; GET requests read only this state."""
        view = self._snapshot.model_copy(deep=True)
        if not view.enabled:
            return view
        now = self._utc_now()
        stream = self._stream
        if stream is not None:
            view.private_stream = ObservationPrivateStream(
                state=(
                    "connected"
                    if stream.status.state == ConnectionState.CONNECTED
                    else "degraded"
                    if stream.status.state == ConnectionState.DEGRADED
                    else "disconnected"
                ),
                last_message_at=stream.status.last_message_at,
                last_event_at=self._last_event_at,
                last_resync_at=self._last_resync_at,
                reconnects=stream.metrics.reconnects,
            )
        if view.last_sync is None:
            return view
        expired = (now - view.last_sync).total_seconds() >= self._freshness
        stream_unhealthy = (
            stream is None
            or stream.status.state != ConnectionState.CONNECTED
            or self._resynced_generation != stream.connection_generation
            or stream.status.last_message_at is None
            or (now - stream.status.last_message_at).total_seconds() >= self._freshness
        )
        pending_events = self._events_seen != self._events_applied
        view.is_stale = bool(view.error_code or expired or stream_unhealthy or pending_events)
        view.status = "degraded" if view.is_stale else "healthy"
        if view.error_code is None and view.is_stale:
            view.error_code = (
                "OBSERVATION_STREAM_UNAVAILABLE"
                if stream_unhealthy
                else "OBSERVATION_REFRESH_PENDING"
                if pending_events
                else "OBSERVATION_SNAPSHOT_STALE"
            )
        return view

    async def start(self) -> None:
        if not self._snapshot.enabled or self._snapshot.error_code or self._tasks:
            return
        self._stopping = False
        self._tasks = [asyncio.create_task(self._poll(), name="account-observation-poll")]
        if self._stream is not None:
            self._tasks.extend(
                [
                    asyncio.create_task(self._stream.run(), name="account-observation-stream"),
                    asyncio.create_task(self._consume_events(), name="account-observation-events"),
                ]
            )

    async def stop(self) -> None:
        self._stopping = True
        if self._stream is not None:
            with suppress(Exception):
                async with asyncio.timeout(3):
                    await self._stream.stop()
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        if self._transport is not None:
            await self._transport.aclose()

    async def resync_stream(self) -> None:
        """Called after subscription and every reconnect, before declaring health."""
        stream = self._stream
        generation = stream.connection_generation if stream is not None else None
        if not await self.synchronize():
            self._failed_resync_generation = generation
            raise ObservationReadError(self._snapshot.error_code)
        if stream is not None and (
            generation != stream.connection_generation
            or stream.status.state == ConnectionState.DISCONNECTED
            or stream.status.last_message_at is None
        ):
            raise ObservationReadError("OBSERVATION_STREAM_CHANGED")
        self._resynced_generation = generation
        self._failed_resync_generation = None
        self._last_resync_at = self._utc_now()
        if stream is not None and stream.status.state == ConnectionState.DEGRADED:
            stream.status.state = ConnectionState.CONNECTED

    async def _refresh(self) -> None:
        stream = self._stream
        if (
            stream is not None
            and stream.connection_generation == self._failed_resync_generation
            and stream.status.state == ConnectionState.DEGRADED
            and stream.status.last_message_at is not None
        ):
            # Only retry a failed resync of this particular subscribed connection.
            with suppress(ObservationReadError):
                await self.resync_stream()
        else:
            await self.synchronize()

    async def _poll(self) -> None:
        while not self._stopping:
            self._refresh_requested.clear()
            await self._refresh()
            try:
                async with asyncio.timeout(self._interval):
                    await self._refresh_requested.wait()
                # Coalesce bursts; the REST snapshot includes all affected fields.
                await asyncio.sleep(0.25)
            except TimeoutError:
                pass

    async def _consume_events(self) -> None:
        assert self._stream is not None
        while not self._stopping:
            event = await self._stream.events.get()
            self._last_event_at = event.received_at
            self._events_seen += 1
            self._refresh_requested.set()

    async def synchronize(self) -> bool:
        """All requests and mappings must succeed before publishing new values."""
        if not self._snapshot.enabled or self._transport is None or self._signer is None:
            return False
        async with self._sync_lock:
            revision = self._events_seen
            try:
                view = await self._read_snapshot()
            except asyncio.CancelledError:
                raise
            except Exception as error:
                code = "OBSERVATION_SYNC_FAILED"
                if isinstance(error, ReadOnlyBybitError):
                    code = f"OBSERVATION_{error.error_type.upper()}"
                elif isinstance(error, ObservationReadError):
                    code = str(error)
                elif isinstance(
                    error, BybitApiError | ValueError | KeyError | TypeError | InvalidOperation
                ):
                    code = "OBSERVATION_INVALID_RESPONSE"
                self._snapshot = self._snapshot.model_copy(
                    update={
                        "status": "degraded" if self._snapshot.last_sync else "unavailable",
                        "is_stale": True,
                        "error_code": code,
                    }
                )
                return False
            self._snapshot = view
            self._events_applied = revision
            return True

    async def _read(self, path: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        assert self._transport is not None and self._signer is not None
        return await self._transport.get_signed(path, params or {}, self._signer)

    async def _pages(
        self, path: str, params: dict[str, Any], *, require_complete: bool = False
    ) -> tuple[list[dict[str, Any]], bool]:
        rows: list[dict[str, Any]] = []
        cursor: str | None = None
        seen: set[str] = set()
        for _ in range(self._max_pages):
            result = await self._read(path, {**params, "cursor": cursor})
            batch = _items(result)
            remaining = _MAX_ITEMS - len(rows)
            rows.extend(batch[:remaining])
            next_cursor = result.get("nextPageCursor")
            if next_cursor is not None and not isinstance(next_cursor, str):
                raise ObservationReadError("OBSERVATION_INVALID_RESPONSE")
            if not next_cursor and len(batch) <= remaining:
                return rows, True
            if next_cursor in seen:
                raise ObservationReadError("OBSERVATION_INVALID_RESPONSE")
            if next_cursor:
                seen.add(next_cursor)
            if len(rows) >= _MAX_ITEMS:
                break
            cursor = next_cursor
        if require_complete:
            raise ObservationReadError("OBSERVATION_OPEN_ORDERS_INCOMPLETE")
        return rows, False

    async def _read_snapshot(self) -> AccountObservationResponse:
        end = self._utc_now()
        start = end - timedelta(days=7)
        time_range = {
            "startTime": int(start.timestamp() * 1000),
            "endTime": int(end.timestamp() * 1000),
        }
        calls: list[Awaitable[Any]] = [
            self._read("/v5/account/info"),
            self._read("/v5/account/wallet-balance", {"accountType": "UNIFIED"}),
        ]
        for symbol in self._symbols:
            calls.extend(
                [
                    self._read("/v5/account/fee-rate", {"category": "spot", "symbol": symbol}),
                    self._pages(
                        "/v5/order/realtime",
                        {"category": "spot", "symbol": symbol, "openOnly": 0, "limit": 50},
                        require_complete=True,
                    ),
                    self._pages(
                        "/v5/order/history",
                        {"category": "spot", "symbol": symbol, "limit": 50, **time_range},
                    ),
                    self._pages(
                        "/v5/execution/list",
                        {"category": "spot", "symbol": symbol, "limit": 100, **time_range},
                    ),
                ]
            )
        # Wait for every bounded read even if one fails; no detached request tasks.
        results: list[Any] = await asyncio.gather(*calls, return_exceptions=True)
        for result in results:
            if isinstance(result, BaseException):
                raise result
        info, wallet = results[:2]
        if not isinstance(info, dict) or not isinstance(wallet, dict):
            raise ObservationReadError("OBSERVATION_INVALID_RESPONSE")
        status = info.get("unifiedMarginStatus")
        if isinstance(status, bool) or not isinstance(status, int):
            raise ObservationReadError("OBSERVATION_INVALID_RESPONSE")
        balances: list[AssetBalance] = []
        for account in _items(wallet):
            coins = account.get("coin")
            if not isinstance(coins, list):
                raise ObservationReadError("OBSERVATION_INVALID_RESPONSE")
            for coin in coins:
                if not isinstance(coin, dict):
                    raise ObservationReadError("OBSERVATION_INVALID_RESPONSE")
                balances.append(
                    map_unified_asset_balance(coin).model_copy(update={"environment": "live"})
                )
        if len(balances) > _MAX_ITEMS:
            raise ObservationReadError("OBSERVATION_BALANCES_INCOMPLETE")
        fees: list[FeeRate] = []
        open_orders: list[ExchangeOrder] = []
        orders: list[ExchangeOrder] = []
        fills: list[Fill] = []
        history_complete = executions_complete = True
        for offset in range(2, len(results), 4):
            fee_result, open_result, history_result, execution_result = results[offset : offset + 4]
            fee_rows = _items(fee_result)
            if len(fee_rows) != 1:
                raise ObservationReadError("OBSERVATION_INVALID_RESPONSE")
            fees.append(map_fee_rate(fee_rows[0]).model_copy(update={"environment": "live"}))
            open_rows, _ = open_result
            history_rows, complete_history = history_result
            execution_rows, complete_executions = execution_result
            open_orders.extend(
                map_exchange_order(row).model_copy(update={"environment": "live"})
                for row in open_rows
            )
            orders.extend(
                map_exchange_order(row).model_copy(update={"environment": "live"})
                for row in history_rows
            )
            fills.extend(
                map_fill(row, observed_at=end).model_copy(update={"environment": "live"})
                for row in execution_rows
            )
            history_complete &= complete_history
            executions_complete &= complete_executions
        if len(open_orders) > _MAX_ITEMS:
            raise ObservationReadError("OBSERVATION_OPEN_ORDERS_INCOMPLETE")
        orders = sorted(
            {order.order_id or order.order_link_id: order for order in orders}.values(),
            key=lambda order: order.updated_at,
            reverse=True,
        )
        fills = sorted(
            {fill.exec_id: fill for fill in fills}.values(),
            key=lambda fill: fill.exchange_time,
            reverse=True,
        )
        return AccountObservationResponse(
            enabled=True,
            status="healthy",
            is_stale=False,
            last_sync=self._utc_now(),
            account_info=ObservedAccountInfo(
                unified_margin_status=status,
                margin_mode=info.get("marginMode"),
                spot_hedging_status=info.get("spotHedgingStatus"),
            ),
            balances=balances,
            fee_rates=fees,
            open_orders=open_orders,
            recent_orders=orders[:_MAX_ITEMS],
            executions=fills[:_MAX_ITEMS],
            history_complete=history_complete and len(orders) <= _MAX_ITEMS,
            executions_complete=executions_complete and len(fills) <= _MAX_ITEMS,
            history_start=start,
            history_end=end,
        )
