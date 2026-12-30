"""WS-эндпоинт `/api/v1/stream` (T1.8): snapshot -> дельты, replay политика.

Протокол — framing-сообщения поверх канонического envelope PlatformEvent
(мастер-план §8; предложенный envelope фронтенд-спеки §6.1 отклонён,
OPEN_QUESTIONS п.7):

    server -> client:
      {"msg": "subscribed",   "symbols": [...], "channels": [...], "ts": ...}
      {"msg": "snapshot_begin", "environment": str,
       "symbols": [{"symbol": str, "is_stale": bool, "source_time": str|null}], "ts": ...}
      <PlatformEvent JSON>                      (snapshot entries и live-дельты)
      {"msg": "snapshot_end", "ts": ...}
      {"msg": "heartbeat", "ts": ...}
      {"msg": "error", "detail": str}
    client -> server:
      {"op": "subscribe",   "symbols": [...], "channels": [...]}
      {"op": "unsubscribe", "symbols": [...], "channels": [...]}
      {"op": "ping"}

Replay: каждое подключение начинается с полного snapshot (после разрыва —
новый snapshot). `event_id` глобально уникален (uuid) и не повторяется между
snapshot'ами — клиент дедуплицирует по нему; `sequence` live-событий всегда
заполняется непрерывным счётчиком доставки этого соединения, начиная с 1.

GET `/api/v1/stream/metrics` — read-only M1-метрики потока (T1.9, spec §10).

Heartbeat: сервер шлёт control-пинг каждые `STREAMING_WS_HEARTBEAT_INTERVAL_SECONDS`;
если от клиента нет ни одного сообщения дольше `STREAMING_WS_CLIENT_TIMEOUT_SECONDS`,
соединение закрывается (клиент переподключается с backoff, UC-04).

Обработчик не выполняет торговых действий и не держит сессию БД/HTTP-клиента
из Depends (di.md): hub живёт в app.state, snapshot собирается короткими
вызовами внутри провайдера.
"""

import asyncio
import json
import logging
import time
from contextlib import suppress
from typing import Any

from fastapi import APIRouter, Depends, WebSocket, WebSocketDisconnect

from src.api.v1.subscription import (
    SubscriptionFilter,
    tracked_market_channels,
)
from src.core.clock import system_utc_now
from src.core.settings import get_settings
from src.dependencies.auth import SESSION_COOKIE, AuthServiceDep, require_admin, require_origin
from src.dependencies.services import StreamHubDep, StreamMetricsDep
from src.schemas.stream import StreamMetricsResponse
from src.services.auth import (
    AccessDeniedError,
    AdminAuthService,
    AdminSession,
    AuthUnavailableError,
    NotAuthenticatedError,
)

logger = logging.getLogger(__name__)

router = APIRouter(tags=["stream"])

_CONTROL_SUBSCRIBED = "subscribed"
_CONTROL_SNAPSHOT_BEGIN = "snapshot_begin"
_CONTROL_SNAPSHOT_END = "snapshot_end"
_CONTROL_HEARTBEAT = "heartbeat"
_CONTROL_ERROR = "error"


@router.get(
    "/api/v1/stream/metrics",
    response_model=StreamMetricsResponse,
    summary="Метрики рыночного потока (M1)",
    description=(
        "Read-only M1 observability (spec §10): public WS connection state, "
        "last-message lag and per-symbol order book staleness, observed in "
        "this process from the worker relay. Full metrics export is T7.2."
    ),
    response_description="bybit_ws_connected, last-message age, order book staleness.",
    operation_id="getStreamMetrics",
    dependencies=[Depends(require_admin)],
    responses={401: {"description": "Administrator session required."}},
)
async def get_stream_metrics(metrics: StreamMetricsDep) -> StreamMetricsResponse:
    """Отдать снапшот M1-метрик потока (трекер живёт в app.state)."""
    view = metrics.view()
    return StreamMetricsResponse(
        received_at=system_utc_now(),
        bybit_ws_connected=view.bybit_ws_connected,
        bybit_ws_last_message_age_seconds=view.bybit_ws_last_message_age_seconds,
        market_orderbook_stale=view.market_orderbook_stale,
    )


@router.websocket("/api/v1/stream")
async def stream_ws(websocket: WebSocket, hub: StreamHubDep, auth: AuthServiceDep) -> None:
    """Подписать клиента на рыночный поток: snapshot, дельты, heartbeat."""
    settings = get_settings()
    streaming = settings.streaming

    token = websocket.cookies.get(SESSION_COOKIE)
    try:
        require_origin(websocket)
        grant = await auth.authenticate(token)
    except AccessDeniedError:
        await websocket.close(code=4403)
        return
    except NotAuthenticatedError:
        await websocket.close(code=4401)
        return
    except AuthUnavailableError:
        await websocket.close(code=1013)
        return

    await websocket.accept()
    logger.info("🔌 WS /api/v1/stream: клиент подключён")
    auth_task = asyncio.create_task(
        _watch_session(
            auth,
            token,
            grant,
            min(
                settings.auth.session_recheck_seconds,
                streaming.streaming_ws_heartbeat_interval_seconds,
            ),
        )
    )
    stream_task = asyncio.create_task(_serve_market(websocket, hub))
    try:
        await asyncio.wait({auth_task, stream_task}, return_when=asyncio.FIRST_COMPLETED)
        if auth_task.done():
            auth_task.result()
        await stream_task
    except NotAuthenticatedError:
        stream_task.cancel()
        await websocket.close(code=4401)
    except AuthUnavailableError:
        stream_task.cancel()
        await websocket.close(code=1013)
    finally:
        auth_task.cancel()
        stream_task.cancel()
        for task in (auth_task, stream_task):
            with suppress(
                asyncio.CancelledError,
                WebSocketDisconnect,
                NotAuthenticatedError,
                AuthUnavailableError,
            ):
                await task


async def _serve_market(websocket: WebSocket, hub: StreamHubDep) -> None:
    """Serve market data while the caller supervises the administrator session."""
    settings = get_settings()
    streaming = settings.streaming
    tracked_symbols = list(settings.bybit.bybit_tracked_symbols)
    # Market subscriptions cannot include private trading channels.
    subscriptions = SubscriptionFilter(allowed_channels=set(tracked_market_channels()))
    await _send_control(websocket, _CONTROL_SUBSCRIBED, subscriptions)
    await _send_snapshot(websocket, hub, tracked_symbols, subscriptions)

    subscriber = hub.broadcaster.subscribe(name=f"ws-{id(websocket)}")
    sequence = 0
    last_client_message_at = time.monotonic()
    pending: set[asyncio.Task[Any]] = set()
    try:
        while True:
            get_task = asyncio.ensure_future(subscriber.queue.get())
            recv_task = asyncio.ensure_future(websocket.receive_text())
            pending = {get_task, recv_task}
            done, _ = await asyncio.wait(
                {get_task, recv_task},
                return_when=asyncio.FIRST_COMPLETED,
                timeout=streaming.streaming_ws_heartbeat_interval_seconds,
            )
            if not done:  # таймаут — серверный heartbeat
                get_task.cancel()
                recv_task.cancel()
                await _send_heartbeat(websocket)
                if (
                    time.monotonic() - last_client_message_at
                    > streaming.streaming_ws_client_timeout_seconds
                ):
                    logger.info("⏱️ WS /api/v1/stream: клиент молчит, соединение закрыто")
                    await websocket.close(code=1000, reason="client timeout")
                    break
                continue
            if recv_task in done:
                get_task.cancel()
                raw = recv_task.result()  # WebSocketDisconnect всплывёт наружу
                last_client_message_at = time.monotonic()
                await _handle_client_message(websocket, raw, subscriptions, tracked_symbols)
            if get_task in done:
                recv_task.cancel()
                event = get_task.result()
                if not subscriptions.allows(event):
                    continue
                sequence += 1
                # Последовательность доставки едина для каналов этого клиента.
                # Биржевой номер стакана остаётся в payload.sequence.
                outbound = event.model_copy(update={"sequence": sequence})
                await websocket.send_text(outbound.model_dump_json())
    except WebSocketDisconnect:
        logger.info("🔌 WS /api/v1/stream: клиент отключён")
    finally:
        hub.broadcaster.unsubscribe(subscriber)
        for task in pending:
            task.cancel()
        for task in pending:
            with suppress(asyncio.CancelledError, WebSocketDisconnect):
                await task


async def _watch_session(
    auth: AdminAuthService,
    token: str | None,
    grant: AdminSession,
    interval: float,
) -> None:
    """Recheck independently of traffic; a busy stream cannot postpone revocation."""
    while True:
        remaining = (grant.expires_at - system_utc_now()).total_seconds()
        if remaining <= 0:
            raise NotAuthenticatedError("Administrator session expired.")
        await asyncio.sleep(min(interval, remaining))
        grant = await auth.authenticate(token)


# Блок control-сообщений


async def _send_control(
    websocket: WebSocket, message: str, subscriptions: SubscriptionFilter
) -> None:
    """Отправить control-сообщение с текущим состоянием подписки."""
    await websocket.send_text(
        json.dumps({"msg": message, "ts": _iso_now(), **subscriptions.describe()})
    )


async def _send_heartbeat(websocket: WebSocket) -> None:
    """Серверный heartbeat-пинг."""
    await websocket.send_text(json.dumps({"msg": _CONTROL_HEARTBEAT, "ts": _iso_now()}))


async def _send_error(websocket: WebSocket, detail: str) -> None:
    """Сообщить клиенту об ошибке протокола, соединение не рвём."""
    await websocket.send_text(
        json.dumps({"msg": _CONTROL_ERROR, "detail": detail, "ts": _iso_now()})
    )


async def _send_snapshot(
    websocket: WebSocket,
    hub: StreamHubDep,
    tracked_symbols: list[str],
    subscriptions: SubscriptionFilter,
) -> None:
    """Выдать snapshot по подписанным символам (replay-политика)."""
    symbols = (
        tracked_symbols
        if subscriptions.symbols is None
        else [s for s in tracked_symbols if s in subscriptions.symbols]
    )
    bundle = await hub.build_snapshot(symbols)
    begin = {
        "msg": _CONTROL_SNAPSHOT_BEGIN,
        "environment": bundle.environment,
        "symbols": [
            {
                "symbol": state.symbol,
                "is_stale": state.is_stale,
                "source_time": state.source_time.isoformat() if state.source_time else None,
            }
            for state in bundle.states
        ],
        "ts": _iso_now(),
    }
    await websocket.send_text(json.dumps(begin))
    for event in bundle.events:
        if subscriptions.allows(event):
            await websocket.send_text(event.model_dump_json())
    await websocket.send_text(json.dumps({"msg": _CONTROL_SNAPSHOT_END, "ts": _iso_now()}))
    logger.info(
        "📸 WS snapshot выдан: символов=%s, событий=%s",
        len(bundle.states),
        len(bundle.events),
    )


# Блок обработки клиентских сообщений


async def _handle_client_message(
    websocket: WebSocket,
    raw: str,
    subscriptions: SubscriptionFilter,
    tracked_symbols: list[str],
) -> None:
    """subscribe/unsubscribe/ping; всё остальное — control error."""
    try:
        message = json.loads(raw)
    except ValueError:
        await _send_error(websocket, "message is not valid JSON")
        return
    if not isinstance(message, dict):
        await _send_error(websocket, "message must be a JSON object")
        return
    op = message.get("op")
    if op == "ping":
        await _send_heartbeat(websocket)
        return
    if op not in ("subscribe", "unsubscribe"):
        await _send_error(websocket, f"unknown op: {op!r}")
        return
    symbols = message.get("symbols")
    channels = message.get("channels")
    if symbols is not None:
        if not isinstance(symbols, list) or not all(isinstance(s, str) for s in symbols):
            await _send_error(websocket, "symbols must be a list of strings")
            return
        unknown = [s for s in symbols if s not in tracked_symbols]
        if unknown:
            await _send_error(websocket, f"untracked symbols: {sorted(unknown)}")
            return
    if channels is not None:
        if not isinstance(channels, list) or not all(isinstance(c, str) for c in channels):
            await _send_error(websocket, "channels must be a list of strings")
            return
        known = set(tracked_market_channels())
        unknown_channels = [c for c in channels if c not in known]
        if unknown_channels:
            await _send_error(websocket, f"unknown channels: {sorted(unknown_channels)}")
            return
    if op == "subscribe":
        subscriptions.symbols = set(symbols) if symbols is not None else None
        subscriptions.channels = set(channels) if channels is not None else None
    else:  # unsubscribe: убрать из текущего набора
        if symbols:
            current = subscriptions.symbols or set(tracked_symbols)
            subscriptions.symbols = current - set(symbols)
        if channels:
            current_channels = subscriptions.channels or set(tracked_market_channels())
            subscriptions.channels = current_channels - set(channels)
    await _send_control(websocket, _CONTROL_SUBSCRIBED, subscriptions)


def _iso_now() -> str:
    """Текущее UTC время в ISO-формате для control-сообщений."""
    return system_utc_now().isoformat()


# re-export для тестов framing-протокола
__all__ = ["router"]
