"""Private REST and WebSocket reads from the deterministic strategy journal."""

import asyncio
from contextlib import suppress
from time import monotonic
from typing import Annotated

from fastapi import APIRouter, Path, Query, WebSocket, WebSocketDisconnect

from src.core.settings import get_settings
from src.dependencies.auth import SESSION_COOKIE, AdminDep, AuthServiceDep, require_origin
from src.dependencies.strategies import StrategyMonitorDep
from src.domain.strategies.contracts import StrategyStatus
from src.exceptions import NotFoundError, RepositoryError
from src.schemas.strategies import (
    MarketSymbol,
    MatrixStrategyId,
    MetricsWindow,
    StrategyDefinition,
    StrategyHistoryResponse,
    StrategyMatrixResponse,
    StrategyMetricsResponse,
)
from src.services.auth import AccessDeniedError, AuthUnavailableError, NotAuthenticatedError

router = APIRouter(tags=["strategies"])
_POLL_SECONDS = 2
_FEED_PAGE_SIZE = 100
_MAX_ID = 2**63 - 1


@router.get(
    "/api/v1/strategies",
    response_model=StrategyMatrixResponse,
    operation_id="getStrategies",
    summary="Read the strategy catalog and per-pair matrix",
)
async def matrix(admin: AdminDep, service: StrategyMonitorDep) -> StrategyMatrixResponse:
    """Return the active parameters and the last status for each pair and strategy."""
    return await service.matrix()


@router.get(
    "/api/v1/strategies/evaluations",
    response_model=StrategyHistoryResponse,
    operation_id="getStrategyEvaluations",
    summary="Read a page of strategy evaluations",
)
async def history(
    admin: AdminDep,
    service: StrategyMonitorDep,
    symbol: Annotated[MarketSymbol | None, Query(description="Trading pair")] = None,
    strategy_id: Annotated[MatrixStrategyId | None, Query(description="Strategy ID")] = None,
    status: Annotated[StrategyStatus | None, Query(description="Evaluation outcome")] = None,
    before_id: Annotated[
        int | None, Query(ge=1, le=_MAX_ID, description="Next-page cursor")
    ] = None,
    limit: Annotated[int, Query(ge=1, le=100, description="Maximum returned evaluations")] = 50,
) -> StrategyHistoryResponse:
    """Return immutable evaluations, including shadow decisions and structured reasons."""
    return await service.history(
        limit=limit,
        symbol=symbol,
        strategy_id=strategy_id,
        status=status,
        before_id=before_id,
    )


@router.get(
    "/api/v1/strategies/metrics",
    response_model=StrategyMetricsResponse,
    operation_id="getStrategyMetrics",
    summary="Read strategy metrics in a UTC time window",
)
async def metrics(
    admin: AdminDep,
    service: StrategyMonitorDep,
    window: Annotated[MetricsWindow, Query(description="Trailing UTC window")] = "24h",
    symbol: Annotated[MarketSymbol | None, Query(description="Trading pair")] = None,
    strategy_id: Annotated[MatrixStrategyId | None, Query(description="Strategy ID")] = None,
) -> StrategyMetricsResponse:
    """Return metrics by strategy and pair over the requested period."""
    return await service.metrics(window=window, symbol=symbol, strategy_id=strategy_id)


@router.get(
    "/api/v1/strategies/{strategy_id}/parameters",
    response_model=StrategyDefinition,
    operation_id="getStrategyParameters",
    summary="Read effective strategy parameters",
)
async def parameters(
    admin: AdminDep,
    service: StrategyMonitorDep,
    strategy_id: Annotated[MatrixStrategyId, Path(description="Strategy ID")],
) -> StrategyDefinition:
    """Return the effective read-only parameters of the requested strategy."""
    definition = service.definition(strategy_id)
    if definition is None:
        raise NotFoundError("Strategy definition is unavailable.")
    return definition


async def _disconnect(websocket: WebSocket) -> None:
    while (await websocket.receive())["type"] != "websocket.disconnect":
        continue


@router.websocket("/ws/strategies")
@router.websocket("/api/v1/strategies/stream")
async def stream(
    websocket: WebSocket,
    auth: AuthServiceDep,
    service: StrategyMonitorDep,
    after_id: Annotated[int | None, Query(ge=0, le=_MAX_ID)] = None,
) -> None:
    """Stream committed evaluations and actual signal references to an administrator."""
    token = websocket.cookies.get(SESSION_COOKIE)
    recheck = get_settings().auth.session_recheck_seconds
    try:
        require_origin(websocket)
        await auth.authenticate(token)
        cursor = await service.feed_cursor() if after_id is None else after_id
    except AccessDeniedError:
        await websocket.close(code=4403)
        return
    except NotAuthenticatedError:
        await websocket.close(code=4401)
        return
    except (AuthUnavailableError, RepositoryError):
        await websocket.close(code=1013)
        return

    await websocket.accept()
    disconnect = asyncio.create_task(_disconnect(websocket))
    next_auth = monotonic() + recheck
    try:
        async with asyncio.timeout(10):
            await websocket.send_json({"type": "strategy.stream.v1", "after_id": cursor})
        while not disconnect.done():
            if monotonic() >= next_auth:
                await auth.authenticate(token)
                next_auth = monotonic() + recheck
            items = await service.feed(cursor, _FEED_PAGE_SIZE)
            async with asyncio.timeout(10):
                for item in items:
                    await websocket.send_json(
                        {
                            "type": "strategy.evaluation.v1",
                            "data": item.model_dump(mode="json"),
                        }
                    )
                    if item.provenance.signal_id is not None:
                        await websocket.send_json(
                            {
                                "type": "strategy.signal.v1",
                                "evaluation_id": item.id,
                                "signal_id": item.provenance.signal_id,
                            }
                        )
                    cursor = item.id
                if not items:
                    await websocket.send_json({"type": "strategy.heartbeat.v1", "after_id": cursor})
            if len(items) < _FEED_PAGE_SIZE:
                await asyncio.wait({disconnect}, timeout=_POLL_SECONDS)
    except NotAuthenticatedError:
        await websocket.close(code=4401)
    except (AuthUnavailableError, RepositoryError, TimeoutError):
        await websocket.close(code=1013)
    except WebSocketDisconnect:
        pass
    finally:
        disconnect.cancel()
        with suppress(asyncio.CancelledError, WebSocketDisconnect):
            await disconnect
