"""Authenticated source administration, context history and durable private updates."""

import asyncio
from contextlib import suppress
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Path, Query, WebSocket, WebSocketDisconnect
from pydantic import BaseModel, Field

from src.core.clock import system_utc_now
from src.core.settings import get_settings
from src.dependencies.auth import SESSION_COOKIE, AdminDep, MutationAdminDep
from src.dependencies.context import ContextServiceDep, ContextWSAuthDep, ContextWSServiceDep
from src.domain.common import UtcDatetime
from src.domain.context.pipeline import ContextWindow
from src.domain.events import EventChannel, EventSource, PlatformEvent
from src.exceptions import AppError
from src.schemas.context_api import (
    ContextHealthResponse,
    EventsResponse,
    SnapshotResponse,
    SnapshotsResponse,
    SourceCheckResponse,
    SourceCreate,
    SourcePatch,
    SourceResponse,
    SourcesResponse,
    TrendsResponse,
)

router = APIRouter(prefix="/api/v1/context", tags=["context"])
ERRORS: dict[int | str, dict[str, Any]] = {
    401: {"description": "Administrator session required."},
    403: {"description": "Trusted Origin and CSRF token required for mutations."},
    404: {"description": "Source or snapshot not found."},
    409: {"description": "Concurrent configuration update or duplicate name."},
    422: {"description": "Invalid or unsafe source configuration/time boundary."},
    429: {"description": "Source check cooldown is active."},
    503: {"description": "Context runtime is unavailable."},
}
Limit = Annotated[int, Query(ge=1, le=100, description="Bounded page size.")]
Offset = Annotated[int, Query(ge=0, le=10000, description="Page offset.")]
SourceId = Annotated[int, Path(ge=1, description="Source registry id.")]
Symbol = Literal["BTCUSDT", "ETHUSDT"]


@router.get(
    "/sources",
    response_model=SourcesResponse,
    operation_id="listContextSources",
    summary="List context sources",
    description="Read the private source registry with safe configuration.",
    response_description="Source page.",
    responses=ERRORS,
)
async def list_sources(
    admin: AdminDep, service: ContextServiceDep, limit: Limit = 50, offset: Offset = 0
) -> SourcesResponse:
    """Read source health/settings without exposing legacy secret-bearing values."""
    return SourcesResponse(
        items=await service.sources(limit, offset),
        limit=limit,
        offset=offset,
        received_at=system_utc_now(),
    )


@router.post(
    "/sources",
    status_code=201,
    response_model=SourceResponse,
    operation_id="createContextSource",
    summary="Register disabled source",
    description="Validate public URL/parser/secret reference and audit creation.",
    response_description="New disabled source.",
    responses=ERRORS,
)
async def create_source(
    body: SourceCreate, admin: MutationAdminDep, service: ContextServiceDep
) -> SourceResponse:
    """Create a source without fetching or automatically enabling it."""
    return SourceResponse(
        source=await service.create_source(body.model_dump(), actor=admin.username),
        received_at=system_utc_now(),
    )


@router.patch(
    "/sources/{source_id}",
    response_model=SourceResponse,
    operation_id="updateContextSource",
    summary="Update context source",
    description="Audit explicit settings changes; stale edits are rejected.",
    response_description="Current source configuration.",
    responses=ERRORS,
)
async def patch_source(
    source_id: SourceId, body: SourcePatch, admin: MutationAdminDep, service: ContextServiceDep
) -> SourceResponse:
    """Change only supplied settings; changing fetch config invalidates prior checks."""
    return SourceResponse(
        source=await service.patch_source(
            source_id, body.model_dump(exclude_unset=True), actor=admin.username
        ),
        received_at=system_utc_now(),
    )


@router.post(
    "/sources/{source_id}/check",
    response_model=SourceCheckResponse,
    operation_id="checkContextSource",
    summary="Check source access/parser",
    description="Run one bounded audited check without returning source content.",
    response_description="Actual access and parsing outcome.",
    responses=ERRORS,
)
async def check_source(
    source_id: SourceId, admin: MutationAdminDep, service: ContextServiceDep
) -> SourceCheckResponse:
    """Perform a configured fetch check with a durable cross-process cooldown."""
    result = await service.check_source(source_id, actor=admin.username)
    return SourceCheckResponse(
        source_id=source_id,
        status=result.status,
        checked_at=result.checked_at,
        http_status=result.http_status,
        item_count=result.item_count,
        error_code=result.error_code,
        received_at=system_utc_now(),
        is_stale=result.status != "healthy",
    )


@router.get(
    "/events",
    response_model=EventsResponse,
    operation_id="listContextEvents",
    summary="List context facts",
    description="Read facts observed by as_of, their evidence and revision provenance.",
    response_description="Bounded fact page.",
    responses=ERRORS,
)
async def events(
    admin: AdminDep,
    service: ContextServiceDep,
    symbol: Symbol | None = None,
    since: UtcDatetime | None = None,
    as_of: UtcDatetime | None = None,
    limit: Limit = 50,
    offset: Offset = 0,
) -> EventsResponse:
    """Recover facts through REST after a socket disconnect."""
    return await service.events(symbol=symbol, since=since, as_of=as_of, limit=limit, offset=offset)


@router.get(
    "/trends",
    response_model=TrendsResponse,
    operation_id="listContextTrends",
    summary="Read deterministic context trends",
    description="Read observations without directional trade commands.",
    response_description="Trend window and provenance.",
    responses=ERRORS,
)
async def trends(
    admin: AdminDep,
    service: ContextServiceDep,
    symbol: Symbol | None = None,
    window: ContextWindow = "24h",
    as_of: UtcDatetime | None = None,
) -> TrendsResponse:
    """Expose reproducible heuristic observations and stale-input markers."""
    return await service.trends(symbol=symbol, window=window, as_of=as_of)


@router.get(
    "/snapshot",
    response_model=SnapshotResponse,
    operation_id="getContextSnapshot",
    summary="Read latest context snapshot",
    description="Read durable context with honest unavailable/stale states.",
    response_description="Latest applicable snapshot or explicit absence.",
    responses=ERRORS,
)
async def snapshot(
    admin: AdminDep,
    service: ContextServiceDep,
    symbol: Symbol = "BTCUSDT",
    as_of: UtcDatetime | None = None,
) -> SnapshotResponse:
    """Read the latest applicable snapshot for an MVP symbol."""
    return await service.snapshot(symbol=symbol, as_of=as_of)


@router.get(
    "/snapshots",
    response_model=SnapshotsResponse,
    operation_id="listContextSnapshots",
    summary="Read context history",
    description="Read a bounded page of immutable versioned context snapshots.",
    response_description="Snapshot history page.",
    responses=ERRORS,
)
async def snapshots(
    admin: AdminDep,
    service: ContextServiceDep,
    from_time: Annotated[UtcDatetime | None, Query(alias="from")] = None,
    to_time: Annotated[UtcDatetime | None, Query(alias="to")] = None,
    limit: Limit = 50,
    offset: Offset = 0,
) -> SnapshotsResponse:
    """Recover snapshots within the requested UTC time range."""
    return await service.snapshots(from_time=from_time, to_time=to_time, limit=limit, offset=offset)


@router.get(
    "/snapshots/{snapshot_id}",
    response_model=SnapshotResponse,
    operation_id="getContextSnapshotById",
    summary="Read exact context snapshot",
    description="Recover the immutable input linked to an analysis/decision.",
    response_description="Exact durable snapshot.",
    responses=ERRORS,
)
async def snapshot_by_id(
    snapshot_id: Annotated[int, Path(ge=1)], admin: AdminDep, service: ContextServiceDep
) -> SnapshotResponse:
    """Read a snapshot by its durable audit identifier."""
    return await service.snapshot_by_id(snapshot_id)


@router.get(
    "/health",
    response_model=ContextHealthResponse,
    operation_id="getContextHealth",
    summary="Read context health",
    description="Expose missing/stale sources and snapshot availability.",
    response_description="Actual source and pipeline health.",
    responses=ERRORS,
)
async def health(admin: AdminDep, service: ContextServiceDep) -> ContextHealthResponse:
    """Missing context never becomes a favorable market signal."""
    return await service.health()


class ContextStreamPayload(BaseModel):
    entity_id: int = Field(description="Durable context entity identifier.")
    data: dict[str, Any] = Field(description="Committed update; REST remains authoritative.")


@router.websocket("/stream", name="contextStream")
async def stream(
    websocket: WebSocket,
    service: ContextWSServiceDep,
    auth: ContextWSAuthDep,
    after: Annotated[int, Query(ge=0)] = 0,
) -> None:
    """Stream committed private updates; each poll rechecks session expiry/revocation."""
    allowed = set(get_settings().app.cors_origins)
    base = (
        str(websocket.base_url)
        .rstrip("/")
        .replace("wss://", "https://")
        .replace("ws://", "http://")
    )
    if websocket.headers.get("origin") not in allowed | {base}:
        await websocket.close(code=4403)
        return
    token = websocket.cookies.get(SESSION_COOKIE)
    try:
        await auth.authenticate(token)
    except AppError:
        await websocket.close(code=4401)
        return
    await websocket.accept()
    cursor = after
    try:
        while True:
            grant = await auth.authenticate(token)
            updates = await service.queries.list_updates(cursor, 100)
            for update in updates:
                if update.id is None:
                    continue
                event = PlatformEvent[ContextStreamPayload](
                    type=EventChannel(update.kind),
                    event_id=f"context:{update.id}",
                    sequence=update.id,
                    timestamp_utc=update.created_at,
                    source=EventSource.NEWS,
                    payload=ContextStreamPayload(entity_id=update.entity_id, data=update.payload),
                )
                await websocket.send_text(event.model_dump_json())
                cursor = update.id
            await websocket.send_json(
                {"msg": "heartbeat", "cursor": cursor, "rest_recovery": "/api/v1/context/events"}
            )
            remaining = (grant.expires_at - system_utc_now()).total_seconds()
            if remaining <= 0:
                await websocket.close(code=4401)
                return
            delay = min(get_settings().news.refresh_seconds, remaining)
            started = asyncio.get_running_loop().time()
            with suppress(TimeoutError):
                # A client message cannot change the cursor or increase the
                # DB polling rate. Reading detects disconnects while idle.
                await asyncio.wait_for(websocket.receive_text(), timeout=delay)
            remaining_delay = delay - (asyncio.get_running_loop().time() - started)
            if remaining_delay > 0:
                await asyncio.sleep(remaining_delay)
    except WebSocketDisconnect:
        return
    except AppError:
        await websocket.close(code=4401)
