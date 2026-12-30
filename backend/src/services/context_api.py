"""Private source administration and bounded context read orchestration."""

import re
from datetime import datetime, timedelta
from typing import Any, Literal
from urllib.parse import urlsplit, urlunsplit

from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.core.clock import UtcNow, system_utc_now
from src.domain.context import ContextSnapshot, ContextSource
from src.domain.context.pipeline import ContextWindow
from src.exceptions import DomainValidationError, NotFoundError
from src.exceptions.context import NewsFetchError
from src.schemas.context_api import (
    ContextHealthResponse,
    EventsResponse,
    SnapshotResponse,
    SnapshotsResponse,
    SourceView,
    TrendsResponse,
)
from src.services.ports.context import SourceAdapter
from src.services.ports.context_api import (
    ContextAdminRepositoryFactory,
    ContextQueries,
    SourceAccessPolicy,
    SourceCheckResult,
)

SOURCE_CONFIG_FIELDS = frozenset(
    {
        "name",
        "kind",
        "url",
        "enabled",
        "priority",
        "language",
        "tags",
        "symbol_scope",
        "poll_interval_seconds",
        "timeout_seconds",
        "max_items_per_poll",
        "parser_config",
        "credential_ref",
    }
)
_FETCH_CONFIG_FIELDS = frozenset({"kind", "url", "parser_config", "credential_ref"})
_PARSER_OPTIONS = frozenset(
    {"items_path", "id_field", "url_field", "title_field", "description_field"}
)
_KNOWN_CREDENTIAL = "COINGECKO_DEMO_API_KEY"
_KNOWN_ADAPTERS = frozenset(
    {
        "bybit_announcements",
        "fomc_calendar",
        "bls_ics",
        "alternative_fng",
        "coingecko_markets",
        "gdelt_doc",
        "fred_observations",
        "ethereum_blog_rss",
        "sec_submissions",
        "coindesk_rss",
        "the_block_rss",
        "cointelegraph_rss",
        "decrypt_rss",
        "forklog_rss",
    }
)


def source_view(source: ContextSource) -> SourceView:
    """Hide legacy secret-bearing URL/config fields rather than echoing DB contents."""
    values = source.model_dump()
    redacted = False
    try:
        parts = urlsplit(source.url)
        host = parts.hostname or ""
        if parts.scheme not in ("http", "https") or not host:
            raise ValueError("Unapproved source URL scheme.")
        if ":" in host:
            host = f"[{host}]"
        authority = host + (f":{parts.port}" if parts.port is not None else "")
        # Query strings are omitted even for known sources: references and the
        # installed parser identify the source without exposing arbitrary tokens.
        safe_url = urlunsplit((parts.scheme, authority, parts.path, "", ""))
    except ValueError:
        safe_url = "invalid-source-url"
    if safe_url != source.url:
        values["url"] = safe_url
        redacted = True
    config = source.parser_config
    safe_config: dict[str, Any] = {}
    selector = config.get("adapter")
    if isinstance(selector, str) and selector in _KNOWN_ADAPTERS:
        safe_config = {"adapter": selector}
    elif set(config).issubset(_PARSER_OPTIONS):
        for key, value in config.items():
            if (
                key == "items_path"
                and isinstance(value, list)
                and all(
                    isinstance(part, str) and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,63}", part)
                    for part in value
                )
            ) or (
                key != "items_path"
                and isinstance(value, str)
                and re.fullmatch(
                    r"[A-Za-z_][A-Za-z0-9_]{0,63}",
                    value,
                )
            ):
                safe_config[key] = value
    if safe_config != config:
        values["parser_config"] = safe_config
        redacted = True
    if source.credential_ref not in (None, _KNOWN_CREDENTIAL):
        values["credential_ref"] = None
        redacted = True
    if source.last_error and not re.fullmatch(
        r"(?:http_\d{3}|(?:invalid|unsafe|source|adapter|credential|deadline|dns|circuit|response|retry|redirect|https|partial|check)_[a-z0-9_]{1,80})",
        source.last_error,
    ):
        values["last_error"] = "source_error"
        redacted = True
    return SourceView(**values, config_redacted=redacted)


class ContextApiService:
    """Source commands commit audit records and never keep a DB session across HTTP."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        repositories: ContextAdminRepositoryFactory,
        access_policy: SourceAccessPolicy,
        checker: SourceAdapter,
        queries: ContextQueries,
        *,
        check_cooldown: timedelta,
        utc_now: UtcNow = system_utc_now,
    ) -> None:
        self._sessions, self._repositories = sessions, repositories
        self._access, self._checker = access_policy, checker
        self.queries = queries
        self._cooldown, self._utc_now = check_cooldown, utc_now

    async def sources(self, limit: int, offset: int) -> list[SourceView]:
        """Read a bounded registry page with legacy secret redaction."""
        async with self._sessions() as session:
            rows = await self._repositories(session).list_sources(limit, offset)
        return [source_view(row) for row in rows]

    async def create_source(self, values: dict[str, Any], *, actor: str) -> SourceView:
        """Validate URL/parser/secret references before inserting a disabled source."""
        try:
            source = ContextSource.model_validate(
                values | {"enabled": False, "health_status": "unavailable"}
            )
        except ValidationError as error:
            raise DomainValidationError("Invalid source configuration.") from error
        await self._access.validate(source)
        async with self._sessions() as session:
            created = await self._repositories(session).create_source(
                source, actor=actor, now=self._utc_now()
            )
        return source_view(created)

    async def patch_source(
        self, source_id: int, changes: dict[str, Any], *, actor: str
    ) -> SourceView:
        """Update owner settings optimistically; changing fetch config invalidates prior checks."""
        if not changes or not set(changes).issubset(SOURCE_CONFIG_FIELDS):
            raise DomainValidationError("Source update must contain approved configuration fields.")
        async with self._sessions() as session:
            original = await self._repositories(session).get_source(source_id)
        if original is None:
            raise NotFoundError("Context source not found.")
        try:
            source = ContextSource.model_validate(original.model_dump() | changes)
        except ValidationError as error:
            raise DomainValidationError("Invalid source configuration.") from error
        # An emergency disable must also work for a malformed legacy row.
        if changes != {"enabled": False}:
            await self._access.validate(source)
        fetch_changed = any(
            getattr(source, key) != getattr(original, key) for key in _FETCH_CONFIG_FIELDS
        )
        if source.enabled and (
            fetch_changed
            or original.last_success_at is None
            or original.health_status != "healthy"
            or original.last_checked_at is None
            or original.last_success_at < original.last_checked_at
        ):
            raise DomainValidationError("Enable requires a successful check of this configuration.")
        if fetch_changed:
            source = source.model_copy(
                update={
                    "enabled": False,
                    "etag": None,
                    "last_modified": None,
                    "last_checked_at": None,
                    "last_success_at": None,
                    "last_error_at": None,
                    "last_error": None,
                    "consecutive_errors": 0,
                    "health_status": "unavailable",
                }
            )
        async with self._sessions() as session:
            updated = await self._repositories(session).update_source(
                source,
                expected_updated_at=original.updated_at,
                expected_config=original.model_dump(include=set(SOURCE_CONFIG_FIELDS)),
                actor=actor,
                changed_fields=sorted(changes),
                now=self._utc_now(),
            )
        return source_view(updated)

    async def check_source(self, source_id: int, *, actor: str) -> SourceCheckResult:
        """Perform one bounded fetch/parse; return metadata, never a response body."""
        now = self._utc_now()
        async with self._sessions() as session:
            source = await self._repositories(session).get_source(source_id)
        if source is None:
            raise NotFoundError("Context source not found.")
        await self._access.validate(source)
        async with self._sessions() as session:
            source = await self._repositories(session).begin_check(
                source_id,
                actor=actor,
                now=now,
                cooldown=self._cooldown,
            )
        await self._access.validate(source)
        try:
            batch = await self._checker.fetch(
                source.model_copy(update={"etag": None, "last_modified": None})
            )
        except NewsFetchError as error:
            status = int(error.code[5:]) if re.fullmatch(r"http_\d{3}", error.code) else None
            result = SourceCheckResult(
                now, "unavailable", http_status=status, error_code=error.code
            )
        else:
            result = SourceCheckResult(
                now,
                "degraded" if batch.partial else "healthy",
                http_status=batch.document.status_code,
                item_count=len(batch.items),
                error_code="partial_batch" if batch.partial else None,
            )
            if batch.document.status_code != 200:
                result = SourceCheckResult(
                    now,
                    "unavailable",
                    http_status=batch.document.status_code,
                    error_code="check_requires_full_response",
                )
        async with self._sessions() as session:
            await self._repositories(session).finish_check(source, result, actor=actor)
        return result

    def _as_of(self, as_of: datetime | None) -> datetime:
        now = self._utc_now()
        boundary = as_of if as_of is not None else now
        if boundary.tzinfo is None or boundary > now:
            raise DomainValidationError("as_of must be an aware UTC time no later than now.")
        return boundary

    async def events(
        self,
        *,
        symbol: str | None,
        since: datetime | None,
        as_of: datetime | None,
        limit: int,
        offset: int,
    ) -> EventsResponse:
        """Read observed facts and evidence behind a bounded time boundary."""
        boundary = self._as_of(as_of)
        if since is not None and since > boundary:
            raise DomainValidationError("since must not follow as_of.")
        return EventsResponse(
            items=await self.queries.list_events(
                symbol=symbol, since=since, as_of=boundary, limit=limit, offset=offset
            ),
            limit=limit,
            offset=offset,
            as_of=boundary,
            received_at=self._utc_now(),
        )

    async def trends(
        self, *, symbol: str | None, window: ContextWindow, as_of: datetime | None
    ) -> TrendsResponse:
        """Expose deterministic observations with their window and provenance."""
        boundary = self._as_of(as_of)
        health = await self.queries.source_health(boundary)
        return TrendsResponse(
            items=await self.queries.list_trends(symbol=symbol, window=window, as_of=boundary),
            window=window,
            as_of=boundary,
            received_at=self._utc_now(),
            is_stale=health.overall != "ok",
        )

    def _snapshot_response(
        self, snapshot: ContextSnapshot | None, as_of: datetime
    ) -> SnapshotResponse:
        if snapshot is None:
            return SnapshotResponse(
                status="unavailable",
                limitations=["snapshot_unavailable"],
                received_at=self._utc_now(),
                is_stale=True,
            )
        health = snapshot.payload.get("health", {})
        overall = (
            health.get("overall", "insufficient_data")
            if isinstance(health, dict)
            else "insufficient_data"
        )
        limitations = snapshot.payload.get("limitations", [])
        safe_limitations = (
            [value for value in limitations if isinstance(value, str)]
            if isinstance(limitations, list)
            else []
        )
        status: Literal["available", "stale", "unavailable"]
        if overall == "insufficient_data":
            status = "unavailable"
        elif snapshot.valid_until <= as_of or overall != "ok":
            status = "stale"
        else:
            status = "available"
        return SnapshotResponse(
            snapshot=snapshot,
            status=status,
            limitations=safe_limitations,
            received_at=self._utc_now(),
            is_stale=status != "available",
        )

    async def snapshot(self, *, symbol: str, as_of: datetime | None) -> SnapshotResponse:
        """Return durable context with explicit stale/unavailable states."""
        boundary = self._as_of(as_of)
        snapshot = await self.queries.latest_snapshot(symbols=(symbol,), as_of=boundary)
        if snapshot is None:
            history = await self.queries.list_snapshots(
                from_time=None,
                to_time=boundary,
                limit=100,
                offset=0,
            )
            snapshot = next((item for item in history if symbol in item.symbols), None)
        return self._snapshot_response(snapshot, boundary)

    async def snapshot_by_id(self, snapshot_id: int) -> SnapshotResponse:
        """Read the exact snapshot linked to an analysis or decision."""
        snapshot = await self.queries.get_snapshot(snapshot_id)
        if snapshot is None:
            raise NotFoundError("Context snapshot not found.")
        return self._snapshot_response(snapshot, self._utc_now())

    async def snapshots(
        self,
        *,
        from_time: datetime | None,
        to_time: datetime | None,
        limit: int,
        offset: int,
    ) -> SnapshotsResponse:
        """Read bounded immutable history for REST recovery and audit."""
        boundary = self._as_of(to_time)
        if from_time is not None and from_time > boundary:
            raise DomainValidationError("from must not follow to.")
        return SnapshotsResponse(
            items=await self.queries.list_snapshots(
                from_time=from_time,
                to_time=boundary,
                limit=limit,
                offset=offset,
            ),
            limit=limit,
            offset=offset,
            received_at=self._utc_now(),
        )

    async def health(self) -> ContextHealthResponse:
        """Missing news/context is visible as unavailable rather than a calm market."""
        boundary = self._utc_now()
        history = await self.queries.list_snapshots(
            from_time=None,
            to_time=boundary,
            limit=1,
            offset=0,
        )
        snapshot = history[0] if history else None
        state = self._snapshot_response(snapshot, boundary)
        return ContextHealthResponse(
            health=await self.queries.source_health(boundary),
            latest_snapshot_at=snapshot.as_of if snapshot is not None else None,
            snapshot_status=state.status,
            received_at=boundary,
            is_stale=state.is_stale,
        )
