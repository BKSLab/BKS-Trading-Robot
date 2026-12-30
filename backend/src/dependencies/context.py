"""Context API composition; long-lived sockets receive factories, never sessions."""

from datetime import timedelta
from typing import Annotated, cast

from fastapi import Depends, Request, WebSocket

from src.core.settings import Settings, get_settings
from src.dependencies.db_session import SessionFactoryDep
from src.infrastructure.news import FetchPolicy, NewsFetcher
from src.infrastructure.news.credentials import MappingCredentialProvider
from src.infrastructure.news.network import SystemDNSResolver, URLPolicy
from src.infrastructure.news.source_admin import SourceAdminPolicy
from src.infrastructure.news.source_registry import SourceAdapterRegistry
from src.infrastructure.persistence.repositories.admin_sessions import AdminSessionRepository
from src.infrastructure.persistence.repositories.context_api import ContextAdminRepository
from src.services.auth import AdminAuthService
from src.services.context_api import ContextApiService
from src.services.ports.context import SourceAdapter
from src.services.ports.context_api import ContextQueries, SourceAccessPolicy
from src.services.runtime import RuntimeUnavailableError


def _context_service(state: object, sessions: SessionFactoryDep) -> ContextApiService:
    policy = getattr(state, "context_source_policy", None)
    checker = getattr(state, "context_source_checker", None)
    queries = getattr(state, "context_queries", None)
    if policy is None or checker is None or queries is None:
        raise RuntimeUnavailableError("Context runtime is not configured.")
    return ContextApiService(
        sessions,
        ContextAdminRepository,
        cast(SourceAccessPolicy, policy),
        cast(SourceAdapter, checker),
        cast(ContextQueries, queries),
        check_cooldown=timedelta(seconds=get_settings().news.refresh_seconds),
    )


def get_context_service(request: Request, sessions: SessionFactoryDep) -> ContextApiService:
    """Bind short repository scopes to the configured process resources."""
    return _context_service(request.app.state, sessions)


def get_context_ws_service(websocket: WebSocket, sessions: SessionFactoryDep) -> ContextApiService:
    """Supply a session factory without opening a connection for a socket lifetime."""
    return _context_service(websocket.app.state, sessions)


def get_context_ws_auth(websocket: WebSocket, sessions: SessionFactoryDep) -> AdminAuthService:
    """Share normal server-side cookie validation with the private socket."""
    service = getattr(websocket.app.state, "admin_auth", None)
    if service is not None:
        return cast(AdminAuthService, service)
    return AdminAuthService(
        sessions, get_settings().auth, repository_factory=AdminSessionRepository
    )


ContextServiceDep = Annotated[ContextApiService, Depends(get_context_service)]
ContextWSServiceDep = Annotated[ContextApiService, Depends(get_context_ws_service)]
ContextWSAuthDep = Annotated[AdminAuthService, Depends(get_context_ws_auth)]


def build_context_source_resources(
    settings: Settings,
) -> tuple[NewsFetcher, SourceAdminPolicy, SourceAdapterRegistry]:
    """Create one closeable fetcher and the explicit known-reference provider for lifespan."""
    config = settings.news
    fetcher = NewsFetcher(
        FetchPolicy(
            max_response_bytes=config.http_max_response_bytes,
            max_timeout_seconds=config.http_timeout_seconds,
            max_redirects=config.http_max_redirects,
            max_attempts=1,
            per_host_concurrency=config.http_per_host_concurrency,
            max_connections=config.http_max_connections,
        )
    )
    credentials = {}
    if config.coingecko_demo_api_key is not None:
        credentials["COINGECKO_DEMO_API_KEY"] = config.coingecko_demo_api_key
    registry = SourceAdapterRegistry(
        fetcher, credential_provider=MappingCredentialProvider(credentials)
    )
    policy = SourceAdminPolicy(
        URLPolicy(SystemDNSResolver()), registry, max_config_bytes=config.raw_parser_max_bytes
    )
    return fetcher, policy, registry
