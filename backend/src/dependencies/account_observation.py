"""Observer lifecycle/dependency wiring, independent from trading factories."""

from typing import Annotated, cast

from fastapi import Depends, Request

from src.core.settings import MAINNET_ENVIRONMENT, Settings
from src.infrastructure.bybit.auth import BybitRequestSigner
from src.infrastructure.bybit.observer import BybitAccountObserver, ObservationPrivateStreamWorker
from src.infrastructure.bybit.read_only import ReadOnlyBybitHttpClient
from src.services.account_observation import AccountObservationService


def build_account_observation(settings: Settings) -> AccountObservationService:
    config = settings.observation
    key = settings.bybit.bybit_live_api_key
    secret = settings.bybit.bybit_live_api_secret
    enabled = config.enabled and not settings.app.preview_mode
    transport = None
    signer = None
    if enabled and key and secret:
        signer = BybitRequestSigner(
            key.get_secret_value(),
            secret.get_secret_value(),
            recv_window_ms=settings.bybit.bybit_recv_window_ms,
        )
        transport = ReadOnlyBybitHttpClient(
            timeout_seconds=min(settings.bybit.bybit_http_timeout_seconds, 30.0),
            max_concurrency=min(settings.bybit.bybit_http_max_concurrency, 4),
        )
    observer = BybitAccountObserver(
        enabled=enabled,
        transport=transport,
        signer=signer,
        symbols=settings.bybit.bybit_tracked_symbols,
        interval_seconds=config.interval_seconds,
        freshness_seconds=config.freshness_seconds,
        max_pages=settings.bybit.bybit_private_rest_max_pages,
    )
    if signer is not None:
        observer.attach_stream(
            ObservationPrivateStreamWorker(
                MAINNET_ENVIRONMENT.ws_private_url,
                signer,
                queue_maxsize=min(settings.bybit.bybit_ws_queue_maxsize, 1000),
                ping_interval_seconds=settings.bybit.bybit_ws_ping_interval_seconds,
                watchdog_timeout_seconds=settings.bybit.bybit_ws_watchdog_timeout_seconds,
                on_resync=observer.resync_stream,
            )
        )
    return AccountObservationService(backend=observer)


def get_account_observation(request: Request) -> AccountObservationService:
    service = getattr(request.app.state, "account_observation", None)
    # Also supports ASGI contract tests that do not run the application's lifespan.
    return (
        cast(AccountObservationService, service)
        if service is not None
        else AccountObservationService()
    )


AccountObservationDep = Annotated[AccountObservationService, Depends(get_account_observation)]
