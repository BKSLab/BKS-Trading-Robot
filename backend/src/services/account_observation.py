"""Cached account observation facade; exchange adapters are supplied through DI."""

from src.schemas.account_observation import AccountObservationResponse
from src.services.ports.account_observation import AccountObservationBackend


class AccountObservationService:
    """Keep account reads independent from trading and expose no execution methods."""

    def __init__(
        self, *, enabled: bool = False, backend: AccountObservationBackend | None = None
    ) -> None:
        self._backend = backend
        self._snapshot = AccountObservationResponse(
            enabled=enabled,
            status="unavailable" if enabled else "disabled",
            error_code="OBSERVATION_KEYS_MISSING" if enabled else None,
        )

    def snapshot(self) -> AccountObservationResponse:
        """No network or database calls; callers receive an independent snapshot."""
        view = self._backend.snapshot() if self._backend is not None else self._snapshot
        return view.model_copy(deep=True)

    async def start(self) -> None:
        if self._backend is not None:
            await self._backend.start()

    async def stop(self) -> None:
        if self._backend is not None:
            await self._backend.stop()
