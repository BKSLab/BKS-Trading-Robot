"""Lifecycle and cached account observation boundary, independent of Bybit."""

from typing import Protocol

from src.schemas.account_observation import AccountObservationResponse


class AccountObservationBackend(Protocol):
    """A read-only adapter publishes snapshots without execution capabilities."""

    def snapshot(self) -> AccountObservationResponse: ...

    async def start(self) -> None: ...

    async def stop(self) -> None: ...
