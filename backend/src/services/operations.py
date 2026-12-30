"""Operator pause and explicit cancellation; no implicit position liquidation."""

from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.core.clock import UtcNow, system_utc_now
from src.domain.common import TradingEnvironment
from src.domain.portfolio import TradingControlState
from src.exceptions import AppError, DomainValidationError
from src.services.ports.operations import OperationsRepositoryFactory
from src.services.runtime import TradingRuntime


class OperationsService:
    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        factory: OperationsRepositoryFactory,
        runtime: TradingRuntime,
        *,
        environment: TradingEnvironment,
        command_limit: int,
        utc_now: UtcNow = system_utc_now,
    ) -> None:
        self._sessions, self._factory, self.runtime = sessions, factory, runtime
        self.environment, self._limit, self._now = environment, command_limit, utc_now

    async def controls(self) -> TradingControlState:
        """Read durable pause even if the exchange/runtime is unavailable."""
        async with self._sessions() as session:
            return await self._factory(session, self.environment).controls()

    async def pause(self, paused: bool, *, actor: str) -> TradingControlState:
        """Pause entries only; resume does not enable a disabled trading configuration."""
        if not paused and (not self.runtime.is_ready or not self.runtime.manual_enabled):
            raise DomainValidationError(
                "Resume requires ready runtime and enabled manual commands."
            )
        async with self._sessions() as session:
            return await self._factory(session, self.environment).set_paused(
                paused, actor, self._now()
            )

    async def cancel_entries(
        self, *, actor: str
    ) -> tuple[list[tuple[str, str]], list[tuple[str, str]]]:
        """Cancel a bounded snapshot of own normal entries, leaving exits/protection intact."""
        async with self._sessions() as session:
            identifiers = await self._factory(session, self.environment).cancel_candidates(
                self._limit + 1
            )
        if len(identifiers) > self._limit:
            raise DomainValidationError("Too many entries; cancel selected orders individually.")
        succeeded, failed = [], []
        for identifier in identifiers:
            try:
                succeeded.append(await self.runtime.cancel(identifier, actor=actor))
            except AppError as error:
                failed.append((identifier, type(error).__name__))
        return succeeded, failed

    async def audit(self, limit: int, offset: int) -> list[dict[str, Any]]:
        """Read environment-scoped operator changes with server-side pagination."""
        async with self._sessions() as session:
            return await self._factory(session, self.environment).audit(limit, offset)

    async def metrics(self) -> dict[str, float | None]:
        """Combine journal observations with actual local synchronization time."""
        now = self._now()
        async with self._sessions() as session:
            repository = self._factory(session, self.environment)
            values = await repository.metrics(now)
            state = await repository.controls()
        values["trading_enabled"] = float(
            self.runtime.is_ready and self.runtime.manual_enabled and not state.entries_paused
        )
        values["exchange_reconciliation_lag_seconds"] = (
            max(0, (now - self.runtime.last_reconciled_at).total_seconds())
            if self.runtime.last_reconciled_at
            else None
        )
        values["exchange_reconciliation_healthy"] = float(self.runtime.reconciliation_healthy)
        # Production provider has deliberately not been selected.
        for name in ("llm_json_validation_errors", "prompt_tokens"):
            values[name] = None
        return values
