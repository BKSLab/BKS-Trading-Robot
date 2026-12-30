"""Durable LLM journal boundary; no transport or SQL statements cross this port."""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any, Protocol

from sqlalchemy.ext.asyncio import AsyncSession

from src.domain.llm import LlmAttemptReservation, LlmEnvironment, LlmRun
from src.exceptions import AppError


class LlmQueueFullError(AppError):
    """The durable queue has reached its configured capacity."""

    status_code = 503


class LlmLeaseLostError(Exception):
    """A stale worker must stop without overwriting a newer owner."""


class LlmReservationRejectedError(Exception):
    """A conservative spending or request limit rejected an attempt."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class LlmClaim:
    run: LlmRun
    owner: str
    fence: int


class LlmJournal(Protocol):
    async def enqueue(
        self, run: LlmRun, *, max_queue_size: int, request_key: str | None = None
    ) -> tuple[LlmRun, bool]: ...

    async def get_idempotent(self, request_key: str) -> LlmRun | None: ...

    async def get(self, run_id: str) -> LlmRun | None: ...

    async def list(self, limit: int, offset: int) -> list[LlmRun]: ...

    async def claim(
        self, owner: str, now: datetime, *, lease_seconds: float, max_concurrency: int
    ) -> LlmClaim | None: ...

    async def renew(self, claim: LlmClaim, now: datetime, *, lease_seconds: float) -> None: ...

    async def save(
        self,
        claim: LlmClaim,
        run: LlmRun,
        now: datetime,
        *,
        cache_key: str | None = None,
        cache_output: dict[str, Any] | None = None,
        cache_expires: datetime | None = None,
    ) -> None: ...

    async def release(self, claim: LlmClaim, now: datetime) -> None: ...

    async def cached(self, cache_key: str, now: datetime) -> dict[str, Any] | None: ...

    async def reserve(
        self,
        claim: LlmClaim,
        reservation: LlmAttemptReservation,
        now: datetime,
        *,
        provider: str,
        currency: str,
        daily_budget: Decimal,
        run_budget: Decimal,
        max_daily_requests: int,
    ) -> tuple[int, Decimal]: ...

    async def settle(
        self, claim: LlmClaim, reservation_id: int, actual_amount: Decimal, now: datetime
    ) -> None: ...


LlmRepositoryFactory = Callable[[AsyncSession, LlmEnvironment], LlmJournal]
