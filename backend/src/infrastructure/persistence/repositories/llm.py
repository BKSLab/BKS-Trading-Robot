"""Short PostgreSQL transactions for the durable, fenced LLM work journal."""

import hashlib
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any, NoReturn

from sqlalchemy import BigInteger, and_, cast, func, or_, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql import ColumnElement

from src.db.models.llm import (
    LlmRequestKeyRecord,
    LlmReservationRecord,
    LlmRunRecord,
    LlmStageCacheRecord,
)
from src.db.models.strategy_evaluations import StrategySelectorAttemptRecord
from src.domain.llm import LlmAttemptReservation, LlmEnvironment, LlmRun
from src.exceptions import RepositoryError
from src.services.ports.llm_journal import (
    LlmClaim,
    LlmLeaseLostError,
    LlmQueueFullError,
    LlmReservationRejectedError,
)


async def _advisory_lock(session: AsyncSession, namespace: str) -> None:
    digest = hashlib.blake2b(namespace.encode(), digest_size=8).digest()
    await session.execute(
        select(
            func.pg_advisory_xact_lock(
                cast(int.from_bytes(digest, "big", signed=True), BigInteger)
            )
        )
    )


async def _lock_daily_budget(
    session: AsyncSession, provider: str, currency: str, day: date
) -> None:
    await _advisory_lock(session, f"llm:budget:{provider}:{currency}:{day.isoformat()}")


def _journal_reserved_cost() -> ColumnElement[Decimal]:
    return func.greatest(
        LlmReservationRecord.reserved_amount, func.coalesce(LlmReservationRecord.actual_amount, 0)
    )


async def _check_daily_budget(
    session: AsyncSession,
    *,
    provider: str,
    currency: str,
    day: date,
    requested_amount: Decimal,
    daily_budget: Decimal,
    max_daily_requests: int,
) -> None:
    """Check both reservation sources while the caller owns the daily budget lock."""
    journal, selector = LlmReservationRecord, StrategySelectorAttemptRecord
    totals = (
        select(
            func.coalesce(func.sum(_journal_reserved_cost()), 0).label("cost"),
            func.count().label("attempts"),
        )
        .where(
            journal.provider == provider,
            journal.currency == currency,
            journal.budget_day == day,
        )
        .union_all(
            select(func.coalesce(func.sum(selector.reserved_amount), 0), func.count()).where(
                selector.provider == provider,
                selector.currency == currency,
                selector.budget_day == day,
            )
        )
        .subquery()
    )
    amount, attempts = (
        await session.execute(select(func.sum(totals.c.cost), func.sum(totals.c.attempts)))
    ).one()
    if attempts >= max_daily_requests:
        raise LlmReservationRejectedError("daily_request_limit")
    if Decimal(amount) + requested_amount > daily_budget:
        raise LlmReservationRejectedError("daily_budget_exceeded")


async def reserve_selector_attempt(
    session: AsyncSession,
    *,
    provider: str,
    currency: str,
    now: datetime,
    slot: int,
    requested_amount: Decimal,
    daily_budget: Decimal,
    max_daily_requests: int,
    selector_max_calls_per_day: int,
) -> bool:
    """Reserve one selector slot in the caller's transaction before sending a request."""
    day = now.astimezone(UTC).date()
    await _lock_daily_budget(session, provider, currency, day)
    # The selector cap and slot identities also survive a change of billing currency.
    await _advisory_lock(session, f"strategy-selector:{provider}:{day.isoformat()}")
    table = StrategySelectorAttemptRecord
    count = await session.scalar(
        select(func.count())
        .select_from(table)
        .where(table.provider == provider, table.budget_day == day)
    )
    if (count or 0) >= selector_max_calls_per_day:
        return False
    try:
        await _check_daily_budget(
            session,
            provider=provider,
            currency=currency,
            day=day,
            requested_amount=requested_amount,
            daily_budget=daily_budget,
            max_daily_requests=max_daily_requests,
        )
    except LlmReservationRejectedError:
        return False
    result = await session.scalar(
        insert(table)
        .values(
            provider=provider,
            currency=currency,
            budget_day=day,
            slot=slot,
            reserved_amount=requested_amount,
        )
        .on_conflict_do_nothing()
        .returning(table.slot)
    )
    return result is not None


class LlmRepository:
    """Persist one tightly coupled queue, stage cache and reservation aggregate."""

    def __init__(self, session: AsyncSession, environment: LlmEnvironment) -> None:
        self._session, self._environment = session, environment

    async def _fail(self, error: SQLAlchemyError) -> NoReturn:
        await self._session.rollback()
        raise RepositoryError("LLM journal is unavailable.") from error

    async def get_idempotent(self, request_key: str) -> LlmRun | None:
        """Resolve the committed alias before rebuilding any new input facts."""
        try:
            key = await self._session.get(
                LlmRequestKeyRecord, (self._environment, request_key)
            )
            return await self.get(key.run_id if key is not None else request_key)
        except SQLAlchemyError as error:
            await self._fail(error)

    def _remember(self, request_key: str | None, run_id: str) -> None:
        if request_key is not None:
            self._session.add(LlmRequestKeyRecord(
                environment=self._environment, request_key=request_key, run_id=run_id,
            ))

    async def enqueue(
        self, run: LlmRun, *, max_queue_size: int, request_key: str | None = None
    ) -> tuple[LlmRun, bool]:
        """Atomically deduplicate exact input/configuration and bound queued work."""
        try:
            await _advisory_lock(self._session, "llm:enqueue")
            if request_key is not None:
                alias = await self._session.get(
                    LlmRequestKeyRecord, (self._environment, request_key)
                )
                if alias is not None:
                    result = await self.get(alias.run_id)
                    if result is None or result.snapshot_id != run.snapshot_id or (
                        result.symbol != run.symbol
                    ):
                        raise RepositoryError("LLM request identity does not match its work.")
                    await self._session.commit()
                    return result, True
            existing = await self._session.scalar(
                select(LlmRunRecord).where(
                    LlmRunRecord.environment == self._environment,
                    or_(
                        LlmRunRecord.run_id == run.run_id,
                        and_(
                            LlmRunRecord.input_hash == run.input_hash,
                            LlmRunRecord.configuration_hash == run.configuration_hash,
                        ),
                    ),
                )
            )
            if existing is not None:
                result = LlmRun.model_validate(existing.payload)
                self._remember(request_key, result.run_id)
                await self._session.commit()
                return result, True
            queued = await self._session.scalar(
                select(func.count())
                .select_from(LlmRunRecord)
                .where(LlmRunRecord.status.in_(("queued", "running")))
            )
            if (queued or 0) >= max_queue_size:
                await self._session.rollback()
                raise LlmQueueFullError("LLM queue is full; try again after queued work finishes.")
            self._session.add(
                LlmRunRecord(
                    run_id=run.run_id,
                    snapshot_id=run.snapshot_id,
                    environment=run.environment,
                    input_hash=run.input_hash,
                    configuration_hash=run.configuration_hash,
                    status=run.status,
                    requested_at=run.requested_at,
                    payload=run.model_dump(mode="json"),
                    execution_allowed=False,
                    fence=0,
                )
            )
            await self._session.flush()
            self._remember(request_key, run.run_id)
            await self._session.commit()
            return run, False
        except SQLAlchemyError as error:
            await self._fail(error)

    async def get(self, run_id: str) -> LlmRun | None:
        """Read a run only inside this environment."""
        try:
            row = await self._session.scalar(
                select(LlmRunRecord).where(
                    LlmRunRecord.run_id == run_id,
                    LlmRunRecord.environment == self._environment,
                )
            )
            return LlmRun.model_validate(row.payload) if row is not None else None
        except SQLAlchemyError as error:
            await self._fail(error)

    async def list(self, limit: int, offset: int) -> list[LlmRun]:
        """Read a bounded private journal page in stable reverse creation order."""
        try:
            rows = await self._session.scalars(
                select(LlmRunRecord)
                .where(LlmRunRecord.environment == self._environment)
                .order_by(LlmRunRecord.requested_at.desc(), LlmRunRecord.run_id.desc())
                .limit(limit)
                .offset(offset)
            )
            return [LlmRun.model_validate(row.payload) for row in rows]
        except SQLAlchemyError as error:
            await self._fail(error)

    async def claim(
        self, owner: str, now: datetime, *, lease_seconds: float, max_concurrency: int
    ) -> LlmClaim | None:
        """Claim pending or abandoned work while enforcing distributed concurrency."""
        try:
            await _advisory_lock(self._session, "llm:claim")
            active = await self._session.scalar(
                select(func.count())
                .select_from(LlmRunRecord)
                .where(LlmRunRecord.status == "running", LlmRunRecord.lease_until > now)
            )
            if (active or 0) >= max_concurrency:
                await self._session.commit()
                return None
            row = await self._session.scalar(
                select(LlmRunRecord)
                .where(
                    LlmRunRecord.environment == self._environment,
                    or_(
                        LlmRunRecord.status == "queued",
                        and_(
                            LlmRunRecord.status == "running",
                            or_(
                                LlmRunRecord.lease_until <= now, LlmRunRecord.lease_until.is_(None)
                            ),
                        ),
                    ),
                )
                .order_by(LlmRunRecord.requested_at, LlmRunRecord.run_id)
                .with_for_update(skip_locked=True)
                .limit(1)
            )
            if row is None:
                await self._session.commit()
                return None
            run = LlmRun.model_validate(row.payload)
            stages = [
                stage.model_copy(update={"status": "pending"})
                if stage.status == "running"
                else stage
                for stage in run.stages
            ]
            run = run.model_copy(
                update={"status": "running", "started_at": run.started_at or now, "stages": stages}
            )
            row.fence += 1
            row.lease_owner, row.lease_until = owner, now + timedelta(seconds=lease_seconds)
            row.status, row.payload = run.status, run.model_dump(mode="json")
            claim = LlmClaim(run, owner, row.fence)
            await self._session.commit()
            return claim
        except SQLAlchemyError as error:
            await self._fail(error)

    async def _owned(self, claim: LlmClaim, now: datetime) -> LlmRunRecord:
        row = await self._session.scalar(
            select(LlmRunRecord)
            .where(
                LlmRunRecord.run_id == claim.run.run_id,
                LlmRunRecord.environment == self._environment,
            )
            .with_for_update()
        )
        if (
            row is None
            or row.lease_owner != claim.owner
            or row.fence != claim.fence
            or row.status != "running"
            or row.lease_until is None
            or row.lease_until <= now
        ):
            await self._session.rollback()
            raise LlmLeaseLostError("LLM work lease was lost.")
        return row

    async def renew(self, claim: LlmClaim, now: datetime, *, lease_seconds: float) -> None:
        """Extend only the current fenced owner; never resurrect an expired lease."""
        try:
            row = await self._owned(claim, now)
            row.lease_until = now + timedelta(seconds=lease_seconds)
            await self._session.commit()
        except SQLAlchemyError as error:
            await self._fail(error)

    async def save(
        self,
        claim: LlmClaim,
        run: LlmRun,
        now: datetime,
        *,
        cache_key: str | None = None,
        cache_output: dict[str, Any] | None = None,
        cache_expires: datetime | None = None,
    ) -> None:
        """Fence every journal update and optionally commit its validated cache atomically."""
        try:
            row = await self._owned(claim, now)
            row.payload, row.status = run.model_dump(mode="json"), run.status
            if run.status != "running":
                row.lease_owner, row.lease_until = None, None
            if cache_key is not None and cache_output is not None and cache_expires is not None:
                statement = insert(LlmStageCacheRecord).values(
                    cache_key=cache_key, output_payload=cache_output, expires_at=cache_expires
                )
                await self._session.execute(
                    statement.on_conflict_do_update(
                        index_elements=[LlmStageCacheRecord.cache_key],
                        set_={"output_payload": cache_output, "expires_at": cache_expires},
                    )
                )
            await self._session.commit()
        except SQLAlchemyError as error:
            await self._fail(error)

    async def release(self, claim: LlmClaim, now: datetime) -> None:
        """Graceful shutdown makes owned work immediately resumable with saved stages."""
        try:
            row = await self._owned(claim, now)
            run = LlmRun.model_validate(row.payload)
            row.payload = run.model_copy(update={"status": "queued"}).model_dump(mode="json")
            row.status, row.lease_owner, row.lease_until = "queued", None, None
            await self._session.commit()
        except SQLAlchemyError as error:
            await self._fail(error)

    async def cached(self, cache_key: str, now: datetime) -> dict[str, Any] | None:
        """Return exact validated output only while its absolute expiry is in the future."""
        try:
            row = await self._session.scalar(
                select(LlmStageCacheRecord).where(
                    LlmStageCacheRecord.cache_key == cache_key, LlmStageCacheRecord.expires_at > now
                )
            )
            return dict(row.output_payload) if row is not None else None
        except SQLAlchemyError as error:
            await self._fail(error)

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
    ) -> tuple[int, Decimal]:
        """Reserve an attempt before transport under one provider/currency/day budget lock."""
        try:
            day = now.astimezone(UTC).date()
            await _lock_daily_budget(self._session, provider, currency, day)
            row = await self._owned(claim, now)
            if reservation.currency != currency or reservation.reservation_amount <= 0:
                raise LlmReservationRejectedError("budget_currency_mismatch")
            await _check_daily_budget(
                self._session,
                provider=provider,
                currency=currency,
                day=day,
                requested_amount=reservation.reservation_amount,
                daily_budget=daily_budget,
                max_daily_requests=max_daily_requests,
            )
            run_amount = await self._session.scalar(
                select(func.coalesce(func.sum(_journal_reserved_cost()), 0)).where(
                    LlmReservationRecord.run_id == claim.run.run_id,
                    LlmReservationRecord.currency == currency,
                )
            )
            if Decimal(run_amount or 0) + reservation.reservation_amount > run_budget:
                raise LlmReservationRejectedError("run_budget_exceeded")
            record = LlmReservationRecord(
                run_id=claim.run.run_id,
                provider=provider,
                currency=currency,
                budget_day=day,
                prompt_key=reservation.prompt_key,
                model_id=reservation.model_id,
                reserved_amount=reservation.reservation_amount,
                actual_amount=None,
                created_at=now,
            )
            self._session.add(record)
            run = LlmRun.model_validate(row.payload)
            stage = next(item for item in run.stages if item.prompt_key == reservation.prompt_key)
            reserved = (stage.reserved_amount or Decimal(0)) + reservation.reservation_amount
            stage = stage.model_copy(
                update={
                    "attempts": stage.attempts + 1,
                    "reserved_amount": reserved,
                    "reserved_currency": currency,
                }
            )
            row.payload = run.model_copy(
                update={
                    "stages": [
                        stage if item.prompt_key == stage.prompt_key else item
                        for item in run.stages
                    ]
                }
            ).model_dump(mode="json")
            await self._session.flush()
            reservation_id = record.id
            await self._session.commit()
            return reservation_id, reserved
        except LlmReservationRejectedError:
            await self._session.rollback()
            raise
        except SQLAlchemyError as error:
            await self._fail(error)

    async def settle(
        self, claim: LlmClaim, reservation_id: int, actual_amount: Decimal, now: datetime
    ) -> None:
        """Record known actual cost without releasing the conservative reservation."""
        try:
            await self._owned(claim, now)
            row = await self._session.scalar(
                select(LlmReservationRecord)
                .where(
                    LlmReservationRecord.id == reservation_id,
                    LlmReservationRecord.run_id == claim.run.run_id,
                )
                .with_for_update()
            )
            if row is not None:
                row.actual_amount = actual_amount
            await self._session.commit()
        except SQLAlchemyError as error:
            await self._fail(error)
