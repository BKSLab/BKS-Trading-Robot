"""Лимит позиций резервируется intent до POST, включая конкурентные команды."""

import asyncio

import pytest
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from src.db.models import OrderIntentRecord
from src.domain.trading.enums import InternalOrderStatus, OrderSide
from src.domain.trading.models import OrderIntent, SpotOrderRequest, SubmissionAck
from src.exceptions import RiskCheckRejected
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from tests.unit.services.test_trading_service import (
    LIMITS,
    _FakeTimeSync,
    _FakeTradingGateway,
    _request,
    _service,
)


class _AdmissionGateway(_FakeTradingGateway):
    async def submit(self, order: SpotOrderRequest) -> SubmissionAck:
        ack = await super().submit(order)
        return ack.model_copy(update={
            "order_id": f"ord-{order.order_link_id}", "order_link_id": order.order_link_id,
        })


class _PausedSubmit(_AdmissionGateway):
    def __init__(self) -> None:
        super().__init__([])
        self.started = asyncio.Event()
        self.resume = asyncio.Event()

    async def submit(self, order: SpotOrderRequest) -> SubmissionAck:
        ack = await super().submit(order)
        if len(self.submitted) == 1:
            self.started.set()
            await self.resume.wait()
        return ack


class _AdmissionRace:
    """Оба запроса уже начались, когда победитель завершает чтение лимита."""

    def __init__(self) -> None:
        self.lock_attempts = 0
        self.reads = 0
        self.first_read = asyncio.Event()
        self.proceed = asyncio.Event()


class _CoordinatedJournal(TradingJournalRepository):
    def __init__(self, session: AsyncSession, race: _AdmissionRace) -> None:
        super().__init__(session)
        self._race = race

    async def acquire_entry_lock(self) -> None:
        self._race.lock_attempts += 1
        if self._race.lock_attempts == 2:
            self._race.proceed.set()
        await super().acquire_entry_lock()

    async def count_open_trade_cycles(self) -> int:
        count = await super().count_open_trade_cycles()
        self._race.reads += 1
        self._race.first_read.set()
        if self._race.reads == 2:
            self._race.proceed.set()
        await asyncio.wait_for(self._race.proceed.wait(), timeout=5)
        return count


async def _place(
    session_factory: async_sessionmaker[AsyncSession],
    key: str,
    gateway: _FakeTradingGateway,
    *,
    race: _AdmissionRace | None = None,
    max_positions: int = 1,
    request: SpotOrderRequest | None = None,
) -> OrderIntent:
    async with session_factory() as session:
        journal = (
            _CoordinatedJournal(session, race)
            if race is not None else TradingJournalRepository(session)
        )
        service = _service(
            [], journal=journal, gateway=gateway,
            limits=LIMITS.model_copy(update={"max_open_positions": max_positions}),
        )
        return await service.place_order(
            request or _request(), actor="test", idempotency_key=key,
        )


async def test_pending_buy_reserves_position_before_post_returns(
    db_session: AsyncSession, session_factory: async_sessionmaker[AsyncSession],
) -> None:
    gateway = _PausedSubmit()
    first = asyncio.create_task(_place(session_factory, "first", gateway))
    await asyncio.wait_for(gateway.started.wait(), timeout=5)
    try:
        with pytest.raises(RiskCheckRejected) as error:
            await _place(session_factory, "second", gateway)
        assert error.value.reason == "POSITION_LIMIT"
    finally:
        gateway.resume.set()
        await first

    assert len(gateway.submitted) == 1
    assert await db_session.scalar(select(func.count()).select_from(OrderIntentRecord)) == 1


async def test_acknowledged_buy_reserves_position_without_executions(
    db_session: AsyncSession, session_factory: async_sessionmaker[AsyncSession],
) -> None:
    gateway = _AdmissionGateway([])
    await _place(session_factory, "first", gateway)

    with pytest.raises(RiskCheckRejected) as error:
        await _place(session_factory, "second", gateway)

    assert error.value.reason == "POSITION_LIMIT"
    assert len(gateway.submitted) == 1


async def test_concurrent_different_keys_cannot_claim_same_position_slot(
    db_session: AsyncSession, session_factory: async_sessionmaker[AsyncSession],
) -> None:
    gateway = _AdmissionGateway([])
    race = _AdmissionRace()
    first = asyncio.create_task(_place(session_factory, "first", gateway, race=race))
    await asyncio.wait_for(race.first_read.wait(), timeout=5)
    second = asyncio.create_task(_place(session_factory, "second", gateway, race=race))

    results = await asyncio.wait_for(
        asyncio.gather(first, second, return_exceptions=True), timeout=10,
    )

    accepted = [result for result in results if isinstance(result, OrderIntent)]
    rejected = [result for result in results if isinstance(result, RiskCheckRejected)]
    assert len(accepted) == len(rejected) == 1, results
    assert rejected[0].reason == "POSITION_LIMIT"
    assert len(gateway.submitted) == 1
    assert await db_session.scalar(select(func.count()).select_from(OrderIntentRecord)) == 1


async def test_same_key_waiter_replays_pending_intent_before_first_post_finishes(
    db_session: AsyncSession, session_factory: async_sessionmaker[AsyncSession],
) -> None:
    gateway = _PausedSubmit()
    race = _AdmissionRace()
    first = asyncio.create_task(_place(session_factory, "same-key", gateway, race=race))
    await asyncio.wait_for(race.first_read.wait(), timeout=5)
    second = asyncio.create_task(_place(session_factory, "same-key", gateway, race=race))
    try:
        replay = await asyncio.wait_for(second, timeout=5)
        await asyncio.wait_for(gateway.started.wait(), timeout=5)
        assert replay.status == InternalOrderStatus.PENDING_SUBMISSION
    finally:
        gateway.resume.set()
        completed = await first

    assert replay.intent_id == completed.intent_id
    assert len(gateway.submitted) == 1
    assert await db_session.scalar(select(func.count()).select_from(OrderIntentRecord)) == 1


async def test_position_limit_greater_than_one_reserves_each_pending_entry(
    db_session: AsyncSession, session_factory: async_sessionmaker[AsyncSession],
) -> None:
    gateway = _AdmissionGateway([])
    await _place(session_factory, "first", gateway, max_positions=2)
    await _place(session_factory, "second", gateway, max_positions=2)

    with pytest.raises(RiskCheckRejected) as error:
        await _place(session_factory, "third", gateway, max_positions=2)

    assert error.value.reason == "POSITION_LIMIT"
    assert len(gateway.submitted) == 2


async def test_sell_does_not_claim_new_entry_slot(
    db_session: AsyncSession, session_factory: async_sessionmaker[AsyncSession],
) -> None:
    gateway = _AdmissionGateway([])
    await _place(session_factory, "entry", gateway)

    result = await _place(
        session_factory, "exit", gateway, request=_request(side=OrderSide.SELL),
    )

    assert result.status == InternalOrderStatus.ACKNOWLEDGED
    assert len(gateway.submitted) == 2


@pytest.mark.parametrize("error", [RuntimeError("context failed"), asyncio.CancelledError()])
async def test_failed_admission_releases_lock_without_closing_owner_session(
    db_session: AsyncSession, session_factory: async_sessionmaker[AsyncSession],
    error: BaseException,
) -> None:
    class _BrokenTimeSync(_FakeTimeSync):
        async def verify(self) -> None:
            raise error

    gateway = _AdmissionGateway([])
    service = _service(
        [], journal=TradingJournalRepository(db_session), gateway=gateway,
        time_sync=_BrokenTimeSync(),
    )
    with pytest.raises(type(error)):
        await service.place_order(_request(), actor="test", idempotency_key="failed")

    # Сессия не закрыта: release обязан убрать её transaction lock сам.
    admitted = await asyncio.wait_for(
        _place(session_factory, "next", gateway), timeout=5,
    )

    assert admitted.status == InternalOrderStatus.ACKNOWLEDGED
    assert len(gateway.submitted) == 1


async def test_concurrent_entries_respect_position_limit_greater_than_one(
    db_session: AsyncSession, session_factory: async_sessionmaker[AsyncSession],
) -> None:
    gateway = _AdmissionGateway([])
    race = _AdmissionRace()
    first = asyncio.create_task(
        _place(session_factory, "first", gateway, race=race, max_positions=2)
    )
    await asyncio.wait_for(race.first_read.wait(), timeout=5)
    contenders = [first, *(
        asyncio.create_task(_place(session_factory, key, gateway, race=race, max_positions=2))
        for key in ("second", "third")
    )]

    results = await asyncio.wait_for(
        asyncio.gather(*contenders, return_exceptions=True), timeout=10,
    )

    assert sum(isinstance(result, OrderIntent) for result in results) == 2, results
    failures = [result for result in results if isinstance(result, RiskCheckRejected)]
    assert len(failures) == 1 and failures[0].reason == "POSITION_LIMIT"
    assert len(gateway.submitted) == 2
