"""Runtime uses injected storage/lease and optional paper capabilities."""

import asyncio
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock, patch, sentinel

import pytest
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from src.domain.risk.risk_manager import RiskLimits, RiskManager
from src.exceptions import DomainValidationError
from src.services.instrument_service import InstrumentService
from src.services.market_state import MarketStateCache
from src.services.ports.bybit import BybitAccountGateway, BybitTradingGateway
from src.services.ports.manual_exit import ExitProjector
from src.services.ports.runtime import (
    PaperExecutionDriver,
    TradingApiRepository,
    TradingApiRepositoryFactory,
    TradingJournalFactory,
    TradingRuntimeLease,
)
from src.services.ports.trading import PrivateStreamHealth, TradingJournalRepository
from src.services.runtime import RuntimeUnavailableError, TradingRuntime
from src.services.time_sync import TimeSyncGuard, VerifiedExchangeClock
from src.services.trading import TradingService
from src.services.trading.reconciliation import ReconcileReport, ReconciliationService


class _PaperDriver:
    def __init__(self) -> None:
        self.matched: list[str] = []

    async def match_orders(self, symbol: str):
        self.matched.append(symbol)
        return []

    def drain_events(self):
        return [sentinel.paper_event]


async def test_runtime_reconciles_injected_paper_driver_without_concrete_simulator() -> None:
    sessions = MagicMock(spec=async_sessionmaker)
    session = MagicMock(spec=AsyncSession)
    sessions.return_value.__aenter__.return_value = session
    journal = MagicMock(spec=TradingJournalRepository)
    journal_factory = MagicMock(spec=TradingJournalFactory, return_value=journal)
    queued_journal_factory = MagicMock(spec=TradingJournalFactory, return_value=journal)
    repository = MagicMock(spec=TradingApiRepository)
    repository.has_previous_paper_attempt.return_value = False
    repository_factory = MagicMock(spec=TradingApiRepositoryFactory, return_value=repository)
    lease = MagicMock(spec=TradingRuntimeLease)
    lease.acquire.return_value = True
    account = MagicMock(spec=BybitAccountGateway)
    account.balances.return_value = []
    gateway = _PaperDriver()

    async def gateways():
        return gateway, account

    cache = MagicMock(spec=MarketStateCache)
    cache.symbols.return_value = ["BTCUSDT", "ETHUSDT"]
    published = []
    runtime = TradingRuntime(
        sessions,
        gateways,
        lease,
        cache,
        MagicMock(spec=InstrumentService),
        MagicMock(spec=TimeSyncGuard),
        MagicMock(spec=PrivateStreamHealth),
        RiskManager(RiskLimits()),
        journal_factory=journal_factory,
        queued_journal_factory=queued_journal_factory,
        repository_factory=repository_factory,
        environment="paper",
        manual_enabled=True,
        interval_seconds=1,
        data_max_age=timedelta(seconds=30),
        private_stream_max_silence=timedelta(seconds=30),
        publish=published.append,
    )
    assert isinstance(gateway, PaperExecutionDriver)
    await runtime.initialize()
    with patch(
        "src.services.runtime.ReconciliationService", autospec=ReconciliationService
    ) as factory:
        await runtime.reconcile()
        assert factory.call_args.args[:3] == (gateway, account, journal)
        factory.return_value.reconcile_orders.assert_awaited_once_with()
    assert gateway.matched == ["BTCUSDT", "ETHUSDT"]
    assert published == [sentinel.paper_event]
    repository_factory.assert_called_once_with(session, "paper")
    journal_factory.assert_called_once_with(session)
    queued_journal_factory.assert_not_called()
    await runtime.stop()
    lease.close.assert_awaited_once_with()


def _demo_runtime(clock):
    sessions = MagicMock(spec=async_sessionmaker)
    lease = MagicMock(spec=TradingRuntimeLease)
    lease.verify.return_value = True
    runtime = TradingRuntime(
        sessions,
        MagicMock(),
        lease,
        MarketStateCache(["ETHUSDT"]),
        MagicMock(spec=InstrumentService),
        MagicMock(spec=TimeSyncGuard),
        MagicMock(spec=PrivateStreamHealth),
        RiskManager(RiskLimits()),
        journal_factory=MagicMock(),
        queued_journal_factory=MagicMock(),
        repository_factory=MagicMock(),
        environment="demo",
        manual_enabled=True,
        interval_seconds=1,
        data_max_age=timedelta(seconds=30),
        private_stream_max_silence=timedelta(seconds=30),
        publish=MagicMock(),
        utc_now=lambda: clock[0],
    )
    runtime._ready = True
    runtime._gateway = MagicMock(spec=BybitTradingGateway)
    runtime._account = MagicMock(spec=BybitAccountGateway)
    return runtime


async def test_two_queued_intents_wake_two_serial_passes_without_waiting_a_poll():
    from tests.unit.services.test_scalp_admission_guard import request

    runtime = _demo_runtime([datetime.now(UTC)])
    runtime._demo_clock = MagicMock(spec=VerifiedExchangeClock)
    repository = MagicMock(spec=TradingApiRepository)
    repository.queued.return_value = [MagicMock(intent_id="first"), MagicMock(intent_id="second")]
    intent = MagicMock(request=request(), intent_id="first")
    repository.order.return_value = MagicMock(intent=intent)
    repository.entries_paused.return_value = False
    repository.claim.return_value = True
    runtime._repository_factory.return_value = repository
    runtime._queued_journal_factory.return_value = MagicMock(spec=TradingJournalRepository)
    service = MagicMock(spec=TradingService)
    with patch.object(runtime, "_service", return_value=service):
        assert await runtime.process_queue_once() == 1
    assert runtime._queue_ready.is_set()
    service.dispatch_prepared.assert_awaited_once()
    repository.order.assert_awaited_once_with("first")


async def test_demo_prepare_wakes_single_outbox_consumer_after_commit_only():
    from tests.unit.services.test_scalp_admission_guard import request

    now = datetime.now(UTC)
    runtime = _demo_runtime([now])
    runtime._interval = 60
    runtime._demo_clock = MagicMock(spec=VerifiedExchangeClock)
    runtime._repository_factory.return_value.entries_paused = AsyncMock(return_value=False)
    runtime._queued_journal_factory.return_value = MagicMock(spec=TradingJournalRepository)
    runtime.reconcile = AsyncMock(spec=runtime.reconcile)
    runtime.refresh_balances = AsyncMock(spec=runtime.refresh_balances)
    first, woke, commit = asyncio.Event(), asyncio.Event(), asyncio.Event()
    consumers = []

    async def consume():
        consumers.append(asyncio.current_task())
        (woke if len(consumers) > 1 else first).set()
        return 0

    async def prepare(*args, **kwargs):
        assert not runtime._queue_ready.is_set()
        commit.set()
        return MagicMock(intent_id="intent-1")

    runtime.process_queue_once = consume
    service = MagicMock(spec=TradingService)
    service.prepare_order.side_effect = prepare
    try:
        async with asyncio.timeout(2):
            await runtime.start()
            await runtime.start()
            await first.wait()
            with patch.object(runtime, "_service", return_value=service):
                await runtime.prepare(request(), actor="scalp", key="demo", correlation_id=None)
            assert commit.is_set()
            await woke.wait()
            assert consumers == [runtime._task, runtime._task]
            audit = runtime._queued_journal_factory.return_value.record_audit_entry
            audit.assert_awaited_once()
            assert audit.await_args.kwargs["payload"]["admission_phase"] == "prepare"
    finally:
        await runtime.stop()


@pytest.mark.parametrize(
    "outcome", ["success", "errors", "unresolved", "exception", "projection-exception"]
)
async def test_fresh_success_remains_admissible_in_flight_and_actual_failures_invalidate_it(
    outcome,
):
    clock = [datetime(2026, 11, 8, 18, tzinfo=UTC)]
    runtime = _demo_runtime(clock)
    previous = clock[0] - timedelta(seconds=1)
    runtime.last_reconciled_at = previous
    runtime.reconciliation_healthy = True
    entered, release = asyncio.Event(), asyncio.Event()

    async def blocked_read():
        entered.set()
        await release.wait()
        if outcome == "exception":
            raise DomainValidationError("Injected reconciliation read failure")
        return ReconcileReport(
            errors=int(outcome == "errors"), unresolved=int(outcome == "unresolved")
        )

    if outcome == "projection-exception":
        runtime._exit_projector = MagicMock(spec=ExitProjector)
        runtime._exit_projector.project.side_effect = DomainValidationError("Projection failed")
    with patch(
        "src.services.runtime.ReconciliationService", autospec=ReconciliationService
    ) as factory:
        factory.return_value.reconcile_orders.side_effect = blocked_read
        task = asyncio.create_task(runtime.reconcile())
        try:
            await asyncio.wait_for(entered.wait(), timeout=1)
            assert runtime.reconciliation_healthy and runtime.last_reconciled_at == previous
            await runtime.require_manual_exit_ready()
            clock[0] += timedelta(seconds=1)
        finally:
            release.set()
        if outcome in {"exception", "projection-exception"}:
            with pytest.raises(DomainValidationError):
                await task
        else:
            await task
    if outcome == "success":
        assert runtime.reconciliation_healthy and runtime.last_reconciled_at == clock[0]
    else:
        assert not runtime.reconciliation_healthy and runtime.last_reconciled_at == previous
        with pytest.raises(RuntimeUnavailableError):
            await runtime.require_manual_exit_ready()


async def test_in_flight_reconciliation_does_not_extend_the_age_of_previous_success():
    clock = [datetime(2026, 11, 8, 18, tzinfo=UTC)]
    runtime = _demo_runtime(clock)
    runtime.reconciliation_healthy = True
    runtime.last_reconciled_at = clock[0]
    entered, release = asyncio.Event(), asyncio.Event()

    async def blocked_read():
        entered.set()
        await release.wait()
        return ReconcileReport()

    with patch(
        "src.services.runtime.ReconciliationService", autospec=ReconciliationService
    ) as factory:
        factory.return_value.reconcile_orders.side_effect = blocked_read
        task = asyncio.create_task(runtime.reconcile())
        try:
            await asyncio.wait_for(entered.wait(), timeout=1)
            clock[0] += timedelta(seconds=31)
            with pytest.raises(RuntimeUnavailableError):
                await runtime.require_manual_exit_ready()
            assert runtime.last_reconciled_at == clock[0] - timedelta(seconds=31)
        finally:
            release.set()
        await task
    assert runtime.reconciliation_healthy and runtime.last_reconciled_at == clock[0]
