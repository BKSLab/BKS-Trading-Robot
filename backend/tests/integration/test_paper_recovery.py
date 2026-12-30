"""Cold paper restart and durable account fault scenarios on real PostgreSQL."""

import asyncio
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from threading import Event
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from sqlalchemy import func, select, text, update
from src.core.settings import BybitSettings, RiskSettings, TradingMode, TradingRuntimeSettings
from src.db.models import FillRecord, TradeCycleRecord
from src.db.models.paper import PaperStateRecord
from src.dependencies.runtime import build_trading_runtime
from src.domain.market.models import Ticker
from src.domain.trading.enums import InternalOrderStatus
from src.domain.trading.models import ExchangeOrder, OrderIntent
from src.exceptions import RepositoryError, SubmissionOutcomeUnknownError
from src.infrastructure.bybit.client import BybitHttpClient
from src.infrastructure.bybit.errors import TransportError
from src.infrastructure.paper import PaperExecutionConfig
from src.infrastructure.paper.durable import DurablePaperExecutionGateway
from src.infrastructure.paper.state import PaperStateUnavailableError, snapshot_digest
from src.infrastructure.persistence.repositories.paper import PaperStateRepository
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from src.infrastructure.persistence.repositories.trading_api import TradingApiRepository
from src.services.instrument_service import InstrumentService
from src.services.market_state import MarketStateCache
from src.services.ports.bybit import BybitMarketGateway, BybitTradingGateway
from src.services.runtime_market import RuntimeMarketFeed
from src.services.trading.reconciliation import ReconciliationService
from tests.integration.test_paper_trading import _service
from tests.unit.infrastructure.test_paper_execution_simulator import (
    Clock,
    candle,
    instrument,
    request,
    seed_book,
    seed_candle,
    wallet,
)


@pytest.fixture
def paper_market():
    cache, clock = MarketStateCache(["BTCUSDT"]), Clock()
    seed_book(cache, clock)
    cache.apply_restored(
        "BTCUSDT",
        ticker=Ticker(
            symbol="BTCUSDT",
            last_price=Decimal("100"),
            high_price_24h=Decimal("105"),
            low_price_24h=Decimal("95"),
            volume_24h=Decimal("1000"),
            turnover_24h=Decimal("100000"),
            price_change_24h=Decimal("0.01"),
            observed_at=clock(),
        ),
        book=cache.book_snapshot("BTCUSDT"),
    )
    return cache, clock


async def _gateway(sessions, market, *, initial_usdt="1000"):
    cache, clock = market
    return await DurablePaperExecutionGateway.create(
        sessions,
        cache,
        [instrument()],
        {"USDT": Decimal(initial_usdt)},
        config=PaperExecutionConfig(taker_fee_rate=Decimal("0.002")),
        utc_now=clock,
    )


async def test_cold_restart_keeps_balances_orders_reserves_fills_and_consumed_book(
    db_session, session_factory, paper_market
) -> None:
    first = await _gateway(session_factory, paper_market)
    original = request(qty="2", price="100")
    ack = await first.submit(original)
    before = await first.balances()
    fill_ids = [fill.exec_id for fill in await first.executions("BTCUSDT")]

    restored = await _gateway(session_factory, paper_market, initial_usdt="999999")

    assert await restored.balances() == before
    assert await restored.submit(original) == ack
    assert [fill.exec_id for fill in await restored.executions("BTCUSDT")] == fill_ids
    assert (await restored.open_orders("BTCUSDT"))[0].filled_qty == 1
    assert (await wallet(restored))["USDT"].locked == Decimal("100.2")
    await restored.submit(request("second", qty="5", price=None))
    second_fills = [
        fill for fill in await restored.executions("BTCUSDT") if fill.order_link_id == "second"
    ]
    assert len(second_fills) == 1 and second_fills[0].qty == 2 and second_fills[0].price == 101


async def test_amend_partial_match_cancel_survive_multiple_cold_instances(
    db_session, session_factory, paper_market
) -> None:
    cache, clock = paper_market
    first = await _gateway(session_factory, paper_market)
    await first.submit(request())
    restored = await _gateway(session_factory, paper_market)
    assert (
        await restored.amend(order_link_id="link-1", symbol="BTCUSDT", qty=Decimal("3"))
    ).accepted
    seed_book(cache, clock, asks=(("97", "0.5"),), update_id=2)
    fill = (await restored.match_orders("BTCUSDT"))[0]
    balances = await restored.balances()

    after_fill = await _gateway(session_factory, paper_market)
    assert await after_fill.balances() == balances
    assert await after_fill.match_orders("BTCUSDT") == []
    assert (await after_fill.open_orders("BTCUSDT"))[0].qty == 3
    assert (await after_fill.executions("BTCUSDT"))[0].exec_id == fill.exec_id
    assert (await after_fill.cancel(None, "link-1", "BTCUSDT")).accepted

    after_cancel = await _gateway(session_factory, paper_market)
    assert await after_cancel.open_orders("BTCUSDT") == []
    assert (await wallet(after_cancel))["USDT"].locked == 0
    assert (await after_cancel.cancel(None, "link-1", "BTCUSDT")).accepted
    assert (await after_cancel.order_history("BTCUSDT"))[0][
        0
    ].status == InternalOrderStatus.CANCELED
    assert len(await after_cancel.executions("BTCUSDT")) == 1


async def test_shared_candle_budget_and_fifo_survive_cold_restart(
    db_session, session_factory, paper_market
) -> None:
    cache, clock = paper_market
    first = await _gateway(session_factory, paper_market)
    await first.submit(request("first"))
    await first.submit(request("second"))
    cache.mark_books_stale()
    closed = candle(clock() + timedelta(seconds=1))
    clock.now = closed.open_time + timedelta(minutes=1)
    seed_candle(cache, clock, closed)
    assert (await first.match_orders("BTCUSDT"))[0].qty == Decimal("0.5")

    restored = await _gateway(session_factory, paper_market)

    assert await restored.match_orders("BTCUSDT") == []
    orders = await restored.open_orders("BTCUSDT")
    assert [order.filled_qty for order in orders] == [Decimal("0.5"), Decimal(0)]
    assert len(await restored.executions("BTCUSDT")) == 1


async def test_lost_ack_cold_restart_reconciles_once_without_second_submission(
    db_session, session_factory, paper_market
) -> None:
    first = await _gateway(session_factory, paper_market)
    cache, clock = paper_market
    journal = TradingJournalRepository(db_session)
    transport = AsyncMock(spec=BybitTradingGateway)

    async def lose_ack(order):
        await first.submit(order)
        raise TransportError("Injected ACK loss after durable paper execution.")

    transport.submit.side_effect = lose_ack
    service = _service((first, cache, instrument()), journal, trading_gateway=transport)
    with pytest.raises(SubmissionOutcomeUnknownError):
        await service.place_order(
            request(qty="2", price=None), actor="paper-recovery", idempotency_key="lost-ack"
        )
    unknown = await service.place_order(
        request(qty="2", price=None), actor="paper-recovery", idempotency_key="lost-ack"
    )
    restored = await _gateway(session_factory, paper_market)
    reconciler = ReconciliationService(
        restored, restored, journal, ("BTCUSDT",), environment="paper", utc_now=clock
    )
    report = await reconciler.reconcile_on_startup()
    repeated = await reconciler.reconcile_on_startup()
    saved = await journal.get_order_journal(unknown.order_link_id)

    assert report.errors == repeated.errors == 0 and report.balance_verified
    assert saved is not None and saved.order is not None
    assert saved.intent.status == saved.order.status == InternalOrderStatus.FILLED
    assert len(saved.fills) == 2
    assert transport.submit.await_count == 1
    assert await db_session.scalar(select(func.count()).select_from(FillRecord)) == 2
    assert await db_session.scalar(select(func.count()).select_from(TradeCycleRecord)) == 1


async def test_database_write_failure_freezes_instance_and_preserves_committed_account(
    db_session, session_factory, paper_market
) -> None:
    first = await _gateway(session_factory, paper_market)
    before = await first.balances()
    # PostgreSQL itself rejects the next write; no mocked SQL execution.
    await db_session.execute(
        text("ALTER TABLE paper_execution_state ADD CONSTRAINT injected_fault CHECK (revision = 1)")
    )
    await db_session.commit()
    try:
        with pytest.raises(RepositoryError):
            await first.submit(request(qty="1", price=None))
    finally:
        await db_session.execute(
            text("ALTER TABLE paper_execution_state DROP CONSTRAINT injected_fault")
        )
        await db_session.commit()

    with pytest.raises(PaperStateUnavailableError):
        await first.balances()
    with pytest.raises(PaperStateUnavailableError):
        await first.submit(request("replay", qty="1", price=None))
    restored = await _gateway(session_factory, paper_market)
    assert await restored.balances() == before
    assert await restored.executions("BTCUSDT") == []


async def test_commit_ack_loss_freezes_old_instance_but_cold_restore_keeps_executed_order(
    db_session, session_factory, paper_market
) -> None:
    first = await _gateway(session_factory, paper_market)
    original_save = PaperStateRepository.save

    async def lose_commit_ack(repository, *args, **kwargs):
        await original_save(repository, *args, **kwargs)
        raise RepositoryError("Injected lost commit response.")

    with (
        patch.object(PaperStateRepository, "save", lose_commit_ack),
        pytest.raises(RepositoryError),
    ):
        await first.submit(request(qty="1", price=None))
    with pytest.raises(PaperStateUnavailableError):
        await first.executions("BTCUSDT")
    restored = await _gateway(session_factory, paper_market)
    assert len(await restored.executions("BTCUSDT")) == 1
    replay = await restored.submit(request(qty="1", price=None))
    assert replay.accepted and len(await restored.executions("BTCUSDT")) == 1


async def test_outdated_writer_cannot_overwrite_newly_committed_state(
    db_session, session_factory, paper_market
) -> None:
    first = await _gateway(session_factory, paper_market)
    restored = await _gateway(session_factory, paper_market)
    await restored.submit(request("current", qty="1", price=None))
    with pytest.raises(PaperStateUnavailableError):
        await first.submit(request("outdated", qty="1", price=None))
    current = await _gateway(session_factory, paper_market)
    assert len(await current.executions("BTCUSDT")) == 1
    assert (await current.order_history("BTCUSDT"))[0][0].order_link_id == "current"


@pytest.mark.parametrize("corruption", ["checksum", "version", "semantic", "config"])
async def test_corrupt_or_incompatible_database_snapshot_never_reseeds_money(
    db_session, session_factory, paper_market, corruption
) -> None:
    first = await _gateway(session_factory, paper_market)
    await first.submit(request(qty="1", price=None))
    row = await db_session.get(PaperStateRecord, "paper")
    snapshot = deepcopy(row.snapshot)
    if corruption == "version":
        values = {"schema_version": 2}
    elif corruption == "checksum":
        values = {"snapshot_sha256": "0" * 64}
    else:
        if corruption == "semantic":
            snapshot["orders"][0]["filled_qty"] = "999"
        else:
            snapshot["config"]["maker_fee_rate"] = "0.9"
        values = {"snapshot": snapshot, "snapshot_sha256": snapshot_digest(snapshot)}
    await db_session.execute(update(PaperStateRecord).values(**values))
    await db_session.commit()
    with pytest.raises(PaperStateUnavailableError):
        await _gateway(session_factory, paper_market, initial_usdt="999999")


async def test_concurrent_submissions_share_one_durable_book_budget(
    db_session, session_factory, paper_market
) -> None:
    first = await _gateway(session_factory, paper_market)
    await asyncio.gather(
        first.submit(request("first", qty="3", price=None)),
        first.submit(request("second", qty="3", price=None)),
    )
    restored = await _gateway(session_factory, paper_market)
    assert sum((fill.qty for fill in await restored.executions("BTCUSDT")), Decimal(0)) == 3


@pytest.mark.parametrize("environment", ["paper", None])
@pytest.mark.parametrize("state", ["acknowledged", "partial_cancel"])
async def test_legacy_attempt_without_snapshot_blocks_direct_factory_initialization(
    db_session, session_factory, paper_market, environment, state
) -> None:
    _, clock = paper_market
    journal = TradingJournalRepository(db_session)
    original = request("legacy")
    status = (
        InternalOrderStatus.CANCELED
        if state == "partial_cancel"
        else InternalOrderStatus.ACKNOWLEDGED
    )
    await journal.save_intent(
        OrderIntent(
            intent_id="legacy",
            environment=environment,
            order_link_id="legacy",
            request=original,
            status=status,
            created_at=clock(),
        )
    )
    if state == "partial_cancel":
        await journal.save_exchange_order(
            ExchangeOrder(
                order_id="legacy-order",
                order_link_id="legacy",
                environment=environment,
                symbol=original.symbol,
                side=original.side,
                order_type=original.order_type,
                qty=original.qty,
                price=original.price,
                filled_qty=Decimal("0.5"),
                status=status,
                created_at=clock(),
                updated_at=clock(),
            )
        )
    assert await db_session.scalar(select(func.count()).select_from(FillRecord)) == 0
    with pytest.raises(PaperStateUnavailableError):
        await _gateway(session_factory, paper_market)
    assert await db_session.get(PaperStateRecord, "paper") is None


async def test_unscoped_legacy_fill_without_intent_never_reseeds_account(
    db_session, session_factory, paper_market
) -> None:
    _, clock = paper_market
    db_session.add(
        FillRecord(
            exec_id="legacy-fill",
            environment=None,
            symbol="BTCUSDT",
            side="Buy",
            price=Decimal("100"),
            qty=Decimal("1"),
            fee=Decimal("0"),
            fee_asset="USDT",
            is_maker=False,
            exchange_time=clock(),
            observed_at=clock(),
        )
    )
    await db_session.commit()
    with pytest.raises(PaperStateUnavailableError):
        await _gateway(session_factory, paper_market)
    assert await db_session.get(PaperStateRecord, "paper") is None


async def test_production_composition_cold_restart_restores_account_and_journal(
    db_session, session_factory, paper_market
) -> None:
    cache, clock = paper_market
    clock.now = datetime.now(UTC)
    ticker = cache.ticker("BTCUSDT").model_copy(update={"observed_at": clock()})
    cache = MarketStateCache(["BTCUSDT"])
    seed_book(cache, clock, update_id=2)
    cache.apply_restored("BTCUSDT", ticker=ticker, book=cache.book_snapshot("BTCUSDT"))
    settings = SimpleNamespace(
        bybit=BybitSettings(_env_file=None, trading_mode=TradingMode.PAPER),
        risk=RiskSettings(_env_file=None, risk_max_order_notional=Decimal("1000")),
        trading=TradingRuntimeSettings(_env_file=None, manual_orders_enabled=True),
    )
    market = AsyncMock(spec=BybitMarketGateway)
    market.instruments.return_value = [instrument()]
    market.server_time.side_effect = lambda: datetime.now(UTC)
    instruments = InstrumentService(market, ("BTCUSDT",), ttl_seconds=3600)
    feed = MagicMock(spec=RuntimeMarketFeed)
    feed.cache = cache
    feed.last_heartbeat_at.side_effect = lambda: datetime.now(UTC)
    transport = MagicMock(spec=BybitHttpClient)

    def runtime():
        return build_trading_runtime(
            settings, session_factory, feed, instruments, market, transport
        )

    first = runtime()
    try:
        await first.initialize()
        intent = await first.prepare(
            request(qty="2", price="100"),
            actor="paper-recovery",
            key="restart",
            correlation_id=None,
        )
        assert await first.process_queue_once() == 1
        await first.reconcile()
        await first.refresh_balances()
        before = first.balances()[0]
    finally:
        await first.stop()
    settings.trading.paper_initial_usdt = Decimal("999999")
    restored = runtime()
    try:
        await restored.initialize()
        assert restored.is_ready and restored.balances()[0] == before
        assert await restored.process_queue_once() == 0
        await restored.reconcile()
        async with session_factory() as session:
            entry = await TradingApiRepository(session, "paper").order(intent.intent_id)
        assert entry is not None and entry.order is not None
        assert entry.order.status == InternalOrderStatus.PARTIALLY_FILLED
        assert len(entry.fills) == 1
    finally:
        await restored.stop()
    assert transport.mock_calls == []


async def test_ack_events_and_balance_reads_wait_for_the_committed_snapshot(
    db_session, session_factory, paper_market
) -> None:
    first = await _gateway(session_factory, paper_market)
    entered, release = asyncio.Event(), asyncio.Event()
    original_save = PaperStateRepository.save

    async def delayed_save(repository, *args, **kwargs):
        entered.set()
        await release.wait()
        return await original_save(repository, *args, **kwargs)

    with patch.object(PaperStateRepository, "save", delayed_save):
        submission = asyncio.create_task(first.submit(request(qty="1", price=None)))
        balance_read = None
        try:
            await asyncio.wait_for(entered.wait(), 2)
            assert not submission.done() and first.drain_events() == []
            balance_read = asyncio.create_task(first.balances())
            await asyncio.sleep(0)
            assert not balance_read.done()
            async with session_factory() as session:
                stored = await PaperStateRepository(session).load()
            assert stored is not None and stored.snapshot["fills"] == []
        finally:
            release.set()
            await submission
            if balance_read is not None:
                await balance_read
    assert first.drain_events()
    restored = await _gateway(session_factory, paper_market)
    assert await restored.balances() == await first.balances()


@pytest.mark.parametrize("snapshot_number", [1, 2])
async def test_cancelled_snapshot_keeps_account_locked_until_thread_finishes(
    db_session, session_factory, paper_market, snapshot_number
) -> None:
    gateway = await _gateway(session_factory, paper_market)
    balances = await gateway.balances()
    entered, release = asyncio.Event(), Event()
    loop = asyncio.get_running_loop()
    original = gateway._simulator.snapshot
    calls = 0

    def delayed_snapshot():
        nonlocal calls
        calls += 1
        if calls == snapshot_number:
            loop.call_soon_threadsafe(entered.set)
            assert release.wait(timeout=5), "Snapshot thread was not released."
        return original()

    with patch.object(gateway._simulator, "snapshot", delayed_snapshot):
        submission = asyncio.create_task(gateway.submit(request(qty="1", price=None)))
        try:
            await asyncio.wait_for(entered.wait(), timeout=2)
            submission.cancel()
            await asyncio.sleep(0)
            assert not submission.done()
            assert gateway._lock.locked()
        finally:
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await submission

    if snapshot_number == 1:
        assert gateway.is_available
        assert await gateway.balances() == balances
    else:
        assert not gateway.is_available
        with pytest.raises(PaperStateUnavailableError):
            await gateway.balances()
    restored = await _gateway(session_factory, paper_market)
    assert await restored.balances() == balances
    assert await restored.executions("BTCUSDT") == []
