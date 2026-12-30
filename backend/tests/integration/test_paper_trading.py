"""TradingService → paper gateway → PostgreSQL journal/reconciler, без Bybit I/O."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import func, select
from src.db.models import FillRecord, TradeCycleRecord
from src.domain.market.models import (
    BookLevel,
    Instrument,
    InstrumentStatus,
    OrderBook,
    Ticker,
)
from src.domain.risk.risk_manager import RiskLimits, RiskManager
from src.domain.trading.enums import InternalOrderStatus, OrderSide, OrderType
from src.domain.trading.models import SpotOrderRequest
from src.exceptions import SubmissionOutcomeUnknownError
from src.infrastructure.bybit.errors import TransportError
from src.infrastructure.paper import PaperExecutionConfig, PaperExecutionSimulator
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from src.services.instrument_service import InstrumentService
from src.services.market_state import MarketStateCache
from src.services.ports.bybit import BybitMarketGateway, BybitTradingGateway
from src.services.time_sync import TimeSyncGuard
from src.services.trading import TradingService
from src.services.trading.reconciliation import ReconciliationService

_NOW = datetime(2026, 10, 15, 8, tzinfo=UTC)


def _now() -> datetime:
    return _NOW


@pytest.fixture
def paper() -> tuple[PaperExecutionSimulator, MarketStateCache, Instrument]:
    instrument = Instrument(
        symbol="BTCUSDT",
        base_coin="BTC",
        quote_coin="USDT",
        tick_size=Decimal("0.01"),
        min_order_qty=Decimal("0.0001"),
        min_order_amt=Decimal("1"),
        base_precision=4,
        quote_precision=8,
        status=InstrumentStatus.TRADING,
    )
    cache = MarketStateCache([instrument.symbol])
    cache.apply_restored(
        instrument.symbol,
        ticker=Ticker(
            symbol=instrument.symbol,
            last_price=Decimal("100"),
            high_price_24h=Decimal("105"),
            low_price_24h=Decimal("95"),
            volume_24h=Decimal("1000"),
            turnover_24h=Decimal("100000"),
            price_change_24h=Decimal("0.01"),
            observed_at=_NOW,
        ),
        book=OrderBook(
            symbol=instrument.symbol,
            bids=[BookLevel(price=Decimal("99"), qty=Decimal("10"))],
            asks=[
                BookLevel(price=Decimal("100"), qty=Decimal("1")),
                BookLevel(price=Decimal("101"), qty=Decimal("2")),
            ],
            update_id=1,
            received_at=_NOW,
        ),
    )
    simulator = PaperExecutionSimulator(
        cache,
        [instrument],
        {"USDT": Decimal("1000")},
        config=PaperExecutionConfig(taker_fee_rate=Decimal("0.002")),
        utc_now=_now,
    )
    return simulator, cache, instrument


def _service(
    paper: tuple[PaperExecutionSimulator, MarketStateCache, Instrument],
    journal: TradingJournalRepository,
    *,
    trading_gateway: BybitTradingGateway | None = None,
) -> TradingService:
    simulator, cache, instrument = paper
    market_gateway = AsyncMock(spec=BybitMarketGateway)
    market_gateway.instruments.return_value = [instrument]

    async def local_time() -> datetime:
        return _NOW

    return TradingService(
        trading_gateway=trading_gateway if trading_gateway is not None else simulator,
        account_gateway=simulator,
        journal=journal,
        market_state=cache,
        instruments=InstrumentService(
            market_gateway, (instrument.symbol,), ttl_seconds=3600, utc_now=_now
        ),
        time_sync=TimeSyncGuard(local_time, utc_now=_now),
        risk_manager=RiskManager(RiskLimits(max_order_notional=Decimal("1000"))),
        private_stream=simulator,
        data_max_age=timedelta(seconds=30),
        private_stream_max_silence=timedelta(seconds=30),
        environment="paper",
        utc_now=_now,
    )


def _request(*, limit: bool = False) -> SpotOrderRequest:
    return SpotOrderRequest(
        symbol="BTCUSDT",
        side=OrderSide.BUY,
        order_type=OrderType.LIMIT if limit else OrderType.MARKET,
        qty=Decimal("2"),
        price=Decimal("100") if limit else None,
    )


async def test_paper_market_service_reconciles_fills_and_cycle_into_postgres(
    db_session, paper
) -> None:
    simulator, _, _ = paper
    journal = TradingJournalRepository(db_session)
    service = _service(paper, journal)
    reconciler = ReconciliationService(simulator, simulator, journal, ("BTCUSDT",), utc_now=_now)

    intent = await service.place_order(_request(), actor="paper-test", idempotency_key="market")
    report = await reconciler.reconcile_on_startup()
    saved = await journal.get_order_journal(intent.order_link_id)
    replay = await service.place_order(_request(), actor="paper-test", idempotency_key="market")

    assert intent.status == InternalOrderStatus.ACKNOWLEDGED
    assert report.errors == 0 and report.balance_verified
    assert saved is not None and saved.order is not None and saved.trade_cycle is not None
    assert saved.intent.status == saved.order.status == InternalOrderStatus.FILLED
    assert saved.intent.environment == saved.order.environment == "paper"
    assert saved.trade_cycle.environment == "paper"
    assert all(fill.environment == "paper" for fill in saved.fills)
    assert saved.order.filled_qty == Decimal("2")
    assert saved.order.avg_fill_price == Decimal("100.5")
    assert len(saved.fills) == 2 and saved.trade_cycle.fees_total == Decimal("0.402")
    assert saved.trade_cycle.entry_fill_ids == [fill.exec_id for fill in saved.fills]
    assert replay.status == InternalOrderStatus.FILLED
    assert len(await simulator.executions("BTCUSDT")) == 2
    balances = {balance.asset: balance for balance in await simulator.balances()}
    assert balances["BTC"].free == 2 and balances["USDT"].free == Decimal("798.598")


async def test_paper_partial_cancel_and_repeated_reconcile_keep_single_fill_and_cycle(
    db_session, paper
) -> None:
    simulator, _, _ = paper
    journal = TradingJournalRepository(db_session)
    service = _service(paper, journal)
    reconciler = ReconciliationService(simulator, simulator, journal, ("BTCUSDT",), utc_now=_now)

    intent = await service.place_order(
        _request(limit=True), actor="paper-test", idempotency_key="partial"
    )
    await reconciler.reconcile_orders()
    partial = await journal.get_order_journal(intent.order_link_id)
    assert partial is not None and partial.order is not None
    assert partial.order.status == InternalOrderStatus.PARTIALLY_FILLED
    assert partial.order.filled_qty == 1

    await service.cancel_order(
        symbol="BTCUSDT", actor="paper-test", order_link_id=intent.order_link_id
    )
    first = await reconciler.reconcile_orders()
    second = await reconciler.reconcile_on_startup()
    saved = await journal.get_order_journal(intent.order_link_id)

    assert first.errors == second.errors == 0
    assert saved is not None and saved.order is not None and saved.trade_cycle is not None
    assert saved.order.status == saved.intent.status == InternalOrderStatus.CANCELED
    assert saved.intent.environment == saved.order.environment == "paper"
    assert saved.trade_cycle.environment == "paper"
    assert all(fill.environment == "paper" for fill in saved.fills)
    assert saved.order.filled_qty == 1 and len(saved.fills) == 1
    assert saved.trade_cycle.fees_total == Decimal("0.2")
    assert await db_session.scalar(select(func.count()).select_from(FillRecord)) == 1
    assert await db_session.scalar(select(func.count()).select_from(TradeCycleRecord)) == 1
    balances = {balance.asset: balance for balance in await simulator.balances()}
    assert balances["BTC"].free == 1 and balances["USDT"].free == Decimal("899.8")
    assert balances["USDT"].locked == 0


async def test_paper_fill_after_lost_ack_is_recovered_without_second_submission(
    db_session, paper
) -> None:
    simulator, _, _ = paper
    journal = TradingJournalRepository(db_session)
    gateway = AsyncMock(spec=BybitTradingGateway)

    async def lost_ack(order: SpotOrderRequest) -> None:
        await simulator.submit(order)
        raise TransportError("Simulated lost acknowledgment after paper fill.")

    gateway.submit.side_effect = lost_ack
    service = _service(paper, journal, trading_gateway=gateway)
    reconciler = ReconciliationService(simulator, simulator, journal, ("BTCUSDT",), utc_now=_now)

    with pytest.raises(SubmissionOutcomeUnknownError):
        await service.place_order(_request(), actor="paper-test", idempotency_key="lost-ack")
    replay = await service.place_order(_request(), actor="paper-test", idempotency_key="lost-ack")
    assert replay.status == InternalOrderStatus.UNKNOWN_SUBMISSION
    assert gateway.submit.await_count == 1

    report = await reconciler.reconcile_unknown_submissions()
    saved = await journal.get_order_journal(replay.order_link_id)
    assert report.unknown_resolved == 1 and report.errors == 0
    assert saved is not None and saved.order is not None and saved.trade_cycle is not None
    assert saved.intent.status == saved.order.status == InternalOrderStatus.FILLED
    assert saved.intent.environment == saved.order.environment == "paper"
    assert saved.trade_cycle.environment == "paper"
    assert all(fill.environment == "paper" for fill in saved.fills)
    assert saved.order.filled_qty == 2 and len(saved.fills) == 2
    assert gateway.submit.await_count == 1
    assert len(await simulator.executions("BTCUSDT")) == 2
