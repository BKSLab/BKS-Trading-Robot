"""DEMO runtime/outbox recovery on PostgreSQL with an entirely local fake exchange.

These scenarios cross the application-runtime, durable queue and private-stream
boundaries. They complement the isolated lifecycle and paper simulator tests;
no Bybit transport, credentials or exchange commands are used.
"""

import asyncio
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from sqlalchemy import func, select
from src.db.models import FillRecord, SubmissionOutboxRecord, TradeCycleRecord
from src.domain.market.models import BookLevel, Instrument, InstrumentStatus, OrderBook, Ticker
from src.domain.risk.risk_manager import RiskLimits, RiskManager
from src.domain.trading.enums import (
    InternalOrderStatus,
    OrderFilter,
    OrderSide,
    OrderType,
    TradeCycleStatus,
)
from src.domain.trading.models import (
    AssetBalance,
    ExchangeOrder,
    FeeRate,
    Fill,
    SpotOrderRequest,
    SubmissionAck,
)
from src.exceptions import NotFoundError, RiskCheckRejected, SubmissionOutcomeUnknownError
from src.infrastructure.bybit.errors import TransportError
from src.infrastructure.bybit.ws_private import PrivateStreamMessage
from src.infrastructure.persistence.repositories.private_stream import PrivateStreamEventRepository
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from src.infrastructure.persistence.repositories.trading_api import (
    QueuedTradingJournal,
    TradingApiRepository,
)
from src.infrastructure.persistence.runtime_lease import RuntimeLease
from src.services.instrument_service import InstrumentService
from src.services.market_state import MarketStateCache
from src.services.ports.bybit import BybitMarketGateway
from src.services.runtime import (
    RuntimeUnavailableError,
    TradingQueryService,
    TradingRuntime,
    confirmed_order_status,
)
from src.services.time_sync import TimeSyncGuard
from src.workers.private_stream_worker import PrivateStreamProcessor

_NOW = datetime(2026, 10, 16, 12, tzinfo=UTC)


def _request() -> SpotOrderRequest:
    return SpotOrderRequest(
        symbol="BTCUSDT",
        side=OrderSide.BUY,
        order_type=OrderType.LIMIT,
        qty=Decimal("2"),
        price=Decimal("100"),
        take_profit=Decimal("110"),
        stop_loss=Decimal("90"),
    )


class _Exchange:
    """Retains accepted exchange facts when the application owner is replaced."""

    def __init__(self) -> None:
        self.submissions: list[SpotOrderRequest] = []
        self.cancellations: list[tuple[str | None, str | None, str]] = []
        self.orders: dict[str, ExchangeOrder] = {}
        self.fills: list[Fill] = []
        self.lose_create_ack = False
        self.lose_cancel_ack = False
        self.visible = True

    async def submit(self, order: SpotOrderRequest) -> SubmissionAck:
        assert order.order_link_id is not None
        self.submissions.append(order)
        assert order.order_link_id not in self.orders, "A started create must never be retried"
        self.orders[order.order_link_id] = ExchangeOrder(
            environment="demo",
            order_id=f"demo-order-{len(self.submissions)}",
            order_link_id=order.order_link_id,
            symbol=order.symbol,
            side=order.side,
            order_type=order.order_type,
            qty=order.qty,
            price=order.price,
            status=InternalOrderStatus.ACKNOWLEDGED,
            take_profit=order.take_profit,
            stop_loss=order.stop_loss,
            created_at=_NOW,
            updated_at=_NOW,
        )
        if self.lose_create_ack:
            raise TransportError("Injected response loss after fake DEMO accepted create.")
        return SubmissionAck(
            accepted=True,
            environment="demo",
            order_id=self.orders[order.order_link_id].order_id,
            order_link_id=order.order_link_id,
        )

    async def cancel(
        self,
        order_id: str | None,
        order_link_id: str | None,
        symbol: str,
        *,
        order_filter: OrderFilter = OrderFilter.ORDER,
    ) -> SubmissionAck:
        assert order_filter == OrderFilter.ORDER
        self.cancellations.append((order_id, order_link_id, symbol))
        assert order_link_id is not None
        order = self.orders[order_link_id]
        self.orders[order_link_id] = order.model_copy(
            update={
                "status": InternalOrderStatus.CANCELED,
                "updated_at": _NOW + timedelta(seconds=3),
            }
        )
        if self.lose_cancel_ack:
            raise TransportError("Injected response loss after fake DEMO accepted cancel.")
        return SubmissionAck(
            accepted=True,
            environment="demo",
            order_id=order.order_id,
            order_link_id=order_link_id,
        )

    async def open_orders(self, symbol: str) -> list[ExchangeOrder]:
        return [
            order
            for order in self.orders.values()
            if self.visible
            and order.symbol == symbol
            and order.status
            in (InternalOrderStatus.ACKNOWLEDGED, InternalOrderStatus.PARTIALLY_FILLED)
        ]

    async def order_history(
        self, symbol: str, *, limit: int = 50, cursor: str | None = None
    ) -> tuple[list[ExchangeOrder], str | None]:
        return [
            order for order in self.orders.values() if self.visible and order.symbol == symbol
        ], None

    async def executions(self, symbol: str, since_ms: int | None = None) -> list[Fill]:
        return [fill for fill in self.fills if self.visible and fill.symbol == symbol]

    async def balances(self) -> list[AssetBalance]:
        return [AssetBalance(environment="demo", asset="USDT", free="1000", locked="0")]

    async def fee_rate(self, symbol: str) -> FeeRate:
        return FeeRate(
            environment="demo",
            symbol=symbol,
            maker_fee_rate="0.001",
            taker_fee_rate="0.001",
        )

    def last_heartbeat_at(self) -> datetime:
        return _NOW

    def fill(self, link: str, *, price: str, fee: str, asset: str, qty: str = "1") -> Fill:
        order = self.orders[link]
        quantity = order.filled_qty + Decimal(qty)
        fill = Fill(
            environment="demo",
            exec_id=f"demo-exec-{len(self.fills) + 1}",
            order_id=order.order_id,
            order_link_id=link,
            symbol=order.symbol,
            side=order.side,
            price=Decimal(price),
            qty=Decimal(qty),
            fee=Decimal(fee),
            fee_asset=asset,
            exchange_time=_NOW + timedelta(seconds=len(self.fills) + 1),
            observed_at=_NOW,
        )
        self.fills.append(fill)
        self.orders[link] = order.model_copy(
            update={
                "filled_qty": quantity,
                "status": InternalOrderStatus.FILLED
                if quantity == order.qty
                else InternalOrderStatus.PARTIALLY_FILLED,
                "updated_at": fill.exchange_time,
            }
        )
        return fill


def _execution_message(fills: list[Fill]) -> PrivateStreamMessage:
    return PrivateStreamMessage(
        topic="execution",
        received_at=_NOW,
        exchange_time=_NOW,
        data=[
            {
                "execId": fill.exec_id,
                "orderId": fill.order_id,
                "orderLinkId": fill.order_link_id,
                "symbol": fill.symbol,
                "side": fill.side.value,
                "execPrice": str(fill.price),
                "execQty": str(fill.qty),
                "execFee": str(fill.fee),
                "feeCurrency": fill.fee_asset,
                "execTime": str(int(fill.exchange_time.timestamp() * 1000)),
                "isMaker": False,
            }
            for fill in fills
        ],
    )


@pytest_asyncio.fixture
async def demo(session_factory, db_session):
    exchange = _Exchange()
    cache = MarketStateCache(["BTCUSDT"])
    cache.apply_restored(
        "BTCUSDT",
        ticker=Ticker(
            symbol="BTCUSDT",
            last_price=Decimal("100"),
            bid1_price=Decimal("99"),
            ask1_price=Decimal("101"),
            high_price_24h=Decimal("105"),
            low_price_24h=Decimal("95"),
            volume_24h=Decimal("1000"),
            turnover_24h=Decimal("100000"),
            price_change_24h=Decimal("0.01"),
            observed_at=_NOW,
        ),
        book=OrderBook(
            symbol="BTCUSDT",
            bids=[BookLevel(price=Decimal("99"), qty=Decimal("10"))],
            asks=[BookLevel(price=Decimal("101"), qty=Decimal("10"))],
            update_id=1,
            received_at=_NOW,
        ),
    )
    market = AsyncMock(spec=BybitMarketGateway)
    market.instruments.return_value = [
        Instrument(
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
    ]
    market.server_time.return_value = _NOW
    instruments = InstrumentService(market, ("BTCUSDT",), ttl_seconds=3600, utc_now=lambda: _NOW)
    runtimes: list[TradingRuntime] = []

    async def gateways():
        return exchange, exchange

    def make_runtime():
        runtime = TradingRuntime(
            session_factory,
            gateways,
            RuntimeLease(session_factory.kw["bind"]),
            cache,
            instruments,
            TimeSyncGuard(market.server_time, utc_now=lambda: _NOW),
            exchange,
            RiskManager(RiskLimits(max_order_notional="1000", max_open_positions=2)),
            journal_factory=TradingJournalRepository,
            queued_journal_factory=QueuedTradingJournal,
            repository_factory=TradingApiRepository,
            environment="demo",
            manual_enabled=True,
            interval_seconds=1,
            data_max_age=timedelta(seconds=30),
            private_stream_max_silence=timedelta(seconds=30),
            publish=lambda event: None,
            utc_now=lambda: _NOW,
        )
        runtimes.append(runtime)
        return runtime

    def processor():
        return PrivateStreamProcessor(
            asyncio.Queue(),
            session_factory,
            event_log=PrivateStreamEventRepository,
            journal=TradingJournalRepository,
            environment="demo",
            utc_now=lambda: _NOW,
        )

    runtime = make_runtime()
    await runtime.initialize()
    try:
        yield SimpleNamespace(
            runtime=runtime,
            exchange=exchange,
            make_runtime=make_runtime,
            processor=processor,
            sessions=session_factory,
            queries=TradingQueryService(
                session_factory,
                "demo",
                repository_factory=TradingApiRepository,
            ),
        )
    finally:
        for owner in reversed(runtimes):
            await owner.stop()


@pytest.mark.parametrize("ws_first", [True, False], ids=["ws-before-rest", "rest-before-ws"])
async def test_demo_accepted_create_lost_ack_cold_owner_recovery_deduplicates_fills_and_fees(
    demo, ws_first: bool
) -> None:
    intent = await demo.runtime.prepare(
        _request(),
        actor="demo-test",
        key="unknown-create",
        correlation_id=None,
    )
    assert demo.exchange.submissions == []
    demo.exchange.lose_create_ack = True
    demo.exchange.visible = False
    with pytest.raises(SubmissionOutcomeUnknownError):
        await demo.runtime.process_queue_once()
    assert len(demo.exchange.submissions) == len(demo.exchange.orders) == 1
    async with demo.sessions() as session:
        outbox = await session.get(SubmissionOutboxRecord, intent.intent_id)
        assert outbox.state == "STARTED" and outbox.started_at == _NOW

    competing = demo.make_runtime()
    with pytest.raises(RuntimeUnavailableError, match="Another process"):
        await competing.initialize()
    await demo.runtime.stop()
    restored = demo.make_runtime()
    await restored.initialize()
    assert await restored.process_queue_once() == 0
    await restored.reconcile()
    assert not restored.reconciliation_healthy
    assert (await demo.queries.order(intent.intent_id)).intent.status == (
        InternalOrderStatus.UNKNOWN_SUBMISSION
    )
    with pytest.raises(RiskCheckRejected) as rejected:
        await restored.prepare(
            _request(), actor="demo-test", key="another-entry", correlation_id=None
        )
    assert rejected.value.reason == "UNKNOWN_SUBMISSION_PENDING"
    replay = await restored.prepare(
        _request(),
        actor="demo-test",
        key="unknown-create",
        correlation_id=None,
    )
    assert replay.intent_id == intent.intent_id

    demo.exchange.fill(intent.order_link_id, price="100", fee="0.001", asset="BTC")
    demo.exchange.fill(intent.order_link_id, price="101", fee="0.101", asset="USDT")
    demo.exchange.visible = True
    processor = demo.processor()
    message = _execution_message(demo.exchange.fills)
    if ws_first:
        await processor.process_message(message)
    await restored.reconcile()
    await processor.process_message(message)
    await processor.process_message(message)
    await restored.reconcile()
    assert await restored.process_queue_once() == 0
    assert await demo.processor().recover_pending() == 0

    entry = await demo.queries.order(intent.intent_id)
    assert entry.intent.status == entry.order.status == InternalOrderStatus.FILLED
    assert entry.intent.environment == entry.order.environment == "demo"
    assert entry.order.filled_qty == Decimal("2")
    assert entry.order.avg_fill_price == Decimal("100.5")
    assert {fill.exec_id for fill in entry.fills} == {"demo-exec-1", "demo-exec-2"}
    assert all(fill.environment == "demo" for fill in entry.fills)
    assert entry.trade_cycle.environment == "demo"
    assert entry.trade_cycle.fees_total == Decimal("0.201")
    assert set(entry.trade_cycle.entry_fill_ids) == {"demo-exec-1", "demo-exec-2"}
    assert confirmed_order_status(entry.intent, entry.order, Decimal("2")) == (
        InternalOrderStatus.FILLED,
        True,
    )
    assert len(demo.exchange.submissions) == 1
    assert restored.reconciliation_healthy
    async with demo.sessions() as session:
        assert await session.scalar(select(func.count()).select_from(FillRecord)) == 2
        assert await session.scalar(select(func.count()).select_from(TradeCycleRecord)) == 1
        assert await TradingApiRepository(session, "demo").queued() == []
    paper_queries = TradingQueryService(
        demo.sessions,
        "paper",
        repository_factory=TradingApiRepository,
    )
    with pytest.raises(NotFoundError):
        await paper_queries.order(intent.intent_id)


async def test_demo_cancel_ack_loss_cold_restart_confirms_cancel_and_keeps_partial_position(demo):
    intent = await demo.runtime.prepare(
        _request(),
        actor="demo-test",
        key="cancel-recovery",
        correlation_id=None,
    )
    assert await demo.runtime.process_queue_once() == 1
    fill = demo.exchange.fill(intent.order_link_id, price="100", fee="0.001", asset="BTC")
    await demo.runtime.reconcile()
    demo.exchange.lose_cancel_ack = True
    with pytest.raises(TransportError):
        await demo.runtime.cancel(intent.intent_id, actor="demo-test")
    assert (await demo.queries.order(intent.intent_id)).intent.status == (
        InternalOrderStatus.PARTIALLY_FILLED
    )

    await demo.runtime.stop()
    restored = demo.make_runtime()
    await restored.initialize()
    assert await restored.process_queue_once() == 0
    await restored.reconcile()
    await demo.processor().process_message(_execution_message([fill]))
    await restored.reconcile()

    entry = await demo.queries.order(intent.intent_id)
    assert entry.intent.status == entry.order.status == InternalOrderStatus.CANCELED
    assert entry.order.filled_qty == Decimal("1")
    assert len(entry.fills) == 1
    assert entry.trade_cycle.status == TradeCycleStatus.OPEN
    assert entry.trade_cycle.closed_at is None
    assert entry.trade_cycle.fees_total == Decimal("0.1")
    assert entry.trade_cycle.entry_fill_ids == [fill.exec_id]
    assert entry.trade_cycle.environment == "demo"
    assert len(demo.exchange.submissions) == len(demo.exchange.cancellations) == 1
    assert restored.reconciliation_healthy
