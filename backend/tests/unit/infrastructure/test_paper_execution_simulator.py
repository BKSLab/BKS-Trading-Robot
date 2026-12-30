"""Paper gateway: точный учёт, lifecycle, общая ликвидность и отсутствие hindsight."""

import asyncio
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from src.domain.events import EventChannel, EventSource, PlatformEvent
from src.domain.market.models import (
    BookLevel,
    Candle,
    Instrument,
    InstrumentStatus,
    OrderBookUpdate,
)
from src.domain.trading.enums import InternalOrderStatus, OrderSide, OrderType, TimeInForce
from src.domain.trading.models import AssetBalance, Fill, SpotOrderRequest
from src.domain.trading.order_state import OrderUpdatedPayload
from src.exceptions import DomainValidationError
from src.infrastructure.paper import PaperExecutionConfig, PaperExecutionSimulator
from src.services.market_state import MarketStateCache
from src.services.ports.bybit import BybitAccountGateway, BybitTradingGateway

_NOW = datetime(2026, 10, 15, 8, tzinfo=UTC)


@dataclass
class Clock:
    now: datetime = _NOW

    def __call__(self) -> datetime:
        return self.now


def instrument() -> Instrument:
    return Instrument(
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


def seed_book(
    cache: MarketStateCache,
    clock: Clock,
    *,
    asks: tuple[tuple[str, str], ...] = (("100", "1"), ("101", "2")),
    bids: tuple[tuple[str, str], ...] = (("99", "10"),),
    update_id: int = 1,
) -> None:
    cache.apply_event(
        PlatformEvent[OrderBookUpdate](
            type=EventChannel.MARKET_ORDERBOOK,
            event_id=f"book-{update_id}",
            timestamp_utc=clock(),
            source=EventSource.BYBIT,
            payload=OrderBookUpdate(
                symbol="BTCUSDT",
                is_snapshot=True,
                bids=[BookLevel(price=Decimal(p), qty=Decimal(q)) for p, q in bids],
                asks=[BookLevel(price=Decimal(p), qty=Decimal(q)) for p, q in asks],
                update_id=update_id,
                received_at=clock(),
            ),
        )
    )


def request(
    key: str = "link-1",
    *,
    side: OrderSide = OrderSide.BUY,
    qty: str = "2",
    price: str | None = "98",
    time_in_force: TimeInForce = TimeInForce.GTC,
) -> SpotOrderRequest:
    return SpotOrderRequest(
        symbol="BTCUSDT",
        side=side,
        order_type=OrderType.LIMIT if price is not None else OrderType.MARKET,
        qty=Decimal(qty),
        price=Decimal(price) if price is not None else None,
        time_in_force=time_in_force,
        order_link_id=key,
    )


@pytest.fixture
def market() -> tuple[PaperExecutionSimulator, MarketStateCache, Clock]:
    clock = Clock()
    cache = MarketStateCache(["BTCUSDT"])
    seed_book(cache, clock)
    simulator = PaperExecutionSimulator(
        cache,
        [instrument()],
        {"USDT": Decimal("1000"), "BTC": Decimal("10")},
        config=PaperExecutionConfig(
            maker_fee_rate=Decimal("0.001"), taker_fee_rate=Decimal("0.002")
        ),
        utc_now=clock,
    )
    return simulator, cache, clock


async def wallet(simulator: BybitAccountGateway) -> dict[str, AssetBalance]:
    return {balance.asset: balance for balance in await simulator.balances()}


async def test_market_buy_walks_book_and_debits_exact_notional_and_fees(market) -> None:
    simulator, _, clock = market
    gateway: BybitTradingGateway = simulator
    account: BybitAccountGateway = simulator

    ack = await gateway.submit(request(price=None))
    fills = await gateway.executions("BTCUSDT")
    orders, cursor = await gateway.order_history("BTCUSDT")
    balances = await wallet(account)

    assert ack.accepted and ack.environment == "paper"
    assert [(fill.price, fill.qty) for fill in reversed(fills)] == [
        (Decimal("100"), Decimal("1")),
        (Decimal("101"), Decimal("1")),
    ]
    assert sum((fill.fee for fill in fills), Decimal(0)) == Decimal("0.402")
    assert all(fill.fee_asset == "USDT" and fill.is_maker is False for fill in fills)
    assert balances["USDT"].free == Decimal("798.598")
    assert balances["BTC"].free == Decimal("12")
    assert all(balance.locked == 0 for balance in balances.values())
    assert orders[0].status == InternalOrderStatus.FILLED
    assert orders[0].avg_fill_price == Decimal("100.5")
    assert orders[0].filled_qty == Decimal("2")
    assert cursor is None and await gateway.open_orders("BTCUSDT") == []
    assert simulator.last_heartbeat_at() == clock()


async def test_market_sell_reserves_base_and_pays_quote_fee_from_proceeds(market) -> None:
    simulator, cache, clock = market
    seed_book(cache, clock, bids=(("99", "0.5"), ("98", "1.5")))

    ack = await simulator.submit(request(side=OrderSide.SELL, price=None))
    fills = await simulator.executions("BTCUSDT")
    balances = await wallet(simulator)

    assert ack.accepted
    assert sum((fill.price * fill.qty for fill in fills), Decimal(0)) == Decimal("196.5")
    assert sum((fill.fee for fill in fills), Decimal(0)) == Decimal("0.393")
    assert balances["BTC"].free == Decimal("8")
    assert balances["BTC"].locked == balances["USDT"].locked == 0
    assert balances["USDT"].free == Decimal("1196.107")


async def test_market_partial_fill_cancels_remainder_and_releases_reserve(market) -> None:
    simulator, _, _ = market

    ack = await simulator.submit(request(qty="5", price=None))
    orders, _ = await simulator.order_history("BTCUSDT")
    balances = await wallet(simulator)

    assert ack.accepted
    assert orders[0].status == InternalOrderStatus.CANCELED
    assert orders[0].qty == Decimal("5") and orders[0].filled_qty == Decimal("3")
    assert balances["BTC"].free == Decimal("13")
    assert balances["USDT"].free == Decimal("697.396")
    assert balances["USDT"].locked == 0


@pytest.mark.parametrize("side", [OrderSide.BUY, OrderSide.SELL])
async def test_market_slippage_stops_at_price_boundary_and_cancels_remainder(market, side) -> None:
    simulator, cache, clock = market
    seed_book(
        cache,
        clock,
        asks=(("100", "1"), ("101", "2")),
        bids=(("100", "1"), ("99", "2")),
        update_id=2,
    )
    order = request(side=side, qty="2", price=None).model_copy(
        update={"slippage_tolerance": Decimal("0.5")}
    )
    assert (await simulator.submit(order)).accepted
    fills = await simulator.executions("BTCUSDT")
    orders, _ = await simulator.order_history("BTCUSDT")
    assert [(fill.price, fill.qty) for fill in fills] == [(Decimal("100"), Decimal("1"))]
    assert orders[0].status == InternalOrderStatus.CANCELED
    assert orders[0].filled_qty == Decimal("1")
    assert all(balance.locked == 0 for balance in (await wallet(simulator)).values())


async def test_gtc_partial_then_cancel_preserves_fill_and_frees_only_remaining_reserve(
    market,
) -> None:
    simulator, cache, clock = market
    ack = await simulator.submit(request())
    reserved = await wallet(simulator)
    assert reserved["USDT"].locked == Decimal("196.392")
    assert reserved["USDT"].free == Decimal("803.608")

    seed_book(cache, clock, asks=(("97", "0.5"),), update_id=2)
    fills = await simulator.match_orders("BTCUSDT")
    partial = (await simulator.open_orders("BTCUSDT"))[0]
    balances = await wallet(simulator)

    assert partial.status == InternalOrderStatus.PARTIALLY_FILLED
    assert partial.filled_qty == Decimal("0.5") and partial.avg_fill_price == Decimal("97")
    assert fills[0].is_maker is True and fills[0].fee == Decimal("0.0485")
    assert balances["USDT"].locked == Decimal("147.294")
    assert balances["USDT"].total == Decimal("951.4515")

    await simulator.cancel(ack.order_id, ack.order_link_id, "BTCUSDT")
    events = simulator.drain_events()
    await simulator.cancel(None, ack.order_link_id, "BTCUSDT")
    after = await wallet(simulator)
    orders, _ = await simulator.order_history("BTCUSDT")
    assert after["USDT"].free == Decimal("951.4515") and after["USDT"].locked == 0
    assert after["BTC"].free == Decimal("10.5")
    assert orders[0].filled_qty == Decimal("0.5")
    assert orders[0].status == InternalOrderStatus.CANCELED
    assert events and simulator.drain_events() == []


async def test_same_snapshot_liquidity_is_shared_and_not_replenished_by_replay(market) -> None:
    simulator, _, _ = market
    first = request("first", qty="1", price=None)
    first_ack, replay_ack = await asyncio.gather(simulator.submit(first), simulator.submit(first))
    second = await simulator.submit(request("second", qty="1", price=None))
    third = await simulator.submit(request("third", qty="2", price=None))
    exhausted = await simulator.submit(request("fourth", qty="1", price=None))
    fills = await simulator.executions("BTCUSDT")

    assert first_ack == replay_ack and second.accepted and third.accepted
    assert exhausted.accepted is False
    assert sum((fill.qty for fill in fills), Decimal(0)) == Decimal("3")
    assert len({fill.exec_id for fill in fills}) == 3
    assert await simulator.match_orders("BTCUSDT") == []
    balances = await wallet(simulator)
    assert balances["BTC"].free == Decimal("13")


async def test_gtc_repeated_match_waits_for_new_snapshot(market) -> None:
    simulator, cache, clock = market
    await simulator.submit(request(qty="3", price="100"))

    assert await simulator.match_orders("BTCUSDT") == []
    assert (await simulator.open_orders("BTCUSDT"))[0].filled_qty == Decimal("1")
    seed_book(cache, clock, asks=(("99", "1"),), update_id=2)
    fills = await simulator.match_orders("BTCUSDT")

    assert len(fills) == 1 and fills[0].is_maker is True
    assert (await simulator.open_orders("BTCUSDT"))[0].filled_qty == Decimal("2")
    assert await simulator.match_orders("BTCUSDT") == []


async def test_fok_insufficient_depth_cancels_without_consuming_liquidity_or_balance(
    market,
) -> None:
    simulator, _, _ = market
    initial = await simulator.balances()

    ack = await simulator.submit(request(qty="4", price="101", time_in_force=TimeInForce.FOK))
    history, _ = await simulator.order_history("BTCUSDT")

    assert ack.accepted and history[0].status == InternalOrderStatus.CANCELED
    assert history[0].filled_qty == 0 and await simulator.executions("BTCUSDT") == []
    assert await simulator.balances() == initial
    assert (await simulator.submit(request("next", qty="3", price=None))).accepted
    assert sum((fill.qty for fill in await simulator.executions("BTCUSDT")), Decimal(0)) == 3


async def test_exchange_snapshot_replay_with_new_received_at_does_not_refill_depth(market) -> None:
    simulator, cache, clock = market
    seed_book(cache, clock, asks=(("100", "1"),))
    await simulator.submit(request("first", qty="1", price=None))
    clock.now += timedelta(seconds=1)
    seed_book(cache, clock, asks=(("100", "1"),))

    replayed = await simulator.submit(request("replay", qty="1", price=None))

    assert replayed.accepted is False
    assert len(await simulator.executions("BTCUSDT")) == 1
    seed_book(cache, clock, asks=(("100", "1"),), update_id=2)
    assert (await simulator.submit(request("new", qty="1", price=None))).accepted


async def test_sell_orders_cannot_reserve_the_same_base_balance_twice(market) -> None:
    simulator, _, _ = market
    first = await simulator.submit(request("resting", qty="8", price="110", side=OrderSide.SELL))

    oversold = await simulator.submit(request("oversold", qty="3", price=None, side=OrderSide.SELL))
    balances = await wallet(simulator)

    assert first.accepted and oversold.accepted is False
    assert balances["BTC"].free == 2 and balances["BTC"].locked == 8
    assert await simulator.executions("BTCUSDT") == []
    await simulator.cancel(first.order_id, first.order_link_id, "BTCUSDT")
    assert (await wallet(simulator))["BTC"].free == 10


async def test_partial_sell_credits_quote_fee_and_retains_only_unfilled_base_reserve(
    market,
) -> None:
    simulator, cache, clock = market
    ack = await simulator.submit(request(qty="4", price="110", side=OrderSide.SELL))
    seed_book(cache, clock, bids=(("120", "1"),), update_id=2)

    fills = await simulator.match_orders("BTCUSDT")
    balances = await wallet(simulator)

    assert len(fills) == 1 and fills[0].fee == Decimal("0.12")
    assert balances["BTC"].free == 6 and balances["BTC"].locked == 3
    assert balances["USDT"].free == Decimal("1119.88")
    await simulator.cancel(ack.order_id, ack.order_link_id, "BTCUSDT")
    assert (await wallet(simulator))["BTC"].free == 9


async def test_quote_rounding_dust_never_requires_new_free_balance_during_fill() -> None:
    clock = Clock()
    cache = MarketStateCache(["BTCUSDT"])
    tiny_instrument = instrument().model_copy(
        update={"quote_precision": 2, "min_order_amt": Decimal("0.000001")}
    )
    seed_book(cache, clock, asks=(("0.01", "0.0001"),), bids=())
    simulator = PaperExecutionSimulator(
        cache,
        [tiny_instrument],
        {"USDT": Decimal("0.01")},
        config=PaperExecutionConfig(),
        utc_now=clock,
    )
    ack = await simulator.submit(request(qty="0.0003", price="0.01"))
    assert ack.accepted
    for update_id in (2, 3):
        seed_book(cache, clock, asks=(("0.01", "0.0001"),), bids=(), update_id=update_id)
        await simulator.match_orders("BTCUSDT")

    balances = await wallet(simulator)
    fills = await simulator.executions("BTCUSDT")
    assert balances["BTC"].free == Decimal("0.0003")
    assert balances["USDT"].free == Decimal("0.009997")
    assert balances["USDT"].locked == 0 and len(fills) == 3
    assert sum((fill.price * fill.qty + fill.fee for fill in fills), Decimal(0)) == Decimal(
        "0.000003"
    )


async def test_ioc_limit_does_not_trade_above_limit_or_leave_reserve(market) -> None:
    simulator, _, _ = market

    await simulator.submit(request(price="100", time_in_force=TimeInForce.IOC))
    orders, _ = await simulator.order_history("BTCUSDT")
    balances = await wallet(simulator)

    assert orders[0].status == InternalOrderStatus.CANCELED
    assert orders[0].filled_qty == 1 and orders[0].avg_fill_price == 100
    assert balances["USDT"].free == Decimal("899.8")
    assert balances["USDT"].locked == 0


async def test_amend_reprices_and_reserves_new_quantity_without_breaking_submit_replay(
    market,
) -> None:
    simulator, _, _ = market
    original = request()
    first = await simulator.submit(original)

    amended = await simulator.amend(
        order_link_id="link-1", symbol="BTCUSDT", qty=Decimal("3"), price=Decimal("101")
    )
    replay = await simulator.submit(original)
    history, _ = await simulator.order_history("BTCUSDT")
    balances = await wallet(simulator)

    assert amended.accepted and replay == first
    assert history[0].qty == 3 and history[0].price == 101
    assert history[0].status == InternalOrderStatus.FILLED
    assert balances["USDT"].free == Decimal("697.396")
    assert balances["USDT"].locked == 0 and balances["BTC"].free == 13


async def test_rejected_amend_is_atomic_for_order_reserve_and_liquidity(market) -> None:
    simulator, _, _ = market
    await simulator.submit(request())
    before = await simulator.balances()
    order_before = await simulator.open_orders("BTCUSDT")

    amended = await simulator.amend(order_link_id="link-1", symbol="BTCUSDT", qty=Decimal("20"))

    assert amended.accepted is False and "Insufficient" in amended.reject_reason
    assert await simulator.balances() == before
    assert await simulator.open_orders("BTCUSDT") == order_before
    ack = await simulator.submit(request("second", qty="1", price=None))
    assert ack.accepted
    assert (await simulator.executions("BTCUSDT"))[0].price == 100


async def test_amend_below_filled_quantity_is_rejected(market) -> None:
    simulator, _, _ = market
    await simulator.submit(request(qty="2", price="100"))
    before = await simulator.balances()

    ack = await simulator.amend(order_link_id="link-1", symbol="BTCUSDT", qty=Decimal("1"))

    assert ack.accepted is False and "filled qty" in ack.reject_reason
    assert await simulator.balances() == before


async def test_insufficient_balance_rejection_and_replay_do_not_reserve_or_consume(market) -> None:
    simulator, _, _ = market
    before = await simulator.balances()
    oversized = request(qty="11", price="100")

    ack = await simulator.submit(oversized)
    replay = await simulator.submit(oversized)

    assert ack == replay and ack.accepted is False
    assert "Insufficient" in ack.reject_reason
    assert await simulator.balances() == before
    assert await simulator.executions("BTCUSDT") == []
    assert (await simulator.submit(request("small", qty="1", price=None))).accepted


async def test_reusing_order_link_for_changed_request_is_rejected_without_mutation(market) -> None:
    simulator, _, _ = market
    await simulator.submit(request())
    before = await simulator.balances()

    with pytest.raises(DomainValidationError, match="another request"):
        await simulator.submit(request(qty="1"))

    assert await simulator.balances() == before
    assert len(await simulator.open_orders("BTCUSDT")) == 1


@pytest.mark.parametrize(
    "bad_request",
    [
        request(qty="0"),
        request(qty="0.00001"),
        request(qty="0.0001"),
        request(price="98.001"),
        request().model_copy(update={"stop_loss": Decimal("90")}),
    ],
    ids=["zero-qty", "base-precision", "min-notional", "tick-size", "unsupported-protection"],
)
async def test_invalid_orders_are_rejected_before_any_fill_or_reservation(
    market, bad_request
) -> None:
    simulator, _, _ = market
    initial = await simulator.balances()

    ack = await simulator.submit(bad_request)

    assert ack.accepted is False and ack.reject_reason
    assert await simulator.balances() == initial
    assert await simulator.executions("BTCUSDT") == []


async def test_stale_or_future_book_cannot_fill_but_cancel_still_releases_funds(market) -> None:
    simulator, cache, clock = market
    ack = await simulator.submit(request())
    clock.now += timedelta(seconds=31)
    stale = await simulator.submit(request("stale", qty="1", price=None))
    assert stale.accepted is False
    assert await simulator.match_orders("BTCUSDT") == []

    clock.now += timedelta(seconds=1)
    seed_book(cache, clock, update_id=2)
    clock.now -= timedelta(seconds=1)
    future = await simulator.submit(request("future", qty="1", price=None))
    assert future.accepted is False

    canceled = await simulator.cancel(ack.order_id, ack.order_link_id, "BTCUSDT")
    balances = await wallet(simulator)
    assert canceled.accepted and balances["USDT"].free == 1000
    assert balances["USDT"].locked == 0


def seed_candle(cache: MarketStateCache, clock: Clock, candle: Candle) -> None:
    cache.apply_event(
        PlatformEvent[Candle](
            type=EventChannel.MARKET_KLINE,
            event_id="candle",
            timestamp_utc=clock(),
            source=EventSource.BYBIT,
            payload=candle,
        )
    )


def candle(open_time: datetime, *, is_closed: bool = True) -> Candle:
    return Candle(
        symbol="BTCUSDT",
        interval="1",
        open_time=open_time,
        open=Decimal("100"),
        high=Decimal("105"),
        low=Decimal("95"),
        close=Decimal("101"),
        volume=Decimal("5"),
        is_closed=is_closed,
    )


async def test_closed_candle_budget_is_shared_fifo_and_cannot_be_replayed(market) -> None:
    simulator, cache, clock = market
    await simulator.submit(request("first"))
    await simulator.submit(request("second"))
    cache.mark_books_stale()
    closed = candle(clock() + timedelta(seconds=1))
    clock.now = closed.open_time + timedelta(minutes=1)
    seed_candle(cache, clock, closed)

    fills = await simulator.match_orders("BTCUSDT")
    replay = await simulator.match_orders("BTCUSDT")
    orders = await simulator.open_orders("BTCUSDT")

    assert len(fills) == 1 and replay == []
    assert fills[0].qty == Decimal("0.5") and fills[0].price == 98
    assert fills[0].is_maker is True and fills[0].exchange_time == clock()
    assert orders[0].filled_qty == Decimal("0.5") and orders[1].filled_qty == 0
    balances = await wallet(simulator)
    assert balances["USDT"].total == Decimal("950.951")


@pytest.mark.parametrize(
    ("original_price", "amend_qty", "amend_price"),
    [
        ("90", None, Decimal("100")),
        ("100", Decimal("3"), None),
    ],
    ids=["price-change", "quantity-increase"],
)
async def test_successful_amend_cannot_fill_against_candle_before_current_terms(
    market, original_price: str, amend_qty: Decimal | None, amend_price: Decimal | None
) -> None:
    simulator, cache, clock = market
    seed_book(cache, clock, asks=(("105", "10"),))
    await simulator.submit(request(price=original_price))
    old_candle = candle(clock() + timedelta(seconds=1))
    clock.now = old_candle.open_time + timedelta(minutes=1, seconds=1)
    amended_at = clock()
    seed_candle(cache, clock, old_candle)
    seed_book(cache, clock, asks=(("105", "10"),), update_id=2)

    ack = await simulator.amend(
        order_link_id="link-1", symbol="BTCUSDT", qty=amend_qty, price=amend_price
    )
    before = await simulator.balances()
    cache.mark_books_stale()

    assert ack.accepted
    assert await simulator.match_orders("BTCUSDT") == []
    assert await simulator.balances() == before
    order = (await simulator.open_orders("BTCUSDT"))[0]
    assert order.filled_qty == 0 and order.created_at == _NOW and order.updated_at == amended_at

    next_candle = candle(amended_at + timedelta(seconds=1))
    clock.now = next_candle.open_time + timedelta(minutes=1)
    seed_candle(cache, clock, next_candle)
    fills = await simulator.match_orders("BTCUSDT")

    assert len(fills) == 1 and fills[0].qty == Decimal("0.5") and fills[0].price == 100
    assert fills[0].exchange_time > amended_at


async def test_rejected_amend_keeps_original_candle_eligibility(market) -> None:
    simulator, cache, clock = market
    await simulator.submit(request())
    old_candle = candle(clock() + timedelta(seconds=1))
    clock.now = old_candle.open_time + timedelta(minutes=1, seconds=1)
    seed_candle(cache, clock, old_candle)
    seed_book(cache, clock, asks=(("105", "10"),), update_id=2)

    ack = await simulator.amend(order_link_id="link-1", symbol="BTCUSDT", qty=Decimal("20"))
    cache.mark_books_stale()
    fills = await simulator.match_orders("BTCUSDT")

    assert ack.accepted is False
    assert len(fills) == 1 and fills[0].qty == Decimal("0.5") and fills[0].price == 98


@pytest.mark.parametrize("scenario", ["unclosed", "future", "stale", "predates-order"])
async def test_candle_fallback_rejects_unconfirmed_future_stale_and_hindsight_data(
    market, scenario: str
) -> None:
    simulator, cache, clock = market
    await simulator.submit(request())
    cache.mark_books_stale()
    current = candle(clock() + timedelta(seconds=1), is_closed=scenario != "unclosed")
    clock.now = current.open_time + timedelta(minutes=1)
    if scenario == "future":
        clock.now -= timedelta(seconds=1)
    elif scenario == "stale":
        clock.now += timedelta(seconds=31)
    elif scenario == "predates-order":
        current = current.model_copy(update={"open_time": _NOW - timedelta(seconds=1)})
    seed_candle(cache, clock, current)
    initial = await simulator.balances()

    assert await simulator.match_orders("BTCUSDT") == []
    assert await simulator.balances() == initial


async def test_events_use_domain_payloads_paper_markers_and_stable_sequences(market) -> None:
    simulator, _, _ = market
    ack = await simulator.submit(request(qty="2", price=None))
    events = simulator.drain_events()
    transitions = [event.payload for event in events if event.type == EventChannel.ORDER_UPDATED]

    assert [transition.to_status for transition in transitions] == [
        InternalOrderStatus.ACKNOWLEDGED,
        InternalOrderStatus.PARTIALLY_FILLED,
        InternalOrderStatus.FILLED,
    ]
    expected = {
        EventChannel.ORDER_UPDATED: OrderUpdatedPayload,
        EventChannel.EXECUTION_CREATED: Fill,
        EventChannel.ACCOUNT_BALANCE: AssetBalance,
    }
    assert all(isinstance(event.payload, expected[event.type]) for event in events)
    assert all(
        event.environment == "paper" and event.source == EventSource.PAPER for event in events
    )
    assert [event.sequence for event in events] == list(range(1, len(events) + 1))
    assert len({event.event_id for event in events}) == len(events)
    assert all(
        event.order_id == ack.order_id
        for event in events
        if event.type != EventChannel.ACCOUNT_BALANCE
    )
    assert all('"environment":"paper"' in event.model_dump_json() for event in events)
    assert simulator.drain_events() == []


async def test_history_cursor_is_stable_when_new_terminal_order_arrives(market) -> None:
    simulator, _, _ = market
    for key in ("first", "second", "third"):
        await simulator.submit(request(key, time_in_force=TimeInForce.IOC))
    first, cursor = await simulator.order_history("BTCUSDT", limit=1)
    await simulator.submit(request("fourth", time_in_force=TimeInForce.IOC))
    second, next_cursor = await simulator.order_history("BTCUSDT", limit=1, cursor=cursor)

    assert first[0].order_link_id == "third" and second[0].order_link_id == "second"
    assert next_cursor is not None
    with pytest.raises(DomainValidationError, match="cursor"):
        await simulator.order_history("BTCUSDT", cursor="invalid")


async def test_execution_time_filter_is_inclusive_and_reads_are_defensive_copies(market) -> None:
    simulator, cache, clock = market
    await simulator.submit(request("first", qty="1", price=None))
    first_ms = int(clock().timestamp()) * 1000
    clock.now += timedelta(seconds=1)
    seed_book(cache, clock, update_id=2)
    await simulator.submit(request("second", qty="1", price=None))

    all_fills = await simulator.executions("BTCUSDT", since_ms=first_ms)
    later = await simulator.executions("BTCUSDT", since_ms=first_ms + 1)
    all_fills[0].qty = Decimal("999")
    balances = await simulator.balances()
    balances[0].free = Decimal("999")

    assert len(all_fills) == 2 and len(later) == 1 and later[0].order_link_id == "second"
    assert (await simulator.executions("BTCUSDT"))[0].qty == 1
    assert (await wallet(simulator))["BTC"].free == 12
    assert (await simulator.fee_rate("BTCUSDT")).environment == "paper"


async def test_cancel_wrong_symbol_or_mismatched_ids_cannot_release_reserve(market) -> None:
    simulator, _, _ = market
    ack = await simulator.submit(request())
    before = await simulator.balances()

    wrong_symbol = await simulator.cancel(ack.order_id, ack.order_link_id, "ETHUSDT")
    wrong_id = await simulator.cancel("wrong-id", ack.order_link_id, "BTCUSDT")

    assert wrong_symbol.accepted is False and wrong_id.accepted is False
    assert await simulator.balances() == before
    with pytest.raises(DomainValidationError, match="order_id or order_link_id"):
        await simulator.cancel(None, None, "BTCUSDT")


@pytest.mark.parametrize(
    "config",
    [
        {"maker_fee_rate": Decimal("-0.001")},
        {"taker_fee_rate": Decimal("1")},
        {"candle_participation": Decimal("1.1")},
        {"max_data_age": timedelta(0)},
    ],
)
def test_invalid_simulator_configuration_is_rejected(config) -> None:
    with pytest.raises(DomainValidationError):
        PaperExecutionConfig(**config)
