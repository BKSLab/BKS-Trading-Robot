"""Feed runtime не превращает задержанные snapshots/heartbeat в свежие данные."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest
from src.domain.events import EventChannel, EventSource, PlatformEvent
from src.domain.market.models import (
    BookLevel,
    ConnectionState,
    ConnectionStatus,
    OrderBook,
    PublicTrade,
    Ticker,
)
from src.domain.market.orderbook import StaleOrderBookError
from src.services.private_stream_health import PrivateStreamHealthRelay
from src.services.runtime_market import RuntimeMarketFeed
from src.services.time_sync import TimeSyncError

NOW = datetime(2026, 10, 15, 10, tzinfo=UTC)
TTL = timedelta(seconds=10)


def _ticker(at: datetime = NOW, *, symbol: str = "BTCUSDT", price: str = "100") -> Ticker:
    return Ticker(
        symbol=symbol,
        last_price=Decimal(price),
        bid1_price=Decimal("99"),
        ask1_price=Decimal("101"),
        high_price_24h=Decimal("110"),
        low_price_24h=Decimal("90"),
        volume_24h=Decimal("10"),
        turnover_24h=Decimal("1000"),
        price_change_24h=Decimal("0"),
        observed_at=at,
    )


def _book(
    at: datetime = NOW, *, update_id: int = 10, bid: str = "99", symbol: str = "BTCUSDT"
) -> OrderBook:
    return OrderBook(
        symbol=symbol,
        bids=[BookLevel(price=Decimal(bid), qty=Decimal("1"))],
        asks=[BookLevel(price=Decimal("101"), qty=Decimal("1"))],
        update_id=update_id,
        received_at=at,
        exchange_time=at,
    )


def _event(payload: Any, **updates: Any) -> PlatformEvent[Any]:
    channel = {
        Ticker: EventChannel.MARKET_TICKER,
        OrderBook: EventChannel.MARKET_ORDERBOOK,
        ConnectionStatus: EventChannel.SYSTEM_STATUS,
        PublicTrade: EventChannel.MARKET_TRADE,
    }[type(payload)]
    return PlatformEvent(
        type=channel,
        event_id="evt",
        timestamp_utc=NOW,
        source=EventSource.BYBIT,
        payload=payload,
    ).model_copy(update=updates)


def _feed(clock: list[datetime] | None = None) -> RuntimeMarketFeed:
    current = clock if clock is not None else [NOW]
    feed = RuntimeMarketFeed(
        ["BTCUSDT", "ETHUSDT"],
        stale_after=TTL,
        utc_now=lambda: current[0],
    )
    feed.observe(_event(_ticker()))
    feed.observe(_event(_book()))
    return feed


def test_bridge_full_snapshots_allow_non_contiguous_exchange_ids() -> None:
    feed = _feed()
    feed.observe(_event(_book(update_id=50, bid="100")))
    assert not feed.cache.is_stale("BTCUSDT")
    assert feed.cache.book_snapshot("BTCUSDT").best_bid.price == Decimal("100")
    assert feed.last_heartbeat_at() == NOW
    assert feed.cache.is_stale("ETHUSDT")


def test_receipt_heartbeat_does_not_invent_an_engine_timestamp_for_admission() -> None:
    feed = _feed()
    missing = _book(update_id=11).model_copy(update={"exchange_time": None})
    feed.observe(_event(missing, exchange_timestamp=NOW))
    snapshot = feed.cache.book_snapshot("BTCUSDT")
    assert snapshot.update_id == 11
    assert snapshot.exchange_time is None
    assert snapshot.received_at == NOW
    assert feed.last_heartbeat_at() == NOW


def test_reordered_ticker_and_snapshot_do_not_roll_back_price_or_freshness() -> None:
    feed = _feed()
    feed.observe(_event(_ticker(NOW - timedelta(seconds=1), price="95")))
    feed.observe(_event(_book(NOW - timedelta(seconds=1), update_id=500, bid="94")))
    feed.observe(_event(_book(update_id=9, bid="94")))
    assert feed.cache.ticker("BTCUSDT").last_price == Decimal("100")
    assert feed.cache.book_snapshot("BTCUSDT").best_bid.price == Decimal("99")
    assert feed.last_heartbeat_at() == NOW


def test_book_age_is_checked_even_while_other_pair_and_ticker_are_fresh() -> None:
    clock = [NOW]
    feed = _feed(clock)
    clock[0] += TTL + timedelta(seconds=1)
    feed.observe(_event(_ticker(clock[0])))
    assert feed.cache.is_stale("BTCUSDT")
    assert feed.last_heartbeat_at() is None
    with pytest.raises(StaleOrderBookError):
        feed.cache.book_snapshot("BTCUSDT")
    # Часы нового envelope не обновляют возраст фактов старой книги.
    feed.observe(_event(_book(), timestamp_utc=clock[0]))
    assert feed.cache.is_stale("BTCUSDT")
    feed.observe(_event(_ticker(clock[0], symbol="ETHUSDT")))
    feed.observe(_event(_book(clock[0], symbol="ETHUSDT")))
    assert feed.last_heartbeat_at() == clock[0]
    assert feed.cache.is_stale("BTCUSDT")
    feed.observe(_event(_book(clock[0], update_id=60)))
    assert not feed.cache.is_stale("BTCUSDT")


@pytest.mark.parametrize("state", [ConnectionState.DISCONNECTED, ConnectionState.DEGRADED])
def test_public_disconnect_requires_new_snapshot(state: ConnectionState) -> None:
    feed = _feed()
    feed.observe(_event(ConnectionStatus(component="bybit.ws.public", state=state)))
    assert feed.cache.is_stale("BTCUSDT")
    assert feed.last_heartbeat_at() is None
    feed.observe(_event(_book(update_id=11)))
    assert not feed.cache.is_stale("BTCUSDT")


@pytest.mark.parametrize("offset", [-11, 1])
def test_old_and_future_snapshots_cannot_make_feed_ready(offset: int) -> None:
    feed = RuntimeMarketFeed(["BTCUSDT"], stale_after=TTL, utc_now=lambda: NOW)
    at = NOW + timedelta(seconds=offset)
    feed.observe(_event(_ticker(at)))
    feed.observe(_event(_book(at)))
    assert feed.cache.is_stale("BTCUSDT")
    assert feed.last_heartbeat_at() is None


def test_book_uses_exchange_clock_for_source_and_local_clock_for_receipt() -> None:
    exchange = [NOW + timedelta(milliseconds=430)]
    local = [NOW]
    healthy = True

    def exchange_now() -> datetime:
        if not healthy:
            raise TimeSyncError("missing")
        return exchange[0]

    feed = RuntimeMarketFeed(
        ["BTCUSDT"],
        stale_after=timedelta(milliseconds=500),
        utc_now=lambda: local[0],
        exchange_now=exchange_now,
    )
    stamp = exchange[0] - timedelta(milliseconds=20)
    feed.observe(_event(_ticker()))
    feed.observe(_event(_book().model_copy(update={"exchange_time": stamp})))
    assert not feed.cache.is_stale("BTCUSDT")
    assert feed.cache.book_snapshot("BTCUSDT").exchange_time == stamp
    feed.observe(
        _event(_book(update_id=11).model_copy(update={"exchange_time": exchange[0] + TTL}))
    )
    assert feed.cache.book_snapshot("BTCUSDT").update_id == 10
    healthy = False
    with pytest.raises(StaleOrderBookError):
        feed.cache.book_snapshot("BTCUSDT")
    healthy = True
    local[0] += timedelta(milliseconds=501)
    with pytest.raises(StaleOrderBookError):
        feed.cache.book_snapshot("BTCUSDT")


def test_private_health_is_separate_and_environment_scoped() -> None:
    clock = [NOW]
    feed = _feed(clock)
    status = ConnectionStatus(
        component="bybit.ws.private",
        state=ConnectionState.CONNECTED,
        last_message_at=NOW,
    )
    assert feed.private_last_heartbeat_at("demo") is None
    feed.observe(_event(status))  # legacy NULL environment не доказывает demo.
    assert feed.private_last_heartbeat_at("demo") is None
    feed.observe(_event(status, environment="testnet"))
    assert feed.private_last_heartbeat_at("testnet") == NOW
    assert feed.private_last_heartbeat_at("demo") is None
    feed.observe(_event(status, environment="demo"))
    assert feed.private_last_heartbeat_at("demo") == NOW
    # Запоздавший disconnect не откатывает более новый heartbeat.
    feed.observe(
        _event(
            status.model_copy(update={"state": ConnectionState.DISCONNECTED}),
            environment="demo",
            timestamp_utc=NOW - timedelta(seconds=1),
        )
    )
    assert feed.private_last_heartbeat_at("demo") == NOW
    clock[0] += TTL + timedelta(seconds=1)
    assert feed.private_last_heartbeat_at("demo") is None


def test_private_disconnect_clears_health_without_invalidating_public_book() -> None:
    feed = _feed()
    feed.observe(
        _event(
            ConnectionStatus(
                component="bybit.ws.private",
                state=ConnectionState.DISCONNECTED,
                last_message_at=NOW,
            ),
            environment="demo",
        )
    )
    assert feed.private_last_heartbeat_at("demo") is None
    assert not feed.cache.is_stale("BTCUSDT")


def test_health_relay_does_not_renew_a_silent_private_socket_or_share_mutable_status() -> None:
    clock = [NOW]
    feed = _feed(clock)
    captured: list[PlatformEvent[Any]] = []
    status = ConnectionStatus(
        component="bybit.ws.private",
        state=ConnectionState.CONNECTED,
        last_message_at=NOW,
    )
    relay = PrivateStreamHealthRelay(
        lambda: status,
        captured.append,
        environment="demo",
        interval_seconds=1,
        utc_now=lambda: clock[0],
    )
    relay.publish_once()
    status.state = ConnectionState.DISCONNECTED
    assert captured[0].payload.state == ConnectionState.CONNECTED
    feed.observe(captured[0])
    assert feed.private_last_heartbeat_at("demo") == NOW
    status.state = ConnectionState.CONNECTED
    clock[0] += TTL + timedelta(seconds=1)
    relay.publish_once()
    feed.observe(captured[-1])
    assert captured[-1].timestamp_utc == clock[0]
    assert feed.private_last_heartbeat_at("demo") is None


def test_trade_buffer_supports_twenty_thousand_executions_without_changing_deduplication():
    feed = RuntimeMarketFeed(
        ["BTCUSDT"],
        stale_after=TTL,
        utc_now=lambda: NOW,
        max_trades=20000,
    )
    template = PublicTrade(
        trade_id="template",
        symbol="BTCUSDT",
        price="100",
        qty="1",
        side="Buy",
        exchange_time=NOW,
        observed_at=NOW,
    )
    for index in range(20001):
        feed.observe(_event(template.model_copy(update={"trade_id": str(index)})))
    retained = feed.cache.trades("BTCUSDT")
    assert len(retained) == 20000
    assert retained[0].trade_id == "20000" and retained[-1].trade_id == "1"
    feed.observe(_event(retained[0].model_copy(update={"qty": Decimal(100)})))
    assert feed.cache.trades("BTCUSDT") == retained


def test_trade_with_small_clock_skew_becomes_visible_at_its_exchange_time() -> None:
    clock = [NOW]
    feed = _feed(clock)
    trade = PublicTrade(
        trade_id="near-future",
        symbol="BTCUSDT",
        price="100",
        qty="1",
        side="Buy",
        exchange_time=NOW + timedelta(milliseconds=120),
        observed_at=NOW,
    )
    feed.observe(_event(trade))
    feed.observe(
        _event(
            trade.model_copy(
                update={
                    "trade_id": "far-future",
                    "exchange_time": NOW + timedelta(seconds=1),
                }
            )
        )
    )

    assert feed.cache.trades("BTCUSDT") == ()
    clock[0] = trade.exchange_time
    assert feed.cache.trades("BTCUSDT") == (trade,)
    clock[0] = NOW + timedelta(seconds=1)
    assert feed.cache.trades("BTCUSDT") == (trade,)


def test_public_disconnect_requires_full_new_flow_window_even_when_old_tape_is_replayed():
    from src.domain.scalping import evaluate_scalp
    from tests.unit.domain import test_scalping as facts

    clock = [facts.NOW - timedelta(seconds=31)]
    feed = RuntimeMarketFeed(
        [facts.SYMBOL],
        stale_after=timedelta(seconds=120),
        utc_now=lambda: clock[0],
        max_trades=20000,
    )

    def observe(payload):
        feed.observe(_event(payload, timestamp_utc=clock[0]))

    def connected(state):
        observe(
            ConnectionStatus(component="bybit.ws.public", state=state, last_message_at=clock[0])
        )

    def evaluation():
        observe(facts.book(clock[0]))
        return evaluate_scalp(
            **facts.inputs(
                now=clock[0],
                book=feed.cache.book_snapshot(facts.SYMBOL),
                trades=feed.cache.trades(facts.SYMBOL),
            )
        )

    connected(ConnectionState.CONNECTED)
    clock[0] = facts.NOW
    old_tape = facts.trades(clock[0])
    for trade in old_tape:
        observe(trade)
    assert evaluation().action == "buy"
    connected(ConnectionState.DISCONNECTED)
    assert feed.cache.trades(facts.SYMBOL) == ()
    clock[0] += timedelta(seconds=1)
    connected(ConnectionState.CONNECTED)
    for trade in old_tape:
        observe(trade.model_copy(update={"observed_at": clock[0]}))
    assert feed.cache.trades(facts.SYMBOL) == ()
    warming = evaluation()
    assert warming.action == "no_trade"
    assert "scalp_flow_window_incomplete" in warming.reason_codes
    clock[0] += timedelta(seconds=1)
    template = old_tape[1].model_copy(
        update={
            "exchange_time": clock[0],
            "observed_at": clock[0],
        }
    )
    for index in range(5):
        observe(template.model_copy(update={"trade_id": f"rewarm-{index}"}))
    assert "scalp_flow_window_incomplete" in evaluation().reason_codes
    # A connected heartbeat must retain the accumulating window, rather than reset it.
    clock[0] += timedelta(seconds=30)
    connected(ConnectionState.CONNECTED)
    assert len(feed.cache.trades(facts.SYMBOL)) == 5
    for index in range(5):
        observe(
            template.model_copy(
                update={
                    "trade_id": f"live-{index}",
                    "exchange_time": clock[0],
                    "observed_at": clock[0],
                }
            )
        )
    warmed = evaluation()
    assert warmed.action == "buy" and warmed.features["flow_window_covered"] is True
