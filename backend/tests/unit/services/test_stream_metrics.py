"""Unit tests for StreamMetricsTracker (T1.9, spec §10 M1-метрики).

Трекер наблюдает ретрансляцию pipeline -> backend: по событиям считает
bybit_ws_connected, bybit_ws_last_message_age_seconds и
market_orderbook_stale{symbol}.
"""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

from src.domain.events import EventChannel, EventSource, PlatformEvent
from src.domain.market.models import (
    BookLevel,
    ConnectionState,
    ConnectionStatus,
    OrderBook,
    Ticker,
)
from src.services.stream_metrics import (
    METRIC_ORDERBOOK_STALE,
    METRIC_WS_CONNECTED,
    METRIC_WS_MESSAGE_AGE,
    StreamMetricsTracker,
)

_NOW = datetime(2026, 11, 6, 12, 0, 0, tzinfo=UTC)


class _ManualClock:
    """Ручные часы: тест сдвигает время для проверки порогов staleness."""

    def __init__(self, start: datetime = _NOW) -> None:
        self.now = start

    def __call__(self) -> datetime:
        return self.now

    def advance(self, delta: timedelta) -> None:
        self.now += delta


def _event(payload: Any, channel: EventChannel) -> PlatformEvent[Any]:
    return PlatformEvent(
        type=channel,
        event_id="evt-1",
        timestamp_utc=_NOW,
        source=EventSource.BYBIT,
        payload=payload,
    )


def _ticker() -> Ticker:
    return Ticker(
        symbol="BTCUSDT",
        last_price=Decimal("65000.10"),
        bid1_price=Decimal("65000.00"),
        ask1_price=Decimal("65000.20"),
        high_price_24h=Decimal("66000"),
        low_price_24h=Decimal("64000"),
        volume_24h=Decimal("100"),
        turnover_24h=Decimal("6500000"),
        price_change_24h=Decimal("0.01"),
        observed_at=_NOW,
    )


def _book(symbol: str = "BTCUSDT") -> OrderBook:
    return OrderBook(
        symbol=symbol,
        bids=[BookLevel(price=Decimal("99"), qty=Decimal("1"))],
        asks=[BookLevel(price=Decimal("101"), qty=Decimal("2"))],
        update_id=7,
        sequence=None,
        exchange_time=None,
        received_at=_NOW,
    )


def _status(state: ConnectionState) -> PlatformEvent[Any]:
    return _event(
        ConnectionStatus(component="bybit.ws.public", state=state),
        EventChannel.SYSTEM_STATUS,
    )


def test_view_is_empty_before_any_event() -> None:
    tracker = StreamMetricsTracker(
        ["BTCUSDT"], stale_after=timedelta(seconds=5), utc_now=_ManualClock()
    )

    view = tracker.view()

    assert view.bybit_ws_connected is None
    assert view.bybit_ws_last_message_age_seconds is None
    assert view.market_orderbook_stale == {"BTCUSDT": 1}  # нет данных — stale


def test_market_events_lift_age_and_book_staleness() -> None:
    clock = _ManualClock()
    tracker = StreamMetricsTracker(
        ["BTCUSDT"], stale_after=timedelta(seconds=5), utc_now=clock
    )
    tracker.observe(_event(_ticker(), EventChannel.MARKET_TICKER))
    tracker.observe(_event(_book(), EventChannel.MARKET_ORDERBOOK))
    tracker.observe(_status(ConnectionState.CONNECTED))

    clock.advance(timedelta(seconds=2))
    view = tracker.view()

    assert view.bybit_ws_connected == 1
    assert view.bybit_ws_last_message_age_seconds == 2.0
    assert view.market_orderbook_stale == {"BTCUSDT": 0}


def test_disconnect_marks_ws_and_books_stale() -> None:
    clock = _ManualClock()
    tracker = StreamMetricsTracker(
        ["BTCUSDT", "ETHUSDT"], stale_after=timedelta(seconds=5), utc_now=clock
    )
    tracker.observe(_event(_book(), EventChannel.MARKET_ORDERBOOK))
    tracker.observe(_status(ConnectionState.CONNECTED))
    tracker.observe(_status(ConnectionState.DISCONNECTED))

    view = tracker.view()

    assert view.bybit_ws_connected == 0
    # Последний снапшот свежий, но поток разорван — книги неживые.
    assert view.market_orderbook_stale == {"BTCUSDT": 1, "ETHUSDT": 1}


def test_silent_orderbook_beyond_threshold_is_stale() -> None:
    """Gap/обрыв без system.status: молчание дельт старше порога -> stale."""
    clock = _ManualClock()
    tracker = StreamMetricsTracker(
        ["BTCUSDT"], stale_after=timedelta(seconds=5), utc_now=clock
    )
    tracker.observe(_status(ConnectionState.CONNECTED))
    tracker.observe(_event(_book(), EventChannel.MARKET_ORDERBOOK))

    clock.advance(timedelta(seconds=6))
    view = tracker.view()

    assert view.market_orderbook_stale == {"BTCUSDT": 1}
    assert view.bybit_ws_last_message_age_seconds == 6.0


def test_reconnect_and_fresh_snapshot_restore_metrics() -> None:
    """Сценарий M1: разрыв -> stale -> reconnect + снапшот -> восстановление."""
    clock = _ManualClock()
    tracker = StreamMetricsTracker(
        ["BTCUSDT"], stale_after=timedelta(seconds=5), utc_now=clock
    )
    tracker.observe(_event(_book(), EventChannel.MARKET_ORDERBOOK))
    tracker.observe(_status(ConnectionState.DISCONNECTED))
    assert tracker.view().market_orderbook_stale == {"BTCUSDT": 1}

    tracker.observe(_status(ConnectionState.CONNECTED))
    clock.advance(timedelta(seconds=1))
    tracker.observe(_event(_book(), EventChannel.MARKET_ORDERBOOK))
    view = tracker.view()

    assert view.bybit_ws_connected == 1
    assert view.market_orderbook_stale == {"BTCUSDT": 0}


def test_registry_is_fed_with_spec_metric_names() -> None:
    clock = _ManualClock()
    tracker = StreamMetricsTracker(
        ["BTCUSDT"], stale_after=timedelta(seconds=5), utc_now=clock
    )
    tracker.observe(_event(_book(), EventChannel.MARKET_ORDERBOOK))
    tracker.observe(_status(ConnectionState.CONNECTED))

    view = tracker.view()
    snapshot = tracker.registry.collect()

    assert view.bybit_ws_connected == snapshot[METRIC_WS_CONNECTED] == 1.0
    assert snapshot[METRIC_WS_MESSAGE_AGE] == 0.0
    assert snapshot[f"{METRIC_ORDERBOOK_STALE}{{symbol=BTCUSDT}}"] == 0.0
