"""Unit tests for the in-memory metrics registry (T1.9)."""

from src.core.metrics import MetricsRegistry


def test_gauge_set_and_read_with_labels() -> None:
    registry = MetricsRegistry()

    registry.set_gauge("bybit_ws_connected", 1)
    registry.set_gauge("market_orderbook_stale", 0, {"symbol": "BTCUSDT"})

    assert registry.gauge("bybit_ws_connected") == 1.0
    assert registry.gauge("market_orderbook_stale", {"symbol": "BTCUSDT"}) == 0.0
    assert registry.gauge("market_orderbook_stale") is None
    assert registry.gauge("market_orderbook_stale", {"symbol": "ETHUSDT"}) is None


def test_gauge_set_overwrites_previous_value() -> None:
    registry = MetricsRegistry()

    registry.set_gauge("bybit_ws_connected", 1)
    registry.set_gauge("bybit_ws_connected", 0)

    assert registry.gauge("bybit_ws_connected") == 0.0


def test_counter_accumulates_and_labels_are_order_independent() -> None:
    registry = MetricsRegistry()

    registry.inc_counter("reconnects_total")
    registry.inc_counter("reconnects_total", 2.0)
    registry.inc_counter("queue_overflows_total", labels={"component": "ws"})

    assert registry.collect()["reconnects_total"] == 3.0
    assert registry.collect()["queue_overflows_total{component=ws}"] == 1.0


def test_collect_formats_prometheus_style_keys() -> None:
    registry = MetricsRegistry()

    registry.set_gauge("market_orderbook_stale", 1, {"symbol": "ETHUSDT"})
    registry.set_gauge("bybit_ws_last_message_age_seconds", 2.5)
    registry.inc_counter("reconnects_total")

    snapshot = registry.collect()

    assert snapshot == {
        "market_orderbook_stale{symbol=ETHUSDT}": 1.0,
        "bybit_ws_last_message_age_seconds": 2.5,
        "reconnects_total": 1.0,
    }
