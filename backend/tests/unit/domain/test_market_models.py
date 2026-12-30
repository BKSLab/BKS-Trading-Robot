"""Market model tests: Decimal-as-string serialization, UTC enforcement,
order book invariants and staleness."""

import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from pydantic import ValidationError
from src.domain.market.models import BookLevel, Instrument, OrderBook, Ticker
from src.domain.trading.enums import OrderSide

NOW = datetime(2026, 10, 12, 12, 0, 0, 123000, tzinfo=UTC)


def _instrument() -> Instrument:
    return Instrument(
        symbol="BTCUSDT",
        base_coin="BTC",
        quote_coin="USDT",
        tick_size="0.01",
        min_order_qty="0.0001",
        min_order_amt="5",
        base_precision=8,
        quote_precision=8,
        status="Trading",
    )


def _order_book() -> OrderBook:
    return OrderBook(
        symbol="BTCUSDT",
        bids=[BookLevel(price="65000.10", qty="1.5"), BookLevel(price="65000.00", qty="2")],
        asks=[BookLevel(price="65000.20", qty="1"), BookLevel(price="65000.30", qty="0.5")],
        update_id=42,
        sequence=100,
        exchange_time=NOW,
        received_at=NOW,
    )


def test_decimal_fields_serialize_to_json_string() -> None:
    instrument = _instrument()

    raw = instrument.model_dump_json()
    payload = json.loads(raw)

    assert payload["tick_size"] == "0.01"
    assert isinstance(payload["tick_size"], str)


def test_decimal_fields_stay_decimal_in_python_mode() -> None:
    instrument = _instrument()

    dumped = instrument.model_dump()

    assert dumped["tick_size"] == Decimal("0.01")


def test_datetime_fields_serialize_to_iso_utc() -> None:
    ticker = Ticker(
        symbol="BTCUSDT",
        last_price="65000.12",
        high_price_24h="66000",
        low_price_24h="64000",
        volume_24h="1200.5",
        turnover_24h="78000000",
        price_change_24h="-0.0156",
        observed_at=NOW,
    )

    payload = json.loads(ticker.model_dump_json())

    assert payload["observed_at"].startswith("2026-10-12T12:00:00.123")
    assert payload["observed_at"].endswith(("Z", "+00:00"))


def test_naive_datetime_is_rejected() -> None:
    naive = datetime(2026, 10, 12, 12, 0, 0)  # no tzinfo
    with pytest.raises(ValidationError, match="Naive datetime is not allowed"):
        Ticker(
            symbol="BTCUSDT",
            last_price="65000.12",
            high_price_24h="66000",
            low_price_24h="64000",
            volume_24h="1200.5",
            turnover_24h="78000000",
            price_change_24h="-0.0156",
            observed_at=naive,
        )


def test_non_utc_datetime_is_normalized_to_utc() -> None:
    from datetime import timezone

    plus4 = datetime(2026, 10, 12, 16, 0, 0, tzinfo=timezone(timedelta(hours=4)))
    ticker = Ticker(
        symbol="BTCUSDT",
        last_price="65000.12",
        high_price_24h="66000",
        low_price_24h="64000",
        volume_24h="1200.5",
        turnover_24h="78000000",
        price_change_24h="-0.0156",
        observed_at=plus4,
    )

    assert ticker.observed_at == datetime(2026, 10, 12, 12, 0, 0, tzinfo=UTC)


def test_order_book_computed_metrics() -> None:
    book = _order_book()

    assert book.best_bid is not None and book.best_bid.price == Decimal("65000.10")
    assert book.best_ask is not None and book.best_ask.price == Decimal("65000.20")
    assert book.spread == Decimal("0.10")
    assert book.mid_price == Decimal("65000.15")
    assert book.spread_bps is not None
    assert book.spread_bps.quantize(Decimal("0.001")) == Decimal("0.015")


def test_order_book_rejects_unsorted_bids() -> None:
    with pytest.raises(ValidationError, match="descending"):
        OrderBook(
            symbol="BTCUSDT",
            bids=[BookLevel(price="65000.00", qty="1"), BookLevel(price="65000.10", qty="1")],
            asks=[BookLevel(price="65000.20", qty="1")],
            received_at=NOW,
        )


def test_order_book_empty_side_yields_none_metrics() -> None:
    book = OrderBook(symbol="BTCUSDT", bids=[], asks=[], received_at=NOW)

    assert book.spread is None
    assert book.spread_bps is None
    assert book.mid_price is None


def test_order_book_staleness_with_injected_clock() -> None:
    book = _order_book()

    assert book.is_stale(timedelta(seconds=1), now=NOW + timedelta(seconds=2)) is True
    assert book.is_stale(timedelta(seconds=5), now=NOW + timedelta(seconds=2)) is False
    assert book.age(NOW + timedelta(seconds=2)) == timedelta(seconds=2)


def test_public_trade_side_uses_bybit_wire_values() -> None:
    from src.domain.market.models import PublicTrade

    trade = PublicTrade(
        trade_id="t-1",
        symbol="BTCUSDT",
        price="65000.12",
        qty="0.01",
        side="Buy",
        exchange_time=NOW,
        observed_at=NOW,
    )

    assert trade.side == OrderSide.BUY
    assert json.loads(trade.model_dump_json())["side"] == "Buy"


def test_order_book_metrics_from_order_book_derives_compact_fields() -> None:
    from src.domain.market.models import OrderBookMetrics

    book = _order_book()
    metrics = OrderBookMetrics.from_order_book(book, depth=5)

    assert metrics.symbol == "BTCUSDT"
    assert metrics.received_at == NOW
    assert metrics.mid_price is not None
    assert metrics.update_id == book.update_id
    assert metrics.imbalance is not None
