from datetime import UTC, datetime, timedelta

import pytest
from src.domain.market.freshness import order_book_ages
from src.domain.market.models import OrderBook

_NOW = datetime(2026, 12, 29, 16, tzinfo=UTC)
_LIMIT = timedelta(milliseconds=500)


@pytest.mark.parametrize("offset_ms", [-430, 430])
@pytest.mark.parametrize(
    ("receive_age_ms", "exchange_age_ms", "fresh"),
    [(500, 500, True), (501, 500, False), (500, 501, False), (0, -1, False), (-1, 0, False)],
)
def test_book_ages_remain_in_separate_clock_domains(
    offset_ms, receive_age_ms, exchange_age_ms, fresh
):
    exchange_now = _NOW + timedelta(milliseconds=offset_ms)
    book = OrderBook(
        symbol="ETHUSDT",
        bids=[],
        asks=[],
        received_at=_NOW - timedelta(milliseconds=receive_age_ms),
        exchange_time=exchange_now - timedelta(milliseconds=exchange_age_ms),
    )
    ages = order_book_ages(book, local_now=_NOW, exchange_now=exchange_now)
    assert ages.receive_age == timedelta(milliseconds=receive_age_ms)
    assert ages.exchange_age == timedelta(milliseconds=exchange_age_ms)
    assert ages.is_fresh(_LIMIT) is fresh


def test_missing_exchange_timestamp_never_inherits_local_receipt_time():
    book = OrderBook(symbol="ETHUSDT", bids=[], asks=[], received_at=_NOW)
    ages = order_book_ages(book, local_now=_NOW, exchange_now=_NOW)
    assert ages.receive_age == timedelta(0)
    assert ages.exchange_age is None
    assert not ages.is_fresh(_LIMIT)
