"""LocalOrderBook engine tests on recorded snapshot/delta sequences."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from src.domain.market.models import BookLevel, OrderBookUpdate
from src.domain.market.orderbook import (
    LocalOrderBook,
    OrderBookGapError,
    StaleOrderBookError,
)
from src.exceptions import DomainValidationError

NOW = datetime(2026, 10, 12, 12, 0, 0, tzinfo=UTC)


def _update(
    update_id: int,
    *,
    is_snapshot: bool = False,
    bids: list[tuple[str, str]] | None = None,
    asks: list[tuple[str, str]] | None = None,
    symbol: str = "BTCUSDT",
) -> OrderBookUpdate:
    return OrderBookUpdate(
        symbol=symbol,
        is_snapshot=is_snapshot,
        bids=[BookLevel(price=p, qty=q) for p, q in (bids or [])],
        asks=[BookLevel(price=p, qty=q) for p, q in (asks or [])],
        update_id=update_id,
        sequence=update_id * 10,
        received_at=NOW,
    )


def _snapshot(update_id: int = 1) -> OrderBookUpdate:
    return _update(
        update_id,
        is_snapshot=True,
        bids=[("100.0", "1.0"), ("99.0", "2.0"), ("98.0", "3.0")],
        asks=[("101.0", "1.5"), ("102.0", "2.5")],
    )


def test_exchange_timestamp_survives_snapshot_and_delta_for_admission_freshness():
    book = LocalOrderBook("BTCUSDT")
    book.apply(_snapshot().model_copy(update={"exchange_time": NOW}))
    assert book.snapshot().exchange_time == NOW
    later = NOW + timedelta(seconds=1)
    book.apply(_update(2).model_copy(update={"exchange_time": later, "received_at": later}))
    assert book.snapshot().exchange_time == later
    assert book.snapshot().received_at == later
    # A missing source timestamp is not replaced by receipt time or a previous timestamp.
    book.apply(_update(3))
    assert book.snapshot().exchange_time is None


def test_snapshot_initializes_sorted_book() -> None:
    book = LocalOrderBook("BTCUSDT")

    book.apply(_snapshot())
    snapshot = book.snapshot()

    assert [level.price for level in snapshot.bids] == [
        Decimal("100.0"),
        Decimal("99.0"),
        Decimal("98.0"),
    ]
    assert [level.price for level in snapshot.asks] == [Decimal("101.0"), Decimal("102.0")]
    assert snapshot.best_bid.price == Decimal("100.0")
    assert snapshot.best_ask.price == Decimal("101.0")
    assert snapshot.spread == Decimal("1.0")
    assert book.is_stale is False


def test_delta_applies_absolute_sizes_and_zero_deletes() -> None:
    book = LocalOrderBook("BTCUSDT")
    book.apply(_snapshot())

    book.apply(_update(2, bids=[("100.0", "5.0"), ("99.0", "0")], asks=[("103.0", "7.0")]))
    snapshot = book.snapshot()

    levels = {level.price: level.qty for level in snapshot.bids}
    assert levels[Decimal("100.0")] == Decimal("5.0")  # resized
    assert Decimal("99.0") not in levels  # deleted by zero size
    assert Decimal("98.0") in levels  # untouched
    assert snapshot.asks[-1].price == Decimal("103.0")  # new level appended


def test_gap_marks_stale_until_next_snapshot() -> None:
    book = LocalOrderBook("BTCUSDT")
    book.apply(_snapshot())

    with pytest.raises(OrderBookGapError, match="expected 2, got 3"):
        book.apply(_update(3, bids=[("100.0", "9.0")]))

    assert book.is_stale is True
    with pytest.raises(StaleOrderBookError):
        book.snapshot()
    # A further delta cannot heal the gap; only a snapshot can.
    with pytest.raises(StaleOrderBookError):
        book.apply(_update(4, bids=[("100.0", "9.0")]))

    book.apply(_snapshot(update_id=10))
    assert book.is_stale is False
    assert {level.price for level in book.snapshot().bids} == {
        Decimal("100.0"),
        Decimal("99.0"),
        Decimal("98.0"),
    }


def test_u1_resets_book_without_snapshot_flag() -> None:
    book = LocalOrderBook("BTCUSDT")
    book.apply(_snapshot())
    book.apply(_update(2, bids=[("100.0", "5.0")]))

    book.apply(_update(1, bids=[("200.0", "1.0")], asks=[("201.0", "1.0")]))

    snapshot = book.snapshot()
    assert [level.price for level in snapshot.bids] == [Decimal("200.0")]
    assert book.last_update_id == 1


def test_delta_before_any_snapshot_is_rejected() -> None:
    book = LocalOrderBook("BTCUSDT")

    with pytest.raises(StaleOrderBookError, match="before any snapshot"):
        book.apply(_update(5, bids=[("100.0", "1.0")]))

    assert book.is_stale is True


def test_wrong_symbol_is_rejected() -> None:
    book = LocalOrderBook("BTCUSDT")

    with pytest.raises(DomainValidationError, match="ETHUSDT"):
        book.apply(_update(1, is_snapshot=True, symbol="ETHUSDT"))


def test_book_is_trimmed_to_max_depth() -> None:
    book = LocalOrderBook("BTCUSDT", max_depth=2)
    book.apply(
        _update(
            1,
            is_snapshot=True,
            bids=[("100.0", "1"), ("99.0", "1"), ("98.0", "1")],
            asks=[("101.0", "1"), ("102.0", "1"), ("103.0", "1")],
        )
    )

    snapshot = book.snapshot()

    assert [level.price for level in snapshot.bids] == [Decimal("100.0"), Decimal("99.0")]
    assert [level.price for level in snapshot.asks] == [Decimal("101.0"), Decimal("102.0")]


def test_imbalance_over_chosen_depth() -> None:
    book = LocalOrderBook("BTCUSDT")
    book.apply(_snapshot())
    snapshot = book.snapshot()

    # bids 1+2+3=6, asks 1.5+2.5=4 over full depth.
    assert snapshot.imbalance(3) == Decimal("0.2")
    # Only the top level on each side: 1 vs 1.5.
    assert snapshot.imbalance(1) == Decimal("-0.2")


def test_imbalance_none_on_empty_book() -> None:
    book = LocalOrderBook("BTCUSDT")
    book.apply(_update(1, is_snapshot=True))

    assert book.snapshot().imbalance(5) is None


def test_force_stale_blocks_use_until_next_snapshot() -> None:
    """T1.9: принудительный stale (разрыв потока) — данные остаются, доступ нет."""
    book = LocalOrderBook("BTCUSDT")
    book.apply(_snapshot())
    book.apply(_update(2, bids=[("100.0", "5.0")]))

    book.force_stale()

    assert book.is_stale is True
    with pytest.raises(StaleOrderBookError):
        book.snapshot()
    with pytest.raises(StaleOrderBookError, match="delta while stale"):
        book.apply(_update(3, bids=[("100.0", "9.0")]))

    book.apply(_snapshot(update_id=20))
    assert book.is_stale is False
    assert book.snapshot().update_id == 20
