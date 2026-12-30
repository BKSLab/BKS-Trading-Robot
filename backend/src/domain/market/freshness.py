"""Compare exchange and receive timestamps in their own clock domains."""

from dataclasses import dataclass
from datetime import datetime, timedelta

from src.domain.market.models import OrderBook


@dataclass(frozen=True, slots=True)
class BookAges:
    exchange_age: timedelta | None
    receive_age: timedelta | None

    def is_fresh(self, max_age: timedelta) -> bool:
        return (
            self.exchange_age is not None
            and timedelta(0) <= self.exchange_age <= max_age
            and self.receive_age is not None
            and timedelta(0) <= self.receive_age <= max_age
        )


def order_book_ages(
    book: OrderBook | None, *, local_now: datetime, exchange_now: datetime
) -> BookAges:
    if book is None:
        return BookAges(None, None)
    return BookAges(
        exchange_now - book.exchange_time if book.exchange_time is not None else None,
        local_now - book.received_at,
    )
