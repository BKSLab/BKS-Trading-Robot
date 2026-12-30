"""Bounded in-process observations of a single guarded IOC submission."""

from collections.abc import Awaitable
from dataclasses import dataclass, field
from datetime import datetime
from time import monotonic_ns
from typing import Any

from src.core.clock import UtcNow
from src.domain.market.models import OrderBook
from src.domain.trading.models import OrderIntent

IOC_SUBMISSION_AUDIT = "submission.scalp_ioc"


@dataclass
class AdmissionTiming:
    """Monotonic stage durations for one prepare or queued revalidation."""

    phase: str
    signal_id: str
    started_ns: int = field(default_factory=monotonic_ns)
    durations: dict[str, float] = field(default_factory=dict)
    facts: dict[str, Any] = field(default_factory=dict)

    def finish(self, name: str, started_ns: int) -> None:
        self.durations[name] = (monotonic_ns() - started_ns) / 1e6

    async def measure[T](self, name: str, operation: Awaitable[T]) -> T:
        started = monotonic_ns()
        try:
            return await operation
        finally:
            self.finish(name, started)

    def payload(self) -> dict[str, Any]:
        return {
            **self.facts,
            "signal_id": self.signal_id,
            "admission_phase": self.phase,
            "admission_ms": {
                **self.durations,
                "elapsed": (monotonic_ns() - self.started_ns) / 1e6,
            },
        }


@dataclass
class IocSubmissionTrace:
    """Keep only the observed stages and top of the exact final guard book."""

    intent: OrderIntent
    dispatch_at: datetime
    dispatch_ns: int
    guard_at: datetime | None = None
    exchange_guard_at: datetime | None = None
    guard_ns: int | None = None
    book: OrderBook | None = None
    post_at: datetime | None = None
    post_ns: int | None = None
    signing_clock_verified: bool | None = None
    finished_ns: int | None = None

    def observe_guard(
        self, book: OrderBook | None, now: datetime, *, exchange_now: datetime | None = None
    ) -> None:
        self.guard_at, self.guard_ns, self.book = now, monotonic_ns(), book
        self.exchange_guard_at = exchange_now

    def observe_post(self, utc_now: UtcNow, signing_clock_verified: bool) -> None:
        self.post_at, self.post_ns = utc_now(), monotonic_ns()
        self.signing_clock_verified = signing_clock_verified

    def observe_outcome(self) -> None:
        self.finished_ns = monotonic_ns()

    def audit_payload(self, outcome: str, now: datetime, code: str | None) -> dict[str, Any]:
        request = self.intent.request
        book, guard_at = self.book, self.guard_at
        admission = request.admission_guard
        assert admission is not None
        quote = None
        if book is not None and guard_at is not None:
            bid, ask = book.best_bid, book.best_ask
            quote = {
                "bid": str(bid.price) if bid is not None else None,
                "bid_qty": str(bid.qty) if bid is not None else None,
                "ask": str(ask.price) if ask is not None else None,
                "ask_qty": str(ask.qty) if ask is not None else None,
                "ask_within_limit": (
                    ask.price <= request.price
                    if ask is not None and request.price is not None
                    else None
                ),
                "exchange_at": book.exchange_time.isoformat() if book.exchange_time else None,
                "received_at": book.received_at.isoformat(),
                "exchange_age_ms": (
                    (self.exchange_guard_at - book.exchange_time).total_seconds() * 1000
                    if self.exchange_guard_at is not None and book.exchange_time is not None
                    else None
                ),
                "receive_age_ms": (guard_at - book.received_at).total_seconds() * 1000,
            }
        return {
            "version": 1,
            "environment": self.intent.environment,
            "symbol": request.symbol,
            "intent_id": self.intent.intent_id,
            "order_link_id": self.intent.order_link_id,
            "iteration_id": self.intent.correlation_id,
            "signal_id": admission.signal_id,
            "prepared_at": self.intent.created_at.isoformat(),
            "dispatch_at": self.dispatch_at.isoformat(),
            "guard_at": guard_at.isoformat() if guard_at else None,
            "exchange_guard_at": self.exchange_guard_at.isoformat()
            if self.exchange_guard_at
            else None,
            "post_started_at": self.post_at.isoformat() if self.post_at else None,
            "outcome_at": now.isoformat(),
            "outcome": outcome,
            "code": code,
            "limit": str(request.price) if request.price is not None else None,
            "quantity": str(request.qty),
            "quote_at_guard": quote,
            "ttl_remaining_ms": (
                (admission.valid_until - guard_at).total_seconds() * 1000
                if guard_at is not None
                else None
            ),
            "signing_clock_verified": self.signing_clock_verified,
            "dispatch_to_guard_ms": (
                (self.guard_ns - self.dispatch_ns) / 1e6 if self.guard_ns is not None else None
            ),
            "guard_to_post_ms": (
                (self.post_ns - self.guard_ns) / 1e6
                if self.guard_ns is not None and self.post_ns is not None
                else None
            ),
            "post_to_outcome_ms": (
                (self.finished_ns - self.post_ns) / 1e6
                if self.finished_ns is not None and self.post_ns is not None
                else None
            ),
        }
