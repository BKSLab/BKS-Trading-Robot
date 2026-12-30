"""ReconciliationWorker tests (T2.7): startup-сверка, периодический цикл, stop.

Фейки: сессия БД (пустой async context manager), фабрика журнала —
заглушка; шлюзы не нужны, т.к. worker только проксирует их в сервис.
"""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any

import pytest
from sqlalchemy.exc import SQLAlchemyError
from src.domain.trading.enums import InternalOrderStatus
from src.exceptions import AppError
from src.services.trading.reconciliation import ReconcileReport
from src.workers.reconciliation_worker import ReconciliationWorker

NOW = datetime(2026, 11, 1, 12, 0, 0, tzinfo=UTC)


def _utc_now() -> datetime:
    return NOW


class _FakeJournal:
    """Заглушка журнала: фиксирует вызовы, состояние не хранит."""

    def __init__(self) -> None:
        self.calls: list[str] = []

    async def intents_with_status(self, status: InternalOrderStatus) -> list[Any]:
        self.calls.append(f"intents_with_status:{status.value}")
        return []

    async def update_intent_status(
        self, order_link_id: str, status: InternalOrderStatus, *, commit: bool = True
    ) -> None:
        self.calls.append(f"update_intent_status:{status.value}")

    async def append_fills(self, fills: Any, *, commit: bool = True) -> int:
        self.calls.append("append_fills")
        return 0

    async def save_exchange_order(self, order: Any, *, commit: bool = True) -> None:
        self.calls.append("save_exchange_order")

    async def save_trade_cycle(self, cycle: Any, *, commit: bool = True) -> None:
        self.calls.append("save_trade_cycle")

    async def get_order_journal(self, order_link_id: str) -> None:
        self.calls.append("get_order_journal")
        return None

    async def record_risk_event(self, **kwargs: Any) -> None:
        self.calls.append("record_risk_event")

    async def record_audit_entry(self, **kwargs: Any) -> None:
        self.calls.append("record_audit_entry")

    async def has_unknown_submission_intents(self) -> bool:
        self.calls.append("has_unknown_submission_intents")
        return False

    async def count_open_trade_cycles(self) -> int:
        self.calls.append("count_open_trade_cycles")
        return 0

    async def has_unprotected_entries(self, environment=None) -> bool:
        return False

    async def realized_pnl_since(self, since: Any, *, environment=None) -> Any:
        self.calls.append("realized_pnl_since")
        return None


class _FakeTradingGateway:
    async def open_orders(self, symbol: str) -> list[Any]:
        return []

    async def order_history(
        self, symbol: str, *, limit: int = 50, cursor: str | None = None
    ) -> tuple[list[Any], str | None]:
        return [], None

    async def executions(self, symbol: str, since_ms: int | None = None) -> list[Any]:
        return []


class _FakeAccountGateway:
    async def balances(self) -> list[Any]:
        return []

    async def fee_rate(self, symbol: str) -> Any:
        return None


@asynccontextmanager
async def _fake_session() -> AsyncGenerator[None, None]:
    yield None


def _worker(journal: _FakeJournal, **overrides: Any) -> ReconciliationWorker:
    options = {"interval_seconds": 3600.0, "utc_now": _utc_now}
    options.update(overrides)
    return ReconciliationWorker(
        _fake_session,  # type: ignore[arg-type]
        lambda session: journal,  # type: ignore[arg-type]
        _FakeTradingGateway(),
        _FakeAccountGateway(),
        ("BTCUSDT",),
        **options,
    )


async def test_run_once_resolves_unknown_submissions_on_fresh_session() -> None:
    journal = _FakeJournal()
    worker = _worker(journal)

    report = await worker.run_once()

    assert isinstance(report, ReconcileReport)
    assert "intents_with_status:UNKNOWN_SUBMISSION" in journal.calls
    assert "intents_with_status:ACKNOWLEDGED" in journal.calls
    assert "intents_with_status:PARTIALLY_FILLED" in journal.calls
    assert "intents_with_status:FILLED" in journal.calls
    assert worker.last_report is report


async def test_startup_reconcile_runs_full_symbol_and_balance_checks() -> None:
    journal = _FakeJournal()
    worker = _worker(journal)

    report = await worker.startup_reconcile()

    assert "intents_with_status:PENDING_SUBMISSION" in journal.calls
    assert report.balance_verified is True


async def test_run_loop_executes_startup_then_cycles_until_stop() -> None:
    journal = _FakeJournal()
    worker = _worker(journal, interval_seconds=0.01)
    cycles = 0

    original_run_once = worker.run_once

    async def counting_run_once() -> ReconcileReport:
        nonlocal cycles
        cycles += 1
        if cycles >= 3:
            await worker.stop()
        return await original_run_once()

    worker.run_once = counting_run_once  # type: ignore[method-assign]

    await worker.run()

    assert cycles == 3
    # Startup-сверка отработала ровно один раз до цикла.
    assert "intents_with_status:PENDING_SUBMISSION" in journal.calls


async def test_run_without_startup_reconcile_skips_full_sync() -> None:
    journal = _FakeJournal()
    worker = _worker(journal, interval_seconds=0.01, startup_reconcile=False)
    cycles = 0

    async def single_cycle() -> ReconcileReport:
        nonlocal cycles
        cycles += 1
        await worker.stop()
        return ReconcileReport()

    worker.run_once = single_cycle  # type: ignore[method-assign]

    await worker.run()

    assert cycles == 1
    assert "intents_with_status:PENDING_SUBMISSION" not in journal.calls
    assert "intents_with_status:UNKNOWN_SUBMISSION" not in journal.calls


async def test_run_loop_awaits_current_cycle_before_stopping() -> None:
    journal = _FakeJournal()
    worker = _worker(journal, interval_seconds=3600.0)

    async def stop_after_first() -> ReconcileReport:
        await worker.stop()
        return ReconcileReport()

    worker.run_once = stop_after_first  # type: ignore[method-assign]

    await asyncio.wait_for(worker.run(), timeout=5)

    assert worker.last_report is not None


@pytest.mark.parametrize(
    "incomplete",
    [
        ReconcileReport(errors=1, balance_verified=True),
        ReconcileReport(unresolved=1, balance_verified=True),
        ReconcileReport(balance_verified=False),
    ],
)
async def test_run_retries_incomplete_startup_before_periodic_cycle(
    incomplete: ReconcileReport,
) -> None:
    worker = _worker(_FakeJournal(), interval_seconds=0.001)
    calls = []

    async def startup() -> ReconcileReport:
        calls.append("startup")
        if len(calls) == 1:
            return incomplete
        return ReconcileReport(balance_verified=True)

    async def periodic() -> ReconcileReport:
        calls.append("periodic")
        await worker.stop()
        return ReconcileReport()

    worker.startup_reconcile = startup  # type: ignore[method-assign]
    worker.run_once = periodic  # type: ignore[method-assign]

    await asyncio.wait_for(worker.run(), timeout=2)

    assert calls == ["startup", "startup", "periodic"]


async def test_run_retries_startup_after_temporary_exception() -> None:
    worker = _worker(_FakeJournal(), interval_seconds=0.001)
    calls = []

    async def startup() -> ReconcileReport:
        calls.append("startup")
        if len(calls) == 1:
            raise AppError("temporary exchange failure")
        return ReconcileReport(balance_verified=True)

    async def periodic() -> ReconcileReport:
        calls.append("periodic")
        await worker.stop()
        return ReconcileReport()

    worker.startup_reconcile = startup  # type: ignore[method-assign]
    worker.run_once = periodic  # type: ignore[method-assign]

    await asyncio.wait_for(worker.run(), timeout=2)

    assert calls == ["startup", "startup", "periodic"]


@pytest.mark.parametrize("error", [AppError("temporary failure"), SQLAlchemyError(), OSError()])
async def test_run_survives_temporary_periodic_failure(error: Exception) -> None:
    worker = _worker(_FakeJournal(), interval_seconds=0.001, startup_reconcile=False)
    calls = 0

    async def periodic() -> ReconcileReport:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise error
        await worker.stop()
        return ReconcileReport()

    worker.run_once = periodic  # type: ignore[method-assign]

    await asyncio.wait_for(worker.run(), timeout=2)

    assert calls == 2


async def test_stop_wakes_worker_waiting_for_next_interval() -> None:
    worker = _worker(_FakeJournal(), interval_seconds=3600, startup_reconcile=False)
    cycle_done = asyncio.Event()

    async def periodic() -> ReconcileReport:
        cycle_done.set()
        return ReconcileReport()

    worker.run_once = periodic  # type: ignore[method-assign]
    running = asyncio.create_task(worker.run())
    await asyncio.wait_for(cycle_done.wait(), timeout=2)

    await worker.stop()
    await asyncio.wait_for(running, timeout=2)


async def test_task_cancellation_is_not_treated_as_retryable_failure() -> None:
    worker = _worker(_FakeJournal(), startup_reconcile=False)

    async def cancelled() -> ReconcileReport:
        raise asyncio.CancelledError

    worker.run_once = cancelled  # type: ignore[method-assign]

    with pytest.raises(asyncio.CancelledError):
        await worker.run()
