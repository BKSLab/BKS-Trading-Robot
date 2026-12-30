"""Интеграционный тест reconciler'а против реального репозитория (T2.7).

PostgreSQL поднимает session-фикстура conftest (testcontainers); сверяются
реальные инварианты хранилища: update_intent_status пишет статус, повторный
прогон reconciler'а не плодит fills (дедуп execId) и не меняет итог.
Требует Docker daemon; без него фикстура завершает тест явной ошибкой.
"""

import asyncio
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest
from sqlalchemy.ext.asyncio import AsyncSession
from src.db.models.runtime import SubmissionOutboxRecord
from src.domain.trading.enums import (
    InternalOrderStatus,
    OrderSide,
    OrderType,
    TradeCycleStatus,
)
from src.domain.trading.models import (
    AssetBalance,
    ExchangeOrder,
    FeeRate,
    Fill,
    OrderIntent,
    SpotOrderRequest,
    TradeCycle,
)
from src.exceptions import RepositoryError
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from src.infrastructure.persistence.repositories.trading_api import QueuedTradingJournal
from src.services.trading.lifecycle import OrderLifecycleService
from src.services.trading.reconciliation import ReconciliationService

_T0 = datetime(2026, 11, 1, 12, 0, 0, tzinfo=UTC)


def _intent(order_link_id: str = "ol-int-1") -> OrderIntent:
    return OrderIntent(
        intent_id=f"intent-{order_link_id}",
        order_link_id=order_link_id,
        request=SpotOrderRequest(
            symbol="BTCUSDT",
            side=OrderSide.BUY,
            order_type=OrderType.LIMIT,
            qty=Decimal("0.001"),
            price=Decimal("60000"),
        ),
        status=InternalOrderStatus.UNKNOWN_SUBMISSION,
        correlation_id="corr-1",
        created_at=_T0,
    )


def _exchange_order(
    order_link_id: str = "ol-int-1",
    *,
    status: InternalOrderStatus = InternalOrderStatus.FILLED,
    filled_qty: Decimal = Decimal("0.001"),
) -> ExchangeOrder:
    return ExchangeOrder(
        order_id="ord-int-1",
        order_link_id=order_link_id,
        symbol="BTCUSDT",
        side=OrderSide.BUY,
        order_type=OrderType.LIMIT,
        qty=Decimal("0.001"),
        price=Decimal("60000"),
        filled_qty=filled_qty,
        avg_fill_price=Decimal("60000") if filled_qty > 0 else None,
        status=status,
        created_at=_T0,
        updated_at=_T0,
    )


def _fill(exec_id: str, order_link_id: str = "ol-int-1") -> Fill:
    return Fill(
        exec_id=exec_id,
        order_id="ord-int-1",
        order_link_id=order_link_id,
        symbol="BTCUSDT",
        side=OrderSide.BUY,
        price=Decimal("60000"),
        qty=Decimal("0.001"),
        fee=Decimal("0.06"),
        fee_asset="USDT",
        exchange_time=_T0,
        observed_at=_T0,
    )


class _FakeTradingGateway:
    def __init__(self) -> None:
        self.open_by_symbol: dict[str, list[ExchangeOrder]] = {}
        self.history_by_symbol: dict[str, list[ExchangeOrder]] = {}
        self.executions_by_symbol: dict[str, list[Fill]] = {}

    async def submit(self, order: SpotOrderRequest) -> Any:  # pragma: no cover
        raise NotImplementedError

    async def amend(self, **kwargs: Any) -> Any:  # pragma: no cover
        raise NotImplementedError

    async def cancel(self, *args: Any) -> Any:  # pragma: no cover
        raise NotImplementedError

    async def open_orders(self, symbol: str) -> list[ExchangeOrder]:
        return list(self.open_by_symbol.get(symbol, []))

    async def order_history(
        self, symbol: str, *, limit: int = 50, cursor: str | None = None
    ) -> tuple[list[ExchangeOrder], str | None]:
        return list(self.history_by_symbol.get(symbol, [])), None

    async def executions(self, symbol: str, since_ms: int | None = None) -> list[Fill]:
        return list(self.executions_by_symbol.get(symbol, []))


class _FakeAccountGateway:
    async def balances(self) -> list[AssetBalance]:
        return [AssetBalance(asset="USDT", free="1000", locked="0")]

    async def fee_rate(self, symbol: str) -> FeeRate:
        return FeeRate(symbol=symbol, maker_fee_rate="0.001", taker_fee_rate="0.001")


async def test_reconciler_resolves_unknown_submission_in_postgres(db_session: AsyncSession) -> None:
    # Потеря ACK: intent UNKNOWN_SUBMISSION, ордер Filled в истории + fill.
    journal = TradingJournalRepository(db_session)
    await journal.save_intent(_intent())
    gateway = _FakeTradingGateway()
    gateway.history_by_symbol["BTCUSDT"] = [_exchange_order()]
    gateway.executions_by_symbol["BTCUSDT"] = [_fill("exec-int-1")]
    service = ReconciliationService(
        gateway,
        _FakeAccountGateway(),
        journal,
        ("BTCUSDT",),
        utc_now=lambda: _T0,
    )

    report = await service.reconcile_unknown_submissions()

    assert report.unknown_resolved == 1
    entry = await journal.get_order_journal("ol-int-1")
    assert entry is not None
    assert entry.intent.status == InternalOrderStatus.FILLED
    assert entry.order is not None and entry.order.order_id == "ord-int-1"
    assert [fill.exec_id for fill in entry.fills] == ["exec-int-1"]
    assert entry.trade_cycle is not None
    assert entry.trade_cycle.status == TradeCycleStatus.OPEN

    # Идемпотентность повторного прогона: статусы и fills не дублируются.
    second = await service.reconcile_unknown_submissions()
    assert second.unknown_resolved == 0
    assert second.fills_appended == 0
    entry_again = await journal.get_order_journal("ol-int-1")
    assert entry_again is not None
    assert len(entry_again.fills) == 1


async def test_reconciler_keeps_pending_intent_unknown_when_exchange_has_no_trace(
    db_session: AsyncSession,
) -> None:
    # Пустая ограниченная история не доказывает, что POST не дошёл до биржи.
    journal = TradingJournalRepository(db_session)
    pending = _intent().model_copy(update={"status": InternalOrderStatus.PENDING_SUBMISSION})
    await journal.save_intent(pending)
    service = ReconciliationService(
        _FakeTradingGateway(),
        _FakeAccountGateway(),
        journal,
        ("BTCUSDT",),
        utc_now=lambda: _T0,
    )

    report = await service.reconcile_on_startup()

    assert report.pending_rejected == 0
    assert report.unresolved == 1
    entry = await journal.get_order_journal("ol-int-1")
    assert entry is not None
    assert entry.intent.status == InternalOrderStatus.UNKNOWN_SUBMISSION
    assert entry.order is not None and entry.order.status == InternalOrderStatus.UNKNOWN_SUBMISSION
    assert await journal.has_unknown_submission_intents() is True


@pytest.mark.parametrize(
    ("outbox_state", "started_at", "intent_status", "expected"),
    [
        (
            "QUEUED",
            None,
            InternalOrderStatus.PENDING_SUBMISSION,
            InternalOrderStatus.PENDING_SUBMISSION,
        ),
        (
            "STARTED",
            _T0,
            InternalOrderStatus.PENDING_SUBMISSION,
            InternalOrderStatus.UNKNOWN_SUBMISSION,
        ),
        (
            "QUEUED",
            _T0,
            InternalOrderStatus.PENDING_SUBMISSION,
            InternalOrderStatus.UNKNOWN_SUBMISSION,
        ),
        (
            "STARTED",
            None,
            InternalOrderStatus.PENDING_SUBMISSION,
            InternalOrderStatus.UNKNOWN_SUBMISSION,
        ),
        (
            "QUEUED",
            None,
            InternalOrderStatus.UNKNOWN_SUBMISSION,
            InternalOrderStatus.UNKNOWN_SUBMISSION,
        ),
    ],
)
async def test_reconciler_uses_durable_outbox_proof_only_for_unclaimed_pending(
    db_session: AsyncSession,
    outbox_state,
    started_at,
    intent_status,
    expected,
) -> None:
    queued = QueuedTradingJournal(db_session)
    intent = _intent().model_copy(update={"status": intent_status, "environment": "demo"})
    await queued.save_intent(intent)
    outbox = await db_session.get(SubmissionOutboxRecord, intent.intent_id)
    assert outbox is not None
    outbox.state, outbox.started_at = outbox_state, started_at
    await db_session.commit()
    # Production reconciliation uses the base journal, rather than the enqueue adapter.
    journal = TradingJournalRepository(db_session)
    service = ReconciliationService(
        _FakeTradingGateway(),
        _FakeAccountGateway(),
        journal,
        ("BTCUSDT",),
        environment="demo",
        utc_now=lambda: _T0,
    )

    report = await service.reconcile_on_startup()

    entry = await journal.get_order_journal(intent.order_link_id)
    assert entry is not None and entry.intent.status == expected
    assert report.unresolved == int(expected == InternalOrderStatus.UNKNOWN_SUBMISSION)
    if expected == InternalOrderStatus.PENDING_SUBMISSION:
        assert entry.order is None and not entry.fills
        assert report.orders_mirrored == report.fills_appended == 0
    await db_session.refresh(outbox)
    assert outbox.state == outbox_state and outbox.started_at == started_at


async def test_startup_preserves_filled_order_against_stale_active_snapshot(
    db_session: AsyncSession,
) -> None:
    journal = TradingJournalRepository(db_session)
    completed = _exchange_order().model_copy(update={"updated_at": _T0 + timedelta(seconds=10)})
    intent = _intent().model_copy(update={"status": InternalOrderStatus.FILLED})
    await journal.record_submission(intent, completed, [_fill("exec-int-1")])
    gateway = _FakeTradingGateway()
    gateway.open_by_symbol["BTCUSDT"] = [
        _exchange_order(
            status=InternalOrderStatus.ACKNOWLEDGED,
            filled_qty=Decimal(0),
        )
    ]
    service = ReconciliationService(
        gateway,
        _FakeAccountGateway(),
        journal,
        ("BTCUSDT",),
        utc_now=lambda: _T0,
    )

    report = await service.reconcile_on_startup()

    entry = await journal.get_order_journal("ol-int-1")
    assert report.errors == 0
    assert entry is not None and entry.order is not None
    assert entry.intent.status == InternalOrderStatus.FILLED
    assert entry.order == completed
    assert entry.trade_cycle is not None
    assert entry.trade_cycle.entry_fill_ids == ["exec-int-1"]


async def test_startup_recovers_acknowledged_order_filled_while_process_was_down(
    db_session: AsyncSession,
) -> None:
    journal = TradingJournalRepository(db_session)
    await journal.record_submission(
        _intent().model_copy(update={"status": InternalOrderStatus.ACKNOWLEDGED}),
        _exchange_order(status=InternalOrderStatus.ACKNOWLEDGED, filled_qty=Decimal(0)),
    )
    gateway = _FakeTradingGateway()
    gateway.history_by_symbol["BTCUSDT"] = [_exchange_order()]
    gateway.executions_by_symbol["BTCUSDT"] = [_fill("exec-int-1")]
    service = ReconciliationService(
        gateway,
        _FakeAccountGateway(),
        journal,
        ("BTCUSDT",),
        utc_now=lambda: _T0,
    )

    report = await service.reconcile_on_startup()
    replay = await service.reconcile_on_startup()

    entry = await journal.get_order_journal("ol-int-1")
    assert report.errors == 0 and replay.errors == 0
    assert entry is not None and entry.order is not None
    assert entry.intent.status == InternalOrderStatus.FILLED
    assert entry.order.status == InternalOrderStatus.FILLED
    assert entry.trade_cycle is not None
    assert entry.trade_cycle.entry_fill_ids == ["exec-int-1"]
    assert entry.trade_cycle.fees_total == Decimal("0.06")
    assert replay.fills_appended == 0
    assert replay.cycles_opened == 0
    assert await journal.count_open_trade_cycles() == 1


async def test_startup_does_not_apply_cancel_older_than_recorded_partial_fill(
    db_session: AsyncSession,
) -> None:
    journal = TradingJournalRepository(db_session)
    first = _fill("exec-first").model_copy(
        update={"qty": Decimal("0.0004"), "fee": Decimal("0.024")}
    )
    order = _exchange_order(
        status=InternalOrderStatus.PARTIALLY_FILLED, filled_qty=first.qty
    ).model_copy(update={"updated_at": _T0 + timedelta(seconds=10)})
    await journal.record_submission(
        _intent().model_copy(update={"status": InternalOrderStatus.PARTIALLY_FILLED}),
        order,
        [first],
    )
    gateway = _FakeTradingGateway()
    gateway.history_by_symbol["BTCUSDT"] = [
        _exchange_order(status=InternalOrderStatus.CANCELED, filled_qty=first.qty)
    ]
    service = ReconciliationService(
        gateway,
        _FakeAccountGateway(),
        journal,
        ("BTCUSDT",),
        utc_now=lambda: _T0,
    )

    report = await service.reconcile_on_startup()

    entry = await journal.get_order_journal("ol-int-1")
    assert report.errors == 0
    assert entry is not None and entry.order is not None
    assert entry.intent.status == InternalOrderStatus.PARTIALLY_FILLED
    assert entry.order.status == InternalOrderStatus.PARTIALLY_FILLED
    assert entry.order.filled_qty == first.qty
    assert entry.order.updated_at == order.updated_at


async def test_lifecycle_ignores_late_ack_timestamp_before_valid_cancel(
    db_session: AsyncSession,
) -> None:
    journal = TradingJournalRepository(db_session)
    fill = _fill("exec-partial").model_copy(
        update={
            "qty": Decimal("0.0004"),
            "fee": Decimal("0.024"),
        }
    )
    partial = _exchange_order(
        status=InternalOrderStatus.PARTIALLY_FILLED,
        filled_qty=fill.qty,
    ).model_copy(update={"updated_at": _T0 + timedelta(seconds=10)})
    await journal.record_submission(
        _intent().model_copy(update={"status": InternalOrderStatus.PARTIALLY_FILLED}),
        partial,
        [fill],
    )
    lifecycle = OrderLifecycleService(journal, utc_now=lambda: _T0)
    late_ack = _exchange_order(
        status=InternalOrderStatus.ACKNOWLEDGED,
        filled_qty=Decimal(0),
    ).model_copy(update={"updated_at": _T0 + timedelta(seconds=30)})
    canceled = partial.model_copy(
        update={
            "status": InternalOrderStatus.CANCELED,
            "updated_at": _T0 + timedelta(seconds=20),
        }
    )

    await lifecycle.apply_observation("ol-int-1", late_ack)
    await lifecycle.apply_observation("ol-int-1", canceled)

    entry = await journal.get_order_journal("ol-int-1")
    assert entry is not None and entry.order is not None
    assert entry.intent.status == InternalOrderStatus.CANCELED
    assert entry.order.status == InternalOrderStatus.CANCELED
    assert entry.order.updated_at == canceled.updated_at
    assert entry.order.filled_qty == fill.qty


async def test_partial_execution_without_order_snapshot_preserves_unknown_submission(
    db_session: AsyncSession,
) -> None:
    journal = TradingJournalRepository(db_session)
    await journal.save_intent(_intent())
    gateway = _FakeTradingGateway()
    gateway.executions_by_symbol["BTCUSDT"] = [
        _fill("exec-partial").model_copy(
            update={
                "qty": Decimal("0.0004"),
                "fee": Decimal("0.024"),
            }
        )
    ]
    service = ReconciliationService(
        gateway,
        _FakeAccountGateway(),
        journal,
        ("BTCUSDT",),
        utc_now=lambda: _T0,
    )

    report = await service.reconcile_unknown_submissions()
    restart = await service.reconcile_on_startup()

    entry = await journal.get_order_journal("ol-int-1")
    assert report.errors == 0 and restart.errors == 0
    assert report.unknown_resolved == 0 and restart.unknown_resolved == 0
    assert entry is not None and entry.order is not None
    assert entry.intent.status == InternalOrderStatus.UNKNOWN_SUBMISSION
    assert entry.order.status == InternalOrderStatus.UNKNOWN_SUBMISSION
    assert entry.order.filled_qty == Decimal("0.0004")
    assert entry.trade_cycle is not None
    assert entry.trade_cycle.entry_fill_ids == ["exec-partial"]
    assert entry.trade_cycle.fees_total == Decimal("0.024")
    assert await journal.has_unknown_submission_intents() is True
    assert await journal.count_open_trade_cycles() == 1


async def test_startup_repairs_cycle_missing_after_prior_process_crash(
    db_session: AsyncSession,
) -> None:
    journal = TradingJournalRepository(db_session)
    await journal.record_submission(
        _intent().model_copy(update={"status": InternalOrderStatus.FILLED}),
        _exchange_order(),
        [_fill("exec-int-1")],
    )
    # Старый процесс успел сохранить терминальное исполнение, но не cycle;
    # исполнение уже выпало из доступного REST-окна после перезапуска.
    service = ReconciliationService(
        _FakeTradingGateway(),
        _FakeAccountGateway(),
        journal,
        ("BTCUSDT",),
        utc_now=lambda: _T0,
    )

    report = await service.reconcile_on_startup()
    replay = await service.reconcile_on_startup()

    entry = await journal.get_order_journal("ol-int-1")
    assert report.errors == 0 and replay.errors == 0
    assert report.cycles_opened == 1 and replay.cycles_opened == 0
    assert entry is not None and entry.intent.status == InternalOrderStatus.FILLED
    assert entry.trade_cycle is not None
    assert entry.trade_cycle.entry_fill_ids == ["exec-int-1"]
    assert entry.trade_cycle.fees_total == Decimal("0.06")
    assert await journal.count_open_trade_cycles() == 1


async def test_startup_adds_late_execution_to_existing_cycle_without_duplicate_fees(
    db_session: AsyncSession,
) -> None:
    journal = TradingJournalRepository(db_session)
    first = _fill("exec-first").model_copy(
        update={
            "qty": Decimal("0.0004"),
            "fee": Decimal("0.024"),
        }
    )
    second = _fill("exec-second").model_copy(
        update={
            "qty": Decimal("0.0006"),
            "fee": Decimal("0.036"),
            "exchange_time": _T0 + timedelta(seconds=1),
            "observed_at": _T0 + timedelta(seconds=1),
        }
    )
    await journal.record_submission(
        _intent().model_copy(update={"status": InternalOrderStatus.PARTIALLY_FILLED}),
        _exchange_order(status=InternalOrderStatus.PARTIALLY_FILLED, filled_qty=first.qty),
        [first],
    )
    await journal.save_trade_cycle(
        TradeCycle(
            trade_cycle_id="tc-ol-int-1",
            symbol="BTCUSDT",
            side=OrderSide.BUY,
            entry_fill_ids=[first.exec_id],
            fees_total=first.fee,
            opened_at=_T0,
        )
    )
    gateway = _FakeTradingGateway()
    gateway.history_by_symbol["BTCUSDT"] = [_exchange_order()]
    gateway.executions_by_symbol["BTCUSDT"] = [second]
    service = ReconciliationService(
        gateway,
        _FakeAccountGateway(),
        journal,
        ("BTCUSDT",),
        utc_now=lambda: _T0,
    )

    await service.reconcile_on_startup()
    replay = await service.reconcile_on_startup()

    entry = await journal.get_order_journal("ol-int-1")
    assert replay.errors == 0 and replay.fills_appended == 0
    assert entry is not None and entry.trade_cycle is not None
    assert entry.intent.status == InternalOrderStatus.FILLED
    assert entry.trade_cycle.entry_fill_ids == [first.exec_id, second.exec_id]
    assert entry.trade_cycle.fees_total == Decimal("0.06")
    assert len(entry.fills) == 2
    assert await journal.count_open_trade_cycles() == 1


async def test_projection_database_failure_rolls_back_order_fills_cycle_and_intent(
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    journal = TradingJournalRepository(db_session)
    initial = _exchange_order(status=InternalOrderStatus.ACKNOWLEDGED, filled_qty=Decimal(0))
    await journal.record_submission(
        _intent().model_copy(update={"status": InternalOrderStatus.ACKNOWLEDGED}),
        initial,
    )
    lifecycle = OrderLifecycleService(journal, utc_now=lambda: _T0)
    save_cycle = journal.save_trade_cycle

    async def invalid_cycle(cycle: TradeCycle, *, commit: bool = True) -> None:
        # Реальный PostgreSQL constraint failure после order/fills statements.
        await save_cycle(cycle.model_copy(update={"trade_cycle_id": "x" * 65}), commit=commit)

    with monkeypatch.context() as patch:
        patch.setattr(journal, "save_trade_cycle", invalid_cycle)
        with pytest.raises(RepositoryError):
            await lifecycle.apply_observation("ol-int-1", _exchange_order(), [_fill("exec-int-1")])

    unchanged = await journal.get_order_journal("ol-int-1")
    assert unchanged is not None
    assert unchanged.intent.status == InternalOrderStatus.ACKNOWLEDGED
    assert unchanged.order == initial
    assert unchanged.fills == []
    assert unchanged.trade_cycle is None

    repaired = await lifecycle.apply_observation(
        "ol-int-1",
        _exchange_order(),
        [_fill("exec-int-1")],
    )
    replay = await lifecycle.apply_observation(
        "ol-int-1",
        _exchange_order(),
        [_fill("exec-int-1")],
    )
    assert repaired.fills_appended == 1 and repaired.cycle_opened
    assert replay.fills_appended == 0 and not replay.cycle_opened
    assert await journal.count_open_trade_cycles() == 1


async def test_concurrent_execution_projections_keep_both_fills_and_cycle_fees(
    db_session: AsyncSession,
    session_factory,
) -> None:
    journal = TradingJournalRepository(db_session)
    await journal.record_submission(
        _intent().model_copy(update={"status": InternalOrderStatus.ACKNOWLEDGED}),
        _exchange_order(status=InternalOrderStatus.ACKNOWLEDGED, filled_qty=Decimal(0)),
    )
    first = _fill("exec-first").model_copy(
        update={
            "qty": Decimal("0.0004"),
            "fee": Decimal("0.024"),
        }
    )
    second = _fill("exec-second").model_copy(
        update={
            "qty": Decimal("0.0006"),
            "fee": Decimal("0.036"),
        }
    )

    async def project(fill: Fill) -> None:
        async with session_factory() as session:
            lifecycle = OrderLifecycleService(
                TradingJournalRepository(session), utc_now=lambda: _T0
            )
            await lifecycle.apply_observation("ol-int-1", fills=[fill])

    await asyncio.gather(project(first), project(second))

    entry = await journal.get_order_journal("ol-int-1")
    assert entry is not None and entry.order is not None and entry.trade_cycle is not None
    assert entry.intent.status == InternalOrderStatus.FILLED
    assert entry.order.status == InternalOrderStatus.FILLED
    assert entry.order.filled_qty == Decimal("0.001")
    assert {fill.exec_id for fill in entry.fills} == {first.exec_id, second.exec_id}
    assert set(entry.trade_cycle.entry_fill_ids) == {first.exec_id, second.exec_id}
    assert entry.trade_cycle.fees_total == Decimal("0.06")


async def test_amended_quantity_does_not_become_filled_at_original_size(
    db_session: AsyncSession,
) -> None:
    journal = TradingJournalRepository(db_session)
    await journal.record_submission(
        _intent().model_copy(update={"status": InternalOrderStatus.ACKNOWLEDGED}),
        _exchange_order(status=InternalOrderStatus.ACKNOWLEDGED, filled_qty=Decimal(0)),
    )
    amended = _exchange_order(
        status=InternalOrderStatus.ACKNOWLEDGED,
        filled_qty=Decimal(0),
    ).model_copy(
        update={
            "qty": Decimal("0.002"),
            "price": Decimal("59000"),
            "updated_at": _T0 + timedelta(seconds=1),
        }
    )
    await journal.save_exchange_order(amended)
    lifecycle = OrderLifecycleService(journal, utc_now=lambda: _T0)

    await lifecycle.apply_observation("ol-int-1", fills=[_fill("first-part")])

    entry = await journal.get_order_journal("ol-int-1")
    assert entry is not None and entry.order is not None
    assert entry.intent.status == InternalOrderStatus.PARTIALLY_FILLED
    assert entry.order.status == InternalOrderStatus.PARTIALLY_FILLED
    assert entry.order.filled_qty == Decimal("0.001")
    assert entry.order.qty == Decimal("0.002")
    assert entry.order.price == Decimal("59000")


async def test_noop_intent_projection_commits_and_releases_order_lock(
    db_session: AsyncSession,
    session_factory,
) -> None:
    journal = TradingJournalRepository(db_session)
    await journal.record_submission(
        _intent().model_copy(update={"status": InternalOrderStatus.FILLED}),
        _exchange_order(),
        [_fill("exec-int-1")],
    )
    lifecycle = OrderLifecycleService(journal, utc_now=lambda: _T0)
    await lifecycle.apply_observation("ol-int-1", _exchange_order())

    async def replay_in_another_session() -> None:
        async with session_factory() as session:
            replay = OrderLifecycleService(TradingJournalRepository(session), utc_now=lambda: _T0)
            await replay.apply_observation("ol-int-1", _exchange_order())

    await asyncio.wait_for(replay_in_another_session(), timeout=5)
