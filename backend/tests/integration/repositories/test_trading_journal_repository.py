"""Integration tests for the trading journal repository on real PostgreSQL.

Схема создаётся conftest-фикстурой db_engine через Base.metadata.create_all;
уникальные ключи, дедупликация execId и JSONB-связка fills → trade_cycle
проверяются на настоящем Postgres — SQLite тут был бы ложным зелёным.
"""

import asyncio
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from sqlalchemy import event, select
from src.db.models import RiskEventRecord, TradingAuditRecord
from src.domain.trading.enums import (
    InternalOrderStatus,
    OrderFilter,
    OrderSide,
    OrderType,
    TradeCycleStatus,
)
from src.domain.trading.models import (
    ExchangeOrder,
    Fill,
    OrderIntent,
    SpotOrderRequest,
    TradeCycle,
)
from src.exceptions import DuplicateOrderIntentError
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from src.services.ports.trading import TradingJournalRepository as TradingJournalPort
from src.services.trading.lifecycle import OrderLifecycleService

_T0 = datetime(2026, 11, 1, tzinfo=UTC)


def _intent(order_link_id: str = "link-1") -> OrderIntent:
    return OrderIntent(
        intent_id=f"intent-{order_link_id}",
        order_link_id=order_link_id,
        request=SpotOrderRequest(
            symbol="BTCUSDT",
            side=OrderSide.BUY,
            order_type=OrderType.LIMIT,
            qty=Decimal("0.001"),
            price=Decimal("50000"),
        ),
        status=InternalOrderStatus.PENDING_SUBMISSION,
        correlation_id="corr-1",
        created_at=_T0,
    )


def _order(order_link_id: str = "link-1", order_id: str = "oid-1") -> ExchangeOrder:
    return ExchangeOrder(
        order_id=order_id,
        order_link_id=order_link_id,
        symbol="BTCUSDT",
        side=OrderSide.BUY,
        order_type=OrderType.LIMIT,
        qty=Decimal("0.001"),
        price=Decimal("50000"),
        status=InternalOrderStatus.ACKNOWLEDGED,
        created_at=_T0,
        updated_at=_T0,
    )


def _fill(
    exec_id: str,
    order_link_id: str = "link-1",
    order_id: str = "oid-1",
    offset_ms: int = 0,
) -> Fill:
    return Fill(
        exec_id=exec_id,
        order_id=order_id,
        order_link_id=order_link_id,
        symbol="BTCUSDT",
        side=OrderSide.BUY,
        price=Decimal("50000"),
        qty=Decimal("0.001"),
        fee=Decimal("0.05"),
        fee_asset="USDT",
        is_maker=True,
        exchange_time=_T0 + timedelta(milliseconds=offset_ms),
        observed_at=_T0 + timedelta(milliseconds=offset_ms + 5),
    )


async def test_repository_implements_trading_journal_port(db_session) -> None:
    """Структурная проверка: реализация удовлетворяет порту из services/ports."""
    assert isinstance(TradingJournalRepository(db_session), TradingJournalPort)


async def test_market_slippage_survives_durable_intent_readback(db_session) -> None:
    repository = TradingJournalRepository(db_session)
    intent = _intent().model_copy(
        update={
            "environment": "demo",
            "request": SpotOrderRequest(
                symbol="ETHUSDT",
                side="Buy",
                order_type="Market",
                qty="0.003",
                slippage_tolerance="0.5",
            ),
        }
    )
    await repository.save_intent(intent)
    db_session.expire_all()
    saved = await repository.get_order_journal(intent.order_link_id)
    assert saved is not None
    assert saved.intent.request.slippage_tolerance == Decimal("0.5")


async def test_native_limits_and_filter_survive_sparse_exchange_updates(db_session) -> None:
    repository = TradingJournalRepository(db_session)
    await repository.save_intent(_intent())
    order = _order().model_copy(
        update={
            "tp_limit_price": Decimal("61000"),
            "sl_limit_price": Decimal("49000"),
            "order_filter": OrderFilter.TP_SL,
        }
    )
    lifecycle = OrderLifecycleService(repository)
    await lifecycle.apply_observation(order.order_link_id, order)
    await lifecycle.apply_observation(
        order.order_link_id,
        _order().model_copy(
            update={
                "updated_at": _T0 + timedelta(seconds=1),
            }
        ),
    )
    db_session.expire_all()
    saved = await repository.get_order_journal(order.order_link_id)
    assert saved is not None and saved.order is not None
    assert saved.order.tp_limit_price == Decimal("61000")
    assert saved.order.sl_limit_price == Decimal("49000")
    assert saved.order.order_filter == "tpslOrder"


@pytest.mark.parametrize(
    "status, side, expected",
    [
        (InternalOrderStatus.PENDING_SUBMISSION, OrderSide.BUY, 1),
        (InternalOrderStatus.UNKNOWN_SUBMISSION, OrderSide.BUY, 1),
        (InternalOrderStatus.ACKNOWLEDGED, OrderSide.BUY, 1),
        (InternalOrderStatus.PARTIALLY_FILLED, OrderSide.BUY, 1),
        (InternalOrderStatus.FILLED, OrderSide.BUY, 0),
        (InternalOrderStatus.CANCELED, OrderSide.BUY, 0),
        (InternalOrderStatus.REJECTED, OrderSide.BUY, 0),
        (InternalOrderStatus.ACKNOWLEDGED, OrderSide.SELL, 0),
    ],
)
async def test_entry_slot_counter_reserves_active_buys_without_fills(
    db_session,
    status: InternalOrderStatus,
    side: OrderSide,
    expected: int,
) -> None:
    repository = TradingJournalRepository(db_session)
    intent = _intent()
    await repository.save_intent(
        intent.model_copy(
            update={
                "status": status,
                "request": intent.request.model_copy(update={"side": side}),
            }
        )
    )

    assert await repository.count_open_trade_cycles() == expected


async def test_entry_slot_counter_deduplicates_open_cycle_but_keeps_active_remainder(
    db_session,
) -> None:
    repository = TradingJournalRepository(db_session)
    await repository.record_submission(
        _intent().model_copy(update={"status": InternalOrderStatus.PARTIALLY_FILLED}),
        _order(),
        [_fill("exec-1")],
    )
    cycle = TradeCycle(
        trade_cycle_id="entry-cycle",
        symbol="BTCUSDT",
        side=OrderSide.BUY,
        entry_fill_ids=["exec-1"],
        opened_at=_T0,
    )
    await repository.save_trade_cycle(cycle)
    assert await repository.count_open_trade_cycles() == 1

    await repository.save_trade_cycle(
        cycle.model_copy(
            update={
                "status": TradeCycleStatus.CLOSED,
                "closed_at": _T0 + timedelta(seconds=1),
            }
        )
    )
    # Закрытая сделка не резервирует позицию, но остаток BUY ещё может исполниться.
    assert await repository.count_open_trade_cycles() == 1

    await repository.update_intent_status("link-1", InternalOrderStatus.CANCELED)
    assert await repository.count_open_trade_cycles() == 0


@pytest.mark.parametrize("status", [InternalOrderStatus.FILLED, InternalOrderStatus.CANCELED])
async def test_terminal_entry_keeps_its_existing_open_cycle_slot(db_session, status) -> None:
    repository = TradingJournalRepository(db_session)
    await repository.record_submission(
        _intent().model_copy(update={"status": status}),
        _order(),
        [_fill("exec-1")],
    )
    await repository.save_trade_cycle(
        TradeCycle(
            trade_cycle_id="entry-cycle",
            symbol="BTCUSDT",
            side=OrderSide.BUY,
            entry_fill_ids=["exec-1"],
            opened_at=_T0,
        )
    )

    assert await repository.count_open_trade_cycles() == 1


async def test_entry_slot_counter_uses_one_postgres_statement(db_session, db_engine) -> None:
    statements: list[str] = []

    def record_statement(*args: object) -> None:
        statements.append(str(args[2]))

    event.listen(db_engine.sync_engine, "before_cursor_execute", record_statement)
    try:
        assert await TradingJournalRepository(db_session).count_open_trade_cycles() == 0
    finally:
        event.remove(db_engine.sync_engine, "before_cursor_execute", record_statement)

    assert len(statements) == 1


async def test_entry_advisory_lock_is_released_by_commit_and_rollback(
    db_session,
    session_factory,
) -> None:
    async with session_factory() as first_session, session_factory() as second_session:
        first = TradingJournalRepository(first_session)
        second = TradingJournalRepository(second_session)
        await first.acquire_entry_lock()
        waiting = asyncio.create_task(second.acquire_entry_lock())
        try:
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(asyncio.shield(waiting), timeout=0.05)
            await first.save_intent(_intent())
            await asyncio.wait_for(waiting, timeout=5)
            assert await second.count_open_trade_cycles() == 1
            await second.save_intent(_intent("rolled-back"), commit=False)
            await second.release_entry_lock()
            await asyncio.wait_for(first.acquire_entry_lock(), timeout=5)
            await first.release_entry_lock()
        finally:
            if not waiting.done():
                waiting.cancel()
                await asyncio.gather(waiting, return_exceptions=True)

    repository = TradingJournalRepository(db_session)
    assert await repository.get_order_journal("rolled-back") is None
    assert await repository.get_order_journal("link-1") is not None


async def test_duplicate_order_link_id_is_rejected(db_session) -> None:
    repository = TradingJournalRepository(db_session)

    await repository.save_intent(_intent())
    with pytest.raises(DuplicateOrderIntentError):
        await repository.save_intent(_intent())

    # Второго намерения не возникло: журнал по-прежнему единственный.
    journal = await repository.get_order_journal("link-1")
    assert journal is not None
    assert journal.intent.intent_id == "intent-link-1"


async def test_duplicate_exec_id_is_deduplicated(db_session) -> None:
    repository = TradingJournalRepository(db_session)
    await repository.save_intent(_intent())
    fill = _fill("exec-1")

    inserted_first = await repository.append_fills([fill])
    inserted_second = await repository.append_fills([fill])

    assert inserted_first == 1
    assert inserted_second == 0
    journal = await repository.get_order_journal("link-1")
    assert journal is not None
    assert [f.exec_id for f in journal.fills] == ["exec-1"]


async def test_record_submission_saves_chain_transactionally(db_session) -> None:
    repository = TradingJournalRepository(db_session)
    intent = _intent()
    order = _order()
    fills = [_fill("exec-1", offset_ms=0), _fill("exec-2", offset_ms=100)]

    await repository.record_submission(intent, order, fills)

    journal = await repository.get_order_journal("link-1")
    assert journal is not None
    # Намерение: расплющенный request собирается обратно без потерь.
    assert journal.intent == intent
    assert journal.order == order
    assert journal.fills == fills


async def test_environment_roundtrip_survives_legacy_order_cycle_and_fill_replays(
    db_session,
) -> None:
    repository = TradingJournalRepository(db_session)
    intent = _intent().model_copy(update={"environment": "paper"})
    order = _order().model_copy(update={"environment": "paper"})
    fill = _fill("exec-1").model_copy(update={"environment": "paper"})
    cycle = TradeCycle(
        trade_cycle_id="cycle-1",
        environment="paper",
        symbol="BTCUSDT",
        side=OrderSide.BUY,
        entry_fill_ids=[fill.exec_id],
        fees_total=fill.fee,
        opened_at=_T0,
    )
    await repository.record_submission(intent, order, [fill])
    await repository.save_trade_cycle(cycle)

    await repository.save_exchange_order(order.model_copy(update={"environment": None}))
    await repository.save_trade_cycle(cycle.model_copy(update={"environment": None}))
    await repository.append_fills([fill.model_copy(update={"environment": None})])

    entry = await repository.get_order_journal("link-1")
    assert entry is not None
    assert entry.intent == intent
    assert entry.order == order
    assert entry.fills == [fill]
    assert entry.trade_cycle == cycle


async def test_order_journal_reads_full_chain_with_trade_cycle(db_session) -> None:
    repository = TradingJournalRepository(db_session)
    await repository.record_submission(
        _intent(), _order(), [_fill("exec-1"), _fill("exec-2", offset_ms=100)]
    )
    cycle = TradeCycle(
        trade_cycle_id="cycle-1",
        symbol="BTCUSDT",
        side=OrderSide.BUY,
        entry_fill_ids=["exec-1", "exec-2"],
        exit_fill_ids=[],
        fees_total=Decimal("0.1"),
        status=TradeCycleStatus.OPEN,
        opened_at=_T0,
    )
    await repository.save_trade_cycle(cycle)

    journal = await repository.get_order_journal("link-1")

    assert journal is not None
    assert journal.trade_cycle == cycle
    # Сделка читается и напрямую.
    assert await repository.get_trade_cycle("cycle-1") == cycle


async def test_record_submission_rolls_back_whole_chain_on_duplicate(db_session) -> None:
    repository = TradingJournalRepository(db_session)
    await repository.save_intent(_intent())

    # Повтор намерения отклоняется и откатывает order/fills той же транзакции.
    with pytest.raises(DuplicateOrderIntentError):
        await repository.record_submission(_intent(), _order(), [_fill("exec-1")])

    journal = await repository.get_order_journal("link-1")
    assert journal is not None
    assert journal.order is None
    assert journal.fills == []


@pytest.mark.parametrize("exchange_versioned", [False, True])
@pytest.mark.parametrize(
    (
        "current_status",
        "observed_status",
        "current_qty",
        "observed_qty",
        "observed_seconds",
        "expected_status",
    ),
    [
        ("FILLED", "ACKNOWLEDGED", "0.001", "0", 20, "FILLED"),
        ("FILLED", "CANCELED", "0.001", "0.0004", 20, "FILLED"),
        ("PARTIALLY_FILLED", "ACKNOWLEDGED", "0.0006", "0", 20, "PARTIALLY_FILLED"),
        ("PARTIALLY_FILLED", "CANCELED", "0.0006", "0.0004", 0, "PARTIALLY_FILLED"),
        ("PARTIALLY_FILLED", "CANCELED", "0.0006", "0.0004", 20, "CANCELED"),
        ("CANCELED", "PARTIALLY_FILLED", "0.0004", "0.0006", 20, "CANCELED"),
        ("CANCELED", "FILLED", "0.0004", "0.001", 0, "FILLED"),
        ("REJECTED", "FILLED", "0", "0.001", 20, "FILLED"),
        ("UNPROTECTED", "FILLED", "0.0004", "0.001", 20, "UNPROTECTED"),
    ],
)
async def test_order_upsert_preserves_progress_under_reordered_snapshots(
    db_session,
    current_status: str,
    observed_status: str,
    current_qty: str,
    observed_qty: str,
    observed_seconds: int,
    expected_status: str,
    exchange_versioned: bool,
) -> None:
    repository = TradingJournalRepository(db_session)
    await repository.save_intent(_intent())
    current = _order().model_copy(
        update={
            "status": InternalOrderStatus(current_status),
            "filled_qty": Decimal(current_qty),
            "avg_fill_price": Decimal("50000") if Decimal(current_qty) else None,
            "updated_at": _T0 + timedelta(seconds=10),
            "exchange_updated_at": (_T0 + timedelta(seconds=10) if exchange_versioned else None),
        }
    )
    observed = _order().model_copy(
        update={
            "order_id": None,
            "status": InternalOrderStatus(observed_status),
            "filled_qty": Decimal(observed_qty),
            "avg_fill_price": Decimal("51000") if Decimal(observed_qty) else None,
            "updated_at": _T0 + timedelta(seconds=observed_seconds),
            "exchange_updated_at": (
                _T0 + timedelta(seconds=observed_seconds) if exchange_versioned else None
            ),
        }
    )

    await repository.save_exchange_order(current)
    await repository.save_exchange_order(current)
    await repository.save_exchange_order(observed)

    entry = await repository.get_order_journal("link-1")
    assert entry is not None and entry.order is not None
    assert entry.order.status == InternalOrderStatus(expected_status)
    assert entry.order.filled_qty == max(Decimal(current_qty), Decimal(observed_qty))
    expected_average = (
        observed.avg_fill_price
        if Decimal(observed_qty) > Decimal(current_qty)
        else current.avg_fill_price
    )
    assert entry.order.avg_fill_price == expected_average
    assert entry.order.order_id == current.order_id
    accepted = entry.order.status != current.status or Decimal(observed_qty) > Decimal(current_qty)
    assert entry.order.updated_at == (
        max(current.updated_at, observed.updated_at) if accepted else current.updated_at
    )


async def test_unknown_order_accepts_earlier_exchange_acknowledgement(db_session) -> None:
    repository = TradingJournalRepository(db_session)
    await repository.save_intent(_intent())
    await repository.save_exchange_order(
        _order().model_copy(
            update={
                "status": InternalOrderStatus.UNKNOWN_SUBMISSION,
                "order_id": None,
                "updated_at": _T0 + timedelta(seconds=10),
            }
        )
    )

    await repository.save_exchange_order(_order())

    entry = await repository.get_order_journal("link-1")
    assert entry is not None and entry.order is not None
    assert entry.order.status == InternalOrderStatus.ACKNOWLEDGED
    assert entry.order.order_id == "oid-1"
    assert entry.order.updated_at == _T0 + timedelta(seconds=10)


@pytest.mark.parametrize(
    "observed_seconds, expected_qty, expected_price",
    [
        (20, "0.002", "49000"),
        (0, "0.001", "50000"),
    ],
)
async def test_order_amendment_updates_terms_only_for_a_current_snapshot(
    db_session,
    observed_seconds: int,
    expected_qty: str,
    expected_price: str,
) -> None:
    repository = TradingJournalRepository(db_session)
    await repository.save_intent(_intent())
    await repository.save_exchange_order(
        _order().model_copy(
            update={
                "updated_at": _T0 + timedelta(seconds=10),
            }
        )
    )
    await repository.save_exchange_order(
        _order().model_copy(
            update={
                "qty": Decimal("0.002"),
                "price": Decimal("49000"),
                "updated_at": _T0 + timedelta(seconds=observed_seconds),
            }
        )
    )

    entry = await repository.get_order_journal("link-1")
    assert entry is not None and entry.order is not None
    assert entry.order.qty == Decimal(expected_qty)
    assert entry.order.price == Decimal(expected_price)


async def test_ignored_late_ack_does_not_mask_a_valid_cancellation(db_session) -> None:
    repository = TradingJournalRepository(db_session)
    await repository.save_intent(_intent())
    partial = _order().model_copy(
        update={
            "status": InternalOrderStatus.PARTIALLY_FILLED,
            "filled_qty": Decimal("0.0004"),
            "avg_fill_price": Decimal("50000"),
            "updated_at": _T0 + timedelta(seconds=10),
        }
    )
    await repository.save_exchange_order(partial)
    await repository.save_exchange_order(
        _order().model_copy(
            update={
                "updated_at": _T0 + timedelta(seconds=30),
            }
        )
    )

    canceled = partial.model_copy(
        update={
            "status": InternalOrderStatus.CANCELED,
            "updated_at": _T0 + timedelta(seconds=20),
        }
    )
    await repository.save_exchange_order(canceled)

    entry = await repository.get_order_journal("link-1")
    assert entry is not None and entry.order == canceled


@pytest.mark.parametrize("through_lifecycle", [False, True])
@pytest.mark.parametrize(
    ("current_status", "observed_status", "filled_qty"),
    [
        (InternalOrderStatus.ACKNOWLEDGED, InternalOrderStatus.ACKNOWLEDGED, Decimal(0)),
        (InternalOrderStatus.ACKNOWLEDGED, InternalOrderStatus.CANCELED, Decimal(0)),
        (InternalOrderStatus.FILLED, InternalOrderStatus.FILLED, Decimal("0.001")),
    ],
)
async def test_first_exchange_version_recovers_metadata_behind_local_ack_clock(
    db_session,
    through_lifecycle: bool,
    current_status: InternalOrderStatus,
    observed_status: InternalOrderStatus,
    filled_qty: Decimal,
) -> None:
    repository = TradingJournalRepository(db_session)
    await repository.save_intent(_intent().model_copy(update={"status": current_status}))
    local = _order().model_copy(
        update={
            "status": current_status,
            "filled_qty": filled_qty,
            "updated_at": _T0 + timedelta(seconds=60),
        }
    )
    await repository.save_exchange_order(local)
    observed = local.model_copy(
        update={
            "status": observed_status,
            "updated_at": _T0 + timedelta(seconds=1),
            "exchange_updated_at": _T0 + timedelta(seconds=1),
            "exchange_status": "Actual exchange state",
            "order_filter": OrderFilter.ORDER,
            "tp_limit_price": Decimal("62000"),
            "leaves_qty": Decimal(0),
        }
    )
    if through_lifecycle:
        await OrderLifecycleService(repository).apply_observation("link-1", observed)
    else:
        await repository.save_exchange_order(observed)
    db_session.expire_all()
    saved = await repository.get_order_journal("link-1")

    assert saved is not None and saved.order is not None
    assert saved.order.status == observed_status
    assert saved.order.filled_qty == filled_qty
    assert saved.order.updated_at == local.updated_at
    assert saved.order.exchange_updated_at == observed.exchange_updated_at
    assert saved.order.exchange_status == observed.exchange_status
    assert saved.order.order_filter == OrderFilter.ORDER
    assert saved.order.tp_limit_price == observed.tp_limit_price
    assert saved.order.leaves_qty == Decimal(0)


@pytest.mark.parametrize(
    ("exchange_seconds", "expected_qty"),
    [(20, Decimal("0.002")), (0, Decimal("0.001")), (None, Decimal("0.001"))],
)
async def test_exchange_version_guards_sql_amendments_and_local_replays(
    db_session,
    exchange_seconds: int | None,
    expected_qty: Decimal,
) -> None:
    repository = TradingJournalRepository(db_session)
    await repository.save_intent(_intent())
    current = _order().model_copy(
        update={
            "updated_at": _T0 + timedelta(seconds=60),
            "exchange_updated_at": _T0 + timedelta(seconds=10),
            "tp_limit_price": Decimal("62000"),
        }
    )
    await repository.save_exchange_order(current)
    observed = _order().model_copy(
        update={
            "qty": Decimal("0.002"),
            "updated_at": _T0 + timedelta(seconds=20 if exchange_seconds == 20 else 120),
            "exchange_updated_at": (
                _T0 + timedelta(seconds=exchange_seconds) if exchange_seconds is not None else None
            ),
            "tp_limit_price": Decimal("63000"),
        }
    )
    await repository.save_exchange_order(observed)
    db_session.expire_all()
    saved = await repository.get_order_journal("link-1")

    assert saved is not None and saved.order is not None
    accepted = exchange_seconds == 20
    assert saved.order.qty == expected_qty
    assert saved.order.tp_limit_price == (
        observed.tp_limit_price if accepted else current.tp_limit_price
    )
    assert saved.order.exchange_updated_at == (
        observed.exchange_updated_at if accepted else current.exchange_updated_at
    )


async def test_rejected_first_exchange_version_cannot_mask_valid_sql_cancellation(
    db_session,
) -> None:
    repository = TradingJournalRepository(db_session)
    await repository.save_intent(_intent())
    partial = _order().model_copy(
        update={
            "status": InternalOrderStatus.PARTIALLY_FILLED,
            "filled_qty": Decimal("0.0005"),
            "updated_at": _T0 + timedelta(seconds=60),
        }
    )
    await repository.save_exchange_order(partial)
    await repository.save_exchange_order(
        _order().model_copy(
            update={
                "qty": Decimal("0.0001"),
                "updated_at": _T0 + timedelta(seconds=30),
                "exchange_updated_at": _T0 + timedelta(seconds=30),
            }
        )
    )
    ignored = await repository.get_order_journal("link-1")
    assert ignored is not None and ignored.order is not None
    assert ignored.order.exchange_updated_at is None
    assert ignored.order.qty == partial.qty
    assert ignored.order.filled_qty == partial.filled_qty

    cancel = partial.model_copy(
        update={
            "status": InternalOrderStatus.CANCELED,
            "updated_at": _T0 + timedelta(seconds=20),
            "exchange_updated_at": _T0 + timedelta(seconds=20),
        }
    )
    await repository.save_exchange_order(cancel)
    db_session.expire_all()
    saved = await repository.get_order_journal("link-1")

    assert saved is not None and saved.order is not None
    assert saved.order.status == InternalOrderStatus.CANCELED
    assert saved.order.exchange_updated_at == cancel.exchange_updated_at
    assert saved.order.filled_qty == partial.filled_qty


async def test_late_ack_does_not_reopen_filled_intent(db_session) -> None:
    repository = TradingJournalRepository(db_session)
    await repository.save_intent(_intent())
    await repository.save_exchange_order(
        _order().model_copy(
            update={
                "status": InternalOrderStatus.FILLED,
                "filled_qty": Decimal("0.001"),
                "avg_fill_price": Decimal("50000"),
            }
        )
    )
    await repository.update_intent_status("link-1", InternalOrderStatus.FILLED)

    await repository.update_intent_status("link-1", InternalOrderStatus.ACKNOWLEDGED)
    await repository.update_intent_status("link-1", InternalOrderStatus.REJECTED)

    entry = await repository.get_order_journal("link-1")
    assert entry is not None
    assert entry.intent.status == InternalOrderStatus.FILLED


async def test_terminal_intent_requires_confirmed_full_order_to_become_filled(db_session) -> None:
    repository = TradingJournalRepository(db_session)
    await repository.save_intent(
        _intent().model_copy(
            update={
                "status": InternalOrderStatus.CANCELED,
            }
        )
    )
    await repository.save_exchange_order(
        _order().model_copy(
            update={
                "status": InternalOrderStatus.CANCELED,
            }
        )
    )

    await repository.update_intent_status("link-1", InternalOrderStatus.FILLED)
    unchanged = await repository.get_order_journal("link-1")
    assert unchanged is not None
    assert unchanged.intent.status == InternalOrderStatus.CANCELED

    await repository.save_exchange_order(
        _order().model_copy(
            update={
                "status": InternalOrderStatus.FILLED,
                "filled_qty": Decimal("0.001"),
                "avg_fill_price": Decimal("50000"),
            }
        )
    )
    await repository.update_intent_status("link-1", InternalOrderStatus.FILLED)

    entry = await repository.get_order_journal("link-1")
    assert entry is not None
    assert entry.intent.status == InternalOrderStatus.FILLED


async def test_cycle_remains_linked_when_another_execution_is_appended(db_session) -> None:
    repository = TradingJournalRepository(db_session)
    await repository.record_submission(_intent(), _order(), [_fill("exec-1")])
    cycle = TradeCycle(
        trade_cycle_id="cycle-1",
        symbol="BTCUSDT",
        side=OrderSide.BUY,
        entry_fill_ids=["exec-1"],
        fees_total=Decimal("0.05"),
        opened_at=_T0,
    )
    await repository.save_trade_cycle(cycle)
    await repository.append_fills([_fill("exec-2", offset_ms=100)])

    entry = await repository.get_order_journal("link-1")

    assert entry is not None
    assert entry.trade_cycle == cycle
    assert len(entry.fills) == 2


async def test_stale_cycle_snapshot_cannot_remove_executions_or_reopen_closed_cycle(
    db_session,
) -> None:
    repository = TradingJournalRepository(db_session)
    first = TradeCycle(
        trade_cycle_id="cycle-1",
        symbol="BTCUSDT",
        side=OrderSide.BUY,
        entry_fill_ids=["exec-1"],
        fees_total=Decimal("0.05"),
        opened_at=_T0,
    )
    expanded = first.model_copy(
        update={
            "entry_fill_ids": ["exec-1", "exec-2"],
            "fees_total": Decimal("0.1"),
        }
    )
    await repository.save_trade_cycle(first)
    await repository.save_trade_cycle(expanded)
    await repository.save_trade_cycle(first)
    assert await repository.get_trade_cycle("cycle-1") == expanded

    closed = expanded.model_copy(
        update={
            "status": TradeCycleStatus.CLOSED,
            "exit_fill_ids": ["exit-1"],
            "fees_total": Decimal("0.2"),
            "realized_pnl": Decimal("2.5"),
            "closed_at": _T0 + timedelta(minutes=10),
        }
    )
    await repository.save_trade_cycle(closed)
    await repository.save_trade_cycle(
        closed.model_copy(
            update={
                "status": TradeCycleStatus.OPEN,
                "realized_pnl": None,
                "closed_at": None,
            }
        )
    )

    assert await repository.get_trade_cycle("cycle-1") == closed


async def test_get_order_journal_returns_none_for_unknown_link_id(db_session) -> None:
    repository = TradingJournalRepository(db_session)

    assert await repository.get_order_journal("no-such-link") is None


async def test_risk_event_and_audit_entry_are_recorded(db_session) -> None:
    repository = TradingJournalRepository(db_session)

    await repository.record_risk_event(
        reason="daily_loss_limit_exceeded",
        context={"daily_loss": "1.5", "limit": "1"},
        symbol="BTCUSDT",
        created_at=_T0,
    )
    await repository.record_audit_entry(
        actor="user:42",
        action="place_order",
        payload={"symbol": "BTCUSDT", "side": "Buy"},
        created_at=_T0,
    )

    risk_rows = (await db_session.scalars(select(RiskEventRecord))).all()
    assert len(risk_rows) == 1
    assert risk_rows[0].reason == "daily_loss_limit_exceeded"
    assert risk_rows[0].context == {"daily_loss": "1.5", "limit": "1"}
    audit_rows = (await db_session.scalars(select(TradingAuditRecord))).all()
    assert len(audit_rows) == 1
    assert audit_rows[0].actor == "user:42"
    assert audit_rows[0].action == "place_order"
    assert audit_rows[0].payload == {"symbol": "BTCUSDT", "side": "Buy"}
