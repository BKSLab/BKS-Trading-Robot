"""Durable Spot protection: PostgreSQL snapshots, recovery gate and atomic audit."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from src.db.models import ExchangeOrderRecord, TradingAuditRecord
from src.domain.common import TradingEnvironment
from src.domain.trading.enums import (
    InternalOrderStatus,
    OrderSide,
    OrderType,
    ProtectionState,
    TradeCycleStatus,
)
from src.domain.trading.models import (
    ExchangeOrder,
    Fill,
    OrderIntent,
    ProtectionStatus,
    SpotOrderRequest,
    TradeCycle,
)
from src.exceptions import RepositoryError
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository

_T0 = datetime(2026, 11, 1, tzinfo=UTC)


def _intent(
    entry_id: str = "entry-1",
    environment: TradingEnvironment | None = "demo",
    side: OrderSide = OrderSide.BUY,
) -> OrderIntent:
    return OrderIntent(
        intent_id=f"intent-{entry_id}",
        order_link_id=entry_id,
        environment=environment,
        request=SpotOrderRequest(
            symbol="BTCUSDT",
            side=side,
            order_type=OrderType.LIMIT,
            qty=Decimal(1),
            price=Decimal(100),
        ),
        status=InternalOrderStatus.ACKNOWLEDGED,
        created_at=_T0,
    )


def _order(intent: OrderIntent, filled_qty: Decimal = Decimal(1)) -> ExchangeOrder:
    return ExchangeOrder(
        order_id=f"order-{intent.order_link_id}",
        order_link_id=intent.order_link_id,
        environment=intent.environment,
        symbol=intent.request.symbol,
        side=intent.request.side,
        order_type=OrderType.LIMIT,
        qty=intent.request.qty,
        price=intent.request.price,
        status=InternalOrderStatus.FILLED if filled_qty else InternalOrderStatus.ACKNOWLEDGED,
        filled_qty=filled_qty,
        avg_fill_price=Decimal(100) if filled_qty else None,
        created_at=_T0,
        updated_at=_T0,
    )


def _fill(intent: OrderIntent, exec_id: str = "exec-1", qty: Decimal = Decimal(1)) -> Fill:
    return Fill(
        exec_id=exec_id,
        order_link_id=intent.order_link_id,
        order_id=f"order-{intent.order_link_id}",
        environment=intent.environment,
        symbol=intent.request.symbol,
        side=intent.request.side,
        qty=qty,
        price=Decimal(100),
        fee=Decimal("0.1"),
        fee_asset="USDT",
        exchange_time=_T0,
        observed_at=_T0,
    )


def _status(
    entry_id: str = "entry-1",
    environment: TradingEnvironment | None = "demo",
) -> ProtectionStatus:
    return ProtectionStatus(
        entry_id=entry_id,
        environment=environment,
        state=ProtectionState.UNPROTECTED,
        entry_qty=Decimal(1),
        exited_qty=Decimal(0),
        checked_at=_T0,
        protected_qty=Decimal(0),
        stop_price=Decimal(95),
        take_profit_price=Decimal(110),
        detail="Exit association has not been verified.",
    )


async def test_protection_roundtrip_persists_full_decimal_and_evidence_payload(
    db_session: AsyncSession,
    session_factory,
) -> None:
    repository = TradingJournalRepository(db_session)
    intent = _intent()
    await repository.record_submission(intent, _order(intent), [_fill(intent)])
    status = _status().model_copy(
        update={
            "state": ProtectionState.PROTECTED,
            "association_verified": True,
            "protection_order_ids": ["child-tp", "child-sl"],
            "evidence_reference": "demo-evidence/order-association-1",
            "protected_qty": Decimal(1),
        }
    )
    await repository.save_protection_status(status)

    # Новая сессия моделирует перезапуск сервиса и не читает identity map.
    async with session_factory() as session:
        restored = await TradingJournalRepository(session).get_protection_status("entry-1")

    assert restored == status
    assert await repository.has_unprotected_entries("demo") is False


@pytest.mark.parametrize("older_time", [None, _T0 - timedelta(seconds=1)])
@pytest.mark.parametrize("newer_state", [ProtectionState.PROTECTED, ProtectionState.UNPROTECTED])
async def test_older_protection_check_cannot_override_newer_result(
    db_session: AsyncSession,
    older_time: datetime | None,
    newer_state: ProtectionState,
) -> None:
    repository = TradingJournalRepository(db_session)
    await repository.save_intent(_intent())
    newer = _status().model_copy(
        update={
            "state": newer_state,
            "association_verified": newer_state == ProtectionState.PROTECTED,
            "protected_qty": Decimal(1) if newer_state == ProtectionState.PROTECTED else Decimal(0),
            "checked_at": _T0,
        }
    )
    await repository.save_protection_status(newer)
    older = newer.model_copy(
        update={
            "state": (
                ProtectionState.UNPROTECTED
                if newer_state == ProtectionState.PROTECTED
                else ProtectionState.PROTECTED
            ),
            "association_verified": newer_state != ProtectionState.PROTECTED,
            "checked_at": older_time,
        }
    )

    await repository.save_protection_status(older)

    assert await repository.get_protection_status("entry-1") == newer


@pytest.mark.parametrize(
    ("state", "verified", "entry_qty", "exited_qty", "expected"),
    [
        (ProtectionState.UNPROTECTED, False, "1", "0", True),
        (ProtectionState.PENDING_CONFIRMATION, False, "1", "0", True),
        (ProtectionState.PROTECTED, True, "1", "0", False),
        (ProtectionState.PROTECTED, False, "1", "0", True),
        (ProtectionState.UNPROTECTED, False, "1", "1", False),
        (ProtectionState.UNPROTECTED, False, "0", "0", False),
        (ProtectionState.UNPROTECTED, False, "1", "1.1", True),
    ],
)
async def test_protection_gate_checks_remaining_volume_and_verified_association(
    db_session: AsyncSession,
    state: ProtectionState,
    verified: bool,
    entry_qty: str,
    exited_qty: str,
    expected: bool,
) -> None:
    repository = TradingJournalRepository(db_session)
    intent = _intent()
    qty = Decimal(entry_qty)
    await repository.record_submission(
        intent,
        _order(intent, qty),
        [_fill(intent, qty=qty)] if qty > 0 else [],
    )
    await repository.save_protection_status(
        _status().model_copy(
            update={
                "state": state,
                "association_verified": verified,
                "entry_qty": Decimal(entry_qty),
                "exited_qty": Decimal(exited_qty),
                "protected_qty": max(qty - Decimal(exited_qty), Decimal(0)),
            }
        )
    )

    assert await repository.has_unprotected_entries("demo") is expected


async def test_environment_gate_counts_legacy_null_conservatively(db_session: AsyncSession) -> None:
    repository = TradingJournalRepository(db_session)
    intent = _intent()
    await repository.record_submission(intent, _order(intent), [_fill(intent)])
    await repository.save_protection_status(_status())
    assert await repository.has_unprotected_entries("demo") is True
    assert await repository.has_unprotected_entries("paper") is False
    assert await repository.has_unprotected_entries() is True

    legacy = _intent("legacy", None)
    await repository.record_submission(legacy, _order(legacy), [_fill(legacy, "legacy-fill")])
    await repository.save_protection_status(_status("legacy", None))
    assert await repository.has_unprotected_entries("paper") is True
    assert await repository.has_unprotected_entries("live") is True

    await repository.save_protection_status(
        _status("legacy", None).model_copy(
            update={
                "exited_qty": Decimal(1),
                "checked_at": _T0 + timedelta(seconds=1),
            }
        )
    )
    assert await repository.has_unprotected_entries("paper") is False


async def test_environment_survives_newer_legacy_protection_snapshot(
    db_session: AsyncSession,
) -> None:
    repository = TradingJournalRepository(db_session)
    await repository.save_intent(_intent())
    await repository.save_protection_status(_status())
    await repository.save_protection_status(
        _status(environment=None).model_copy(
            update={
                "checked_at": _T0 + timedelta(seconds=1),
            }
        )
    )

    status = await repository.get_protection_status("entry-1")
    assert status is not None and status.environment == "demo"
    assert await repository.has_unprotected_entries("paper") is False


@pytest.mark.parametrize(
    "state, stored_entry, stored_exit, late_qty",
    [
        (ProtectionState.PENDING_CONFIRMATION, "0", "0", "1"),
        (ProtectionState.PROTECTED, "1", "0", "1"),
        (ProtectionState.UNPROTECTED, "0.5", "0.5", "0.5"),
    ],
)
async def test_late_entry_fill_invalidates_pending_protected_and_flat_snapshots(
    db_session: AsyncSession,
    state: ProtectionState,
    stored_entry: str,
    stored_exit: str,
    late_qty: str,
) -> None:
    repository = TradingJournalRepository(db_session)
    intent = _intent()
    intent = intent.model_copy(
        update={
            "request": intent.request.model_copy(update={"qty": Decimal(2)}),
        }
    )
    entry_qty, exited_qty = Decimal(stored_entry), Decimal(stored_exit)
    original = _order(intent, entry_qty).model_copy(
        update={
            "status": InternalOrderStatus.PARTIALLY_FILLED
            if entry_qty
            else InternalOrderStatus.ACKNOWLEDGED,
        }
    )
    await repository.record_submission(
        intent,
        original,
        [_fill(intent, qty=entry_qty)] if entry_qty else [],
    )
    await repository.save_protection_status(
        _status().model_copy(
            update={
                "state": state,
                "entry_qty": entry_qty,
                "exited_qty": exited_qty,
                "association_verified": state == ProtectionState.PROTECTED,
                "protected_qty": entry_qty - exited_qty,
            }
        )
    )
    assert await repository.has_unprotected_entries("demo") is False

    current_qty = entry_qty + Decimal(late_qty)
    await repository.save_exchange_order(
        original.model_copy(
            update={
                "filled_qty": current_qty,
                "status": InternalOrderStatus.FILLED
                if current_qty == 2
                else InternalOrderStatus.PARTIALLY_FILLED,
                "updated_at": _T0 + timedelta(seconds=1),
            }
        )
    )
    await repository.append_fills(
        [
            _fill(intent, "late-fill", Decimal(late_qty)).model_copy(
                update={
                    "exchange_time": _T0 + timedelta(seconds=1),
                    "observed_at": _T0 + timedelta(seconds=1),
                }
            )
        ]
    )

    assert await repository.has_unprotected_entries("demo") is True
    assert await repository.has_unprotected_entries("paper") is False


@pytest.mark.parametrize("flat", [False, True])
async def test_protection_gate_uses_confirmed_net_entry_after_base_fee(
    db_session: AsyncSession,
    flat: bool,
) -> None:
    repository = TradingJournalRepository(db_session)
    intent = _intent()
    fill = _fill(intent).model_copy(update={"fee_asset": "BTC", "fee": Decimal("0.001")})
    await repository.record_submission(intent, _order(intent), [fill])
    net = Decimal("0.999")
    await repository.save_protection_status(
        _status().model_copy(
            update={
                "state": ProtectionState.UNPROTECTED if flat else ProtectionState.PROTECTED,
                "entry_qty": net,
                "exited_qty": net if flat else Decimal(0),
                "protected_qty": Decimal(0) if flat else net,
                "association_verified": not flat,
            }
        )
    )

    assert await repository.has_unprotected_entries("demo") is False


async def test_incomplete_execution_fees_cannot_prove_protected_volume(
    db_session: AsyncSession,
) -> None:
    repository = TradingJournalRepository(db_session)
    intent = _intent()
    known = _fill(intent, qty=Decimal("0.5")).model_copy(
        update={
            "fee_asset": "BTC",
            "fee": Decimal("0.0005"),
        }
    )
    await repository.record_submission(intent, _order(intent), [known])
    # Это лишь верхняя оценка net: комиссия недостающего fill неизвестна.
    estimate = Decimal("0.9995")
    await repository.save_protection_status(
        _status().model_copy(
            update={
                "state": ProtectionState.PROTECTED,
                "association_verified": True,
                "entry_qty": estimate,
                "protected_qty": estimate,
            }
        )
    )

    assert await repository.has_unprotected_entries("demo") is True


@pytest.mark.parametrize("coverage", [Decimal("0.5"), Decimal(2), None])
async def test_protected_state_requires_current_exact_coverage(
    db_session: AsyncSession,
    coverage: Decimal | None,
) -> None:
    repository = TradingJournalRepository(db_session)
    intent = _intent()
    await repository.record_submission(intent, _order(intent), [_fill(intent)])
    await repository.save_protection_status(
        _status().model_copy(
            update={
                "state": ProtectionState.PROTECTED,
                "association_verified": True,
                "protected_qty": coverage,
            }
        )
    )

    assert await repository.has_unprotected_entries("demo") is True


async def test_unknown_fee_asset_cannot_prove_protected_net_volume(
    db_session: AsyncSession,
) -> None:
    repository = TradingJournalRepository(db_session)
    intent = _intent()
    unknown_fee = _fill(intent).model_copy(update={"fee_asset": "", "fee": Decimal(0)})
    await repository.record_submission(intent, _order(intent), [unknown_fee])
    await repository.save_protection_status(
        _status().model_copy(
            update={
                "state": ProtectionState.PROTECTED,
                "association_verified": True,
                "protected_qty": Decimal(1),
            }
        )
    )

    assert await repository.has_unprotected_entries("demo") is True


@pytest.mark.parametrize("use_order", [True, False])
async def test_filled_buy_without_protection_check_blocks_new_entry(
    db_session: AsyncSession,
    use_order: bool,
) -> None:
    repository = TradingJournalRepository(db_session)
    intent = _intent()
    await repository.save_intent(intent)
    if use_order:
        await repository.save_exchange_order(_order(intent))
    else:
        await repository.append_fills([_fill(intent)])

    assert await repository.has_unprotected_entries("demo") is True
    assert await repository.has_unprotected_entries("paper") is False


async def test_unfilled_buy_and_filled_sell_do_not_create_missing_protection_gate(
    db_session: AsyncSession,
) -> None:
    repository = TradingJournalRepository(db_session)
    buy = _intent()
    sell = _intent("sell", side=OrderSide.SELL)
    await repository.record_submission(buy, _order(buy, Decimal(0)))
    await repository.record_submission(sell, _order(sell), [_fill(sell, "sell-fill")])

    assert await repository.has_unprotected_entries("demo") is False


async def test_missing_protection_is_allowed_only_when_closed_cycle_covers_every_entry_fill(
    db_session: AsyncSession,
) -> None:
    repository = TradingJournalRepository(db_session)
    intent = _intent()
    first = _fill(intent, "first", Decimal("0.4"))
    second = _fill(intent, "second", Decimal("0.6"))
    await repository.record_submission(intent, _order(intent), [first, second])
    closed = TradeCycle(
        trade_cycle_id="closed-cycle",
        environment="demo",
        symbol="BTCUSDT",
        side=OrderSide.BUY,
        entry_fill_ids=[first.exec_id],
        exit_fill_ids=["bound-exit"],
        status=TradeCycleStatus.CLOSED,
        opened_at=_T0,
        closed_at=_T0 + timedelta(seconds=1),
        realized_pnl=Decimal(1),
    )
    await repository.save_trade_cycle(closed)
    assert await repository.has_unprotected_entries("demo") is True

    await repository.save_trade_cycle(
        closed.model_copy(
            update={
                "entry_fill_ids": [first.exec_id, second.exec_id],
            }
        )
    )

    assert await repository.has_unprotected_entries("demo") is False


async def test_closed_cycle_with_incomplete_execution_volume_cannot_prove_flat_entry(
    db_session: AsyncSession,
) -> None:
    repository = TradingJournalRepository(db_session)
    intent = _intent()
    fill = _fill(intent, qty=Decimal("0.4"))
    await repository.record_submission(intent, _order(intent), [fill])
    await repository.save_trade_cycle(
        TradeCycle(
            trade_cycle_id="closed-cycle",
            symbol="BTCUSDT",
            side=OrderSide.BUY,
            entry_fill_ids=[fill.exec_id],
            status=TradeCycleStatus.CLOSED,
            opened_at=_T0,
            closed_at=_T0 + timedelta(seconds=1),
        )
    )

    assert await repository.has_unprotected_entries("demo") is True


async def test_unrelated_sell_on_same_symbol_does_not_resolve_missing_buy_protection(
    db_session: AsyncSession,
) -> None:
    repository = TradingJournalRepository(db_session)
    buy = _intent()
    sell = _intent("unrelated-sell", side=OrderSide.SELL)
    await repository.record_submission(buy, _order(buy), [_fill(buy, "buy-fill")])
    await repository.record_submission(sell, _order(sell), [_fill(sell, "sell-fill")])
    await repository.save_trade_cycle(
        TradeCycle(
            trade_cycle_id="other-closed-cycle",
            symbol="BTCUSDT",
            side=OrderSide.BUY,
            entry_fill_ids=["some-other-buy"],
            exit_fill_ids=["sell-fill"],
            status=TradeCycleStatus.CLOSED,
            opened_at=_T0,
            closed_at=_T0 + timedelta(seconds=1),
        )
    )

    assert await repository.has_unprotected_entries("demo") is True


async def test_protection_and_audit_commit_together_and_rollback_on_database_failure(
    db_session: AsyncSession,
) -> None:
    repository = TradingJournalRepository(db_session)
    await repository.save_intent(_intent())
    original = _status()
    await repository.save_protection_status(original)
    protected = original.model_copy(
        update={
            "state": ProtectionState.PROTECTED,
            "association_verified": True,
            "protected_qty": Decimal(1),
            "checked_at": _T0 + timedelta(seconds=1),
        }
    )
    await repository.save_protection_status(protected, commit=False)
    with pytest.raises(RepositoryError):
        await repository.record_audit_entry(
            actor="x" * 65,
            action="protection.checked",
            payload={},
            created_at=_T0,
        )
    assert await repository.get_protection_status("entry-1") == original
    assert (await db_session.scalars(select(TradingAuditRecord))).all() == []

    await repository.save_protection_status(protected, commit=False)
    await repository.record_audit_entry(
        actor="spot-exit-manager",
        action="protection.checked",
        payload={"entry_id": protected.entry_id},
        created_at=_T0,
    )
    assert await repository.get_protection_status("entry-1") == protected
    assert len((await db_session.scalars(select(TradingAuditRecord))).all()) == 1


async def test_protection_status_requires_existing_platform_intent(
    db_session: AsyncSession,
) -> None:
    repository = TradingJournalRepository(db_session)
    with pytest.raises(RepositoryError):
        await repository.save_protection_status(_status())
    assert await repository.get_protection_status("entry-1") is None


async def test_order_protection_metadata_roundtrip_ignores_empty_and_stale_snapshots(
    db_session: AsyncSession,
) -> None:
    repository = TradingJournalRepository(db_session)
    intent = _intent()
    order = _order(intent, Decimal(0)).model_copy(
        update={
            "exchange_status": "New",
            "stop_order_type": "tpslOrder",
            "trigger_price": Decimal(95),
            "take_profit": Decimal(110),
            "stop_loss": Decimal(95),
            "leaves_qty": Decimal(1),
            "oco_trigger_by": "StopLoss",
        }
    )
    await repository.record_submission(intent, order)
    await repository.save_exchange_order(
        order.model_copy(
            update={
                "exchange_status": None,
                "stop_order_type": None,
                "trigger_price": None,
                "take_profit": None,
                "stop_loss": None,
                "leaves_qty": None,
                "oco_trigger_by": None,
                "updated_at": _T0 + timedelta(seconds=10),
            }
        )
    )
    await repository.save_exchange_order(
        order.model_copy(
            update={
                "take_profit": Decimal(120),
                "stop_loss": Decimal(90),
                "leaves_qty": Decimal("0.5"),
                "updated_at": _T0 + timedelta(seconds=20),
            }
        )
    )
    await repository.save_exchange_order(
        order.model_copy(
            update={
                "take_profit": Decimal(130),
                "stop_loss": Decimal(80),
                "leaves_qty": Decimal("0.8"),
            }
        )
    )

    entry = await repository.get_order_journal("entry-1")
    assert entry is not None and entry.order is not None
    assert entry.order.exchange_status == "New"
    assert entry.order.stop_order_type == "tpslOrder"
    assert entry.order.trigger_price == Decimal(95)
    assert entry.order.take_profit == Decimal(120)
    assert entry.order.stop_loss == Decimal(90)
    assert entry.order.leaves_qty == Decimal("0.5")
    assert entry.order.oco_trigger_by == "StopLoss"
    stored = await db_session.get(ExchangeOrderRecord, "entry-1")
    assert stored is not None and stored.protection_metadata is not None
    assert stored.protection_metadata["take_profit"] == "120"
