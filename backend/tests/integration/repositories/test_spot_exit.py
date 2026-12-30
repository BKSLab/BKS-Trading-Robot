"""SpotExitManager с реальным durable-журналом PostgreSQL, без сетевых команд."""

from datetime import UTC, datetime
from decimal import Decimal
from unittest.mock import AsyncMock

import pytest
from sqlalchemy.ext.asyncio import AsyncSession
from src.domain.trading.enums import InternalOrderStatus, ProtectionState
from src.domain.trading.models import (
    AssetBalance,
    ExchangeOrder,
    Fill,
    OrderIntent,
    SpotOrderRequest,
)
from src.exceptions import DomainValidationError
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from src.services.ports.bybit import BybitAccountGateway, BybitTradingGateway
from src.services.trading import TradingService
from src.services.trading.spot_exit import SpotExitManager

NOW = datetime(2026, 10, 15, 12, tzinfo=UTC)


async def setup(
    db_session: AsyncSession,
) -> tuple[TradingJournalRepository, SpotExitManager, AsyncMock, AsyncMock, ExchangeOrder, Fill]:
    journal = TradingJournalRepository(db_session)
    intent = OrderIntent(
        intent_id="intent-spot-exit",
        environment="demo",
        order_link_id="ol-spot-exit",
        request=SpotOrderRequest(
            symbol="BTCUSDT",
            side="Buy",
            order_type="Limit",
            qty="0.001",
            price="60000",
            stop_loss="59000",
            take_profit="61000",
            sl_order_type="Market",
            tp_order_type="Market",
        ),
        status=InternalOrderStatus.FILLED,
        created_at=NOW,
    )
    entry = ExchangeOrder(
        environment="demo",
        order_id="entry-spot-exit",
        order_link_id=intent.order_link_id,
        symbol="BTCUSDT",
        side="Buy",
        order_type="Limit",
        qty="0.001",
        price="60000",
        filled_qty="0.001",
        status=InternalOrderStatus.FILLED,
        exchange_status="Filled",
        created_at=NOW,
        updated_at=NOW,
    )
    bought = Fill(
        environment="demo",
        exec_id="fill-spot-exit-buy",
        order_id=entry.order_id,
        order_link_id=entry.order_link_id,
        symbol="BTCUSDT",
        side="Buy",
        price="60000",
        qty="0.001",
        fee="0.06",
        fee_asset="USDT",
        exchange_time=NOW,
        observed_at=NOW,
    )
    await journal.record_submission(intent, entry, [bought])
    child = ExchangeOrder(
        environment="demo",
        order_id="child-spot-exit",
        order_link_id="",
        symbol="BTCUSDT",
        side="Sell",
        order_type="Market",
        qty="0.001",
        leaves_qty="0.001",
        filled_qty="0",
        status=InternalOrderStatus.ACKNOWLEDGED,
        exchange_status="Untriggered",
        stop_order_type="BidirectionalTpslOrder",
        take_profit="61000",
        stop_loss="59000",
        created_at=NOW,
        updated_at=NOW,
    )
    reads = AsyncMock(spec=BybitTradingGateway)
    reads.open_orders.return_value = [child]
    reads.order_history.return_value = ([entry], None)
    reads.executions.return_value = [bought]
    account = AsyncMock(spec=BybitAccountGateway)
    account.balances.return_value = [AssetBalance(asset="BTC", free="1", locked="0")]
    trading = AsyncMock(spec=TradingService)
    manager = SpotExitManager(
        trading,
        reads,
        account,
        journal,
        environment="demo",
        utc_now=lambda: NOW,
    )
    return journal, manager, reads, trading, child, bought


async def test_unbound_protection_is_durable_and_blocks_entries(db_session: AsyncSession) -> None:
    journal, manager, reads, trading, _, _ = await setup(db_session)
    assert await journal.has_unprotected_entries("demo")
    status = await manager.reconcile_protection("ol-spot-exit")
    db_session.expunge_all()
    stored = await journal.get_protection_status("ol-spot-exit")
    assert stored == status
    assert stored.state == ProtectionState.UNPROTECTED
    assert stored.entry_qty == Decimal("0.001")
    assert await journal.has_unprotected_entries("demo")
    assert not await journal.has_unprotected_entries("paper")
    reads.submit.assert_not_awaited()
    trading.place_order.assert_not_awaited()


async def test_binding_survives_restart_but_missing_child_revokes_protection(
    db_session: AsyncSession,
) -> None:
    journal, manager, reads, _, _, _ = await setup(db_session)
    verified = await manager.bind_native_protection(
        "ol-spot-exit",
        ["child-spot-exit"],
        actor="demo-operator",
        evidence_reference="demo/native-entry-child-capture",
    )
    assert verified.state == ProtectionState.PROTECTED
    assert not await journal.has_unprotected_entries("demo")
    db_session.expunge_all()
    stored = await journal.get_protection_status("ol-spot-exit")
    assert stored.protection_order_ids == ["child-spot-exit"]
    assert stored.association_verified
    assert stored.evidence_reference == "demo/native-entry-child-capture"
    assert stored.checked_at == NOW
    # Новый экземпляр не хранит binding в памяти; использует PostgreSQL.
    reads.open_orders.return_value = []
    account = AsyncMock(spec=BybitAccountGateway)
    account.balances.return_value = [AssetBalance(asset="BTC", free="1", locked="0")]
    restarted = SpotExitManager(
        AsyncMock(spec=TradingService),
        reads,
        account,
        journal,
        environment="demo",
        utc_now=lambda: NOW,
    )
    assert (
        await restarted.reconcile_protection("ol-spot-exit")
    ).state == ProtectionState.UNPROTECTED
    assert await journal.has_unprotected_entries("demo")


async def test_confirmed_exit_is_flat_without_repeating_sell(db_session: AsyncSession) -> None:
    journal, manager, reads, trading, child, bought = await setup(db_session)
    await manager.bind_native_protection(
        "ol-spot-exit",
        ["child-spot-exit"],
        actor="demo-operator",
        evidence_reference="demo/capture",
    )
    sold = bought.model_copy(
        update={
            "exec_id": "fill-spot-exit-sell",
            "order_id": "child-spot-exit",
            "order_link_id": "",
            "side": "Sell",
            "price": Decimal("61000"),
        }
    )
    filled = child.model_copy(
        update={
            "filled_qty": Decimal("0.001"),
            "leaves_qty": Decimal(0),
            "status": InternalOrderStatus.FILLED,
            "exchange_status": "Filled",
            "oco_trigger_by": "OcoTriggerByTp",
        }
    )
    entry = (await journal.get_order_journal("ol-spot-exit")).order
    reads.open_orders.return_value = []
    reads.order_history.return_value = ([entry, filled], None)
    reads.executions.return_value = [bought, sold, sold]
    status = await manager.reconcile_protection("ol-spot-exit")
    assert status.state == ProtectionState.PROTECTED
    assert status.entry_qty == status.exited_qty == Decimal("0.001")
    assert status.protected_qty == 0
    assert not await journal.has_unprotected_entries("demo")
    assert await manager.reconcile_protection("ol-spot-exit") == status
    trading.place_order.assert_not_awaited()
    reads.submit.assert_not_awaited()


async def test_legacy_environment_cannot_be_bound_as_demo(db_session: AsyncSession) -> None:
    journal, manager, reads, _, _, _ = await setup(db_session)
    entry = await journal.get_order_journal("ol-spot-exit")
    entry.intent.environment = None
    # Проверяем service boundary на legacy DTO; запись production-репозитория
    # не переписывается обходом его API.
    journal.get_order_journal = AsyncMock(return_value=entry, spec=journal.get_order_journal)
    with pytest.raises(DomainValidationError) as error:
        await manager.bind_native_protection(
            "ol-spot-exit",
            ["child-spot-exit"],
            actor="demo-op",
            evidence_reference="demo/capture",
        )
    assert error.value.status_code == 422
    reads.open_orders.assert_not_awaited()
