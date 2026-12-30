"""Real allocated cycle facts, including base-denominated BUY fees and cash-flow PnL."""

from decimal import Decimal

import pytest
from sqlalchemy import select
from src.db.models.manual_exit import ManualExitAllocationRecord, ManualExitCommandRecord
from src.domain.trading.enums import InternalOrderStatus, OrderSide, OrderType
from src.domain.trading.models import ExchangeOrder, Fill, OrderIntent, SpotOrderRequest
from src.infrastructure.persistence.repositories.manual_exit import ManualExitRepository
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from src.services.trading.lifecycle import OrderLifecycleService
from src.services.trading.manual_exit import ManualExitProjector
from tests.integration.test_paper_trading import _NOW


async def _filled(journal, key, side, qty, fills):
    request = SpotOrderRequest(symbol="BTCUSDT", side=side, order_type=OrderType.MARKET, qty=qty)
    intent = OrderIntent(
        intent_id=key,
        order_link_id=key,
        environment="paper",
        request=request,
        status=InternalOrderStatus.FILLED,
        created_at=_NOW,
    )
    order = ExchangeOrder(
        order_id=key,
        order_link_id=key,
        environment="paper",
        symbol="BTCUSDT",
        side=side,
        order_type=OrderType.MARKET,
        qty=qty,
        filled_qty=qty,
        status=InternalOrderStatus.FILLED,
        created_at=_NOW,
        updated_at=_NOW,
    )
    await journal.record_submission(intent, order, fills)
    await OrderLifecycleService(
        journal, environment="paper", utc_now=lambda: _NOW
    ).apply_observation(key)


def _fill(key, exec_id, side, qty, price, fee, asset):
    return Fill(
        exec_id=exec_id,
        order_id=key,
        order_link_id=key,
        environment="paper",
        symbol="BTCUSDT",
        side=side,
        qty=qty,
        price=price,
        fee=fee,
        fee_asset=asset,
        exchange_time=_NOW,
        observed_at=_NOW,
    )


@pytest.mark.parametrize("mixed", [False, True])
async def test_base_buy_fee_reduces_received_qty_without_second_pnl_deduction(
    db_session,
    session_factory,
    mixed,
):
    journal = TradingJournalRepository(db_session)
    entries = [
        _fill("entry", "entry-1", OrderSide.BUY, "0.5", "100", "0.0005", "BTC"),
        _fill(
            "entry",
            "entry-2",
            OrderSide.BUY,
            "0.5",
            "100",
            "0.05" if mixed else "0.0005",
            "USDT" if mixed else "BTC",
        ),
    ]
    await _filled(journal, "entry", OrderSide.BUY, "1", entries)
    received = Decimal("0.9995") if mixed else Decimal("0.999")
    fee = received * Decimal("110") * Decimal("0.001")
    exits = [_fill("exit", "exit-1", OrderSide.SELL, received, "110", fee, "USDT")]
    await _filled(journal, "exit", OrderSide.SELL, received, exits)
    db_session.add(
        ManualExitCommandRecord(
            command_id="fee-command",
            environment="paper",
            cycle_ids=["tc-entry"],
            errors={},
            actor="admin",
            created_at=_NOW,
        )
    )
    await db_session.flush()
    db_session.add(
        ManualExitAllocationRecord(
            intent_id="exit",
            cycle_id="tc-entry",
            command_id="fee-command",
            requested_qty=received,
            active=True,
            created_at=_NOW,
        )
    )
    await db_session.commit()
    projector = ManualExitProjector(session_factory, ManualExitRepository, utc_now=lambda: _NOW)
    assert await projector.project() == 1
    cycle = await journal.get_trade_cycle("tc-entry")
    assert cycle.status.value == "CLOSED" and cycle.exit_fill_ids == ["exit-1"]
    cash_in = Decimal("100.05") if mixed else Decimal("100")
    assert cycle.realized_pnl == received * Decimal("110") - fee - cash_in
    assert cycle.fees_total == Decimal("0.1") + fee
    assert await projector.project() == 0
    db_session.expire_all()
    assert not (await db_session.scalars(select(ManualExitAllocationRecord))).one().active
