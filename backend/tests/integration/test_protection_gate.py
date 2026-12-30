"""Проверка окна между подтверждённым объёмом и появлением executions (T2.8)."""

import pytest
from src.domain.trading.enums import InternalOrderStatus, ProtectionState
from src.domain.trading.models import ExchangeOrder, OrderIntent, ProtectionStatus
from src.exceptions import RiskCheckRejected
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from tests.unit.services.test_trading_service import NOW, _request, _service


@pytest.mark.parametrize("previous_protection", ["missing", "pending", "partial", "flat"])
async def test_filled_snapshot_without_executions_blocks_next_entry(
    db_session, previous_protection: str
) -> None:
    journal = TradingJournalRepository(db_session)
    request = _request()
    await journal.save_intent(
        OrderIntent(
            intent_id="awaiting-executions",
            order_link_id="filled-without-executions",
            request=request,
            status=InternalOrderStatus.ACKNOWLEDGED,
            created_at=NOW,
        )
    )
    if previous_protection != "missing":
        entry_qty = request.qty / 2 if previous_protection != "pending" else request.qty * 0
        exited_qty = entry_qty if previous_protection == "flat" else entry_qty * 0
        await journal.save_protection_status(
            ProtectionStatus(
                entry_id="filled-without-executions",
                state=(
                    ProtectionState.PENDING_CONFIRMATION
                    if previous_protection == "pending"
                    else ProtectionState.PROTECTED
                ),
                entry_qty=entry_qty,
                exited_qty=exited_qty,
                protected_qty=entry_qty - exited_qty,
                association_verified=previous_protection != "pending",
                checked_at=NOW,
            )
        )
    await journal.save_exchange_order(
        ExchangeOrder(
            order_id="confirmed-exchange-order",
            order_link_id="filled-without-executions",
            symbol=request.symbol,
            side=request.side,
            order_type=request.order_type,
            qty=request.qty,
            price=request.price,
            filled_qty=request.qty,
            status=InternalOrderStatus.FILLED,
            created_at=NOW,
            updated_at=NOW,
        )
    )
    entry = await journal.get_order_journal("filled-without-executions")
    assert entry is not None and entry.trade_cycle is None
    assert not await journal.has_unknown_submission_intents()
    events: list[str] = []
    service = _service(events, journal=journal)

    with pytest.raises(RiskCheckRejected) as error:
        await service.place_order(request, actor="test", idempotency_key="next-entry")

    assert error.value.reason == "UNPROTECTED_POSITION"
    assert "gateway.submit" not in events
