"""Profits in another execution mode cannot clear the daily loss circuit breaker."""

from decimal import Decimal

import pytest
from src.domain.trading.enums import TradeCycleStatus
from src.domain.trading.models import TradeCycle
from src.exceptions import RiskCheckRejected
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from tests.unit.services.test_trading_service import LIMITS, NOW, _request, _service


async def _closed(journal, identifier, environment, pnl):
    await journal.save_trade_cycle(
        TradeCycle(
            trade_cycle_id=identifier,
            environment=environment,
            symbol="BTCUSDT",
            side="Buy",
            entry_fill_ids=[],
            exit_fill_ids=[],
            realized_pnl=Decimal(pnl),
            status=TradeCycleStatus.CLOSED,
            opened_at=NOW,
            closed_at=NOW,
        )
    )


@pytest.mark.parametrize("environment,other", [("paper", "demo"), ("demo", "paper")])
async def test_other_mode_profit_cannot_offset_breached_daily_loss(db_session, environment, other):
    journal = TradingJournalRepository(db_session)
    await _closed(journal, "own-loss", environment, "-2")
    await _closed(journal, "other-profit", other, "10")
    events = []
    service = _service(
        events,
        journal=journal,
        environment=environment,
        limits=LIMITS.model_copy(update={"max_daily_loss": Decimal("1")}),
    )

    with pytest.raises(RiskCheckRejected) as error:
        await service.place_order(_request(), actor="test", idempotency_key="blocked-mode")

    assert error.value.reason == "DAILY_LOSS_LIMIT"
    assert "gateway.submit" not in events


async def test_legacy_losses_count_conservatively_but_legacy_profits_do_not_offset(db_session):
    journal = TradingJournalRepository(db_session)
    await _closed(journal, "own-loss", "demo", "-2")
    await _closed(journal, "legacy-profit", None, "10")
    await _closed(journal, "legacy-loss", None, "-1")
    assert await journal.realized_pnl_since(NOW, environment="demo") == Decimal("-3")
    assert await journal.realized_pnl_since(NOW, environment="paper") == Decimal("-1")
