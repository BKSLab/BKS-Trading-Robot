"""Per-instrument reservations include actual owned exposure, with explicit exclusions."""

# ruff: noqa: F811 -- imported PostgreSQL fixtures are reused by name.

from src.domain.trading.models import OrderIntent, SpotOrderRequest
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from tests.integration.test_demo_manual_exit import _buy
from tests.integration.test_demo_manual_exit import demo_exit as demo_exit
from tests.integration.test_demo_runtime_recovery import _NOW
from tests.integration.test_demo_runtime_recovery import demo as demo


async def test_symbol_slots_cover_filled_cycles_and_other_pending_buys(demo_exit):
    env = demo_exit
    bought = await _buy(env)
    async with env.sessions() as session:
        journal = TradingJournalRepository(session)
        for mode, name, symbol in (
            ("demo", "eth-pending", "ETHUSDT"),
            ("paper", "foreign-btc", "BTCUSDT"),
        ):
            await journal.save_intent(OrderIntent(
                environment=mode, intent_id=name, order_link_id=name,
                request=SpotOrderRequest(
                    symbol=symbol, side="Buy", order_type="Limit", qty=".001", price="1000"
                ), status="PENDING_SUBMISSION", created_at=_NOW,
            ))
        assert await journal.symbol_entry_slots("BTCUSDT", environment="demo") == 1
        assert await journal.symbol_entry_slots("ETHUSDT", environment="demo") == 1
        assert await journal.symbol_entry_slots(
            "ETHUSDT", environment="demo", exclude_order_link_id="eth-pending"
        ) == 0
        assert await journal.symbol_entry_slots(
            "BTCUSDT", environment="demo", exclude_cycle_ids=[f"tc-{bought.order_link_id}"]
        ) == 0
