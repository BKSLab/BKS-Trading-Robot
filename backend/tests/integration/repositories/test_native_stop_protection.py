"""Native-stop identity and cancellation facts survive a PostgreSQL restart."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import delete, update
from src.db.models.manual_exit import ManualExitAllocationRecord
from src.db.models.operations import TradingControlRecord
from src.db.models.runtime import SubmissionOutboxRecord
from src.db.models.trading import (
    ExchangeOrderRecord,
    FillRecord,
    OrderIntentRecord,
    TradeCycleRecord,
)
from src.domain.market.models import Instrument, Ticker
from src.domain.trading.dust import BoundedDustPolicy
from src.domain.trading.enums import InternalOrderStatus, OrderFilter, OrderSide, ProtectionState
from src.domain.trading.models import (
    AssetBalance,
    ExchangeOrder,
    Fill,
    OrderAdmissionGuard,
    OrderIntent,
    SpotOrderRequest,
)
from src.exceptions import RepositoryError
from src.infrastructure.persistence.repositories.manual_exit import (
    ExitQueuedTradingJournal,
    ManualExitRepository,
)
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from src.infrastructure.persistence.repositories.trading_api import TradingApiRepository
from src.services.instrument_service import InstrumentService
from src.services.market_state import MarketStateCache
from src.services.ports.bybit import BybitAccountGateway, BybitTradingGateway
from src.services.trading import TradingService
from src.services.trading.lifecycle import OrderLifecycleService
from src.services.trading.manual_exit import BoundedDustService, ManualExitProjector, account_exit
from src.services.trading.spot_exit import DemoNativeStopProtection

NOW = datetime(2026, 11, 8, 12, tzinfo=UTC)
STEP = Decimal("0.00001")


_NATIVE_CASES = (
    "exchange",
    "local_cancel",
    "local_cancel_inactive",
    "automatic_cancel",
    "claim_race",
    "cancel_audit_failure",
    "started",
    "no_audit",
    "qty_mismatch",
    "filter_mismatch",
    "provenance_mismatch",
    "exchange_id",
    "wrong_step",
    "unknown",
    "missing_allocation",
    "missing_local_order",
    "local_order_wrong_qty",
    "fills",
    "stop_symbol_mismatch",
    "entry_order_symbol_mismatch",
    "fill_symbol_mismatch",
    "cycle_symbol_mismatch",
    "base_fee_other_symbol",
)


@pytest.mark.parametrize(
    ("symbol", "case"),
    [(symbol, case) for symbol in ("BTCUSDT", "ETHUSDT") for case in _NATIVE_CASES]
    + [
        (symbol, case)
        for symbol in ("SOLUSDT", "XRPUSDT", "ADAUSDT", "LINKUSDT")
        for case in ("exchange", "local_cancel", "stop_symbol_mismatch")
    ],
)
async def test_native_stop_durable_identity_and_exact_terminal_cancel(
    db_session, session_factory, case, symbol
):
    journal = TradingJournalRepository(db_session)
    base_asset = symbol.removesuffix("USDT")
    other_symbol = "ETHUSDT" if symbol == "BTCUSDT" else "BTCUSDT"
    entry_id = "native-entry"
    scalp = symbol not in {"BTCUSDT", "ETHUSDT"}
    request = SpotOrderRequest(
        symbol=symbol,
        side="Buy",
        order_type="Limit" if scalp else "Market",
        price="2230" if scalp else None,
        time_in_force="IOC" if scalp else "GTC",
        qty="0.0036",
        order_link_id=entry_id,
        admission_guard=OrderAdmissionGuard(
            source="scalp_v1",
            signal_id="native-entry-signal",
            valid_until=NOW + timedelta(seconds=10),
            entry_price="2230",
            stop_loss="2200",
            take_profit="2300",
            max_price_deviation_percent=".1",
        )
        if scalp
        else None,
    )
    intent = OrderIntent(
        intent_id="native-buy-intent",
        environment="demo",
        order_link_id=entry_id,
        request=request,
        status=InternalOrderStatus.FILLED,
        created_at=NOW,
    )
    entry = ExchangeOrder(
        environment="demo",
        order_id="native-buy-id",
        order_link_id=entry_id,
        symbol=symbol,
        side="Buy",
        order_type=request.order_type,
        price=request.price,
        qty="0.0036",
        filled_qty="0.0036",
        status=InternalOrderStatus.FILLED,
        exchange_status="Filled",
        created_at=NOW,
        updated_at=NOW,
    )
    bought = Fill(
        environment="demo",
        exec_id="native-buy-fill",
        order_id=entry.order_id,
        order_link_id=entry_id,
        symbol=symbol,
        side="Buy",
        qty="0.0036",
        price="2230",
        fee="0.0000036",
        fee_asset=base_asset,
        exchange_time=NOW,
        observed_at=NOW,
    )
    await journal.record_submission(intent, entry, [bought])
    await OrderLifecycleService(journal, environment="demo", utc_now=lambda: NOW).apply_observation(
        entry_id
    )
    cycle_id = f"tc-{entry_id}"
    db_session.add(TradingControlRecord(environment="demo", entries_paused=True, updated_at=NOW))
    await db_session.commit()
    exit_repository = ManualExitRepository(db_session, "demo")
    await exit_repository.begin_command(
        "native-stop-command",
        cycle_id=cycle_id,
        limit=1,
        actor="demo-autopilot",
        now=NOW,
    )
    allocated_stop = ExitQueuedTradingJournal(
        db_session,
        cycle_id=cycle_id,
        command_id="native-stop-command",
        environment="demo",
        quantity_step=STEP,
    )
    reads = AsyncMock(spec=BybitTradingGateway)
    reads.open_orders.return_value = []
    reads.order_history.return_value = ([entry], None)
    reads.executions.return_value = [bought]
    account = AsyncMock(spec=BybitAccountGateway)
    account.balances.return_value = [
        AssetBalance(
            environment="demo",
            asset=base_asset,
            free="1",
            locked="0",
        )
    ]
    trading = AsyncMock(spec=TradingService)
    stop_link = DemoNativeStopProtection.link(entry_id)

    async def durable_prepare(request, **_kwargs):
        stop_intent = OrderIntent(
            intent_id="native-stop-intent",
            environment="demo",
            order_link_id=stop_link,
            request=request.model_copy(update={"order_link_id": stop_link}),
            created_at=NOW,
        )
        await allocated_stop.save_intent(stop_intent)
        return stop_intent

    trading.prepare_order.side_effect = durable_prepare

    def manager():
        return DemoNativeStopProtection(
            trading,
            reads,
            account,
            journal,
            environment="demo",
            utc_now=lambda: NOW + timedelta(seconds=2),
        )

    pending = await manager().ensure(
        entry_id,
        stop_price=Decimal(2200),
        take_profit_price=Decimal(2300),
        quantity_step=STEP,
        reference_price=Decimal(2230),
        actor="demo-autopilot",
    )
    assert pending.state == ProtectionState.PENDING_CONFIRMATION
    assert await journal.has_unprotected_entries("demo")
    queue = TradingApiRepository(db_session, "demo")
    assert await journal.native_stop_submission_state(entry_id) == "queued"
    refreshed = await manager().reconcile(entry_id, quantity_step=STEP)
    assert refreshed.state == ProtectionState.PENDING_CONFIRMATION
    assert not refreshed.association_verified and refreshed.protected_qty == 0
    db_session.expunge_all()
    stored = await journal.get_order_journal(stop_link)
    assert stored.intent.request.trigger_price == Decimal(2200)
    assert stored.intent.request.qty == Decimal("0.00359")
    assert await allocated_stop.may_dispatch(stored.intent)
    if case == "cancel_audit_failure":
        original_audit = journal.record_audit_entry
        journal.record_audit_entry = AsyncMock(
            side_effect=RepositoryError("Injected audit failure.")
        )
        with pytest.raises(RepositoryError):
            await journal.cancel_queued_native_stop(entry_id, actor="auto", now=NOW)
        journal.record_audit_entry = original_audit
        assert await journal.native_stop_submission_state(entry_id) == "queued"
        assert (await journal.get_order_journal(stop_link)).order is None
        assert await queue.claim(stored.intent.intent_id, NOW)
        return
    if case == "claim_race":
        original_proof = journal.native_stop_submission_state
        calls = 0

        async def claim_after_own_proof(identifier):
            nonlocal calls
            result = await original_proof(identifier)
            calls += 1
            if calls == 2:
                assert result == "queued"
                assert await queue.claim(stored.intent.intent_id, NOW)
            return result

        journal.native_stop_submission_state = claim_after_own_proof
        denied = await manager().cancel_for_exit(
            entry_id, quantity_step=STEP, actor="demo-autopilot"
        )
        assert not denied.can_place_exit
        assert await original_proof(entry_id) is None
        assert (
            await journal.get_order_journal(stop_link)
        ).intent.status != InternalOrderStatus.CANCELED
        trading.cancel_order.assert_not_awaited()
        return
    native = ExchangeOrder(
        environment="demo",
        order_id="native-stop-id",
        order_link_id=stop_link,
        symbol=symbol,
        side="Sell",
        order_type="Market",
        qty="0.00359",
        filled_qty="0",
        leaves_qty="0.00359",
        status=InternalOrderStatus.ACKNOWLEDGED,
        exchange_status="Untriggered",
        stop_order_type="tpslOrder",
        trigger_price="2200",
        created_at=NOW,
        updated_at=NOW + timedelta(seconds=1),
    )
    if case == "exchange":
        assert await queue.claim("native-stop-intent", NOW)
        assert await journal.native_stop_submission_state(entry_id) is None
        reads.open_orders.return_value = [native]
        confirmed = await manager().reconcile(entry_id, quantity_step=STEP)
        await queue.finish("native-stop-intent")
        assert confirmed.state == ProtectionState.PROTECTED
        assert confirmed.evidence_reference == DemoNativeStopProtection.provenance(entry_id)
        db_session.expunge_all()
        assert confirmed.confirmed_quantity_step == STEP
        assert not await journal.has_unprotected_entries("demo")
        await journal.save_protection_status(
            confirmed.model_copy(update={"protected_qty": confirmed.protected_qty - STEP})
        )
        assert await journal.has_unprotected_entries("demo")
        await journal.save_protection_status(confirmed)
        reads.open_orders.side_effect = [
            [native],
            [
                native.model_copy(
                    update={
                        "status": InternalOrderStatus.CANCELED,
                        "exchange_status": "Deactivated",
                        "updated_at": NOW + timedelta(seconds=2),
                    }
                )
            ],
        ]
    elif case == "automatic_cancel":
        automatic = await manager().cancel_for_exit(
            entry_id, quantity_step=STEP, actor="demo-autopilot"
        )
        assert automatic.can_place_exit and automatic.remaining_qty == Decimal("0.00359")
        assert await journal.native_stop_submission_state(entry_id) == "cancelled"
        assert not await queue.claim(stored.intent.intent_id, NOW + timedelta(hours=1))
        trading.cancel_order.assert_not_awaited()
    else:
        assert await queue.cancel_queued(stored.intent.intent_id)
        await journal.save_exchange_order(
            ExchangeOrder(
                environment="demo",
                order_link_id=stop_link,
                symbol=symbol,
                side="Sell",
                order_type="Market",
                qty=stored.intent.request.qty,
                status=InternalOrderStatus.CANCELED,
                created_at=NOW,
                updated_at=NOW,
            ),
            commit=False,
        )
        await journal.update_intent_status(stop_link, InternalOrderStatus.CANCELED, commit=False)
        if case != "no_audit":
            await journal.record_audit_entry(
                actor="operator",
                action="cancel_queued_order",
                payload={"intent_id": stored.intent.intent_id},
                created_at=NOW,
            )
        await db_session.commit()
        assert not await queue.claim(stored.intent.intent_id, NOW + timedelta(hours=1))
        if case == "started":
            await db_session.execute(update(SubmissionOutboxRecord).values(started_at=NOW))
        elif case == "qty_mismatch":
            await db_session.execute(
                update(OrderIntentRecord)
                .where(OrderIntentRecord.order_link_id == stop_link)
                .values(qty=Decimal("0.00358"))
            )
        elif case == "filter_mismatch":
            await db_session.execute(
                update(OrderIntentRecord)
                .where(OrderIntentRecord.order_link_id == stop_link)
                .values(order_filter="StopOrder")
            )
        elif case == "provenance_mismatch":
            await journal.save_protection_status(
                refreshed.model_copy(
                    update={
                        "evidence_reference": "forged",
                    }
                )
            )
        elif case == "exchange_id":
            await db_session.execute(
                update(ExchangeOrderRecord)
                .where(ExchangeOrderRecord.order_link_id == stop_link)
                .values(order_id="unconfirmed-exchange-id")
            )
        elif case == "wrong_step":
            await db_session.execute(
                update(ManualExitAllocationRecord).values(quantity_step=Decimal(".0001"))
            )
        elif case == "unknown":
            await db_session.execute(
                update(OrderIntentRecord)
                .where(OrderIntentRecord.order_link_id == stop_link)
                .values(status=InternalOrderStatus.UNKNOWN_SUBMISSION.value)
            )
        elif case == "missing_allocation":
            await db_session.execute(delete(ManualExitAllocationRecord))
        elif case == "missing_local_order":
            await db_session.execute(
                delete(ExchangeOrderRecord).where(ExchangeOrderRecord.order_link_id == stop_link)
            )
        elif case == "local_order_wrong_qty":
            await db_session.execute(
                update(ExchangeOrderRecord)
                .where(ExchangeOrderRecord.order_link_id == stop_link)
                .values(qty=Decimal("0.00358"))
            )
        elif case == "fills":
            await journal.append_fills(
                [
                    bought.model_copy(
                        update={
                            "exec_id": "unexpected-sell",
                            "order_link_id": stop_link,
                            "order_id": None,
                            "side": OrderSide.SELL,
                            "qty": Decimal(".00001"),
                            "fee": Decimal(0),
                        }
                    )
                ],
                commit=False,
            )
        elif case == "local_cancel_inactive":
            await db_session.execute(
                update(ManualExitAllocationRecord).values(
                    active=False,
                    released_at=NOW,
                )
            )
        elif case == "stop_symbol_mismatch":
            await db_session.execute(
                update(OrderIntentRecord)
                .where(OrderIntentRecord.order_link_id == stop_link)
                .values(symbol=other_symbol)
            )
        elif case == "entry_order_symbol_mismatch":
            await db_session.execute(
                update(ExchangeOrderRecord)
                .where(ExchangeOrderRecord.order_link_id == entry_id)
                .values(symbol=other_symbol)
            )
        elif case == "fill_symbol_mismatch":
            await db_session.execute(
                update(FillRecord)
                .where(FillRecord.order_link_id == entry_id)
                .values(symbol=other_symbol)
            )
        elif case == "cycle_symbol_mismatch":
            await db_session.execute(
                update(TradeCycleRecord)
                .where(TradeCycleRecord.trade_cycle_id == cycle_id)
                .values(symbol=other_symbol)
            )
        elif case == "base_fee_other_symbol":
            await db_session.execute(
                update(FillRecord)
                .where(FillRecord.order_link_id == entry_id)
                .values(fee_asset=other_symbol.removesuffix("USDT"))
            )
        await db_session.commit()
        if case not in {"local_cancel", "local_cancel_inactive"}:
            assert await journal.native_stop_submission_state(entry_id) is None
            return
        assert await journal.native_stop_submission_state(entry_id) == "cancelled"
        replay = await manager().ensure(
            entry_id,
            stop_price=Decimal(2200),
            take_profit_price=Decimal(2300),
            quantity_step=STEP,
            reference_price=Decimal(2100),
            actor="demo-autopilot",
        )
        assert replay.state == ProtectionState.UNPROTECTED
        assert not await queue.claim(stored.intent.intent_id, NOW + timedelta(hours=1))
    result = await manager().cancel_for_exit(entry_id, quantity_step=STEP, actor="demo-autopilot")
    assert result.can_place_exit and result.remaining_qty == Decimal("0.00359")
    db_session.expunge_all()
    terminal = await journal.get_order_journal(stop_link)
    if case == "exchange":
        assert terminal.order.exchange_status == "Deactivated"
        assert terminal.order.order_filter == OrderFilter.TP_SL
    else:
        assert terminal.order.order_id is None and terminal.order.filled_qty == 0
        trading.cancel_order.assert_not_awaited()
    assert terminal.intent.status == InternalOrderStatus.CANCELED
    retained = await journal.get_protection_status(entry_id)
    assert retained.protection_order_ids == (["native-stop-id"] if case == "exchange" else [])
    assert retained.association_verified == (case == "exchange")
    assert retained.state == ProtectionState.UNPROTECTED
    trading.prepare_order.assert_awaited_once()
    projector = ManualExitProjector(
        session_factory,
        lambda session: ManualExitRepository(session, "demo"),
        utc_now=lambda: NOW + timedelta(seconds=3),
    )
    assert await projector.project() == (0 if case == "local_cancel_inactive" else 1)
    db_session.expunge_all()
    await exit_repository.begin_command(
        "native-close-command",
        cycle_id=cycle_id,
        limit=1,
        actor="demo-autopilot",
        now=NOW,
    )
    close_journal = ExitQueuedTradingJournal(
        db_session,
        cycle_id=cycle_id,
        command_id="native-close-command",
        environment="demo",
        quantity_step=STEP,
    )
    close_request = SpotOrderRequest(
        symbol=symbol,
        side="Sell",
        order_type="Market",
        qty=result.remaining_qty,
        slippage_tolerance="0.5",
        order_link_id="native-allocated-close",
    )
    close_intent = OrderIntent(
        intent_id="native-close-intent",
        environment="demo",
        order_link_id="native-allocated-close",
        request=close_request,
        created_at=NOW,
    )
    assert await close_journal.proves_owned_exit(close_request)
    await close_journal.save_intent(close_intent)
    assert await queue.claim(close_intent.intent_id, NOW)
    close_order = ExchangeOrder(
        environment="demo",
        order_id="native-close-id",
        order_link_id=close_intent.order_link_id,
        symbol=symbol,
        side="Sell",
        order_type="Market",
        qty=result.remaining_qty,
        filled_qty=result.remaining_qty,
        status=InternalOrderStatus.FILLED,
        exchange_status="Filled",
        created_at=NOW,
        updated_at=NOW + timedelta(seconds=4),
    )
    sold = Fill(
        environment="demo",
        exec_id="native-close-fill",
        order_id=close_order.order_id,
        order_link_id=close_intent.order_link_id,
        symbol=symbol,
        side="Sell",
        qty=result.remaining_qty,
        price="2250",
        fee="0.0080775",
        fee_asset="USDT",
        exchange_time=NOW + timedelta(seconds=4),
        observed_at=NOW + timedelta(seconds=4),
    )
    await journal.save_exchange_order(close_order)
    await journal.append_fills([sold])
    await journal.update_intent_status(close_intent.order_link_id, InternalOrderStatus.FILLED)
    await queue.finish(close_intent.intent_id)
    assert await projector.project() == 1
    db_session.expunge_all()
    facts = await exit_repository.facts(cycle_id)
    assert facts.cycle.exit_fill_ids == [sold.exec_id]
    assert facts.cycle.status.value == "OPEN"  # its owned dust is preserved
    assert account_exit(facts).remaining == Decimal("0.0000064")
    assert all(not allocation.active for allocation in facts.allocations)
    instrument = Instrument(
        symbol=symbol,
        base_coin=base_asset,
        quote_coin="USDT",
        status="Trading",
        tick_size="0.01",
        min_order_qty="0.00001",
        min_order_amt="5",
        base_precision=5,
        quote_precision=7,
    )
    market = AsyncMock(spec=MarketStateCache)
    market.ticker.return_value = Ticker(
        symbol=symbol,
        last_price="2250",
        bid1_price="2249",
        ask1_price="2251",
        high_price_24h="2300",
        low_price_24h="2100",
        volume_24h="1",
        turnover_24h="1",
        price_change_24h="0",
        observed_at=NOW,
    )
    market.is_stale.return_value = False
    instruments = AsyncMock(spec=InstrumentService)
    instruments.refresh.return_value = [instrument]
    dust = BoundedDustService(
        session_factory,
        lambda session: ManualExitRepository(session, "demo"),
        market,
        instruments,
        policy=BoundedDustPolicy(
            enabled=True, max_cycle_quote=Decimal(".1"), max_total_quote=Decimal(".5")
        ),
        data_max_age=timedelta(seconds=30),
        utc_now=lambda: NOW,
    )
    snapshot = await dust.snapshot()
    assert len(snapshot.allowances) == 1
    assert snapshot.allowances[0].remaining == Decimal("0.0000064")
    assert not await journal.has_unprotected_entries("demo", exclude_entry_ids=[entry_id])
    assert await journal.count_open_trade_cycles(exclude_cycle_ids=[cycle_id]) == 0
