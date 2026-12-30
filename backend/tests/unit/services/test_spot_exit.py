"""Spot native protection: реальные факты, частичные fills и отсутствие второй продажи."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from unittest.mock import AsyncMock

import pytest
from src.domain.common import TradingEnvironment
from src.domain.trading.enums import (
    InternalOrderStatus,
    OrderFilter,
    ProtectionState,
)
from src.domain.trading.models import (
    AssetBalance,
    ExchangeOrder,
    Fill,
    OrderAdmissionGuard,
    OrderIntent,
    ProtectionStatus,
    SpotOrderRequest,
    SubmissionAck,
)
from src.exceptions import DomainValidationError, NotFoundError, RepositoryError
from src.services.ports.bybit import BybitAccountGateway, BybitTradingGateway
from src.services.ports.trading import OrderJournal, TradingJournalRepository
from src.services.trading import TradingService
from src.services.trading.spot_exit import DemoNativeStopProtection, SpotExitManager

NOW = datetime(2026, 10, 15, 12, tzinfo=UTC)
QTY = Decimal("0.001")


def request(**changes: object) -> SpotOrderRequest:
    values = {
        "symbol": "BTCUSDT",
        "side": "Buy",
        "order_type": "Limit",
        "qty": "0.001",
        "price": "60000",
        "stop_loss": "59000",
        "take_profit": "61000",
        "sl_order_type": "Market",
        "tp_order_type": "Market",
    }
    values.update(changes)
    return SpotOrderRequest.model_validate(values)


def entry_order(**changes: object) -> ExchangeOrder:
    values = {
        "environment": "demo",
        "order_id": "entry-1",
        "order_link_id": "ol-entry-1",
        "symbol": "BTCUSDT",
        "side": "Buy",
        "order_type": "Limit",
        "qty": "0.001",
        "price": "60000",
        "filled_qty": "0.001",
        "status": "FILLED",
        "exchange_status": "Filled",
        "created_at": NOW,
        "updated_at": NOW,
    }
    values.update(changes)
    return ExchangeOrder.model_validate(values)


def child_order(**changes: object) -> ExchangeOrder:
    values = {
        "environment": "demo",
        "order_id": "child-1",
        "order_link_id": "",
        "symbol": "BTCUSDT",
        "side": "Sell",
        "order_type": "Market",
        "qty": "0.001",
        "filled_qty": "0",
        "status": "ACKNOWLEDGED",
        "exchange_status": "Untriggered",
        "stop_order_type": "BidirectionalTpslOrder",
        "order_filter": "tpslOrder",
        "take_profit": "61000",
        "stop_loss": "59000",
        "leaves_qty": "0.001",
        "created_at": NOW,
        "updated_at": NOW,
    }
    values.update(changes)
    return ExchangeOrder.model_validate(values)


def fill(*, exit_fill: bool = False, **changes: object) -> Fill:
    values = {
        "exec_id": "sell-1" if exit_fill else "buy-1",
        "environment": "demo",
        "order_id": "child-1" if exit_fill else "entry-1",
        "order_link_id": "" if exit_fill else "ol-entry-1",
        "symbol": "BTCUSDT",
        "side": "Sell" if exit_fill else "Buy",
        "price": "60000",
        "qty": "0.001",
        "fee": "0.06",
        "fee_asset": "USDT",
        "exchange_time": NOW,
        "observed_at": NOW,
    }
    values.update(changes)
    return Fill.model_validate(values)


class Rig:
    def __init__(self) -> None:
        self.trading = AsyncMock(spec=TradingService)
        self.reads = AsyncMock(spec=BybitTradingGateway)
        self.account = AsyncMock(spec=BybitAccountGateway)
        self.journal = AsyncMock(spec=TradingJournalRepository)
        self.entry = OrderJournal(
            intent=OrderIntent(
                intent_id="intent-1",
                environment="demo",
                order_link_id="ol-entry-1",
                request=request(),
                status=InternalOrderStatus.FILLED,
                created_at=NOW,
            ),
            order=entry_order(),
            fills=[fill()],
        )
        self.saved: ProtectionStatus | None = None
        self.journal.get_order_journal.return_value = self.entry
        self.journal.get_protection_status.side_effect = self.get_status
        self.journal.save_protection_status.side_effect = self.save_status
        self.reads.open_orders.return_value = [child_order()]
        self.reads.order_history.return_value = ([entry_order()], None)
        self.reads.executions.return_value = [fill()]
        self.account.balances.return_value = [AssetBalance(asset="BTC", free="1", locked="0")]
        self.trading.place_order.return_value = self.entry.intent
        self.trading.cancel_order.return_value = SubmissionAck(accepted=True)

    async def get_status(self, entry_id: str) -> ProtectionStatus | None:
        return self.saved

    async def save_status(self, status: ProtectionStatus, *, commit: bool = True) -> None:
        self.saved = status

    def manager(self, **kwargs: object) -> SpotExitManager:
        return SpotExitManager(
            self.trading,
            self.reads,
            self.account,
            self.journal,
            environment=kwargs.get("environment", "demo"),
            max_history_pages=kwargs.get("max_history_pages", 20),
            utc_now=lambda: NOW,
        )

    async def bind(self, ids: list[str] | None = None) -> ProtectionStatus:
        return await self.manager().bind_native_protection(
            "ol-entry-1",
            ids or ["child-1"],
            actor="demo-operator",
            evidence_reference="demo-evidence/native-attached-entry-1",
        )


class NativeRig(Rig):
    def __init__(self, symbol="ETHUSDT", *, scalp=False):
        super().__init__()
        base_asset = symbol.removesuffix("USDT")
        self.entry.intent.request = SpotOrderRequest(
            symbol=symbol,
            side="Buy",
            order_type="Limit" if scalp else "Market",
            price="2200" if scalp else None,
            time_in_force="IOC" if scalp else "GTC",
            qty="0.001",
            admission_guard=OrderAdmissionGuard(
                source="scalp_v1",
                signal_id="scalp-entry-1",
                valid_until=NOW + timedelta(seconds=10),
                entry_price="2200",
                stop_loss="2000",
                take_profit="2400",
                max_price_deviation_percent=".1",
            )
            if scalp
            else None,
        )
        self.entry.order = entry_order(
            symbol=symbol,
            order_type="Limit" if scalp else "Market",
            price="2200" if scalp else None,
        )
        self.entry.fills = [fill(symbol=symbol, fee="0.000001", fee_asset=base_asset)]
        self.stop = None
        self.journal.cancel_queued_native_stop = AsyncMock(return_value=False)
        self.journal.get_order_journal.side_effect = self.lookup
        self.trading.prepare_order.side_effect = self.prepare
        self.reads.open_orders.return_value = []
        self.reads.order_history.return_value = ([self.entry.order], None)
        self.reads.executions.return_value = list(self.entry.fills)
        self.account.balances.return_value = [AssetBalance(asset=base_asset, free="1", locked="0")]

    async def lookup(self, identifier):
        return self.entry if identifier == "ol-entry-1" else self.stop

    async def prepare(self, request, **kwargs):
        link = DemoNativeStopProtection.link("ol-entry-1")
        intent = OrderIntent(
            intent_id="stop-intent",
            environment="demo",
            order_link_id=link,
            request=request.model_copy(update={"order_link_id": link}),
            created_at=NOW,
        )
        self.stop = OrderJournal(intent=intent, order=None)
        return intent

    def native_manager(self, **kwargs):
        return DemoNativeStopProtection(
            self.trading,
            self.reads,
            self.account,
            self.journal,
            environment=kwargs.get("environment", "demo"),
            utc_now=lambda: NOW,
        )

    async def ensure(self):
        return await self.native_manager().ensure(
            "ol-entry-1",
            stop_price=Decimal("2000"),
            take_profit_price=Decimal("2400"),
            quantity_step=Decimal("0.00001"),
            reference_price=Decimal("2200"),
            actor="auto",
        )

    def native_order(self, **changes):
        return child_order(
            **{
                "symbol": self.entry.intent.request.symbol,
                "order_link_id": DemoNativeStopProtection.link("ol-entry-1"),
                "qty": "0.00099",
                "leaves_qty": "0.00099",
                "trigger_price": "2000",
                "take_profit": None,
                "stop_loss": None,
                "stop_order_type": "tpslOrder",
                **changes,
            }
        )


@pytest.mark.parametrize("symbol", ["BTCUSDT", "ETHUSDT"])
async def test_demo_native_stop_prepares_only_floor_owned_net_then_requires_rest(symbol):
    rig = NativeRig(symbol)
    pending = await rig.ensure()
    assert pending.state == ProtectionState.PENDING_CONFIRMATION
    prepared = rig.trading.prepare_order.call_args.args[0]
    assert prepared.symbol == symbol
    assert prepared.qty == Decimal("0.00099")  # base fee and dust excluded
    assert prepared.trigger_price == Decimal("2000")
    assert prepared.order_filter == OrderFilter.TP_SL
    rig.trading.place_order.assert_not_awaited()
    rig.reads.submit.assert_not_awaited()
    unconfirmed = await rig.ensure()
    assert unconfirmed.state == ProtectionState.UNPROTECTED
    rig.trading.prepare_order.assert_awaited_once()
    rig.reads.open_orders.return_value = [rig.native_order()]
    confirmed = await rig.native_manager().reconcile("ol-entry-1", quantity_step=Decimal("0.00001"))
    assert confirmed.state == ProtectionState.PROTECTED
    assert confirmed.association_verified
    assert confirmed.protected_qty == Decimal("0.00099")
    assert confirmed.protection_order_ids == ["child-1"]


@pytest.mark.parametrize("symbol", ["BTCUSDT", "ETHUSDT"])
async def test_demo_native_stop_cancel_ack_does_not_permit_second_seller(symbol):
    rig = NativeRig(symbol)
    await rig.ensure()
    rig.reads.open_orders.return_value = [rig.native_order()]
    result = await rig.native_manager().cancel_for_exit(
        "ol-entry-1",
        quantity_step=Decimal("0.00001"),
        actor="auto",
    )
    assert not result.can_place_exit
    assert result.remaining_qty == 0
    rig.trading.cancel_order.assert_awaited_once_with(
        symbol=symbol,
        actor="auto",
        order_link_id=DemoNativeStopProtection.link("ol-entry-1"),
        order_filter=OrderFilter.TP_SL,
        correlation_id=None,
    )
    rig.journal.save_exchange_order.assert_not_awaited()


@pytest.mark.parametrize("symbol", ["BTCUSDT", "ETHUSDT"])
async def test_demo_native_stop_confirmed_cancel_persists_facts_before_allocated_exit(symbol):
    rig = NativeRig(symbol)
    await rig.ensure()
    rig.reads.open_orders.side_effect = [
        [rig.native_order()],
        [rig.native_order(status="CANCELED", exchange_status="Deactivated")],
    ]
    result = await rig.native_manager().cancel_for_exit(
        "ol-entry-1",
        quantity_step=Decimal("0.00001"),
        actor="auto",
    )
    assert result.can_place_exit
    assert result.remaining_qty == Decimal("0.00099")
    assert rig.saved.protection_order_ids == ["child-1"]
    saved = rig.journal.save_exchange_order.call_args.args[0]
    assert saved.symbol == symbol
    assert saved.exchange_status == "Deactivated" and saved.order_filter == OrderFilter.TP_SL
    rig.journal.update_intent_status.assert_awaited_once()


@pytest.mark.parametrize(
    ("changes", "can_exit"),
    [
        ({}, True),
        ({"order_id": "unknown-child"}, False),
        ({"order_link_id": "unknown-link"}, False),
        ({"order_filter": "Order"}, False),
        ({"trigger_price": "2100"}, False),
        ({"filled_qty": "0.00040"}, False),
        ({"status": "ACKNOWLEDGED", "exchange_status": "Untriggered"}, False),
    ],
)
async def test_demo_native_stop_resolves_terminal_order_omitted_from_general_history(
    changes, can_exit
):
    rig = NativeRig()
    await rig.ensure()
    rig.reads.open_orders.side_effect = [[rig.native_order()], []]
    terminal = {"status": "CANCELED", "exchange_status": "Deactivated", **changes}
    exact = AsyncMock(return_value=rig.native_order(**terminal))
    rig.reads.read_order_by_id = exact

    cancellation = await rig.native_manager().cancel_for_exit(
        "ol-entry-1", quantity_step=Decimal("0.00001"), actor="auto"
    )

    assert cancellation.can_place_exit is can_exit
    rig.trading.cancel_order.assert_awaited_once()
    exact.assert_awaited_once_with(
        "ETHUSDT", order_id="child-1", order_filter=OrderFilter.TP_SL, terminal_status=None
    )
    if can_exit:
        assert cancellation.remaining_qty == Decimal("0.00099")
        assert rig.journal.save_exchange_order.call_args.args[0].exchange_status == "Deactivated"
    else:
        rig.journal.save_exchange_order.assert_not_awaited()


@pytest.mark.parametrize("symbol", ["BTCUSDT", "ETHUSDT"])
@pytest.mark.parametrize("source", ["persisted_request", "exchange_order"])
async def test_native_stop_rejects_the_other_allowlisted_symbol(symbol, source):
    rig = NativeRig(symbol)
    await rig.ensure()
    other = "ETHUSDT" if symbol == "BTCUSDT" else "BTCUSDT"
    if source == "persisted_request":
        rig.stop.intent.request = rig.stop.intent.request.model_copy(update={"symbol": other})
        with pytest.raises(DomainValidationError):
            await rig.ensure()
    else:
        rig.reads.open_orders.return_value = [rig.native_order(symbol=other)]
    result = await rig.native_manager().cancel_for_exit(
        "ol-entry-1", quantity_step=Decimal("0.00001"), actor="auto"
    )
    assert not result.can_place_exit
    rig.trading.cancel_order.assert_not_awaited()
    rig.trading.prepare_order.assert_awaited_once()


async def test_native_stop_keeps_symbols_outside_the_scalp_watchlist_disabled():
    rig = NativeRig("DOGEUSDT", scalp=True)
    with pytest.raises(DomainValidationError):
        await rig.ensure()
    rig.trading.prepare_order.assert_not_awaited()


@pytest.mark.parametrize("symbol", ["SOLUSDT", "XRPUSDT", "ADAUSDT", "LINKUSDT"])
async def test_new_native_stop_symbol_requires_admitted_scalp_entry(symbol):
    manual = NativeRig(symbol)
    with pytest.raises(DomainValidationError, match="requires an admitted scalp entry"):
        await manual.ensure()
    manual.trading.prepare_order.assert_not_awaited()

    scalp = NativeRig(symbol, scalp=True)
    assert (await scalp.ensure()).state == ProtectionState.PENDING_CONFIRMATION
    prepared = scalp.trading.prepare_order.call_args.args[0]
    assert prepared.symbol == symbol and prepared.order_filter == OrderFilter.TP_SL


async def test_demo_native_stop_recovers_prepare_before_projection_crash_without_create():
    rig = NativeRig()
    await rig.ensure()
    rig.saved = None  # atomic intent/allocation survived; protection projection did not
    rig.reads.open_orders.return_value = [rig.native_order()]
    recovered = await rig.ensure()
    assert recovered.state == ProtectionState.PROTECTED
    assert recovered.evidence_reference == DemoNativeStopProtection.provenance("ol-entry-1")
    rig.trading.prepare_order.assert_awaited_once()


@pytest.mark.parametrize(
    "reference", ["2500", "1900", "0"], ids=["tp-crossed", "sl-crossed", "stale"]
)
async def test_existing_native_stop_recovers_provenance_and_cancels_after_price_crossing(reference):
    rig = NativeRig()
    await rig.ensure()
    rig.saved = None  # process died after atomic prepare but before protection projection
    rig.reads.open_orders.return_value = [rig.native_order()]
    recovered = await rig.native_manager().ensure(
        "ol-entry-1",
        stop_price=Decimal("2000"),
        take_profit_price=Decimal("2400"),
        quantity_step=Decimal("0.00001"),
        reference_price=Decimal(reference),
        actor="auto",
    )
    assert recovered.state == ProtectionState.PROTECTED
    assert recovered.evidence_reference == DemoNativeStopProtection.provenance("ol-entry-1")
    rig.reads.open_orders.side_effect = [
        [rig.native_order()],
        [rig.native_order(status="CANCELED", exchange_status="Deactivated")],
    ]
    cancellation = await rig.native_manager().cancel_for_exit(
        "ol-entry-1",
        quantity_step=Decimal("0.00001"),
        actor="auto",
    )
    assert cancellation.can_place_exit
    assert cancellation.remaining_qty == Decimal("0.00099")
    assert rig.saved.protection_order_ids == ["child-1"]
    rig.trading.prepare_order.assert_awaited_once()
    rig.reads.submit.assert_not_awaited()


@pytest.mark.parametrize("reference", ["2500", "1900", "0"])
async def test_new_native_stop_still_refuses_crossed_or_missing_current_price(reference):
    rig = NativeRig()
    with pytest.raises(DomainValidationError):
        await rig.native_manager().ensure(
            "ol-entry-1",
            stop_price=Decimal("2000"),
            take_profit_price=Decimal("2400"),
            quantity_step=Decimal("0.00001"),
            reference_price=Decimal(reference),
            actor="auto",
        )
    rig.trading.prepare_order.assert_not_awaited()
    rig.reads.submit.assert_not_awaited()


async def test_demo_native_stop_rejected_cancel_reads_terminal_facts_before_selling():
    rig = NativeRig()
    await rig.ensure()
    rig.trading.cancel_order.side_effect = RepositoryError("cancel outcome unknown")
    rig.reads.open_orders.side_effect = [
        [rig.native_order()],
        [rig.native_order(status="CANCELED", exchange_status="Deactivated")],
    ]
    decision = await rig.native_manager().cancel_for_exit(
        "ol-entry-1",
        quantity_step=Decimal("0.00001"),
        actor="auto",
    )
    assert decision.can_place_exit
    rig.journal.save_exchange_order.assert_awaited_once()


async def test_demo_native_stop_unknown_create_is_never_reprepared_or_assumed_safe():
    rig = NativeRig()
    await rig.ensure()
    rig.stop.intent.status = InternalOrderStatus.UNKNOWN_SUBMISSION
    result = await rig.ensure()
    assert result.state == ProtectionState.UNPROTECTED
    rig.trading.prepare_order.assert_awaited_once()


async def test_native_stop_refresh_before_claim_preserves_pending_without_protection():
    rig = NativeRig()
    await rig.ensure()
    rig.journal.native_stop_submission_state = AsyncMock(return_value="queued")
    pending = await rig.native_manager().reconcile("ol-entry-1", quantity_step=Decimal("0.00001"))
    assert pending.state == ProtectionState.PENDING_CONFIRMATION
    assert not pending.association_verified
    assert pending.protected_qty == 0
    assert pending.protection_order_ids == []
    rig.trading.prepare_order.assert_awaited_once()
    rig.trading.cancel_order.assert_not_awaited()


async def test_exact_local_cancel_before_claim_allows_only_owned_floor_remaining():
    rig = NativeRig()
    await rig.ensure()
    rig.journal.native_stop_submission_state = AsyncMock(return_value="cancelled")
    result = await rig.native_manager().cancel_for_exit(
        "ol-entry-1", quantity_step=Decimal("0.00001"), actor="auto"
    )
    assert result.can_place_exit
    assert result.remaining_qty == Decimal("0.00099")
    assert result.entry_qty == Decimal("0.000999")
    assert result.stop_exited_qty == 0
    assert result.stop_order_id is None
    assert rig.saved.state == ProtectionState.UNPROTECTED
    assert not rig.saved.association_verified
    rig.trading.cancel_order.assert_not_awaited()
    rig.trading.prepare_order.assert_awaited_once()


async def test_exit_required_automatically_fences_a_never_claimed_stop_before_replacing_it():
    rig = NativeRig()
    await rig.ensure()
    rig.journal.native_stop_submission_state = AsyncMock(return_value="queued")

    async def fence(*args, **kwargs):
        rig.journal.native_stop_submission_state.return_value = "cancelled"
        return True

    rig.journal.cancel_queued_native_stop.side_effect = fence
    result = await rig.native_manager().cancel_for_exit(
        "ol-entry-1", quantity_step=Decimal("0.00001"), actor="auto"
    )
    assert result.can_place_exit and result.remaining_qty == Decimal("0.00099")
    rig.journal.cancel_queued_native_stop.assert_awaited_once_with(
        "ol-entry-1", actor="auto", now=NOW
    )
    rig.trading.cancel_order.assert_not_awaited()
    rig.trading.prepare_order.assert_awaited_once()


@pytest.mark.parametrize("proof", [None, "queued"])
async def test_empty_rest_without_exact_local_cancel_proof_never_allows_exit(proof):
    rig = NativeRig()
    await rig.ensure()
    rig.journal.native_stop_submission_state = AsyncMock(return_value=proof)
    result = await rig.native_manager().cancel_for_exit(
        "ol-entry-1", quantity_step=Decimal("0.00001"), actor="auto"
    )
    assert not result.can_place_exit
    assert result.remaining_qty == 0
    rig.trading.cancel_order.assert_not_awaited()


@pytest.mark.parametrize(
    "change", ["proof_changed", "incomplete_entry", "wallet_short", "rest_order"]
)
async def test_local_cancel_proof_does_not_override_incomplete_or_contradicting_facts(change):
    rig = NativeRig()
    await rig.ensure()
    rig.journal.native_stop_submission_state = AsyncMock(return_value="cancelled")
    if change == "proof_changed":
        rig.journal.native_stop_submission_state.side_effect = ["cancelled", "cancelled", None]
    elif change == "incomplete_entry":
        rig.entry.order = rig.entry.order.model_copy(update={"filled_qty": Decimal("0.002")})
    elif change == "wallet_short":
        rig.account.balances.return_value = [AssetBalance(asset="ETH", free="0", locked="0")]
    else:
        rig.reads.open_orders.return_value = [rig.native_order()]
    result = await rig.native_manager().cancel_for_exit(
        "ol-entry-1", quantity_step=Decimal("0.00001"), actor="auto"
    )
    assert not result.can_place_exit
    rig.trading.prepare_order.assert_awaited_once()


async def test_demo_native_stop_rejects_entry_that_already_has_attached_exits():
    rig = NativeRig()
    rig.entry.intent.request = request(symbol="ETHUSDT")
    with pytest.raises(DomainValidationError):
        await rig.ensure()
    rig.trading.prepare_order.assert_not_awaited()


async def test_demo_native_stop_trigger_race_subtracts_confirmed_sell_and_base_fee():
    rig = NativeRig()
    await rig.ensure()
    rig.reads.open_orders.side_effect = [
        [rig.native_order()],
        [
            rig.native_order(
                status="FILLED",
                exchange_status="Filled",
                filled_qty="0.00099",
                leaves_qty="0",
            )
        ],
    ]
    rig.reads.executions.side_effect = [
        rig.entry.fills,
        [
            *rig.entry.fills,
            fill(
                exit_fill=True,
                symbol="ETHUSDT",
                qty="0.00099",
                fee="0",
                fee_asset="USDT",
            ),
        ],
    ]
    result = await rig.native_manager().cancel_for_exit(
        "ol-entry-1",
        quantity_step=Decimal("0.00001"),
        actor="auto",
    )
    assert not result.can_place_exit
    assert result.stop_exited_qty == Decimal("0.00099")
    assert result.remaining_qty == 0  # only 0.000009 dust remains
    rig.trading.prepare_order.assert_awaited_once()


async def test_demo_native_stop_active_partial_trigger_never_cancels_or_replaces_seller():
    rig = NativeRig()
    await rig.ensure()
    rig.reads.open_orders.return_value = [
        rig.native_order(
            status="PARTIALLY_FILLED",
            exchange_status="PartiallyFilled",
            filled_qty="0.0004",
        )
    ]
    rig.reads.executions.return_value = [
        *rig.entry.fills,
        fill(
            exit_fill=True,
            symbol="ETHUSDT",
            qty="0.0004",
            fee="0",
            fee_asset="USDT",
        ),
    ]
    result = await rig.native_manager().cancel_for_exit(
        "ol-entry-1",
        quantity_step=Decimal("0.00001"),
        actor="auto",
    )
    assert not result.can_place_exit
    rig.trading.cancel_order.assert_not_awaited()


@pytest.mark.parametrize(
    "change",
    [
        {"order_link_id": "foreign-stop"},
        {"trigger_price": "1999"},
        {"qty": "0.001"},
        {"stop_order_type": ""},
        {"side": "Buy"},
    ],
)
async def test_demo_native_stop_requires_exact_owned_rest_shape(change):
    rig = NativeRig()
    await rig.ensure()
    rig.reads.open_orders.return_value = [rig.native_order(**change)]
    status = await rig.native_manager().reconcile("ol-entry-1", quantity_step=Decimal("0.00001"))
    assert status.state == ProtectionState.UNPROTECTED
    assert not status.association_verified


def test_demo_native_stop_live_constructor_is_blocked():
    with pytest.raises(DomainValidationError):
        NativeRig().native_manager(environment="live")


@pytest.fixture
def rig() -> Rig:
    return Rig()


async def test_limit_entry_runs_through_trading_service_and_ack_is_not_protection(rig: Rig) -> None:
    result = await rig.manager().place_limit_entry(
        request(),
        actor="operator",
        idempotency_key="entry-1",
    )
    assert result.order_link_id == "ol-entry-1"
    assert rig.saved.state == ProtectionState.PENDING_CONFIRMATION
    assert rig.saved.protected_qty == 0
    rig.trading.place_order.assert_awaited_once()
    rig.reads.submit.assert_not_awaited()


@pytest.mark.parametrize(
    "changes",
    [
        {"side": "Sell"},
        {"order_type": "Market", "price": None},
        {"stop_loss": None},
        {"stop_loss": "60000"},
        {"take_profit": "59000"},
        {"sl_order_type": None},
        {"tp_order_type": None},
        {"qty": "0"},
    ],
)
async def test_invalid_native_entry_never_submits(rig: Rig, changes: dict[str, object]) -> None:
    with pytest.raises(DomainValidationError) as error:
        await rig.manager().place_limit_entry(request(**changes), actor="op", idempotency_key="x")
    assert error.value.status_code == 422
    rig.trading.place_order.assert_not_awaited()


async def test_limit_entry_replay_preserves_confirmed_protection(rig: Rig) -> None:
    protected = await rig.bind()
    await rig.manager().place_limit_entry(request(), actor="op", idempotency_key="entry-1")
    assert rig.saved == protected


async def test_attached_fields_and_matching_prices_do_not_prove_child_association(rig: Rig) -> None:
    status = await rig.manager().reconcile_protection("ol-entry-1")
    assert status.state == ProtectionState.UNPROTECTED
    assert status.entry_qty == QTY
    assert "association" in status.detail
    rig.reads.submit.assert_not_awaited()
    rig.trading.cancel_order.assert_not_awaited()


async def test_market_post_fill_is_unprotected_and_does_not_create_two_sells(rig: Rig) -> None:
    rig.entry.intent.request = request(
        order_type="Market", price=None, stop_loss=None, take_profit=None
    )
    status = await rig.manager().protect_entry("ol-entry-1", Decimal("59000"), Decimal("61000"))
    assert status.state == ProtectionState.UNPROTECTED
    assert status.entry_qty == QTY
    assert status.protection_order_ids == []
    rig.trading.place_order.assert_not_awaited()
    rig.reads.submit.assert_not_awaited()


async def test_native_child_requires_actual_api_facts_and_persists_association(rig: Rig) -> None:
    status = await rig.bind()
    assert status.state == ProtectionState.PROTECTED
    assert status.protected_qty == QTY
    assert status.association_verified
    assert status.evidence_reference
    rig.journal.save_protection_status.assert_awaited_once()
    assert rig.journal.save_protection_status.await_args.kwargs == {"commit": False}
    rig.journal.record_audit_entry.assert_awaited_once()


@pytest.mark.parametrize(
    "changes",
    [
        {"stop_loss": "58000"},
        {"take_profit": "62000"},
        {"side": "Buy"},
        {"stop_order_type": "tpslOrder"},
        {"stop_order_type": None},
        {"qty": "0.002", "leaves_qty": "0.002"},
        {"qty": "0.002", "leaves_qty": "0.001"},
        {"exchange_status": "Triggered"},
        {"exchange_status": None},
        {"oco_trigger_by": "OcoTriggerByTp"},
        {"order_type": "Limit", "price": "59000"},
    ],
)
async def test_binding_rejects_false_or_ambiguous_native_child(
    rig: Rig,
    changes: dict[str, object],
) -> None:
    rig.reads.open_orders.return_value = [child_order(**changes)]
    status = await rig.bind()
    assert status.state == ProtectionState.UNPROTECTED
    assert not status.association_verified
    rig.reads.submit.assert_not_awaited()


async def test_two_independent_exits_do_not_count_as_native_oco(rig: Rig) -> None:
    rig.reads.open_orders.return_value = [
        child_order(order_id="tp", stop_order_type="TakeProfit", trigger_price="61000"),
        child_order(order_id="sl", stop_order_type="StopLoss", trigger_price="59000"),
    ]
    status = await rig.bind(["tp", "sl"])
    assert status.state == ProtectionState.UNPROTECTED
    assert not status.association_verified


async def test_partial_entry_and_base_commission_use_actual_net_quantity(rig: Rig) -> None:
    partial = entry_order(filled_qty="0.0004", status="PARTIALLY_FILLED")
    bought = fill(qty="0.0004", fee="0.0000004", fee_asset="BTC")
    rig.entry.order = partial
    rig.entry.fills = [bought]
    rig.reads.order_history.return_value = ([partial], None)
    rig.reads.executions.return_value = [bought, bought]
    rig.reads.open_orders.return_value = [child_order(qty="0.0003996", leaves_qty="0.0003996")]
    status = await rig.bind()
    assert status.state == ProtectionState.PROTECTED
    assert status.entry_qty == Decimal("0.0003996")
    assert status.protected_qty == status.entry_qty


async def test_partial_cancel_keeps_protection_for_executed_amount(rig: Rig) -> None:
    partial = entry_order(
        filled_qty="0.0004", status="CANCELED", exchange_status="PartiallyFilledCanceled"
    )
    rig.entry.order = partial
    rig.entry.fills = [fill(qty="0.0004")]
    rig.reads.order_history.return_value = ([partial], None)
    rig.reads.executions.return_value = rig.entry.fills
    rig.reads.open_orders.return_value = [child_order(qty="0.0004", leaves_qty="0.0004")]
    assert (await rig.bind()).protected_qty == Decimal("0.0004")


async def test_single_attached_stop_does_not_need_second_sell(rig: Rig) -> None:
    rig.entry.intent.request = request(take_profit=None, tp_order_type=None)
    rig.reads.open_orders.return_value = [
        child_order(
            stop_order_type="tpslOrder",
            trigger_price="59000",
            take_profit=None,
            stop_loss=None,
        )
    ]
    assert (await rig.bind()).state == ProtectionState.PROTECTED
    rig.trading.place_order.assert_not_awaited()


@pytest.mark.parametrize("mode", ["paper", "live"])
async def test_binding_is_explicitly_disabled_outside_demo_testnet(
    rig: Rig, mode: TradingEnvironment
) -> None:
    with pytest.raises(DomainValidationError):
        await rig.manager(environment=mode).bind_native_protection(
            "ol-entry-1",
            ["child-1"],
            actor="op",
            evidence_reference="evidence",
        )
    rig.reads.open_orders.assert_not_awaited()


async def test_binding_cannot_forget_existing_exit_ids(rig: Rig) -> None:
    await rig.bind()
    with pytest.raises(DomainValidationError):
        await rig.bind(["different-child"])


@pytest.mark.parametrize("trigger", ["OcoTriggerByTp", "OcoTriggerBySl"])
async def test_trigger_cancels_conflicting_native_exit_and_entry_remainder_then_rereads(
    rig: Rig,
    trigger: str,
) -> None:
    await rig.bind()
    rig.saved = rig.saved.model_copy(update={"protection_order_ids": ["child-1", "child-conflict"]})
    active_entry = entry_order(
        qty="0.002", status="PARTIALLY_FILLED", exchange_status="PartiallyFilled"
    )
    triggered = child_order(
        filled_qty="0.001",
        leaves_qty="0",
        status="FILLED",
        exchange_status="Filled",
        oco_trigger_by=trigger,
    )
    conflict = child_order(order_id="child-conflict")
    canceled_entry = active_entry.model_copy(update={"status": InternalOrderStatus.CANCELED})
    canceled_conflict = conflict.model_copy(update={"status": InternalOrderStatus.CANCELED})
    rig.entry.order = active_entry
    rig.reads.open_orders.side_effect = [[active_entry, conflict], []]
    rig.reads.order_history.side_effect = [
        ([triggered], None),
        ([triggered, canceled_entry, canceled_conflict], None),
    ]
    rig.reads.executions.return_value = [fill(), fill(exit_fill=True), fill(exit_fill=True)]
    status = await rig.manager().reconcile_protection("ol-entry-1")
    assert status.state == ProtectionState.PROTECTED
    assert status.entry_qty == status.exited_qty == QTY
    assert status.protected_qty == 0
    assert {call.kwargs["order_id"] for call in rig.trading.cancel_order.await_args_list} == {
        "entry-1",
        "child-conflict",
    }
    assert {
        call.kwargs["order_id"]: call.kwargs["order_filter"]
        for call in rig.trading.cancel_order.await_args_list
    } == {"entry-1": OrderFilter.ORDER, "child-conflict": OrderFilter.TP_SL}
    rig.reads.submit.assert_not_awaited()
    rig.trading.place_order.assert_not_awaited()


async def test_cancel_ack_does_not_prove_conflict_is_canceled(rig: Rig) -> None:
    await rig.bind()
    rig.reads.open_orders.return_value = [child_order()]
    rig.reads.order_history.return_value = ([entry_order(status="CANCELED", filled_qty="0")], None)
    rig.entry.order = entry_order(status="CANCELED", filled_qty="0")
    rig.entry.fills = []
    rig.reads.executions.return_value = []
    rig.saved = rig.saved.model_copy(update={"entry_qty": Decimal(0)})
    status = await rig.manager().reconcile_protection("ol-entry-1")
    assert status.state == ProtectionState.UNPROTECTED
    assert "cancellation" in status.detail
    rig.trading.cancel_order.assert_awaited_once()


async def test_native_cancel_without_verified_filter_keeps_gate_closed(rig: Rig) -> None:
    await rig.bind()
    rig.entry.order = entry_order(status="CANCELED", filled_qty="0")
    rig.entry.fills = []
    rig.reads.order_history.return_value = ([rig.entry.order], None)
    rig.reads.executions.return_value = []
    rig.reads.open_orders.return_value = [child_order(order_filter=None)]
    rig.saved = rig.saved.model_copy(update={"entry_qty": Decimal(0)})
    status = await rig.manager().reconcile_protection("ol-entry-1")
    assert status.state == ProtectionState.UNPROTECTED
    assert "filter is unverified" in status.detail
    rig.trading.cancel_order.assert_not_awaited()


@pytest.mark.parametrize("bad_field", [None, "tp_limit_price", "sl_limit_price"])
async def test_native_dual_limit_requires_both_exact_limit_prices(rig: Rig, bad_field) -> None:
    rig.entry.intent.request = request(
        sl_order_type="Limit",
        tp_order_type="Limit",
        sl_limit_price="58900",
        tp_limit_price="60900",
    )
    changes = {"order_type": "Limit", "tp_limit_price": "60900", "sl_limit_price": "58900"}
    if bad_field is not None:
        changes[bad_field] = "1"
    rig.reads.open_orders.return_value = [child_order(**changes)]
    status = await rig.bind()
    assert status.state == (
        ProtectionState.PROTECTED if bad_field is None else ProtectionState.UNPROTECTED
    )
    rig.trading.place_order.assert_not_awaited()


async def test_missing_child_after_cancel_ack_is_not_terminal_proof(rig: Rig) -> None:
    await rig.bind()
    trigger = child_order(exchange_status="Triggered")
    conflict = child_order(order_id="child-conflict")
    rig.saved = rig.saved.model_copy(update={"protection_order_ids": ["child-1", "child-conflict"]})
    rig.reads.open_orders.side_effect = [[trigger, conflict], [trigger]]
    status = await rig.manager().reconcile_protection("ol-entry-1")
    assert status.state == ProtectionState.UNPROTECTED
    assert "cancellation" in status.detail


async def test_partial_exit_never_replaces_remaining_volume_with_another_sell(rig: Rig) -> None:
    await rig.bind()
    rig.reads.open_orders.return_value = [
        child_order(
            exchange_status="PartiallyFilled",
            status="PARTIALLY_FILLED",
            filled_qty="0.0004",
            leaves_qty="0.0006",
        )
    ]
    rig.reads.executions.return_value = [fill(), fill(exit_fill=True, qty="0.0004")]
    status = await rig.manager().reconcile_protection("ol-entry-1")
    assert status.state == ProtectionState.UNPROTECTED
    assert status.exited_qty == Decimal("0.0004")
    rig.trading.place_order.assert_not_awaited()


async def test_new_entry_fill_invalidates_previous_partial_protection(rig: Rig) -> None:
    await rig.bind()
    rig.reads.order_history.return_value = ([entry_order(qty="0.002", filled_qty="0.002")], None)
    rig.reads.executions.return_value = [fill(), fill(exec_id="buy-2")]
    status = await rig.manager().reconcile_protection("ol-entry-1")
    assert status.state == ProtectionState.UNPROTECTED
    assert status.entry_qty == Decimal("0.002")


async def test_missing_fills_are_not_inferred_from_order_filled_status(rig: Rig) -> None:
    rig.entry.fills = []
    rig.reads.executions.return_value = []
    status = await rig.bind()
    assert status.state == ProtectionState.UNPROTECTED
    assert status.entry_qty == QTY


async def test_overfilled_exit_blocks_even_when_exchange_reports_terminal(rig: Rig) -> None:
    await rig.bind()
    rig.reads.open_orders.return_value = []
    rig.reads.order_history.return_value = (
        [
            entry_order(),
            child_order(
                filled_qty="0.002",
                qty="0.002",
                leaves_qty="0",
                status="FILLED",
                exchange_status="Filled",
            ),
        ],
        None,
    )
    rig.reads.executions.return_value = [fill(), fill(exit_fill=True, qty="0.002")]
    status = await rig.manager().reconcile_protection("ol-entry-1")
    assert status.state == ProtectionState.UNPROTECTED
    assert status.exited_qty > status.entry_qty


async def test_restart_reloads_binding_and_rechecks_actual_child(rig: Rig) -> None:
    await rig.bind()
    restarted = rig.manager()
    status = await restarted.reconcile_protection("ol-entry-1")
    assert status.state == ProtectionState.PROTECTED
    rig.reads.open_orders.return_value = []
    assert (await restarted.reconcile_protection("ol-entry-1")).state == ProtectionState.UNPROTECTED


@pytest.mark.parametrize("source", ["orders", "wallet"])
async def test_read_failure_is_durable_unprotected_without_auto_liquidation(
    rig: Rig, source: str
) -> None:
    await rig.bind()
    if source == "orders":
        rig.reads.open_orders.side_effect = DomainValidationError("unavailable")
    else:
        rig.account.balances.side_effect = DomainValidationError("unavailable")
    status = await rig.manager().reconcile_protection("ol-entry-1")
    assert status.state == ProtectionState.UNPROTECTED
    rig.trading.place_order.assert_not_awaited()


async def test_wrong_environment_is_never_accepted_as_protection(rig: Rig) -> None:
    rig.reads.open_orders.return_value = [child_order(environment="live")]
    assert (await rig.bind()).state == ProtectionState.UNPROTECTED


async def test_wallet_must_cover_net_position(rig: Rig) -> None:
    rig.account.balances.return_value = [AssetBalance(asset="BTC", free="0.0001", locked="0")]
    assert (await rig.bind()).state == ProtectionState.UNPROTECTED


async def test_order_history_is_fully_paged_before_claiming_protection(rig: Rig) -> None:
    rig.reads.order_history.side_effect = [([], "page2"), ([entry_order()], None)]
    assert (await rig.bind()).state == ProtectionState.PROTECTED
    assert rig.reads.order_history.await_count == 2


async def test_incomplete_history_fails_closed(rig: Rig) -> None:
    rig.reads.order_history.return_value = ([], "repeat")
    assert (await rig.bind()).state == ProtectionState.UNPROTECTED


async def test_unfilled_canceled_entry_is_flat_without_fabricated_exit(rig: Rig) -> None:
    canceled = entry_order(filled_qty="0", status="CANCELED", exchange_status="Cancelled")
    rig.entry.order = canceled
    rig.entry.fills = []
    rig.reads.open_orders.return_value = []
    rig.reads.order_history.return_value = ([canceled], None)
    rig.reads.executions.return_value = []
    status = await rig.manager().reconcile_protection("ol-entry-1")
    assert status.state == ProtectionState.PROTECTED
    assert status.entry_qty == status.exited_qty == 0
    rig.trading.place_order.assert_not_awaited()


async def test_repository_failure_propagates_without_fake_success(rig: Rig) -> None:
    rig.journal.save_protection_status.side_effect = RepositoryError("database unavailable")
    with pytest.raises(RepositoryError):
        await rig.bind()
    rig.journal.record_audit_entry.assert_not_awaited()


async def test_audit_uses_newer_saved_state_when_stale_status_is_ignored(rig: Rig) -> None:
    newer = ProtectionStatus(
        entry_id="ol-entry-1",
        environment="demo",
        state=ProtectionState.UNPROTECTED,
        entry_qty=QTY,
        detail="newer failure",
        checked_at=NOW + timedelta(seconds=1),
    )
    rig.saved = newer
    rig.journal.save_protection_status.side_effect = None
    result = await rig.bind()
    assert result == newer
    assert rig.journal.record_audit_entry.await_args.kwargs["payload"]["state"] == "UNPROTECTED"


async def test_unknown_entry_and_non_buy_fail_before_exchange_access(rig: Rig) -> None:
    rig.journal.get_order_journal.return_value = None
    with pytest.raises(NotFoundError) as error:
        await rig.manager().reconcile_protection("unknown")
    assert error.value.status_code == 404
    rig.reads.open_orders.assert_not_awaited()


async def test_legacy_entry_environment_cannot_be_confirmed_as_demo(rig: Rig) -> None:
    rig.entry.intent.environment = None
    with pytest.raises(DomainValidationError) as error:
        await rig.bind()
    assert error.value.status_code == 422
    rig.reads.open_orders.assert_not_awaited()


async def test_conflicting_duplicate_execution_is_not_silently_deduplicated(rig: Rig) -> None:
    rig.reads.executions.return_value = [fill(fee="0.000001", fee_asset="BTC")]
    status = await rig.bind()
    assert status.state == ProtectionState.UNPROTECTED
    assert not status.association_verified


async def test_late_entry_fill_during_cancel_is_retained_without_second_sell(rig: Rig) -> None:
    await rig.bind()
    rig.saved = rig.saved.model_copy(update={"protection_order_ids": ["child-1", "child-conflict"]})
    active = entry_order(qty="0.002", status="PARTIALLY_FILLED", exchange_status="PartiallyFilled")
    late = active.model_copy(
        update={
            "filled_qty": Decimal("0.0015"),
            "status": InternalOrderStatus.CANCELED,
            "exchange_status": "PartiallyFilledCanceled",
        }
    )
    winner = child_order(
        filled_qty="0.001", leaves_qty="0", status="FILLED", exchange_status="Filled"
    )
    conflict = child_order(order_id="child-conflict")
    rig.entry.order = active
    rig.reads.open_orders.side_effect = [[active, conflict], []]
    rig.reads.order_history.side_effect = [
        ([winner], None),
        (
            [winner, late, conflict.model_copy(update={"status": InternalOrderStatus.CANCELED})],
            None,
        ),
    ]
    rig.reads.executions.side_effect = [
        [fill(), fill(exit_fill=True)],
        [fill(), fill(exec_id="late-buy", qty="0.0005"), fill(exit_fill=True)],
    ]
    status = await rig.manager().reconcile_protection("ol-entry-1")
    assert status.state == ProtectionState.UNPROTECTED
    assert status.entry_qty == Decimal("0.0015")
    assert status.exited_qty == QTY
    assert rig.trading.cancel_order.await_count == 2
    rig.trading.place_order.assert_not_awaited()
    rig.reads.submit.assert_not_awaited()


async def test_missing_exit_fills_do_not_prevent_scoped_conflict_cancellation(rig: Rig) -> None:
    await rig.bind()
    rig.saved = rig.saved.model_copy(update={"protection_order_ids": ["child-1", "child-conflict"]})
    winner = child_order(
        filled_qty="0.0004",
        leaves_qty="0.0006",
        status="PARTIALLY_FILLED",
        exchange_status="PartiallyFilled",
    )
    conflict = child_order(order_id="child-conflict")
    rig.reads.open_orders.side_effect = [[winner, conflict], [winner]]
    rig.reads.order_history.side_effect = [
        ([entry_order()], None),
        (
            [entry_order(), conflict.model_copy(update={"status": InternalOrderStatus.CANCELED})],
            None,
        ),
    ]
    status = await rig.manager().reconcile_protection("ol-entry-1")
    assert status.state == ProtectionState.UNPROTECTED
    rig.trading.cancel_order.assert_awaited_once()


async def test_slow_check_preserves_observation_time_instead_of_newer_save_time(rig: Rig) -> None:
    times = iter([NOW, NOW + timedelta(seconds=1), NOW + timedelta(seconds=10)])
    manager = SpotExitManager(
        rig.trading,
        rig.reads,
        rig.account,
        rig.journal,
        environment="demo",
        utc_now=lambda: next(times),
    )
    status = await manager.bind_native_protection(
        "ol-entry-1",
        ["child-1"],
        actor="demo-op",
        evidence_reference="demo/capture",
    )
    assert status.checked_at == NOW + timedelta(seconds=1)
    assert rig.journal.record_audit_entry.await_args.kwargs["created_at"] == (
        NOW + timedelta(seconds=10)
    )
