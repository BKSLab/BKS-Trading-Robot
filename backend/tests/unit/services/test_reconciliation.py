"""ReconciliationService tests (T2.7): fault-приёмка спеки §8/§12.

Фейки портов вместо адаптеров: потеря ACK после фактической отправки, рестарт
между записью intent и POST, reorder/dup событий, частичное исполнение и
отмена входа с исполненным объёмом — без двойных ордеров и с восстановимым
состоянием.
"""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest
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
from src.exceptions import (
    AppError,
    DomainValidationError,
    DuplicateOrderIntentError,
    RepositoryError,
)
from src.services.ports.trading import OrderJournal
from src.services.trading.lifecycle import OrderLifecycleService
from src.services.trading.reconciliation import ReconciliationService

NOW = datetime(2026, 11, 1, 12, 0, 0, tzinfo=UTC)
SYMBOLS = ("BTCUSDT",)


def _intent(
    order_link_id: str = "ol-1",
    *,
    status: InternalOrderStatus = InternalOrderStatus.UNKNOWN_SUBMISSION,
    side: OrderSide = OrderSide.BUY,
    qty: Decimal = Decimal("0.001"),
) -> OrderIntent:
    return OrderIntent(
        intent_id=f"intent-{order_link_id}",
        order_link_id=order_link_id,
        request=SpotOrderRequest(
            symbol="BTCUSDT",
            side=side,
            order_type=OrderType.LIMIT,
            qty=qty,
            price=Decimal("60000"),
        ),
        status=status,
        correlation_id="corr-1",
        created_at=NOW,
    )


def _order(
    order_link_id: str = "ol-1",
    *,
    order_id: str = "ord-1",
    status: InternalOrderStatus = InternalOrderStatus.ACKNOWLEDGED,
    side: OrderSide = OrderSide.BUY,
    qty: Decimal = Decimal("0.001"),
    filled_qty: Decimal = Decimal(0),
    avg_fill_price: Decimal | None = None,
) -> ExchangeOrder:
    return ExchangeOrder(
        order_id=order_id,
        order_link_id=order_link_id,
        symbol="BTCUSDT",
        side=side,
        order_type=OrderType.LIMIT,
        qty=qty,
        price=Decimal("60000"),
        filled_qty=filled_qty,
        avg_fill_price=avg_fill_price,
        status=status,
        created_at=NOW,
        updated_at=NOW,
    )


def _fill(
    exec_id: str,
    order_link_id: str = "ol-1",
    *,
    side: OrderSide = OrderSide.BUY,
    qty: Decimal = Decimal("0.0005"),
    price: Decimal = Decimal("60000"),
    fee: Decimal = Decimal("0.03"),
    fee_asset: str = "USDT",
) -> Fill:
    return Fill(
        exec_id=exec_id,
        order_id="ord-1",
        order_link_id=order_link_id,
        symbol="BTCUSDT",
        side=side,
        price=price,
        qty=qty,
        fee=fee,
        fee_asset=fee_asset,
        exchange_time=NOW,
        observed_at=NOW,
    )


# --- Фейки портов ---


class _FakeTradingGateway:
    """open_orders / order_history (одна страница) / executions; submit не нужен."""

    def __init__(self) -> None:
        self.open_orders_by_symbol: dict[str, list[ExchangeOrder]] = {}
        self.history_by_symbol: dict[str, list[ExchangeOrder]] = {}
        self.executions_by_symbol: dict[str, list[Fill]] = {}

    async def submit(self, order: SpotOrderRequest) -> Any:  # pragma: no cover - не используется
        raise NotImplementedError

    async def amend(self, **kwargs: Any) -> Any:  # pragma: no cover - не используется
        raise NotImplementedError

    async def cancel(self, *args: Any) -> Any:  # pragma: no cover - не используется
        raise NotImplementedError

    async def open_orders(self, symbol: str) -> list[ExchangeOrder]:
        return list(self.open_orders_by_symbol.get(symbol, []))

    async def order_history(
        self, symbol: str, *, limit: int = 50, cursor: str | None = None
    ) -> tuple[list[ExchangeOrder], str | None]:
        return list(self.history_by_symbol.get(symbol, [])), None

    async def executions(self, symbol: str, since_ms: int | None = None) -> list[Fill]:
        return list(self.executions_by_symbol.get(symbol, []))


class _FakeAccountGateway:
    def __init__(self, *, fail: bool = False) -> None:
        self._fail = fail

    async def balances(self) -> list[AssetBalance]:
        if self._fail:
            raise AppError("balances endpoint unavailable")
        return [AssetBalance(asset="USDT", free="1000", locked="0")]

    async def fee_rate(self, symbol: str) -> FeeRate:
        return FeeRate(symbol=symbol, maker_fee_rate="0.001", taker_fee_rate="0.001")


class _FakeJournal:
    """Журнал в памяти с теми же гарантиями: dedup orderLinkId и execId."""

    def __init__(self) -> None:
        self.entries: dict[str, OrderJournal] = {}
        self.saved_orders: list[ExchangeOrder] = []
        self.stored_fills: dict[str, Fill] = {}
        self.cycles: dict[str, TradeCycle] = {}
        self.risk_events: list[dict[str, Any]] = []
        self.audit_entries: list[dict[str, Any]] = []
        # order_link_id'ы без намерения: save_exchange_order падает RepositoryError
        # (имитация FK на order_intents в реальном репозитории).
        self.reject_orders_for: set[str] = set()

    async def save_intent(self, intent: OrderIntent, *, commit: bool = True) -> None:
        if intent.order_link_id in self.entries:
            raise DuplicateOrderIntentError(f"duplicate {intent.order_link_id}")
        self.entries[intent.order_link_id] = OrderJournal(intent=intent, order=None)

    async def get_order_journal(self, order_link_id: str) -> OrderJournal | None:
        return self.entries.get(order_link_id)

    async def intents_with_status(self, status: InternalOrderStatus) -> list[OrderIntent]:
        return [entry.intent for entry in self.entries.values() if entry.intent.status == status]

    async def update_intent_status(
        self, order_link_id: str, status: InternalOrderStatus, *, commit: bool = True
    ) -> None:
        entry = self.entries[order_link_id]
        entry.intent.status = status

    async def save_exchange_order(self, order: ExchangeOrder, *, commit: bool = True) -> None:
        if order.order_link_id in self.reject_orders_for:
            raise RepositoryError("order without platform intent rejected (FK)")
        self.saved_orders.append(order)
        entry = self.entries.get(order.order_link_id)
        if entry is not None:
            entry.order = order

    async def append_fills(self, fills: Any, *, commit: bool = True) -> int:
        inserted = 0
        for fill in fills:
            if fill.exec_id not in self.stored_fills:
                self.stored_fills[fill.exec_id] = fill
                inserted += 1
        for entry_link_id in {fill.order_link_id for fill in fills}:
            if entry_link_id is not None and entry_link_id in self.entries:
                self.entries[entry_link_id].fills = [
                    f for f in self.stored_fills.values() if f.order_link_id == entry_link_id
                ]
        return inserted

    async def save_trade_cycle(self, cycle: TradeCycle, *, commit: bool = True) -> None:
        self.cycles[cycle.trade_cycle_id] = cycle
        entry = self.entries.get(cycle.trade_cycle_id.removeprefix("tc-"))
        if entry is not None:
            entry.trade_cycle = cycle

    async def get_trade_cycle(self, trade_cycle_id: str) -> TradeCycle | None:
        return self.cycles.get(trade_cycle_id)

    async def record_submission(
        self, intent: OrderIntent, order: Any = None, fills: Any = ()
    ) -> None:
        await self.save_intent(intent)
        if order is not None:
            await self.save_exchange_order(order)
        if fills:
            await self.append_fills(fills)

    async def record_risk_event(
        self,
        *,
        reason: str,
        context: dict[str, Any],
        symbol: str | None = None,
        created_at: datetime,
    ) -> None:
        self.risk_events.append({"reason": reason, "context": dict(context)})

    async def record_audit_entry(
        self, *, actor: str, action: str, payload: dict[str, Any], created_at: datetime
    ) -> None:
        self.audit_entries.append({"actor": actor, "action": action, "payload": dict(payload)})

    async def has_unknown_submission_intents(self) -> bool:
        return any(
            entry.intent.status == InternalOrderStatus.UNKNOWN_SUBMISSION
            for entry in self.entries.values()
        )

    async def count_open_trade_cycles(self) -> int:
        return sum(1 for cycle in self.cycles.values() if cycle.status == TradeCycleStatus.OPEN)

    async def has_unprotected_entries(self, environment=None) -> bool:
        return False

    async def realized_pnl_since(self, since: datetime, *, environment=None) -> Decimal:
        return Decimal(0)


def _service(
    journal: _FakeJournal,
    gateway: _FakeTradingGateway | None = None,
    account: _FakeAccountGateway | None = None,
) -> ReconciliationService:
    return ReconciliationService(
        gateway or _FakeTradingGateway(),
        account or _FakeAccountGateway(),
        journal,
        SYMBOLS,
        utc_now=lambda: NOW,
    )


# --- Потеря ACK после фактической отправки (fault §12) ---


async def test_unknown_submission_found_in_open_orders_resolves_acknowledged() -> None:
    # ACK потерян, но ордер жив на бирже: сверка восстанавливает состояние.
    journal = _FakeJournal()
    await journal.save_intent(_intent())
    gateway = _FakeTradingGateway()
    gateway.open_orders_by_symbol["BTCUSDT"] = [_order(status=InternalOrderStatus.ACKNOWLEDGED)]
    service = _service(journal, gateway)

    report = await service.reconcile_unknown_submissions()

    entry = journal.entries["ol-1"]
    assert entry.intent.status == InternalOrderStatus.ACKNOWLEDGED
    assert entry.order is not None
    assert entry.order.order_id == "ord-1"
    assert entry.order.status == InternalOrderStatus.ACKNOWLEDGED
    assert report.unknown_resolved == 1
    assert journal.audit_entries[-1]["action"] == "reconcile.resolve"


async def test_unknown_submission_filled_via_history_restores_fills() -> None:
    # Ордера нет среди открытых, но он Filled в истории, fills — в executions.
    journal = _FakeJournal()
    await journal.save_intent(_intent())
    gateway = _FakeTradingGateway()
    gateway.history_by_symbol["BTCUSDT"] = [
        _order(status=InternalOrderStatus.FILLED, filled_qty=Decimal("0.001"))
    ]
    gateway.executions_by_symbol["BTCUSDT"] = [
        _fill("e1", qty=Decimal("0.0005")),
        _fill("e2", qty=Decimal("0.0005"), price=Decimal("62000")),
    ]
    service = _service(journal, gateway)

    report = await service.reconcile_unknown_submissions()

    entry = journal.entries["ol-1"]
    assert entry.intent.status == InternalOrderStatus.FILLED
    assert set(journal.stored_fills) == {"e1", "e2"}
    assert report.fills_appended == 2
    # VWAP от fills автомата: (0.0005*60000 + 0.0005*62000) / 0.001 = 61000.
    assert entry.order is not None
    assert entry.order.avg_fill_price == Decimal("61000")
    assert entry.order.filled_qty == Decimal("0.001")


async def test_unknown_submission_without_trace_remains_blocked() -> None:
    # Пустая выборка не доказывает, что заявка не дошла до биржи.
    journal = _FakeJournal()
    await journal.save_intent(_intent())
    service = _service(journal, _FakeTradingGateway())

    report = await service.reconcile_unknown_submissions()

    entry = journal.entries["ol-1"]
    assert entry.intent.status == InternalOrderStatus.UNKNOWN_SUBMISSION
    assert entry.order is not None
    assert entry.order.status == InternalOrderStatus.UNKNOWN_SUBMISSION
    assert entry.order.order_id is None
    assert report.unknown_resolved == 0
    assert report.unresolved == 1
    assert await journal.has_unknown_submission_intents()


# --- Рестарт между записью intent и POST (fault §12) ---


async def test_pending_submission_restart_without_trace_remains_unknown() -> None:
    journal = _FakeJournal()
    await journal.save_intent(_intent(status=InternalOrderStatus.PENDING_SUBMISSION))
    service = _service(journal, _FakeTradingGateway())

    report = await service.reconcile_on_startup()

    assert journal.entries["ol-1"].intent.status == InternalOrderStatus.UNKNOWN_SUBMISSION
    assert report.pending_rejected == 0
    assert report.unresolved == 1
    assert report.balance_verified is True


class _QueueProofJournal(_FakeJournal):
    def __init__(self, *, never_claimed: bool = True) -> None:
        super().__init__()
        self.never_claimed = never_claimed
        self.proof_calls: list[str] = []

    async def order_submission_never_claimed(self, order_link_id: str) -> bool:
        self.proof_calls.append(order_link_id)
        return self.never_claimed


@pytest.mark.parametrize("side", [OrderSide.BUY, OrderSide.SELL])
async def test_unclaimed_queued_pending_stays_local_without_synthetic_exchange_order(side) -> None:
    journal = _QueueProofJournal()
    await journal.save_intent(_intent(status=InternalOrderStatus.PENDING_SUBMISSION, side=side))
    service = _service(journal)

    first = await service.reconcile_on_startup()
    second = await service.reconcile_orders()

    entry = journal.entries["ol-1"]
    assert entry.intent.status == InternalOrderStatus.PENDING_SUBMISSION
    assert entry.order is None and not entry.fills
    assert not journal.saved_orders and not journal.audit_entries
    assert journal.proof_calls == ["ol-1", "ol-1"]
    assert first.unresolved == second.unresolved == 0
    assert first.orders_mirrored == second.orders_mirrored == 0
    assert first.balance_verified


async def test_pending_without_durable_unclaimed_proof_stays_unknown() -> None:
    journal = _QueueProofJournal(never_claimed=False)
    await journal.save_intent(_intent(status=InternalOrderStatus.PENDING_SUBMISSION))

    report = await _service(journal).reconcile_on_startup()

    assert journal.entries["ol-1"].intent.status == InternalOrderStatus.UNKNOWN_SUBMISSION
    assert journal.proof_calls == ["ol-1"]
    assert report.unresolved == 1


async def test_unknown_submission_cannot_use_unclaimed_pending_exemption() -> None:
    journal = _QueueProofJournal()
    await journal.save_intent(_intent())

    report = await _service(journal).reconcile_unknown_submissions()

    assert journal.entries["ol-1"].intent.status == InternalOrderStatus.UNKNOWN_SUBMISSION
    assert not journal.proof_calls
    assert report.unresolved == 1


async def test_positive_order_fact_overrides_unclaimed_queue_hint() -> None:
    journal = _QueueProofJournal()
    await journal.save_intent(_intent(status=InternalOrderStatus.PENDING_SUBMISSION))
    gateway = _FakeTradingGateway()
    gateway.open_orders_by_symbol["BTCUSDT"] = [_order()]

    report = await _service(journal, gateway).reconcile_on_startup()

    assert journal.entries["ol-1"].intent.status == InternalOrderStatus.ACKNOWLEDGED
    assert not journal.proof_calls
    assert report.orders_mirrored == 1


@pytest.mark.parametrize("qty", [Decimal("0.0005"), Decimal("0.001")])
async def test_positive_execution_fact_overrides_unclaimed_queue_hint(qty) -> None:
    journal = _QueueProofJournal()
    await journal.save_intent(_intent(status=InternalOrderStatus.PENDING_SUBMISSION))
    gateway = _FakeTradingGateway()
    gateway.executions_by_symbol["BTCUSDT"] = [_fill("e1", qty=qty)]

    report = await _service(journal, gateway).reconcile_on_startup()

    expected = (
        InternalOrderStatus.FILLED
        if qty == Decimal("0.001")
        else InternalOrderStatus.UNKNOWN_SUBMISSION
    )
    assert journal.entries["ol-1"].intent.status == expected
    assert list(journal.stored_fills) == ["e1"]
    assert not journal.proof_calls
    assert report.fills_appended == 1


async def test_unrelated_execution_does_not_turn_unclaimed_queue_into_unknown() -> None:
    journal = _QueueProofJournal()
    await journal.save_intent(_intent(status=InternalOrderStatus.PENDING_SUBMISSION))
    gateway = _FakeTradingGateway()
    gateway.executions_by_symbol["BTCUSDT"] = [_fill("foreign", order_link_id="ol-other")]

    report = await _service(journal, gateway).reconcile_on_startup()

    assert journal.entries["ol-1"].intent.status == InternalOrderStatus.PENDING_SUBMISSION
    assert not journal.stored_fills and not journal.saved_orders
    assert journal.proof_calls == ["ol-1"]
    assert report.unresolved == 0


async def test_pending_submission_order_reached_exchange_resolves_from_facts() -> None:
    # Краш произошёл прямо на POST: ордер доехал, ack потерян ещё до рестарта.
    journal = _FakeJournal()
    await journal.save_intent(_intent(status=InternalOrderStatus.PENDING_SUBMISSION))
    gateway = _FakeTradingGateway()
    gateway.open_orders_by_symbol["BTCUSDT"] = [_order(status=InternalOrderStatus.ACKNOWLEDGED)]
    service = _service(journal, gateway)

    report = await service.reconcile_on_startup()

    entry = journal.entries["ol-1"]
    assert entry.intent.status == InternalOrderStatus.ACKNOWLEDGED
    assert entry.order is not None and entry.order.order_id == "ord-1"
    assert report.pending_rejected == 0


# --- Reorder/дубли: устаревший статус не откатывает новый ---


async def test_stale_snapshot_does_not_regress_terminal_status() -> None:
    # Журнал уже знает FILLED (private WS успел), а REST-снимок устарел
    # (открытый ордер со статусом ACKNOWLEDGED): отката быть не должно.
    journal = _FakeJournal()
    await journal.save_intent(_intent())
    await journal.save_exchange_order(
        _order(status=InternalOrderStatus.FILLED, filled_qty=Decimal("0.001"))
    )
    gateway = _FakeTradingGateway()
    gateway.open_orders_by_symbol["BTCUSDT"] = [_order(status=InternalOrderStatus.ACKNOWLEDGED)]
    service = _service(journal, gateway)

    await service.reconcile_unknown_submissions()

    entry = journal.entries["ol-1"]
    assert entry.intent.status == InternalOrderStatus.FILLED
    assert entry.order is not None and entry.order.status == InternalOrderStatus.FILLED


async def test_reconcile_is_idempotent_for_repeated_runs() -> None:
    journal = _FakeJournal()
    await journal.save_intent(_intent())
    gateway = _FakeTradingGateway()
    gateway.history_by_symbol["BTCUSDT"] = [
        _order(status=InternalOrderStatus.FILLED, filled_qty=Decimal("0.001"))
    ]
    gateway.executions_by_symbol["BTCUSDT"] = [_fill("e1"), _fill("e1")]
    service = _service(journal, gateway)

    first = await service.reconcile_unknown_submissions()
    # fills с дублирующимся execId в одном ответе: записан один раз.
    assert first.fills_appended == 1
    assert len(journal.stored_fills) == 1

    second = await service.reconcile_unknown_submissions()
    # Повторный прогон: UNKNOWN_SUBMISSION уже нет — состояние не меняется.
    assert second.unknown_resolved == 0
    assert second.fills_appended == 0
    assert len(journal.stored_fills) == 1


# --- Частичное исполнение и отмена входа с исполненным объёмом (§8.5–8.6) ---


async def test_partial_fill_then_cancel_opens_trade_cycle() -> None:
    # PartiallyFilledCanceled: терминальный CANCELED с сохранённым объёмом;
    # у BUY-входа с исполненным объёмом открывается логическая сделка.
    journal = _FakeJournal()
    await journal.save_intent(_intent())
    gateway = _FakeTradingGateway()
    gateway.history_by_symbol["BTCUSDT"] = [
        _order(status=InternalOrderStatus.CANCELED, filled_qty=Decimal("0.0005"))
    ]
    gateway.executions_by_symbol["BTCUSDT"] = [_fill("e1", qty=Decimal("0.0005"))]
    service = _service(journal, gateway)

    report = await service.reconcile_unknown_submissions()

    entry = journal.entries["ol-1"]
    assert entry.intent.status == InternalOrderStatus.CANCELED
    assert entry.order is not None and entry.order.filled_qty == Decimal("0.0005")
    assert report.cycles_opened == 1
    cycle = journal.cycles["tc-ol-1"]
    assert cycle.status == TradeCycleStatus.OPEN
    assert cycle.entry_fill_ids == ["e1"]
    assert cycle.fees_total == Decimal("0.03")
    assert cycle.realized_pnl is None


async def test_cancel_without_fill_opens_no_trade_cycle() -> None:
    journal = _FakeJournal()
    await journal.save_intent(_intent())
    gateway = _FakeTradingGateway()
    gateway.history_by_symbol["BTCUSDT"] = [_order(status=InternalOrderStatus.CANCELED)]
    service = _service(journal, gateway)

    report = await service.reconcile_unknown_submissions()

    assert journal.entries["ol-1"].intent.status == InternalOrderStatus.CANCELED
    assert report.cycles_opened == 0
    assert journal.cycles == {}


# --- Startup-сверка (§8.4) ---


async def test_startup_mirrors_orders_and_fills_into_journal() -> None:
    journal = _FakeJournal()
    await journal.save_intent(_intent(status=InternalOrderStatus.ACKNOWLEDGED))
    gateway = _FakeTradingGateway()
    gateway.open_orders_by_symbol["BTCUSDT"] = [_order(status=InternalOrderStatus.ACKNOWLEDGED)]
    gateway.executions_by_symbol["BTCUSDT"] = [_fill("e1")]
    service = _service(journal, gateway)

    report = await service.reconcile_on_startup()

    assert report.orders_mirrored == 1
    assert report.fills_appended == 1
    assert report.unknown_resolved == 0
    entry = journal.entries["ol-1"]
    assert entry.order is not None and entry.order.order_id == "ord-1"


async def test_startup_exchange_order_without_intent_is_reported_not_saved() -> None:
    # Чужой/ручной ордер на бирже: FK на order_intents не дал записать —
    # факт зафиксирован, состояние не тронуто.
    journal = _FakeJournal()
    journal.reject_orders_for.add("ol-stranger")
    gateway = _FakeTradingGateway()
    gateway.open_orders_by_symbol["BTCUSDT"] = [
        _order(order_link_id="ol-stranger", order_id="ord-x")
    ]
    service = _service(journal, gateway)

    report = await service.reconcile_on_startup()

    assert report.orders_mirrored == 0
    assert report.unknown_exchange_orders == 1
    assert journal.entries == {}
    assert any(
        entry["action"] == "startup.unknown_exchange_order" for entry in journal.audit_entries
    )


async def test_startup_balance_unavailable_records_risk_event() -> None:
    journal = _FakeJournal()
    service = _service(journal, _FakeTradingGateway(), _FakeAccountGateway(fail=True))

    report = await service.reconcile_on_startup()

    assert report.balance_verified is False
    assert report.errors == 1
    assert journal.risk_events[-1]["reason"] == "BALANCE_UNVERIFIED"


async def test_symbol_fetch_failure_is_counted_and_does_not_stop_reconcile() -> None:
    journal = _FakeJournal()
    await journal.save_intent(_intent())
    gateway = _FakeTradingGateway()

    async def broken_open_orders(symbol: str) -> list[ExchangeOrder]:
        raise AppError("exchange unreachable")

    gateway.open_orders = broken_open_orders  # type: ignore[method-assign]
    service = _service(journal, gateway)

    report = await service.reconcile_unknown_submissions()

    assert report.errors == 1
    assert report.unknown_resolved == 0
    assert journal.entries["ol-1"].intent.status == InternalOrderStatus.UNKNOWN_SUBMISSION


async def test_startup_stale_ack_preserves_filled_order_volume_and_price() -> None:
    journal = _FakeJournal()
    await journal.save_intent(_intent(status=InternalOrderStatus.FILLED))
    await journal.save_exchange_order(
        _order(
            status=InternalOrderStatus.FILLED,
            filled_qty=Decimal("0.001"),
            avg_fill_price=Decimal("61000"),
        )
    )
    await journal.append_fills(
        [
            _fill("e1"),
            _fill("e2", price=Decimal("62000")),
        ]
    )
    gateway = _FakeTradingGateway()
    gateway.open_orders_by_symbol["BTCUSDT"] = [_order()]

    report = await _service(journal, gateway).reconcile_on_startup()

    entry = journal.entries["ol-1"]
    assert entry.order is not None
    assert entry.order.status == entry.intent.status == InternalOrderStatus.FILLED
    assert entry.order.filled_qty == Decimal("0.001")
    assert entry.order.avg_fill_price == Decimal("61000")
    assert report.cycles_opened == 1
    assert journal.cycles["tc-ol-1"].entry_fill_ids == ["e1", "e2"]


@pytest.mark.parametrize(
    "status", [InternalOrderStatus.ACKNOWLEDGED, InternalOrderStatus.PARTIALLY_FILLED]
)
async def test_startup_recovers_confirmed_entry_filled_while_offline(
    status: InternalOrderStatus,
) -> None:
    journal = _FakeJournal()
    await journal.save_intent(_intent(status=status))
    gateway = _FakeTradingGateway()
    gateway.executions_by_symbol["BTCUSDT"] = [_fill("e1", qty=Decimal("0.001"))]

    report = await _service(journal, gateway).reconcile_on_startup()

    entry = journal.entries["ol-1"]
    assert entry.intent.status == InternalOrderStatus.FILLED
    assert entry.order is not None and entry.order.order_id == "ord-1"
    assert report.fills_appended == 1
    assert report.cycles_opened == 1
    assert report.unresolved == 0


@pytest.mark.parametrize(
    "status", [InternalOrderStatus.UNKNOWN_SUBMISSION, InternalOrderStatus.PENDING_SUBMISSION]
)
async def test_fill_only_partial_unknown_entry_keeps_new_entries_blocked(
    status: InternalOrderStatus,
) -> None:
    journal = _FakeJournal()
    await journal.save_intent(_intent(status=status))
    gateway = _FakeTradingGateway()
    gateway.executions_by_symbol["BTCUSDT"] = [_fill("e1")]
    service = _service(journal, gateway)

    first = await service.reconcile_on_startup()
    second = await service.reconcile_on_startup()

    entry = journal.entries["ol-1"]
    assert entry.intent.status == InternalOrderStatus.UNKNOWN_SUBMISSION
    assert entry.order is not None and entry.order.filled_qty == Decimal("0.0005")
    assert entry.order.order_id == "ord-1"
    assert await journal.has_unknown_submission_intents()
    assert first.unresolved == second.unresolved == 1
    assert first.cycles_opened == 1
    assert second.cycles_opened == second.fills_appended == 0
    assert journal.cycles["tc-ol-1"].entry_fill_ids == ["e1"]


async def test_pending_fill_only_full_volume_confirms_filled() -> None:
    journal = _FakeJournal()
    await journal.save_intent(_intent(status=InternalOrderStatus.PENDING_SUBMISSION))
    gateway = _FakeTradingGateway()
    gateway.executions_by_symbol["BTCUSDT"] = [_fill("e1", qty=Decimal("0.001"))]

    report = await _service(journal, gateway).reconcile_on_startup()

    assert journal.entries["ol-1"].intent.status == InternalOrderStatus.FILLED
    assert report.unresolved == 0
    assert report.cycles_opened == 1


async def test_persisted_and_new_fills_restore_complete_volume_and_cycle_on_cancel() -> None:
    journal = _FakeJournal()
    await journal.save_intent(_intent(qty=Decimal("0.002")))
    await journal.save_exchange_order(_order(qty=Decimal("0.002")))
    await journal.append_fills([_fill("e1")])
    gateway = _FakeTradingGateway()
    gateway.history_by_symbol["BTCUSDT"] = [
        _order(
            qty=Decimal("0.002"),
            status=InternalOrderStatus.CANCELED,
            filled_qty=Decimal("0.001"),
        )
    ]
    gateway.executions_by_symbol["BTCUSDT"] = [
        _fill("e2", price=Decimal("62000")),
        _fill("e2", price=Decimal("62000")),
    ]

    report = await _service(journal, gateway).reconcile_orders()

    entry = journal.entries["ol-1"]
    assert entry.order is not None and entry.order.status == InternalOrderStatus.CANCELED
    assert entry.order.filled_qty == Decimal("0.001")
    assert entry.order.avg_fill_price == Decimal("61000")
    assert journal.cycles["tc-ol-1"].entry_fill_ids == ["e1", "e2"]
    assert journal.cycles["tc-ol-1"].fees_total == Decimal("0.06")
    assert report.fills_appended == report.cycles_opened == 1


async def test_terminal_intent_missing_cycle_is_repaired_from_journal_only() -> None:
    journal = _FakeJournal()
    await journal.save_intent(_intent(status=InternalOrderStatus.FILLED))
    await journal.save_exchange_order(
        _order(status=InternalOrderStatus.FILLED, filled_qty=Decimal("0.001"))
    )
    await journal.append_fills([_fill("e1", qty=Decimal("0.001"))])
    service = _service(journal)

    first = await service.reconcile_orders()
    second = await service.reconcile_orders()

    assert first.cycles_opened == 1
    assert second.cycles_opened == second.fills_appended == 0
    assert journal.cycles["tc-ol-1"].entry_fill_ids == ["e1"]


async def test_partial_cycle_receives_late_fill_and_fee_once() -> None:
    journal = _FakeJournal()
    await journal.save_intent(_intent(status=InternalOrderStatus.ACKNOWLEDGED))
    lifecycle = OrderLifecycleService(journal, utc_now=lambda: NOW)
    await lifecycle.apply_observation("ol-1", fills=[_fill("e1")])
    opened_at = journal.cycles["tc-ol-1"].opened_at

    final = await lifecycle.apply_observation(
        "ol-1", fills=[_fill("e1"), _fill("e2", fee=Decimal("0.04"))]
    )
    replay = await lifecycle.apply_observation("ol-1", fills=[_fill("e2", fee=Decimal("0.04"))])

    cycle = journal.cycles["tc-ol-1"]
    assert final.order.status == InternalOrderStatus.FILLED
    assert not final.cycle_opened and not replay.cycle_opened
    assert replay.fills_appended == 0
    assert cycle.entry_fill_ids == ["e1", "e2"]
    assert cycle.fees_total == Decimal("0.07")
    assert cycle.opened_at == opened_at


async def test_projection_retry_repairs_cycle_after_write_failure() -> None:
    class _FailCycleOnce(_FakeJournal):
        fail = True

        async def save_trade_cycle(self, cycle: TradeCycle, *, commit: bool = True) -> None:
            if self.fail:
                self.fail = False
                raise RepositoryError("temporary cycle failure")
            await super().save_trade_cycle(cycle, commit=commit)

    journal = _FailCycleOnce()
    await journal.save_intent(_intent())
    gateway = _FakeTradingGateway()
    gateway.executions_by_symbol["BTCUSDT"] = [_fill("e1", qty=Decimal("0.001"))]
    service = _service(journal, gateway)

    with pytest.raises(RepositoryError, match="temporary cycle failure"):
        await service.reconcile_unknown_submissions()
    assert journal.entries["ol-1"].intent.status == InternalOrderStatus.UNKNOWN_SUBMISSION

    report = await service.reconcile_unknown_submissions()

    assert journal.entries["ol-1"].intent.status == InternalOrderStatus.FILLED
    assert report.cycles_opened == 1
    assert len(journal.cycles) == len(journal.stored_fills) == 1


async def test_truncated_order_history_does_not_reject_unknown_order() -> None:
    class _TruncatedHistory(_FakeTradingGateway):
        async def order_history(
            self, symbol: str, *, limit: int = 50, cursor: str | None = None
        ) -> tuple[list[ExchangeOrder], str | None]:
            return [], "more-orders"

    journal = _FakeJournal()
    await journal.save_intent(_intent())

    report = await _service(journal, _TruncatedHistory()).reconcile_on_startup()

    assert report.errors == report.unresolved == 1
    assert journal.entries["ol-1"].intent.status == InternalOrderStatus.UNKNOWN_SUBMISSION


async def test_stale_cancel_does_not_finalize_newer_partial_snapshot() -> None:
    journal = _FakeJournal()
    await journal.save_intent(_intent(status=InternalOrderStatus.PARTIALLY_FILLED))
    await journal.save_exchange_order(
        _order(
            status=InternalOrderStatus.PARTIALLY_FILLED,
            filled_qty=Decimal("0.0005"),
            avg_fill_price=Decimal("60000"),
        ).model_copy(update={"updated_at": NOW + timedelta(seconds=10)})
    )
    await journal.append_fills([_fill("e1")])
    gateway = _FakeTradingGateway()
    gateway.history_by_symbol["BTCUSDT"] = [_order(status=InternalOrderStatus.CANCELED)]

    await _service(journal, gateway).reconcile_on_startup()

    assert journal.entries["ol-1"].intent.status == InternalOrderStatus.PARTIALLY_FILLED


async def test_filled_snapshot_without_executions_requires_another_reconciliation() -> None:
    journal = _FakeJournal()
    await journal.save_intent(_intent())
    gateway = _FakeTradingGateway()
    gateway.history_by_symbol["BTCUSDT"] = [
        _order(status=InternalOrderStatus.FILLED, filled_qty=Decimal("0.001"))
    ]

    report = await _service(journal, gateway).reconcile_on_startup()

    assert report.unknown_resolved == 1
    assert report.unresolved == 1
    assert report.cycles_opened == 0


async def test_cycle_fees_normalize_base_and_quote_assets_to_usdt() -> None:
    journal = _FakeJournal()
    await journal.save_intent(_intent(status=InternalOrderStatus.ACKNOWLEDGED))
    lifecycle = OrderLifecycleService(journal, utc_now=lambda: NOW)

    await lifecycle.apply_observation(
        "ol-1", fills=[_fill("e1", fee=Decimal("0.000001"), fee_asset="BTC")]
    )
    await lifecycle.apply_observation("ol-1", fills=[_fill("e2", fee=Decimal("0.04"))])
    await lifecycle.apply_observation(
        "ol-1", fills=[_fill("e1", fee=Decimal("0.000001"), fee_asset="BTC")]
    )

    assert journal.cycles["tc-ol-1"].fees_total == Decimal("0.10")


async def test_unknown_fee_asset_refuses_projection_before_mutation() -> None:
    journal = _FakeJournal()
    await journal.save_intent(_intent())
    lifecycle = OrderLifecycleService(journal, utc_now=lambda: NOW)

    with pytest.raises(DomainValidationError, match="Cannot value execution fee"):
        await lifecycle.apply_observation("ol-1", fills=[_fill("e1", fee_asset="OTHER")])

    assert journal.entries["ol-1"].intent.status == InternalOrderStatus.UNKNOWN_SUBMISSION
    assert not journal.saved_orders and not journal.stored_fills and not journal.cycles


async def test_ignored_ack_version_does_not_hide_later_valid_cancel() -> None:
    journal = _FakeJournal()
    await journal.save_intent(_intent(status=InternalOrderStatus.PARTIALLY_FILLED))
    partial = _order(
        status=InternalOrderStatus.PARTIALLY_FILLED, filled_qty=Decimal("0.0005")
    ).model_copy(update={"updated_at": NOW + timedelta(seconds=10)})
    await journal.save_exchange_order(partial)
    await journal.append_fills([_fill("e1")])
    lifecycle = OrderLifecycleService(journal, utc_now=lambda: NOW)

    ack = _order().model_copy(update={"updated_at": NOW + timedelta(seconds=30)})
    intermediate = await lifecycle.apply_observation("ol-1", observed=ack)
    cancel = _order(status=InternalOrderStatus.CANCELED, filled_qty=Decimal("0.0005")).model_copy(
        update={"updated_at": NOW + timedelta(seconds=20)}
    )
    final = await lifecycle.apply_observation("ol-1", observed=cancel)

    assert intermediate.order.updated_at == partial.updated_at
    assert final.order.status == InternalOrderStatus.CANCELED


async def test_projection_inherits_paper_environment_for_order_fills_and_cycle() -> None:
    journal = _FakeJournal()
    await journal.save_intent(_intent().model_copy(update={"environment": "paper"}))

    result = await OrderLifecycleService(journal, utc_now=lambda: NOW).apply_observation(
        "ol-1", fills=[_fill("e1", qty=Decimal("0.001"))]
    )

    assert result.order.environment == "paper"
    assert journal.stored_fills["e1"].environment == "paper"
    assert journal.cycles["tc-ol-1"].environment == "paper"


async def test_cross_environment_execution_is_rejected_before_projection() -> None:
    journal = _FakeJournal()
    await journal.save_intent(_intent().model_copy(update={"environment": "paper"}))
    fill = _fill("e1").model_copy(update={"environment": "live"})

    with pytest.raises(DomainValidationError, match="different environment"):
        await OrderLifecycleService(journal).apply_observation("ol-1", fills=[fill])

    assert not journal.stored_fills and not journal.saved_orders


@pytest.mark.parametrize("startup", [True, False])
async def test_demo_reconciliation_leaves_paper_and_legacy_intents_untouched(
    startup: bool,
) -> None:
    journal = _FakeJournal()
    await journal.save_intent(_intent("demo").model_copy(update={"environment": "demo"}))
    await journal.save_intent(_intent("paper").model_copy(update={"environment": "paper"}))
    await journal.save_intent(_intent("legacy"))
    gateway = _FakeTradingGateway()
    gateway.executions_by_symbol["BTCUSDT"] = [
        _fill("demo-fill", "demo", qty=Decimal("0.001")),
        _fill("paper-fill", "paper", qty=Decimal("0.001")),
        _fill("legacy-fill", "legacy", qty=Decimal("0.001")),
    ]
    service = ReconciliationService(
        gateway,
        _FakeAccountGateway(),
        journal,
        SYMBOLS,
        environment="demo",
        utc_now=lambda: NOW,
    )

    if startup:
        await service.reconcile_on_startup()
    else:
        await service.reconcile_unknown_submissions()

    assert journal.entries["demo"].intent.status == InternalOrderStatus.FILLED
    assert journal.entries["demo"].order is not None
    assert journal.entries["paper"].intent.status == InternalOrderStatus.UNKNOWN_SUBMISSION
    assert journal.entries["legacy"].intent.status == InternalOrderStatus.UNKNOWN_SUBMISSION
    assert journal.entries["paper"].order is journal.entries["legacy"].order is None
    assert set(journal.stored_fills) == {"demo-fill"}
    assert set(journal.cycles) == {"tc-demo"}


@pytest.mark.parametrize("exchange_versioned", [False, True])
@pytest.mark.parametrize(
    ("observed_status", "observed_time"),
    [
        (InternalOrderStatus.ACKNOWLEDGED, NOW + timedelta(seconds=30)),
        (InternalOrderStatus.PARTIALLY_FILLED, NOW),
    ],
)
async def test_rejected_snapshot_cannot_shrink_terms_or_claim_full_execution(
    observed_status: InternalOrderStatus,
    observed_time: datetime,
    exchange_versioned: bool,
) -> None:
    journal = _FakeJournal()
    await journal.save_intent(
        _intent(status=InternalOrderStatus.PARTIALLY_FILLED, qty=Decimal("0.002"))
    )
    current = _order(
        status=InternalOrderStatus.PARTIALLY_FILLED,
        qty=Decimal("0.002"),
        filled_qty=Decimal("0.0005"),
        avg_fill_price=Decimal("60000"),
    ).model_copy(
        update={
            "updated_at": NOW + timedelta(seconds=10),
            "exchange_updated_at": (NOW + timedelta(seconds=10) if exchange_versioned else None),
            "exchange_status": "PartiallyFilled",
            "take_profit": Decimal("62000"),
            "stop_loss": Decimal("58000"),
            "leaves_qty": Decimal("0.0015"),
        }
    )
    await journal.save_exchange_order(current)
    stale = _order(
        status=observed_status,
        qty=Decimal("0.001"),
        filled_qty=Decimal("0.001"),
        avg_fill_price=Decimal("61000"),
    ).model_copy(
        update={
            "price": Decimal("1"),
            "updated_at": observed_time,
            "exchange_updated_at": observed_time if exchange_versioned else None,
            "exchange_status": "New",
            "take_profit": Decimal("2"),
            "stop_loss": Decimal("0.5"),
            "leaves_qty": Decimal(0),
        }
    )

    result = await OrderLifecycleService(journal, utc_now=lambda: NOW).apply_observation(
        "ol-1",
        observed=stale,
    )

    assert result.order.status == InternalOrderStatus.PARTIALLY_FILLED
    assert result.order.qty == current.qty
    assert result.order.price == current.price
    assert result.order.updated_at == current.updated_at
    assert result.order.filled_qty == Decimal("0.001")
    assert result.order.avg_fill_price == Decimal("61000")
    assert result.order.exchange_status == "PartiallyFilled"
    assert result.order.take_profit == Decimal("62000")
    assert result.order.stop_loss == Decimal("58000")
    assert result.order.leaves_qty == Decimal("0.0015")


async def test_accepted_snapshot_and_fill_only_replay_preserve_protection_metadata() -> None:
    journal = _FakeJournal()
    await journal.save_intent(_intent(status=InternalOrderStatus.ACKNOWLEDGED))
    lifecycle = OrderLifecycleService(journal, utc_now=lambda: NOW)
    accepted = _order().model_copy(
        update={
            "exchange_status": "New",
            "stop_order_type": "OcoOrder",
            "trigger_price": Decimal("58000"),
            "take_profit": Decimal("62000"),
            "stop_loss": Decimal("58000"),
            "leaves_qty": Decimal("0.001"),
            "oco_trigger_by": "StopLoss",
        }
    )

    first = await lifecycle.apply_observation("ol-1", observed=accepted)
    replay = await lifecycle.apply_observation("ol-1", fills=[_fill("e1")])
    forward = _order(
        status=InternalOrderStatus.PARTIALLY_FILLED,
        filled_qty=Decimal("0.0005"),
    ).model_copy(
        update={
            "updated_at": NOW + timedelta(seconds=10),
            "exchange_status": "PartiallyFilled",
            "leaves_qty": Decimal("0.0005"),
        }
    )
    progressed = await lifecycle.apply_observation("ol-1", observed=forward)
    final = await lifecycle.apply_observation("ol-1", fills=[_fill("e2")])

    metadata = {
        "exchange_status",
        "stop_order_type",
        "trigger_price",
        "take_profit",
        "stop_loss",
        "leaves_qty",
        "oco_trigger_by",
    }
    assert first.order.model_dump(include=metadata) == accepted.model_dump(include=metadata)
    assert replay.order.model_dump(include=metadata) == accepted.model_dump(include=metadata)
    assert progressed.order.exchange_status == "PartiallyFilled"
    assert progressed.order.leaves_qty == Decimal("0.0005")
    assert final.order.status == InternalOrderStatus.FILLED
    assert final.order.model_dump(include=metadata) == progressed.order.model_dump(include=metadata)


@pytest.mark.parametrize(
    ("current_status", "observed_status", "filled_qty"),
    [
        (InternalOrderStatus.ACKNOWLEDGED, InternalOrderStatus.ACKNOWLEDGED, Decimal(0)),
        (InternalOrderStatus.ACKNOWLEDGED, InternalOrderStatus.CANCELED, Decimal(0)),
        (InternalOrderStatus.FILLED, InternalOrderStatus.FILLED, Decimal("0.001")),
    ],
)
async def test_first_exchange_snapshot_supersedes_later_local_ack_clock(
    current_status: InternalOrderStatus,
    observed_status: InternalOrderStatus,
    filled_qty: Decimal,
) -> None:
    journal = _FakeJournal()
    await journal.save_intent(_intent(status=current_status))
    local = _order(status=current_status, filled_qty=filled_qty).model_copy(
        update={"updated_at": NOW + timedelta(seconds=10)}
    )
    await journal.save_exchange_order(local)
    exchange_time = NOW + timedelta(seconds=1)
    observed = _order(status=observed_status, filled_qty=filled_qty).model_copy(
        update={
            "updated_at": exchange_time,
            "exchange_updated_at": exchange_time,
            "exchange_status": "Actual exchange state",
            "leaves_qty": Decimal(0),
            "tp_limit_price": Decimal("62000"),
        }
    )
    lifecycle = OrderLifecycleService(journal, utc_now=lambda: NOW)

    result = await lifecycle.apply_observation("ol-1", observed=observed)
    replay = await lifecycle.apply_observation("ol-1")

    assert result.order.status == observed_status
    assert result.order.filled_qty == filled_qty
    assert result.order.updated_at == local.updated_at
    assert result.order.exchange_updated_at == exchange_time
    assert result.order.exchange_status == observed.exchange_status
    assert result.order.leaves_qty == Decimal(0)
    assert result.order.tp_limit_price == observed.tp_limit_price
    assert replay.order == result.order


@pytest.mark.parametrize(
    ("exchange_seconds", "expected_qty"),
    [(20, Decimal("0.002")), (0, Decimal("0.001")), (None, Decimal("0.001"))],
)
async def test_exchange_versions_guard_amendments_independently_of_local_time(
    exchange_seconds: int | None,
    expected_qty: Decimal,
) -> None:
    journal = _FakeJournal()
    await journal.save_intent(_intent(status=InternalOrderStatus.ACKNOWLEDGED))
    current = _order().model_copy(
        update={
            "updated_at": NOW + timedelta(seconds=60),
            "exchange_updated_at": NOW + timedelta(seconds=10),
            "take_profit": Decimal("62000"),
        }
    )
    await journal.save_exchange_order(current)
    observed = _order(qty=Decimal("0.002")).model_copy(
        update={
            "updated_at": NOW + timedelta(seconds=20 if exchange_seconds == 20 else 120),
            "exchange_updated_at": (
                NOW + timedelta(seconds=exchange_seconds) if exchange_seconds is not None else None
            ),
            "take_profit": Decimal("63000"),
        }
    )

    result = await OrderLifecycleService(journal, utc_now=lambda: NOW).apply_observation(
        "ol-1",
        observed=observed,
    )

    accepted = exchange_seconds == 20
    assert result.order.qty == expected_qty
    assert result.order.take_profit == (observed.take_profit if accepted else current.take_profit)
    assert result.order.exchange_updated_at == (
        observed.exchange_updated_at if accepted else current.exchange_updated_at
    )


async def test_rejected_first_exchange_ack_cannot_hide_later_valid_exchange_cancel() -> None:
    journal = _FakeJournal()
    await journal.save_intent(_intent(status=InternalOrderStatus.PARTIALLY_FILLED))
    partial = _order(
        status=InternalOrderStatus.PARTIALLY_FILLED, filled_qty=Decimal("0.0005")
    ).model_copy(update={"updated_at": NOW + timedelta(seconds=60)})
    await journal.save_exchange_order(partial)
    lifecycle = OrderLifecycleService(journal, utc_now=lambda: NOW)
    ack = _order(qty=Decimal("0.0001")).model_copy(
        update={
            "updated_at": NOW + timedelta(seconds=30),
            "exchange_updated_at": NOW + timedelta(seconds=30),
        }
    )

    ignored = await lifecycle.apply_observation("ol-1", observed=ack)
    cancel = partial.model_copy(
        update={
            "status": InternalOrderStatus.CANCELED,
            "updated_at": NOW + timedelta(seconds=20),
            "exchange_updated_at": NOW + timedelta(seconds=20),
        }
    )
    result = await lifecycle.apply_observation("ol-1", observed=cancel)

    assert ignored.order.exchange_updated_at is None
    assert ignored.order.qty == partial.qty
    assert ignored.order.filled_qty == partial.filled_qty
    assert result.order.status == InternalOrderStatus.CANCELED
    assert result.order.exchange_updated_at == cancel.exchange_updated_at
