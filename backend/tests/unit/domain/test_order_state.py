"""Order state machine tests: transitions, fills, safety branches, Bybit mapping."""

from datetime import UTC, datetime
from decimal import Decimal

import pytest
from src.domain.events import EventChannel, EventSource
from src.domain.trading.enums import InternalOrderStatus, OrderSide
from src.domain.trading.models import Fill, SubmissionAck
from src.domain.trading.order_state import (
    ALLOWED_TRANSITIONS,
    BYBIT_TO_INTERNAL,
    BybitOrderStatus,
    OrderStateMachine,
    build_order_updated_event,
    map_bybit_status,
)
from src.exceptions import InvalidOrderTransitionError

NOW = datetime(2026, 10, 12, 12, 0, 0, 123000, tzinfo=UTC)
LATER = datetime(2026, 10, 12, 12, 0, 1, tzinfo=UTC)

ALL_STATUSES = tuple(InternalOrderStatus)


def _machine(
    status: InternalOrderStatus = InternalOrderStatus.PENDING_SUBMISSION,
) -> OrderStateMachine:
    return OrderStateMachine(
        order_link_id="ol-1",
        symbol="BTCUSDT",
        side=OrderSide.BUY,
        order_qty=Decimal("0.002"),
        status=status,
    )


def _ack(accepted: bool = True, order_id: str | None = "ord-1") -> SubmissionAck:
    return SubmissionAck(accepted=accepted, order_id=order_id, order_link_id="ol-1")


def _fill(exec_id: str, qty: str, price: str, symbol: str = "BTCUSDT") -> Fill:
    return Fill(
        exec_id=exec_id,
        order_id="ord-1",
        order_link_id="ol-1",
        symbol=symbol,
        side=OrderSide.BUY,
        price=price,
        qty=qty,
        fee="0.01",
        fee_asset="USDT",
        exchange_time=NOW,
        observed_at=NOW,
    )


# --- Разрешённые и запрещённые переходы (полная таблица 8×8) ---


@pytest.mark.parametrize(
    "target",
    sorted(ALLOWED_TRANSITIONS[InternalOrderStatus.PENDING_SUBMISSION], key=str),
)
def test_pending_submission_allows(target: InternalOrderStatus) -> None:
    machine = _machine()
    machine.transition_to(target, NOW)
    assert machine.status == target
    assert machine.transitions[-1].from_status == InternalOrderStatus.PENDING_SUBMISSION
    assert machine.transitions[-1].to_status == target


@pytest.mark.parametrize("source", ALL_STATUSES)
@pytest.mark.parametrize("target", ALL_STATUSES)
def test_table_forbids_all_other_transitions(
    source: InternalOrderStatus, target: InternalOrderStatus
) -> None:
    machine = _machine(status=source)
    if target in ALLOWED_TRANSITIONS[source]:
        machine.transition_to(target, NOW)
        assert machine.status == target
    else:
        with pytest.raises(InvalidOrderTransitionError, match="is not allowed"):
            machine.transition_to(target, NOW)
        assert machine.status == source  # состояние не изменилось


@pytest.mark.parametrize(
    "terminal",
    [
        InternalOrderStatus.FILLED,
        InternalOrderStatus.CANCELED,
        InternalOrderStatus.REJECTED,
        InternalOrderStatus.UNPROTECTED,
    ],
)
def test_terminal_statuses_are_final(terminal: InternalOrderStatus) -> None:
    machine = _machine(status=terminal)
    assert machine.is_terminal
    with pytest.raises(InvalidOrderTransitionError):
        machine.apply_cancel(LATER)
    with pytest.raises(InvalidOrderTransitionError):
        machine.apply_reject(LATER)
    with pytest.raises(InvalidOrderTransitionError):
        machine.mark_unprotected(LATER)


# --- Ack / reject ---


def test_ack_moves_to_acknowledged_and_stores_order_id() -> None:
    machine = _machine()
    transition = machine.apply_submission_ack(_ack(), NOW)
    assert machine.status == InternalOrderStatus.ACKNOWLEDGED
    assert machine.order_id == "ord-1"
    assert transition.from_status == InternalOrderStatus.PENDING_SUBMISSION


def test_rejected_ack_moves_to_rejected_with_reason() -> None:
    machine = _machine()
    machine.apply_submission_ack(
        SubmissionAck(accepted=False, reject_reason="minNotional"), NOW
    )
    assert machine.status == InternalOrderStatus.REJECTED
    assert machine.transitions[-1].reason == "minNotional"


# --- Fills: накопление объёма, средняя цена, Decimal-точность ---


def test_single_full_fill_moves_to_filled() -> None:
    machine = _machine()
    machine.apply_submission_ack(_ack(), NOW)
    transition = machine.apply_fill(_fill("e1", "0.002", "65000.5"), LATER)
    assert machine.status == InternalOrderStatus.FILLED
    assert transition is not None and transition.to_status == InternalOrderStatus.FILLED
    assert machine.filled_qty == Decimal("0.002")
    assert machine.avg_fill_price == Decimal("65000.5")


def test_partial_fills_accumulate_volume_and_average_price() -> None:
    machine = _machine()
    machine.apply_submission_ack(_ack(), NOW)

    first = machine.apply_fill(_fill("e1", "0.001", "60000"), LATER)
    assert first is None  # статус не изменился — события перехода нет
    assert machine.status == InternalOrderStatus.PARTIALLY_FILLED
    assert machine.filled_qty == Decimal("0.001")
    assert machine.avg_fill_price == Decimal("60000")

    second = machine.apply_fill(_fill("e2", "0.001", "70000.50"), LATER)
    assert second is not None and second.to_status == InternalOrderStatus.FILLED
    assert machine.filled_qty == Decimal("0.002")
    # VWAP: (0.001*60000 + 0.001*70000.50) / 0.002 = 65000.25 — точно в Decimal
    assert machine.avg_fill_price == Decimal("65000.25")


def test_average_price_precision_is_exact_decimal() -> None:
    machine = OrderStateMachine(
        order_link_id="ol-2", symbol="ETHUSDT", side=OrderSide.SELL, order_qty=Decimal("3")
    )
    machine.apply_submission_ack(_ack(), NOW)
    machine.apply_fill(_fill("e1", "1", "0.00000001", symbol="ETHUSDT"), LATER)
    machine.apply_fill(_fill("e2", "2", "0.00000003", symbol="ETHUSDT"), LATER)
    # (1*1 + 2*3) / 3 наносимых единиц, масштаб цены сохраняется
    assert machine.avg_fill_price == (Decimal("0.00000001") + Decimal("0.00000006")) / Decimal(3)
    assert machine.avg_fill_price == Decimal("0.00000002333333333333333333333333333")


def test_duplicate_fill_exec_id_is_idempotent_noop() -> None:
    machine = _machine()
    machine.apply_submission_ack(_ack(), NOW)
    machine.apply_fill(_fill("e1", "0.001", "60000"), LATER)
    again = machine.apply_fill(_fill("e1", "0.001", "60000"), LATER)
    assert again is None
    assert machine.filled_qty == Decimal("0.001")


def test_fill_from_terminal_status_is_rejected() -> None:
    machine = _machine(status=InternalOrderStatus.FILLED)
    with pytest.raises(InvalidOrderTransitionError, match="not allowed from status"):
        machine.apply_fill(_fill("e1", "0.001", "60000"), LATER)


def test_fill_with_mismatched_symbol_is_rejected() -> None:
    machine = _machine()
    machine.apply_submission_ack(_ack(), NOW)
    bad = _fill("e1", "0.001", "60000").model_copy(update={"symbol": "ETHUSDT"})
    with pytest.raises(InvalidOrderTransitionError, match="does not match"):
        machine.apply_fill(bad, LATER)


def test_cancel_keeps_executed_volume() -> None:
    machine = _machine()
    machine.apply_submission_ack(_ack(), NOW)
    machine.apply_fill(_fill("e1", "0.001", "60000"), LATER)
    transition = machine.apply_cancel(LATER, reason="user request")
    assert machine.status == InternalOrderStatus.CANCELED
    assert transition.reason == "user request"
    assert machine.filled_qty == Decimal("0.001")
    assert machine.avg_fill_price == Decimal("60000")


# --- UNKNOWN_SUBMISSION ---


def test_timeout_marks_submission_unknown() -> None:
    machine = _machine()
    transition = machine.mark_submission_unknown(NOW, reason="timeout")
    assert machine.status == InternalOrderStatus.UNKNOWN_SUBMISSION
    assert transition.from_status == InternalOrderStatus.PENDING_SUBMISSION


def test_unknown_submission_resolves_via_reconciliation() -> None:
    machine = _machine()
    machine.mark_submission_unknown(NOW)
    machine.resolve_unknown(InternalOrderStatus.ACKNOWLEDGED, LATER, reason="order found")
    assert machine.status == InternalOrderStatus.ACKNOWLEDGED


def test_unknown_submission_cannot_resolve_to_itself() -> None:
    machine = _machine()
    machine.mark_submission_unknown(NOW)
    with pytest.raises(InvalidOrderTransitionError, match="cannot resolve"):
        machine.resolve_unknown(InternalOrderStatus.UNKNOWN_SUBMISSION, LATER)


def test_discovered_fill_resolves_unknown_submission() -> None:
    machine = _machine()
    machine.mark_submission_unknown(NOW)
    transition = machine.apply_fill(_fill("e1", "0.001", "60000"), LATER)
    assert transition is not None
    assert machine.status == InternalOrderStatus.PARTIALLY_FILLED


# --- UNPROTECTED ---


@pytest.mark.parametrize(
    "source",
    [InternalOrderStatus.ACKNOWLEDGED, InternalOrderStatus.PARTIALLY_FILLED],
)
def test_mark_unprotected_from_active_states(source: InternalOrderStatus) -> None:
    machine = _machine(status=source)
    transition = machine.mark_unprotected(NOW, reason="protection unconfirmed")
    assert machine.status == InternalOrderStatus.UNPROTECTED
    assert machine.is_terminal
    assert transition.reason == "protection unconfirmed"


def test_mark_unprotected_from_pending_is_rejected() -> None:
    machine = _machine()
    with pytest.raises(InvalidOrderTransitionError, match="is not allowed"):
        machine.mark_unprotected(NOW)


# --- Маппинг статусов Bybit → internal ---


@pytest.mark.parametrize("wire", list(BybitOrderStatus))
def test_every_bybit_status_is_mapped(wire: BybitOrderStatus) -> None:
    internal = map_bybit_status(wire.value)
    assert internal == BYBIT_TO_INTERNAL[wire]
    assert internal in set(InternalOrderStatus)


def test_bybit_partially_filled_canceled_maps_to_canceled() -> None:
    # Bybit §8.6: отмена входа с исполненным объёмом — терминальный CANCELED.
    assert map_bybit_status("PartiallyFilledCanceled") == InternalOrderStatus.CANCELED


def test_bybit_conditional_statuses_map_to_acknowledged_or_canceled() -> None:
    assert map_bybit_status("Untriggered") == InternalOrderStatus.ACKNOWLEDGED
    assert map_bybit_status("Triggered") == InternalOrderStatus.ACKNOWLEDGED
    assert map_bybit_status("Active") == InternalOrderStatus.ACKNOWLEDGED
    assert map_bybit_status("Deactivated") == InternalOrderStatus.CANCELED


def test_unknown_bybit_status_is_rejected_not_guessed() -> None:
    with pytest.raises(InvalidOrderTransitionError, match="Unknown Bybit orderStatus"):
        map_bybit_status("Suspended")


def test_mapping_table_covers_all_wire_values() -> None:
    assert set(BYBIT_TO_INTERNAL) == set(BybitOrderStatus)


# --- Доменные события переходов ---


def test_transition_builds_order_updated_envelope() -> None:
    machine = _machine()
    machine.apply_submission_ack(_ack(), NOW)
    transition = machine.apply_fill(_fill("e1", "0.002", "65000.5"), LATER)

    event = build_order_updated_event(
        transition,
        event_id="evt-1",
        timestamp_utc=LATER,
        filled_qty=machine.filled_qty,
        avg_fill_price=machine.avg_fill_price,
        correlation_id="corr-1",
        sequence=7,
    )

    assert event.type == EventChannel.ORDER_UPDATED
    assert event.source == EventSource.PLATFORM
    assert event.order_id == "ord-1"
    assert event.sequence == 7
    assert event.payload.from_status == InternalOrderStatus.ACKNOWLEDGED
    assert event.payload.to_status == InternalOrderStatus.FILLED
    assert event.payload.filled_qty == Decimal("0.002")
    assert event.payload.avg_fill_price == Decimal("65000.5")
    assert event.model_dump(mode="json")["payload"]["filled_qty"] == "0.002"
