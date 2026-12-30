"""Конечный автомат жизненного цикла ордера и маппинг статусов Bybit.

The order lifecycle is owned by the platform, never by the exchange:
`PENDING_SUBMISSION → ACKNOWLEDGED → PARTIALLY_FILLED / FILLED / CANCELED /
REJECTED`, with two safety branches — `UNKNOWN_SUBMISSION` (ответ на отправку
утерян, Bybit-спека §8.3: никаких слепых повторов до сверки по `orderLinkId`)
and `UNPROTECTED` (у исполненного/принятого входа нет подтверждённой защиты,
новые входы блокируются). Terminal statuses (`FILLED`, `CANCELED`, `REJECTED`,
`UNPROTECTED`) never transition anywhere; an attempt raises
`InvalidOrderTransitionError` (HTTP 409 for API callers).

Маппинг статусов Bybit V5 (orderStatus спота) зафиксирован ниже и сверен с
ADR-0002; статусы `Untriggered`/`Triggered`/`Active`/`Deactivated` относятся
к условным/защитным ордерам — их семантику подтверждения защиты обрабатывает
SpotExitManager (T2.8), здесь они сведены к внутренним состояниям автомата.

The FSM is a pure in-memory aggregate: it accumulates filled volume and the
volume-weighted average price as `Decimal` and records every transition as a
domain event payload ready to be wrapped into the `order.updated` channel
envelope (`src/domain/events.py`).
"""

from datetime import datetime
from decimal import Decimal
from enum import StrEnum

from pydantic import BaseModel, Field

from src.domain.common import UtcDatetime, WireDecimal
from src.domain.events import EventChannel, EventSource, PlatformEvent
from src.domain.trading.enums import InternalOrderStatus, OrderSide
from src.domain.trading.models import Fill, SubmissionAck
from src.exceptions import InvalidOrderTransitionError


class BybitOrderStatus(StrEnum):
    """Bybit V5 spot `orderStatus` wire values (verified in ADR-0002).

    `Untriggered`/`Triggered`/`Active`/`Deactivated` встречаются у
    conditional/TP-SL заявок; для обычных spot-ордеров основной набор —
    `Created`, `New`, `PartiallyFilled`, `PartiallyFilledCanceled`, `Filled`,
    `Cancelled`, `Rejected`.
    """

    CREATED = "Created"
    NEW = "New"
    REJECTED = "Rejected"
    PARTIALLY_FILLED = "PartiallyFilled"
    PARTIALLY_FILLED_CANCELED = "PartiallyFilledCanceled"
    FILLED = "Filled"
    CANCELLED = "Cancelled"
    UNTRIGGERED = "Untriggered"
    TRIGGERED = "Triggered"
    ACTIVE = "Active"
    DEACTIVATED = "Deactivated"


# Таблица маппинга Bybit → внутренний статус (Bybit-спека §7, ADR-0002).
# `PartiallyFilledCanceled` — отмена с уже исполненным объёмом (§8.6): для
# автомата ордера это терминальный CANCELED, исполненный объём сохраняется.
BYBIT_TO_INTERNAL: dict[BybitOrderStatus, InternalOrderStatus] = {
    BybitOrderStatus.CREATED: InternalOrderStatus.ACKNOWLEDGED,
    BybitOrderStatus.NEW: InternalOrderStatus.ACKNOWLEDGED,
    BybitOrderStatus.REJECTED: InternalOrderStatus.REJECTED,
    BybitOrderStatus.PARTIALLY_FILLED: InternalOrderStatus.PARTIALLY_FILLED,
    BybitOrderStatus.PARTIALLY_FILLED_CANCELED: InternalOrderStatus.CANCELED,
    BybitOrderStatus.FILLED: InternalOrderStatus.FILLED,
    BybitOrderStatus.CANCELLED: InternalOrderStatus.CANCELED,
    # Conditional / TP-SL заявки: приняты к исполнению/ожидают триггера.
    BybitOrderStatus.UNTRIGGERED: InternalOrderStatus.ACKNOWLEDGED,
    BybitOrderStatus.TRIGGERED: InternalOrderStatus.ACKNOWLEDGED,
    BybitOrderStatus.ACTIVE: InternalOrderStatus.ACKNOWLEDGED,
    BybitOrderStatus.DEACTIVATED: InternalOrderStatus.CANCELED,
}

# Допустимые переходы внутреннего автомата. Terminal-состояния (FILLED,
# CANCELED, REJECTED, UNPROTECTED) имеют пустое множество исходящих.
ALLOWED_TRANSITIONS: dict[InternalOrderStatus, frozenset[InternalOrderStatus]] = {
    InternalOrderStatus.PENDING_SUBMISSION: frozenset(
        {
            InternalOrderStatus.ACKNOWLEDGED,
            InternalOrderStatus.REJECTED,
            InternalOrderStatus.UNKNOWN_SUBMISSION,
        }
    ),
    # UNKNOWN_SUBMISSION разрешается сверкой (reconciler, T2.7) в любое
    # известное состояние, кроме возврата в PENDING_SUBMISSION.
    InternalOrderStatus.UNKNOWN_SUBMISSION: frozenset(
        {
            InternalOrderStatus.ACKNOWLEDGED,
            InternalOrderStatus.PARTIALLY_FILLED,
            InternalOrderStatus.FILLED,
            InternalOrderStatus.CANCELED,
            InternalOrderStatus.REJECTED,
        }
    ),
    InternalOrderStatus.ACKNOWLEDGED: frozenset(
        {
            InternalOrderStatus.PARTIALLY_FILLED,
            InternalOrderStatus.FILLED,
            InternalOrderStatus.CANCELED,
            InternalOrderStatus.REJECTED,
            InternalOrderStatus.UNPROTECTED,
        }
    ),
    InternalOrderStatus.PARTIALLY_FILLED: frozenset(
        {
            InternalOrderStatus.FILLED,
            InternalOrderStatus.CANCELED,
            InternalOrderStatus.REJECTED,
            InternalOrderStatus.UNPROTECTED,
        }
    ),
    InternalOrderStatus.FILLED: frozenset(),
    InternalOrderStatus.CANCELED: frozenset(),
    InternalOrderStatus.REJECTED: frozenset(),
    InternalOrderStatus.UNPROTECTED: frozenset(),
}


def map_bybit_status(status: str) -> InternalOrderStatus:
    """Перевести Bybit `orderStatus` во внутренний статус платформы.

    Unknown wire values are rejected rather than guessed — a new exchange
    status must be added to `BYBIT_TO_INTERNAL` deliberately.
    """
    try:
        wire = BybitOrderStatus(status)
    except ValueError as exc:
        raise InvalidOrderTransitionError(f"Unknown Bybit orderStatus: {status!r}.") from exc
    return BYBIT_TO_INTERNAL[wire]


class OrderStateTransition(BaseModel):
    """Факт одного перехода автомата — доменное событие перехода.

    Carries no infrastructure fields (`event_id`, sequence); the caller wraps
    it into the `order.updated` envelope when publishing.
    """

    order_link_id: str
    order_id: str | None
    from_status: InternalOrderStatus
    to_status: InternalOrderStatus
    at: UtcDatetime
    reason: str | None = Field(default=None, description="Safe, non-sensitive reason.")


class OrderUpdatedPayload(BaseModel):
    """Payload канала `order.updated` (мастер-план §8, envelope v1)."""

    order_link_id: str
    order_id: str | None
    from_status: InternalOrderStatus
    to_status: InternalOrderStatus
    filled_qty: WireDecimal = Decimal(0)
    avg_fill_price: WireDecimal | None = None
    reason: str | None = None


def build_order_updated_event(
    transition: OrderStateTransition,
    *,
    event_id: str,
    timestamp_utc: datetime,
    filled_qty: Decimal = Decimal(0),
    avg_fill_price: Decimal | None = None,
    correlation_id: str | None = None,
    sequence: int | None = None,
) -> PlatformEvent[OrderUpdatedPayload]:
    """Обернуть переход автомата в типизированный envelope `order.updated`."""
    payload = OrderUpdatedPayload(
        order_link_id=transition.order_link_id,
        order_id=transition.order_id,
        from_status=transition.from_status,
        to_status=transition.to_status,
        filled_qty=filled_qty,
        avg_fill_price=avg_fill_price,
        reason=transition.reason,
    )
    return PlatformEvent[OrderUpdatedPayload](
        type=EventChannel.ORDER_UPDATED,
        event_id=event_id,
        timestamp_utc=timestamp_utc,
        source=EventSource.PLATFORM,
        payload=payload,
        sequence=sequence,
        correlation_id=correlation_id,
        order_id=transition.order_id,
    )


class OrderStateMachine:
    """In-memory aggregate of one order's lifecycle (pure domain, no I/O).

    Aggregates executed volume and the volume-weighted average price
    (`Decimal` only) and records every status change as an
    `OrderStateTransition`. Duplicate fills (`exec_id`) are idempotent no-ops,
    as required by Bybit-спека §8 (at-least-once delivery).
    """

    def __init__(
        self,
        *,
        order_link_id: str,
        symbol: str,
        side: OrderSide,
        order_qty: Decimal,
        status: InternalOrderStatus = InternalOrderStatus.PENDING_SUBMISSION,
    ) -> None:
        self.order_link_id = order_link_id
        self.symbol = symbol
        self.side = side
        self.order_qty = order_qty
        self.status = status
        self.order_id: str | None = None
        self.filled_qty: Decimal = Decimal(0)
        self.avg_fill_price: Decimal | None = None
        self.transitions: list[OrderStateTransition] = []
        self._seen_exec_ids: set[str] = set()

    @property
    def is_terminal(self) -> bool:
        """Terminal statuses never transition anywhere."""
        return not ALLOWED_TRANSITIONS[self.status]

    def transition_to(
        self,
        to_status: InternalOrderStatus,
        at: datetime,
        *,
        reason: str | None = None,
    ) -> OrderStateTransition:
        """Выполнить переход, если он разрешён таблицей автомата."""
        allowed = ALLOWED_TRANSITIONS[self.status]
        if to_status not in allowed:
            raise InvalidOrderTransitionError(
                f"Order {self.order_link_id}: transition "
                f"{self.status.value} → {to_status.value} is not allowed."
            )
        transition = OrderStateTransition(
            order_link_id=self.order_link_id,
            order_id=self.order_id,
            from_status=self.status,
            to_status=to_status,
            at=at,
            reason=reason,
        )
        self.status = to_status
        self.transitions.append(transition)
        return transition

    def apply_submission_ack(self, ack: SubmissionAck, at: datetime) -> OrderStateTransition:
        """Применить ответ биржи на отправку ордера (ack/reject)."""
        if ack.order_id is not None:
            self.order_id = ack.order_id
        if ack.accepted:
            return self.transition_to(InternalOrderStatus.ACKNOWLEDGED, at)
        return self.transition_to(
            InternalOrderStatus.REJECTED, at, reason=ack.reject_reason
        )

    def mark_submission_unknown(
        self, at: datetime, *, reason: str | None = None
    ) -> OrderStateTransition:
        """Пометить отправку как неизвестную (таймаут POST, потерянный ACK).

        По Bybit-спеке §8.3 повторять ордер вслепую нельзя: состояние
        проверяется по `orderLinkId`/истории до любого повтора.
        """
        return self.transition_to(
            InternalOrderStatus.UNKNOWN_SUBMISSION, at, reason=reason
        )

    def resolve_unknown(
        self, to_status: InternalOrderStatus, at: datetime, *, reason: str | None = None
    ) -> OrderStateTransition:
        """Разрешить UNKNOWN_SUBMISSION сверкой (reconciler) в известное состояние."""
        if to_status == InternalOrderStatus.UNKNOWN_SUBMISSION:
            raise InvalidOrderTransitionError(
                f"Order {self.order_link_id}: cannot resolve UNKNOWN_SUBMISSION "
                "to itself."
            )
        return self.transition_to(to_status, at, reason=reason)

    def apply_fill(self, fill: Fill, at: datetime) -> OrderStateTransition | None:
        """Применить исполнение: накопить объём и среднюю цену.

        Возвращает переход, только если его нужно публиковать в `order.updated`
        (FILLED при достижении полного объёма, разрешение UNKNOWN_SUBMISSION);
        повторный `exec_id` — идемпотентный no-op. Первый частичный fill из
        ACKNOWLEDGED переводит автомат в PARTIALLY_FILLED с записью перехода в
        `transitions`, но возвращает None: исполнения публикуются отдельно по
        каналу `execution.created`, как и дополнительные fills в
        PARTIALLY_FILLED.
        """
        if fill.symbol != self.symbol:
            raise InvalidOrderTransitionError(
                f"Order {self.order_link_id}: fill symbol {fill.symbol!r} "
                f"does not match order symbol {self.symbol!r}."
            )
        if fill.exec_id in self._seen_exec_ids:
            return None
        if fill.qty <= 0:
            raise InvalidOrderTransitionError(
                f"Order {self.order_link_id}: fill qty must be positive."
            )
        if self.status not in (
            InternalOrderStatus.ACKNOWLEDGED,
            InternalOrderStatus.PARTIALLY_FILLED,
            InternalOrderStatus.UNKNOWN_SUBMISSION,
        ):
            raise InvalidOrderTransitionError(
                f"Order {self.order_link_id}: fill is not allowed from status "
                f"{self.status.value}."
            )
        self._seen_exec_ids.add(fill.exec_id)

        previous_cost = (self.avg_fill_price or Decimal(0)) * self.filled_qty
        new_qty = self.filled_qty + fill.qty
        self.avg_fill_price = (previous_cost + fill.price * fill.qty) / new_qty
        self.filled_qty = new_qty

        if self.filled_qty >= self.order_qty:
            return self.transition_to(InternalOrderStatus.FILLED, at)
        if self.status == InternalOrderStatus.UNKNOWN_SUBMISSION:
            return self.transition_to(InternalOrderStatus.PARTIALLY_FILLED, at)
        if self.status == InternalOrderStatus.ACKNOWLEDGED:
            self.transition_to(InternalOrderStatus.PARTIALLY_FILLED, at)
        return None

    def apply_cancel(self, at: datetime, *, reason: str | None = None) -> OrderStateTransition:
        """Отмена заявки (Bybit §8.6: исполненный объём при этом сохраняется)."""
        return self.transition_to(InternalOrderStatus.CANCELED, at, reason=reason)

    def apply_reject(self, at: datetime, *, reason: str | None = None) -> OrderStateTransition:
        """Отклонение заявки биржей."""
        return self.transition_to(InternalOrderStatus.REJECTED, at, reason=reason)

    def mark_unprotected(self, at: datetime, *, reason: str | None = None) -> OrderStateTransition:
        """Пометить вход как незащищённый (защита не подтверждена).

        По Bybit-спеке §8.7 при потере защиты новые входы блокируются; для
        автомата ордера это терминальное состояние — восстановление ведётся
        внешним reconciler'ом/SpotExitManager (T2.8).
        """
        return self.transition_to(InternalOrderStatus.UNPROTECTED, at, reason=reason)
