"""Общая проекция REST/WS фактов в торговый журнал (T2.7).

Чтение биржи остаётся у вызывающего сервиса. Здесь order/fills/cycle/intent
сохраняются одной транзакцией: upsert заявки удерживает блокировку строки,
после него журнал перечитывается, а commit выполняет обновление intent.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from decimal import Decimal

from src.core.clock import UtcNow, system_utc_now
from src.domain.common import TradingEnvironment
from src.domain.trading.enums import InternalOrderStatus, OrderSide, TradeCycleStatus
from src.domain.trading.models import ExchangeOrder, Fill, TradeCycle
from src.domain.trading.order_state import ALLOWED_TRANSITIONS
from src.exceptions import (
    DomainValidationError,
    InvalidOrderTransitionError,
    NotFoundError,
    RepositoryError,
)
from src.services.ports.trading import OrderJournal, TradingJournalRepository

_TERMINAL_STATUSES = frozenset(
    {
        InternalOrderStatus.FILLED,
        InternalOrderStatus.CANCELED,
        InternalOrderStatus.REJECTED,
        InternalOrderStatus.UNPROTECTED,
    }
)


@dataclass(frozen=True)
class LifecycleProjection:
    """Подтверждённый результат одной транзакционной проекции."""

    order: ExchangeOrder
    from_status: InternalOrderStatus
    fills_appended: int
    cycle_opened: bool
    unresolved: bool


class OrderLifecycleService:
    """Восстановление состояния по накопленным фактам, без сетевых запросов."""

    def __init__(
        self,
        journal: TradingJournalRepository,
        *,
        environment: TradingEnvironment | None = None,
        utc_now: UtcNow = system_utc_now,
    ) -> None:
        self._journal = journal
        self._environment = environment
        self._utc_now = utc_now

    async def apply_observation(
        self,
        order_link_id: str,
        observed: ExchangeOrder | None = None,
        fills: Sequence[Fill] = (),
    ) -> LifecycleProjection:
        """Применить снимок и исполнения к существующему намерению.

        Отсутствие снимка не доказывает отказ биржи. При неизвестной отправке
        частичные fills сохраняют UNKNOWN_SUBMISSION; полный объём разрешает
        FILLED. Journal fills участвуют в объёме, VWAP и сделке при каждом
        вызове, даже если исполнения уже выпали из REST-истории.

        Raises:
            NotFoundError: Намерения платформы с таким orderLinkId нет.
            InvalidOrderTransitionError: Факты относятся к другой заявке.
            RepositoryError: Запись не завершена; вызывающий закрывает сессию.
        """
        entry = await self._journal.get_order_journal(order_link_id)
        if entry is None:
            raise NotFoundError(f"Order intent '{order_link_id}' not found.")
        if self._environment is not None and entry.intent.environment != self._environment:
            raise NotFoundError("Order intent is outside this execution environment.")
        from_status = entry.intent.status
        incoming = self._matching_fills(entry, observed, fills)
        all_fills = self._merge_fills(entry.fills, incoming)
        for fill in all_fills:
            self._quote_fee(fill)
        projected = self._project_order(entry, observed, all_fills)

        # Upsert сериализует REST и private WS для одной заявки до commit ниже.
        await self._journal.save_exchange_order(projected, commit=False)
        entry = await self._require_journal(order_link_id)
        all_fills = self._merge_fills(entry.fills, incoming)
        projected = self._project_order(entry, observed, all_fills)
        if projected != entry.order:
            await self._journal.save_exchange_order(projected, commit=False)
        appended = await self._journal.append_fills(incoming, commit=False) if incoming else 0

        # SQL upsert может сохранить более новое состояние, чем переданный снимок.
        entry = await self._require_journal(order_link_id)
        if entry.order is None:
            raise RepositoryError("Saved exchange order is missing from the journal.")
        order = entry.order
        cycle_opened = await self._sync_trade_cycle(entry, all_fills)
        await self._journal.update_intent_status(order_link_id, order.status)
        return LifecycleProjection(
            order=order,
            from_status=from_status,
            fills_appended=appended,
            cycle_opened=cycle_opened,
            unresolved=(
                order.status == InternalOrderStatus.UNKNOWN_SUBMISSION
                or sum((fill.qty for fill in all_fills), Decimal(0)) < order.filled_qty
            ),
        )

    # Блок объединения фактов

    async def _require_journal(self, order_link_id: str) -> OrderJournal:
        entry = await self._journal.get_order_journal(order_link_id)
        if entry is None:
            raise RepositoryError("Order journal disappeared during lifecycle projection.")
        return entry

    def _matching_fills(
        self, entry: OrderJournal, observed: ExchangeOrder | None, fills: Sequence[Fill]
    ) -> list[Fill]:
        intent = entry.intent
        if observed is not None and (
            observed.order_link_id != intent.order_link_id
            or observed.symbol != intent.request.symbol
            or observed.side != intent.request.side
        ):
            raise InvalidOrderTransitionError("Order observation does not match its intent.")
        environment = (
            intent.environment
            or (entry.order.environment if entry.order else None)
            or (observed.environment if observed else None)
        )
        if (
            observed is not None
            and observed.environment is not None
            and environment is not None
            and observed.environment != environment
        ):
            raise DomainValidationError("Order observation belongs to a different environment.")
        order_ids = {
            order.order_id for order in (entry.order, observed) if order and order.order_id
        }
        matched = []
        for fill in fills:
            if fill.order_link_id != intent.order_link_id and not (
                fill.order_link_id is None and fill.order_id in order_ids
            ):
                continue
            if (
                fill.symbol != intent.request.symbol
                or fill.side != intent.request.side
                or fill.qty <= 0
            ):
                raise InvalidOrderTransitionError("Execution does not match its order intent.")
            if (
                fill.environment is not None
                and environment is not None
                and (fill.environment != environment)
            ):
                raise DomainValidationError("Execution belongs to a different environment.")
            matched.append(
                fill.model_copy(
                    update={
                        "order_link_id": intent.order_link_id,
                        "environment": fill.environment or environment,
                    }
                )
            )
        return self._merge_fills((), matched)

    @staticmethod
    def _merge_fills(existing: Sequence[Fill], incoming: Sequence[Fill]) -> list[Fill]:
        # Сохранённый execId — неизменяемый факт, повтор не меняет цену/комиссию.
        by_id = {fill.exec_id: fill for fill in incoming}
        by_id.update((fill.exec_id, fill) for fill in existing)
        return sorted(by_id.values(), key=lambda fill: (fill.exchange_time, fill.exec_id))

    def _project_order(
        self, entry: OrderJournal, observed: ExchangeOrder | None, fills: Sequence[Fill]
    ) -> ExchangeOrder:
        intent = entry.intent
        snapshots = [order for order in (entry.order, observed) if order is not None]
        latest = self._accepted_snapshot(entry, observed)
        qty = latest.qty if latest is not None else intent.request.qty
        fill_qty = sum((fill.qty for fill in fills), Decimal(0))
        filled_qty = max([fill_qty, *(order.filled_qty for order in snapshots)])
        avg_price = None
        if fill_qty > 0 and fill_qty >= filled_qty:
            avg_price = sum((fill.price * fill.qty for fill in fills), Decimal(0)) / fill_qty
        elif snapshots:
            most_complete = max(snapshots, key=lambda order: (order.filled_qty, order.updated_at))
            avg_price = most_complete.avg_fill_price
        accepted = observed if latest is observed else None
        status = self._resolved_status(entry, accepted, filled_qty, qty)
        order_id = next(
            (order.order_id for order in reversed(snapshots) if order.order_id), None
        ) or next((fill.order_id for fill in fills if fill.order_id), None)
        timestamps = [order.updated_at for order in (entry.order, accepted) if order is not None]
        timestamps.extend(fill.exchange_time for fill in fills)
        environment = (
            (observed.environment if observed is not None else None)
            or (entry.order.environment if entry.order is not None else None)
            or intent.environment
        )
        return ExchangeOrder(
            order_id=order_id,
            order_link_id=intent.order_link_id,
            symbol=intent.request.symbol,
            side=intent.request.side,
            order_type=latest.order_type if latest is not None else intent.request.order_type,
            qty=qty,
            price=latest.price if latest is not None else intent.request.price,
            filled_qty=filled_qty,
            avg_fill_price=avg_price,
            status=status,
            created_at=latest.created_at if latest is not None else intent.created_at,
            updated_at=max(timestamps) if timestamps else intent.created_at,
            environment=environment,
            **{
                field: (
                    getattr(latest, field)
                    if latest is not None and getattr(latest, field) is not None
                    else getattr(entry.order, field)
                    if entry.order is not None
                    else None
                )
                for field in (
                    "exchange_updated_at",
                    "exchange_status",
                    "stop_order_type",
                    "trigger_price",
                    "take_profit",
                    "stop_loss",
                    "leaves_qty",
                    "oco_trigger_by",
                    "tp_limit_price",
                    "sl_limit_price",
                    "order_filter",
                )
            },
        )

    @classmethod
    def _accepted_snapshot(
        cls, entry: OrderJournal, observed: ExchangeOrder | None
    ) -> ExchangeOrder | None:
        """Версия снимка меняет условия заявки только при допустимом статусе."""
        current = entry.order
        if observed is None:
            return current
        if current is not None:
            # Local ACK/filled projections use the receive clock. Only an actual
            # exchange version can supersede an established exchange snapshot;
            # its first version must not be blocked by a later local ACK clock.
            if observed.exchange_updated_at is None:
                if (
                    current.exchange_updated_at is not None
                    or observed.updated_at < current.updated_at
                ):
                    return current
            elif (
                current.exchange_updated_at is not None
                and observed.exchange_updated_at < current.exchange_updated_at
            ):
                return current
        recorded = [entry.intent.status]
        if current is not None:
            recorded.append(current.status)
        current_qty = current.qty if current is not None else entry.intent.request.qty
        for status in recorded:
            corrective_fill = (
                status in (InternalOrderStatus.CANCELED, InternalOrderStatus.REJECTED)
                and observed.status == InternalOrderStatus.FILLED
                and observed.filled_qty >= current_qty > 0
            )
            if not corrective_fill and not cls._can_advance(status, observed.status):
                return current
        return observed

    @staticmethod
    def _can_advance(current: InternalOrderStatus, observed: InternalOrderStatus) -> bool:
        reachable = {current}
        pending = [current]
        while pending:
            for target in ALLOWED_TRANSITIONS[pending.pop()]:
                if target not in reachable:
                    reachable.add(target)
                    pending.append(target)
        return observed in reachable

    @staticmethod
    def _resolved_status(
        entry: OrderJournal,
        observed: ExchangeOrder | None,
        filled_qty: Decimal,
        order_qty: Decimal,
    ) -> InternalOrderStatus:
        recorded = [entry.intent.status]
        if entry.order is not None:
            recorded.append(entry.order.status)
        if InternalOrderStatus.UNPROTECTED in recorded:
            return InternalOrderStatus.UNPROTECTED
        # Полный фактический объём исправляет даже прежний ошибочный reject/cancel.
        if filled_qty >= order_qty > 0:
            return InternalOrderStatus.FILLED
        if InternalOrderStatus.FILLED in recorded:
            return InternalOrderStatus.FILLED
        for status in reversed(recorded):
            if status in _TERMINAL_STATUSES:
                return status
        if observed is not None and observed.status in _TERMINAL_STATUSES:
            return observed.status
        accepted = (
            any(
                status in (InternalOrderStatus.ACKNOWLEDGED, InternalOrderStatus.PARTIALLY_FILLED)
                for status in recorded
            )
            or observed is not None
        )
        if not accepted:
            return InternalOrderStatus.UNKNOWN_SUBMISSION
        if (
            filled_qty > 0
            or InternalOrderStatus.PARTIALLY_FILLED in recorded
            or (observed is not None and observed.status == InternalOrderStatus.PARTIALLY_FILLED)
        ):
            return InternalOrderStatus.PARTIALLY_FILLED
        return InternalOrderStatus.ACKNOWLEDGED

    # Блок восстановления логической сделки

    async def _sync_trade_cycle(self, entry: OrderJournal, fills: Sequence[Fill]) -> bool:
        order = entry.order
        if order is None or order.side != OrderSide.BUY or not fills:
            return False
        cycle_id = f"tc-{order.order_link_id}"
        cycle = entry.trade_cycle or await self._journal.get_trade_cycle(cycle_id)
        if cycle is None:
            cycle = TradeCycle(
                trade_cycle_id=cycle_id,
                symbol=order.symbol,
                side=order.side,
                entry_fill_ids=[fill.exec_id for fill in fills],
                fees_total=sum((self._quote_fee(fill) for fill in fills), Decimal(0)),
                status=TradeCycleStatus.OPEN,
                opened_at=min(self._utc_now(), *(fill.exchange_time for fill in fills)),
                environment=order.environment,
            )
            await self._journal.save_trade_cycle(cycle, commit=False)
            return True
        known_ids = set(cycle.entry_fill_ids)
        new_fills = [fill for fill in fills if fill.exec_id not in known_ids]
        all_ids = {fill.exec_id for fill in fills}
        fees_total = cycle.fees_total + sum(
            (self._quote_fee(fill) for fill in new_fills), Decimal(0)
        )
        if not cycle.exit_fill_ids and known_ids <= all_ids:
            fees_total = sum((self._quote_fee(fill) for fill in fills), Decimal(0))
        if new_fills or fees_total != cycle.fees_total:
            await self._journal.save_trade_cycle(
                cycle.model_copy(
                    update={
                        "entry_fill_ids": [
                            *cycle.entry_fill_ids,
                            *(fill.exec_id for fill in new_fills),
                        ],
                        "fees_total": fees_total,
                    }
                ),
                commit=False,
            )
        return False

    @staticmethod
    def _quote_fee(fill: Fill) -> Decimal:
        """Комиссия MVP USDT-пар в валюте котировки, включая base-asset fee."""
        if fill.fee == 0:
            return Decimal(0)
        if fill.symbol.endswith("USDT"):
            if fill.fee_asset == "USDT":
                return fill.fee
            if fill.fee_asset == fill.symbol.removesuffix("USDT"):
                return fill.fee * fill.price
        raise DomainValidationError(
            f"Cannot value execution fee in quote currency: {fill.symbol}/{fill.fee_asset}."
        )
