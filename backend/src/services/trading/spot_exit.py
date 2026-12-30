"""Проверка native Spot TP/SL без синтетической пары независимых Sell (T2.8).

Bybit V5 документирует attached TP/SL при Spot Limit Buy, но поле
parentOrderLinkId документировано лишь для futures/options. Поэтому здесь
нет эвристики «похожая цена/время = наш child». Связь конкретных native
children регистрируется по проверенному demo/testnet evidence, затем каждый
reconcile заново проверяет биржевые заявки, исполнения и остаток.

Для отдельно исполненного Market Buy безопасная API-конструкция ещё не
доказана: UNPROTECTED, блок новых входов, без автоматической liquidation.
Любая торговая команда проходит через TradingService.
"""

import logging
from collections.abc import Sequence
from contextlib import suppress
from dataclasses import dataclass, replace
from datetime import datetime
from decimal import ROUND_DOWN, Decimal
from typing import Literal

from src.core.clock import UtcNow, system_utc_now
from src.domain.autopilot import SCALP_SYMBOLS
from src.domain.common import TradingEnvironment
from src.domain.trading.enums import (
    InternalOrderStatus,
    OrderFilter,
    OrderSide,
    OrderType,
    ProtectionState,
    TpSlOrderType,
)
from src.domain.trading.models import (
    AssetBalance,
    ExchangeOrder,
    Fill,
    OrderIntent,
    ProtectionStatus,
    SpotOrderRequest,
)
from src.exceptions import AppError, DomainValidationError, NotFoundError, RepositoryError
from src.services.ports.bybit import BybitAccountGateway, BybitTradingGateway, ExactOrderReadGateway
from src.services.ports.protection import NativeStopExitDecision
from src.services.ports.trading import (
    NativeStopSubmissionProof,
    OrderJournal,
    TradingJournalRepository,
)
from src.services.trading import TradingService, order_link_id_for

logger = logging.getLogger(__name__)

_ZERO = Decimal(0)
_ACTIVE = frozenset({InternalOrderStatus.ACKNOWLEDGED, InternalOrderStatus.PARTIALLY_FILLED})
_NATIVE_DUAL = frozenset({"OcoOrder", "BidirectionalTpslOrder"})
_TRIGGERED = frozenset({"OcoTriggerByTp", "OcoTriggerBySl", "OcoTriggerByBySl"})


@dataclass(frozen=True)
class _Snapshot:
    orders: dict[str, ExchangeOrder]
    fills: list[Fill]
    balances: list[AssetBalance]
    started_at: datetime


class SpotExitManager:
    """Сохраняет фактическую защиту входа и безопасно убирает конфликтующие exits."""

    def __init__(
        self,
        trading: TradingService,
        trading_gateway: BybitTradingGateway,
        account_gateway: BybitAccountGateway,
        journal: TradingJournalRepository,
        *,
        environment: TradingEnvironment,
        max_history_pages: int = 20,
        quote_asset: str = "USDT",
        utc_now: UtcNow = system_utc_now,
    ) -> None:
        if max_history_pages < 1:
            raise ValueError("max_history_pages must be positive")
        if not quote_asset:
            raise ValueError("quote_asset must be non-empty")
        self._trading = trading
        self._reads = trading_gateway
        self._account = account_gateway
        self._journal = journal
        self._environment = environment
        self._max_history_pages = max_history_pages
        self._quote_asset = quote_asset
        self._utc_now = utc_now

    async def place_limit_entry(
        self,
        request: SpotOrderRequest,
        *,
        actor: str,
        idempotency_key: str,
        correlation_id: str | None = None,
    ) -> OrderIntent:
        """Отправить Limit Buy с attached SL/TP через общий риск-контур.

        Принятие заявки не подтверждает существование защиты. Первую
        проверку выполняет reconcile_protection после private WS/REST fills.
        """
        self._validate_entry_request(request)
        intent = await self._trading.place_order(
            request,
            actor=actor,
            idempotency_key=idempotency_key,
            correlation_id=correlation_id,
        )
        existing = await self._journal.get_protection_status(intent.order_link_id)
        if existing is None:
            await self._save(
                ProtectionStatus(
                    entry_id=intent.order_link_id,
                    environment=self._environment,
                    state=ProtectionState.PENDING_CONFIRMATION,
                    stop_price=request.stop_loss,
                    take_profit_price=request.take_profit,
                    protected_qty=_ZERO,
                    detail="Entry accepted; native child association and quantity are unconfirmed.",
                    checked_at=self._utc_now(),
                ),
                actor=actor,
            )
        return intent

    async def protect_entry(
        self,
        entry_id: str,
        stop_price: Decimal,
        take_profit_price: Decimal | None,
    ) -> ProtectionStatus:
        """Проверить заранее прикреплённую защиту; постфактум Sell не создавать.

        Для Market Buy и несовпадающих attached цен результат UNPROTECTED.
        Отдельная API-конструкция для таких входов требует demo-доказательства.
        """
        entry = await self._entry(entry_id)
        existing = await self._journal.get_protection_status(entry_id)
        status = self._status(entry, existing).model_copy(
            update={
                "stop_price": stop_price,
                "take_profit_price": take_profit_price,
                "checked_at": self._utc_now(),
            }
        )
        request = entry.intent.request
        if (
            request.order_type != OrderType.LIMIT
            or request.stop_loss != stop_price
            or request.take_profit != take_profit_price
        ):
            with suppress(AppError):
                status, _ = self._quantities(entry, status, await self._snapshot(entry))
            status = self._unprotected(
                status, "Post-fill Spot protection is not proven; no independent Sell orders sent."
            )
            return await self._save(status)
        return await self.reconcile_protection(entry_id)

    async def bind_native_protection(
        self,
        entry_id: str,
        protection_order_ids: Sequence[str],
        *,
        actor: str,
        evidence_reference: str,
    ) -> ProtectionStatus:
        """Проверить demo/testnet evidence связи входа и конкретных native children.

        Это явная регистрация исследованной связи, а не автоматическая
        привязка по ценам. Одной декларации недостаточно: API должен
        подтвердить тип native child, цены, полный net-объём и untriggered
        состояние. Live binding заблокирован до внешней demo-приёмки T2.8.
        """
        if self._environment not in ("demo", "testnet"):
            raise DomainValidationError(
                "Native Spot association may only be verified in demo/testnet."
            )
        ids = list(protection_order_ids)
        if (
            not actor.strip()
            or not evidence_reference.strip()
            or not ids
            or any(not order_id.strip() for order_id in ids)
            or len(ids) != len(set(ids))
        ):
            raise DomainValidationError(
                "Binding requires actor, evidence and distinct exchange ids."
            )
        entry = await self._entry(entry_id)
        status = self._status(entry, await self._journal.get_protection_status(entry_id))
        if status.protection_order_ids and set(status.protection_order_ids) != set(ids):
            raise DomainValidationError("Existing native bindings cannot be replaced or forgotten.")
        status = status.model_copy(
            update={
                "protection_order_ids": ids,
                "association_verified": False,
                "evidence_reference": evidence_reference,
                "checked_at": self._utc_now(),
            }
        )
        try:
            snapshot = await self._snapshot(entry)
            status, complete = self._quantities(entry, status, snapshot)
            children = [
                snapshot.orders[order_id] for order_id in ids if order_id in snapshot.orders
            ]
            valid = (
                complete
                and status.entry_qty > status.exited_qty
                and self._native_entry(entry)
                and self._native_coverage(entry, status, children)
                and self._balance_covers(entry, status, snapshot.balances)
            )
            if valid:
                status = status.model_copy(update={"association_verified": True})
                status = self._protected(
                    status, "Native child verified against demo/testnet evidence."
                )
            else:
                status = self._unprotected(
                    status, "Native child evidence does not match exchange state."
                )
        except AppError as error:
            status = self._unprotected(
                status, f"Protection evidence read failed: {type(error).__name__}."
            )
        return await self._save(status, actor=actor)

    async def reconcile_protection(self, entry_id: str) -> ProtectionStatus:
        """Сверить actual children/fills/balance, убрать конфликтующие заявки.

        Cancel ack не считается отменой. После команд повторно читаются API
        ордера/исполнения/кошелёк; новая продажа и аварийная ликвидация здесь
        никогда не создаются. Неизвестные или неполные факты — UNPROTECTED.
        """
        entry = await self._entry(entry_id)
        status = self._status(entry, await self._journal.get_protection_status(entry_id))
        status = status.model_copy(update={"checked_at": self._utc_now()})
        try:
            status = await self._reconcile_facts(entry, status)
        except AppError as error:
            status = self._unprotected(
                status, f"Protection reconciliation failed: {type(error).__name__}."
            )
        return await self._save(status)

    # Блок чтения и проверки фактов

    async def _reconcile_facts(
        self, entry: OrderJournal, status: ProtectionStatus
    ) -> ProtectionStatus:
        snapshot = await self._snapshot(entry)
        status, complete = self._quantities(entry, status, snapshot)
        children = self._children(status, snapshot)
        triggered = any(self._triggered(child) for child in children)
        flat = status.entry_qty == status.exited_qty
        entry_order = self._entry_order(entry, snapshot)
        if status.association_verified and (triggered or flat):
            cancel_ids = self._conflicts(children, flat=status.exited_qty >= status.entry_qty)
            if triggered and entry_order is not None and entry_order.status in _ACTIVE:
                cancel_ids.add(entry_order.order_id or "")
            cancel_ids.discard("")
            if cancel_ids:
                missing_filter = False
                for order_id in sorted(cancel_ids):
                    order_filter = (
                        entry.intent.request.order_filter
                        if entry_order is not None and order_id == entry_order.order_id
                        else snapshot.orders[order_id].order_filter
                    )
                    if order_filter is None:
                        missing_filter = True
                        continue
                    await self._trading.cancel_order(
                        symbol=entry.intent.request.symbol,
                        actor="spot_exit_manager",
                        order_id=order_id,
                        order_filter=order_filter,
                        correlation_id=entry.intent.correlation_id,
                    )
                if missing_filter:
                    return self._unprotected(status, "Native cancellation filter is unverified.")
                snapshot = await self._snapshot(entry)
                status, complete = self._quantities(entry, status, snapshot)
                children = self._children(status, snapshot)
                entry_order = self._entry_order(entry, snapshot)
                if not complete or any(
                    order_id not in snapshot.orders or snapshot.orders[order_id].status in _ACTIVE
                    for order_id in cancel_ids
                ):
                    return self._unprotected(status, "Conflicting cancellation is unconfirmed.")
                if not self._balance_covers(entry, status, snapshot.balances):
                    return self._unprotected(status, "Wallet changed during exit reconciliation.")
                flat = status.entry_qty == status.exited_qty

        if not complete:
            return self._unprotected(status, "Execution facts are incomplete.")
        if status.exited_qty > status.entry_qty:
            return self._unprotected(status, "Exit volume exceeds net entry volume.")
        if not self._balance_covers(entry, status, snapshot.balances):
            return self._unprotected(status, "Wallet does not cover the remaining entry.")
        if len(children) != len(status.protection_order_ids):
            return self._unprotected(status, "A bound native child is missing from exchange state.")
        if flat:
            if (
                entry_order is None
                or entry_order.status in _ACTIVE
                or entry_order.status
                in (
                    InternalOrderStatus.UNKNOWN_SUBMISSION,
                    InternalOrderStatus.PENDING_SUBMISSION,
                )
            ):
                return self._unprotected(
                    status, "Entry can still execute; flat state is not final."
                )
            if any(child.status in _ACTIVE for child in children):
                return self._unprotected(status, "Flat entry still has active native exits.")
            return self._protected(status, "Entry is terminal and net inventory is flat.")
        if not self._native_entry(entry):
            return self._unprotected(
                status, "Post-fill Spot protection is not proven; no Sell orders sent."
            )
        if not status.association_verified:
            return self._unprotected(
                status, "Spot child association requires verified demo/testnet evidence."
            )
        if self._native_coverage(entry, status, children):
            return self._protected(
                status, "Confirmed native children cover the complete net entry."
            )
        return self._unprotected(
            status, "Native protection is absent, triggered or has conflicting volume."
        )

    async def _entry(self, entry_id: str) -> OrderJournal:
        entry = await self._journal.get_order_journal(entry_id)
        if entry is None:
            raise NotFoundError(f"Entry '{entry_id}' not found.")
        if entry.intent.request.side != OrderSide.BUY:
            raise DomainValidationError("Spot protection requires a Buy entry.")
        if entry.intent.environment != self._environment:
            raise DomainValidationError("Entry must have an explicit matching trading environment.")
        return entry

    async def _snapshot(self, entry: OrderJournal) -> _Snapshot:
        started_at = self._utc_now()
        symbol = entry.intent.request.symbol
        orders = await self._reads.open_orders(symbol)
        cursor: str | None = None
        seen: set[str] = set()
        for _ in range(self._max_history_pages):
            page, cursor = await self._reads.order_history(symbol, cursor=cursor)
            orders.extend(page)
            if cursor is None:
                break
            if cursor in seen:
                raise DomainValidationError("Order history cursor repeated.")
            seen.add(cursor)
        else:
            raise DomainValidationError("Order history is incomplete.")
        fills = [*entry.fills, *await self._reads.executions(symbol)]
        balances = await self._account.balances()
        by_id: dict[str, ExchangeOrder] = {}
        for order in orders:
            self._check_environment(order.environment)
            if order.symbol != symbol:
                raise DomainValidationError("Order snapshot belongs to another symbol.")
            if order.order_id and (
                order.order_id not in by_id or order.updated_at >= by_id[order.order_id].updated_at
            ):
                by_id[order.order_id] = order
        by_exec: dict[str, Fill] = {}
        for fill in fills:
            self._check_environment(fill.environment)
            if fill.symbol != symbol:
                raise DomainValidationError("Execution belongs to another symbol.")
            previous = by_exec.get(fill.exec_id)
            if previous is not None and any(
                getattr(previous, key) != getattr(fill, key)
                for key in ("symbol", "side", "qty", "price", "fee", "fee_asset")
            ):
                raise DomainValidationError("Duplicate execution facts disagree.")
            by_exec.setdefault(fill.exec_id, fill)
        for balance in balances:
            self._check_environment(balance.environment)
        return _Snapshot(by_id, list(by_exec.values()), balances, started_at)

    def _quantities(
        self, entry: OrderJournal, status: ProtectionStatus, snapshot: _Snapshot
    ) -> tuple[ProtectionStatus, bool]:
        base = self._base_asset(entry)
        entry_order = self._entry_order(entry, snapshot)
        entry_ids = {order.order_id for order in (entry.order, entry_order) if order is not None}
        buys = [
            fill
            for fill in snapshot.fills
            if fill.side == OrderSide.BUY
            and (
                fill.order_link_id == entry.intent.order_link_id
                or (fill.order_id is not None and fill.order_id in entry_ids)
            )
        ]
        gross_entry = sum((fill.qty for fill in buys), _ZERO)
        net_entry = gross_entry - sum((fill.fee for fill in buys if fill.fee_asset == base), _ZERO)
        known_gross = max(
            (order.filled_qty for order in (entry.order, entry_order) if order is not None),
            default=_ZERO,
        )
        complete = gross_entry >= known_gross and net_entry >= 0
        exited = _ZERO
        for order_id in status.protection_order_ids:
            sells = [
                fill
                for fill in snapshot.fills
                if fill.order_id == order_id and fill.side == OrderSide.SELL
            ]
            gross_exit = sum((fill.qty for fill in sells), _ZERO)
            order = snapshot.orders.get(order_id)
            if order is not None and gross_exit < order.filled_qty:
                complete = False
            exited += gross_exit + sum(
                (fill.fee for fill in sells if fill.fee_asset == base), _ZERO
            )
        # Исчезновение старых фактов из REST не обнуляет известный остаток.
        if gross_entry < status.entry_qty or exited < status.exited_qty:
            complete = False
        return status.model_copy(
            update={
                "entry_qty": net_entry
                if complete
                else max(net_entry, status.entry_qty, known_gross),
                "exited_qty": max(exited, status.exited_qty),
                "checked_at": snapshot.started_at,
            }
        ), complete

    @staticmethod
    def _entry_order(entry: OrderJournal, snapshot: _Snapshot) -> ExchangeOrder | None:
        matching = [
            order
            for order in snapshot.orders.values()
            if order.order_link_id == entry.intent.order_link_id
        ]
        if entry.order is not None:
            matching.append(entry.order)
        if not matching:
            return None
        return max(
            matching,
            key=lambda order: (order.filled_qty, order.status not in _ACTIVE, order.updated_at),
        )

    @staticmethod
    def _children(status: ProtectionStatus, snapshot: _Snapshot) -> list[ExchangeOrder]:
        return [
            snapshot.orders[key] for key in status.protection_order_ids if key in snapshot.orders
        ]

    def _native_coverage(
        self, entry: OrderJournal, status: ProtectionStatus, children: Sequence[ExchangeOrder]
    ) -> bool:
        request = entry.intent.request
        if len(children) != len(status.protection_order_ids) or not children:
            return False
        remaining = status.entry_qty - status.exited_qty
        coverage = _ZERO
        for child in children:
            if (
                child.side != OrderSide.SELL
                or child.symbol != request.symbol
                or child.status not in _ACTIVE
                or child.exchange_status != "Untriggered"
                or self._triggered(child)
                or child.filled_qty != 0
                or child.qty <= 0
                or (child.leaves_qty is not None and child.leaves_qty != child.qty)
                or request.sl_order_type != child.order_type.value
                or (
                    request.take_profit is not None
                    and request.tp_order_type != child.order_type.value
                )
            ):
                return False
            if child.order_type == OrderType.LIMIT:
                if request.take_profit is not None:
                    if (
                        child.tp_limit_price != request.tp_limit_price
                        or child.sl_limit_price != request.sl_limit_price
                    ):
                        return False
                elif (
                    child.sl_limit_price if child.sl_limit_price is not None else child.price
                ) != request.sl_limit_price:
                    return False
            if request.take_profit is not None:
                if (
                    child.stop_order_type not in _NATIVE_DUAL
                    or child.take_profit != request.take_profit
                    or child.stop_loss != request.stop_loss
                ):
                    return False
            elif (
                child.stop_order_type not in ("tpslOrder", "StopLoss", "PartialStopLoss")
                or child.trigger_price != request.stop_loss
            ):
                return False
            coverage += child.leaves_qty if child.leaves_qty is not None else child.qty
        return coverage == remaining

    @staticmethod
    def _native_entry(entry: OrderJournal) -> bool:
        request = entry.intent.request
        try:
            SpotExitManager._validate_entry_request(request)
        except DomainValidationError:
            return False
        return True

    @staticmethod
    def _triggered(order: ExchangeOrder) -> bool:
        return (
            order.filled_qty > 0
            or order.exchange_status in ("Triggered", "Active", "PartiallyFilled", "Filled")
            or order.oco_trigger_by in _TRIGGERED
        )

    def _balance_covers(
        self, entry: OrderJournal, status: ProtectionStatus, balances: Sequence[AssetBalance]
    ) -> bool:
        base = self._base_asset(entry)
        required = status.entry_qty - status.exited_qty
        if required < 0:
            return False
        return any(
            balance.asset == base
            and balance.free >= 0
            and balance.locked >= 0
            and balance.total >= required
            for balance in balances
        )

    def _base_asset(self, entry: OrderJournal) -> str:
        symbol = entry.intent.request.symbol
        if not symbol.endswith(self._quote_asset) or symbol == self._quote_asset:
            raise DomainValidationError("Entry symbol does not match the configured quote asset.")
        return symbol.removesuffix(self._quote_asset)

    def _check_environment(self, environment: TradingEnvironment | None) -> None:
        if environment is not None and environment != self._environment:
            raise DomainValidationError(
                "Protection facts belong to a different trading environment."
            )

    @staticmethod
    def _conflicts(children: Sequence[ExchangeOrder], *, flat: bool) -> set[str]:
        return {
            child.order_id
            for child in children
            if child.order_id
            and child.status in _ACTIVE
            and (flat or not SpotExitManager._triggered(child))
        }

    @staticmethod
    def _validate_entry_request(request: SpotOrderRequest) -> None:
        if (
            request.side != OrderSide.BUY
            or request.order_type != OrderType.LIMIT
            or request.order_filter != OrderFilter.ORDER
            or request.price is None
            or request.stop_loss is None
            or request.stop_loss <= 0
            or request.stop_loss >= request.price
            or (request.take_profit is not None and request.take_profit <= request.price)
            or request.sl_order_type is None
            or (request.take_profit is not None and request.tp_order_type is None)
            or request.qty <= 0
        ):
            raise DomainValidationError(
                "Native protection requires Limit Buy with valid attached SL/TP."
            )
        if request.sl_order_type == TpSlOrderType.LIMIT and request.sl_limit_price is None:
            raise DomainValidationError("Limit stop-loss requires sl_limit_price.")

    def _status(self, entry: OrderJournal, existing: ProtectionStatus | None) -> ProtectionStatus:
        if existing is not None:
            self._check_environment(existing.environment)
            return existing
        gross = sum((fill.qty for fill in entry.fills if fill.side == OrderSide.BUY), _ZERO)
        known_qty = entry.order.filled_qty if entry.order is not None else _ZERO
        base = self._base_asset(entry)
        known_qty = (
            gross - sum((fill.fee for fill in entry.fills if fill.fee_asset == base), _ZERO)
            if gross >= known_qty
            else known_qty
        )
        return ProtectionStatus(
            entry_id=entry.intent.order_link_id,
            environment=self._environment,
            state=ProtectionState.UNPROTECTED,
            stop_price=entry.intent.request.stop_loss,
            take_profit_price=entry.intent.request.take_profit,
            protected_qty=_ZERO,
            entry_qty=known_qty,
        )

    @staticmethod
    def _unprotected(status: ProtectionStatus, detail: str) -> ProtectionStatus:
        return status.model_copy(
            update={
                "state": ProtectionState.UNPROTECTED,
                "protected_qty": _ZERO,
                "detail": detail,
            }
        )

    @staticmethod
    def _protected(status: ProtectionStatus, detail: str) -> ProtectionStatus:
        return status.model_copy(
            update={
                "state": ProtectionState.PROTECTED,
                "protected_qty": status.entry_qty - status.exited_qty,
                "detail": detail,
            }
        )

    async def _save(
        self, status: ProtectionStatus, *, actor: str = "spot_exit_manager"
    ) -> ProtectionStatus:
        if status.checked_at is None:
            status = status.model_copy(update={"checked_at": self._utc_now()})
        await self._journal.save_protection_status(status, commit=False)
        saved = await self._journal.get_protection_status(status.entry_id)
        if saved is None:
            raise RepositoryError("Saved protection status is missing.")
        status = saved
        await self._journal.record_audit_entry(
            actor=actor,
            action="spot_exit.protection_checked",
            payload=status.model_dump(mode="json"),
            created_at=self._utc_now(),
        )
        log = logger.warning if status.state == ProtectionState.UNPROTECTED else logger.info
        log(
            "🛡️ Spot protection: entry=%s state=%s detail=%s",
            status.entry_id,
            status.state,
            status.detail,
        )
        return status


class DemoNativeStopProtection(SpotExitManager):
    """One explicitly allocated native SL plus application TP for supported DEMO entries.

    The composition root supplies a TradingService backed by the cycle's
    ExitQueuedTradingJournal. ``ensure`` only prepares a durable outbox intent;
    the runtime claims and dispatches it. Native identity comes from that exact
    persisted request/link, never from an attached child or matching prices.
    The application must cancel/reconcile this stop before another allocated
    exit, and must keep entries paused while such an exit is being prepared.
    """

    _TERMINAL = frozenset(
        {"Filled", "Cancelled", "Rejected", "Deactivated", "PartiallyFilledCanceled"}
    )
    _PROVENANCE = "standalone-native-stop:v1:"

    def __init__(
        self,
        trading: TradingService,
        trading_gateway: BybitTradingGateway,
        account_gateway: BybitAccountGateway,
        journal: TradingJournalRepository,
        *,
        environment: TradingEnvironment = "demo",
        max_history_pages: int = 20,
        quote_asset: str = "USDT",
        utc_now: UtcNow = system_utc_now,
    ) -> None:
        if environment != "demo":
            raise DomainValidationError("Standalone native stops are enabled only in DEMO.")
        super().__init__(
            trading,
            trading_gateway,
            account_gateway,
            journal,
            environment=environment,
            max_history_pages=max_history_pages,
            quote_asset=quote_asset,
            utc_now=utc_now,
        )

    @staticmethod
    def key(entry_id: str) -> str:
        return f"demo-native-stop:v1:{entry_id}"

    @classmethod
    def link(cls, entry_id: str) -> str:
        return order_link_id_for(cls.key(entry_id))

    @classmethod
    def provenance(cls, entry_id: str) -> str:
        return f"{cls._PROVENANCE}{entry_id}:{cls.link(entry_id)}"

    @staticmethod
    def _floor(quantity: Decimal, step: Decimal) -> Decimal:
        if not step.is_finite() or step <= 0 or not quantity.is_finite() or quantity < 0:
            raise DomainValidationError("Native stop requires a positive quantity step.")
        return (quantity / step).to_integral_value(rounding=ROUND_DOWN) * step

    async def _demo_entry(self, entry_id: str) -> OrderJournal:
        entry = await self._entry(entry_id)
        request = entry.intent.request
        if request.symbol not in SCALP_SYMBOLS:
            raise DomainValidationError("DEMO native stop symbol is unsupported.")
        guard = request.admission_guard
        if request.symbol not in {"BTCUSDT", "ETHUSDT"} and (
            guard is None or guard.source != "scalp_v1" or guard.signal_id is None
        ):
            raise DomainValidationError("This native stop requires an admitted scalp entry.")
        if request.order_filter != OrderFilter.ORDER or any(
            value is not None
            for value in (
                request.trigger_price,
                request.take_profit,
                request.stop_loss,
                request.tp_order_type,
                request.sl_order_type,
                request.tp_limit_price,
                request.sl_limit_price,
            )
        ):
            raise DomainValidationError(
                "Standalone protection requires an entry without attached exits."
            )
        return entry

    def _standalone_status(
        self, entry: OrderJournal, existing: ProtectionStatus | None
    ) -> ProtectionStatus:
        status = self._status(entry, existing)
        if (
            existing is not None
            and (existing.protection_order_ids or existing.evidence_reference)
            and existing.evidence_reference != self.provenance(entry.intent.order_link_id)
        ):
            raise DomainValidationError("Existing protection provenance cannot be replaced.")
        return status

    async def ensure(
        self,
        entry_id: str,
        *,
        stop_price: Decimal,
        take_profit_price: Decimal | None,
        quantity_step: Decimal,
        reference_price: Decimal,
        actor: str,
    ) -> ProtectionStatus:
        """Prepare exactly one allocated stop after a terminal, completely read entry.

        No network create occurs here. A repeated call discovers the same
        durable intent, including UNKNOWN_SUBMISSION; it never re-arms a
        terminal stop. A raw create ACK is never sufficient for PROTECTED.
        """
        if (
            not actor.strip()
            or not stop_price.is_finite()
            or not reference_price.is_finite()
            or stop_price <= 0
            or (
                take_profit_price is not None
                and (not take_profit_price.is_finite() or take_profit_price <= stop_price)
            )
        ):
            raise DomainValidationError("Native stop/app TP prices are invalid.")
        self._floor(_ZERO, quantity_step)
        entry = await self._demo_entry(entry_id)
        status = self._standalone_status(entry, await self._journal.get_protection_status(entry_id))
        existing_stop = await self._journal.get_order_journal(self.link(entry_id))
        if existing_stop is not None:
            if (
                not self._own_stop_shape(entry, existing_stop)
                or existing_stop.intent.request.trigger_price != stop_price
            ):
                raise DomainValidationError("A persisted native stop cannot be silently changed.")
            if status.evidence_reference is None and not status.protection_order_ids:
                # Recover a crash after atomic intent/allocation prepare but
                # before writing the projection. Identity still comes from
                # that durable allocated intent; there is no second create.
                status = status.model_copy(
                    update={
                        "stop_price": stop_price,
                        "take_profit_price": take_profit_price,
                        "evidence_reference": self.provenance(entry_id),
                        "state": ProtectionState.PENDING_CONFIRMATION,
                    }
                )
                await self._save(status, actor=actor)
            elif status.take_profit_price != take_profit_price:
                raise DomainValidationError(
                    "A persisted application TP cannot be silently changed."
                )
            return await self.reconcile(entry_id, quantity_step=quantity_step)
        if reference_price <= stop_price or (
            take_profit_price is not None and take_profit_price <= reference_price
        ):
            raise DomainValidationError("A new native stop requires an uncrossed exit interval.")
        snapshot = await self._snapshot(entry)
        status, complete = self._quantities(entry, status, snapshot)
        observed_entry = self._entry_order(entry, snapshot)
        if (
            not complete
            or observed_entry is None
            or observed_entry.exchange_status not in self._TERMINAL
            or status.exited_qty != 0
            or status.protection_order_ids
            or not self._balance_covers(entry, status, snapshot.balances)
        ):
            return await self._save(
                self._unprotected(status, "Entry facts are not final and owned.")
            )
        quantity = self._floor(status.entry_qty, quantity_step)
        if quantity <= 0:
            return await self._save(self._unprotected(status, "Only sub-step owned dust remains."))
        request = SpotOrderRequest(
            symbol=entry.intent.request.symbol,
            side=OrderSide.SELL,
            order_type=OrderType.MARKET,
            qty=quantity,
            order_filter=OrderFilter.TP_SL,
            trigger_price=stop_price,
        )
        # The caller's allocated journal reserves only this entry's proven net.
        await self._trading.prepare_order(
            request,
            actor=actor,
            idempotency_key=self.key(entry_id),
            correlation_id=entry.intent.correlation_id,
        )
        status = status.model_copy(
            update={
                "state": ProtectionState.PENDING_CONFIRMATION,
                "stop_price": stop_price,
                "take_profit_price": take_profit_price,
                "protected_qty": _ZERO,
                "association_verified": False,
                "evidence_reference": self.provenance(entry_id),
                "checked_at": self._utc_now(),
                "detail": "Allocated native SL queued; application TP; REST confirmation pending.",
            }
        )
        return await self._save(status, actor=actor)

    def _own_stop_shape(self, entry: OrderJournal, stop: OrderJournal) -> bool:
        entry_id = entry.intent.order_link_id
        request = stop.intent.request
        return (
            stop.intent.environment == "demo"
            and stop.intent.order_link_id == self.link(entry_id)
            and request.order_link_id in (None, self.link(entry_id))
            and request.symbol == entry.intent.request.symbol
            and request.symbol in SCALP_SYMBOLS
            and request.side == OrderSide.SELL
            and request.order_type == OrderType.MARKET
            and request.order_filter == OrderFilter.TP_SL
            and request.trigger_price is not None
            and request.trigger_price > 0
            and request.slippage_tolerance is None
            and all(
                value is None
                for value in (
                    request.take_profit,
                    request.stop_loss,
                    request.tp_order_type,
                    request.sl_order_type,
                    request.tp_limit_price,
                    request.sl_limit_price,
                )
            )
        )

    async def _read_missing_stop(
        self, stop: OrderJournal, status: ProtectionStatus
    ) -> ExchangeOrder | None:
        reads = self._reads
        if not isinstance(reads, ExactOrderReadGateway):
            return None
        known = stop.order
        order_id = known.order_id if known is not None else None
        if order_id is None and len(status.protection_order_ids) == 1:
            order_id = status.protection_order_ids[0]
        if not order_id:
            return None
        if status.protection_order_ids and status.protection_order_ids != [order_id]:
            raise DomainValidationError("Known native-stop identities disagree.")
        terminal_status = (
            known.exchange_status
            if known is not None and known.exchange_status in self._TERMINAL
            else None
        )
        observed = await reads.read_order_by_id(
            stop.intent.request.symbol,
            order_id=order_id,
            order_filter=OrderFilter.TP_SL,
            terminal_status=terminal_status,
        )
        if observed is not None:
            self._check_environment(observed.environment)
            if (
                observed.order_id != order_id
                or observed.order_link_id != stop.intent.order_link_id
                or observed.order_filter not in (None, OrderFilter.TP_SL)
                or (known is not None and observed.filled_qty < known.filled_qty)
                or (terminal_status is not None and observed.exchange_status not in self._TERMINAL)
            ):
                raise DomainValidationError(
                    "Exact native-stop read returned a conflicting identity."
                )
        return observed

    async def _stop_facts(
        self, entry: OrderJournal, status: ProtectionStatus
    ) -> tuple[ProtectionStatus, bool, ExchangeOrder, _Snapshot]:
        entry_id = entry.intent.order_link_id
        stop = await self._journal.get_order_journal(self.link(entry_id))
        if stop is None or not self._own_stop_shape(entry, stop):
            raise DomainValidationError("Persisted allocated native-stop intent is missing.")
        if status.evidence_reference != self.provenance(entry_id):
            raise DomainValidationError("Native-stop provenance is missing.")
        snapshot = await self._snapshot(replace(entry, fills=[*entry.fills, *stop.fills]))
        matching = [
            order
            for order in snapshot.orders.values()
            if order.order_link_id == self.link(entry_id)
        ]
        if not matching:
            # A recently cancelled stop disappears from open orders and from unfiltered history.
            # Use positive exact exchange evidence to complete the snapshot, never a cancel ACK.
            exact = await self._read_missing_stop(stop, status)
            if exact is not None and exact.order_id is not None:
                listed = snapshot.orders.get(exact.order_id)
                if listed is not None and (
                    listed.order_link_id or listed.updated_at > exact.updated_at
                ):
                    raise DomainValidationError(
                        "Exact native-stop read disagrees with the snapshot."
                    )
                matching.append(exact)
                snapshot = replace(snapshot, orders={**snapshot.orders, exact.order_id: exact})
        if len(matching) != 1:
            raise DomainValidationError("Exact native-stop REST identity is not confirmed.")
        observed = matching[0]
        request = stop.intent.request
        if (
            observed.order_id is None
            or observed.symbol != request.symbol
            or observed.side != request.side
            or observed.order_type != request.order_type
            or observed.qty != request.qty
            or observed.trigger_price != request.trigger_price
            or status.stop_price != request.trigger_price
            or (
                stop.order is not None
                and stop.order.order_id is not None
                and stop.order.order_id != observed.order_id
            )
            or (status.protection_order_ids and status.protection_order_ids != [observed.order_id])
            or observed.stop_order_type not in {"tpslOrder", "StopLoss", "PartialStopLoss"}
        ):
            raise DomainValidationError("Native-stop REST facts disagree with its own request.")
        status = status.model_copy(update={"protection_order_ids": [observed.order_id]})
        status, complete = self._quantities(entry, status, snapshot)
        return status, complete, observed, snapshot

    async def _never_submitted_facts(
        self,
        entry: OrderJournal,
        status: ProtectionStatus,
        expected: Literal["queued", "cancelled"],
    ) -> ProtectionStatus | None:
        """A local cancellation is terminal only behind the durable no-claim fence."""
        proof = self._journal
        entry_id = entry.intent.order_link_id
        if (
            not isinstance(proof, NativeStopSubmissionProof)
            or await proof.native_stop_submission_state(entry_id) != expected
        ):
            return None
        snapshot = await self._snapshot(entry)
        stop_link = self.link(entry_id)
        if any(order.order_link_id == stop_link for order in snapshot.orders.values()) or any(
            fill.order_link_id == stop_link for fill in snapshot.fills
        ):
            return None
        status, complete = self._quantities(entry, status, snapshot)
        entry_order = self._entry_order(entry, snapshot)
        if (
            not complete
            or status.exited_qty != 0
            or entry_order is None
            or entry_order.exchange_status not in self._TERMINAL
            or not self._balance_covers(entry, status, snapshot.balances)
            or await proof.native_stop_submission_state(entry_id) != expected
        ):
            return None
        return status

    async def _persist_stop(self, observed: ExchangeOrder, snapshot: _Snapshot) -> None:
        # This filter is proven by the exact persisted request, not inferred
        # from stopOrderType. REST does not necessarily echo orderFilter.
        observed = observed.model_copy(
            update={
                "environment": "demo",
                "order_filter": OrderFilter.TP_SL,
            }
        )
        await self._journal.save_exchange_order(observed, commit=False)
        await self._journal.append_fills(
            [
                fill.model_copy(update={"environment": "demo"})
                for fill in snapshot.fills
                if fill.order_id == observed.order_id and fill.side == OrderSide.SELL
            ],
            commit=False,
        )
        await self._journal.update_intent_status(
            observed.order_link_id,
            observed.status,
            commit=False,
        )

    async def reconcile(self, entry_id: str, *, quantity_step: Decimal) -> ProtectionStatus:
        entry = await self._demo_entry(entry_id)
        status = self._standalone_status(entry, await self._journal.get_protection_status(entry_id))
        try:
            queued = await self._never_submitted_facts(entry, status, "queued")
            if queued is not None:
                return await self._save(
                    queued.model_copy(
                        update={
                            "state": ProtectionState.PENDING_CONFIRMATION,
                            "association_verified": False,
                            "protected_qty": _ZERO,
                            "detail": "Allocated native SL is queued and has never been claimed.",
                        }
                    )
                )
            status, complete, observed, snapshot = await self._stop_facts(entry, status)
            remaining = status.entry_qty - status.exited_qty
            quantity = self._floor(remaining, quantity_step)
            entry_order = self._entry_order(entry, snapshot)
            if (
                not complete
                or remaining < 0
                or entry_order is None
                or entry_order.exchange_status not in self._TERMINAL
                or not self._balance_covers(entry, status, snapshot.balances)
            ):
                return await self._save(
                    self._unprotected(status, "Native-stop fills are incomplete.")
                )
            await self._persist_stop(observed, snapshot)
            terminal = observed.exchange_status in self._TERMINAL
            if terminal and quantity == 0:
                status = status.model_copy(
                    update={
                        "state": ProtectionState.PROTECTED,
                        "association_verified": True,
                        "protected_qty": _ZERO,
                        "checked_at": self._utc_now(),
                        "detail": f"Native stop terminal; residual dust {remaining} below step.",
                    }
                )
            elif (
                observed.exchange_status == "Untriggered"
                and observed.filled_qty == 0
                and observed.leaves_qty == quantity
                and observed.qty == quantity
                and quantity > 0
            ):
                status = status.model_copy(
                    update={
                        "state": ProtectionState.PROTECTED,
                        "association_verified": True,
                        "protected_qty": quantity,
                        "confirmed_quantity_step": quantity_step,
                        "checked_at": self._utc_now(),
                        "detail": (
                            "Confirmed allocated native SL; application TP; "
                            f"dust {remaining - quantity}."
                        ),
                    }
                )
            else:
                status = self._unprotected(status, "Native stop is terminal or already triggering.")
        except AppError as error:
            status = self._unprotected(
                status, f"Native-stop facts unconfirmed: {type(error).__name__}."
            )
        return await self._save(status)

    async def cancel_for_exit(
        self,
        entry_id: str,
        *,
        quantity_step: Decimal,
        actor: str,
    ) -> NativeStopExitDecision:
        """Cancel this exact stop and settle a trigger/cancel race before selling.

        A partially filled triggered stop remains the sole seller until its
        terminal state and all executions have been confirmed. Unknown reads
        and cancel ACKs alone return ``can_place_exit=False``.
        """
        self._floor(_ZERO, quantity_step)
        entry = await self._demo_entry(entry_id)
        status = self._standalone_status(entry, await self._journal.get_protection_status(entry_id))
        observed = None
        allowed, remaining, detail = False, _ZERO, "Native-stop cancellation is unconfirmed."
        try:
            if (
                isinstance(self._journal, NativeStopSubmissionProof)
                and await self._journal.native_stop_submission_state(entry_id) == "queued"
            ):
                await self._journal.cancel_queued_native_stop(
                    entry_id, actor=actor, now=self._utc_now()
                )
            cancelled = await self._never_submitted_facts(entry, status, "cancelled")
            if cancelled is not None:
                remaining = self._floor(cancelled.entry_qty - cancelled.exited_qty, quantity_step)
                detail = (
                    "Exact allocated native stop cancelled locally before any submission claim."
                )
                status = self._unprotected(cancelled, detail)
                await self._save(status, actor=actor)
                return NativeStopExitDecision(
                    can_place_exit=remaining > 0,
                    remaining_qty=remaining,
                    entry_qty=status.entry_qty,
                    stop_exited_qty=status.exited_qty,
                    stop_order_link_id=self.link(entry_id),
                    stop_order_id=None,
                    detail=detail,
                )
            status, complete, observed, snapshot = await self._stop_facts(entry, status)
            if observed.exchange_status == "Untriggered" and observed.filled_qty == 0:
                # A rejected/unknown cancel may have raced a fill. Its result
                # never authorizes another seller; read exact terminal facts.
                with suppress(AppError):
                    await self._trading.cancel_order(
                        symbol=entry.intent.request.symbol,
                        actor=actor,
                        order_link_id=self.link(entry_id),
                        order_filter=OrderFilter.TP_SL,
                        correlation_id=entry.intent.correlation_id,
                    )
                status, complete, observed, snapshot = await self._stop_facts(entry, status)
            if complete and observed.exchange_status in self._TERMINAL:
                entry_order = self._entry_order(entry, snapshot)
                remaining = self._floor(status.entry_qty - status.exited_qty, quantity_step)
                if (
                    entry_order is not None
                    and entry_order.exchange_status in self._TERMINAL
                    and self._balance_covers(entry, status, snapshot.balances)
                ):
                    await self._persist_stop(observed, snapshot)
                    allowed, detail = remaining > 0, "Exact native stop terminal; fills reconciled."
                    status = status.model_copy(update={"association_verified": True})
            status = self._unprotected(status, detail)
        except AppError as error:
            detail = f"Native-stop cancellation unresolved: {type(error).__name__}."
            status = self._unprotected(status, detail)
        await self._save(status, actor=actor)
        return NativeStopExitDecision(
            can_place_exit=allowed,
            remaining_qty=remaining,
            entry_qty=status.entry_qty,
            stop_exited_qty=status.exited_qty,
            stop_order_link_id=self.link(entry_id),
            stop_order_id=observed.order_id if observed is not None else None,
            detail=detail,
        )
