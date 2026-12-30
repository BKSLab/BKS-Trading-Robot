"""Идемпотентная REST-сверка торгового журнала (T2.7; spec §8).

Отсутствие заявки в ограниченной истории не доказывает, что POST не дошёл.
Новые входы остаются заблокированы, пока исход отправки неизвестен. Общая
проекция жизненного цикла находится в lifecycle.py и используется также WS.
"""

import logging
from collections.abc import Callable
from dataclasses import dataclass

from src.core.clock import UtcNow, system_utc_now
from src.domain.common import TradingEnvironment
from src.domain.trading.enums import InternalOrderStatus
from src.domain.trading.models import ExchangeOrder, Fill, OrderIntent
from src.exceptions import AppError
from src.services.ports.bybit import BybitAccountGateway, BybitTradingGateway
from src.services.ports.trading import TradingJournalRepository, UnclaimedSubmissionProof
from src.services.trading.lifecycle import LifecycleProjection, OrderLifecycleService

logger = logging.getLogger(__name__)


@dataclass
class ReconcileReport:
    """Итоги одного прогона; unresolved сохраняет необходимость повторной сверки."""

    unknown_resolved: int = 0
    pending_rejected: int = 0
    orders_mirrored: int = 0
    fills_appended: int = 0
    cycles_opened: int = 0
    unknown_exchange_orders: int = 0
    errors: int = 0
    balance_verified: bool = False
    unresolved: int = 0


@dataclass
class _SymbolState:
    orders: dict[str, ExchangeOrder]
    fills: list[Fill]
    history_complete: bool


class ReconciliationService:
    """REST-восстановление intent/order/fills/cycle после сбоев и рестарта."""

    def __init__(
        self,
        trading_gateway: BybitTradingGateway,
        account_gateway: BybitAccountGateway,
        journal: TradingJournalRepository,
        symbols: tuple[str, ...],
        *,
        environment: TradingEnvironment | None = None,
        utc_now: UtcNow = system_utc_now,
        history_max_pages: int = 10,
        in_flight: Callable[[str], bool] | None = None,
    ) -> None:
        self._trading_gateway = trading_gateway
        self._account_gateway = account_gateway
        self._journal = journal
        self._symbols = symbols
        self._environment = environment
        self._utc_now = utc_now
        self._history_max_pages = history_max_pages
        self._in_flight = in_flight
        self._lifecycle = OrderLifecycleService(journal, utc_now=utc_now)

    # Блок публичных сверок

    async def reconcile_unknown_submissions(self) -> ReconcileReport:
        """Разрешить UNKNOWN_SUBMISSION только по положительным фактам биржи.

        Пустые open orders/history/executions оставляют исход неизвестным.
        Слепых повторов POST нет; повторная доставка fills идемпотентна.
        """
        intents = await self._journal.intents_with_status(InternalOrderStatus.UNKNOWN_SUBMISSION)
        if self._environment is not None:
            intents = [intent for intent in intents if intent.environment == self._environment]
        return await self._reconcile(intents, verify_balances=False)

    async def reconcile_on_startup(self) -> ReconcileReport:
        """Сверить все статусы журнала, биржевые заявки, исполнения и баланс.

        ACK/PARTIAL могли исполниться за время простоя. Terminal intent тоже
        проверяются: старый сбой между статусом и TradeCycle не должен терять
        исполненный объём или логическую сделку.
        """
        return await self._reconcile(await self._all_intents(), verify_balances=True)

    async def reconcile_orders(self) -> ReconcileReport:
        """Периодически восстановить также ACK/PARTIAL и недописанные сделки."""
        return await self._reconcile(await self._all_intents(), verify_balances=False)

    # Блок сверки снимков

    async def _all_intents(self) -> list[OrderIntent]:
        # Сначала фиксируем кандидатов: смена статуса не обработает intent дважды.
        intents: dict[str, OrderIntent] = {}
        for status in InternalOrderStatus:
            for intent in await self._journal.intents_with_status(status):
                if self._environment is None or intent.environment == self._environment:
                    intents[intent.order_link_id] = intent
        return list(intents.values())

    async def _reconcile(
        self, intents: list[OrderIntent], *, verify_balances: bool
    ) -> ReconcileReport:
        report = ReconcileReport()
        symbols = tuple(dict.fromkeys((*self._symbols, *(i.request.symbol for i in intents))))
        for symbol in symbols:
            try:
                state = await self._fetch_symbol_state(symbol)
            except AppError as error:
                report.errors += 1
                report.unresolved += sum(
                    intent.request.symbol == symbol
                    and intent.status
                    in (
                        InternalOrderStatus.UNKNOWN_SUBMISSION,
                        InternalOrderStatus.PENDING_SUBMISSION,
                    )
                    for intent in intents
                )
                logger.error("❌ reconcile: %s fetch failed: %s", symbol, error.detail)
                continue
            if not state.history_complete:
                report.errors += 1
                logger.warning(
                    "⚠️ reconcile: order history truncated (symbol=%s, max_pages=%s)",
                    symbol,
                    self._history_max_pages,
                )
            for order in state.orders.values():
                if await self._journal.get_order_journal(order.order_link_id) is None:
                    report.unknown_exchange_orders += 1
                    await self._audit(
                        "startup.unknown_exchange_order",
                        {
                            "symbol": order.symbol,
                            "order_id": order.order_id,
                            "order_link_id": order.order_link_id,
                            "status": order.status.value,
                        },
                    )
            for intent in intents:
                if intent.request.symbol != symbol:
                    continue
                if self._in_flight is not None and self._in_flight(intent.order_link_id):
                    continue
                if (
                    intent.status == InternalOrderStatus.PENDING_SUBMISSION
                    and intent.order_link_id not in state.orders
                    and not any(fill.order_link_id == intent.order_link_id for fill in state.fills)
                    and isinstance(self._journal, UnclaimedSubmissionProof)
                    and await self._journal.order_submission_never_claimed(intent.order_link_id)
                ):
                    # Durable QUEUED/no-claim evidence proves there was no POST yet.
                    # Empty REST alone never exempts attempted or legacy submissions.
                    continue
                # Ошибка проекции завершает прогон: закрытие сессии откатит
                # staging, продолжение могло бы случайно закоммитить его частично.
                projection = await self._lifecycle.apply_observation(
                    intent.order_link_id,
                    state.orders.get(intent.order_link_id),
                    state.fills,
                )
                self._count_projection(report, projection, intent.order_link_id in state.orders)
                if (
                    projection.from_status != projection.order.status
                    or projection.fills_appended
                    or projection.cycle_opened
                ):
                    await self._audit(
                        "reconcile.resolve",
                        {
                            "intent_id": intent.intent_id,
                            "order_link_id": intent.order_link_id,
                            "from_status": projection.from_status.value,
                            "to_status": projection.order.status.value,
                            "order_id": projection.order.order_id,
                            "fills_appended": projection.fills_appended,
                        },
                    )
        if verify_balances:
            report.balance_verified = await self._verify_balances(report)
        logger.info(
            "🔁 reconcile: mirrored=%s fills=%s unknown_resolved=%s "
            "cycles=%s unresolved=%s errors=%s",
            report.orders_mirrored,
            report.fills_appended,
            report.unknown_resolved,
            report.cycles_opened,
            report.unresolved,
            report.errors,
        )
        return report

    @staticmethod
    def _count_projection(
        report: ReconcileReport, projection: LifecycleProjection, observed: bool
    ) -> None:
        report.orders_mirrored += int(observed)
        report.fills_appended += projection.fills_appended
        report.cycles_opened += int(projection.cycle_opened)
        report.unresolved += int(projection.unresolved)
        if (
            projection.from_status == InternalOrderStatus.UNKNOWN_SUBMISSION
            and projection.order.status != InternalOrderStatus.UNKNOWN_SUBMISSION
        ):
            report.unknown_resolved += 1
        if (
            projection.from_status == InternalOrderStatus.PENDING_SUBMISSION
            and projection.order.status == InternalOrderStatus.REJECTED
        ):
            report.pending_rejected += 1

    # Блок чтения состояния биржи

    async def _fetch_symbol_state(self, symbol: str) -> _SymbolState:
        """Ограниченная история даёт положительные факты, не доказательство отсутствия."""
        orders = {
            order.order_link_id: order for order in await self._trading_gateway.open_orders(symbol)
        }
        cursor: str | None = None
        history_complete = False
        for _ in range(self._history_max_pages):
            page, cursor = await self._trading_gateway.order_history(symbol, cursor=cursor)
            for order in page:
                # Живой снимок приоритетнее исторического дубликата.
                orders.setdefault(order.order_link_id, order)
            if cursor is None:
                history_complete = True
                break
        return _SymbolState(
            orders=orders,
            fills=await self._trading_gateway.executions(symbol),
            history_complete=history_complete,
        )

    async def _verify_balances(self, report: ReconcileReport) -> bool:
        try:
            await self._account_gateway.balances()
        except AppError as error:
            report.errors += 1
            await self._journal.record_risk_event(
                reason="BALANCE_UNVERIFIED",
                context={"detail": f"startup balance verification failed: {error.detail}"},
                symbol=None,
                created_at=self._utc_now(),
            )
            return False
        return True

    async def _audit(self, action: str, payload: dict[str, object]) -> None:
        await self._journal.record_audit_entry(
            actor="reconciliation-service",
            action=action,
            payload=payload,
            created_at=self._utc_now(),
        )
