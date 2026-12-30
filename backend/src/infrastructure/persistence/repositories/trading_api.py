"""Read model API и durable outbox отправки (T2.10)."""

from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta
from decimal import Decimal

from sqlalchemy import exists, func, or_, select, update
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from src.db.models import ExchangeOrderRecord, FillRecord, OrderIntentRecord, TradeCycleRecord
from src.db.models.operations import TradingControlRecord
from src.db.models.paper import PaperStateRecord
from src.db.models.runtime import SubmissionOutboxRecord
from src.domain.common import TradingEnvironment
from src.domain.trading.enums import InternalOrderStatus
from src.domain.trading.models import ExchangeOrder, Fill, OrderIntent, TradeCycle
from src.exceptions import RepositoryError
from src.infrastructure.persistence.repositories.trading import (
    TradingJournalRepository,
    _row_to_cycle,
    _row_to_fill,
    _row_to_intent,
    _row_to_order,
)
from src.services.ports.trading import OrderJournal


class QueuedTradingJournal(TradingJournalRepository):
    """Фиксировать intent и QUEUED outbox одним commit перед ответом 202."""

    async def save_intent(self, intent: OrderIntent, *, commit: bool = True) -> None:
        await super().save_intent(intent, commit=False)
        try:
            self.db_session.add(
                SubmissionOutboxRecord(
                    intent_id=intent.intent_id,
                    state="QUEUED",
                    created_at=intent.created_at,
                )
            )
            if commit:
                await self.db_session.commit()
            else:
                await self.db_session.flush()
        except SQLAlchemyError as error:
            await self.db_session.rollback()
            raise RepositoryError("Failed to enqueue order submission.") from error

    async def intents_with_status(self, status: InternalOrderStatus) -> list[OrderIntent]:
        """QUEUED без попытки POST не является неизвестной отправкой."""
        if status != InternalOrderStatus.UNKNOWN_SUBMISSION:
            return await super().intents_with_status(status)
        try:
            rows = await self.db_session.scalars(
                select(OrderIntentRecord).where(
                    OrderIntentRecord.status == status.value,
                    ~exists(
                        select(SubmissionOutboxRecord.intent_id).where(
                            SubmissionOutboxRecord.intent_id == OrderIntentRecord.intent_id,
                            SubmissionOutboxRecord.state == "QUEUED",
                        )
                    ),
                )
            )
            return [_row_to_intent(row) for row in rows]
        except SQLAlchemyError as error:
            await self.db_session.rollback()
            raise RepositoryError("Failed to verify pending submissions.") from error

    async def has_unknown_submission_intents(self) -> bool:
        """Блокировать только действительно начатые/legacy неизвестные отправки."""
        return bool(await self.intents_with_status(InternalOrderStatus.UNKNOWN_SUBMISSION))


class TradingApiRepository:
    def __init__(self, session: AsyncSession, environment: TradingEnvironment) -> None:
        self._session = session
        self._environment = environment

    async def entries_paused(self) -> bool:
        """Read durable operator pause; database failure never permits an entry."""
        try:
            return bool(
                await self._session.scalar(
                    select(TradingControlRecord.entries_paused).where(
                        TradingControlRecord.environment == self._environment,
                    )
                )
            )
        except SQLAlchemyError as error:
            await self._session.rollback()
            raise RepositoryError("Failed to verify entry pause.") from error

    async def has_restorable_paper_state(self) -> bool:
        """Only the durable gateway factory validates/decodes an existing paper snapshot."""
        try:
            return bool(
                await self._session.scalar(
                    select(
                        exists().where(PaperStateRecord.environment == "paper"),
                    )
                )
            )
        except SQLAlchemyError as error:
            await self._session.rollback()
            raise RepositoryError("Failed to verify durable paper state.") from error

    async def has_previous_paper_attempt(self) -> bool:
        """Never reseed a prior paper account or ambiguous legacy execution mode."""
        intent_scope = or_(
            OrderIntentRecord.environment == "paper", OrderIntentRecord.environment.is_(None)
        )
        try:
            return bool(
                await self._session.scalar(
                    select(
                        or_(
                            exists().where(
                                SubmissionOutboxRecord.intent_id == OrderIntentRecord.intent_id,
                                intent_scope,
                                SubmissionOutboxRecord.started_at.is_not(None),
                            ),
                            exists().where(
                                or_(
                                    FillRecord.environment == "paper",
                                    FillRecord.environment.is_(None),
                                )
                            ),
                            exists().where(
                                or_(
                                    ExchangeOrderRecord.environment == "paper",
                                    ExchangeOrderRecord.environment.is_(None),
                                ),
                                ExchangeOrderRecord.filled_qty > 0,
                            ),
                            exists().where(
                                intent_scope,
                                OrderIntentRecord.status.not_in(["CANCELED", "REJECTED"]),
                                ~exists().where(
                                    SubmissionOutboxRecord.intent_id == OrderIntentRecord.intent_id,
                                    SubmissionOutboxRecord.state == "QUEUED",
                                ),
                            ),
                        )
                    )
                )
            )
        except SQLAlchemyError as error:
            await self._session.rollback()
            raise RepositoryError("Failed to verify paper session continuity.") from error

    async def order(self, identifier: str) -> OrderJournal | None:
        """Намерение текущей среды по intent_id или orderLinkId."""
        try:
            link = await self._session.scalar(
                select(OrderIntentRecord.order_link_id).where(
                    OrderIntentRecord.environment == self._environment,
                    or_(
                        OrderIntentRecord.intent_id == identifier,
                        OrderIntentRecord.order_link_id == identifier,
                    ),
                )
            )
            return (
                await TradingJournalRepository(self._session).get_order_journal(link)
                if link
                else None
            )
        except SQLAlchemyError as error:
            await self._session.rollback()
            raise RepositoryError("Failed to read order.") from error

    async def orders(
        self, limit: int, offset: int
    ) -> list[tuple[OrderIntent, ExchangeOrder | None, Decimal]]:
        """Ограниченная страница журнала без N+1 чтения fills."""
        try:
            fills = (
                select(
                    FillRecord.order_link_id,
                    func.sum(FillRecord.qty).label("confirmed_qty"),
                )
                .group_by(FillRecord.order_link_id)
                .subquery()
            )
            rows = await self._session.execute(
                select(OrderIntentRecord, ExchangeOrderRecord, fills.c.confirmed_qty)
                .outerjoin(
                    ExchangeOrderRecord,
                    ExchangeOrderRecord.order_link_id == OrderIntentRecord.order_link_id,
                )
                .outerjoin(fills, fills.c.order_link_id == OrderIntentRecord.order_link_id)
                .where(OrderIntentRecord.environment == self._environment)
                .order_by(OrderIntentRecord.created_at.desc(), OrderIntentRecord.intent_id)
                .limit(limit)
                .offset(offset)
            )
            return [
                (
                    _row_to_intent(intent),
                    _row_to_order(order) if order else None,
                    quantity or Decimal(0),
                )
                for intent, order, quantity in rows
            ]
        except SQLAlchemyError as error:
            await self._session.rollback()
            raise RepositoryError("Failed to list orders.") from error

    async def executions(self, limit: int, offset: int) -> list[Fill]:
        """Фактические исполнения текущей среды, Decimal без преобразования в float."""
        try:
            rows = await self._session.scalars(
                select(FillRecord)
                .where(FillRecord.environment == self._environment)
                .order_by(FillRecord.exchange_time.desc(), FillRecord.exec_id)
                .limit(limit)
                .offset(offset)
            )
            return [_row_to_fill(row) for row in rows]
        except SQLAlchemyError as error:
            await self._session.rollback()
            raise RepositoryError("Failed to list executions.") from error

    async def trades(self, limit: int, offset: int) -> list[TradeCycle]:
        """Логические сделки текущей среды."""
        try:
            rows = await self._session.scalars(
                select(TradeCycleRecord)
                .where(TradeCycleRecord.environment == self._environment)
                .order_by(TradeCycleRecord.opened_at.desc(), TradeCycleRecord.trade_cycle_id)
                .limit(limit)
                .offset(offset)
            )
            return [_row_to_cycle(row) for row in rows]
        except SQLAlchemyError as error:
            await self._session.rollback()
            raise RepositoryError("Failed to list trade cycles.") from error

    async def queued(self, limit: int = 20) -> list[OrderIntent]:
        """QUEUED остаётся доказательством отсутствия попытки POST после рестарта."""
        try:
            rows = await self._session.scalars(
                select(OrderIntentRecord)
                .join(
                    SubmissionOutboxRecord,
                    SubmissionOutboxRecord.intent_id == OrderIntentRecord.intent_id,
                )
                .where(
                    SubmissionOutboxRecord.state == "QUEUED",
                    SubmissionOutboxRecord.started_at.is_(None),
                    OrderIntentRecord.environment == self._environment,
                )
                .order_by(SubmissionOutboxRecord.created_at, SubmissionOutboxRecord.intent_id)
                .limit(limit)
            )
            return [_row_to_intent(row) for row in rows]
        except SQLAlchemyError as error:
            await self._session.rollback()
            raise RepositoryError("Failed to read submission queue.") from error

    async def claim(
        self,
        intent_id: str,
        now: datetime,
        *,
        after_claim: Callable[[], Awaitable[None]] | None = None,
    ) -> bool:
        """Атомарно запретить повтор POST и сохранить UNKNOWN до сетевого вызова."""
        try:
            claimed = await self._session.scalar(
                update(SubmissionOutboxRecord)
                .where(
                    SubmissionOutboxRecord.intent_id == intent_id,
                    SubmissionOutboxRecord.state == "QUEUED",
                    SubmissionOutboxRecord.started_at.is_(None),
                )
                .values(state="STARTED", started_at=now)
                .returning(SubmissionOutboxRecord.intent_id)
            )
            if claimed:
                link = await self._session.scalar(
                    select(OrderIntentRecord.order_link_id).where(
                        OrderIntentRecord.intent_id == intent_id,
                        OrderIntentRecord.environment == self._environment,
                    )
                )
                if link is None:
                    await self._session.rollback()
                    return False
                await TradingJournalRepository(self._session).update_intent_status(
                    link,
                    InternalOrderStatus.UNKNOWN_SUBMISSION,
                    commit=False,
                )
                if after_claim is not None:
                    await after_claim()
            await self._session.commit()
            return claimed is not None
        except SQLAlchemyError as error:
            await self._session.rollback()
            raise RepositoryError("Failed to claim order submission.") from error

    async def reject_before_claim(
        self,
        intent_id: str,
        *,
        reason: str,
        detail: str,
        now: datetime,
        retryable: bool,
    ) -> bool:
        """Persist a preflight outcome without ever resetting an attempted submission."""
        try:
            row = await self._session.scalar(
                select(OrderIntentRecord).where(
                    OrderIntentRecord.intent_id == intent_id,
                    OrderIntentRecord.environment == self._environment,
                )
            )
            if row is None:
                return False
            intent = _row_to_intent(row)
            queued_at = now
            if retryable:
                latest = await self._session.scalar(
                    select(func.max(SubmissionOutboxRecord.created_at))
                    .join(
                        OrderIntentRecord,
                        OrderIntentRecord.intent_id == SubmissionOutboxRecord.intent_id,
                    )
                    .where(
                        SubmissionOutboxRecord.state == "QUEUED",
                        OrderIntentRecord.environment == self._environment,
                    )
                )
                if latest is not None:
                    queued_at = max(now, latest + timedelta(microseconds=1))
            changed = await self._session.scalar(
                update(SubmissionOutboxRecord)
                .where(
                    SubmissionOutboxRecord.intent_id == intent_id,
                    SubmissionOutboxRecord.state == "QUEUED",
                    SubmissionOutboxRecord.started_at.is_(None),
                )
                .values(
                    state="QUEUED" if retryable else "DONE",
                    # Retryable failures yield their place to other queued commands.
                    created_at=queued_at,
                )
                .returning(SubmissionOutboxRecord.intent_id)
            )
            if changed is None:
                await self._session.rollback()
                return False
            journal = TradingJournalRepository(self._session)
            if not retryable:
                await journal.update_intent_status(
                    intent.order_link_id, InternalOrderStatus.REJECTED, commit=False
                )
                request = intent.request
                await journal.save_exchange_order(
                    ExchangeOrder(
                        environment=self._environment,
                        order_link_id=intent.order_link_id,
                        symbol=request.symbol,
                        side=request.side,
                        order_type=request.order_type,
                        qty=request.qty,
                        price=request.price,
                        status=InternalOrderStatus.REJECTED,
                        created_at=intent.created_at,
                        updated_at=now,
                    ),
                    commit=False,
                )
            await journal.record_audit_entry(
                actor="submission-worker",
                action=(
                    "submission.preflight_deferred"
                    if retryable
                    else "submission.preflight_rejected"
                ),
                payload={
                    "environment": self._environment,
                    "intent_id": intent_id,
                    "reason": reason,
                    "detail": detail,
                    "retryable": retryable,
                },
                created_at=now,
                commit=False,
            )
            await self._session.commit()
            return True
        except SQLAlchemyError as error:
            await self._session.rollback()
            raise RepositoryError("Failed to persist submission preflight rejection.") from error

    async def finish(self, intent_id: str) -> None:
        """DONE — попытка завершилась; STARTED после ошибки не переотправляется."""
        try:
            await self._session.execute(
                update(SubmissionOutboxRecord)
                .where(
                    SubmissionOutboxRecord.intent_id == intent_id,
                )
                .values(state="DONE")
            )
            await self._session.commit()
        except SQLAlchemyError as error:
            await self._session.rollback()
            raise RepositoryError("Failed to finish submission.") from error

    async def cancel_queued(self, intent_id: str) -> bool:
        """Отменить ещё не claim-нутое задание без отмены на бирже."""
        try:
            await TradingJournalRepository(self._session).acquire_entry_lock()
            cancelled = await self._session.scalar(
                update(SubmissionOutboxRecord)
                .where(
                    SubmissionOutboxRecord.intent_id == intent_id,
                    SubmissionOutboxRecord.state == "QUEUED",
                    SubmissionOutboxRecord.started_at.is_(None),
                )
                .values(state="DONE")
                .returning(SubmissionOutboxRecord.intent_id)
            )
            return cancelled is not None
        except SQLAlchemyError as error:
            await self._session.rollback()
            raise RepositoryError("Failed to cancel queued submission.") from error
