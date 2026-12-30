"""TradingService: единая точка входа торговых команд (T2.6; spec §2, §11).

Все торговые команды платформы идут только через
`TradingService` → `RiskManager` → `BybitTradingGateway`; сервис сам в сеть не
ходит, кроме read-only запросов аккаунта/инструментов, нужных для риск-проверок.
Инварианты:

- Fail-closed (спека §11): stale-данные, потерянный private WS,
  непроверенный остаток, UNKNOWN_SUBMISSION по другому ордеру, превышение
  лимита, рассинхрон времени — отказ ДО сетевого вызова; отказ пишется в
  `risk_events` с кодом причины, команда — в `trading_audit`.
- Идемпотентность: намерение и `orderLinkId` записываются в журнал до POST;
  повтор команды с тем же `Idempotency-Key` возвращает существующее намерение
  и не создаёт второй ордер.
- `cancel_all` — только scoped (по символу) и с явным `confirm=True`:
  отмена заявок не эквивалентна закрытию позиции и может убрать защиту
  (спека §8.9), поэтому без подтверждения не выполняется вообще.

Политика маппинга Idempotency-Key → orderLinkId — см. `order_link_id_for`.
"""

import asyncio
import hashlib
import logging
from collections.abc import Awaitable, Callable, Mapping
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import ROUND_FLOOR, Decimal, localcontext
from functools import partial
from time import monotonic_ns
from typing import Any
from uuid import uuid4

from src.core.clock import UtcNow, system_utc_now
from src.domain.common import TradingEnvironment
from src.domain.market.freshness import order_book_ages
from src.domain.market.models import Instrument, Ticker
from src.domain.market.orderbook import StaleOrderBookError
from src.domain.risk.risk_manager import (
    RiskContext,
    RiskManager,
    RiskRejectionReason,
)
from src.domain.trading.enums import (
    InternalOrderStatus,
    OrderFilter,
    OrderSide,
    OrderType,
    TimeInForce,
)
from src.domain.trading.models import (
    ExchangeOrder,
    FeeRate,
    OrderIntent,
    SpotOrderRequest,
    SubmissionAck,
)
from src.exceptions import (
    AppError,
    DomainValidationError,
    DuplicateOrderIntentError,
    NotFoundError,
    RiskCheckRejected,
    SubmissionOutcomeUnknownError,
)
from src.services.instrument_service import InstrumentService
from src.services.market_state import MarketStateCache
from src.services.ports.bybit import (
    BybitAccountGateway,
    BybitTradingGateway,
    GuardedTradingGateway,
)
from src.services.ports.manual_exit import DustAllowanceProvider, OwnedExitRiskProof
from src.services.ports.trading import (
    PrivateStreamHealth,
    ScalpSignalAdmissionProof,
    SymbolEntryExposureProof,
    TradingJournalRepository,
)
from src.services.time_sync import TimeSyncError, TimeSyncGuard, VerifiedExchangeClock
from src.services.trading.admission_snapshot import (
    ACCOUNT_MAX_AGE_SECONDS,
    AdmissionSnapshot,
    AdmissionSnapshotUnavailable,
)
from src.services.trading.ioc_trace import IOC_SUBMISSION_AUDIT, AdmissionTiming, IocSubmissionTrace

logger = logging.getLogger(__name__)

# Пространство имён политики Idempotency-Key → orderLinkId: соль фиксирует
# версию производной, чтобы смена правила не смешивала старые и новые ключи.
_ORDER_LINK_ID_NAMESPACE = "bks-order-v1"


@dataclass(frozen=True)
class _VerifiedFee:
    symbol: str
    rate: Decimal
    at: datetime
    at_ns: int
    max_age_seconds: float | None = None

    def fresh(self, now: datetime, seconds: float) -> bool:
        seconds = seconds if self.max_age_seconds is None else self.max_age_seconds
        return (
            timedelta(0) <= now - self.at <= timedelta(seconds=seconds)
            and 0 <= monotonic_ns() - self.at_ns <= seconds * 1e9
        )


class _StaleSlippageQuote(DomainValidationError):
    """The market quote may become usable on a later preflight."""


def order_link_id_for(idempotency_key: str) -> str:
    """Детерминированная производная Idempotency-Key → orderLinkId (политика v1).

    `orderLinkId = "ol" + SHA-256("bks-order-v1:<key>")[:34]` (ровно 36 символов
    — лимит Bybit). Один и тот же ключ всегда даёт один и тот же orderLinkId:
    повтор запроса попадает в ту же запись журнала и не создаёт второй ордер.
    Производная односторонняя — восстановить ключ из orderLinkId нельзя.
    """
    key = idempotency_key.strip()
    if not key:
        raise DomainValidationError("Idempotency-Key must be a non-empty string.")
    digest = hashlib.sha256(f"{_ORDER_LINK_ID_NAMESPACE}:{key}".encode()).hexdigest()
    return "ol" + digest[:34]


class TradingService:
    """Place/amend/cancel/cancel_all с риск-проверками и журналированием."""

    def __init__(
        self,
        trading_gateway: BybitTradingGateway,
        account_gateway: BybitAccountGateway,
        journal: TradingJournalRepository,
        market_state: MarketStateCache,
        instruments: InstrumentService,
        time_sync: TimeSyncGuard,
        risk_manager: RiskManager,
        private_stream: PrivateStreamHealth,
        *,
        data_max_age: timedelta,
        private_stream_max_silence: timedelta,
        environment: TradingEnvironment | None = None,
        dust_allowances: DustAllowanceProvider | None = None,
        admission_timing: AdmissionTiming | None = None,
        signing_clock: VerifiedExchangeClock | None = None,
        fast_admission: Callable[[str | None, datetime], Awaitable[AdmissionSnapshot]]
        | None = None,
        admission_version: Callable[[], Awaitable[int]] | None = None,
        allow_verified_eth_demo_entry: bool = False,
        utc_now: UtcNow = system_utc_now,
    ) -> None:
        self._trading_gateway = trading_gateway
        self._account_gateway = account_gateway
        self._journal = journal
        self._market_state = market_state
        self._instruments = instruments
        self._time_sync = time_sync
        self._risk_manager = risk_manager
        self._private_stream = private_stream
        self._data_max_age = data_max_age
        self._private_stream_max_silence = private_stream_max_silence
        self._environment = environment
        self._dust_allowances = dust_allowances
        self._timing = admission_timing
        self._signing_clock = signing_clock
        self._fast_admission = fast_admission
        self._admission_version = admission_version
        self._allow_verified_eth_demo_entry = allow_verified_eth_demo_entry
        self._claim_version: int | None = None
        self._claim_fee: tuple[str, str, _VerifiedFee] | None = None
        self._claim_instrument: Instrument | None = None
        self._claim_day_start: datetime | None = None
        self._dust_is_current: Callable[[], bool] | None = None
        self._utc_now = utc_now

    # Блок торговых команд

    async def place_order(
        self,
        request: SpotOrderRequest,
        *,
        actor: str,
        idempotency_key: str,
        correlation_id: str | None = None,
        defer_submission: bool = False,
    ) -> OrderIntent:
        """Создать спотовое намерение после риск-проверок; intent пишется до POST.

        Повтор с тем же `idempotency_key` возвращает существующее намерение
        без сетевого вызова. Возвращает намерение с итоговым статусом
        ACKNOWLEDGED/REJECTED по ответу биржи. BUY резервирует слот позиций
        намерением до POST; проверка лимита и запись сериализованы в БД,
        блокировка освобождается до отправки на биржу.

        Raises:
            RiskCheckRejected: риск-менеджер отклонил команду (до сети).
            DuplicateOrderIntentError -> не пролетает: дубликат = replay.
            SubmissionOutcomeUnknownError: сбой транспорта/таймаут POST — исход
                отправки неизвестен (спека §8.3). Intent переведён в
                UNKNOWN_SUBMISSION: слепых повторов нет, новые входы
                блокируются до сверки reconciler'ом (T2.7), повтор с тем же
                ключом вернёт это намерение без сети.
        """
        order_link_id = order_link_id_for(idempotency_key)
        existing = await self._journal.get_order_journal(order_link_id)
        if existing is not None:
            return await self._replay_intent(
                existing.intent,
                request,
                actor,
                correlation_id,
            )

        await self._audit(actor, "place_order", self._payload(request), correlation_id)
        priced = request.model_copy(update={"order_link_id": order_link_id})
        opens_entry = priced.side == OrderSide.BUY
        try:
            if opens_entry:
                if self._timing:
                    await self._timing.measure("lock", self._journal.acquire_entry_lock())
                else:
                    await self._journal.acquire_entry_lock()
                # Пока запрос ждал admission, тот же ключ мог уже занять слот.
                existing = await self._journal.get_order_journal(order_link_id)
                if existing is not None:
                    return await self._replay_intent(
                        existing.intent,
                        request,
                        actor,
                        correlation_id,
                    )
            context = await self._build_context(priced, opens_new_position=opens_entry)
            await self._run_risk_check(context, priced)
            await self._check_admission(
                priced, instrument=context.instrument, fee_rate=context.estimated_taker_fee
            )
            now = self._utc_now()
            intent = OrderIntent(
                intent_id=str(uuid4()),
                environment=self._environment,
                order_link_id=order_link_id,
                request=priced,
                status=InternalOrderStatus.PENDING_SUBMISSION,
                correlation_id=correlation_id,
                created_at=now,
            )
            try:
                # Commit резервирует слот и освобождает lock до сетевого POST.
                if self._timing:
                    await self._timing.measure("save_intent", self._journal.save_intent(intent))
                else:
                    await self._journal.save_intent(intent)
            except DuplicateOrderIntentError:
                raced = await self._journal.get_order_journal(order_link_id)
                if raced is not None:
                    return await self._replay_intent(
                        raced.intent,
                        request,
                        actor,
                        correlation_id,
                    )
                raise
        finally:
            if opens_entry:
                # Включая отказ risk-check, отмену корутины и ошибки до commit.
                await self._journal.release_entry_lock()

        if defer_submission:
            return intent
        return await self.dispatch_prepared(intent, actor=actor)

    async def prepare_order(
        self,
        request: SpotOrderRequest,
        *,
        actor: str,
        idempotency_key: str,
        correlation_id: str | None = None,
    ) -> OrderIntent:
        """Зафиксировать durable intent после риска без отправки POST."""
        return await self.place_order(
            request,
            actor=actor,
            idempotency_key=idempotency_key,
            correlation_id=correlation_id,
            defer_submission=True,
        )

    async def revalidate_prepared(self, intent: OrderIntent) -> None:
        """Перед claim заново проверить риск, исключив собственный резерв слота."""
        self._claim_fee = None
        self._claim_instrument = None
        self._claim_day_start = None
        self._claim_version = None
        self._dust_is_current = None
        observed: list[_VerifiedFee] = []
        opens_entry = intent.request.side == OrderSide.BUY
        priced = intent.request.model_copy(update={"order_link_id": intent.order_link_id})
        context = await self._build_context(
            priced,
            opens_new_position=opens_entry,
            exclude_order_link_id=intent.order_link_id,
            fee_capture=observed,
        )
        if opens_entry:
            context.open_positions = max(0, context.open_positions - 1)
        await self._run_risk_check(context, priced)
        await self._check_admission(
            priced, instrument=context.instrument, fee_rate=context.estimated_taker_fee
        )
        if observed:
            assert context.now is not None
            self._claim_fee = (intent.intent_id, intent.order_link_id, observed[0])
            self._claim_instrument = context.instrument
            self._claim_day_start = self._day_start(context.now)

    def observe_claim_version(self, version: int) -> None:
        """Record the journal version after this order's own durable claim writes."""
        self._claim_version = version

    async def dispatch_prepared(self, intent: OrderIntent, *, actor: str) -> OrderIntent:
        """Отправить принятую команду один раз; runtime предварительно claim-ит outbox."""
        priced = intent.request.model_copy(update={"order_link_id": intent.order_link_id})
        order_link_id = intent.order_link_id
        correlation_id = intent.correlation_id
        now = intent.created_at
        guard = priced.admission_guard
        cached, self._claim_fee = self._claim_fee, None
        trace = None
        if guard is not None and guard.source == "scalp_v1":
            if priced.time_in_force == TimeInForce.IOC:
                trace = IocSubmissionTrace(intent, self._utc_now(), monotonic_ns())
            try:
                if not isinstance(self._trading_gateway, GuardedTradingGateway):
                    raise RiskCheckRejected(
                        reason=RiskRejectionReason.SIGNAL_UNVERIFIED,
                        detail="Scalp dispatch requires a gateway with a final transport guard.",
                    )
                if self._timing:
                    await self._check_deadline(priced)
                    if self._fast_admission is None:
                        instrument = await self._timing.measure(
                            "dispatch_instrument", self._load_instrument(priced.symbol)
                        )
                    else:
                        instrument = self._instruments.current(priced.symbol)
                        if instrument is None or instrument != self._claim_instrument:
                            raise RiskCheckRejected(
                                reason=RiskRejectionReason.INSTRUMENT_NOT_TRADING,
                                detail="Instrument verification changed after claim.",
                            )
                    if (
                        cached is not None
                        and cached[:2] == (intent.intent_id, intent.order_link_id)
                        and cached[2].symbol == priced.symbol
                        and cached[2].fresh(self._utc_now(), guard.max_market_age_seconds)
                    ):
                        observed_fee = cached[2]
                        self._timing.finish("reused_fee_age", observed_fee.at_ns)
                    elif self._fast_admission is not None:
                        raise RiskCheckRejected(
                            reason=RiskRejectionReason.BALANCE_UNVERIFIED,
                            detail="The account proof aged out before submission.",
                        )
                    else:
                        fee_rate = await self._timing.measure(
                            "dispatch_fee", self._current_taker_fee(priced.symbol)
                        )
                        observed_fee = _VerifiedFee(
                            priced.symbol, fee_rate, self._utc_now(), monotonic_ns()
                        )
                else:
                    instrument = await self._load_instrument(priced.symbol)
                    fee_rate = await self._current_taker_fee(priced.symbol)
                    observed_fee = _VerifiedFee(
                        priced.symbol, fee_rate, self._utc_now(), monotonic_ns()
                    )
                await self._verify_signal(priced, stage="dispatch_proof")
                transport_start = monotonic_ns()

                def before_send() -> Callable[[bool], None] | None:
                    # Called after signing synchronization and transport admission. No awaits.
                    if self._timing:
                        self._timing.finish("transport_wait", transport_start)
                    if self._signing_clock:
                        try:
                            self._signing_clock.now()
                        except TimeSyncError as error:
                            raise RiskCheckRejected(
                                reason=RiskRejectionReason.TIME_SYNC,
                                detail="Signing clock unavailable at final transport guard.",
                            ) from error
                    failure = self._admission_failure(
                        priced, instrument, observed_fee.rate, trace=trace
                    )
                    if self._timing:
                        self._timing.finish("final_guard_elapsed", self._timing.started_ns)
                    if failure is not None:
                        reason, detail, facts = failure
                        if self._timing:
                            self._timing.facts.update(facts)
                        raise RiskCheckRejected(reason=reason, detail=detail)
                    final_at = self._utc_now()
                    if self._timing:
                        self._timing.facts["proposal_remaining_ms"] = (
                            guard.valid_until - final_at
                        ) / timedelta(milliseconds=1)
                    if self._timing and final_at >= guard.valid_until:
                        raise RiskCheckRejected(
                            reason=RiskRejectionReason.PROPOSAL_EXPIRED,
                            detail="The proposal expired during the final transport check.",
                        )
                    if not observed_fee.fresh(final_at, guard.max_market_age_seconds):
                        raise RiskCheckRejected(
                            reason=RiskRejectionReason.BALANCE_UNVERIFIED,
                            detail="Verified fee metadata aged out before the create request.",
                        )
                    if self._fast_admission is not None and (
                        self._instruments.current(priced.symbol) != instrument
                        or not self._verify_private_stream(final_at)
                        or self._day_start(final_at) != self._claim_day_start
                        or self._dust_is_current is None
                        or not self._dust_is_current()
                    ):
                        raise RiskCheckRejected(
                            reason=RiskRejectionReason.BALANCE_UNVERIFIED,
                            detail="Instrument or private account state changed after claim.",
                        )
                    if trace is None:
                        return None
                    return partial(trace.observe_post, self._utc_now)

                async def before_fast_send() -> Callable[[bool], None] | None:
                    assert self._admission_version is not None
                    revision_read_started = monotonic_ns()
                    try:
                        version = await self._admission_version()
                    except AppError as error:
                        raise RiskCheckRejected(
                            reason=RiskRejectionReason.BALANCE_UNVERIFIED,
                            detail="Risk journal could not be verified immediately before POST.",
                        ) from error
                    finally:
                        if self._timing:
                            self._timing.finish("transport_journal_check", revision_read_started)
                    if version != self._claim_version:
                        if self._timing:
                            self._timing.facts["journal_revision_checked_at"] = (
                                self._utc_now().isoformat()
                            )
                            self._timing.facts["transport_journal_version"] = version
                            self._timing.facts["claim_journal_version"] = self._claim_version
                        raise RiskCheckRejected(
                            reason=RiskRejectionReason.BALANCE_UNVERIFIED,
                            detail="Risk journal changed after the durable claim.",
                        )
                    return before_send()

                ack = await self._trading_gateway.submit_guarded(
                    priced, before_send=before_fast_send if self._fast_admission else before_send
                )
            except RiskCheckRejected as error:
                # The transport guard proves no POST occurred. Finish the claimed outbox normally.
                rejected_at = self._utc_now()
                if trace is not None:
                    trace.observe_outcome()
                await self._journal.record_risk_event(
                    reason=error.reason,
                    context={
                        "signal_id": guard.signal_id,
                        "detail": error.detail,
                        **self._diagnostics(),
                    },
                    symbol=priced.symbol,
                    created_at=rejected_at,
                )
                await self._journal.update_intent_status(
                    order_link_id, InternalOrderStatus.REJECTED
                )
                await self._audit(
                    actor,
                    "submission.final_guard_rejected",
                    {"signal_id": guard.signal_id, "reason": error.reason},
                    correlation_id,
                )
                await self._record_ioc_submission(
                    trace, actor, "guard_rejected", rejected_at, str(error.reason)
                )
                return intent.model_copy(update={"status": InternalOrderStatus.REJECTED})
            except AppError as error:
                return await self._unknown_submission(intent, actor, error, trace=trace)
        else:
            try:
                ack = await self._trading_gateway.submit(priced)
            except AppError as error:
                return await self._unknown_submission(intent, actor, error)
        acknowledged_at = None
        if trace is not None:
            acknowledged_at = self._utc_now()
            trace.observe_outcome()
        status = InternalOrderStatus.ACKNOWLEDGED if ack.accepted else InternalOrderStatus.REJECTED
        await self._journal.update_intent_status(order_link_id, status)
        await self._journal.save_exchange_order(
            ExchangeOrder(
                environment=self._environment,
                order_id=ack.order_id,
                order_link_id=order_link_id,
                symbol=priced.symbol,
                side=priced.side,
                order_type=priced.order_type,
                qty=priced.qty,
                price=priced.price,
                status=status,
                created_at=now,
                updated_at=self._utc_now(),
            )
        )
        logger.info(
            "✅ place_order: submitted (order_link_id=%s, order_id=%s, status=%s)",
            order_link_id,
            ack.order_id,
            status.value,
        )
        if acknowledged_at is not None:
            await self._record_ioc_submission(
                trace,
                actor,
                "acknowledged" if ack.accepted else "exchange_rejected",
                acknowledged_at,
            )
        return intent.model_copy(update={"status": status})

    async def _record_ioc_submission(
        self,
        trace: IocSubmissionTrace | None,
        actor: str,
        outcome: str,
        now: datetime,
        code: str | None = None,
    ) -> None:
        if trace is None:
            return
        try:
            await self._journal.record_audit_entry(
                actor=actor,
                action=IOC_SUBMISSION_AUDIT,
                payload={**trace.audit_payload(outcome, now, code), **self._diagnostics()},
                created_at=now,
            )
        except Exception as error:
            # Outcome is already durable. Diagnostics never reclassify it or cause a retry.
            logger.warning(
                "Failed to write IOC diagnostic (intent_id=%s, error_type=%s)",
                trace.intent.intent_id,
                type(error).__name__,
            )

    async def _unknown_submission(
        self,
        intent: OrderIntent,
        actor: str,
        error: AppError,
        *,
        trace: IocSubmissionTrace | None = None,
    ) -> OrderIntent:
        """A possibly transmitted create is resolved by readback, never another create."""
        outcome_at = None
        if trace is not None:
            outcome_at = self._utc_now()
            trace.observe_outcome()
        await self._journal.update_intent_status(
            intent.order_link_id, InternalOrderStatus.UNKNOWN_SUBMISSION
        )
        await self._audit(
            actor,
            "place_order.unknown_submission",
            {
                "order_link_id": intent.order_link_id,
                "error_type": type(error).__name__,
                "detail": error.detail,
            },
            intent.correlation_id,
        )
        if outcome_at is not None:
            await self._record_ioc_submission(
                trace, actor, "unknown", outcome_at, type(error).__name__
            )
        logger.error(
            "❓ place_order: submission outcome unknown (order_link_id=%s): %s",
            intent.order_link_id,
            error.detail,
        )
        raise SubmissionOutcomeUnknownError(
            f"Order submission outcome unknown (order_link_id={intent.order_link_id}); "
            "the intent is marked UNKNOWN_SUBMISSION and new entries are "
            "blocked until reconciliation."
        ) from error

    async def amend_order(
        self,
        *,
        order_link_id: str,
        symbol: str,
        actor: str,
        qty: Decimal | None = None,
        price: Decimal | None = None,
        correlation_id: str | None = None,
    ) -> SubmissionAck:
        """Изменить цену/объём открытой заявки (только поддерживаемые поля).

        Риск-проверки выполняются на итоговые параметры (как у новой заявки,
        кроме лимита позиций). Факт состояния после amend докручивают
        private WS/reconciler — ack не считается исполнением.

        Raises:
            NotFoundError: намерение с таким orderLinkId не известно платформе.
            DomainValidationError: не задан ни qty, ни price.
        """
        if qty is None and price is None:
            raise DomainValidationError("Amend requires at least one of qty or price.")
        journal_entry = await self._journal.get_order_journal(order_link_id)
        if journal_entry is None:
            raise NotFoundError(f"Order intent '{order_link_id}' not found.")
        original = journal_entry.intent.request

        await self._audit(
            actor,
            "amend_order",
            {
                "order_link_id": order_link_id,
                "qty": str(qty) if qty else None,
                "price": str(price) if price else None,
            },
            correlation_id,
        )
        amended = original.model_copy(
            update={"qty": qty or original.qty, "price": price or original.price}
        )
        context = await self._build_context(amended, opens_new_position=False)
        await self._run_risk_check(context)

        ack = await self._trading_gateway.amend(
            order_link_id=order_link_id, symbol=symbol, qty=qty, price=price
        )
        logger.info(
            "✅ amend_order: accepted by exchange (order_link_id=%s, order_id=%s)",
            order_link_id,
            ack.order_id,
        )
        return ack

    async def cancel_order(
        self,
        *,
        symbol: str,
        actor: str,
        order_id: str | None = None,
        order_link_id: str | None = None,
        order_filter: OrderFilter = OrderFilter.ORDER,
        correlation_id: str | None = None,
    ) -> SubmissionAck:
        """Отменить конкретную заявку. Риск-проверки не режут отмену: она
        уменьшает экспозицию и должна работать даже при stale-данных."""
        if order_id is None and order_link_id is None:
            raise DomainValidationError("Cancel requires order_id or order_link_id.")
        await self._audit(
            actor,
            "cancel_order",
            {
                "symbol": symbol,
                "order_id": order_id,
                "order_link_id": order_link_id,
                "order_filter": order_filter.value,
            },
            correlation_id,
        )
        ack = await self._trading_gateway.cancel(
            order_id, order_link_id, symbol, order_filter=order_filter
        )
        logger.info(
            "✅ cancel_order: accepted by exchange (symbol=%s, order_id=%s, order_link_id=%s)",
            symbol,
            order_id,
            order_link_id,
        )
        return ack

    async def cancel_all_open_orders(
        self,
        *,
        symbol: str,
        actor: str,
        confirm: bool,
        correlation_id: str | None = None,
    ) -> list[SubmissionAck]:
        """Отменить ВСЕ открытые заявки по символу — только с явным подтверждением.

        Scoped строго одним символом; не эквивалентно закрытию позиций и может
        убрать защиту входа (спека §8.9) — без `confirm=True` команда отклонена.
        """
        if not confirm:
            raise DomainValidationError(
                "cancel_all_open_orders is restricted: pass confirm=True explicitly."
            )
        await self._audit(actor, "cancel_all_open_orders", {"symbol": symbol}, correlation_id)
        open_orders = await self._trading_gateway.open_orders(symbol)
        filters: list[OrderFilter] = []
        for order in open_orders:
            if order.order_filter is not None:
                filters.append(order.order_filter)
            elif order.stop_order_type in (None, "UNKNOWN", ""):
                filters.append(OrderFilter.ORDER)
            else:
                raise DomainValidationError("Native order cancellation requires a verified filter.")
        acks: list[SubmissionAck] = []
        for order, order_filter in zip(open_orders, filters, strict=True):
            acks.append(
                await self._trading_gateway.cancel(
                    order.order_id, order.order_link_id, symbol, order_filter=order_filter
                )
            )
        logger.info(
            "✅ cancel_all_open_orders: %s orders cancelled (symbol=%s)",
            len(acks),
            symbol,
        )
        return acks

    # Блок сборки риск-контекста (fail-closed: сбой источника = отказ)

    async def _build_context(
        self,
        request: SpotOrderRequest,
        *,
        opens_new_position: bool,
        exclude_order_link_id: str | None = None,
        fee_capture: list[_VerifiedFee] | None = None,
    ) -> RiskContext:
        """Собрать факты для RiskManager; каждое сомнение — отказ с записью."""
        now = self._utc_now()

        await self._check_deadline(request)
        time_sync_ok = await self._verify_time_sync()
        day_start = self._day_start(now)
        fast = None
        if self._fast_admission is not None:
            try:
                fast = await self._risk_read(
                    request, "risk_snapshot", self._fast_admission(exclude_order_link_id, day_start)
                )
            except AdmissionSnapshotUnavailable as error:
                await self._reject(
                    RiskRejectionReason.BALANCE_UNVERIFIED,
                    "Current journal, instrument and account proofs are required for admission.",
                    {"snapshot_reason": str(error)},
                    request.symbol,
                )
                raise AssertionError("unreachable") from error
        if fast is not None:
            instrument = fast.instrument
            self._dust_is_current = fast.dust_is_current
            if self._timing:
                self._timing.facts["risk_journal_version"] = fast.revision
        elif self._timing:
            instrument = await self._timing.measure(
                "instrument", self._load_instrument(request.symbol)
            )
        else:
            instrument = await self._load_instrument(request.symbol)
        ticker = self._market_state.ticker(request.symbol)
        market_checked_at = self._utc_now()
        ticker_age = market_checked_at - ticker.observed_at if ticker is not None else None
        market_data_fresh = (
            not self._market_state.is_stale(request.symbol)
            and ticker_age is not None
            and timedelta(0) <= ticker_age <= self._data_max_age
        )
        if not market_data_fresh:
            await self._reject(
                RiskRejectionReason.STALE_MARKET_DATA,
                f"Market data for {request.symbol} is stale or missing.",
                {
                    "symbol": request.symbol,
                    "ticker_present": ticker is not None,
                    "ticker_age_ms": ticker_age / timedelta(milliseconds=1)
                    if ticker_age is not None
                    else None,
                },
                request.symbol,
            )
        await self._check_admission(request, instrument=instrument, fee_rate=None)
        private_stream_healthy = self._verify_private_stream(self._utc_now())
        if fast is None:
            balances, estimated_fee = await self._verify_balances(request.symbol, fee_capture)
        else:
            balances = list(fast.balances)
            estimated_fee = await self._validate_taker_fee(request.symbol, fast.fee)
            verified = _VerifiedFee(
                request.symbol,
                estimated_fee,
                fast.account_at,
                fast.account_ns,
                ACCOUNT_MAX_AGE_SECONDS,
            )
            if fee_capture is not None:
                fee_capture.append(verified)
        sql_start = monotonic_ns()
        if exclude_order_link_id is None:
            unknown_pending = await self._risk_read(
                request, "risk_unknown", self._journal.has_unknown_submission_intents()
            )
        else:
            unknown_pending = any(
                candidate.order_link_id != exclude_order_link_id
                for candidate in await self._journal.intents_with_status(
                    InternalOrderStatus.UNKNOWN_SUBMISSION
                )
            )
        if unknown_pending:
            await self._reject(
                RiskRejectionReason.UNKNOWN_SUBMISSION_PENDING,
                "A previous order has UNKNOWN_SUBMISSION; reconcile before retrying.",
                {"symbol": request.symbol},
                request.symbol,
            )
        daily_pnl = await self._risk_read(
            request,
            "risk_daily_pnl",
            self._journal.realized_pnl_since(day_start, environment=self._environment),
        )
        dust_ids: list[str] = []
        dust_links: list[str] = []
        if opens_new_position and (fast is not None or self._dust_allowances is not None):
            if fast is not None:
                dust = fast.dust
            else:
                assert self._dust_allowances is not None
                dust = await self._risk_read(
                    request,
                    "risk_dust",
                    self._dust_allowances.snapshot(
                        exclude_order_link_id=exclude_order_link_id, since=day_start
                    ),
                )
            dust_ids = [item.cycle_id for item in dust.allowances]
            dust_links = [item.entry_order_link_id for item in dust.allowances]
            if dust_ids:
                daily_pnl += dust.realized_pnl
        open_positions = await self._risk_read(
            request,
            "risk_open_positions",
            self._journal.count_open_trade_cycles(exclude_cycle_ids=dust_ids)
            if dust_ids
            else self._journal.count_open_trade_cycles(),
        )
        unprotected_entry = await self._risk_read(
            request,
            "risk_unprotected",
            self._journal.has_unprotected_entries(self._environment, exclude_entry_ids=dust_links)
            if dust_links
            else self._journal.has_unprotected_entries(self._environment),
        )
        if (
            opens_new_position
            and request.admission_guard is not None
            and (request.admission_guard.source == "scalp_v1")
            and self._risk_manager.limits.max_open_positions > 1
        ):
            if self._environment is None or not isinstance(self._journal, SymbolEntryExposureProof):
                await self._reject(
                    RiskRejectionReason.POSITION_LIMIT,
                    "Per-symbol scalp exposure cannot be verified.",
                    {},
                    request.symbol,
                )
            elif await self._risk_read(
                request,
                "risk_symbol_slots",
                self._journal.symbol_entry_slots(
                    request.symbol,
                    environment=self._environment,
                    exclude_cycle_ids=dust_ids,
                    exclude_order_link_id=exclude_order_link_id,
                ),
            ):
                await self._reject(
                    RiskRejectionReason.POSITION_LIMIT,
                    "A scalp position or entry is already reserved for this symbol.",
                    {},
                    request.symbol,
                )
        closes_owned_cycle = (
            await self._journal.proves_owned_exit(request)
            if isinstance(self._journal, OwnedExitRiskProof)
            else False
        )

        if self._timing:
            self._timing.finish("risk_sql", sql_start)
        try:
            notional = self._estimate_notional(request, ticker)
        except _StaleSlippageQuote as error:
            await self._reject(
                RiskRejectionReason.STALE_MARKET_DATA,
                error.detail,
                {"symbol": request.symbol},
                request.symbol,
            )
            raise AssertionError("unreachable") from error
        except TimeSyncError as error:
            await self._reject(
                RiskRejectionReason.TIME_SYNC,
                str(error),
                {"clock_reason": error.reason},
                request.symbol,
            )
            raise AssertionError("unreachable") from error
        return RiskContext(
            symbol=request.symbol,
            side=request.side,
            qty=request.qty,
            notional=notional,
            instrument=instrument,
            opens_new_position=opens_new_position,
            market_data_fresh=market_data_fresh,
            private_stream_healthy=private_stream_healthy,
            balances_verified=True,
            balances=tuple(balances),
            estimated_taker_fee=estimated_fee,
            open_positions=open_positions,
            daily_realized_pnl=daily_pnl,
            unknown_submission_pending=unknown_pending,
            time_sync_ok=time_sync_ok,
            unprotected_entry=unprotected_entry,
            uses_leverage=False,  # платформа spot-only, isLeverage не отправляется
            now=now,
            closes_owned_cycle=closes_owned_cycle,
        )

    async def _risk_read[T](
        self, request: SpotOrderRequest, stage: str, operation: Awaitable[T]
    ) -> T:
        if self._timing is None:
            return await operation
        result = await self._timing.measure(stage, operation)
        await self._check_deadline(request)
        return result

    async def _check_deadline(self, request: SpotOrderRequest) -> None:
        guard = request.admission_guard
        now = self._utc_now()
        if self._timing and guard and now >= guard.valid_until:
            await self._reject(
                RiskRejectionReason.PROPOSAL_EXPIRED,
                "The original proposal expired.",
                {
                    "signal_id": guard.signal_id,
                    "proposal_remaining_ms": (guard.valid_until - now) / timedelta(milliseconds=1),
                },
                request.symbol,
            )

    async def _verify_signal(self, request: SpotOrderRequest, *, stage: str = "proof") -> None:
        guard = request.admission_guard
        if guard is None or guard.source != "scalp_v1":
            return
        await self._check_deadline(request)
        proven = False
        if self._environment == "demo" and isinstance(self._journal, ScalpSignalAdmissionProof):
            with suppress(AppError):
                if self._timing:
                    proven = await self._timing.measure(
                        stage, self._journal.scalp_signal_proven(request)
                    )
                else:
                    proven = await self._journal.scalp_signal_proven(request)
        await self._check_deadline(request)
        if proven is not True:
            await self._reject(
                RiskRejectionReason.SIGNAL_UNVERIFIED,
                "A current DEMO run's exact persisted scalp signal is required.",
                {"signal_id": guard.signal_id},
                request.symbol,
            )

    async def _check_admission(
        self, request: SpotOrderRequest, *, instrument: Instrument, fee_rate: Decimal | None
    ) -> None:
        failure = self._admission_failure(request, instrument, fee_rate)
        if failure is not None:
            reason, detail, facts = failure
            await self._reject(reason, detail, facts, request.symbol)

    def _admission_failure(
        self,
        request: SpotOrderRequest,
        instrument: Instrument,
        fee_rate: Decimal | None,
        *,
        trace: IocSubmissionTrace | None = None,
    ) -> tuple[RiskRejectionReason, str, dict[str, Any]] | None:
        """Read the newest local book with no await between observation and decision."""
        guard = request.admission_guard
        if guard is None:
            return None
        scalp = guard.source == "scalp_v1"
        facts: dict[str, Any] = (
            {"signal_id": guard.signal_id} if scalp else {"llm_run_id": guard.llm_run_id}
        )
        book = None
        with suppress(StaleOrderBookError, KeyError):
            book = self._market_state.book_snapshot(request.symbol)
        now = self._utc_now()
        exchange_now = now
        if scalp and self._signing_clock is not None:
            try:
                exchange_now = self._signing_clock.now()
            except TimeSyncError as error:
                if trace is not None:
                    trace.observe_guard(book, now)
                return (
                    RiskRejectionReason.TIME_SYNC,
                    "The exchange clock is unavailable at market admission.",
                    {**facts, "clock_reason": error.reason},
                )
        if trace is not None:
            trace.observe_guard(book, now, exchange_now=exchange_now)
        if (
            scalp
            and self._market_state.flow_window_continuous(request.symbol, guard.flow_window_start)
            is False
        ):
            return (
                RiskRejectionReason.STALE_MARKET_DATA,
                "The signal's original trade flow is no longer continuous.",
                facts,
            )
        max_age = (
            min(self._data_max_age, timedelta(seconds=guard.max_market_age_seconds))
            if scalp
            else self._data_max_age
        )
        ages = order_book_ages(book, local_now=now, exchange_now=exchange_now)
        exchange_age, receive_age = ages.exchange_age, ages.receive_age
        if (
            book is None
            or book.best_bid is None
            or book.best_ask is None
            or not ages.is_fresh(max_age)
            or book.best_bid.price <= 0
            or book.best_ask.price < book.best_bid.price
        ):
            return (
                RiskRejectionReason.STALE_MARKET_DATA,
                "A fresh source-timestamped two-sided book is required for proposal dispatch.",
                {
                    **facts,
                    "max_book_age_ms": max_age / timedelta(milliseconds=1),
                    "exchange_age_ms": exchange_age / timedelta(milliseconds=1)
                    if exchange_age is not None
                    else None,
                    "receive_age_ms": receive_age / timedelta(milliseconds=1)
                    if receive_age is not None
                    else None,
                    "book_present": book is not None,
                    "two_sided": bool(
                        book and book.best_bid is not None and book.best_ask is not None
                    ),
                },
            )
        reference = book.mid_price
        assert reference is not None
        facts["reference_price"] = str(reference)
        if guard.valid_until <= now:
            return RiskRejectionReason.PROPOSAL_EXPIRED, "The original proposal expired.", facts
        if abs(reference - guard.entry_price) / guard.entry_price * 100 > (
            guard.max_price_deviation_percent
        ):
            return (
                RiskRejectionReason.PROPOSAL_PRICE_MOVED,
                "The current market exceeded the original proposal price tolerance.",
                facts,
            )
        if not guard.stop_loss < book.best_bid.price < guard.take_profit:
            return (
                RiskRejectionReason.PROPOSAL_EXIT_CROSSED,
                "The current market already crossed an original exit boundary.",
                facts,
            )
        if not scalp:
            return None
        spread = book.spread_bps
        if spread is None or spread > guard.max_spread_bps:
            return (
                RiskRejectionReason.SCALP_SPREAD_TOO_WIDE,
                "Scalp spread exceeds its limit.",
                facts,
            )
        if fee_rate is None:
            return None  # Early market check; complete economics follow the fresh account read.
        if not fee_rate.is_finite() or not 0 <= fee_rate < 1:
            return RiskRejectionReason.BALANCE_UNVERIFIED, "Actual taker fee is unverified.", facts
        if (
            not 0 <= instrument.base_precision <= 18
            or request.qty <= 0
            or not instrument.tick_size.is_finite()
            or instrument.tick_size <= 0
        ):
            return RiskRejectionReason.BELOW_MIN_QTY, "Scalp quantity cannot be evaluated.", facts
        with localcontext() as context:
            context.prec = 80  # Same arithmetic and price/quantity rounding as evaluate_scalp.
            step, tick = Decimal(1).scaleb(-instrument.base_precision), instrument.tick_size
            net = request.qty - request.qty * fee_rate
            sell = (net / step).to_integral_value(rounding=ROUND_FLOOR) * step
            dust = net - sell
            slippage = 1 - guard.exit_slippage_bps / Decimal(10000)
            target_exit = (guard.take_profit * slippage / tick).to_integral_value(
                rounding=ROUND_FLOOR
            ) * tick
            stop_exit = (guard.stop_loss * slippage / tick).to_integral_value(
                rounding=ROUND_FLOOR
            ) * tick
            if sell <= 0 or (
                instrument.min_order_qty is not None and sell < instrument.min_order_qty
            ):
                return (
                    RiskRejectionReason.BELOW_MIN_QTY,
                    "Fee-retained exit is below minimum quantity.",
                    facts,
                )
            if instrument.min_order_amt is not None and sell * stop_exit < instrument.min_order_amt:
                return (
                    RiskRejectionReason.BELOW_MIN_NOTIONAL,
                    "Fee-retained stop exit is below minimum notional.",
                    facts,
                )
            # Owned sub-step dust remains an asset; a cash-only estimate would discard its NAV.
            nav = sell * target_exit * (1 - fee_rate) + dust * target_exit
            spent = request.qty * guard.entry_price
            net_bps = (nav - spent) / spent * Decimal(10000)
        facts.update(actual_taker_fee=str(fee_rate), net_target_bps=str(net_bps))
        if net_bps < guard.min_net_target_bps:
            return (
                RiskRejectionReason.SCALP_NET_TARGET_TOO_LOW,
                "Fee-retained target NAV does not cover the minimum net edge.",
                facts,
            )
        return None

    async def _current_taker_fee(self, symbol: str) -> Decimal:
        try:
            rate = await self._account_gateway.fee_rate(symbol)
        except AppError:
            await self._reject(
                RiskRejectionReason.BALANCE_UNVERIFIED,
                "Actual account taker fee is unavailable.",
                {"symbol": symbol},
                symbol,
            )
            raise AssertionError("unreachable") from None
        return await self._validate_taker_fee(symbol, rate)

    async def _validate_taker_fee(self, symbol: str, rate: FeeRate) -> Decimal:
        fee = rate.taker_fee_rate
        if (
            rate.symbol != symbol
            or rate.environment not in {None, self._environment}
            or not fee.is_finite()
            or not 0 <= fee < 1
        ):
            await self._reject(
                RiskRejectionReason.BALANCE_UNVERIFIED,
                "Actual account taker fee is invalid.",
                {"symbol": symbol},
                symbol,
            )
        return fee

    async def _verify_time_sync(self) -> bool:
        """True только при подтверждённой сверке часов; иначе — отказ."""
        try:
            if self._timing and self._signing_clock:
                await self._timing.measure(
                    "clock", self._time_sync.verify(signing_clock=self._signing_clock)
                )
            else:
                await self._time_sync.verify()
        except TimeSyncError as error:
            await self._reject(
                RiskRejectionReason.TIME_SYNC,
                str(error),
                {"clock_reason": error.reason} if self._timing else {},
                None,
            )
        return True

    async def _load_instrument(self, symbol: str) -> Any:
        """Метаданные инструмента; недоступность — fail-closed отказ."""
        try:
            return await self._instruments.get(symbol)
        except AppError as error:
            await self._reject(
                RiskRejectionReason.INSTRUMENT_NOT_TRADING,
                f"Instrument metadata for {symbol} is unavailable: {error.detail}",
                {"symbol": symbol},
                symbol,
            )
            raise AssertionError("unreachable: _reject always raises") from error

    def _verify_private_stream(self, now: datetime) -> bool:
        """Heartbeat приватного WS свежее порога; молчание/сбой = отказ."""
        try:
            last_beat = self._private_stream.last_heartbeat_at()
        except Exception:  # любая неопределённость трактуется как потеря потока
            last_beat = None
        return last_beat is not None and now - last_beat <= self._private_stream_max_silence

    async def _read_fee(self, symbol: str) -> tuple[FeeRate, datetime, int]:
        rate = await self._account_gateway.fee_rate(symbol)
        return rate, self._utc_now(), monotonic_ns()

    async def _verify_balances(
        self, symbol: str, fee_capture: list[_VerifiedFee] | None = None
    ) -> tuple[list[Any], Decimal]:
        """Балансы и комиссия с биржи; недоступность — BALANCE_UNVERIFIED."""
        try:
            if self._timing:
                # Only read-only exchange calls run concurrently. All journal I/O
                # and validation stays serialized inside the existing entry lock.
                values, rate = await asyncio.gather(
                    self._timing.measure("balances", self._account_gateway.balances()),
                    self._timing.measure("fee", self._read_fee(symbol)),
                    return_exceptions=True,
                )
                if isinstance(values, BaseException):
                    raise values
                if isinstance(rate, BaseException):
                    raise rate
                fee = await self._validate_taker_fee(symbol, rate[0])
                if fee_capture is not None:
                    fee_capture.append(_VerifiedFee(symbol, fee, rate[1], rate[2]))
                return values, fee
            balances = await self._account_gateway.balances()
        except RiskCheckRejected:
            raise
        except AppError as error:
            await self._reject(
                RiskRejectionReason.BALANCE_UNVERIFIED,
                "Balances/fee rate could not be verified."
                if self._timing
                else f"Balances/fee rate could not be verified: {error.detail}",
                {"symbol": symbol},
                symbol,
            )
            raise AssertionError("unreachable: _reject always raises") from error
        return balances, await self._current_taker_fee(symbol)

    # Блок вспомогательных примитивов

    async def _replay_intent(
        self,
        intent: OrderIntent,
        request: SpotOrderRequest,
        actor: str,
        correlation_id: str | None,
    ) -> OrderIntent:
        if self._environment is not None and intent.environment != self._environment:
            raise DomainValidationError("Idempotency-Key belongs to another execution environment.")
        logger.info(
            "🔁 place_order: replay of existing intent (order_link_id=%s)", intent.order_link_id
        )
        # Audit commit завершает транзакцию и для replay после ожидания lock.
        await self._audit(actor, "place_order.replay", self._payload(request), correlation_id)
        return intent

    async def _run_risk_check(
        self, context: RiskContext, request: SpotOrderRequest | None = None
    ) -> None:
        """RiskManager → при отказе запись в risk_events и проброс исключения."""
        limits = self._risk_manager.limits
        verified_cap = limits.verified_eth_demo_entry_max_order_notional
        if (
            self._allow_verified_eth_demo_entry
            and verified_cap is not None
            and limits.max_order_notional < context.notional <= verified_cap
            and self._environment == "demo"
            and request is not None
            and request.symbol == "ETHUSDT"
            and request.side == OrderSide.BUY
            and request.order_type == OrderType.LIMIT
            and request.time_in_force == TimeInForce.IOC
            and request.admission_guard is not None
            and request.admission_guard.source == "scalp_v1"
        ):
            await self._verify_signal(request)
            context.verified_eth_demo_entry = True
        try:
            self._risk_manager.check_new_order(context)
        except RiskCheckRejected as rejection:
            await self._reject(
                RiskRejectionReason(rejection.reason),
                rejection.detail or "Rejected by risk manager.",
                {
                    "symbol": context.symbol,
                    "side": context.side.value,
                    "qty": str(context.qty),
                    "notional": str(context.notional),
                },
                context.symbol,
            )
        if request is not None and not context.verified_eth_demo_entry:
            await self._verify_signal(request)

    def _diagnostics(self) -> dict[str, Any]:
        return self._timing.payload() if self._timing else {}

    async def _reject(
        self,
        reason: RiskRejectionReason,
        detail: str,
        context: Mapping[str, Any],
        symbol: str | None,
    ) -> None:
        """Зафиксировать отказ в risk_events и поднять RiskCheckRejected."""
        await self._journal.record_risk_event(
            reason=reason.value,
            context={**context, "detail": detail, **self._diagnostics()},
            symbol=symbol,
            created_at=self._utc_now(),
        )
        logger.warning("🚫 risk check rejected: %s (%s)", reason.value, detail)
        raise RiskCheckRejected(reason=reason.value, detail=detail)

    async def _audit(
        self, actor: str, action: str, payload: Mapping[str, Any], correlation_id: str | None
    ) -> None:
        """Аудит торговой команды (actor/action/payload, без секретов)."""
        await self._journal.record_audit_entry(
            actor=actor,
            action=action,
            payload={**payload, "correlation_id": correlation_id, "environment": self._environment},
            created_at=self._utc_now(),
        )

    def _estimate_notional(self, request: SpotOrderRequest, ticker: Ticker | None) -> Decimal:
        """Сумма заявки в валюте котировки; для Market — по свежему тикеру."""
        if request.order_type == OrderType.MARKET:
            if ticker is None:
                raise DomainValidationError(
                    f"Market order for {request.symbol} requires a fresh ticker."
                )
            price = ticker.last_price
            if request.slippage_tolerance is not None:
                quote = ticker.ask1_price if request.side == OrderSide.BUY else ticker.bid1_price
                if quote is None:
                    # Spot WS tickers carry last price, not best bid/ask. Use
                    # the separately verified, fresh order book for that quote.
                    try:
                        book = self._market_state.book_snapshot(request.symbol)
                    except (KeyError, StaleOrderBookError):
                        raise _StaleSlippageQuote(
                            "Slippage tolerance requires a fresh best quote."
                        ) from None
                    local_now = self._utc_now()
                    fresh = timedelta(0) <= local_now - book.received_at <= self._data_max_age
                    if book.exchange_time is not None:
                        exchange_now = (
                            self._signing_clock.now() if self._signing_clock else local_now
                        )
                        fresh = order_book_ages(
                            book, local_now=local_now, exchange_now=exchange_now
                        ).is_fresh(self._data_max_age)
                    if self._market_state.book_is_stale(request.symbol) or not fresh:
                        raise _StaleSlippageQuote(
                            "Slippage tolerance requires a fresh best quote."
                        )
                    level = book.best_ask if request.side == OrderSide.BUY else book.best_bid
                    quote = level.price if level is not None else None
                if quote is None or not quote.is_finite() or quote <= 0:
                    raise DomainValidationError("Slippage tolerance requires a valid best quote.")
                # Buy budgets the highest allowed execution price, including the
                # balance/fee reserve; Sell keeps the larger notional for the cap.
                price = max(price, quote) * (Decimal(1) + request.slippage_tolerance / Decimal(100))
            return request.qty * price
        if request.price is None:
            raise DomainValidationError("Limit order requires a price.")
        return request.qty * request.price

    def _day_start(self, now: datetime) -> datetime:
        """Начало торгового дня (UTC) для лимита дневного убытка."""
        hour = self._risk_manager.limits.day_start_hour_utc
        day_start = now.replace(hour=hour, minute=0, second=0, microsecond=0)
        return day_start if day_start <= now else day_start - timedelta(days=1)

    @staticmethod
    def _payload(request: SpotOrderRequest) -> dict[str, Any]:
        """Безопасный саммари заявки для аудита (без секретов, Decimal — строками)."""
        return {
            "symbol": request.symbol,
            "side": request.side.value,
            "order_type": request.order_type.value,
            "qty": str(request.qty),
            "price": str(request.price) if request.price is not None else None,
            "order_filter": request.order_filter.value,
            "slippage_tolerance": (
                str(request.slippage_tolerance) if request.slippage_tolerance is not None else None
            ),
        }
