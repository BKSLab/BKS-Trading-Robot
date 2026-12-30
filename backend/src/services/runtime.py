"""Единственный process runtime: durable очередь, paper/demo, API read model."""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from contextlib import suppress
from datetime import datetime, timedelta
from decimal import Decimal
from time import monotonic_ns
from typing import Any, Literal

from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.core.clock import UtcNow, system_utc_now
from src.domain.common import TradingEnvironment
from src.domain.events import PlatformEvent
from src.domain.risk.risk_manager import RiskManager, retryable_pre_submission_rejection
from src.domain.trading.dust import DustSnapshot
from src.domain.trading.enums import InternalOrderStatus, OrderSide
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
    EntriesPausedError,
    NotFoundError,
    RiskCheckRejected,
)
from src.services.instrument_service import InstrumentService
from src.services.market_state import MarketStateCache
from src.services.ports.bybit import BybitAccountGateway, BybitTradingGateway
from src.services.ports.manual_exit import (
    DustAllowanceProvider,
    ExitProjector,
    ManualExitQueueGuard,
)
from src.services.ports.runtime import (
    GatewayAvailability,
    PaperExecutionDriver,
    TradingApiRepositoryFactory,
    TradingJournalFactory,
    TradingRuntimeLease,
)
from src.services.ports.trading import OrderJournal, PrivateStreamHealth, TradingJournalRepository
from src.services.time_sync import TimeSyncError, TimeSyncGuard, VerifiedExchangeClock
from src.services.trading import TradingService
from src.services.trading.admission_snapshot import (
    AdmissionSnapshot,
    AdmissionSnapshotUnavailable,
    DemoAdmissionSnapshots,
)
from src.services.trading.ioc_trace import AdmissionTiming
from src.services.trading.reconciliation import ReconciliationService

logger = logging.getLogger(__name__)
GatewayFactory = Callable[[], Awaitable[tuple[BybitTradingGateway, BybitAccountGateway]]]
OrderReadStatus = InternalOrderStatus | Literal["PENDING_RECONCILIATION"]


def confirmed_order_status(
    intent: OrderIntent,
    order: ExchangeOrder | None,
    confirmed_qty: Decimal,
) -> tuple[OrderReadStatus, bool]:
    """Read model не выдаёт FILLED, пока журнал fills не подтверждает весь объём."""
    required = order.filled_qty if order is not None else Decimal(0)
    reports_filled = intent.status == InternalOrderStatus.FILLED or (
        order is not None and order.status == InternalOrderStatus.FILLED
    )
    if reports_filled:
        required = max(required, order.qty if order is not None else intent.request.qty)
        complete = required > 0 and confirmed_qty >= required
        if not complete:
            return "PENDING_RECONCILIATION", False
        if intent.status != InternalOrderStatus.UNPROTECTED:
            return InternalOrderStatus.FILLED, True
    return intent.status, confirmed_qty >= required


class RuntimeUnavailableError(AppError):
    status_code = 503


class TradingRuntime:
    """Один authoritative simulator/gateway и consumer на владельца PG lease."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        gateway_factory: GatewayFactory,
        lease: TradingRuntimeLease,
        market_state: MarketStateCache,
        instruments: InstrumentService,
        time_sync: TimeSyncGuard,
        private_stream: PrivateStreamHealth,
        risk_manager: RiskManager,
        *,
        journal_factory: TradingJournalFactory,
        queued_journal_factory: TradingJournalFactory,
        repository_factory: TradingApiRepositoryFactory,
        environment: TradingEnvironment,
        manual_enabled: bool,
        interval_seconds: float,
        data_max_age: timedelta,
        private_stream_max_silence: timedelta,
        publish: Callable[[PlatformEvent[Any]], None],
        exit_projector: ExitProjector | None = None,
        dust_allowances: DustAllowanceProvider | None = None,
        demo_clock: VerifiedExchangeClock | None = None,
        demo_admission: DemoAdmissionSnapshots | None = None,
        utc_now: UtcNow = system_utc_now,
    ) -> None:
        self._sessions = session_factory
        self._journal_factory = journal_factory
        self._queued_journal_factory = queued_journal_factory
        self._repository_factory = repository_factory
        self._gateway_factory = gateway_factory
        self._lease = lease
        self._cache = market_state
        self._instruments = instruments
        self._time_sync = time_sync
        self._health = private_stream
        self._risk = risk_manager
        self.environment = environment
        self.manual_enabled = manual_enabled
        self._interval = interval_seconds
        self._data_max_age = data_max_age
        self._max_silence = private_stream_max_silence
        self._publish = publish
        self._exit_projector = exit_projector
        self._dust_allowances = dust_allowances
        self._utc_now = utc_now
        self._gateway: BybitTradingGateway | None = None
        self._account: BybitAccountGateway | None = None
        self._ready = False
        self._task: asyncio.Task[None] | None = None
        self._demo_clock = demo_clock if environment == "demo" else None
        self._clock_task: asyncio.Task[None] | None = None
        self._demo_admission = demo_admission
        self._admission_tasks: list[asyncio.Task[None]] = []
        self._dispatching: set[str] = set()
        self._queue_ready = asyncio.Event()
        self._balances: list[AssetBalance] = []
        self._balance_synced_at: datetime | None = None
        self.last_reconciled_at: datetime | None = None
        self.reconciliation_healthy = False

    async def initialize(self) -> None:
        """Получить lease и создать simulator один раз; без live/testnet API."""
        if self.environment not in ("paper", "demo"):
            raise RuntimeUnavailableError("Trading API runtime supports paper and demo only.")
        if not await self._lease.acquire():
            raise RuntimeUnavailableError("Another process owns the trading runtime.")
        try:
            if self.environment == "paper":
                async with self._sessions() as session:
                    paper_repository = self._repository_factory(session, "paper")
                    if await paper_repository.has_previous_paper_attempt() and not (
                        await paper_repository.has_restorable_paper_state()
                    ):
                        raise RuntimeUnavailableError(
                            "Paper session from a previous process cannot be restored safely."
                        )
            self._gateway, self._account = await self._gateway_factory()
            self._ready = True
            await self.refresh_balances()
        except BaseException:
            self._ready = False
            await self._lease.close()
            raise

    async def start(self) -> None:
        """Запустить durable consumer вне HTTP request и BackgroundTasks."""
        if self._task is not None:
            return
        self._task = asyncio.create_task(self._run(), name="trading-runtime")
        if self._demo_clock is not None:
            self._clock_task = asyncio.create_task(self._warm_clock(), name="demo-clock")
        if self._demo_admission is not None:
            self._admission_tasks = [
                asyncio.create_task(self._warm_admission(False), name="demo-admission-journal"),
                asyncio.create_task(self._warm_admission(True), name="demo-admission-account"),
                asyncio.create_task(self._consume_fast_queue(), name="demo-submission-outbox"),
            ]

    async def _consume_fast_queue(self) -> None:
        """Follow durable queue notifications even while REST reconciliation is waiting."""
        while True:
            self._queue_ready.clear()
            try:
                if self.is_ready:
                    await self.process_queue_once()
            except (AppError, SQLAlchemyError, OSError) as error:
                logger.warning("DEMO submission consumer failed (%s)", type(error).__name__)
            with suppress(TimeoutError):
                async with asyncio.timeout(self._interval):
                    await self._queue_ready.wait()

    async def _warm_admission(self, account: bool) -> None:
        assert self._demo_admission is not None
        while True:
            try:
                if self.is_ready and self._account is not None:
                    if account:
                        await self._demo_admission.refresh_account(self._account)
                    else:
                        await self._demo_admission.refresh_journal()
            except (AdmissionSnapshotUnavailable, AppError, SQLAlchemyError, OSError) as error:
                logger.warning("DEMO admission refresh failed (%s)", type(error).__name__)
            await asyncio.sleep(min(self._interval, 0.5) if account else self._interval)

    async def _warm_clock(self) -> None:
        """Only expired/missing samples need a GET. Share the signer's refresh lock."""
        assert self._demo_clock is not None
        while True:
            try:
                await self._demo_clock.synchronize(refresh_before_seconds=min(1, self._interval))
            except TimeSyncError as error:
                logger.warning("DEMO signing clock unavailable (%s)", error.reason)
            await asyncio.sleep(self._interval)

    async def stop(self) -> None:
        """Остановить consumer; claim после отмены остаётся UNKNOWN без повтора POST."""
        self._ready = False
        for task in self._admission_tasks:
            task.cancel()
        for task in self._admission_tasks:
            with suppress(asyncio.CancelledError):
                await task
        self._admission_tasks.clear()
        if self._clock_task is not None:
            self._clock_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._clock_task
            self._clock_task = None
        if self._task is not None:
            self._task.cancel()
            with suppress(asyncio.CancelledError):
                await self._task
            self._task = None
        await self._lease.close()

    def _require_ready(self) -> None:
        if isinstance(self._gateway, GatewayAvailability) and not self._gateway.is_available:
            self._ready = False
        if not self._ready or self._gateway is None or self._account is None:
            raise RuntimeUnavailableError(
                "Trading runtime is unavailable or owned by another process."
            )

    @property
    def is_ready(self) -> bool:
        """Observed local readiness; commands additionally verify the PG lease."""
        return self._ready and (
            not isinstance(self._gateway, GatewayAvailability) or self._gateway.is_available
        )

    def public_health(self) -> tuple[datetime | None, datetime | None]:
        """Last actual account-stream activity and successful balance synchronization."""
        return self._health.last_heartbeat_at(), self._balance_synced_at

    async def verify_owner(self) -> bool:
        """Fresh lease ownership for commands composed outside the HTTP runtime."""
        if not self.is_ready or not await self._lease.verify():
            self._ready = False
            return False
        return True

    async def fee_rate(self, symbol: str) -> FeeRate:
        """Read account-specific fees without exposing a gateway to signal providers."""
        self._require_ready()
        assert self._account is not None
        rate = await self._account.fee_rate(symbol)
        if rate.environment not in (None, self.environment):
            raise DomainValidationError("Account fee environment does not match the runtime.")
        return rate.model_copy(update={"environment": self.environment})

    def _timing(self, request: SpotOrderRequest, phase: str) -> AdmissionTiming | None:
        guard = request.admission_guard
        if (
            self._demo_clock is None
            or guard is None
            or guard.source != "scalp_v1"
            or not guard.signal_id
        ):
            return None
        return AdmissionTiming(phase, guard.signal_id)

    def _service(
        self,
        journal: TradingJournalRepository,
        timing: AdmissionTiming | None = None,
        *,
        session: AsyncSession | None = None,
        request: SpotOrderRequest | None = None,
        allow_verified_eth_demo_entry: bool = False,
    ) -> TradingService:
        self._require_ready()
        assert self._gateway is not None and self._account is not None
        admission = self._demo_admission
        use_fast_admission = (
            timing is not None
            and admission is not None
            and request is not None
            and request.side == OrderSide.BUY
            and request.symbol == admission.symbol
        )

        async def read_admission(own_link: str | None, since: datetime) -> AdmissionSnapshot:
            assert session is not None and admission is not None
            if (
                not self.reconciliation_healthy
                or self.last_reconciled_at is None
                or not timedelta(0)
                <= self._utc_now() - self.last_reconciled_at
                <= self._data_max_age
            ):
                raise AdmissionSnapshotUnavailable("reconciliation_age")
            return await admission.read(session, exclude_order_link_id=own_link, since=since)

        return TradingService(
            self._gateway,
            self._account,
            journal,
            self._cache,
            self._instruments,
            self._time_sync,
            self._risk,
            self._health,
            data_max_age=self._data_max_age,
            private_stream_max_silence=self._max_silence,
            environment=self.environment,
            dust_allowances=self._dust_allowances,
            admission_timing=timing,
            signing_clock=self._demo_clock,
            fast_admission=read_admission if use_fast_admission else None,
            admission_version=admission.current_version
            if use_fast_admission and admission
            else None,
            allow_verified_eth_demo_entry=allow_verified_eth_demo_entry,
            utc_now=self._utc_now,
        )

    async def prepare(
        self,
        request: SpotOrderRequest,
        *,
        actor: str,
        key: str,
        correlation_id: str | None,
        journal_factory: TradingJournalFactory | None = None,
        allow_verified_eth_demo_entry: bool = False,
    ) -> OrderIntent:
        """Сохранить PENDING+outbox до 202; сеть POST не вызывается."""
        self._require_ready()
        if not self.manual_enabled:
            raise DomainValidationError("Manual order entry is disabled by configuration.")
        if not await self._lease.verify():
            self._ready = False
            raise RuntimeUnavailableError("Trading runtime lease was lost.")
        async with self._sessions() as session:
            if (
                request.side == OrderSide.BUY
                and await self._repository_factory(
                    session,
                    self.environment,
                ).entries_paused()
            ):
                raise EntriesPausedError("New entries are paused.")
            factory = journal_factory or self._queued_journal_factory
            timing = self._timing(request, "prepare")
            journal = factory(session)
            intent = await self._service(
                journal,
                timing,
                session=session,
                request=request,
                allow_verified_eth_demo_entry=allow_verified_eth_demo_entry,
            ).prepare_order(
                request,
                actor=actor,
                idempotency_key=key,
                correlation_id=correlation_id,
            )
            if timing is not None:
                # save_intent has committed. The sole consumer still claims through SQL.
                self._queue_ready.set()
                try:
                    await journal.record_audit_entry(
                        actor=actor,
                        action="submission.scalp_prepared",
                        payload={"intent_id": intent.intent_id, **timing.payload()},
                        created_at=self._utc_now(),
                    )
                except Exception as error:
                    logger.warning("IOC preparation diagnostic failed (%s)", type(error).__name__)
            return intent

    async def require_manual_exit_ready(self) -> None:
        """Require the paper/demo owner, enabled manual mode and recent reconciliation."""
        self._require_ready()
        if self.environment not in ("paper", "demo") or not self.manual_enabled:
            raise DomainValidationError("Manual close requires configured paper/demo runtime.")
        if not await self._lease.verify():
            self._ready = False
            raise RuntimeUnavailableError("Trading runtime lease was lost.")
        if (
            not self.reconciliation_healthy
            or self.last_reconciled_at is None
            or not (timedelta(0) <= self._utc_now() - self.last_reconciled_at <= self._data_max_age)
        ):
            raise RuntimeUnavailableError("Reconcile executions before closing cycles.")

    async def manual_exit_quantity_step(self, symbol: str) -> Decimal | None:
        """Persist the demo instrument quantity increment with its allocated exit."""
        await self.require_manual_exit_ready()
        if self.environment == "paper":
            return None
        instrument = await self._instruments.get(symbol)
        if not 0 <= instrument.base_precision <= 18:
            raise DomainValidationError("Instrument quantity precision is unsupported.")
        return Decimal(1).scaleb(-instrument.base_precision)

    async def process_queue_once(self) -> int:
        """Claim перед единственным POST; STARTED никогда не входит в выборку очереди."""
        self._require_ready()
        if not self.manual_enabled:
            return 0
        if not await self._lease.verify():
            self._ready = False
            raise RuntimeUnavailableError("Trading runtime lease was lost.")
        async with self._sessions() as session:
            # После каждой отправки основной цикл сначала сверяет fills/защиту.
            queued = await self._repository_factory(session, self.environment).queued(limit=20)
        processed = 0
        for index, candidate in enumerate(queued):
            async with self._sessions() as session:
                journal = self._queued_journal_factory(session)
                repository = self._repository_factory(session, self.environment)
                try:
                    lock_start = monotonic_ns()
                    await journal.acquire_entry_lock()
                    lock_ms = (monotonic_ns() - lock_start) / 1e6
                    entry = await repository.order(candidate.intent_id)
                    if entry is None:
                        continue
                    timing = self._timing(entry.intent.request, "outbox")
                    if timing is not None:
                        timing.started_ns = lock_start
                        timing.durations["lock"] = lock_ms
                    service = self._service(
                        journal,
                        timing,
                        session=session,
                        request=entry.intent.request,
                        allow_verified_eth_demo_entry=True,
                    )
                    if (
                        entry.intent.request.side == OrderSide.BUY
                        and await repository.entries_paused()
                    ):
                        await repository.reject_before_claim(
                            candidate.intent_id,
                            reason="ENTRIES_PAUSED",
                            detail="New entries are paused.",
                            now=self._utc_now(),
                            retryable=True,
                        )
                        continue
                    if entry.intent.status in (
                        InternalOrderStatus.FILLED,
                        InternalOrderStatus.REJECTED,
                        InternalOrderStatus.CANCELED,
                        InternalOrderStatus.UNPROTECTED,
                    ):
                        await repository.finish(candidate.intent_id)
                        continue
                    if isinstance(journal, ManualExitQueueGuard) and not await journal.may_dispatch(
                        entry.intent
                    ):
                        await repository.reject_before_claim(
                            candidate.intent_id,
                            reason="EXIT_DISPATCH_UNVERIFIED",
                            detail="Owned exit allocation or conflicting orders are unverified.",
                            now=self._utc_now(),
                            retryable=True,
                        )
                        continue
                    try:
                        await service.revalidate_prepared(entry.intent)
                    except RiskCheckRejected as error:
                        await repository.reject_before_claim(
                            candidate.intent_id,
                            reason=error.reason,
                            detail=error.detail or "Submission preflight rejected.",
                            now=self._utc_now(),
                            retryable=retryable_pre_submission_rejection(error.reason),
                        )
                        continue
                    admission = self._demo_admission
                    claim_at = self._utc_now()
                    if (
                        admission is not None
                        and timing is not None
                        and entry.intent.request.side == OrderSide.BUY
                        and entry.intent.request.symbol == admission.symbol
                    ):

                        async def observe_claim(
                            admission: DemoAdmissionSnapshots | None = admission,
                            service: TradingService = service,
                            session: AsyncSession = session,
                        ) -> None:
                            assert admission is not None
                            service.observe_claim_version(await admission.current_version(session))

                        claimed_now = await repository.claim(
                            candidate.intent_id, claim_at, after_claim=observe_claim
                        )
                    else:
                        claimed_now = await repository.claim(candidate.intent_id, claim_at)
                    if not claimed_now:
                        continue
                    if timing is not None:
                        timing.facts["outbox_claimed_at"] = claim_at.isoformat()
                    claimed = entry.intent.model_copy(
                        update={
                            "status": InternalOrderStatus.UNKNOWN_SUBMISSION,
                        }
                    )
                finally:
                    await journal.release_entry_lock()
                # Ни row lock, ни advisory lock не переживают claim commit.
                self._dispatching.add(claimed.order_link_id)
                try:
                    await service.dispatch_prepared(claimed, actor="submission-worker")
                    await repository.finish(claimed.intent_id)
                finally:
                    self._dispatching.discard(claimed.order_link_id)
                processed += 1
                if self._demo_clock is not None and index + 1 < len(queued):
                    self._queue_ready.set()
                break
        return processed

    async def cancel(self, identifier: str, *, actor: str) -> tuple[str, str]:
        """QUEUED отменить локально; биржевая отмена подтверждается сверкой."""
        self._require_ready()
        if not await self._lease.verify():
            self._ready = False
            raise RuntimeUnavailableError("Trading runtime lease was lost.")
        async with self._sessions() as session:
            repository = self._repository_factory(session, self.environment)
            journal = self._journal_factory(session)
            entry = await repository.order(identifier)
            if entry is None:
                raise NotFoundError("Order intent not found in this environment.")
            if await repository.cancel_queued(entry.intent.intent_id):
                request = entry.intent.request
                now = self._utc_now()
                await journal.save_exchange_order(
                    ExchangeOrder(
                        environment=self.environment,
                        order_link_id=entry.intent.order_link_id,
                        symbol=request.symbol,
                        side=request.side,
                        order_type=request.order_type,
                        qty=request.qty,
                        price=request.price,
                        status=InternalOrderStatus.CANCELED,
                        created_at=entry.intent.created_at,
                        updated_at=now,
                    ),
                    commit=False,
                )
                await journal.update_intent_status(
                    entry.intent.order_link_id,
                    InternalOrderStatus.CANCELED,
                    commit=False,
                )
                await journal.record_audit_entry(
                    actor=actor,
                    action="cancel_queued_order",
                    payload={"intent_id": entry.intent.intent_id},
                    created_at=now,
                )
                return entry.intent.intent_id, "CANCELED"
            await journal.release_entry_lock()
            if entry.intent.status in (
                InternalOrderStatus.FILLED,
                InternalOrderStatus.CANCELED,
                InternalOrderStatus.REJECTED,
            ):
                raise DomainValidationError("Order is already terminal.")
            await self._service(journal).cancel_order(
                symbol=entry.intent.request.symbol,
                actor=actor,
                order_link_id=entry.intent.order_link_id,
                order_id=entry.order.order_id if entry.order else None,
                order_filter=entry.intent.request.order_filter,
            )
            return entry.intent.intent_id, "CANCEL_REQUESTED"

    async def refresh_balances(self) -> None:
        """Обновить общий cache аккаунта с явным last_sync."""
        assert self._account is not None
        self._balances = [
            balance.model_copy(update={"environment": self.environment})
            for balance in await self._account.balances()
        ]
        self._balance_synced_at = self._utc_now()

    def balances(self) -> tuple[list[AssetBalance], datetime | None, bool]:
        """Вернуть cache, время последней удачной сверки и явный stale."""
        self._require_ready()
        return (
            self._balances,
            self._balance_synced_at,
            (
                self._balance_synced_at is None
                or self._utc_now() - self._balance_synced_at > self._data_max_age
            ),
        )

    async def dust_snapshot(
        self, *, exclude_order_link_id: str | None = None, since: datetime | None = None
    ) -> DustSnapshot:
        """Same fresh bounded residual proof for proposal facts and execution admission."""
        if self._dust_allowances is None:
            return DustSnapshot(reason="DISABLED")
        return await self._dust_allowances.snapshot(
            exclude_order_link_id=exclude_order_link_id, since=since
        )

    async def require_demo_admission_ready(self) -> None:
        if self._demo_admission is None:
            return
        try:
            async with self._sessions() as session:
                await self._demo_admission.read(
                    session, exclude_order_link_id=None, since=self._utc_now()
                )
        except AdmissionSnapshotUnavailable as error:
            raise RuntimeUnavailableError(f"DEMO admission is warming up ({error}).") from error

    async def reconcile(self) -> None:
        """Матчить resting paper и восстанавливать только факты исполнений."""
        # An in-flight read does not invalidate a previous success. Admission
        # independently checks its age; a real failure invalidates it below.
        try:
            assert self._gateway is not None and self._account is not None
            if isinstance(self._gateway, PaperExecutionDriver):
                for symbol in self._cache.symbols():
                    await self._gateway.match_orders(symbol)
            async with self._sessions() as session:
                report = await ReconciliationService(
                    self._gateway,
                    self._account,
                    self._journal_factory(session),
                    tuple(self._cache.symbols()),
                    environment=self.environment,
                    utc_now=self._utc_now,
                    in_flight=self._dispatching.__contains__,
                ).reconcile_orders()
            if self._exit_projector is not None:
                await self._exit_projector.project()
            if isinstance(self._gateway, PaperExecutionDriver):
                for event in self._gateway.drain_events():
                    self._publish(event)
        except BaseException:
            self.reconciliation_healthy = False
            raise
        # Unowned exchange orders are observed/audited separately; errors or
        # incomplete owned executions never establish a successful reconciliation.
        self.reconciliation_healthy = report.errors == 0 and report.unresolved == 0
        if self.reconciliation_healthy:
            self.last_reconciled_at = self._utc_now()

    async def _run(self) -> None:
        while True:
            if self._demo_admission is None:
                self._queue_ready.clear()
            try:
                if not self._ready:
                    await self.initialize()
                if not await self._lease.verify():
                    self._ready = False
                    await self._lease.close()
                    raise RuntimeUnavailableError("Trading runtime lease was lost.")
            except (AppError, SQLAlchemyError, OSError) as error:
                logger.warning(
                    "⚠️ trading runtime cycle failed (error_type=%s)", type(error).__name__
                )
            else:
                steps: tuple[Callable[[], Awaitable[object]], ...] = (
                    self.reconcile,
                    self.refresh_balances,
                )
                if self._demo_admission is None:
                    steps = (self.process_queue_once, *steps)
                for step in steps:
                    try:
                        self._require_ready()
                        await step()
                    except (AppError, SQLAlchemyError, OSError) as error:
                        logger.warning(
                            "⚠️ trading runtime step failed (step=%s, error_type=%s)",
                            step.__name__,
                            type(error).__name__,
                        )
            if self._demo_clock is None or self._demo_admission is not None:
                await asyncio.sleep(self._interval)
            else:
                with suppress(TimeoutError):
                    async with asyncio.timeout(self._interval):
                        await self._queue_ready.wait()


class TradingQueryService:
    """Read model доступен и в API-процессе, который не владеет trading lease."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        environment: TradingEnvironment,
        *,
        repository_factory: TradingApiRepositoryFactory,
    ) -> None:
        self._sessions = sessions
        self._repository_factory = repository_factory
        self._environment = environment

    async def orders(
        self, limit: int, offset: int
    ) -> list[tuple[OrderIntent, ExchangeOrder | None, Decimal]]:
        """Ограниченная страница собственных намерений."""
        async with self._sessions() as session:
            return await self._repository_factory(session, self._environment).orders(limit, offset)

    async def order(self, identifier: str) -> OrderJournal:
        """Подробный журнал; чужая среда не раскрывается."""
        async with self._sessions() as session:
            entry = await self._repository_factory(session, self._environment).order(identifier)
        if entry is None:
            raise NotFoundError("Order intent not found in this environment.")
        return entry

    async def executions(self, limit: int, offset: int) -> list[Fill]:
        """Фактические fills текущей среды."""
        async with self._sessions() as session:
            return await self._repository_factory(session, self._environment).executions(
                limit, offset
            )

    async def trades(self, limit: int, offset: int) -> list[TradeCycle]:
        """Логические сделки текущей среды."""
        async with self._sessions() as session:
            return await self._repository_factory(session, self._environment).trades(limit, offset)
