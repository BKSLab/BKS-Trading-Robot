"""Connect audited LLM proposals, the existing outbox and allocated DEMO exits."""

from collections.abc import Callable
from contextlib import suppress
from dataclasses import replace
from datetime import datetime, timedelta
from decimal import ROUND_DOWN, Decimal

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.core.autopilot_settings import AutopilotSettings
from src.core.clock import UtcNow, system_utc_now
from src.domain.autopilot import AutopilotIteration
from src.domain.llm import LlmRun
from src.domain.llm_validation import validate_llm_decision
from src.domain.market.freshness import order_book_ages
from src.domain.market.orderbook import StaleOrderBookError
from src.domain.risk.risk_manager import RiskRejectionReason, retryable_pre_submission_rejection
from src.domain.trading.dust import BoundedDustPolicy, DustSnapshot, residual_dust_reason
from src.domain.trading.enums import (
    InternalOrderStatus,
    OrderFilter,
    OrderSide,
    OrderType,
    TradeCycleStatus,
)
from src.domain.trading.models import OrderAdmissionGuard, OrderIntent, SpotOrderRequest
from src.exceptions import AppError, DomainValidationError, RiskCheckRejected
from src.services.context_snapshot import ContextPipelineReadService
from src.services.instrument_service import InstrumentService
from src.services.market_state import MarketStateCache
from src.services.ports.autopilot_execution import AutopilotObservation
from src.services.ports.manual_exit import (
    ExitFacts,
    ExitJournalFactory,
    ManualExitRepositoryFactory,
)
from src.services.ports.operations import OperationsRepositoryFactory
from src.services.ports.runtime import TradingJournalFactory
from src.services.ports.trading import OrderJournal, TradingJournalRepository
from src.services.runtime import TradingRuntime, confirmed_order_status
from src.services.time_sync import TimeSyncError
from src.services.trading import order_link_id_for
from src.services.trading.manual_exit import (
    ExitAccounting,
    ManualExitService,
    account_exit,
    manual_exit_command_id,
)
from src.services.trading.spot_exit import DemoNativeStopProtection

_TERMINAL = frozenset({"Filled", "Cancelled", "Rejected", "Deactivated", "PartiallyFilledCanceled"})
_EXIT_RECONCILIATION_GRACE = timedelta(seconds=15)
_INTERNAL_TERMINAL = frozenset(
    {
        InternalOrderStatus.FILLED,
        InternalOrderStatus.CANCELED,
        InternalOrderStatus.REJECTED,
    }
)
ProtectionFactory = Callable[[TradingJournalRepository], DemoNativeStopProtection]


def _entry_terminal(entry: OrderJournal) -> bool:
    # Execution-topic facts can prove FILLED before any raw order-topic status arrives.
    return entry.intent.status in _INTERNAL_TERMINAL or (
        entry.order is not None
        and (entry.order.status in _INTERNAL_TERMINAL or entry.order.exchange_status in _TERMINAL)
    )


class AutopilotExecutionAdapter:
    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        runtime: TradingRuntime,
        policy: AutopilotSettings,
        market: MarketStateCache,
        instruments: InstrumentService,
        context: ContextPipelineReadService,
        journals: TradingJournalFactory,
        exits: ManualExitRepositoryFactory,
        exit_journals: ExitJournalFactory,
        operations: OperationsRepositoryFactory,
        close_service: ManualExitService,
        protection: ProtectionFactory,
        *,
        utc_now: UtcNow = system_utc_now,
        exchange_utc_now: UtcNow | None = None,
    ) -> None:
        self._sessions, self._runtime, self._policy = sessions, runtime, policy
        self._market, self._instruments, self._context = market, instruments, context
        self._journals, self._exits, self._exit_journals = journals, exits, exit_journals
        self._operations, self._close, self._protection = operations, close_service, protection
        self._now = utc_now
        self._exchange_now = exchange_utc_now or utc_now
        self.environment: str = runtime.environment

    async def verify_owner(self) -> bool:
        return await self._runtime.verify_owner()

    async def pause_entries(self, paused: bool) -> None:
        async with self._sessions() as session:
            await self._operations(session, "demo").set_autopilot_paused(paused, self._now())

    async def entry_pause_reason(self) -> str | None:
        async with self._sessions() as session:
            return await self._operations(session, "demo").entry_pause_reason()

    async def prepare_start(self) -> None:
        if self.environment != "demo" or not await self.verify_owner():
            raise DomainValidationError("A verified DEMO runtime owner is required.")
        await self._runtime.require_manual_exit_ready()
        await self._runtime.require_demo_admission_ready()
        dust = await self._runtime.dust_snapshot()
        async with self._sessions() as session:
            journal = self._journals(session)
            if await journal.has_unknown_submission_intents():
                raise DomainValidationError("Resolve unknown submissions before starting.")
            positions = await journal.count_open_trade_cycles(
                exclude_cycle_ids=[item.cycle_id for item in dust.allowances]
            )
            unprotected = await journal.has_unprotected_entries(
                "demo", exclude_entry_ids=[item.entry_order_link_id for item in dust.allowances]
            )
        if positions or unprotected:
            raise DomainValidationError("Reconcile existing owned positions before a new pilot.")

    async def snapshot_id(self, symbol: str, now: datetime) -> int | None:
        snapshot = await self._context.latest_snapshot(symbols=(symbol,), as_of=now)
        if snapshot is None or snapshot.id is None or snapshot.valid_until <= now:
            return None
        return snapshot.id

    async def entry_request(self, run: LlmRun) -> SpotOrderRequest:
        now = self._now()
        decision = run.decision
        if (
            run.environment != "demo"
            or run.symbol != self._policy.symbol
            or run.input_payload.market_source != "bybit_public"
            or decision is None
            or decision.action != "buy"
            or decision.proposed_trade is None
            or validate_llm_decision(run.input_payload, decision, now).accepted_action != "buy"
        ):
            raise DomainValidationError("A fresh accepted real-market BUY proposal is required.")
        proposal = decision.proposed_trade
        ticker = self._market.ticker(run.symbol)
        if ticker is None or self._market.is_stale(run.symbol):
            raise DomainValidationError("Current market data is unavailable.")
        book = self._market.book_snapshot(run.symbol)
        if book.best_bid is None or book.best_ask is None:
            raise DomainValidationError("A current two-sided order book is required.")
        reference = book.mid_price
        assert reference is not None
        deviation = abs(reference - proposal.entry_price) / proposal.entry_price * 100
        if deviation > self._policy.max_price_deviation_percent:
            raise DomainValidationError("The market moved outside the proposal price tolerance.")
        if not proposal.stop_loss < book.best_bid.price < proposal.take_profit:
            raise DomainValidationError("The market has already crossed a proposed exit boundary.")
        instrument = await self._instruments.get(run.symbol)
        step = Decimal(1).scaleb(-instrument.base_precision)
        qty = proposal.base_quantity
        if qty is None:
            qty = (proposal.quote_notional / proposal.entry_price / step).to_integral_value(
                rounding=ROUND_DOWN
            ) * step
        notional = qty * proposal.entry_price
        if (
            not 0 < notional <= self._policy.target_notional
            or notional > self._policy.max_entry_notional
            or qty % step != 0
            or proposal.entry_price % instrument.tick_size != 0
            or proposal.stop_loss % instrument.tick_size != 0
            or proposal.take_profit % instrument.tick_size != 0
        ):
            raise DomainValidationError("The proposal exceeds pilot size or instrument increments.")
        return SpotOrderRequest(
            symbol=run.symbol,
            side=OrderSide.BUY,
            order_type=OrderType.LIMIT,
            qty=qty,
            price=proposal.entry_price,
            admission_guard=OrderAdmissionGuard(
                llm_run_id=run.run_id,
                valid_until=decision.valid_until,
                entry_price=proposal.entry_price,
                stop_loss=proposal.stop_loss,
                take_profit=proposal.take_profit,
                max_price_deviation_percent=self._policy.max_price_deviation_percent,
            ),
        )

    async def submit_entry(
        self, iteration: AutopilotIteration, *, allow_new: bool
    ) -> OrderIntent | None:
        if self.environment != "demo" or not await self.verify_owner():
            raise DomainValidationError("DEMO runtime lease is unavailable.")
        link = order_link_id_for(iteration.idempotency_key)
        async with self._sessions() as session:
            existing = await self._journals(session).get_order_journal(link)
        if existing is not None:
            return existing.intent
        if not allow_new:
            return None
        request = SpotOrderRequest.model_validate(iteration.proposal)
        allowed_symbols = self._policy.trading_symbols
        if self._policy.selection_mode == "llm":
            guard = request.admission_guard
            if (
                self._policy.signal_mode != "scalp_demo"
                or guard is None
                or guard.source != "scalp_v1"
                or guard.signal_id != iteration.iteration_id
            ):
                raise DomainValidationError("Hourly entry requires its persisted scalp signal.")
            # Runtime preparation proves that this exact signal belongs to a frozen trade pick.
            allowed_symbols = self._policy.watch_symbols
        if (
            request.symbol != iteration.symbol
            or request.symbol not in allowed_symbols
            or request.side != OrderSide.BUY
        ):
            raise DomainValidationError("Autopilot cannot admit this entry request.")
        # Repeat the time bound after a crash between validation and admission.
        if iteration.decision is None:
            raise DomainValidationError("The original decision is missing.")
        deadline = datetime.fromisoformat(iteration.decision["valid_until"])
        if deadline <= self._now():
            raise RiskCheckRejected(
                reason=RiskRejectionReason.PROPOSAL_EXPIRED,
                detail="The original proposal expired before admission.",
            )
        return await self._runtime.prepare(
            request,
            actor="autopilot",
            key=iteration.idempotency_key,
            correlation_id=iteration.iteration_id,
            allow_verified_eth_demo_entry=self._policy.eth_demo_15_enabled,
        )

    async def _entry(self, iteration: AutopilotIteration) -> OrderJournal | None:
        async with self._sessions() as session:
            return await self._journals(session).get_order_journal(
                order_link_id_for(iteration.idempotency_key)
            )

    async def _request_close(
        self, iteration: AutopilotIteration, cycle_id: str, reason: str
    ) -> AutopilotObservation:
        result = await self._close.close(
            f"autopilot-exit:{iteration.iteration_id}",
            actor="autopilot",
            correlation_id=iteration.iteration_id,
            cycle_id=cycle_id,
            retry_preflight_failures=True,
        )
        errors = [item.reason for item in result.errors if item.cycle_id == cycle_id]
        if len(errors) == 1 and retryable_pre_submission_rejection(errors[0]):
            return AutopilotObservation(
                "waiting", cycle_id, errors[0], {"exit_preflight_rejection": errors[0]}
            )
        if errors:
            return AutopilotObservation(
                "intervention", cycle_id, errors[0], {"exit_blocked_reason": errors[0]}
            )
        return AutopilotObservation(
            "waiting",
            cycle_id,
            metadata={
                "exit_requested": True,
                "exit_reason": reason,
                "exit_preflight_rejection": None,
                "exit_intent_ids": [item.intent_id for item in result.items],
            },
        )

    async def _pending_dust_observation(
        self,
        facts: ExitFacts,
        accounting: ExitAccounting,
        ordinary_exit: OrderJournal,
        dust: DustSnapshot,
        policy: AutopilotSettings,
    ) -> AutopilotObservation | None:
        """Allow a short projection window for a known sub-step residual, without granting dust."""
        if (
            dust.reason not in (None, "FILTERS_UNAVAILABLE")
            or policy.max_cycle_dust_quote <= 0
            or ordinary_exit.intent.status != InternalOrderStatus.FILLED
            or ordinary_exit.order is None
            or ordinary_exit.order.status != InternalOrderStatus.FILLED
            or ordinary_exit.order.symbol != facts.cycle.symbol
            or ordinary_exit.order.order_filter not in (None, OrderFilter.ORDER)
            or not ordinary_exit.fills
        ):
            return None
        observed_at = max(fill.observed_at for fill in ordinary_exit.fills)
        deadline = observed_at + _EXIT_RECONCILIATION_GRACE
        if not observed_at <= self._now() < deadline:
            return None
        allocation = next(
            (
                item
                for item in facts.allocations
                if item.intent_id == ordinary_exit.intent.intent_id
            ),
            None,
        )
        if (
            allocation is None
            or allocation.quantity_step is None
            or not allocation.quantity_step.is_finite()
            or not 0 < accounting.remaining < allocation.quantity_step
        ):
            return None
        active = {item.intent_id for item in facts.allocations if item.active}
        if active - {item.intent.intent_id for item in facts.exits}:
            return None
        projection_pending = bool(active) or set(facts.cycle.exit_fill_ids) != {
            fill.exec_id for fill in accounting.exit_fills
        }
        if not projection_pending and dust.reason is None:
            return None

        # Ignore only the unreleased allocations for already reconciled terminal orders
        # when checking whether some other conflict requires immediate intervention.
        projected = replace(
            facts, allocations=[replace(item, active=False) for item in facts.allocations]
        )
        async with self._sessions() as session:
            if await self._exits(session).conflict(projected, dust_only=True):
                return None
        symbol = facts.cycle.symbol
        try:
            instrument = await self._instruments.get(symbol)
        except AppError:
            return None
        price = max(fill.price for fill in ordinary_exit.fills)
        ticker = self._market.ticker(symbol)
        if ticker is not None:
            price = max(
                price,
                ticker.last_price,
                ticker.bid1_price or Decimal(0),
                ticker.ask1_price or Decimal(0),
            )
        dust_policy = BoundedDustPolicy(
            enabled=True,
            max_cycle_quote=policy.max_cycle_dust_quote,
            max_total_quote=policy.max_total_dust_quote,
        )
        if (
            instrument.symbol != symbol
            or residual_dust_reason(accounting.remaining, instrument, price, dust_policy)
            != "BELOW_QTY_STEP"
            or dust.total_quote + accounting.remaining * price > dust_policy.max_total_quote
            or not observed_at <= self._now() < deadline
        ):
            return None
        return AutopilotObservation(
            "waiting",
            facts.cycle.trade_cycle_id,
            "allocated_exit_dust_reconciliation_pending",
            {
                "exit_requested": True,
                "remaining": str(accounting.remaining),
                "dust_pending_reason": "exit_projection_pending"
                if projection_pending
                else "filters_unavailable",
                "dust_pending_until": deadline.isoformat(),
            },
        )

    def _confirm_allocated_close_projection(
        self, facts: ExitFacts, accounting: ExitAccounting
    ) -> AutopilotObservation | None:
        cycle = facts.cycle
        allocated = {item.intent_id for item in facts.allocations} == {
            item.intent.intent_id for item in facts.exits
        }
        projected = cycle.exit_fill_ids == [fill.exec_id for fill in accounting.exit_fills]
        released = not any(item.active for item in facts.allocations)
        if (
            allocated
            and projected
            and released
            and cycle.status == TradeCycleStatus.CLOSED
            and cycle.realized_pnl is not None
            and cycle.closed_at == max(fill.exchange_time for fill in accounting.exit_fills)
        ):
            entry_id = facts.entries[0].intent.order_link_id
            if any(
                status.entry_id != entry_id
                or status.checked_at is None
                or status.entry_qty != accounting.consumed
                or status.exited_qty != accounting.consumed
                or status.protected_qty != 0
                for status in facts.protection
            ):
                return AutopilotObservation(
                    "intervention", cycle.trade_cycle_id, "allocated_exit_close_protection_conflict"
                )
            return None
        if allocated and cycle.status == TradeCycleStatus.OPEN and not (projected and released):
            observed_at = max(fill.observed_at for fill in accounting.exit_fills)
            deadline = observed_at + _EXIT_RECONCILIATION_GRACE
            if observed_at <= self._now() < deadline:
                return AutopilotObservation(
                    "waiting",
                    cycle.trade_cycle_id,
                    "allocated_exit_close_projection_pending",
                    {"exit_requested": True, "close_projection_until": deadline.isoformat()},
                )
            return AutopilotObservation(
                "intervention", cycle.trade_cycle_id, "allocated_exit_close_projection_overdue"
            )
        return AutopilotObservation(
            "intervention", cycle.trade_cycle_id, "allocated_exit_close_projection_conflict"
        )

    async def observe(
        self, iteration: AutopilotIteration, policy: AutopilotSettings, *, stop_requested: bool
    ) -> AutopilotObservation:
        entry = await self._entry(iteration)
        if entry is None:
            return AutopilotObservation("intervention", reason="accepted_entry_journal_missing")
        order = entry.order
        terminal = _entry_terminal(entry)
        elapsed = self._now() - entry.intent.created_at
        if not terminal:
            if (
                stop_requested
                or entry.fills
                or elapsed >= timedelta(seconds=policy.entry_timeout_seconds)
            ):
                if entry.intent.status == InternalOrderStatus.UNKNOWN_SUBMISSION:
                    return AutopilotObservation("waiting", reason="unknown_entry_submission")
                try:
                    await self._runtime.cancel(entry.intent.intent_id, actor="autopilot")
                except DomainValidationError as error:
                    if error.detail != "Order is already terminal.":
                        raise
                    # A fill/cancel can commit between our read and runtime's readback.
                    latest = await self._entry(iteration)
                    if latest is None or not _entry_terminal(latest):
                        raise
                    return AutopilotObservation(
                        "waiting",
                        reason="entry_terminal_during_cancel",
                        metadata={"entry_status": latest.intent.status.value},
                    )
            return AutopilotObservation(
                "waiting", metadata={"entry_status": entry.intent.status.value}
            )
        read_status, _ = confirmed_order_status(
            entry.intent, order, sum((fill.qty for fill in entry.fills), Decimal(0))
        )
        if read_status == "PENDING_RECONCILIATION":
            return AutopilotObservation("waiting", reason="entry_executions_pending")
        if not entry.fills:
            if order is not None and order.filled_qty > 0:
                return AutopilotObservation("waiting", reason="entry_executions_pending")
            return AutopilotObservation("skipped", reason="entry_terminal_without_fills")
        cycle_id = f"tc-{entry.intent.order_link_id}"
        async with self._sessions() as session:
            facts = await self._exits(session).facts(cycle_id)
        if facts is None:
            return AutopilotObservation("waiting", reason="entry_projection_pending")
        accounting = account_exit(facts)
        if not accounting.entries_complete:
            return AutopilotObservation("waiting", cycle_id, "entry_executions_pending")
        ordinary_exits = [
            item for item in facts.exits if item.intent.request.order_filter == OrderFilter.ORDER
        ]
        dust = await self._runtime.dust_snapshot()
        allowance = next((item for item in dust.allowances if item.cycle_id == cycle_id), None)
        if (
            accounting.exit_fills
            and accounting.exits_complete
            and (accounting.remaining == 0 or allowance is not None)
        ):
            if accounting.remaining == 0 and ordinary_exits:
                projection = self._confirm_allocated_close_projection(facts, accounting)
                if projection is not None:
                    return projection
            return AutopilotObservation(
                "completed",
                cycle_id,
                "bounded_dust_retained" if allowance else "owned_cycle_closed",
                {
                    "remaining": str(accounting.remaining),
                    "fees": str(accounting.fees),
                    "cash_in": str(accounting.cash_in),
                    "cash_out": str(accounting.cash_out),
                    "realized_pnl": str(allowance.realized_pnl)
                    if allowance
                    else str(accounting.cash_out - accounting.cash_in),
                    "dust_quote": str(allowance.quote_value) if allowance else "0",
                    "executions_complete": True,
                    "dust_pending_reason": None,
                    "dust_pending_until": None,
                    "close_projection_until": None,
                },
            )
        if len(policy.trading_symbols) == 1:
            async with self._sessions() as session:
                await self._operations(session, "demo").hold_position_pause(
                    iteration.iteration_id, self._now()
                )
        # An ordinary allocated exit already exists, even if the process crashed before its receipt.
        rejected_exits = ordinary_exits and all(
            item.intent.status == InternalOrderStatus.REJECTED for item in ordinary_exits
        )
        if len(ordinary_exits) == 1 and accounting.exits_complete and not rejected_exits:
            settling = await self._pending_dust_observation(
                facts, accounting, ordinary_exits[0], dust, policy
            )
            if settling is not None:
                return settling
        if ordinary_exits and (accounting.exits_complete or rejected_exits):
            return AutopilotObservation(
                "intervention",
                cycle_id,
                "allocated_exit_rejected"
                if rejected_exits
                else "allocated_exit_terminal_with_remainder",
                {"dust_pending_reason": None, "dust_pending_until": None},
            )
        if ordinary_exits:
            return AutopilotObservation("waiting", cycle_id, metadata={"exit_requested": True})
        blocked_reason = iteration.metadata.get("exit_blocked_reason")
        if isinstance(blocked_reason, str):
            return AutopilotObservation("intervention", cycle_id, blocked_reason)
        assert iteration.decision is not None
        proposal = iteration.decision.get("proposed_trade")
        if not isinstance(proposal, dict):
            return AutopilotObservation(
                "intervention", cycle_id, "original_exit_parameters_missing"
            )
        stop_price, take_profit = Decimal(proposal["stop_loss"]), Decimal(proposal["take_profit"])
        instrument = await self._instruments.get(iteration.symbol)
        step = Decimal(1).scaleb(-instrument.base_precision)
        book = None
        age_limit = timedelta(
            seconds=(policy.scalp.max_book_age_seconds if policy.signal_mode != "llm" else 120)
        )
        fresh = False
        with suppress(KeyError, StaleOrderBookError, TimeSyncError):
            book = self._market.book_snapshot(iteration.symbol)
            fresh = book.best_bid is not None and order_book_ages(
                book, local_now=self._now(), exchange_now=self._exchange_now()
            ).is_fresh(age_limit)
        reference = book.best_bid.price if book is not None and book.best_bid else Decimal(0)
        hold_seconds = policy.max_hold_seconds
        if policy.all_strategy_demo:
            evaluation = iteration.metadata.get("strategy_evaluation", {})
            features = evaluation.get("features", {}) if isinstance(evaluation, dict) else {}
            time_stop = features.get("time_stop_seconds") if isinstance(features, dict) else None
            if type(time_stop) is int and time_stop > 0:
                hold_seconds = min(hold_seconds, time_stop)
        timed_out = self._now() - facts.cycle.opened_at >= timedelta(seconds=hold_seconds)
        exit_reason = iteration.metadata.get("exit_reason")
        recovered_decision = isinstance(exit_reason, str)
        if not isinstance(exit_reason, str):
            exit_reason = (
                "pilot_stopped"
                if stop_requested
                else "maximum_hold_time"
                if timed_out
                else "take_profit"
                if fresh and reference >= take_profit
                else "stop_boundary_crossed"
                if fresh and reference <= stop_price
                else None
            )
        if exit_reason and not iteration.metadata.get("exit_decided_at"):
            # The coordinator commits this decision before the next observation may cancel
            # protection or prepare an exit. A legacy saved reason also resumes this way.
            return AutopilotObservation(
                "waiting",
                cycle_id,
                metadata={
                    "exit_reason": exit_reason,
                    "exit_decided_at": self._now().isoformat(),
                    "exit_trigger_bid": str(reference)
                    if fresh and not recovered_decision
                    else None,
                },
            )
        stop_link = DemoNativeStopProtection.link(entry.intent.order_link_id)
        async with self._sessions() as session:
            stop_journal = await self._journals(session).get_order_journal(stop_link)
        if stop_journal is None and exit_reason:
            return await self._request_close(iteration, cycle_id, exit_reason)
        command_id = manual_exit_command_id(
            "demo", f"autopilot-protection:{iteration.iteration_id}"
        )
        async with self._sessions() as session:
            await self._exits(session).begin_command(
                command_id, limit=1, actor="autopilot", now=self._now(), cycle_id=cycle_id
            )
        async with self._sessions() as session:
            journal = self._exit_journals(cycle_id, command_id, step)(session)
            protection = self._protection(journal)
            if stop_journal is None:
                if not fresh:
                    return AutopilotObservation(
                        "intervention", cycle_id, "market_stale_before_protection"
                    )
                status = await protection.ensure(
                    entry.intent.order_link_id,
                    stop_price=stop_price,
                    take_profit_price=take_profit,
                    quantity_step=step,
                    reference_price=reference,
                    actor="autopilot",
                )
                return AutopilotObservation(
                    "waiting",
                    cycle_id,
                    metadata={
                        "protection_state": status.state.value,
                        "protection_detail": status.detail,
                    },
                )
            # Recover provenance if a crash followed the durable prepare but preceded status save.
            status = await protection.ensure(
                entry.intent.order_link_id,
                stop_price=stop_price,
                take_profit_price=take_profit,
                quantity_step=step,
                reference_price=reference,
                actor="autopilot",
            )
            metadata = {
                "protection_state": status.state.value,
                "protection_detail": status.detail,
                "protection_order_ids": status.protection_order_ids,
            }
            if exit_reason:
                if not fresh and stop_journal.intent.status not in _INTERNAL_TERMINAL:
                    return AutopilotObservation(
                        "waiting",
                        cycle_id,
                        RiskRejectionReason.STALE_MARKET_DATA,
                        {
                            **metadata,
                            "exit_preflight_rejection": RiskRejectionReason.STALE_MARKET_DATA,
                        },
                    )
                cancellation = await protection.cancel_for_exit(
                    entry.intent.order_link_id, quantity_step=step, actor="autopilot"
                )
                current = await journal.get_protection_status(entry.intent.order_link_id)
                if current is not None:
                    metadata.update(
                        protection_state=current.state.value,
                        protection_detail=current.detail,
                        protection_order_ids=current.protection_order_ids,
                    )
                metadata["native_stop_exit_detail"] = cancellation.detail
                if not cancellation.can_place_exit:
                    return AutopilotObservation("waiting", cycle_id, metadata=metadata)
            else:
                pending = stop_journal.intent.status in {
                    InternalOrderStatus.PENDING_SUBMISSION,
                    InternalOrderStatus.UNKNOWN_SUBMISSION,
                }
                if status.state.value != "PROTECTED" and not pending:
                    return AutopilotObservation(
                        "intervention", cycle_id, "native_stop_unconfirmed", metadata
                    )
                return AutopilotObservation("waiting", cycle_id, metadata=metadata)
        close = await self._request_close(iteration, cycle_id, exit_reason)
        return replace(close, metadata={**metadata, **close.metadata})
