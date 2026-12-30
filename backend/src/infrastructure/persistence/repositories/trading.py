"""Реализация репозитория торгового журнала (порт — services/ports/trading.py).

Идемпотентность (спека §8): дубликат `orderLinkId` намерения отклоняется
DuplicateOrderIntentError, дубликат `execId` fill поглощается
INSERT ... ON CONFLICT DO NOTHING — повторные события private WS не плодят
записи. `record_submission` сохраняет связку intent → order → fills одним
коммитом; при любой ошибке транзакция откатывается целиком. Ошибки БД
перехватываются, сессия откачивается, наружу уходит RepositoryError.
"""

import logging
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta
from decimal import ROUND_DOWN, Decimal, localcontext
from itertools import batched
from typing import Any, Literal
from typing import cast as type_cast

from pydantic import ValidationError
from sqlalchemy import (
    BigInteger,
    DateTime,
    Numeric,
    Text,
    and_,
    case,
    cast,
    exists,
    func,
    or_,
    select,
    update,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement

from src.core.clock import system_utc_now
from src.db.models import (
    ExchangeOrderRecord,
    FillRecord,
    OrderIntentRecord,
    ProtectionRecord,
    RiskEventRecord,
    TradeCycleRecord,
    TradingAuditRecord,
)
from src.db.models.autopilot import AutopilotControlRecord, AutopilotIterationRecord
from src.db.models.manual_exit import ManualExitAllocationRecord
from src.db.models.operations import TradingControlRecord
from src.db.models.runtime import SubmissionOutboxRecord
from src.db.models.strategy_evaluations import StrategyEvaluationRecord
from src.domain.autopilot import (
    SCALP_SYMBOLS,
    autopilot_configuration_hash,
    configured_trade_strategies,
    configured_trade_symbols,
    selection_window_deadline,
    selection_window_index,
    selection_window_tradable,
)
from src.domain.common import TradingEnvironment
from src.domain.strategies.contracts import STRATEGY_IDS, StrategyEvaluation, StrategyStatus
from src.domain.strategies.orderbook_imbalance import WINDOW
from src.domain.trading.enums import (
    InternalOrderStatus,
    OrderFilter,
    OrderSide,
    OrderType,
    ProtectionState,
    TimeInForce,
    TpSlOrderType,
    TradeCycleStatus,
)
from src.domain.trading.models import (
    ExchangeOrder,
    Fill,
    OrderAdmissionGuard,
    OrderIntent,
    ProtectionStatus,
    SpotOrderRequest,
    TradeCycle,
)
from src.domain.trading.order_state import ALLOWED_TRANSITIONS
from src.exceptions import DuplicateOrderIntentError, NotFoundError, RepositoryError
from src.services.demo_strategy_execution import trade_geometry
from src.services.ports.trading import (
    OrderJournal,
)
from src.services.ports.trading import (
    TradingJournalRepository as TradingJournalRepositoryPort,
)
from src.services.trading import order_link_id_for

logger = logging.getLogger(__name__)


def _reachable_statuses(status: InternalOrderStatus) -> tuple[str, ...]:
    """Снимок может пропустить промежуточные события, но не идти назад."""
    reached: set[InternalOrderStatus] = set()
    pending = list(ALLOWED_TRANSITIONS[status])
    while pending:
        target = pending.pop()
        if target not in reached:
            reached.add(target)
            pending.extend(ALLOWED_TRANSITIONS[target])
    return tuple(sorted(target.value for target in reached))


_FORWARD_STATUSES = {
    status.value: _reachable_statuses(status)
    for status in InternalOrderStatus
    if ALLOWED_TRANSITIONS[status]
}
_UNCERTAIN_STATUSES = (
    InternalOrderStatus.PENDING_SUBMISSION.value,
    InternalOrderStatus.UNKNOWN_SUBMISSION.value,
)
_CORRECTABLE_TERMINAL_STATUSES = (
    InternalOrderStatus.CANCELED.value,
    InternalOrderStatus.REJECTED.value,
)
_ORDER_METADATA_FIELDS = {
    "exchange_updated_at",
    "exchange_status",
    "stop_order_type",
    "trigger_price",
    "take_profit",
    "stop_loss",
    "tp_limit_price",
    "sl_limit_price",
    "order_filter",
    "leaves_qty",
    "oco_trigger_by",
}


def _intent_values(intent: OrderIntent) -> dict[str, object]:
    """Domain OrderIntent -> колонки OrderIntentRecord (request расплющивается)."""
    request = intent.request
    return {
        "intent_id": intent.intent_id,
        "environment": intent.environment,
        "order_link_id": intent.order_link_id,
        "symbol": request.symbol,
        "side": request.side.value,
        "order_type": request.order_type.value,
        "qty": request.qty,
        "price": request.price,
        "time_in_force": request.time_in_force.value,
        "order_filter": request.order_filter.value,
        "trigger_price": request.trigger_price,
        "admission_guard": request.admission_guard.model_dump(mode="json")
        if request.admission_guard is not None
        else None,
        "take_profit": request.take_profit,
        "stop_loss": request.stop_loss,
        "tp_order_type": request.tp_order_type.value if request.tp_order_type else None,
        "sl_order_type": request.sl_order_type.value if request.sl_order_type else None,
        "tp_limit_price": request.tp_limit_price,
        "sl_limit_price": request.sl_limit_price,
        "slippage_tolerance": request.slippage_tolerance,
        "status": intent.status.value,
        "correlation_id": intent.correlation_id,
        "created_at": intent.created_at,
    }


def _order_values(order: ExchangeOrder) -> dict[str, object]:
    """Domain ExchangeOrder -> колонки ExchangeOrderRecord."""
    return {
        "order_link_id": order.order_link_id,
        "environment": order.environment,
        "protection_metadata": order.model_dump(
            mode="json",
            include=_ORDER_METADATA_FIELDS,
            exclude_none=True,
        ),
        "order_id": order.order_id,
        "symbol": order.symbol,
        "side": order.side.value,
        "order_type": order.order_type.value,
        "qty": order.qty,
        "price": order.price,
        "filled_qty": order.filled_qty,
        "avg_fill_price": order.avg_fill_price,
        "status": order.status.value,
        "created_at": order.created_at,
        "updated_at": order.updated_at,
    }


def _fill_values(fill: Fill) -> dict[str, object]:
    """Domain Fill -> колонки FillRecord."""
    return {
        "exec_id": fill.exec_id,
        "environment": fill.environment,
        "order_id": fill.order_id,
        "order_link_id": fill.order_link_id,
        "symbol": fill.symbol,
        "side": fill.side.value,
        "price": fill.price,
        "qty": fill.qty,
        "fee": fill.fee,
        "fee_asset": fill.fee_asset,
        "is_maker": fill.is_maker,
        "exchange_time": fill.exchange_time,
        "observed_at": fill.observed_at,
    }


def _cycle_values(cycle: TradeCycle) -> dict[str, object]:
    """Domain TradeCycle -> колонки TradeCycleRecord."""
    return {
        "trade_cycle_id": cycle.trade_cycle_id,
        "environment": cycle.environment,
        "symbol": cycle.symbol,
        "side": cycle.side.value,
        "entry_fill_ids": list(cycle.entry_fill_ids),
        "exit_fill_ids": list(cycle.exit_fill_ids),
        "fees_total": cycle.fees_total,
        "realized_pnl": cycle.realized_pnl,
        "status": cycle.status.value,
        "opened_at": cycle.opened_at,
        "closed_at": cycle.closed_at,
    }


def _protection_values(status: ProtectionStatus) -> dict[str, object]:
    """Полный typed DTO и индексируемые поля последней проверки защиты."""
    return {
        "entry_id": status.entry_id,
        "environment": status.environment,
        "state": status.state.value,
        "association_verified": status.association_verified,
        "entry_qty": status.entry_qty,
        "exited_qty": status.exited_qty,
        "checked_at": status.checked_at,
        "payload": status.model_dump(mode="json"),
    }


def _row_to_intent(row: OrderIntentRecord) -> OrderIntent:
    """OrderIntentRecord -> доменная модель (расплющенный request собирается обратно)."""
    return OrderIntent(
        intent_id=row.intent_id,
        environment=type_cast(TradingEnvironment | None, row.environment),
        order_link_id=row.order_link_id,
        request=SpotOrderRequest(
            symbol=row.symbol,
            side=OrderSide(row.side),
            order_type=OrderType(row.order_type),
            qty=row.qty,
            price=row.price,
            time_in_force=TimeInForce(row.time_in_force),
            order_filter=OrderFilter(row.order_filter),
            trigger_price=row.trigger_price,
            admission_guard=OrderAdmissionGuard.model_validate(row.admission_guard)
            if row.admission_guard is not None
            else None,
            take_profit=row.take_profit,
            stop_loss=row.stop_loss,
            tp_order_type=TpSlOrderType(row.tp_order_type) if row.tp_order_type else None,
            sl_order_type=TpSlOrderType(row.sl_order_type) if row.sl_order_type else None,
            tp_limit_price=row.tp_limit_price,
            sl_limit_price=row.sl_limit_price,
            slippage_tolerance=row.slippage_tolerance,
        ),
        status=InternalOrderStatus(row.status),
        correlation_id=row.correlation_id,
        created_at=row.created_at,
    )


def _row_to_order(row: ExchangeOrderRecord) -> ExchangeOrder:
    """ExchangeOrderRecord -> доменная модель."""
    return ExchangeOrder(
        order_id=row.order_id,
        environment=type_cast(TradingEnvironment | None, row.environment),
        order_link_id=row.order_link_id,
        symbol=row.symbol,
        side=OrderSide(row.side),
        order_type=OrderType(row.order_type),
        qty=row.qty,
        price=row.price,
        filled_qty=row.filled_qty,
        avg_fill_price=row.avg_fill_price,
        status=InternalOrderStatus(row.status),
        created_at=row.created_at,
        updated_at=row.updated_at,
        **(row.protection_metadata or {}),
    )


def _row_to_fill(row: FillRecord) -> Fill:
    """FillRecord -> доменная модель."""
    return Fill(
        exec_id=row.exec_id,
        environment=type_cast(TradingEnvironment | None, row.environment),
        order_id=row.order_id,
        order_link_id=row.order_link_id,
        symbol=row.symbol,
        side=OrderSide(row.side),
        price=row.price,
        qty=row.qty,
        fee=row.fee,
        fee_asset=row.fee_asset,
        is_maker=row.is_maker,
        exchange_time=row.exchange_time,
        observed_at=row.observed_at,
    )


def _row_to_cycle(row: TradeCycleRecord) -> TradeCycle:
    """TradeCycleRecord -> доменная модель."""
    return TradeCycle(
        trade_cycle_id=row.trade_cycle_id,
        environment=type_cast(TradingEnvironment | None, row.environment),
        symbol=row.symbol,
        side=OrderSide(row.side),
        entry_fill_ids=list(row.entry_fill_ids),
        exit_fill_ids=list(row.exit_fill_ids),
        fees_total=row.fees_total,
        realized_pnl=row.realized_pnl,
        status=TradeCycleStatus(row.status),
        opened_at=row.opened_at,
        closed_at=row.closed_at,
    )


class TradingJournalRepository(TradingJournalRepositoryPort):
    """Хранение торгового журнала с гарантиями идемпотентности и атомарности."""

    SAVE_BATCH_SIZE = 500
    # BKSTRAD1: одна очередь admission для single-account MVP, включая legacy env.
    ENTRY_ADMISSION_LOCK_ID = 0x424B535452414431

    def __init__(self, db_session: AsyncSession) -> None:
        self.db_session = db_session
        # Composition supplies the hash of the current process policy, never a client claim.
        self.expected_autopilot_configuration_hash: str | None = None

    async def _never_claimed_order_state(self, order_link_id: str) -> tuple[str, str] | None:
        """Read the durable CAS fence; absent REST data is not submission evidence."""
        row = (
            await self.db_session.execute(
                select(SubmissionOutboxRecord.state, OrderIntentRecord.status)
                .join(
                    OrderIntentRecord,
                    OrderIntentRecord.intent_id == SubmissionOutboxRecord.intent_id,
                )
                .outerjoin(
                    ExchangeOrderRecord,
                    ExchangeOrderRecord.order_link_id == OrderIntentRecord.order_link_id,
                )
                .where(
                    OrderIntentRecord.order_link_id == order_link_id,
                    OrderIntentRecord.environment.in_(("paper", "demo")),
                    SubmissionOutboxRecord.started_at.is_(None),
                    ExchangeOrderRecord.order_id.is_(None),
                    or_(
                        ExchangeOrderRecord.filled_qty.is_(None),
                        ExchangeOrderRecord.filled_qty == 0,
                    ),
                    ~exists().where(FillRecord.order_link_id == OrderIntentRecord.order_link_id),
                )
            )
        ).one_or_none()
        return (row[0], row[1]) if row is not None else None

    async def order_submission_never_claimed(self, order_link_id: str) -> bool:
        return await self._never_claimed_order_state(order_link_id) == (
            "QUEUED",
            InternalOrderStatus.PENDING_SUBMISSION.value,
        )

    async def native_stop_submission_state(
        self, entry_id: str
    ) -> Literal["queued", "cancelled"] | None:
        """Certify only our exact allocated stop, never a merely absent exchange order."""
        stop_link = order_link_id_for(f"demo-native-stop:v1:{entry_id}")
        # A long-lived session must not turn an old identity-map value into proof.
        for model, column in (
            (OrderIntentRecord, OrderIntentRecord.order_link_id),
            (ExchangeOrderRecord, ExchangeOrderRecord.order_link_id),
        ):
            (
                await self.db_session.scalars(
                    select(model)
                    .where(column.in_((entry_id, stop_link)))
                    .execution_options(populate_existing=True)
                )
            ).all()
        entry = await self.get_order_journal(entry_id)
        stop = await self.get_order_journal(stop_link)
        protection_row = await self.db_session.scalar(
            select(ProtectionRecord)
            .where(ProtectionRecord.entry_id == entry_id)
            .execution_options(populate_existing=True)
        )
        if entry is None or stop is None or protection_row is None:
            return None
        status = await self.get_protection_status(entry_id)
        if status is None:
            return None
        symbol = entry.intent.request.symbol
        base_asset = symbol.removesuffix("USDT")
        guard = entry.intent.request.admission_guard
        request = stop.intent.request
        if (
            entry.intent.environment != "demo"
            or symbol not in SCALP_SYMBOLS
            or (
                symbol not in {"BTCUSDT", "ETHUSDT"}
                and (guard is None or guard.source != "scalp_v1" or guard.signal_id is None)
            )
            or entry.intent.request.side != OrderSide.BUY
            or entry.intent.request.order_filter != OrderFilter.ORDER
            or entry.intent.status
            not in {
                InternalOrderStatus.FILLED,
                InternalOrderStatus.CANCELED,
                InternalOrderStatus.REJECTED,
                InternalOrderStatus.UNPROTECTED,
            }
            or stop.intent.environment != "demo"
            or stop.intent.order_link_id != stop_link
            or request.order_link_id not in (None, stop_link)
            or request.symbol != symbol
            or request.side != OrderSide.SELL
            or request.order_type != OrderType.MARKET
            or request.order_filter != OrderFilter.TP_SL
            or request.trigger_price is None
            or request.trigger_price <= 0
            or request.slippage_tolerance is not None
            or any(
                getattr(request, name) is not None
                for name in (
                    "take_profit",
                    "stop_loss",
                    "tp_order_type",
                    "sl_order_type",
                    "tp_limit_price",
                    "sl_limit_price",
                )
            )
            or stop.fills
            or status.environment != "demo"
            or status.protection_order_ids
            or status.association_verified
            or status.stop_price != request.trigger_price
            or status.evidence_reference != f"standalone-native-stop:v1:{entry_id}:{stop_link}"
        ):
            return None
        allocation = await self.db_session.scalar(
            select(ManualExitAllocationRecord)
            .join(
                TradeCycleRecord,
                TradeCycleRecord.trade_cycle_id == ManualExitAllocationRecord.cycle_id,
            )
            .where(
                ManualExitAllocationRecord.intent_id == stop.intent.intent_id,
                ManualExitAllocationRecord.cycle_id == f"tc-{entry_id}",
                TradeCycleRecord.environment == "demo",
                TradeCycleRecord.symbol == symbol,
                TradeCycleRecord.side == OrderSide.BUY.value,
            )
            .execution_options(populate_existing=True)
        )
        if (
            allocation is None
            or allocation.quantity_step is None
            or allocation.quantity_step <= 0
            or allocation.requested_qty != request.qty
            or entry.order is None
            or entry.order.environment != "demo"
            or entry.order.order_id is None
            or entry.order.order_link_id != entry_id
            or entry.order.side != OrderSide.BUY
            or entry.order.symbol != symbol
            or entry.order.status
            not in {
                InternalOrderStatus.FILLED,
                InternalOrderStatus.CANCELED,
                InternalOrderStatus.REJECTED,
            }
            or sum((fill.qty for fill in entry.fills), Decimal(0)) != entry.order.filled_qty
            or not entry.fills
            or any(
                fill.environment != "demo"
                or fill.side != OrderSide.BUY
                or fill.symbol != symbol
                or fill.order_link_id != entry_id
                or fill.order_id != entry.order.order_id
                or fill.fee_asset not in {base_asset, "USDT"}
                for fill in entry.fills
            )
        ):
            return None
        with localcontext() as context:
            context.prec = 80
            net_entry = sum((fill.qty for fill in entry.fills), Decimal(0)) - sum(
                (fill.fee for fill in entry.fills if fill.fee_asset == base_asset), Decimal(0)
            )
            allocated_qty = (net_entry / allocation.quantity_step).to_integral_value(
                rounding=ROUND_DOWN
            ) * allocation.quantity_step
        if request.qty != allocated_qty or request.qty <= 0:
            return None
        if stop.order is not None and (
            stop.order.environment != "demo"
            or stop.order.order_id is not None
            or stop.order.filled_qty != 0
            or stop.order.symbol != request.symbol
            or stop.order.side != request.side
            or stop.order.order_type != request.order_type
            or stop.order.qty != request.qty
            or stop.order.exchange_status is not None
        ):
            return None
        state = await self._never_claimed_order_state(stop_link)
        if (
            state == ("QUEUED", InternalOrderStatus.PENDING_SUBMISSION.value)
            and allocation.active
            and (stop.order is None or stop.order.status == InternalOrderStatus.PENDING_SUBMISSION)
        ):
            return "queued"
        if (
            state == ("DONE", InternalOrderStatus.CANCELED.value)
            and stop.order is not None
            and stop.order.status == InternalOrderStatus.CANCELED
            and await self.db_session.scalar(
                select(
                    exists().where(
                        TradingAuditRecord.action == "cancel_queued_order",
                        TradingAuditRecord.payload["intent_id"].astext == stop.intent.intent_id,
                    )
                )
            )
        ):
            return "cancelled"
        return None

    async def cancel_queued_native_stop(self, entry_id: str, *, actor: str, now: datetime) -> bool:
        """Use the dispatch CAS fence; losing a claim race never authorizes an exit."""
        try:
            await self.acquire_entry_lock()
            if await self.native_stop_submission_state(entry_id) != "queued":
                return False
            stop_link = order_link_id_for(f"demo-native-stop:v1:{entry_id}")
            stop = await self.get_order_journal(stop_link)
            if stop is None:
                return False
            fenced = await self.db_session.scalar(
                update(SubmissionOutboxRecord)
                .where(
                    SubmissionOutboxRecord.intent_id == stop.intent.intent_id,
                    SubmissionOutboxRecord.state == "QUEUED",
                    SubmissionOutboxRecord.started_at.is_(None),
                )
                .values(state="DONE")
                .returning(SubmissionOutboxRecord.intent_id)
            )
            if fenced is None:
                return False
            request = stop.intent.request
            await self.save_exchange_order(
                ExchangeOrder(
                    environment="demo",
                    order_link_id=stop_link,
                    symbol=request.symbol,
                    side=request.side,
                    order_type=request.order_type,
                    qty=request.qty,
                    status=InternalOrderStatus.CANCELED,
                    created_at=stop.intent.created_at,
                    updated_at=now,
                ),
                commit=False,
            )
            await self.update_intent_status(stop_link, InternalOrderStatus.CANCELED, commit=False)
            await self.record_audit_entry(
                actor=actor,
                action="cancel_queued_order",
                payload={"intent_id": stop.intent.intent_id, "reason": "native_stop_exit_required"},
                created_at=now,
            )
            return True
        except SQLAlchemyError as error:
            await self.db_session.rollback()
            raise RepositoryError("Failed to fence the queued native stop.") from error
        except BaseException:
            await self.db_session.rollback()
            raise

    async def scalp_signal_proven(self, request: SpotOrderRequest) -> bool:
        """Read the exact immutable scalp signal and current run before admitting its entry."""
        guard = request.admission_guard
        if (
            guard is None
            or guard.source != "scalp_v1"
            or guard.signal_id is None
            or self.expected_autopilot_configuration_hash is None
        ):
            return False
        try:
            row = await self.db_session.scalar(
                select(AutopilotIterationRecord)
                .where(
                    AutopilotIterationRecord.iteration_id == guard.signal_id,
                    AutopilotIterationRecord.environment == "demo",
                )
                .execution_options(populate_existing=True)
            )
            control = await self.db_session.scalar(
                select(AutopilotControlRecord)
                .where(AutopilotControlRecord.environment == "demo")
                .execution_options(populate_existing=True)
            )
            paused = await self.db_session.scalar(
                select(TradingControlRecord.entries_paused).where(
                    TradingControlRecord.environment == "demo"
                )
            )
            if (
                row is None
                or control is None
                or paused is not False
                or not control.enabled
                or control.status != "running"
                or not isinstance(control.configuration, dict)
                or control.run_id != row.run_id
                or control.configuration_hash != self.expected_autopilot_configuration_hash
                or control.configuration.get("signal_mode") != "scalp_demo"
                or row.symbol != request.symbol
                or row.action != "buy"
                or row.status not in {"submitting", "monitoring"}
                or row.llm_run_id is not None
                or not isinstance(row.audit_metadata, dict)
                or row.audit_metadata.get("source") != "scalp_v1"
                or row.audit_metadata.get("market_source") != "bybit_public"
                or row.audit_metadata.get("signal_id") != row.iteration_id
                or row.audit_metadata.get("observation_only", False) is not False
                or not isinstance(row.decision, dict)
                or not isinstance(row.proposal, dict)
                or request.order_link_id != order_link_id_for(row.idempotency_key)
            ):
                return False
            config = control.configuration
            if config.get("selection_review_seconds"):
                now = system_utc_now()
                if (
                    control.started_at is None
                    or not selection_window_tradable(config, control.started_at, now)
                    or guard.valid_until > selection_window_deadline(config)
                    or row.audit_metadata.get("selection_window_index")
                    != selection_window_index(
                        control.started_at, now, config.get("max_run_seconds", 3600)
                    )
                ):
                    return False
            configured_symbols = configured_trade_symbols(config)
            if request.symbol not in configured_symbols or await self.db_session.scalar(
                select(
                    exists().where(
                        AutopilotIterationRecord.environment == "demo",
                        AutopilotIterationRecord.symbol == request.symbol,
                        AutopilotIterationRecord.iteration_id != row.iteration_id,
                        AutopilotIterationRecord.status.not_in(("completed", "skipped", "failed")),
                    )
                )
            ):
                return False
            if config.get("selection_mode") == "llm":
                strategy = row.decision.get("strategy")
                allowed_strategies = configured_trade_strategies(config, request.symbol)
                if (
                    control.configuration_hash != autopilot_configuration_hash(config, "scalp_v1")
                    or strategy not in allowed_strategies
                    or row.decision.get("action") != "buy"
                    or row.audit_metadata.get("strategy") != strategy
                    or row.audit_metadata.get("signal_mode") != "scalp_demo"
                ):
                    return False
            if (
                isinstance(row.decision.get("strategy"), str)
                and row.decision["strategy"] in STRATEGY_IDS
            ):
                return await self._journaled_strategy_proven(request, guard, row, config)
            if config.get("all_strategy_demo") is True:
                activated = datetime.fromisoformat(config["hour_selection"]["activated_at"])
                signal_bar = datetime.fromisoformat(row.audit_metadata["signal_bar_open_time"])
                valid_until = datetime.fromisoformat(row.decision["valid_until"])
                if signal_bar + timedelta(minutes=1) < activated or guard.valid_until != min(
                    valid_until, selection_window_deadline(config)
                ):
                    return False
            policy = config["scalp"]
            if guard.flow_window_start is not None and guard.flow_window_start != (
                datetime.fromisoformat(row.decision["as_of"])
                - timedelta(seconds=policy["flow_window_seconds"])
            ):
                return False
            limits = {
                "max_market_age_seconds": policy["max_book_age_seconds"],
                "max_spread_bps": policy["max_spread_bps"],
                "min_net_target_bps": policy["min_net_target_bps"],
                "exit_slippage_bps": policy["exit_slippage_bps"],
                "max_price_deviation_percent": config["max_price_deviation_percent"],
            }
            if any(
                Decimal(str(getattr(guard, name))) != Decimal(str(value))
                for name, value in limits.items()
            ):
                return False
            persisted = SpotOrderRequest.model_validate(row.proposal)
            return (
                persisted.admission_guard is not None
                and persisted.admission_guard.source == "scalp_v1"
                and persisted.admission_guard.signal_id == row.iteration_id
                and persisted.model_dump(exclude={"order_link_id"})
                == request.model_dump(exclude={"order_link_id"})
            )
        except (KeyError, ValueError, TypeError, ArithmeticError):
            return False
        except SQLAlchemyError as error:
            await self.db_session.rollback()
            raise RepositoryError("Failed to verify the persisted scalp signal.") from error

    async def _journaled_strategy_proven(
        self,
        request: SpotOrderRequest,
        guard: OrderAdmissionGuard,
        row: AutopilotIterationRecord,
        config: dict[str, Any],
    ) -> bool:
        """Prove this expiring order came from the selected, committed strategy observation."""
        config_hash = config.get("strategy_config_hash")
        if config.get("all_strategy_demo") is not True or not isinstance(config_hash, str):
            return False
        assert row.decision is not None and row.proposal is not None
        raw = StrategyEvaluation.model_validate(row.audit_metadata["strategy_evaluation"])
        setup = row.audit_metadata["strategy_setup_id"]
        signal_at_text = row.audit_metadata["strategy_signal_at"]
        signal_at = datetime.fromisoformat(signal_at_text)
        activated = datetime.fromisoformat(config["hour_selection"]["activated_at"])
        if (
            raw.status is not StrategyStatus.READY
            or not isinstance(setup, str)
            or raw.setup_id != setup
            or raw.strategy_id != row.decision.get("strategy")
            or (
                config.get("eth_demo_15_enabled") is True
                and raw.strategy_id != "orderbook_imbalance"
            )
            or raw.symbol != row.symbol
            or raw.evaluated_at != datetime.fromisoformat(row.decision["as_of"])
            or raw.expires_at is None
            or guard.valid_until != min(raw.expires_at, selection_window_deadline(config))
            or not activated
            <= signal_at
            <= raw.evaluated_at
            <= system_utc_now()
            < guard.valid_until
            or guard.flow_window_start is None
        ):
            return False
        window = raw.evaluated_at - guard.flow_window_start
        if not timedelta(0) < window <= timedelta(minutes=5) or (
            raw.strategy_id == "orderbook_imbalance" and window != WINDOW
        ):
            return False
        policy = config["scalp"]
        if (
            guard.max_market_age_seconds > float(policy["max_book_age_seconds"])
            or guard.max_spread_bps > Decimal(policy["max_spread_bps"])
            or guard.min_net_target_bps < Decimal(policy["min_net_target_bps"])
            or guard.exit_slippage_bps < Decimal(policy["exit_slippage_bps"])
            or guard.max_price_deviation_percent != Decimal(config["max_price_deviation_percent"])
            or request.qty * guard.entry_price
            > min(Decimal(config["target_notional"]), Decimal(config["max_entry_notional"]))
            or trade_geometry(raw, Decimal(row.audit_metadata["strategy_tick_size"]))
            != (guard.entry_price, guard.stop_loss, guard.take_profit)
        ):
            return False
        durable = await self.db_session.scalar(
            select(StrategyEvaluationRecord).where(
                StrategyEvaluationRecord.symbol == row.symbol,
                StrategyEvaluationRecord.strategy_id == raw.strategy_id,
                StrategyEvaluationRecord.config_hash == config_hash,
                StrategyEvaluationRecord.data_source == "bybit_spot_v1",
                StrategyEvaluationRecord.event_key == f"ready:{setup}",
                StrategyEvaluationRecord.status == "ready",
                StrategyEvaluationRecord.evaluated_at == raw.evaluated_at,
            )
        )
        if durable is None:
            return False
        exchange_stamp = durable.provenance.get("book_exchange_at")
        receive_stamp = durable.provenance.get("book_received_at")
        if not isinstance(exchange_stamp, str) or not isinstance(receive_stamp, str):
            return False
        book_exchange_at = datetime.fromisoformat(exchange_stamp)
        book_received_at = datetime.fromisoformat(receive_stamp)
        exchange_as_of_text = durable.provenance.get("book_exchange_as_of")
        exchange_as_of = raw.evaluated_at
        orderbook_signal_at = book_exchange_at
        if exchange_as_of_text is not None:
            if (
                not isinstance(exchange_as_of_text, str)
                or row.audit_metadata.get("strategy_book_exchange_as_of") != exchange_as_of_text
                or row.audit_metadata.get("strategy_book_exchange_at") != exchange_stamp
                or row.audit_metadata.get("strategy_book_received_at") != receive_stamp
            ):
                return False
            exchange_as_of = datetime.fromisoformat(exchange_as_of_text)
            orderbook_signal_at = book_received_at
        max_age = timedelta(seconds=guard.max_market_age_seconds)
        if (
            not timedelta(0) <= exchange_as_of - book_exchange_at <= max_age
            or not timedelta(0) <= raw.evaluated_at - book_received_at <= max_age
            or (raw.strategy_id == "orderbook_imbalance" and orderbook_signal_at != signal_at)
        ):
            return False
        persisted = SpotOrderRequest.model_validate(row.proposal)
        return (
            durable.evaluation == row.audit_metadata["strategy_evaluation"]
            and durable.provenance.get("strategy_signal_at") == signal_at_text
            and persisted.model_dump(exclude={"order_link_id"})
            == request.model_dump(exclude={"order_link_id"})
        )

    async def acquire_entry_lock(self) -> None:
        """Заблокировать admission входа до фиксации intent либо rollback владельца."""
        try:
            await self.db_session.execute(
                select(
                    func.pg_advisory_xact_lock(
                        cast(self.ENTRY_ADMISSION_LOCK_ID, BigInteger),
                    )
                )
            )
        except SQLAlchemyError as error:
            await self.db_session.rollback()
            logger.error("❌ order_intents: admission lock failed", exc_info=True)
            raise RepositoryError("Failed to lock entry admission.") from error

    async def release_entry_lock(self) -> None:
        """Откатить незавершённую admission-транзакцию; после commit это no-op."""
        try:
            await self.db_session.rollback()
        except SQLAlchemyError as error:
            logger.error("❌ order_intents: admission rollback failed", exc_info=True)
            raise RepositoryError("Failed to release entry admission.") from error

    async def save_intent(self, intent: OrderIntent, *, commit: bool = True) -> None:
        """Записать намерение до сетевого вызова; дубликат orderLinkId отклоняется."""
        try:
            await self.db_session.execute(pg_insert(OrderIntentRecord), [_intent_values(intent)])
        except IntegrityError as error:
            await self.db_session.rollback()
            logger.error(
                "❌ order_intents: duplicate orderLinkId rejected (order_link_id=%s)",
                intent.order_link_id,
            )
            raise DuplicateOrderIntentError(
                f"Order intent with orderLinkId '{intent.order_link_id}' already exists."
            ) from error
        except SQLAlchemyError as error:
            await self.db_session.rollback()
            logger.error(
                "❌ order_intents: save failed (order_link_id=%s)",
                intent.order_link_id,
                exc_info=True,
            )
            raise RepositoryError("Failed to save order intent.") from error
        logger.info(
            "💾 order_intents: saved (intent_id=%s, order_link_id=%s)",
            intent.intent_id,
            intent.order_link_id,
        )
        if commit:
            await self.db_session.commit()
        else:
            await self.db_session.flush()

    async def save_exchange_order(self, order: ExchangeOrder, *, commit: bool = True) -> None:
        """Сохранить снимок без регрессии статуса и накопленного исполненного объёма."""
        values = _order_values(order)
        stmt = pg_insert(ExchangeOrderRecord).values(values)
        current = ExchangeOrderRecord
        observed = stmt.excluded
        # SQLAlchemy JSONB None по умолчанию — JSON null, а не SQL NULL;
        # object || null превращается в массив и ломает typed roundtrip.
        current_metadata = case(
            (
                func.jsonb_typeof(current.protection_metadata) == "object",
                current.protection_metadata,
            ),
            else_=cast({}, JSONB),
        )
        observed_metadata = case(
            (
                func.jsonb_typeof(observed.protection_metadata) == "object",
                observed.protection_metadata,
            ),
            else_=cast({}, JSONB),
        )
        current_exchange_at = cast(
            current_metadata.op("->>")("exchange_updated_at"), DateTime(timezone=True)
        )
        observed_exchange_at = cast(
            observed_metadata.op("->>")("exchange_updated_at"), DateTime(timezone=True)
        )
        # The first actual exchange version supersedes a local ACK clock. Once
        # established, later local projections cannot amend exchange terms.
        newer = or_(
            and_(
                observed_exchange_at.is_not(None),
                or_(
                    current_exchange_at.is_(None),
                    observed_exchange_at >= current_exchange_at,
                ),
            ),
            and_(
                observed_exchange_at.is_(None),
                current_exchange_at.is_(None),
                observed.updated_at >= current.updated_at,
            ),
        )
        more_filled = observed.filled_qty > current.filled_qty
        forward = or_(
            *(
                and_(current.status == source, observed.status.in_(targets))
                for source, targets in _FORWARD_STATUSES.items()
            )
        )
        # Отмена и исполнение могут прийти в обратном порядке. Подтверждённый
        # полный объём исправляет прежний terminal snapshot даже с более ранним
        # exchange timestamp; UNPROTECTED при этом остаётся fail-closed.
        confirmed_full_fill = and_(
            current.status.in_(_CORRECTABLE_TERMINAL_STATUSES),
            observed.status == InternalOrderStatus.FILLED.value,
            observed.filled_qty >= current.qty,
            observed.filled_qty > 0,
            or_(newer, more_filled),
        )
        progress = and_(
            forward,
            or_(newer, more_filled, current.status.in_(_UNCERTAIN_STATUSES)),
        )
        accepted_snapshot = and_(
            newer,
            or_(current.status == observed.status, progress, confirmed_full_fill),
        )
        stmt = stmt.on_conflict_do_update(
            index_elements=["order_link_id"],
            set_={
                "order_id": func.coalesce(current.order_id, observed.order_id),
                "environment": func.coalesce(current.environment, observed.environment),
                "qty": case((accepted_snapshot, observed.qty), else_=current.qty),
                "price": case((accepted_snapshot, observed.price), else_=current.price),
                "protection_metadata": case(
                    (accepted_snapshot, current_metadata.op("||")(observed_metadata)),
                    # Rejected status/terms cannot establish a new version
                    # barrier and hide the next valid exchange observation.
                    else_=observed_metadata.op("-")("exchange_updated_at").op("||")(
                        current_metadata
                    ),
                ),
                "filled_qty": func.greatest(current.filled_qty, observed.filled_qty),
                "avg_fill_price": case(
                    (
                        and_(
                            observed.avg_fill_price.is_not(None),
                            or_(
                                more_filled,
                                and_(
                                    observed.filled_qty == current.filled_qty,
                                    or_(newer, current.avg_fill_price.is_(None)),
                                ),
                            ),
                        ),
                        observed.avg_fill_price,
                    ),
                    else_=current.avg_fill_price,
                ),
                "status": case(
                    (or_(progress, confirmed_full_fill), observed.status),
                    else_=current.status,
                ),
                "updated_at": case(
                    (
                        or_(
                            progress,
                            confirmed_full_fill,
                            more_filled,
                            and_(
                                current.status == observed.status,
                                observed.filled_qty >= current.filled_qty,
                            ),
                        ),
                        func.greatest(current.updated_at, observed.updated_at),
                    ),
                    else_=current.updated_at,
                ),
            },
        )
        try:
            await self.db_session.execute(stmt)
        except SQLAlchemyError as error:
            await self.db_session.rollback()
            logger.error(
                "❌ exchange_orders: save failed (order_link_id=%s)",
                order.order_link_id,
                exc_info=True,
            )
            raise RepositoryError("Failed to save exchange order.") from error
        logger.info(
            "💾 exchange_orders: upserted (order_link_id=%s, order_id=%s)",
            order.order_link_id,
            order.order_id,
        )
        if commit:
            await self.db_session.commit()
        else:
            await self.db_session.flush()

    async def append_fills(self, fills: Sequence[Fill], *, commit: bool = True) -> int:
        """Дописать fills, поглощая дубликаты execId; вернуть число вставленных."""
        inserted = 0
        for batch in batched(fills, self.SAVE_BATCH_SIZE):
            stmt = pg_insert(FillRecord).values([_fill_values(f) for f in batch])
            # Повторные события private WS / повторная сверка не плодят записи.
            stmt = stmt.on_conflict_do_nothing(index_elements=["exec_id"])
            try:
                result = await self.db_session.execute(stmt)
            except SQLAlchemyError as error:
                await self.db_session.rollback()
                logger.error(
                    "❌ fills: batch save failed (rows=%s)",
                    len(batch),
                    exc_info=True,
                )
                raise RepositoryError("Failed to save fills.") from error
            inserted += result.rowcount or 0
        if fills:
            logger.info(
                "💾 fills: appended %s/%s rows (deduped by execId)",
                inserted,
                len(fills),
            )
        if commit:
            await self.db_session.commit()
        else:
            await self.db_session.flush()
        return inserted

    async def record_submission(
        self,
        intent: OrderIntent,
        order: ExchangeOrder | None = None,
        fills: Sequence[Fill] = (),
    ) -> None:
        """Транзакционно сохранить intent (и, если есть, order/fills) одним коммитом."""
        # save_intent/save_exchange_order/append_fills с commit=False только
        # флашат; коммит — в конце. Дубликат намерения откатит всё целиком.
        await self.save_intent(intent, commit=False)
        if order is not None:
            await self.save_exchange_order(order, commit=False)
        if fills:
            await self.append_fills(fills, commit=False)
        await self.db_session.commit()
        logger.info(
            "💾 trading journal: submission recorded (order_link_id=%s, order=%s, fills=%s)",
            intent.order_link_id,
            order is not None,
            len(fills),
        )

    async def get_order_journal(self, order_link_id: str) -> OrderJournal | None:
        """Связку intent → order → fills → trade_cycle по orderLinkId; None если нет."""
        try:
            intent_row = (
                await self.db_session.scalars(
                    select(OrderIntentRecord).where(
                        OrderIntentRecord.order_link_id == order_link_id
                    )
                )
            ).first()
            if intent_row is None:
                return None
            order_row = await self.db_session.get(ExchangeOrderRecord, order_link_id)
            fill_rows = (
                await self.db_session.scalars(
                    select(FillRecord)
                    .where(FillRecord.order_link_id == order_link_id)
                    .order_by(FillRecord.exchange_time)
                )
            ).all()
            cycle_row = None
            fill_ids = [row.exec_id for row in fill_rows]
            if fill_ids:
                fill_keys = cast(fill_ids, ARRAY(Text))
                # Поздний fill может быть сохранён раньше обновления cycle:
                # достаточно пересечения, иначе существующая сделка потеряется.
                cycle_row = (
                    await self.db_session.scalars(
                        select(TradeCycleRecord).where(
                            or_(
                                TradeCycleRecord.entry_fill_ids.has_any(fill_keys),
                                TradeCycleRecord.exit_fill_ids.has_any(fill_keys),
                            )
                        )
                    )
                ).first()
        except SQLAlchemyError as error:
            logger.error(
                "❌ trading journal: read failed (order_link_id=%s)",
                order_link_id,
                exc_info=True,
            )
            raise RepositoryError("Failed to read order journal.") from error
        journal = OrderJournal(
            intent=_row_to_intent(intent_row),
            order=_row_to_order(order_row) if order_row is not None else None,
            fills=[_row_to_fill(row) for row in fill_rows],
            trade_cycle=_row_to_cycle(cycle_row) if cycle_row is not None else None,
        )
        logger.info(
            "📋 trading journal: fetched (order_link_id=%s, fills=%s, cycle=%s)",
            order_link_id,
            len(journal.fills),
            journal.trade_cycle is not None,
        )
        return journal

    async def save_trade_cycle(self, cycle: TradeCycle, *, commit: bool = True) -> None:
        """Сохранить сделку, не теряя fills и не переоткрывая закрытую сделку."""
        values = _cycle_values(cycle)
        stmt = pg_insert(TradeCycleRecord).values(values)
        stmt = stmt.on_conflict_do_update(
            index_elements=["trade_cycle_id"],
            set_={
                "environment": func.coalesce(
                    TradeCycleRecord.environment, stmt.excluded.environment
                ),
                "entry_fill_ids": stmt.excluded.entry_fill_ids,
                "exit_fill_ids": stmt.excluded.exit_fill_ids,
                "fees_total": stmt.excluded.fees_total,
                "realized_pnl": stmt.excluded.realized_pnl,
                "status": stmt.excluded.status,
                "closed_at": stmt.excluded.closed_at,
            },
            where=and_(
                or_(
                    TradeCycleRecord.status != TradeCycleStatus.CLOSED.value,
                    stmt.excluded.status == TradeCycleStatus.CLOSED.value,
                ),
                stmt.excluded.entry_fill_ids.contains(TradeCycleRecord.entry_fill_ids),
                stmt.excluded.exit_fill_ids.contains(TradeCycleRecord.exit_fill_ids),
            ),
        )
        try:
            await self.db_session.execute(stmt)
        except SQLAlchemyError as error:
            await self.db_session.rollback()
            logger.error(
                "❌ trade_cycles: save failed (trade_cycle_id=%s)",
                cycle.trade_cycle_id,
                exc_info=True,
            )
            raise RepositoryError("Failed to save trade cycle.") from error
        logger.info(
            "💾 trade_cycles: upserted (trade_cycle_id=%s, status=%s)",
            cycle.trade_cycle_id,
            cycle.status.value,
        )
        if commit:
            await self.db_session.commit()
        else:
            await self.db_session.flush()

    async def get_trade_cycle(self, trade_cycle_id: str) -> TradeCycle | None:
        """Торговую сделку по id; None если нет."""
        try:
            row = await self.db_session.get(TradeCycleRecord, trade_cycle_id)
        except SQLAlchemyError as error:
            logger.error(
                "❌ trade_cycles: read failed (trade_cycle_id=%s)",
                trade_cycle_id,
                exc_info=True,
            )
            raise RepositoryError("Failed to read trade cycle.") from error
        return _row_to_cycle(row) if row is not None else None

    async def save_protection_status(
        self, status: ProtectionStatus, *, commit: bool = True
    ) -> None:
        """Сохранить проверку защиты, не заменяя более новую устаревшим результатом."""
        stmt = pg_insert(ProtectionRecord).values(_protection_values(status))
        current = ProtectionRecord
        observed = stmt.excluded
        environment = func.coalesce(current.environment, observed.environment)
        stmt = stmt.on_conflict_do_update(
            index_elements=["entry_id"],
            set_={
                "environment": environment,
                "state": observed.state,
                "association_verified": observed.association_verified,
                "entry_qty": observed.entry_qty,
                "exited_qty": observed.exited_qty,
                "checked_at": observed.checked_at,
                "payload": observed.payload.op("||")(
                    func.jsonb_build_object("environment", environment)
                ),
            },
            where=or_(
                current.checked_at.is_(None),
                and_(observed.checked_at.is_not(None), observed.checked_at >= current.checked_at),
            ),
        )
        try:
            await self.db_session.execute(stmt)
            if commit:
                await self.db_session.commit()
            else:
                await self.db_session.flush()
        except SQLAlchemyError as error:
            await self.db_session.rollback()
            logger.error(
                "❌ protection_status: save failed (entry_id=%s)",
                status.entry_id,
                exc_info=True,
            )
            raise RepositoryError("Failed to save protection status.") from error
        logger.info("💾 protection_status: projection applied (entry_id=%s)", status.entry_id)

    async def get_protection_status(self, entry_id: str) -> ProtectionStatus | None:
        """Получить полный проверенный DTO последнего сохранённого состояния защиты."""
        try:
            row = await self.db_session.get(ProtectionRecord, entry_id, populate_existing=True)
            return ProtectionStatus.model_validate(row.payload) if row is not None else None
        except (SQLAlchemyError, ValidationError) as error:
            await self.db_session.rollback()
            logger.error(
                "❌ protection_status: read failed (entry_id=%s)",
                entry_id,
                exc_info=True,
            )
            raise RepositoryError("Failed to read protection status.") from error

    async def has_unprotected_entries(
        self,
        environment: TradingEnvironment | None = None,
        *,
        exclude_entry_ids: Sequence[str] = (),
    ) -> bool:
        """Проверить fail-closed gate тем же SQL-фактом, что экспортирует метрика."""
        return (
            await self.count_unprotected_entries(environment, exclude_entry_ids=exclude_entry_ids)
            > 0
        )

    async def count_unprotected_entries(
        self,
        environment: TradingEnvironment | None = None,
        *,
        exclude_entry_ids: Sequence[str] = (),
    ) -> int:
        """Fail-closed: нет подтверждённой защиты остатка либо проверки filled BUY.

        Legacy NULL относится к любой запрошенной среде. Закрытие входа без
        ProtectionStatus доказывает только CLOSED cycle со всеми известными
        entry fills, покрывающими накопленный объём; чужие SELL не учитываются.
        Сохранённая проверка не заменяет актуальные fills и их base-комиссии.
        """
        unprotected = select(ProtectionRecord.entry_id).where(
            ProtectionRecord.entry_qty > ProtectionRecord.exited_qty,
            or_(
                ProtectionRecord.state != ProtectionState.PROTECTED.value,
                ProtectionRecord.association_verified.is_(False),
            ),
        )
        fill_predicate = and_(
            FillRecord.order_link_id == OrderIntentRecord.order_link_id,
            FillRecord.side == OrderSide.BUY.value,
        )
        filled_from_executions = (
            select(func.coalesce(func.sum(FillRecord.qty), 0))
            .where(fill_predicate)
            .correlate(OrderIntentRecord)
            .scalar_subquery()
        )
        first_exec_id = (
            select(FillRecord.exec_id)
            .where(fill_predicate)
            .order_by(FillRecord.exec_id)
            .limit(1)
            .correlate(OrderIntentRecord)
            .scalar_subquery()
        )
        filled_qty = func.greatest(
            func.coalesce(ExchangeOrderRecord.filled_qty, 0),
            filled_from_executions,
        )
        # MVP торгует USDT-парами. Пока часть fills/комиссий неизвестна,
        # старый flat/PROTECTED snapshot не доказывает защищённость остатка.
        base_asset = func.left(OrderIntentRecord.symbol, func.length(OrderIntentRecord.symbol) - 4)
        base_fees = (
            select(
                func.coalesce(
                    func.sum(
                        case(
                            (FillRecord.fee_asset == base_asset, FillRecord.fee),
                            else_=0,
                        )
                    ),
                    0,
                )
            )
            .where(fill_predicate)
            .correlate(OrderIntentRecord)
            .scalar_subquery()
        )
        unknown_fee = (
            select(FillRecord.exec_id)
            .where(
                fill_predicate,
                or_(
                    FillRecord.fee_asset == "",
                    FillRecord.fee_asset.is_(None),
                    FillRecord.fee.is_(None),
                    FillRecord.qty <= 0,
                    FillRecord.symbol != OrderIntentRecord.symbol,
                ),
            )
            .correlate(OrderIntentRecord)
            .exists()
        )
        net_entry_qty = filled_qty - base_fees
        uncovered_execution = (
            select(FillRecord.exec_id)
            .where(fill_predicate, ~TradeCycleRecord.entry_fill_ids.has_key(FillRecord.exec_id))
            .correlate(OrderIntentRecord, TradeCycleRecord)
            .exists()
        )
        proven_closed = (
            select(TradeCycleRecord.trade_cycle_id)
            .where(
                TradeCycleRecord.status == TradeCycleStatus.CLOSED.value,
                TradeCycleRecord.entry_fill_ids.contains(func.jsonb_build_array(first_exec_id)),
                ~uncovered_execution,
                filled_from_executions >= filled_qty,
                filled_from_executions > 0,
            )
            .correlate(OrderIntentRecord, ExchangeOrderRecord)
            .exists()
        )
        remaining_qty = net_entry_qty - ProtectionRecord.exited_qty
        protected_qty = cast(ProtectionRecord.payload["protected_qty"].astext, Numeric(38, 18))
        confirmed_step_text = ProtectionRecord.payload["confirmed_quantity_step"].astext
        confirmed_step = case(
            (
                confirmed_step_text.op("~")(r"^[0-9]{1,20}(\.[0-9]{1,18})?$"),
                cast(confirmed_step_text, Numeric(38, 18)),
            ),
            else_=Decimal(0),
        )
        unsellable_dust = and_(
            ProtectionRecord.environment == "demo",
            OrderIntentRecord.environment == "demo",
            ProtectionRecord.payload["evidence_reference"].astext.startswith(
                "standalone-native-stop:v1:"
            ),
            protected_qty > 0,
            remaining_qty > protected_qty,
            remaining_qty - protected_qty < confirmed_step,
        )
        known_protection = and_(
            ProtectionRecord.entry_id.is_not(None),
            OrderIntentRecord.symbol.endswith("USDT"),
            OrderIntentRecord.symbol != "USDT",
            filled_from_executions >= filled_qty,
            ~unknown_fee,
            net_entry_qty >= 0,
            ProtectionRecord.checked_at.is_not(None),
            ProtectionRecord.entry_qty == net_entry_qty,
            ProtectionRecord.exited_qty >= 0,
            ProtectionRecord.exited_qty <= net_entry_qty,
            or_(
                ProtectionRecord.exited_qty == net_entry_qty,
                and_(
                    ProtectionRecord.state == ProtectionState.PROTECTED.value,
                    ProtectionRecord.association_verified.is_(True),
                    or_(
                        func.coalesce(protected_qty, 0) == remaining_qty,
                        func.coalesce(unsellable_dust, False),
                    ),
                ),
            ),
        )
        missing = (
            select(OrderIntentRecord.order_link_id)
            .outerjoin(
                ExchangeOrderRecord,
                ExchangeOrderRecord.order_link_id == OrderIntentRecord.order_link_id,
            )
            .outerjoin(
                ProtectionRecord, ProtectionRecord.entry_id == OrderIntentRecord.order_link_id
            )
            .where(
                OrderIntentRecord.side == OrderSide.BUY.value,
                or_(
                    filled_qty > 0,
                    func.coalesce(ProtectionRecord.entry_qty, 0) != 0,
                    func.coalesce(ProtectionRecord.exited_qty, 0) != 0,
                ),
                ~known_protection,
                or_(ProtectionRecord.entry_id.is_not(None), ~proven_closed),
            )
        )
        if environment is not None:
            unprotected = unprotected.where(
                or_(
                    ProtectionRecord.environment == environment,
                    ProtectionRecord.environment.is_(None),
                )
            )
            missing = missing.where(
                or_(
                    OrderIntentRecord.environment == environment,
                    OrderIntentRecord.environment.is_(None),
                )
            )
        if exclude_entry_ids:
            unprotected = unprotected.where(ProtectionRecord.entry_id.not_in(exclude_entry_ids))
            missing = missing.where(OrderIntentRecord.order_link_id.not_in(exclude_entry_ids))
        try:
            entries = unprotected.union(missing).subquery()
            return int(await self.db_session.scalar(select(func.count()).select_from(entries)) or 0)
        except SQLAlchemyError as error:
            await self.db_session.rollback()
            logger.error("❌ protection_status: unprotected gate failed", exc_info=True)
            raise RepositoryError("Failed to check unprotected entries.") from error

    async def record_risk_event(
        self,
        *,
        reason: str,
        context: Mapping[str, Any],
        symbol: str | None = None,
        created_at: datetime,
    ) -> None:
        """Записать отказ риск-менеджера: причина и контекст проверки (JSON)."""
        try:
            await self.db_session.execute(
                pg_insert(RiskEventRecord),
                [
                    {
                        "symbol": symbol,
                        "reason": reason,
                        "context": dict(context),
                        "created_at": created_at,
                    }
                ],
            )
            await self.db_session.commit()
        except SQLAlchemyError as error:
            await self.db_session.rollback()
            logger.error("❌ risk_events: save failed", exc_info=True)
            raise RepositoryError("Failed to record risk event.") from error
        logger.info("💾 risk_events: recorded (symbol=%s, reason=%s)", symbol, reason)

    async def record_audit_entry(
        self,
        *,
        actor: str,
        action: str,
        payload: Mapping[str, Any],
        created_at: datetime,
        commit: bool = True,
    ) -> None:
        """Записать аудит торговой команды: кто, что и когда (payload JSON, без секретов)."""
        try:
            await self.db_session.execute(
                pg_insert(TradingAuditRecord),
                [
                    {
                        "actor": actor,
                        "action": action,
                        "payload": dict(payload),
                        "created_at": created_at,
                    }
                ],
            )
            if commit:
                await self.db_session.commit()
            else:
                await self.db_session.flush()
        except SQLAlchemyError as error:
            await self.db_session.rollback()
            logger.error("❌ trading_audit: save failed", exc_info=True)
            raise RepositoryError("Failed to record audit entry.") from error
        logger.info("💾 trading_audit: recorded (actor=%s, action=%s)", actor, action)

    async def intents_with_status(self, status: InternalOrderStatus) -> list[OrderIntent]:
        """Все намерения в заданном статусе (reconciler: UNKNOWN/PENDING_SUBMISSION)."""
        try:
            rows = (
                await self.db_session.scalars(
                    select(OrderIntentRecord).where(OrderIntentRecord.status == status.value)
                )
            ).all()
        except SQLAlchemyError as error:
            logger.error(
                "❌ order_intents: list by status failed (status=%s)",
                status.value,
                exc_info=True,
            )
            raise RepositoryError("Failed to list order intents by status.") from error
        return [_row_to_intent(row) for row in rows]

    async def update_intent_status(
        self, order_link_id: str, status: InternalOrderStatus, *, commit: bool = True
    ) -> None:
        """Обновить статус без отката жизненного цикла; NotFoundError если нет intent."""
        forward_sources = [
            source for source, targets in _FORWARD_STATUSES.items() if status.value in targets
        ]
        can_progress: ColumnElement[bool] = OrderIntentRecord.status.in_(forward_sources)
        if status == InternalOrderStatus.FILLED:
            confirmed_full_fill = (
                select(ExchangeOrderRecord.order_link_id)
                .where(
                    ExchangeOrderRecord.order_link_id == OrderIntentRecord.order_link_id,
                    ExchangeOrderRecord.status == InternalOrderStatus.FILLED.value,
                    ExchangeOrderRecord.filled_qty >= ExchangeOrderRecord.qty,
                    ExchangeOrderRecord.filled_qty > 0,
                )
                .exists()
            )
            can_progress = and_(
                or_(
                    can_progress,
                    OrderIntentRecord.status.in_(_CORRECTABLE_TERMINAL_STATUSES),
                ),
                confirmed_full_fill,
            )
        try:
            result = await self.db_session.execute(
                update(OrderIntentRecord)
                .where(OrderIntentRecord.order_link_id == order_link_id)
                .values(
                    status=case(
                        (
                            can_progress,
                            status.value,
                        ),
                        else_=OrderIntentRecord.status,
                    )
                )
            )
        except SQLAlchemyError as error:
            await self.db_session.rollback()
            logger.error(
                "❌ order_intents: status update failed (order_link_id=%s)",
                order_link_id,
                exc_info=True,
            )
            raise RepositoryError("Failed to update order intent status.") from error
        if result.rowcount == 0:
            await self.db_session.rollback()
            raise NotFoundError(f"Order intent '{order_link_id}' not found.")
        logger.info(
            "💾 order_intents: status projection applied (order_link_id=%s, requested_status=%s)",
            order_link_id,
            status.value,
        )
        if commit:
            await self.db_session.commit()
        else:
            await self.db_session.flush()

    async def has_unknown_submission_intents(self) -> bool:
        """True если в журнале есть намерения в статусе UNKNOWN_SUBMISSION (§8.3)."""
        try:
            result = await self.db_session.scalars(
                select(OrderIntentRecord.intent_id)
                .where(OrderIntentRecord.status == InternalOrderStatus.UNKNOWN_SUBMISSION.value)
                .limit(1)
            )
            return result.first() is not None
        except SQLAlchemyError as error:
            logger.error("❌ order_intents: unknown-submission check failed", exc_info=True)
            raise RepositoryError("Failed to check unknown submissions.") from error

    async def symbol_entry_slots(
        self,
        symbol: str,
        *,
        environment: TradingEnvironment,
        exclude_cycle_ids: Sequence[str] = (),
        exclude_order_link_id: str | None = None,
    ) -> int:
        return await self.count_open_trade_cycles(
            exclude_cycle_ids=exclude_cycle_ids,
            symbol=symbol,
            environment=environment,
            exclude_order_link_id=exclude_order_link_id,
        )

    async def count_open_trade_cycles(
        self,
        *,
        exclude_cycle_ids: Sequence[str] = (),
        symbol: str | None = None,
        environment: TradingEnvironment | None = None,
        exclude_order_link_id: str | None = None,
    ) -> int:
        """Число OPEN cycles и активных BUY без связанного OPEN cycle одним snapshot."""
        open_cycles = (
            select(func.count())
            .select_from(TradeCycleRecord)
            .where(
                TradeCycleRecord.status == TradeCycleStatus.OPEN.value,
                TradeCycleRecord.trade_cycle_id.not_in(exclude_cycle_ids),
            )
        )
        linked_open_cycle = (
            select(FillRecord.exec_id)
            .join(TradeCycleRecord, TradeCycleRecord.entry_fill_ids.has_key(FillRecord.exec_id))
            .where(
                FillRecord.order_link_id == OrderIntentRecord.order_link_id,
                TradeCycleRecord.status == TradeCycleStatus.OPEN.value,
            )
            .correlate(OrderIntentRecord)
            .exists()
        )
        pending_entries = (
            select(func.count())
            .select_from(OrderIntentRecord)
            .where(
                OrderIntentRecord.side == OrderSide.BUY.value,
                OrderIntentRecord.status.in_(
                    [
                        InternalOrderStatus.PENDING_SUBMISSION.value,
                        InternalOrderStatus.UNKNOWN_SUBMISSION.value,
                        InternalOrderStatus.ACKNOWLEDGED.value,
                        InternalOrderStatus.PARTIALLY_FILLED.value,
                    ]
                ),
                ~linked_open_cycle,
            )
        )
        if symbol is not None:
            open_cycles = open_cycles.where(TradeCycleRecord.symbol == symbol)
            pending_entries = pending_entries.where(OrderIntentRecord.symbol == symbol)
        if environment is not None:
            open_cycles = open_cycles.where(TradeCycleRecord.environment == environment)
            pending_entries = pending_entries.where(OrderIntentRecord.environment == environment)
        if exclude_order_link_id is not None:
            pending_entries = pending_entries.where(
                OrderIntentRecord.order_link_id != exclude_order_link_id
            )
        try:
            result = await self.db_session.scalar(
                select(open_cycles.scalar_subquery() + pending_entries.scalar_subquery())
            )
        except SQLAlchemyError as error:
            logger.error("❌ trading journal: entry slot count failed", exc_info=True)
            raise RepositoryError("Failed to count open trade cycles.") from error
        return int(result or 0)

    async def realized_pnl_since(
        self, since: datetime, *, environment: TradingEnvironment | None = None
    ) -> Decimal:
        """Current-mode PnL; unknown legacy losses count without importing profits."""
        scope = TradeCycleRecord.environment == environment
        if environment is not None:
            scope = or_(
                scope,
                and_(TradeCycleRecord.environment.is_(None), TradeCycleRecord.realized_pnl < 0),
            )
        try:
            result = await self.db_session.scalar(
                select(func.coalesce(func.sum(TradeCycleRecord.realized_pnl), 0)).where(
                    TradeCycleRecord.status == TradeCycleStatus.CLOSED.value,
                    TradeCycleRecord.closed_at >= since,
                    scope,
                )
            )
        except SQLAlchemyError as error:
            logger.error("❌ trade_cycles: realized PnL aggregation failed", exc_info=True)
            raise RepositoryError("Failed to aggregate realized PnL.") from error
        return Decimal(result or 0)
