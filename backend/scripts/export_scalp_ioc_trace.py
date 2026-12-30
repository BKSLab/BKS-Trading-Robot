"""Export safe diagnostic facts for one DEMO scalp IOC intent, using PostgreSQL read-only."""

import argparse
import asyncio
import json
from datetime import datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

from sqlalchemy import func, or_, select, text
from sqlalchemy.ext.asyncio import AsyncSession
from src.db.models.autopilot import AutopilotIterationRecord
from src.db.models.runtime import SubmissionOutboxRecord
from src.db.models.trading import (
    ExchangeOrderRecord,
    FillRecord,
    OrderIntentRecord,
    PrivateStreamEventRecord,
    TradingAuditRecord,
)
from src.services.trading.ioc_trace import IOC_SUBMISSION_AUDIT

_EVENT_LIMIT = 100
_PREFLIGHT_ACTIONS = ("submission.preflight_rejected", "submission.preflight_deferred")
_TERMINAL_EXCHANGE = ("Filled", "Cancelled", "PartiallyFilledCanceled", "Rejected", "Deactivated")


def _wire(value: datetime | Decimal | None) -> str | None:
    if isinstance(value, datetime):
        return value.isoformat()
    return str(value) if value is not None else None


def _latency_ms(start: Any, end: Any) -> float | None:
    if not isinstance(start, str) or not isinstance(end, str):
        return None
    try:
        first, last = datetime.fromisoformat(start), datetime.fromisoformat(end)
    except ValueError:
        return None
    if first.utcoffset() is None or last.utcoffset() is None or last < first:
        return None
    return (last - first).total_seconds() * 1000


async def export_trace(session: AsyncSession, intent_id: str) -> dict[str, Any]:
    """Return a consistent database snapshot, including explicit nulls for missing stages."""
    await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"))
    intent = await session.scalar(
        select(OrderIntentRecord).where(
            OrderIntentRecord.intent_id == intent_id,
            OrderIntentRecord.environment == "demo",
            OrderIntentRecord.time_in_force == "IOC",
            OrderIntentRecord.side == "Buy",
            OrderIntentRecord.admission_guard["source"].astext == "scalp_v1",
        )
    )
    if intent is None:
        raise ValueError("No matching DEMO scalp IOC intent")
    signal_id = (intent.admission_guard or {}).get("signal_id")
    iteration = await session.scalar(
        select(AutopilotIterationRecord).where(
            AutopilotIterationRecord.iteration_id == signal_id,
            AutopilotIterationRecord.environment == "demo",
            AutopilotIterationRecord.symbol == intent.symbol,
        )
    )
    outbox = await session.get(SubmissionOutboxRecord, intent_id)
    order = await session.get(ExchangeOrderRecord, intent.order_link_id)
    exchange_id = order.order_id if order is not None else None

    audit = TradingAuditRecord
    dispatch = await session.scalar(
        select(audit.payload)
        .where(
            audit.action == IOC_SUBMISSION_AUDIT,
            audit.payload["intent_id"].astext == intent_id,
            audit.payload["environment"].astext == "demo",
        )
        .order_by(audit.id.desc())
        .limit(1)
    )
    preflight_rows = (
        await session.execute(
            select(audit.action, audit.created_at, audit.payload["reason"].astext)
            .where(
                audit.action.in_(_PREFLIGHT_ACTIONS),
                audit.payload["intent_id"].astext == intent_id,
                audit.payload["environment"].astext == "demo",
            )
            .order_by(audit.id.desc())
            .limit(_EVENT_LIMIT + 1)
        )
    ).all()
    preflight = [
        {"action": action, "observed_at": _wire(observed_at), "reason": reason}
        for action, observed_at, reason in reversed(preflight_rows[:_EVENT_LIMIT])
    ]

    fill = FillRecord
    match_fill = fill.order_link_id == intent.order_link_id
    if exchange_id is not None:
        match_fill = or_(match_fill, fill.order_id == exchange_id)
    fill_scope = (
        match_fill,
        fill.environment == "demo",
        fill.symbol == intent.symbol,
        fill.side == "Buy",
    )
    buy_filled = await session.scalar(select(func.sum(fill.qty)).where(*fill_scope))
    fill_rows = (
        await session.execute(
            select(fill.exec_id, fill.exchange_time, fill.observed_at, fill.qty)
            .where(*fill_scope)
            .order_by(fill.observed_at, fill.exec_id)
            .limit(_EVENT_LIMIT + 1)
        )
    ).all()
    fills = [
        {
            "exec_id": exec_id,
            "exchange_at": _wire(exchange_at),
            "observed_at": _wire(observed_at),
            "qty": _wire(qty),
        }
        for exec_id, exchange_at, observed_at, qty in fill_rows[:_EVENT_LIMIT]
    ]

    terminal = None
    if exchange_id is not None:
        event = PrivateStreamEventRecord
        terminal_row = (
            await session.execute(
                select(
                    event.payload["orderStatus"].astext,
                    event.payload["updatedTime"].astext,
                    event.received_at,
                )
                .where(
                    event.topic == "order",
                    event.payload["orderId"].astext == exchange_id,
                    event.payload["symbol"].astext == intent.symbol,
                    event.payload["orderStatus"].astext.in_(_TERMINAL_EXCHANGE),
                )
                .order_by(event.received_at.desc(), event.event_key.desc())
                .limit(1)
            )
        ).one_or_none()
        if terminal_row is not None:
            status, exchange_ms, received_at = terminal_row
            terminal = {
                "status": status,
                "exchange_epoch_ms": exchange_ms,
                "received_at": _wire(received_at),
            }

    signal = (iteration.decision or {}) if iteration is not None else {}
    features = signal.get("features") or {}
    metadata = (iteration.audit_metadata or {}) if iteration is not None else {}
    committed = metadata.get("strategy_journal_committed_at")
    risk_reason = None
    if dispatch and dispatch.get("outcome") == "guard_rejected":
        risk_reason = dispatch.get("code")
    elif preflight and (outbox is None or outbox.started_at is None):
        risk_reason = preflight[-1]["reason"]
    return {
        "version": 1,
        "run_id": iteration.run_id if iteration is not None else None,
        "iteration_id": iteration.iteration_id if iteration is not None else None,
        "signal_id": signal_id,
        "intent_id": intent_id,
        "order_link_id": intent.order_link_id,
        "exchange_id": exchange_id,
        "symbol": intent.symbol,
        "time_in_force": intent.time_in_force,
        "status": order.status if order is not None else intent.status,
        "buy_filled": str(buy_filled if buy_filled is not None else Decimal(0)),
        "exchange_filled": _wire(order.filled_qty) if order is not None else None,
        "risk_reason": risk_reason,
        "chronology": {
            "signal": {
                "as_of": signal.get("as_of"),
                "book_exchange_at": features.get("book_source_at"),
                "bid": features.get("best_bid"),
                "ask": features.get("best_ask"),
                "valid_until": signal.get("valid_until"),
                "ready_committed_at": committed,
                "published_at": metadata.get("strategy_published_at"),
            }
            if signal
            else None,
            "prepared_at": _wire(intent.created_at),
            "claim_at": _wire(outbox.started_at) if outbox is not None else None,
            "preflight": preflight,
            "preflight_truncated": len(preflight_rows) > _EVENT_LIMIT,
            "dispatch": dispatch,
            "commit_to_guard_ms": _latency_ms(committed, (dispatch or {}).get("guard_at")),
            "commit_to_post_ms": _latency_ms(committed, (dispatch or {}).get("post_started_at")),
            "terminal_ws": terminal,
            "last_order_projection_at": _wire(order.updated_at) if order is not None else None,
            "fills": fills,
            "fills_truncated": len(fill_rows) > _EVENT_LIMIT,
        },
    }


async def _run(intent_id: str) -> None:
    from src.db.session import async_session_factory, engine

    try:
        async with async_session_factory() as session:
            result = await export_trace(session, intent_id)
        print(json.dumps(result, indent=2, allow_nan=False))
    finally:
        await engine.dispose()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--intent-id", required=True, type=UUID)
    args = parser.parse_args()
    try:
        asyncio.run(_run(str(args.intent_id)))
    except ValueError as error:
        parser.exit(1, f"{error}\n")


if __name__ == "__main__":
    main()
