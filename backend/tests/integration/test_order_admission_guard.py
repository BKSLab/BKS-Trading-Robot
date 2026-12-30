"""Original proposal boundaries survive PG recovery and reject stale queued entries before POST."""

# ruff: noqa: F811 -- imported pytest fixtures are intentionally reused by name.

from datetime import timedelta
from decimal import Decimal

import pytest
from sqlalchemy import func, select
from src.db.models import OrderIntentRecord, SubmissionOutboxRecord
from src.db.models.trading import TradingAuditRecord
from src.domain.events import EventChannel, EventSource, PlatformEvent
from src.domain.llm import LlmDecision, LlmInput, LlmRun
from src.domain.llm_validation import validate_llm_decision
from src.domain.market.models import BookLevel, OrderBookUpdate
from src.domain.trading.enums import InternalOrderStatus
from src.domain.trading.models import OrderAdmissionGuard
from tests.integration.test_autopilot_execution import _iteration
from tests.integration.test_autopilot_execution import execution as execution
from tests.integration.test_demo_manual_exit import demo_exit as demo_exit
from tests.integration.test_demo_runtime_recovery import _NOW
from tests.integration.test_demo_runtime_recovery import demo as demo


def _market(env, *, bid="99.9", ask="100.1", now=_NOW, spot_ticker=False):
    cache = env.runtime._cache
    ticker = cache.ticker("ETHUSDT").model_copy(
        update={
            "bid1_price": None if spot_ticker else Decimal(bid),
            "ask1_price": None if spot_ticker else Decimal(ask),
            "last_price": Decimal("100") if spot_ticker else (Decimal(bid) + Decimal(ask)) / 2,
            "observed_at": now,
        }
    )
    cache.apply_event(
        PlatformEvent(
            type=EventChannel.MARKET_TICKER,
            event_id=f"guard-ticker-{now}-{bid}-{ask}",
            timestamp_utc=now,
            source=EventSource.BYBIT,
            payload=ticker,
        )
    )
    _book(env, bid=bid, ask=ask, now=now, exchange_time=now)


def _book(env, *, bid="99.9", ask="100.1", now=_NOW, exchange_time=_NOW):
    cache = env.runtime._cache
    update_id = (cache.book_snapshot("ETHUSDT").update_id or 0) + 1
    cache.apply_event(
        PlatformEvent(
            type=EventChannel.MARKET_ORDERBOOK,
            event_id=f"guard-book-{update_id}",
            timestamp_utc=now,
            source=EventSource.BYBIT,
            payload=OrderBookUpdate(
                symbol="ETHUSDT",
                is_snapshot=True,
                bids=[BookLevel(price=bid, qty="10")],
                asks=[BookLevel(price=ask, qty="10")],
                update_id=update_id,
                received_at=now,
                exchange_time=exchange_time,
            ),
        )
    )


def _guarded_iteration():
    iteration = _iteration()
    guard = OrderAdmissionGuard(
        llm_run_id=iteration.llm_run_id,
        valid_until=_NOW + timedelta(seconds=1),
        entry_price="100",
        stop_loss="99.8",
        take_profit="100.2",
        max_price_deviation_percent=".5",
    )
    proposal = dict(iteration.proposal) | {"admission_guard": guard.model_dump(mode="json")}
    decision = {
        "valid_until": guard.valid_until.isoformat(),
        "proposed_trade": {"stop_loss": "99.8", "take_profit": "100.2"},
    }
    return iteration.model_copy(update={"proposal": proposal, "decision": decision})


async def _cold_owner(env):
    await env.runtime.stop()
    env.runtime = env.make_runtime()
    await env.runtime.initialize()
    env.adapter = env.build_adapter(env.runtime)


@pytest.mark.parametrize(
    "mutation,reason",
    [
        ("deadline", "PROPOSAL_EXPIRED"),
        ("price", "PROPOSAL_PRICE_MOVED"),
        ("stop", "PROPOSAL_EXIT_CROSSED"),
        ("take-profit", "PROPOSAL_EXIT_CROSSED"),
    ],
)
async def test_changed_original_admission_boundary_is_durably_rejected_before_claim(
    execution, mutation, reason
):
    env, iteration = execution, _guarded_iteration()
    _market(env)
    intent = await env.adapter.submit_entry(iteration, allow_new=True)
    original_guard = intent.request.admission_guard
    async with env.sessions() as session:
        row = await session.get(OrderIntentRecord, intent.intent_id)
        assert row.admission_guard == original_guard.model_dump(mode="json")
    await _cold_owner(env)
    replay = await env.adapter.submit_entry(iteration, allow_new=False)
    assert replay.intent_id == intent.intent_id and replay.request.admission_guard == original_guard
    if mutation == "deadline":
        now = original_guard.valid_until
        env.runtime._utc_now = lambda: now
        _market(env, now=now)
    elif mutation == "price":
        _market(env, bid="100.9", ask="101.1")
    elif mutation == "stop":
        _market(env, bid="99.8", ask="100")
    else:
        _market(env, bid="100.2", ask="100.4")
    assert await env.runtime.process_queue_once() == 0
    entry = await env.queries.order(intent.intent_id)
    assert entry.intent.status == InternalOrderStatus.REJECTED
    assert entry.intent.request.admission_guard == original_guard
    async with env.sessions() as session:
        row = await session.get(SubmissionOutboxRecord, intent.intent_id)
        assert row.state == "DONE" and row.started_at is None
        audit = await session.scalar(
            select(TradingAuditRecord).where(
                TradingAuditRecord.action == "submission.preflight_rejected"
            )
        )
        assert audit.payload["intent_id"] == intent.intent_id and audit.payload["reason"] == reason
    assert (
        await env.adapter.observe(iteration, env.policy, stop_requested=False)
    ).status == "skipped"
    assert (await env.adapter.submit_entry(iteration, allow_new=True)).intent_id == intent.intent_id
    assert await env.runtime.process_queue_once() == 0
    assert env.exchange.submissions == []


async def test_fresh_guard_survives_cold_owner_and_changed_replay_body_without_second_post(
    execution,
):
    env, iteration = execution, _guarded_iteration()
    _market(env)
    original = await env.adapter.submit_entry(iteration, allow_new=True)
    await _cold_owner(env)
    changed_proposal = dict(iteration.proposal)
    changed_guard = dict(changed_proposal["admission_guard"]) | {
        "llm_run_id": "different-run",
        "valid_until": (_NOW + timedelta(hours=1)).isoformat(),
    }
    changed_proposal["admission_guard"] = changed_guard
    changed_proposal["qty"] = ".01"
    changed = iteration.model_copy(update={"proposal": changed_proposal})
    replay = await env.adapter.submit_entry(changed, allow_new=True)
    assert replay.intent_id == original.intent_id
    assert replay.request.admission_guard == original.request.admission_guard
    assert replay.request.qty == Decimal(".08")
    assert await env.runtime.process_queue_once() == 1
    assert await env.runtime.process_queue_once() == 0
    assert len(env.exchange.submissions) == 1
    assert env.exchange.submissions[0].admission_guard == original.request.admission_guard
    async with env.sessions() as session:
        assert await session.scalar(select(func.count()).select_from(OrderIntentRecord)) == 1
        assert await session.scalar(select(func.count()).select_from(SubmissionOutboxRecord)) == 1


@pytest.mark.parametrize(
    "bid,ask,reason",
    [
        ("99.9", "100.1", None),
        ("100.9", "101.1", "PROPOSAL_PRICE_MOVED"),
        ("99.8", "100", "PROPOSAL_EXIT_CROSSED"),
        ("100.2", "100.4", "PROPOSAL_EXIT_CROSSED"),
    ],
)
async def test_spot_ticker_without_quotes_cannot_hide_a_current_book_change(
    execution, bid, ask, reason
):
    env, iteration = execution, _guarded_iteration()
    _market(env, spot_ticker=True)
    intent = await env.adapter.submit_entry(iteration, allow_new=True)
    before = env.runtime._cache.ticker("ETHUSDT")
    assert before.last_price == Decimal("100") and before.bid1_price is before.ask1_price is None
    _book(env, bid=bid, ask=ask)
    assert env.runtime._cache.ticker("ETHUSDT") == before
    if reason is None:
        assert await env.runtime.process_queue_once() == 1
        assert await env.runtime.process_queue_once() == 0
        assert len(env.exchange.submissions) == 1
    else:
        assert await env.runtime.process_queue_once() == 0
        assert env.exchange.submissions == []
        entry = await env.queries.order(intent.intent_id)
        assert entry.intent.status == InternalOrderStatus.REJECTED
        async with env.sessions() as session:
            outbox = await session.get(SubmissionOutboxRecord, intent.intent_id)
            assert outbox.state == "DONE" and outbox.started_at is None
            audit = await session.scalar(
                select(TradingAuditRecord).where(
                    TradingAuditRecord.action == "submission.preflight_rejected"
                )
            )
            assert audit.payload["reason"] == reason


async def test_missing_book_source_time_cannot_fall_back_to_a_fresh_spot_ticker(execution):
    env, iteration = execution, _guarded_iteration()
    _market(env, spot_ticker=True)
    intent = await env.adapter.submit_entry(iteration, allow_new=True)
    _book(env, exchange_time=None)
    assert await env.runtime.process_queue_once() == 0
    assert env.exchange.submissions == []
    async with env.sessions() as session:
        outbox = await session.get(SubmissionOutboxRecord, intent.intent_id)
        assert outbox.state == "QUEUED" and outbox.started_at is None
        audit = await session.scalar(
            select(TradingAuditRecord).where(
                TradingAuditRecord.action == "submission.preflight_deferred"
            )
        )
        assert audit.payload["reason"] == "STALE_MARKET_DATA"


async def test_entry_request_guard_comes_from_the_original_accepted_public_market_run(execution):
    env = execution
    _market(env)
    now = _NOW
    deadline = now + timedelta(seconds=30)
    input = LlmInput(
        snapshot_id=1,
        symbol="ETHUSDT",
        environment="demo",
        as_of=now,
        valid_until=deadline,
        market_source="bybit_public",
        context={"as_of": now.isoformat(), "health": {"overall": "ok"}},
        market={
            "ticker": env.runtime._cache.ticker("ETHUSDT").model_dump(mode="json"),
            "orderbook": env.runtime._cache.book_snapshot("ETHUSDT").model_dump(mode="json"),
            "instrument": (await env.runtime._instruments.get("ETHUSDT")).model_dump(mode="json"),
            "is_stale": False,
        },
        portfolio={
            "balances": [item.model_dump(mode="json") for item in await env.exchange.balances()],
            "synced_at": now.isoformat(),
            "verified": True,
            "open_positions": 0,
            "daily_realized_pnl": "0",
            "unknown_submission_pending": False,
            "unprotected_entry": False,
            "entries_paused": False,
            "private_stream_healthy": True,
            "reconciliation_healthy": True,
        },
        limits={
            "max_order_notional": "10",
            "max_open_positions": 1,
            "max_daily_loss": "1",
            "max_data_age_seconds": 30,
            "fee_reserve_rate": ".001",
        },
    )
    decision = LlmDecision(
        action="buy",
        confidence=0.8,
        reason="Confirmed local test facts",
        evidence_ids=[],
        valid_until=deadline,
        proposed_trade={
            "quote_notional": "8",
            "base_quantity": ".08",
            "entry_price": "100",
            "stop_loss": "99.8",
            "take_profit": "100.2",
        },
    )
    run = LlmRun(
        run_id="original-public-market-run",
        environment="demo",
        snapshot_id=1,
        symbol="ETHUSDT",
        status="completed",
        requested_at=now,
        as_of=now,
        valid_until=deadline,
        input_hash="a" * 64,
        configuration_hash="b" * 64,
        input_payload=input,
        decision=decision,
    )
    validation = validate_llm_decision(input, decision, now)
    assert validation.accepted_action == "buy", validation.reason_codes
    request = await env.adapter.entry_request(run)
    guard = request.admission_guard
    assert guard.source == "autopilot_v1" and guard.llm_run_id == run.run_id
    assert guard.valid_until == decision.valid_until
    assert (guard.entry_price, guard.stop_loss, guard.take_profit) == (
        Decimal("100"),
        Decimal("99.8"),
        Decimal("100.2"),
    )
    assert guard.max_price_deviation_percent == env.policy.max_price_deviation_percent
    assert request.qty == Decimal(".08") and request.price == Decimal("100")
