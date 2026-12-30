"""An existing DEMO iteration is the authoritative scalp signal; labels alone prove nothing."""

# ruff: noqa: F811 -- imported pytest fixtures are intentionally reused by name.

from datetime import timedelta
from decimal import Decimal
from types import SimpleNamespace

import pytest
import pytest_asyncio
from scripts.export_scalp_ioc_trace import export_trace
from sqlalchemy import select
from src.db.models import SubmissionOutboxRecord
from src.db.models.autopilot import AutopilotControlRecord, AutopilotIterationRecord
from src.db.models.operations import TradingControlRecord
from src.db.models.trading import PrivateStreamEventRecord
from src.domain.autopilot import AutopilotControl, AutopilotIteration, autopilot_configuration_hash
from src.domain.trading.enums import InternalOrderStatus
from src.domain.trading.models import Fill, OrderAdmissionGuard, SpotOrderRequest
from src.infrastructure.persistence.repositories.autopilot import AutopilotRepository
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from src.services.trading import order_link_id_for
from tests.integration.test_autopilot_execution import execution as execution
from tests.integration.test_demo_manual_exit import demo_exit as demo_exit
from tests.integration.test_demo_runtime_recovery import _NOW
from tests.integration.test_demo_runtime_recovery import demo as demo
from tests.integration.test_order_admission_guard import _market
from tests.unit.services.test_scalp_admission_guard import NOW, request


@pytest_asyncio.fixture
async def signal(db_session):
    config = {
        "symbol": "BTCUSDT",
        "signal_mode": "scalp_demo",
        "max_price_deviation_percent": "0.5",
        "scalp": {
            "max_book_age_seconds": 3,
            "max_spread_bps": "3",
            "min_net_target_bps": "8",
            "exit_slippage_bps": "1",
        },
    }
    autopilot = AutopilotRepository(db_session)
    await autopilot.start(
        AutopilotControl(
            enabled=True,
            status="running",
            run_id="scalp-run",
            started_at=NOW,
            configuration_hash="a" * 64,
            configuration=config,
        )
    )
    base = request()
    iteration, _ = await autopilot.get_or_create_iteration(
        AutopilotIteration(
            iteration_id="signal-1",
            idempotency_key="scalp-signal-1",
            run_id="scalp-run",
            symbol="BTCUSDT",
            scheduled_at=NOW,
            created_at=NOW,
            updated_at=NOW,
        )
    )
    iteration = await autopilot.update_iteration(
        iteration.model_copy(
            update={
                "status": "submitting",
                "action": "buy",
                "decision": {
                    "valid_until": (NOW + timedelta(seconds=10)).isoformat(),
                },
                "proposal": base.model_dump(mode="json"),
                "metadata": {
                    "source": "scalp_v1",
                    "signal_id": "signal-1",
                    "market_source": "bybit_public",
                },
            }
        ),
        expected_version=iteration.version,
    )
    db_session.add(TradingControlRecord(environment="demo", entries_paused=False, updated_at=NOW))
    await db_session.commit()
    journal = TradingJournalRepository(db_session)
    journal.expected_autopilot_configuration_hash = "a" * 64
    return SimpleNamespace(
        db=db_session,
        journal=journal,
        request=base.model_copy(
            update={"order_link_id": order_link_id_for(iteration.idempotency_key)}
        ),
        control=await db_session.get(AutopilotControlRecord, "demo"),
        iteration=await db_session.get(AutopilotIterationRecord, "signal-1"),
        pause=await db_session.get(TradingControlRecord, "demo"),
    )


async def test_exact_demo_iteration_proves_its_guard_without_an_llm_row_or_schema_change(signal):
    assert signal.iteration.llm_run_id is None
    assert await signal.journal.scalp_signal_proven(signal.request)
    assert await signal.db.scalar(select(AutopilotIterationRecord.iteration_id)) == "signal-1"


async def test_old_window_cannot_dispatch_even_when_pair_and_strategy_repeat(signal, monkeypatch):
    now = NOW + timedelta(minutes=29, seconds=59)
    monkeypatch.setattr(
        "src.infrastructure.persistence.repositories.trading.system_utc_now", lambda: now
    )
    initial = {
        "window_index": 0,
        "boundary_at": NOW.isoformat(),
        "window_status": "resolved",
        "model_status": "success",
        "picks": [{"symbol": "BTCUSDT", "strategy": "impulse"}],
    }
    config = {
        **signal.control.configuration,
        "selection_mode": "llm",
        "selection_review_seconds": 1800,
        "watch_symbols": ["BTCUSDT"],
        "selection_windows": [initial],
        "hour_selection": initial,
    }
    signal.control.configuration = config
    signal.control.configuration_hash = autopilot_configuration_hash(config, "scalp_v1")
    signal.journal.expected_autopilot_configuration_hash = signal.control.configuration_hash
    signal.iteration.decision = {
        **signal.iteration.decision,
        "action": "buy",
        "strategy": "impulse",
    }
    signal.iteration.audit_metadata = {
        **signal.iteration.audit_metadata,
        "strategy": "impulse",
        "signal_mode": "scalp_demo",
        "selection_window_index": 0,
    }
    await signal.db.commit()
    assert await signal.journal.scalp_signal_proven(signal.request)
    original = signal.iteration.proposal
    crossing = signal.request.model_copy(
        update={
            "admission_guard": signal.request.admission_guard.model_copy(
                update={"valid_until": now + timedelta(seconds=2)}
            ),
        }
    )
    signal.iteration.proposal = crossing.model_dump(mode="json")
    await signal.db.commit()
    assert not await signal.journal.scalp_signal_proven(crossing)
    signal.iteration.proposal = original
    await signal.db.commit()
    now += timedelta(seconds=1)
    assert not await signal.journal.scalp_signal_proven(signal.request)

    next_window = {
        **initial,
        "window_index": 1,
        "boundary_at": (NOW + timedelta(minutes=30)).isoformat(),
    }
    signal.control.configuration = {
        **config,
        "selection_windows": [initial, next_window],
        "hour_selection": next_window,
    }
    await signal.db.commit()
    assert not await signal.journal.scalp_signal_proven(signal.request)
    signal.iteration.audit_metadata = {
        **signal.iteration.audit_metadata,
        "selection_window_index": 1,
    }
    await signal.db.commit()
    assert await signal.journal.scalp_signal_proven(signal.request)
    now += timedelta(minutes=30)
    assert not await signal.journal.scalp_signal_proven(signal.request)


async def test_original_flow_start_must_match_frozen_policy_and_signal_time(signal):
    policy = signal.control.configuration
    signal.control.configuration = {
        **policy,
        "scalp": {**policy["scalp"], "flow_window_seconds": 30},
    }
    signal.iteration.decision = {**signal.iteration.decision, "as_of": NOW.isoformat()}
    guard = signal.request.admission_guard
    assert guard is not None
    for window, allowed in ((30, True), (29, False)):
        request = signal.request.model_copy(
            update={
                "admission_guard": guard.model_copy(
                    update={"flow_window_start": NOW - timedelta(seconds=window)}
                ),
            }
        )
        signal.iteration.proposal = request.model_dump(mode="json")
        await signal.db.commit()
        assert await signal.journal.scalp_signal_proven(request) is allowed


@pytest.mark.parametrize(
    "mutation",
    [
        "missing_runtime_hash",
        "changed_runtime_hash",
        "shadow",
        "paused",
        "stopped",
        "replaced_run",
        "source",
        "market_source",
        "signal_id",
        "proposal",
        "phase",
        "weaker_limits",
        "missing_decision",
        "wrong_order_link",
        "changed_request",
    ],
)
async def test_a_forged_or_no_longer_current_signal_cannot_prove_an_entry(signal, mutation):
    if mutation == "missing_runtime_hash":
        signal.journal.expected_autopilot_configuration_hash = None
    elif mutation == "changed_runtime_hash":
        signal.journal.expected_autopilot_configuration_hash = "b" * 64
    elif mutation in {"shadow", "weaker_limits"}:
        config = dict(signal.control.configuration)
        if mutation == "shadow":
            config["signal_mode"] = "scalp_shadow"
        else:
            config["scalp"] = dict(config["scalp"]) | {"max_spread_bps": "1"}
        signal.control.configuration = config
    elif mutation == "paused":
        signal.pause.entries_paused = True
    elif mutation == "stopped":
        signal.control.enabled, signal.control.status = False, "stopped"
    elif mutation == "replaced_run":
        signal.control.run_id = "other-run"
    elif mutation in {"source", "signal_id", "market_source"}:
        signal.iteration.audit_metadata = dict(signal.iteration.audit_metadata) | {
            mutation: "forged"
        }
    elif mutation == "proposal":
        signal.iteration.proposal = dict(signal.iteration.proposal) | {"qty": "0.002"}
    elif mutation == "phase":
        signal.iteration.status = "skipped"
    elif mutation == "missing_decision":
        signal.iteration.decision = None
    elif mutation == "wrong_order_link":
        signal.request = signal.request.model_copy(update={"order_link_id": "not-the-signal-key"})
    else:
        signal.request = signal.request.model_copy(update={"qty": signal.request.qty * 2})
    await signal.db.commit()
    assert not await signal.journal.scalp_signal_proven(signal.request)


async def test_a_proof_is_reloaded_after_pause_instead_of_reusing_cached_orm_state(signal):
    assert await signal.journal.scalp_signal_proven(signal.request)
    signal.pause.entries_paused = True
    await signal.db.commit()
    assert not await signal.journal.scalp_signal_proven(signal.request)


@pytest.mark.parametrize(
    ("symbols", "permitted"),
    [
        (["BTCUSDT", "ETHUSDT"], True),
        ([], True),
        (["ETHUSDT"], False),
        (["BTCUSDT", "BTCUSDT"], False),
        (["BTCUSDT", "SOLUSDT"], False),
        ("BTCUSDT", False),
    ],
)
async def test_scalp_signal_requires_membership_in_frozen_effective_pairs(
    signal, symbols, permitted
):
    signal.control.configuration = dict(signal.control.configuration) | {"symbols": symbols}
    await signal.db.commit()
    assert await signal.journal.scalp_signal_proven(signal.request) is permitted


@pytest.mark.parametrize(
    ("phase", "permitted"),
    [
        (phase, False)
        for phase in (
            "scheduled",
            "analyzing",
            "awaiting_llm",
            "validating",
            "submitting",
            "monitoring",
        )
    ]
    + [(phase, True) for phase in ("completed", "skipped", "failed")],
)
async def test_another_nonterminal_iteration_reserves_the_same_pair(signal, phase, permitted):
    iteration = AutopilotIteration(
        iteration_id="other-same-pair",
        idempotency_key="other-same-pair",
        run_id="scalp-run",
        symbol="BTCUSDT",
        scheduled_at=NOW + timedelta(seconds=1),
        created_at=NOW,
        updated_at=NOW,
        status=phase,
    )
    signal.db.add(
        AutopilotIterationRecord(**iteration.model_dump(exclude={"metadata"}), audit_metadata={})
    )
    await signal.db.commit()
    assert await signal.journal.scalp_signal_proven(signal.request) is permitted


async def test_other_pair_monitoring_does_not_consume_this_pair_slot(signal):
    signal.control.configuration = dict(signal.control.configuration) | {
        "symbols": ["BTCUSDT", "ETHUSDT"]
    }
    iteration = AutopilotIteration(
        iteration_id="other-pair",
        idempotency_key="other-pair",
        run_id="scalp-run",
        symbol="ETHUSDT",
        scheduled_at=NOW,
        created_at=NOW,
        updated_at=NOW,
        status="monitoring",
    )
    signal.db.add(
        AutopilotIterationRecord(**iteration.model_dump(exclude={"metadata"}), audit_metadata={})
    )
    await signal.db.commit()
    assert await signal.journal.scalp_signal_proven(signal.request)


@pytest.mark.parametrize(
    ("change_before_send", "filled_qty"),
    [(True, None), (False, "0"), (False, ".03"), (False, ".0799")],
)
async def test_scalp_outbox_roundtrip_and_known_no_post_rejection_finish_durably(
    execution, db_session, change_before_send, filled_qty
):
    env = execution
    _market(env, bid="99.99", ask="100.01")
    await env.adapter.pause_entries(False)
    plan = SpotOrderRequest(
        symbol="ETHUSDT",
        side="Buy",
        order_type="Limit",
        time_in_force="IOC",
        qty=".0799",
        price="100.02",
        admission_guard=OrderAdmissionGuard(
            source="scalp_v1",
            signal_id="runtime-signal",
            valid_until=_NOW + timedelta(seconds=10),
            entry_price="100.02",
            stop_loss="99.8",
            take_profit="100.4",
            max_price_deviation_percent=".5",
        ),
    )
    autopilot = AutopilotRepository(db_session)
    await autopilot.start(
        AutopilotControl(
            enabled=True,
            status="running",
            run_id="scalp-run",
            started_at=_NOW,
            configuration_hash="a" * 64,
            configuration={
                "signal_mode": "scalp_demo",
                "max_price_deviation_percent": ".5",
                "scalp": {
                    "max_book_age_seconds": 3,
                    "max_spread_bps": "3",
                    "min_net_target_bps": "8",
                    "exit_slippage_bps": "1",
                },
            },
        )
    )
    iteration, _ = await autopilot.get_or_create_iteration(
        AutopilotIteration(
            iteration_id="runtime-signal",
            idempotency_key="runtime-scalp-entry",
            run_id="scalp-run",
            symbol="ETHUSDT",
            scheduled_at=_NOW,
            created_at=_NOW,
            updated_at=_NOW,
        )
    )
    await autopilot.update_iteration(
        iteration.model_copy(
            update={
                "status": "submitting",
                "action": "buy",
                "decision": {"source": "scalp_v1"},
                "proposal": plan.model_dump(mode="json"),
                "metadata": {
                    "source": "scalp_v1",
                    "signal_id": "runtime-signal",
                    "market_source": "bybit_public",
                },
            }
        ),
        expected_version=iteration.version,
    )
    original_factory = env.runtime._queued_journal_factory

    def journal(session):
        result = original_factory(session)
        result.expected_autopilot_configuration_hash = "a" * 64
        return result

    async def guarded_submit(order, *, before_send):
        if change_before_send:
            _market(env, bid="99.9", ask="100.1")
        observed_post = before_send()
        if observed_post:
            observed_post(True)
        return await env.exchange.submit(order)

    env.runtime._queued_journal_factory = journal
    env.exchange.submit_guarded = guarded_submit
    intent = await env.runtime.prepare(
        plan, actor="scalp", key=iteration.idempotency_key, correlation_id=iteration.iteration_id
    )
    # Persistence flattens the order link onto intent; revalidation must restore it into request.
    recovered = await env.queries.order(intent.intent_id)
    assert recovered.intent.request.order_link_id is None
    assert await env.runtime.process_queue_once() == 1
    assert await env.runtime.process_queue_once() == 0
    stored = await env.queries.order(intent.intent_id)
    assert stored.intent.request.admission_guard.source == "scalp_v1"
    assert stored.intent.request.admission_guard.llm_run_id is None
    assert stored.intent.status == (
        InternalOrderStatus.REJECTED if change_before_send else InternalOrderStatus.ACKNOWLEDGED
    )
    assert len(env.exchange.submissions) == (0 if change_before_send else 1)
    async with env.sessions() as session:
        outbox = await session.get(SubmissionOutboxRecord, intent.intent_id)
        assert outbox.state == "DONE" and outbox.started_at is not None
    if filled_qty is not None:
        assert stored.order is not None and stored.order.order_id is not None
        journal = TradingJournalRepository(db_session)
        amount = Decimal(filled_qty)
        terminal_at = _NOW + timedelta(seconds=1)
        terminal_status = (
            "Filled" if amount == plan.qty else "PartiallyFilledCanceled" if amount else "Cancelled"
        )
        db_session.add(
            PrivateStreamEventRecord(
                event_key=f"order:{stored.order.order_id}:fixture",
                topic="order",
                payload={
                    "symbol": "ETHUSDT",
                    "orderId": stored.order.order_id,
                    "orderStatus": terminal_status,
                    "updatedTime": str(int(terminal_at.timestamp() * 1000)),
                    "out_of_scope_field": "fixture raw private field",
                },
                received_at=terminal_at,
            )
        )
        if amount:
            await journal.append_fills(
                [
                    Fill(
                        exec_id="scalp-ioc-fixture",
                        environment="demo",
                        order_id=stored.order.order_id,
                        order_link_id=intent.order_link_id,
                        symbol=plan.symbol,
                        side=plan.side,
                        qty=amount,
                        price="100.01",
                        fee="0",
                        fee_asset="ETH",
                        exchange_time=terminal_at,
                        observed_at=terminal_at + timedelta(milliseconds=100),
                    )
                ]
            )
        await db_session.commit()
    async with env.sessions() as session:
        trace = await export_trace(session, intent.intent_id)
        assert trace["run_id"] == "scalp-run"
        assert trace["iteration_id"] == "runtime-signal"
        assert trace["order_link_id"] == intent.order_link_id
        assert trace["chronology"]["claim_at"] is not None
        assert Decimal(trace["buy_filled"]) == Decimal(filled_qty or "0")
        dispatch = trace["chronology"]["dispatch"]
        if change_before_send:
            assert dispatch["post_started_at"] is None
            assert trace["risk_reason"] == "SCALP_SPREAD_TOO_WIDE"
            assert trace["exchange_id"] is None
        else:
            assert dispatch["post_started_at"] is not None
            assert dispatch["signing_clock_verified"]
            assert trace["chronology"]["terminal_ws"]["status"] == terminal_status
            assert trace["chronology"]["terminal_ws"]["received_at"] == terminal_at.isoformat()
            assert len(trace["chronology"]["fills"]) == int(bool(amount))
        assert "fixture raw private field" not in repr(trace)
