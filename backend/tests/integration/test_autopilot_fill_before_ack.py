"""Execution facts may commit before the create ACK or an order-topic snapshot."""

# ruff: noqa: F811 -- reused real PostgreSQL/runtime fixtures.

import pytest
from src.domain.autopilot import AutopilotControl
from src.domain.trading.enums import InternalOrderStatus
from src.exceptions import DomainValidationError, SubmissionOutcomeUnknownError
from src.infrastructure.persistence.repositories.autopilot import AutopilotRepository
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from src.services.trading.lifecycle import OrderLifecycleService
from src.services.trading.spot_exit import DemoNativeStopProtection
from tests.integration.test_autopilot_execution import _fill, _iteration, _protected
from tests.integration.test_autopilot_execution import execution as execution
from tests.integration.test_demo_manual_exit import demo_exit as demo_exit
from tests.integration.test_demo_runtime_recovery import _NOW
from tests.integration.test_demo_runtime_recovery import demo as demo


async def execution_before_ack(env, iteration, *, quantity=None):
    original_submit = env.exchange.submit

    async def submit(request):
        ack = await original_submit(request)
        fill = env.exchange.fill(
            request.order_link_id,
            qty=quantity or str(request.qty),
            price="100",
            fee=".00005",
            asset="ETH",
        )
        remote = env.exchange.orders[request.order_link_id]
        env.exchange.orders[request.order_link_id] = remote.model_copy(
            update={
                "exchange_status": "Filled"
                if remote.filled_qty == remote.qty
                else "PartiallyFilled",
                "leaves_qty": remote.qty - remote.filled_qty,
            }
        )
        async with env.sessions() as session:
            await OrderLifecycleService(
                TradingJournalRepository(session), environment="demo", utc_now=lambda: _NOW
            ).apply_observation(request.order_link_id, None, [fill])
        return ack

    env.exchange.submit = submit
    intent = await env.adapter.submit_entry(iteration, allow_new=True)
    assert await env.runtime.process_queue_once() == 1
    env.exchange.submit = original_submit
    async with env.sessions() as session:
        entry = await TradingJournalRepository(session).get_order_journal(intent.order_link_id)
    assert entry.order.exchange_status is None
    if quantity is None:
        assert entry.intent.status == InternalOrderStatus.FILLED
        assert entry.order.status == InternalOrderStatus.FILLED
        assert sum(fill.qty for fill in entry.fills) == entry.order.qty
    return intent


@pytest.mark.parametrize("older_dust", [False, True])
async def test_full_execution_before_ack_is_protected_without_cancelling_terminal_entry(
    execution, older_dust
):
    env, iteration = execution, _iteration()
    if older_dust:
        older = _iteration("older")
        prior_entry = await _protected(env, older)
        stop = await env.queries.order(DemoNativeStopProtection.link(prior_entry.order_link_id))
        await _fill(env, stop.intent, qty=".0799", fee=".00799", asset="USDT")
        completed = await env.adapter.observe(older, env.policy, stop_requested=False)
        assert completed.status == "completed" and completed.reason == "bounded_dust_retained"
        # Commit the reconciled iteration as the coordinator would. A manual resume
        # cannot release the independent position hold.
        async with env.sessions() as session:
            repository = AutopilotRepository(session)
            await repository.start(
                AutopilotControl(
                    enabled=True,
                    status="running",
                    run_id=older.run_id,
                    started_at=_NOW,
                    configuration=env.policy.model_dump(mode="json"),
                )
            )
            stored, _ = await repository.get_or_create_iteration(
                older.model_copy(update={"status": "scheduled", "llm_run_id": None})
            )
            stored = await repository.update_iteration(
                stored.model_copy(
                    update={
                        "status": "monitoring",
                        "order_intent_id": prior_entry.intent_id,
                        "trade_cycle_id": completed.cycle_id,
                    }
                ),
                expected_version=stored.version,
            )
            await repository.update_iteration(
                stored.model_copy(
                    update={
                        "status": "completed",
                        "finished_at": _NOW,
                        "metadata": completed.metadata,
                    }
                ),
                expected_version=stored.version,
            )
    entry = await execution_before_ack(env, iteration)
    observed = await env.adapter.observe(iteration, env.policy, stop_requested=False)
    assert observed.cycle_id == f"tc-{entry.order_link_id}"
    assert observed.metadata["protection_state"] == "PENDING_CONFIRMATION"
    assert not env.exchange.cancellations
    # The second observer replays the queued protection; it cannot submit a duplicate.
    replay = await env.adapter.observe(iteration, env.policy, stop_requested=False)
    assert replay.metadata["protection_state"] == "PENDING_CONFIRMATION"
    assert len(env.exchange.submissions) == (3 if older_dust else 1)


async def test_terminal_internal_fill_without_execution_projection_waits_without_cancel(execution):
    env, iteration = execution, _iteration()
    intent = await env.adapter.submit_entry(iteration, allow_new=True)
    assert await env.runtime.process_queue_once() == 1
    async with env.sessions() as session:
        journal = TradingJournalRepository(session)
        entry = await journal.get_order_journal(intent.order_link_id)
        await journal.save_exchange_order(
            entry.order.model_copy(
                update={
                    "status": InternalOrderStatus.FILLED,
                    "filled_qty": entry.order.qty,
                    "avg_fill_price": entry.order.price,
                }
            )
        )
        await journal.update_intent_status(intent.order_link_id, InternalOrderStatus.FILLED)
    observed = await env.adapter.observe(iteration, env.policy, stop_requested=False)
    assert observed.status == "waiting" and observed.reason == "entry_executions_pending"
    assert not env.exchange.cancellations and len(env.exchange.submissions) == 1


async def test_ack_then_execution_before_order_topic_matches_live_observe_ordering(execution):
    env, iteration = execution, _iteration()
    intent = await env.adapter.submit_entry(iteration, allow_new=True)
    assert await env.runtime.process_queue_once() == 1  # ACK is committed first.
    fill = env.exchange.fill(
        intent.order_link_id, qty=str(intent.request.qty), price="100", fee=".00005", asset="ETH"
    )
    remote = env.exchange.orders[intent.order_link_id]
    env.exchange.orders[intent.order_link_id] = remote.model_copy(
        update={"exchange_status": "Filled", "leaves_qty": 0}
    )
    async with env.sessions() as session:
        journal = TradingJournalRepository(session)
        await OrderLifecycleService(
            journal, environment="demo", utc_now=lambda: _NOW
        ).apply_observation(intent.order_link_id, None, [fill])
        entry = await journal.get_order_journal(intent.order_link_id)
        assert entry.intent.status == entry.order.status == InternalOrderStatus.FILLED
        assert entry.order.exchange_status is None  # The order-topic transaction has not committed.
    observed = await env.adapter.observe(iteration, env.policy, stop_requested=False)
    assert observed.metadata["protection_state"] == "PENDING_CONFIRMATION"
    assert not env.exchange.cancellations and len(env.exchange.submissions) == 1


async def test_completion_during_cancel_readback_waits_and_then_protects(execution):
    env, iteration = execution, _iteration()
    intent = await execution_before_ack(env, iteration, quantity=".04")
    original_cancel = env.runtime.cancel

    async def completes_before_readback(identifier, *, actor):
        fill = env.exchange.fill(
            intent.order_link_id, qty=".04", price="100", fee=".00005", asset="ETH"
        )
        remote = env.exchange.orders[intent.order_link_id]
        env.exchange.orders[intent.order_link_id] = remote.model_copy(
            update={"exchange_status": "Filled", "leaves_qty": 0}
        )
        async with env.sessions() as session:
            await OrderLifecycleService(
                TradingJournalRepository(session), environment="demo", utc_now=lambda: _NOW
            ).apply_observation(intent.order_link_id, None, [fill])
        return await original_cancel(identifier, actor=actor)

    env.runtime.cancel = completes_before_readback
    observed = await env.adapter.observe(iteration, env.policy, stop_requested=False)
    assert observed.status == "waiting" and observed.reason == "entry_terminal_during_cancel"
    assert not env.exchange.cancellations
    recovered = await env.adapter.observe(iteration, env.policy, stop_requested=False)
    assert recovered.metadata["protection_state"] == "PENDING_CONFIRMATION"
    assert len(env.exchange.submissions) == 1


@pytest.mark.parametrize("detail", ["Order is already terminal.", "Different invariant failed."])
async def test_cancel_validation_error_without_matching_terminal_readback_is_not_hidden(
    execution, detail
):
    env, iteration = execution, _iteration()
    await execution_before_ack(env, iteration, quantity=".04")

    async def rejects(identifier, *, actor):
        raise DomainValidationError(detail)

    env.runtime.cancel = rejects
    with pytest.raises(DomainValidationError, match=detail):
        await env.adapter.observe(iteration, env.policy, stop_requested=False)


async def test_unknown_submission_with_absent_facts_is_not_cancelled_or_reposted(execution):
    env, iteration = execution, _iteration()
    await env.adapter.submit_entry(iteration, allow_new=True)
    env.exchange.lose_create_ack = True
    with pytest.raises(SubmissionOutcomeUnknownError):
        await env.runtime.process_queue_once()
    observed = await env.adapter.observe(iteration, env.policy, stop_requested=True)
    assert observed.status == "waiting" and observed.reason == "unknown_entry_submission"
    assert len(env.exchange.submissions) == 1 and not env.exchange.cancellations
