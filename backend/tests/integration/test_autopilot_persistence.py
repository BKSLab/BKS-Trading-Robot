"""Real PostgreSQL evidence for retry identity, concurrent CAS and safe control."""

import asyncio
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import uuid4

import pytest
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from src.db.models.autopilot import AutopilotControlRecord, AutopilotIterationRecord
from src.db.models.trading import TradeCycleRecord
from src.domain.autopilot import AutopilotControl, AutopilotIteration
from src.infrastructure.persistence.repositories.autopilot import AutopilotRepository
from src.services.ports.autopilot import AutopilotConflictError

T0 = datetime(2026, 11, 8, 12, tzinfo=UTC)


def control(run_id="run-1", **updates):
    values = {
        "enabled": True,
        "status": "running",
        "run_id": run_id,
        "started_at": T0,
        "next_analysis_at": T0,
        "configuration_hash": "a" * 64,
        "configuration": {"target_notional": "8", "max_positions": 1},
    }
    return AutopilotControl.model_validate(values | updates)


def iteration(slot=0, **updates):
    stamp = T0 + timedelta(seconds=300 * slot)
    values = {
        "iteration_id": f"iteration-{slot}",
        "idempotency_key": f"slot-{slot}",
        "run_id": "run-1",
        "scheduled_at": stamp,
        "created_at": stamp,
        "updated_at": stamp,
    }
    return AutopilotIteration.model_validate(values | updates)


async def test_concurrent_polling_creates_one_durable_iteration(db_session, session_factory):
    await AutopilotRepository(db_session).start(control())

    async def poll():
        async with session_factory() as session:
            proposed = iteration(iteration_id=uuid4().hex)
            return await AutopilotRepository(session).get_or_create_iteration(proposed)

    results = await asyncio.gather(*(poll() for _ in range(8)))
    assert sum(created for _, created in results) == 1
    assert len({item.iteration_id for item, _ in results}) == 1
    assert await db_session.scalar(select(func.count()).select_from(AutopilotIterationRecord)) == 1
    # A new worker after process death reads the same identity and version.
    async with session_factory() as session:
        recovered, created = await AutopilotRepository(session).get_or_create_iteration(
            iteration(created_at=T0 + timedelta(seconds=10), updated_at=T0 + timedelta(seconds=10))
        )
    assert not created and recovered == results[0][0]


async def test_recent_scalp_coverage_uses_raw_buy_scope_distinct_bars_and_cutoff(db_session):
    repository = AutopilotRepository(db_session)
    await repository.start(control())
    cutoff = T0 + timedelta(hours=1, seconds=15)

    async def record(
        key,
        bar,
        created_at,
        *,
        source="scalp_v1",
        observed_at=None,
        raw="buy",
        continuous=True,
        reasons=(),
    ):
        existing, _ = await repository.get_or_create_iteration(
            iteration(
                iteration_id=key,
                idempotency_key=key,
                symbol="BTCUSDT",
                scheduled_at=created_at,
                created_at=created_at,
                updated_at=created_at,
            )
        )
        payload = {
            "action": raw,
            "as_of": (observed_at or created_at).isoformat(),
            "reason_codes": list(reasons),
            "features": {
                "signal_bar_open_time": bar.isoformat(),
                "flow_continuity": continuous,
                "flow_window_covered": continuous,
                "spread_bps": "1.5",
                "bid_depth_quote": "900",
                "ask_depth_quote": "800",
                "funnel_v1": {"data_available": True, "cost_geometry": True},
            },
        }
        await repository.update_iteration(
            existing.model_copy(
                update={
                    "status": "skipped",
                    "action": "no_trade",
                    "finished_at": created_at,
                    "metadata": {"source": source, "observation_only": True},
                    "decision": payload,
                }
            ),
            expected_version=existing.version,
        )

    bar = T0 + timedelta(minutes=10)
    await record("first", bar, bar + timedelta(seconds=61))
    await record("duplicate", bar, bar + timedelta(seconds=62))
    await record(
        "real-no-trade",
        bar + timedelta(minutes=1),
        bar + timedelta(seconds=121),
        raw="no_trade",
        reasons=("scalp_flow_buy_pressure_insufficient",),
    )
    await record(
        "other-source", bar + timedelta(minutes=2), bar + timedelta(seconds=181), source="real_llm"
    )
    await record(
        "flow-gap",
        bar + timedelta(minutes=3),
        bar + timedelta(seconds=241),
        raw="no_trade",
        continuous=False,
    )
    await record("at-cutoff", cutoff.replace(second=0) - timedelta(minutes=1), cutoff)
    await record(
        "observed-at-cutoff",
        cutoff.replace(second=0) - timedelta(minutes=1),
        cutoff - timedelta(seconds=1),
        observed_at=cutoff,
    )

    btc, eth = await repository.recent_scalp_signal_coverage(("BTCUSDT", "ETHUSDT"), cutoff)
    assert (btc.observed_minutes, btc.raw_buy_minutes, btc.last_closed_at) == (
        2,
        1,
        bar + timedelta(minutes=2),
    )
    assert eth.observed_minutes == eth.raw_buy_minutes == 0
    assert eth.last_closed_at is None


async def test_concurrent_stale_cas_has_exactly_one_winner(db_session, session_factory):
    repository = AutopilotRepository(db_session)
    await repository.start(control())
    item, _ = await repository.get_or_create_iteration(iteration())

    async def advance(status):
        async with session_factory() as session:
            return await AutopilotRepository(session).update_iteration(
                item.model_copy(update={"status": status}),
                expected_version=0,
                expected_status="scheduled",
            )

    outcomes = await asyncio.gather(
        advance("analyzing"), advance("validating"), return_exceptions=True
    )
    assert sum(isinstance(value, AutopilotIteration) for value in outcomes) == 1
    assert sum(isinstance(value, AutopilotConflictError) for value in outcomes) == 1
    stored = await repository.get_iteration(item.iteration_id)
    assert stored.version == 1 and stored.status in {"analyzing", "validating"}
    with pytest.raises(AutopilotConflictError, match="phase or version"):
        await repository.update_iteration(stored, expected_version=1, expected_status="monitoring")


async def test_pause_blocks_new_entries_but_preserves_recovery_and_links(db_session):
    repository = AutopilotRepository(db_session)
    current = await repository.start(control())
    item, _ = await repository.get_or_create_iteration(iteration())
    # Reserve identity before the trading journal or network submission exists.
    item = await repository.update_iteration(
        item.model_copy(update={"status": "submitting", "order_intent_id": "reserved-entry"}),
        expected_version=0,
    )
    paused = await repository.update_control(
        current.model_copy(update={"enabled": False, "status": "paused"}),
        expected_version=0,
    )
    retry, created = await repository.get_or_create_iteration(iteration())
    assert not created and retry.order_intent_id == "reserved-entry"
    with pytest.raises(AutopilotConflictError, match="new analysis"):
        await repository.get_or_create_iteration(iteration(1))
    with pytest.raises(AutopilotConflictError, match="entry submissions"):
        await repository.update_iteration(item, expected_version=1)
    item = await repository.update_iteration(
        item.model_copy(update={"status": "monitoring", "metadata": {"pending": Decimal("0.01")}}),
        expected_version=1,
    )
    assert item.metadata["pending"] == Decimal("0.01")
    stored = await repository.get_iteration(item.iteration_id)
    assert stored.metadata["pending"] == "0.01"
    assert await repository.list_nonterminal_iterations() == [stored]
    with pytest.raises(AutopilotConflictError, match="version"):
        await repository.update_control(current, expected_version=0)
    with pytest.raises(AutopilotConflictError, match="recovered"):
        await repository.start(control("run-2"), expected_version=paused.version)
    with pytest.raises(AutopilotConflictError, match="cannot complete"):
        await repository.update_control(
            paused.model_copy(update={"status": "completed"}),
            expected_version=paused.version,
        )


@pytest.mark.parametrize("replacement", [None, "another-intent"])
async def test_bound_entry_identity_cannot_be_removed_or_replaced(db_session, replacement):
    repository = AutopilotRepository(db_session)
    await repository.start(control())
    item, _ = await repository.get_or_create_iteration(iteration())
    item = await repository.update_iteration(
        item.model_copy(update={"order_intent_id": "entry"}),
        expected_version=0,
    )
    with pytest.raises(AutopilotConflictError, match="append-only"):
        await repository.update_iteration(
            item.model_copy(update={"order_intent_id": replacement}),
            expected_version=1,
        )
    with pytest.raises(AutopilotConflictError, match="immutable"):
        await repository.update_iteration(
            item.model_copy(update={"idempotency_key": "new-key"}),
            expected_version=1,
        )


async def test_stop_keeps_monitoring_and_new_run_keeps_terminal_history(db_session):
    repository = AutopilotRepository(db_session)
    active = await repository.start(control())
    item, _ = await repository.get_or_create_iteration(iteration())
    stopped = await repository.update_control(
        active.model_copy(update={"enabled": False, "status": "stopped", "stopped_at": T0}),
        expected_version=0,
    )
    monitoring = await repository.update_iteration(
        item.model_copy(update={"status": "monitoring"}),
        expected_version=0,
    )
    assert (await repository.list_nonterminal_iterations())[0].status == "monitoring"
    skipped = await repository.update_iteration(
        monitoring.model_copy(update={"status": "skipped", "finished_at": T0}),
        expected_version=1,
    )
    with pytest.raises(AutopilotConflictError, match="Terminal"):
        await repository.update_iteration(skipped, expected_version=2)
    with pytest.raises(AutopilotConflictError, match="Only a paused"):
        await repository.update_control(active, expected_version=stopped.version)
    second = await repository.start(control("run-2"), expected_version=stopped.version)
    assert second.run_id == "run-2" and second.version == 2
    assert await repository.list_iterations(run_id="run-1") == [skipped]
    assert await repository.list_nonterminal_iterations() == []
    assert await repository.count_completed_since(T0) == 0


async def test_completed_count_is_run_scoped_and_excludes_skips_and_unlinked_audits(db_session):
    repository = AutopilotRepository(db_session)
    await repository.start(control())
    db_session.add(
        TradeCycleRecord(
            trade_cycle_id="cycle",
            environment="demo",
            symbol="ETHUSDT",
            side="Buy",
            fees_total=Decimal(0),
            realized_pnl=Decimal("0.01"),
            status="CLOSED",
            opened_at=T0,
            closed_at=T0 + timedelta(seconds=30),
        )
    )
    await db_session.commit()
    item, _ = await repository.get_or_create_iteration(iteration())
    item = await repository.update_iteration(
        item.model_copy(
            update={
                "status": "completed",
                "trade_cycle_id": "cycle",
                "finished_at": T0,
            }
        ),
        expected_version=0,
    )
    unlinked, _ = await repository.get_or_create_iteration(iteration(1))
    await repository.update_iteration(
        unlinked.model_copy(update={"status": "completed"}), expected_version=0
    )
    assert await repository.count_completed_since(T0, run_id="run-1") == 1
    assert await repository.count_completed_since(T0, run_id="run-2") == 0
    assert await repository.count_completed_since(T0 + timedelta(seconds=1)) == 0
    assert (await repository.list_iterations(limit=1, offset=1))[0] == item


async def test_database_rejects_duplicate_schedule_and_mainnet_bypass(db_session):
    repository = AutopilotRepository(db_session)
    await repository.start(control())
    item, _ = await repository.get_or_create_iteration(iteration())
    # Raw writes must still respect the production unique key.
    fields = item.model_dump(exclude={"metadata"}) | {"audit_metadata": {}}
    fields.update(iteration_id="raw-duplicate", idempotency_key="another-key")
    db_session.add(AutopilotIterationRecord(**fields))
    with pytest.raises(IntegrityError, match="uq_autopilot_iteration_schedule"):
        await db_session.commit()
    await db_session.rollback()
    db_session.add(
        AutopilotControlRecord(
            environment="live",
            enabled=True,
            status="running",
            run_id="live-run",
            started_at=T0,
            max_completed_cycles=1,
            configuration={},
            version=0,
        )
    )
    with pytest.raises(IntegrityError, match="ck_autopilot_control_demo"):
        await db_session.commit()
    await db_session.rollback()


async def test_new_control_start_is_cas_fenced_and_key_cannot_change_slot(db_session):
    repository = AutopilotRepository(db_session)
    assert await repository.get_control() is None
    current = await repository.start(control())
    with pytest.raises(AutopilotConflictError, match="version"):
        await repository.start(control("racing-start"))
    await repository.get_or_create_iteration(iteration())
    with pytest.raises(AutopilotConflictError, match="another schedule"):
        await repository.get_or_create_iteration(iteration(1, idempotency_key="slot-0"))
    assert (await repository.get_control()) == current
