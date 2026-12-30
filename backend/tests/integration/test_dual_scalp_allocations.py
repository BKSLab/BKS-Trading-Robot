"""Dual DEMO allocations remain pair-bound and cannot grant ordinary manual exits."""

import asyncio
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace

import pytest
import pytest_asyncio
from sqlalchemy import select
from src.db.models import FillRecord, OrderIntentRecord, TradeCycleRecord
from src.db.models.autopilot import AutopilotControlRecord, AutopilotIterationRecord
from src.db.models.manual_exit import ManualExitAllocationRecord, ManualExitCommandRecord
from src.db.models.operations import TradingControlRecord
from src.domain.autopilot import (
    SCALP_SYMBOLS,
    AutopilotControl,
    AutopilotIteration,
    autopilot_configuration_hash,
)
from src.domain.trading.enums import InternalOrderStatus
from src.domain.trading.models import (
    ExchangeOrder,
    Fill,
    OrderAdmissionGuard,
    OrderIntent,
    SpotOrderRequest,
    TradeCycle,
)
from src.exceptions import DomainValidationError
from src.infrastructure.persistence.repositories.manual_exit import (
    ExitQueuedTradingJournal,
    ManualExitRepository,
)
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from src.services.trading import order_link_id_for
from src.services.trading.manual_exit import manual_exit_command_id

NOW = datetime(2030, 1, 20, 12, tzinfo=UTC)


async def seed_pair(db, symbol="BTCUSDT", *, filled=True):
    key = f"dual-{symbol}"
    link = order_link_id_for(key)
    request = SpotOrderRequest(symbol=symbol, side="Buy", order_type="Limit", qty=".1", price="100")
    intent = OrderIntent(
        environment="demo",
        intent_id=f"intent-{symbol}",
        order_link_id=link,
        request=request,
        status=InternalOrderStatus.FILLED if filled else InternalOrderStatus.PENDING_SUBMISSION,
        created_at=NOW,
    )
    journal = TradingJournalRepository(db)
    await journal.save_intent(intent)
    cycle_id = f"tc-{link}"
    if filled:
        await journal.save_exchange_order(
            ExchangeOrder(
                environment="demo",
                order_id=f"exchange-{symbol}",
                order_link_id=link,
                symbol=symbol,
                side="Buy",
                order_type="Limit",
                qty=".1",
                price="100",
                filled_qty=".1",
                avg_fill_price="100",
                status="FILLED",
                exchange_status="Filled",
                created_at=NOW,
                updated_at=NOW,
            )
        )
        fill = Fill(
            environment="demo",
            exec_id=f"fill-{symbol}",
            order_id=f"exchange-{symbol}",
            order_link_id=link,
            symbol=symbol,
            side="Buy",
            price="100",
            qty=".1",
            fee="0",
            fee_asset="USDT",
            exchange_time=NOW,
            observed_at=NOW,
        )
        await journal.append_fills([fill])
        await journal.save_trade_cycle(
            TradeCycle(
                environment="demo",
                trade_cycle_id=cycle_id,
                symbol=symbol,
                side="Buy",
                entry_fill_ids=[fill.exec_id],
                exit_fill_ids=[],
                fees_total="0",
                status="OPEN",
                opened_at=NOW,
            )
        )
    iteration = AutopilotIteration(
        iteration_id=f"iteration-{symbol}",
        idempotency_key=key,
        run_id="dual-run",
        symbol=symbol,
        scheduled_at=NOW,
        created_at=NOW,
        updated_at=NOW,
        status="monitoring" if filled else "submitting",
        action="buy",
        order_intent_id=intent.intent_id,
        trade_cycle_id=cycle_id if filled else None,
        metadata={
            "source": "scalp_v1",
            "market_source": "bybit_public",
            "signal_id": f"iteration-{symbol}",
        },
    )
    row = AutopilotIterationRecord(
        **iteration.model_dump(exclude={"metadata"}), audit_metadata=iteration.metadata
    )
    db.add(row)
    await db.commit()
    return SimpleNamespace(
        intent=intent, row=row, iteration_id=iteration.iteration_id, cycle_id=cycle_id
    )


@pytest_asyncio.fixture
async def dual(db_session, session_factory):
    config = {
        "symbol": "ETHUSDT",
        "symbols": ["BTCUSDT", "ETHUSDT"],
        "signal_mode": "scalp_demo",
        "max_positions": 2,
        "max_price_deviation_percent": ".1",
        "scalp": {
            "max_book_age_seconds": 3,
            "max_spread_bps": "3",
            "min_net_target_bps": "8",
            "exit_slippage_bps": "1",
        },
    }
    config_hash = autopilot_configuration_hash(config, "scalp_v1")
    control = AutopilotControl(
        enabled=True,
        status="running",
        run_id="dual-run",
        started_at=NOW,
        configuration=config,
        configuration_hash=config_hash,
    )
    control_row = AutopilotControlRecord(**control.model_dump())
    db_session.add_all(
        [
            control_row,
            TradingControlRecord(environment="demo", entries_paused=False, updated_at=NOW),
        ]
    )
    await db_session.commit()
    owner = await seed_pair(db_session)
    return SimpleNamespace(
        db=db_session,
        sessions=session_factory,
        owner=owner,
        control=control_row,
        config_hash=config_hash,
    )


def command_for(owner, kind="exit"):
    return manual_exit_command_id("demo", f"autopilot-{kind}:{owner.iteration_id}")


def exit_intent(owner, kind="exit"):
    command = command_for(owner, kind)
    request = SpotOrderRequest(
        symbol=owner.intent.request.symbol,
        side="Sell",
        order_type="Market",
        qty=".1",
        order_filter="tpslOrder" if kind == "protection" else "Order",
        trigger_price="99" if kind == "protection" else None,
    )
    return OrderIntent(
        environment="demo",
        intent_id=f"exit-{kind}",
        order_link_id=order_link_id_for(f"{command}:{owner.cycle_id}"),
        request=request,
        status="PENDING_SUBMISSION",
        created_at=NOW,
    )


async def allocate(dual, kind="exit"):
    owner = dual.owner
    command = command_for(owner, kind)
    repository = ManualExitRepository(dual.db, "demo")
    await repository.begin_command(
        command, limit=1, actor="autopilot", now=NOW, cycle_id=owner.cycle_id
    )
    journal = ExitQueuedTradingJournal(
        dual.db,
        cycle_id=owner.cycle_id,
        command_id=command,
        environment="demo",
        quantity_step=Decimal(".0001"),
    )
    intent = exit_intent(owner, kind)
    assert await journal.proves_owned_exit(intent.request)
    await journal.save_intent(intent)
    assert await journal.may_dispatch(intent)
    await dual.db.rollback()
    return intent


@pytest.mark.parametrize("kind", ["exit", "protection"])
@pytest.mark.parametrize("peer_filled", [False, True])
async def test_owned_dual_exit_dispatches_while_other_pair_entries_remain_enabled(
    dual, kind, peer_filled
):
    await seed_pair(dual.db, "ETHUSDT", filled=peer_filled)
    intent = await allocate(dual, kind)
    pause = await dual.db.get(TradingControlRecord, "demo")
    assert pause.entries_paused is False
    allocation = await dual.db.get(ManualExitAllocationRecord, intent.intent_id)
    assert allocation.active and allocation.cycle_id == dual.owner.cycle_id
    assert (
        await dual.db.scalar(
            select(OrderIntentRecord.symbol).where(
                OrderIntentRecord.intent_id == allocation.intent_id
            )
        )
        == "BTCUSDT"
    )


@pytest.mark.parametrize(
    "mutation",
    [
        "manual_actor",
        "forged_command",
        "wrong_cycle",
        "old_run",
        "nonmonitoring",
        "wrong_entry",
        "foreign_symbol",
        "single_pair",
        "shadow",
        "bad_hash",
        "forged_source",
    ],
)
async def test_dual_exit_without_exact_frozen_monitoring_provenance_is_rejected(dual, mutation):
    actor = "autopilot"
    command = command_for(dual.owner)
    cycle = dual.owner.cycle_id
    if mutation == "manual_actor":
        actor = "operator"
    elif mutation == "forged_command":
        command = manual_exit_command_id("demo", "manual-anything")
    elif mutation == "wrong_cycle":
        cycle = "tc-foreign"
    elif mutation == "old_run":
        dual.owner.row.run_id = "old-run"
    elif mutation == "nonmonitoring":
        dual.owner.row.status = "submitting"
    elif mutation == "wrong_entry":
        dual.owner.row.order_intent_id = None
    elif mutation == "forged_source":
        dual.owner.row.audit_metadata = {"source": "forged"}
    else:
        config = dict(dual.control.configuration)
        if mutation == "foreign_symbol":
            config["symbols"] = ["BTCUSDT", "DOGEUSDT"]
        elif mutation == "single_pair":
            config["symbols"] = []
        elif mutation == "shadow":
            config["signal_mode"] = "scalp_shadow"
        dual.control.configuration = config
        dual.control.configuration_hash = (
            "f" * 64 if mutation == "bad_hash" else autopilot_configuration_hash(config, "scalp_v1")
        )
    await dual.db.commit()
    with pytest.raises(DomainValidationError, match="Pause entries"):
        await ManualExitRepository(dual.db, "demo").begin_command(
            command, limit=1, actor=actor, now=NOW, cycle_id=cycle
        )
    assert await dual.db.scalar(select(ManualExitCommandRecord.command_id)) is None


async def test_stopping_control_does_not_disable_current_owned_dual_exit(dual):
    dual.control.enabled, dual.control.status = False, "stopped"
    await dual.db.commit()
    await allocate(dual)


async def test_manual_exit_still_requires_global_pause_and_legacy_pause_works(dual):
    repository = ManualExitRepository(dual.db, "demo")
    command = manual_exit_command_id("demo", "ordinary-manual")
    with pytest.raises(DomainValidationError, match="Pause entries"):
        await repository.begin_command(
            command, limit=1, actor="operator", now=NOW, cycle_id=dual.owner.cycle_id
        )
    pause = await dual.db.get(TradingControlRecord, "demo")
    pause.entries_paused = True
    await dual.db.commit()
    result = await repository.begin_command(
        command, limit=1, actor="operator", now=NOW, cycle_id=dual.owner.cycle_id
    )
    assert result.cycle_ids == [dual.owner.cycle_id]


@pytest.mark.parametrize("kind", ["exit", "protection"])
async def test_first_filled_null_cycle_link_is_proven_from_exact_owned_cycle(dual, kind):
    dual.owner.row.trade_cycle_id = None
    await dual.db.commit()
    intent = await allocate(dual, kind)
    iteration = await dual.db.get(AutopilotIterationRecord, dual.owner.iteration_id)
    pause = await dual.db.get(TradingControlRecord, "demo")
    assert iteration.trade_cycle_id is None and pause.entries_paused is False
    allocation = await dual.db.get(ManualExitAllocationRecord, intent.intent_id)
    assert allocation.cycle_id == dual.owner.cycle_id


@pytest.mark.parametrize(
    "mutation", ["conflicting_cycle", "wrong_derived_cycle", "foreign_fill", "missing_fill"]
)
async def test_first_cycle_association_never_overrides_conflicting_or_foreign_facts(dual, mutation):
    owner = dual.owner
    owner.row.trade_cycle_id = None
    cycle_id = owner.cycle_id
    if mutation == "conflicting_cycle":
        peer = await seed_pair(dual.db, "ETHUSDT")
        peer.row.trade_cycle_id = None
        await dual.db.commit()
        owner.row.trade_cycle_id = peer.cycle_id
    elif mutation == "wrong_derived_cycle":
        owner.row.idempotency_key = "another-derived-entry"
    elif mutation == "foreign_fill":
        fill = await dual.db.get(FillRecord, "fill-BTCUSDT")
        fill.symbol = "ETHUSDT"
    else:
        cycle = await dual.db.get(TradeCycleRecord, cycle_id)
        cycle.entry_fill_ids = ["missing-execution"]
    await dual.db.commit()
    with pytest.raises(DomainValidationError, match="Pause entries"):
        await ManualExitRepository(dual.db, "demo").begin_command(
            command_for(owner), limit=1, actor="autopilot", now=NOW, cycle_id=cycle_id
        )
    assert await dual.db.scalar(select(ManualExitCommandRecord.command_id)) is None


@pytest.mark.parametrize("mutation", ["unknown", "manual_peer", "different_run"])
async def test_peer_exemption_does_not_hide_unverified_or_unknown_entries(dual, mutation):
    peer = await seed_pair(dual.db, "ETHUSDT", filled=False)
    if mutation == "unknown":
        row = await dual.db.get(OrderIntentRecord, peer.intent.intent_id)
        row.status = "UNKNOWN_SUBMISSION"
    elif mutation == "manual_peer":
        peer.row.audit_metadata = {}
    else:
        peer.row.run_id = "foreign-run"
    await dual.db.commit()
    command = command_for(dual.owner)
    repository = ManualExitRepository(dual.db, "demo")
    await repository.begin_command(
        command, limit=1, actor="autopilot", now=NOW, cycle_id=dual.owner.cycle_id
    )
    facts = await repository.facts(dual.owner.cycle_id)
    expected = "SUBMISSION_UNKNOWN" if mutation == "unknown" else "ENTRY_PENDING"
    assert await repository.conflict(facts) == expected


async def test_dual_provenance_is_rechecked_before_allocated_dispatch(dual):
    intent = await allocate(dual)
    dual.owner.row = await dual.db.get(AutopilotIterationRecord, dual.owner.iteration_id)
    dual.owner.row.status = "completed"
    await dual.db.commit()
    journal = ExitQueuedTradingJournal(dual.db, environment="demo")
    assert not await journal.may_dispatch(intent)
    assert not await journal.proves_owned_exit(
        intent.request.model_copy(update={"order_link_id": intent.order_link_id})
    )


async def test_concurrent_exit_and_protection_reserve_only_one_allocation(dual):
    owner = dual.owner
    for kind in ("exit", "protection"):
        await ManualExitRepository(dual.db, "demo").begin_command(
            command_for(owner, kind), limit=1, actor="autopilot", now=NOW, cycle_id=owner.cycle_id
        )

    async def reserve(kind):
        async with dual.sessions() as db:
            journal = ExitQueuedTradingJournal(
                db,
                cycle_id=owner.cycle_id,
                command_id=command_for(owner, kind),
                environment="demo",
                quantity_step=Decimal(".0001"),
            )
            await journal.save_intent(exit_intent(owner, kind))
            return kind

    results = await asyncio.gather(reserve("exit"), reserve("protection"), return_exceptions=True)
    assert sum(isinstance(result, str) for result in results) == 1
    errors = [result for result in results if isinstance(result, Exception)]
    assert len(errors) == 1 and isinstance(errors[0], DomainValidationError)
    assert "EXIT_ALREADY_PENDING" in str(errors[0])
    assert len(list(await dual.db.scalars(select(ManualExitAllocationRecord.intent_id)))) == 1


def peer_scalp_request(symbol="ETHUSDT"):
    return SpotOrderRequest(
        symbol=symbol,
        side="Buy",
        order_type="Limit",
        time_in_force="IOC",
        qty=".1",
        price="100",
        admission_guard=OrderAdmissionGuard(
            source="scalp_v1",
            signal_id="new-peer",
            valid_until=NOW + timedelta(seconds=10),
            entry_price="100",
            stop_loss="99.8",
            take_profit="100.4",
            max_price_deviation_percent=".1",
        ),
    )


async def seed_peer_signal(
    dual,
    *,
    symbol="ETHUSDT",
    strategy=None,
    decision_strategy=None,
    decision_action="buy",
    observation_only=False,
    signal_mode="scalp_demo",
):
    request = peer_scalp_request(symbol)
    decision = {"valid_until": (NOW + timedelta(seconds=10)).isoformat()}
    metadata = {"source": "scalp_v1", "signal_id": "new-peer", "market_source": "bybit_public"}
    if strategy is not None:
        decision.update(strategy=decision_strategy or strategy, action=decision_action)
        metadata.update(
            strategy=strategy, observation_only=observation_only, signal_mode=signal_mode
        )
    iteration = AutopilotIteration(
        iteration_id="new-peer",
        idempotency_key="new-peer-entry",
        run_id="dual-run",
        symbol=symbol,
        scheduled_at=NOW,
        created_at=NOW,
        updated_at=NOW,
        status="submitting",
        action="buy",
        decision=decision,
        proposal=request.model_dump(mode="json"),
        metadata=metadata,
    )
    dual.db.add(
        AutopilotIterationRecord(
            **iteration.model_dump(exclude={"metadata"}), audit_metadata=iteration.metadata
        )
    )
    await dual.db.commit()
    return OrderIntent(
        intent_id="new-peer-intent",
        environment="demo",
        order_link_id=order_link_id_for(iteration.idempotency_key),
        request=request,
        status="PENDING_SUBMISSION",
        created_at=NOW,
    )


async def test_owned_allocation_on_other_pair_does_not_block_proven_scalp_entry(dual):
    await allocate(dual, "protection")
    intent = await seed_peer_signal(dual)
    journal = ExitQueuedTradingJournal(dual.db, environment="demo")
    journal.expected_autopilot_configuration_hash = dual.config_hash
    await journal.save_intent(intent)
    assert await journal.may_dispatch(intent)
    await dual.db.rollback()
    assert (
        await journal.get_order_journal(intent.order_link_id)
    ).intent.status == InternalOrderStatus.PENDING_SUBMISSION


async def set_hourly_picks(dual, picks, *, watch_symbols=SCALP_SYMBOLS, strategy_mode="selected"):
    config = {
        **dual.control.configuration,
        "selection_mode": "llm",
        "hour_strategy_mode": strategy_mode,
        "watch_symbols": list(watch_symbols),
        "hour_selection": {"picks": picks, "model_status": "success"},
    }
    dual.control.configuration, dual.control.configuration_hash = (
        config,
        autopilot_configuration_hash(config, "scalp_v1"),
    )
    await dual.db.commit()
    return dual.control.configuration_hash


@pytest.mark.parametrize("symbol", ["SOLUSDT", "XRPUSDT", "ADAUSDT", "LINKUSDT"])
async def test_hourly_chosen_pair_proves_the_exact_persisted_strategy(dual, symbol):
    fingerprint = await set_hourly_picks(dual, [{"symbol": symbol, "strategy": "rebound"}])
    intent = await seed_peer_signal(dual, symbol=symbol, strategy="rebound")
    journal = TradingJournalRepository(dual.db)
    journal.expected_autopilot_configuration_hash = fingerprint
    request = intent.request.model_copy(update={"order_link_id": intent.order_link_id})
    assert await journal.scalp_signal_proven(request)


@pytest.mark.parametrize("strategy_mode,allowed", [("selected", False), ("both", True)])
async def test_hourly_admission_uses_frozen_strategy_mode(dual, strategy_mode, allowed):
    fingerprint = await set_hourly_picks(
        dual, [{"symbol": "XRPUSDT", "strategy": "impulse"}], strategy_mode=strategy_mode
    )
    intent = await seed_peer_signal(dual, symbol="XRPUSDT", strategy="rebound")
    journal = TradingJournalRepository(dual.db)
    journal.expected_autopilot_configuration_hash = fingerprint
    request = intent.request.model_copy(update={"order_link_id": intent.order_link_id})
    assert await journal.scalp_signal_proven(request) is allowed


@pytest.mark.parametrize(
    "model_status,expected",
    [("success", True), ("provider_error", False)],
)
async def test_hourly_ranking_requires_a_successful_empty_model_choice(
    dual, model_status, expected
):
    await set_hourly_picks(dual, [])
    config = dual.control.configuration | {
        "rank_fallback_on_abstain": True,
        "hour_selection": {
            "picks": [],
            "ranking": [{"symbol": "SOLUSDT", "strategy": "rebound"}],
            "model_status": model_status,
            "reason": "abstain" if expected else "model_error",
        },
    }
    fingerprint = autopilot_configuration_hash(config, "scalp_v1")
    dual.control.configuration, dual.control.configuration_hash = config, fingerprint
    await dual.db.commit()
    intent = await seed_peer_signal(dual, symbol="SOLUSDT", strategy="rebound")
    journal = TradingJournalRepository(dual.db)
    journal.expected_autopilot_configuration_hash = fingerprint
    request = intent.request.model_copy(update={"order_link_id": intent.order_link_id})
    assert await journal.scalp_signal_proven(request) is expected


@pytest.mark.parametrize(
    "mutation",
    [
        "unselected",
        "unwatched",
        "empty-picks",
        "invalid-pick",
        "observe-only",
        "wrong-strategy",
        "wrong-decision",
        "shadow-metadata",
    ],
)
async def test_hourly_entry_fails_closed_on_missing_selection_or_decision_proof(dual, mutation):
    picks = [{"symbol": "SOLUSDT", "strategy": "rebound"}]
    watch = SCALP_SYMBOLS
    if mutation == "unselected":
        picks = [{"symbol": "BTCUSDT", "strategy": "rebound"}]
    elif mutation == "unwatched":
        watch = tuple(symbol for symbol in watch if symbol != "SOLUSDT")
    elif mutation == "empty-picks":
        picks = []
    elif mutation == "invalid-pick":
        picks[0]["strategy"] = "observe"
    fingerprint = await set_hourly_picks(dual, picks, watch_symbols=watch)
    intent = await seed_peer_signal(
        dual,
        symbol="SOLUSDT",
        strategy="rebound",
        decision_strategy="impulse" if mutation == "wrong-strategy" else None,
        decision_action="no_trade" if mutation == "wrong-decision" else "buy",
        observation_only=mutation == "observe-only",
        signal_mode="scalp_shadow" if mutation == "shadow-metadata" else "scalp_demo",
    )
    journal = TradingJournalRepository(dual.db)
    journal.expected_autopilot_configuration_hash = fingerprint
    request = intent.request.model_copy(update={"order_link_id": intent.order_link_id})
    assert not await journal.scalp_signal_proven(request)


async def test_owned_hourly_allocation_does_not_block_chosen_other_pair_scalp_entry(dual):
    fingerprint = await set_hourly_picks(
        dual,
        [
            {"symbol": "BTCUSDT", "strategy": "impulse"},
            {"symbol": "SOLUSDT", "strategy": "rebound"},
        ],
    )
    await allocate(dual, "protection")
    intent = await seed_peer_signal(dual, symbol="SOLUSDT", strategy="rebound")
    journal = ExitQueuedTradingJournal(dual.db, environment="demo")
    journal.expected_autopilot_configuration_hash = fingerprint
    await journal.save_intent(intent)
    assert await journal.may_dispatch(intent)


@pytest.mark.parametrize("mutation", ["plain_buy", "unknown_allocation", "manual_command"])
async def test_active_allocation_entry_exemption_requires_both_proven_pairs(dual, mutation):
    allocated = await allocate(dual, "protection")
    intent = await seed_peer_signal(dual)
    if mutation == "plain_buy":
        intent = intent.model_copy(
            update={"request": intent.request.model_copy(update={"admission_guard": None})}
        )
    elif mutation == "unknown_allocation":
        row = await dual.db.get(OrderIntentRecord, allocated.intent_id)
        row.status = "UNKNOWN_SUBMISSION"
    else:
        command = await dual.db.get(ManualExitCommandRecord, command_for(dual.owner, "protection"))
        command.actor = "operator"
    await dual.db.commit()
    journal = ExitQueuedTradingJournal(dual.db, environment="demo")
    journal.expected_autopilot_configuration_hash = dual.config_hash
    with pytest.raises(DomainValidationError, match="manual exit is already pending"):
        await journal.save_intent(intent)
    assert await journal.get_order_journal(intent.order_link_id) is None
