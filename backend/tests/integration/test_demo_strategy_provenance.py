"""Verify third-window strategy entry provenance against isolated PostgreSQL journals."""

from dataclasses import replace
from datetime import timedelta

import pytest
from sqlalchemy import select
from src.db.models.autopilot import AutopilotControlRecord, AutopilotIterationRecord
from src.db.models.operations import TradingControlRecord
from src.db.models.strategy_evaluations import StrategyEvaluationRecord
from src.domain.autopilot import AutopilotControl, AutopilotIteration
from src.domain.market.models import OrderBook
from src.domain.trading.models import SpotOrderRequest
from src.infrastructure.persistence.repositories.autopilot import AutopilotRepository
from src.infrastructure.persistence.repositories.strategy_evaluations import (
    StrategyEvaluationRepository,
)
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from src.services.autopilot import AutopilotService
from src.services.trading import order_link_id_for
from tests.unit.services.test_demo_strategy_execution import NOW
from tests.unit.services.test_demo_strategy_execution import setup as setup


@pytest.mark.parametrize(
    ("strategy", "skew_ms"),
    [("pullback", 0), ("orderbook_imbalance", 0), ("orderbook_imbalance", 650)],
)
async def test_exact_ready_setup_required_for_selected_window(
    db_session,
    session_factory,
    setup,  # noqa: F811 -- shared pytest fixture
    monkeypatch,
    strategy,
    skew_ms,
):
    signal, policy, research = setup
    raw = signal.evaluation.model_copy(update={"strategy_id": strategy})
    signal = replace(signal, evaluation=raw)
    exchange_as_of = None
    book_exchange_at = signal.signal_at
    book_received_at = NOW
    if skew_ms:
        skew = timedelta(milliseconds=skew_ms)
        exchange_as_of = NOW + skew
        book_received_at = signal.signal_at
        book_exchange_at = book_received_at + skew
        signal = replace(
            signal,
            context=signal.context.model_copy(
                update={
                    "exchange_as_of": exchange_as_of,
                    "book": OrderBook(
                        symbol=raw.symbol,
                        bids=[],
                        asks=[],
                        received_at=book_received_at,
                        exchange_time=book_exchange_at,
                    ),
                }
            ),
        )
    now = NOW
    monkeypatch.setattr(
        "src.infrastructure.persistence.repositories.trading.system_utc_now", lambda: now
    )
    service = AutopilotService(
        session_factory,
        AutopilotRepository,
        None,
        None,
        policy,
        analysis_configuration_hash="unused",
        utc_now=lambda: now,
        strategy_policy=research,
    )
    started = now - timedelta(minutes=61)
    windows = []
    for index in range(3):
        boundary = started + timedelta(minutes=30 * index)
        windows.append(
            {
                "window_index": index,
                "window_status": "resolved",
                "boundary_at": boundary.isoformat(),
                "activated_at": (boundary + timedelta(seconds=1)).isoformat(),
                "model_status": "success",
                "picks": [{"symbol": policy.symbol, "strategy": raw.strategy_id}],
            }
        )
    config = service.policy() | {"selection_windows": windows, "hour_selection": windows[-1]}
    repository = AutopilotRepository(db_session)
    await repository.start(
        AutopilotControl(
            enabled=True,
            status="running",
            run_id="two-hours",
            started_at=started,
            configuration_hash=service.configuration_hash,
            configuration=config,
        )
    )
    db_session.add(TradingControlRecord(environment="demo", entries_paused=False, updated_at=now))
    await db_session.commit()
    iteration, _ = await repository.get_or_create_iteration(
        AutopilotIteration(
            iteration_id="selected",
            idempotency_key="third-window",
            run_id="two-hours",
            symbol=policy.symbol,
            scheduled_at=now,
            created_at=now,
            updated_at=now,
            metadata={"selection_window_index": 2},
        )
    )
    iteration = await service._record_watch_signal(iteration, policy, config, signal)
    assert iteration.status == "submitting"
    request = SpotOrderRequest.model_validate(iteration.proposal).model_copy(
        update={"order_link_id": order_link_id_for(iteration.idempotency_key)}
    )
    journal = TradingJournalRepository(db_session)
    journal.expected_autopilot_configuration_hash = service.configuration_hash
    assert not await journal.scalp_signal_proven(request)
    for digest in ("0" * 64, signal.config_hash):
        assert await StrategyEvaluationRepository(db_session).append(
            raw,
            event_key=f"ready:{raw.setup_id}",
            config_hash=digest,
            data_source="bybit_spot_v1",
            metadata={
                "strategy_signal_at": signal.signal_at.isoformat(),
                "book_exchange_at": book_exchange_at.isoformat(),
                "book_received_at": book_received_at.isoformat(),
                "book_exchange_as_of": exchange_as_of.isoformat() if exchange_as_of else None,
            },
        )
        await db_session.commit()
        assert await journal.scalp_signal_proven(request) == (digest == signal.config_hash)
    assert await repository.has_strategy_setup(policy.symbol, raw.strategy_id, raw.setup_id)
    persisted_signal = await db_session.scalar(
        select(StrategyEvaluationRecord).where(
            StrategyEvaluationRecord.config_hash == signal.config_hash,
            StrategyEvaluationRecord.event_key == f"ready:{raw.setup_id}",
        )
    )
    original_provenance = persisted_signal.provenance
    persisted_signal.provenance = original_provenance | {"book_exchange_at": None}
    await db_session.commit()
    assert not await journal.scalp_signal_proven(request)
    if exchange_as_of is not None:
        persisted_signal.provenance = original_provenance | {
            "book_exchange_as_of": (exchange_as_of + timedelta(seconds=1)).isoformat(),
        }
        await db_session.commit()
        assert not await journal.scalp_signal_proven(request)
    persisted_signal.provenance = original_provenance
    await db_session.commit()
    assert await journal.scalp_signal_proven(request)
    row = await db_session.get(AutopilotIterationRecord, iteration.iteration_id)
    original = row.audit_metadata
    for change in (
        {"strategy_setup_id": "unrelated"},
        {"strategy_signal_at": (signal.signal_at - timedelta(milliseconds=1)).isoformat()},
        {"selection_window_index": 1},
    ):
        row.audit_metadata = original | change
        await db_session.commit()
        assert not await journal.scalp_signal_proven(request)
    row.audit_metadata = original
    control = await db_session.get(AutopilotControlRecord, "demo")
    other = windows[-1] | {"picks": [{"symbol": policy.symbol, "strategy": "microtrend"}]}
    control.configuration = config | {
        "selection_windows": [*windows[:2], other],
        "hour_selection": other,
    }
    await db_session.commit()
    assert not await journal.scalp_signal_proven(request)
    control.configuration = config
    await db_session.commit()
    assert await journal.scalp_signal_proven(request)
    now = raw.expires_at
    assert not await journal.scalp_signal_proven(request)
