"""PostgreSQL coverage for strategy journal identities and operator projections."""

import asyncio
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace

from src.dependencies.strategies import _DISABLED_CATALOG
from src.domain.strategies.contracts import StrategyEvaluation, StrategyStatus
from src.infrastructure.persistence.repositories.strategy_evaluations import (
    StrategyEvaluationRepository,
)
from src.services import strategy_monitor
from src.services.strategy_monitor import StrategyMonitor

NOW = datetime(2026, 12, 29, 12, tzinfo=UTC)
HASH = "a" * 64


def _monitor(session_factory, catalog=_DISABLED_CATALOG, autopilot=None):
    return StrategyMonitor(
        session_factory,
        catalog,
        autopilot,
        repository=StrategyEvaluationRepository,
        utc_now=lambda: NOW,
    )


def evaluation(*, status: StrategyStatus = StrategyStatus.REJECTED, **extra) -> StrategyEvaluation:
    return StrategyEvaluation.model_validate(
        {
            "strategy_id": "microtrend",
            "symbol": "ETHUSDT",
            "evaluated_at": NOW - timedelta(seconds=1),
            "status": status,
            "reason_codes": ("spread_too_wide",),
            "features": {"spread_bps": Decimal("0.1234567890123456789")},
            **extra,
        }
    )


async def test_retry_concurrent_append_and_rollback(db_session, session_factory):
    async def write():
        async with session_factory() as session, session.begin():
            return await StrategyEvaluationRepository(session).append(
                evaluation(),
                event_key="bar:1",
                config_hash=HASH,
                data_source="bybit-v1",
            )

    assert sum(await asyncio.gather(*(write() for _ in range(6)))) == 1
    async with session_factory() as session:
        repo = StrategyEvaluationRepository(session)
        assert await repo.append(
            evaluation(),
            event_key="rollback",
            config_hash=HASH,
            data_source="bybit-v1",
        )
        await session.rollback()
        assert len(await repo.history(limit=5)) == 1


async def test_live_cursor_does_not_skip_an_inflight_append(db_session, session_factory):
    pending = asyncio.Event()

    async def write_second():
        async with session_factory() as session, session.begin():
            await session.connection()
            pending.set()
            return await StrategyEvaluationRepository(session).append(
                evaluation(),
                event_key="second",
                config_hash=HASH,
                data_source="bybit-v1",
            )

    monitor = _monitor(session_factory)
    cursor = await monitor.feed_cursor()
    async with session_factory() as session, session.begin():
        assert await StrategyEvaluationRepository(session).append(
            evaluation(),
            event_key="first",
            config_hash=HASH,
            data_source="bybit-v1",
        )
        second = asyncio.create_task(write_second())
        try:
            await asyncio.wait_for(pending.wait(), timeout=5)
            completed, _ = await asyncio.wait({second}, timeout=0.25)
            assert not completed
            assert await monitor.feed(cursor, 100) == []
        except BaseException:
            second.cancel()
            await asyncio.gather(second, return_exceptions=True)
            raise

    assert await asyncio.wait_for(second, timeout=5)
    assert [item.event_key for item in await monitor.feed(cursor, 100)] == ["first", "second"]


async def test_replay_completion_and_delivery_keep_original_signal_and_first_stage_time(db_session):
    repo = StrategyEvaluationRepository(db_session)
    original = evaluation(status=StrategyStatus.READY, setup_id="confirmed")
    keys = [(original.strategy_id, "ready:confirmed")]
    assert await repo.append(
        original,
        event_key=keys[0][1],
        config_hash=HASH,
        data_source="bybit_spot_v1",
        metadata={"replay": {"replayable": False, "reason": "capture_pending"}, "delivery": {}},
    )
    written = {"replayable": True, "archive": "ready.sqlite3", "sha256": HASH}
    await repo.annotate(original.symbol, HASH, keys, replay=written)
    await repo.annotate(original.symbol, HASH, keys, replay={"replayable": False})
    await repo.annotate(original.symbol, HASH, keys, delivery={"published_at": NOW})
    await repo.annotate(
        original.symbol,
        HASH,
        keys,
        delivery={
            "read_at": NOW + timedelta(milliseconds=10),
            "published_at": NOW + timedelta(seconds=1),
        },
    )
    (row,) = await repo.history(limit=1)
    assert row.evaluation == original.model_dump(mode="json")
    assert row.provenance["replay"] == written
    assert datetime.fromisoformat(row.provenance["delivery"]["published_at"]) == NOW
    assert datetime.fromisoformat(row.provenance["delivery"]["read_at"]) == NOW + timedelta(
        milliseconds=10
    )


async def test_history_matrix_and_metrics_use_committed_structured_decisions(
    db_session, session_factory
):
    catalog = _DISABLED_CATALOG.model_copy(
        update={
            "config_hash": HASH,
            "shadow_all_pairs": True,
            "strategies": tuple(
                item.model_copy(update={"enabled": item.strategy_id == "microtrend"})
                for item in _DISABLED_CATALOG.strategies
            ),
        }
    )
    async with session_factory() as session, session.begin():
        repo = StrategyEvaluationRepository(session)
        assert await repo.append(
            evaluation(status=StrategyStatus.CANDIDATE, evaluated_at=NOW - timedelta(seconds=3)),
            event_key="bar:1",
            config_hash=HASH,
            data_source="bybit-v1",
            metadata={"feature_latency_ms": 4, "diagnostics": {"setup_found": True}},
        )
        assert await repo.append(
            evaluation(),
            event_key="bar:2",
            config_hash=HASH,
            data_source="bybit-v1",
            shadow_all_pairs=True,
            metadata={
                "data_asof": NOW - timedelta(seconds=2),
                "internal_input": "not public",
                "diagnostics": {
                    "microstructure_confirmed": False,
                    "stage_reason_codes": {"microstructure_confirmed": "spread_too_wide"},
                },
            },
        )
        assert await repo.append(
            evaluation(status=StrategyStatus.READY, evaluated_at=NOW),
            event_key="bar:2",
            config_hash="b" * 64,
            data_source="bybit-v1",
        )
    monitor = _monitor(session_factory, catalog)
    matrix = await monitor.matrix()
    assert len(matrix.cells) == 48
    cells = {(cell.symbol, cell.strategy_id): cell for cell in matrix.cells}
    assert cells["ETHUSDT", "microtrend"].status == "BLOCKED"
    assert cells["ETHUSDT", "microtrend"].shadow_all_pairs
    assert cells["ETHUSDT", "microtrend"].reason_codes == ("spread_too_wide",)
    assert cells["ETHUSDT", "impulse"].status is None
    assert cells["ETHUSDT", "pullback"].status == "OFF"

    first = await monitor.history(
        limit=1, symbol="ETHUSDT", strategy_id="microtrend", status=None, before_id=None
    )
    assert first.next_before_id == first.items[0].id
    second = await monitor.history(
        limit=1,
        symbol="ETHUSDT",
        strategy_id="microtrend",
        status=None,
        before_id=first.next_before_id,
    )
    item = second.items[0]
    assert item.status == StrategyStatus.REJECTED
    assert item.model_dump(mode="json")["features"]["spread_bps"] == "0.1234567890123456789"
    assert item.provenance.data_asof == NOW - timedelta(seconds=2)
    assert "internal_input" not in item.provenance.model_dump()
    assert [entry.status for entry in await monitor.feed(item.id, 100)] == [StrategyStatus.READY]

    metrics = await monitor.metrics(window="24h", symbol="ETHUSDT", strategy_id="microtrend")
    (row,) = metrics.rows
    assert (row.evaluation_count, row.candidate_count, row.ready_count) == (3, 1, 1)
    assert row.blocked_by_reason == {"spread_too_wide": 1}
    assert row.p95_feature_latency == 4
    assert row.net_pnl is None
    assert row.stages["microstructure_confirmed"].main_reason == "spread_too_wide"


async def test_realised_metrics_use_trade_ids_and_merge_overlapping_holding_windows(
    db_session,
    session_factory,
):
    async with session_factory() as session, session.begin():
        repo = StrategyEvaluationRepository(session)
        for index, (pnl, opened, closed) in enumerate(((6, 25, 10), (-4, 20, 5))):
            provenance = {
                "trade_id": f"trade-{index}",
                "net_pnl": pnl,
                "entry_filled_at": NOW - timedelta(minutes=opened),
                "closed_at": NOW - timedelta(minutes=closed),
            }
            for retry in range(2):
                await repo.append(
                    evaluation(evaluated_at=NOW - timedelta(minutes=closed, seconds=retry)),
                    event_key=f"closed-{index}-{retry}",
                    config_hash=HASH,
                    data_source="fixture",
                    metadata=provenance,
                )
    monitor = _monitor(session_factory)
    metrics = await monitor.metrics(window="1h", symbol="ETHUSDT", strategy_id="microtrend")
    (row,) = metrics.rows
    assert row.trades_count == 2
    assert row.net_pnl == Decimal(2)
    assert row.max_drawdown == Decimal(4)
    assert row.time_in_market == 1 / 3


async def test_window_counts_and_stage_reasons_survive_a_saturated_sample(
    db_session,
    session_factory,
    monkeypatch,
):
    monkeypatch.setattr(strategy_monitor, "_SAMPLE_LIMIT", 2)

    def book(status, seconds_ago, reasons):
        return evaluation(
            strategy_id="orderbook_imbalance",
            symbol="SOLUSDT",
            status=status,
            evaluated_at=NOW - timedelta(seconds=seconds_ago),
            reason_codes=reasons,
        )

    async with session_factory() as session, session.begin():
        repo = StrategyEvaluationRepository(session)
        ready = {
            "signal_id": "signal-1",
            "trade_id": "trade-1",
            "diagnostics": {"selected_by_llm": True},
        }
        entries = [
            (book(StrategyStatus.READY, 55, ("BOOK_PRESSURE_CONFIRMED",)), ready),
            (book(StrategyStatus.READY, 50, ("BOOK_PRESSURE_CONFIRMED",)), ready),
            (book(StrategyStatus.CANDIDATE, 45, ("BREAKOUT_SEEN",)), {}),
            (
                book(
                    StrategyStatus.REJECTED,
                    2,
                    ("BOOK_PRESSURE_CONFIRMED", "RAW_REASON", "RAW_REASON"),
                ),
                {
                    "feature_latency_ms": 4,
                    "diagnostics": {
                        "microstructure_confirmed": False,
                        "stage_reason_codes": {"microstructure_confirmed": "STAGE_REASON"},
                    },
                },
            ),
            (
                book(StrategyStatus.REJECTED, 1, ("BOOK_PRESSURE_CONFIRMED", "OTHER_REASON")),
                {
                    "feature_latency_ms": 9,
                    "diagnostics": {
                        "microstructure_confirmed": False,
                        "stage_reason_codes": {"microstructure_confirmed": "STAGE_REASON"},
                    },
                },
            ),
            (
                evaluation(
                    status=StrategyStatus.READY,
                    evaluated_at=NOW - timedelta(seconds=60),
                    reason_codes=("PATTERN_READY",),
                ),
                {"signal_id": "signal-2", "diagnostics": {"selected_by_llm": False}},
            ),
            (
                evaluation(
                    evaluated_at=NOW - timedelta(seconds=30),
                    reason_codes=("RETEST_CONFIRMED", "FALLBACK_REASON"),
                ),
                {
                    "feature_latency_ms": 15,
                    "diagnostics": {
                        "risk_allowed": False,
                        "stage_reason_codes": {"risk_allowed": "PATTERN_READY"},
                    },
                },
            ),
        ]
        for index, (decision, metadata) in enumerate(entries):
            await repo.append(
                decision,
                event_key=str(index),
                config_hash=HASH,
                data_source="fixture",
                metadata=metadata,
            )

    monitor = _monitor(session_factory)
    result = await monitor.metrics(window="1h", symbol=None, strategy_id=None)
    assert result.sample_truncated
    assert result.since == NOW - timedelta(hours=1)
    assert result.sample_since == NOW - timedelta(seconds=2)
    rows = {item.strategy_id: item for item in result.rows}

    l2 = rows["orderbook_imbalance"]
    assert (
        l2.evaluation_count,
        l2.sample_evaluation_count,
        l2.ready_count,
        l2.candidate_count,
    ) == (5, 2, 2, 1)
    assert (l2.signal_count, l2.trades_count, l2.signals_per_hour, l2.selector_coverage) == (
        1,
        1,
        1,
        0.4,
    )
    assert l2.blocked_by_reason == {"RAW_REASON": 1, "OTHER_REASON": 1}
    assert l2.stages["selected_by_llm"].passed == 2
    assert l2.stages["microstructure_confirmed"].main_reason == "STAGE_REASON"
    assert l2.p95_feature_latency == 9

    early = rows["microtrend"]
    assert (
        early.evaluation_count,
        early.sample_evaluation_count,
        early.ready_count,
        early.signal_count,
    ) == (2, 0, 1, 1)
    assert early.p95_feature_latency is None
    assert early.selector_coverage == 0.5
    assert early.blocked_by_reason == {"FALLBACK_REASON": 1}
    assert early.stages["risk_allowed"].main_reason == "FALLBACK_REASON"
    assert early.stages["selected_by_llm"].main_reason is None

    filtered = await monitor.metrics(window="1h", symbol="ETHUSDT", strategy_id="microtrend")
    assert not filtered.sample_truncated
    assert filtered.sample_since == filtered.since
    assert filtered.rows[0].p95_feature_latency == 15


async def test_legacy_observations_share_history_and_yield_to_active_autopilot(
    db_session,
    session_factory,
):
    catalog = _DISABLED_CATALOG.model_copy(
        update={
            "config_hash": HASH,
            "strategies": tuple(
                item.model_copy(update={"shadow_enabled": item.strategy_id == "impulse"})
                for item in _DISABLED_CATALOG.strategies
            ),
        }
    )
    async with session_factory() as session, session.begin():
        await StrategyEvaluationRepository(session).append(
            evaluation(strategy_id="impulse", reason_codes=("LEGACY_NO_SIGNAL",)),
            event_key="minute-1",
            config_hash=HASH,
            data_source="bybit-v1",
        )
    shadow = _monitor(session_factory, catalog)
    matrix = await shadow.matrix()
    cell = next(
        cell for cell in matrix.cells if cell.symbol == "ETHUSDT" and cell.strategy_id == "impulse"
    )
    assert cell.status == "BLOCKED" and cell.shadow
    assert cell.reason_codes == ("LEGACY_NO_SIGNAL",)
    history = await shadow.history(
        limit=1,
        symbol="ETHUSDT",
        strategy_id="impulse",
        status=StrategyStatus.REJECTED,
        before_id=None,
    )
    assert history.items[0].strategy_id == "impulse"
    stats = await shadow.metrics(window="1h", symbol="ETHUSDT", strategy_id="impulse")
    assert stats.rows[0].blocked_by_reason == {"LEGACY_NO_SIGNAL": 1}

    async def control():
        return SimpleNamespace(
            status="running",
            configuration={
                "signal_mode": "scalp_demo",
                "watch_symbols": ["ETHUSDT"],
                "symbol": "ETHUSDT",
            },
        )

    actual = SimpleNamespace(configured=True, supervision_active=True, control=control)
    live = _monitor(session_factory, catalog, actual)
    matrix = await live.matrix()
    cell = next(
        cell for cell in matrix.cells if cell.symbol == "ETHUSDT" and cell.strategy_id == "impulse"
    )
    assert cell.status == "ENABLED" and not cell.shadow
