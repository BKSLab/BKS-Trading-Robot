import asyncio
from datetime import timedelta
from decimal import Decimal
from threading import Event
from unittest.mock import AsyncMock, MagicMock, Mock

import pytest
from scripts.replay_strategy_evaluation import replay
from src.core.scalping_settings import ScalpSettings
from src.core.strategy_settings import StrategyResearchSettings
from src.domain.strategies.contracts import StrategyContext, StrategyEvaluation, StrategyStatus
from src.domain.strategies.quality import gate_ready, trade_imbalance
from src.domain.strategies.registry import build_registry
from src.infrastructure.persistence.strategy_replay import StrategyReplayArchive
from src.services.demo_strategy_execution import StrategySignalWake
from src.services.strategy_evaluation import evaluate_snapshot
from src.services.strategy_microstructure import StrategyMicrostructureWindow
from src.services.strategy_observer import StrategyObserver, _diagnostics
from src.services.strategy_selector import StrategyPick, StrategySelectionAnswer, StrategySelector
from tests.unit.domain import test_orderbook_imbalance_strategy as l2_facts
from tests.unit.domain import test_scalping as facts


def _snapshot() -> StrategyContext:
    return StrategyContext(
        symbol=facts.SYMBOL,
        as_of=facts.NOW,
        candles_1m=tuple(facts.candles()),
        book=facts.book(ask=Decimal(100)),
        trades=tuple(facts.trades()),
        tick_size=Decimal("0.01"),
        taker_fee=Decimal("0.001"),
        maker_fee=Decimal("0.001"),
        instrument=facts.instrument(),
        notional=Decimal(10),
        book_continuous=True,
        trade_continuous=True,
    )


def test_cost_gate_uses_both_fees_and_ask_cost_without_double_charging_spread():
    context = _snapshot()
    signal = StrategyEvaluation(
        strategy_id="microtrend",
        symbol=context.symbol,
        evaluated_at=context.as_of,
        status="ready",
        proposed_entry="100",
        proposed_stop="99.9",
        proposed_target="100.30",
        expires_at=context.as_of + timedelta(seconds=1),
        reason_codes=("PATTERN_READY",),
    )
    costs = {
        "max_book_age": timedelta(seconds=3),
        "max_spread_bps": Decimal(8),
        "slippage_bps": Decimal(0),
        "min_net_bps": Decimal(9),
    }
    ready = gate_ready(context, signal, **costs)
    assert ready.status is StrategyStatus.READY
    assert ready.features["projected_net_bps"] == Decimal("9.9500300000")
    rejected = gate_ready(
        context, signal.model_copy(update={"proposed_target": Decimal("100.1")}), **costs
    )
    assert rejected.reason_codes[-1] == "NO_EDGE_AFTER_COSTS"
    diagnostics = _diagnostics(rejected, orderbook_only=False, selected=None)
    assert diagnostics["microstructure_confirmed"] is True
    assert diagnostics["cost_gate_passed"] is False
    assert diagnostics["stage_reason_codes"] == {"cost_gate_passed": "NO_EDGE_AFTER_COSTS"}
    stale = context.model_copy(update={"book": facts.book(context.as_of - timedelta(seconds=4))})
    diagnostics = _diagnostics(
        gate_ready(stale, signal, **costs), orderbook_only=False, selected=None
    )
    assert diagnostics["candle_confirmed"] is True
    assert diagnostics["microstructure_confirmed"] is False
    assert diagnostics["cost_gate_passed"] is None
    assert diagnostics["stage_reason_codes"] == {"microstructure_confirmed": "BOOK_STALE"}


def test_tape_uses_quote_notional_and_fences_timestamp_and_duplicate():
    context = _snapshot()
    anchor, *trades = context.trades
    values = (
        anchor,
        *trades,
        trades[0],
        trades[-1].model_copy(
            update={
                "trade_id": "future",
                "exchange_time": context.as_of + timedelta(seconds=1),
            }
        ),
    )
    assert trade_imbalance(context.model_copy(update={"trades": values}), 30) == Decimal("0.2")
    assert trade_imbalance(context.model_copy(update={"trade_continuous": False}), 30) is None


def test_exact_replay_round_trip_and_unique_capture(tmp_path):
    context = _snapshot()
    policy = StrategyResearchSettings(_env_file=None)
    legacy = ScalpSettings(_env_file=None)
    expected = evaluate_snapshot(context, policy, orderbook_only=False, legacy_policy=legacy)
    assert len(expected) == 7
    settings = policy.model_dump(mode="json", exclude={"replay_directory"})
    archive = StrategyReplayArchive(tmp_path)
    old = legacy.model_dump(mode="json")
    reference = archive.write(context, settings, False, (), expected, old)
    assert reference["replayable"]
    assert archive.write(context, settings, False, (), expected, old) == reference
    assert replay(tmp_path / reference["archive"], reference["sha256"])["status"] == "exact_match"


def test_every_registered_strategy_has_an_independent_pure_entrypoint():
    context = _snapshot()
    policy = StrategyResearchSettings(_env_file=None)
    legacy = ScalpSettings(_env_file=None)
    registry = build_registry(policy.candle, policy.orderbook, legacy)
    assert set(registry) == set(policy.active) | {"impulse", "rebound"}
    for name, strategy in registry.items():
        first = strategy.evaluate(context)
        assert first.strategy_id == name
        assert first.version == strategy.version
        assert first.model_dump(mode="json") == strategy.evaluate(context).model_dump(mode="json")


def test_observation_registry_applies_pair_overrides_without_changing_other_pairs():
    context = _snapshot()
    policy = StrategyResearchSettings(
        _env_file=None,
        markets={
            context.symbol: {
                "active": ["pullback"],
                "max_spread_bps": "2",
                "min_trade_notional_5s": "75",
            },
        },
    )
    assert tuple(
        row.strategy_id for row in evaluate_snapshot(context, policy, orderbook_only=False)
    ) == ("pullback",)
    effective = policy.for_symbol(context.symbol)
    assert effective.max_spread_bps == Decimal(2)
    assert effective.orderbook.min_trade_notional_5s == Decimal(75)
    assert policy.for_symbol("SOLUSDT") is policy


@pytest.mark.asyncio
async def test_selector_uses_activation_and_expiry_and_rejects_unoffered_strategies():
    context = _snapshot()
    clock = [context.as_of]
    reservations = []

    async def reserve(at, slot):
        reservations.append((at, slot))
        return True

    async def choose(payload):
        assert context.symbol in payload
        clock[0] += timedelta(seconds=4)
        return StrategySelectionAnswer(
            picks=(
                StrategyPick(symbol=context.symbol, strategy="microtrend"),
                StrategyPick(symbol=context.symbol, strategy="pullback"),
            )
        )

    policy = StrategyResearchSettings(_env_file=None, selector_enabled=True)
    selector = StrategySelector(policy, choose, reserve, utc_now=lambda: clock[0])
    selection = await selector.refresh({context.symbol: context}, {})
    assert selection is not None and len(reservations) == 1
    assert selection.for_symbol(context.symbol) == ("microtrend", "pullback")
    assert selector.current(context.as_of) is None
    assert selector.current(clock[0]) == selection
    assert selector.current(clock[0], signal_at=context.as_of) is None
    assert selector.current(selection.valid_until) is None

    narrowed = policy.model_copy(update={"active": ("microtrend",)})
    other = StrategySelector(narrowed, choose, reserve, utc_now=lambda: clock[0])
    assert await other.refresh({context.symbol: context}, {}) is None


def _observer(policy, symbol, utc_now, *, selector=None, capture=None, retain_signals=False):
    journal = AsyncMock()
    session = MagicMock()
    session.__aenter__.return_value = session
    collector = Mock()
    observer = StrategyObserver(
        policy,
        (symbol,),
        Mock(),
        Mock(),
        Mock(),
        AsyncMock(),
        Mock(return_value=session),
        collector,
        news=AsyncMock(),
        legacy_policy=ScalpSettings(_env_file=None),
        legacy_notional=Decimal(10),
        legacy_market=Mock(),
        journal=Mock(return_value=journal),
        selector=selector,
        capture=capture,
        retain_signals=retain_signals,
        utc_now=utc_now,
    )
    return observer, journal, collector


@pytest.mark.asyncio
async def test_observer_labels_only_candle_events_after_plan_activation():
    snapshot = _snapshot()
    policy = StrategyResearchSettings(_env_file=None, selector_enabled=True)
    selector = StrategySelector(
        policy,
        AsyncMock(
            return_value=StrategySelectionAnswer(
                picks=(StrategyPick(symbol=snapshot.symbol, strategy="microtrend"),)
            )
        ),
        AsyncMock(return_value=True),
        utc_now=lambda: snapshot.as_of,
    )
    selection = await selector.refresh({snapshot.symbol: snapshot}, {})
    assert selection is not None
    observer, journal, _ = _observer(
        policy, snapshot.symbol, lambda: snapshot.as_of, selector=selector
    )
    delayed = snapshot.model_copy(update={"as_of": snapshot.as_of + timedelta(seconds=1)})
    await observer._publish(delayed, "before-plan")
    assert journal.append.await_count == 7
    assert all(
        call.kwargs["metadata"]["selector_id"] is None for call in journal.append.await_args_list
    )

    latest = snapshot.candles_1m[-1]
    next_candle = latest.model_copy(update={"open_time": latest.open_time + timedelta(minutes=1)})
    later = delayed.model_copy(
        update={
            "as_of": delayed.as_of + timedelta(minutes=1),
            "candles_1m": (*snapshot.candles_1m, next_candle),
        }
    )
    journal.reset_mock()
    await observer._publish(later, "after-plan")
    metadata = journal.append.await_args_list[0].kwargs["metadata"]
    assert metadata["selector_id"] == selection.selection_id
    assert metadata["selection_activated_at"] == selection.activated_at.isoformat()
    assert metadata["selected"] is True

    # The book arrived after activation, but its exchange event happened before it.
    book = facts.book(snapshot.as_of).model_copy(update={"received_at": delayed.as_of})
    delayed_book = delayed.model_copy(update={"book": book, "books": (book,)})
    journal.reset_mock()
    await observer._publish(delayed_book, "before-plan-book", orderbook_only=True)
    assert journal.append.await_args.kwargs["metadata"]["selector_id"] is None


@pytest.mark.asyncio
async def test_book_observer_rejects_old_reference_and_expired_news_with_fresh_l2():
    snapshot = l2_facts._context().model_copy(update={"taker_fee": Decimal("0.0001")})
    policy = StrategyResearchSettings(_env_file=None)
    observer, journal, collector = _observer(policy, snapshot.symbol, lambda: snapshot.as_of)
    collector.snapshot.return_value = StrategyMicrostructureWindow(
        symbol=snapshot.symbol,
        as_of=snapshot.as_of,
        books=snapshot.books,
        trades=snapshot.trades,
        book_continuous=True,
        trade_continuous=True,
    )
    observer._contexts[snapshot.symbol] = snapshot
    await observer._book_tick(snapshot.symbol)
    assert journal.append.await_args.args[0].status is StrategyStatus.READY

    observer._contexts[snapshot.symbol] = snapshot.model_copy(
        update={"as_of": snapshot.as_of - timedelta(minutes=10)}
    )
    await observer._book_tick(snapshot.symbol)
    assert journal.append.await_args.args[0].reason_codes == ("STALE_REFERENCE_DATA",)

    observer._contexts[snapshot.symbol] = snapshot
    observer._news_context[snapshot.symbol] = {"valid_until": snapshot.as_of.isoformat()}
    await observer._book_tick(snapshot.symbol)
    assert journal.append.await_args.args[0].reason_codes == ("STALE_NEWS_CONTEXT",)


@pytest.mark.asyncio
async def test_book_ready_signals_with_the_same_reasons_get_distinct_replay_captures(tmp_path):
    snapshot = l2_facts._context().model_copy(update={"taker_fee": Decimal("0.0001")})
    policy = StrategyResearchSettings(_env_file=None)
    archive = StrategyReplayArchive(tmp_path)
    observer, journal, _ = _observer(
        policy, snapshot.symbol, lambda: snapshot.as_of, capture=archive.write
    )
    latest = l2_facts._book(200)
    later = snapshot.model_copy(
        update={
            "as_of": latest.received_at,
            "book": latest,
            "books": (*snapshot.books, latest),
        }
    )
    await observer._publish(snapshot, "book:1", orderbook_only=True)
    await observer._publish(later, "book:2", orderbook_only=True)
    assert journal.append.await_count == 2
    first, second = journal.append.await_args_list
    assert first.args[0].status is second.args[0].status is StrategyStatus.READY
    assert first.args[0].reason_codes == second.args[0].reason_codes
    assert first.kwargs["event_key"] != second.kwargs["event_key"]
    for call in (first, second):
        capture = call.kwargs["metadata"]["replay"]
        assert replay(tmp_path / capture["archive"], capture["sha256"])["status"] == "exact_match"


@pytest.mark.asyncio
async def test_ready_commits_and_notifies_before_slow_archive_finishes(tmp_path):
    snapshot = l2_facts._context().model_copy(update={"taker_fee": Decimal("0.0001")})
    policy = StrategyResearchSettings(_env_file=None)
    archive = StrategyReplayArchive(tmp_path)
    release = Event()
    notified = Mock(return_value=True)

    def slow_archive(*args):
        assert release.wait(5)
        return archive.write(*args)

    observer, journal, _ = _observer(
        policy, snapshot.symbol, lambda: snapshot.as_of, capture=slow_archive, retain_signals=True
    )
    observer.set_signal_listener(notified)
    observer.start()
    try:
        await asyncio.wait_for(
            observer._publish(snapshot, "book:1", orderbook_only=True), timeout=1
        )
        notified.assert_called_once_with(snapshot.symbol, "orderbook_imbalance")
        pending = journal.append.await_args.kwargs["metadata"]["replay"]
        assert pending == {"replayable": False, "reason": "capture_pending"}
        assert observer.ready_signal(snapshot.symbol, "orderbook_imbalance") is not None
        release.set()
        await asyncio.wait_for(observer._archive_queue.join(), timeout=3)
        await asyncio.wait_for(observer._delivery_queue.join(), timeout=3)
        written = next(
            call.kwargs["replay"]
            for call in journal.annotate.await_args_list
            if "replay" in call.kwargs
        )
        assert replay(tmp_path / written["archive"], written["sha256"])["status"] == "exact_match"
        assert any(
            "read_at" in call.kwargs.get("delivery", {})
            for call in journal.annotate.await_args_list
        )
    finally:
        release.set()
        await observer.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("wake_ns", [0, 5_000_000])
async def test_delivery_attributes_wake_only_to_an_already_notified_signal(monkeypatch, wake_ns):
    snapshot = l2_facts._context().model_copy(update={"taker_fee": Decimal("0.0001")})
    now = [snapshot.as_of]
    observer, journal, _ = _observer(
        StrategyResearchSettings(_env_file=None),
        snapshot.symbol,
        lambda: now[0],
        retain_signals=True,
    )
    # commit, publish, notify, first read and an expired read.
    ticks = iter((0, 1_000_000, 2_000_000, 7_000_000, 8_000_000))
    monkeypatch.setattr("src.services.strategy_observer.monotonic_ns", lambda: next(ticks))
    observer.set_signal_listener(Mock(return_value=True))
    observer.start()
    try:
        await observer._publish(snapshot, "book:1", orderbook_only=True)
        # A local wall clock adjustment must not affect in-process duration measurements.
        now[0] -= timedelta(milliseconds=10)
        wake = StrategySignalWake(now[0], wake_ns)
        signal = observer.ready_signal(snapshot.symbol, "orderbook_imbalance", wake=wake)
        assert signal is not None
        now[0] = signal.evaluation.expires_at
        assert observer.ready_signal(snapshot.symbol, "orderbook_imbalance") is None
        await asyncio.wait_for(observer._delivery_queue.join(), timeout=3)
        publication, read, invalidation = (
            call.kwargs["delivery"]
            for call in journal.annotate.await_args_list
            if call.kwargs.get("delivery")
        )
        assert publication["commit_to_publish_ms"] == 1
        assert publication["notified_at"] == snapshot.as_of.isoformat()
        assert read["commit_to_read_ms"] == 7
        assert read["publish_to_read_ms"] == 6
        assert read["read_remaining_ms"] > 0
        if wake_ns:
            assert read["wake_at"] == wake.at.isoformat()
            assert read["publish_to_wake_ms"] == 4
            assert read["notify_to_wake_ms"] == 3
            assert read["wake_to_read_ms"] == 2
        else:
            assert "wake_at" not in read
        assert invalidation["terminal_reason"] == "expired"
        assert invalidation["invalidation_remaining_ms"] == 0
    finally:
        await observer.close()
