"""Scalp guards retain honest provenance and check the newest quote after awaited work."""

import asyncio
from datetime import timedelta
from decimal import Decimal
from inspect import isawaitable
from time import monotonic_ns
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from pydantic import ValidationError
from src.core.autopilot_settings import AutopilotSettings
from src.domain.events import EventChannel, EventSource, PlatformEvent
from src.domain.market.models import BookLevel, OrderBook
from src.domain.risk.risk_manager import RiskLimits, RiskManager
from src.domain.scalping import ScalpEvaluation, ScalpProposal, evaluate_scalp
from src.domain.trading.dust import DustSnapshot
from src.domain.trading.enums import InternalOrderStatus, TimeInForce
from src.domain.trading.models import AssetBalance, FeeRate, OrderAdmissionGuard
from src.exceptions import RiskCheckRejected, SubmissionOutcomeUnknownError
from src.infrastructure.bybit.errors import TransportError
from src.services.instrument_service import InstrumentService
from src.services.market_state import MarketStateCache
from src.services.runtime_market import RuntimeMarketFeed
from src.services.scalping import scalp_entry_request
from src.services.time_sync import TimeSyncGuard, VerifiedExchangeClock
from src.services.trading.admission_snapshot import AdmissionSnapshot
from src.services.trading.ioc_trace import IOC_SUBMISSION_AUDIT, AdmissionTiming
from tests.unit.domain.test_scalping import inputs as scalp_inputs
from tests.unit.services.test_trading_service import (
    NOW,
    _FakeAccountGateway,
    _FakeJournal,
    _FakeTradingGateway,
    _instrument,
    _request,
    _service,
    _ticker,
)


def guard(**changes):
    return OrderAdmissionGuard(
        **{
            "source": "scalp_v1",
            "signal_id": "signal-1",
            "valid_until": NOW + timedelta(seconds=10),
            "entry_price": "60002",
            "stop_loss": "59900",
            "take_profit": "60200",
            "max_price_deviation_percent": ".5",
            **changes,
        }
    )


def request(**changes):
    return _request(price="60002", time_in_force=TimeInForce.IOC, admission_guard=guard(**changes))


@pytest.mark.parametrize(
    "identity",
    [
        {},
        {"llm_run_id": "fake-llm"},
        {"signal_id": "signal", "llm_run_id": "fake-llm"},
        {"source": "autopilot_v1", "signal_id": "signal"},
        {"source": "autopilot_v1", "signal_id": "signal", "llm_run_id": "llm"},
    ],
)
def test_source_identity_cannot_impersonate_an_llm_run(identity):
    base = guard().model_dump() | {"signal_id": None, **identity}
    with pytest.raises(ValidationError):
        OrderAdmissionGuard.model_validate(base)


def test_legacy_guard_keeps_its_source_default_and_requires_its_llm_identity():
    legacy = guard().model_dump(exclude={"source", "signal_id"}) | {"llm_run_id": "real-llm"}
    parsed = OrderAdmissionGuard.model_validate(legacy)
    assert parsed.source == "autopilot_v1" and parsed.llm_run_id == "real-llm"
    assert parsed.signal_id is None


def test_scalp_guard_cannot_enter_as_a_resting_gtc_order():
    with pytest.raises(ValidationError, match="IOC"):
        _request(price="60002", admission_guard=guard())


class ProvenJournal(_FakeJournal):
    proven = True

    async def scalp_signal_proven(self, candidate):
        assert candidate.order_link_id is not None  # prepare normalizes before proof
        return self.proven


@pytest.mark.parametrize("existing_slots", [None, 0, 1])
async def test_portfolio_requires_per_pair_capacity_and_excludes_its_own_queued_entry(
    env, existing_slots
):
    env.service._risk_manager = RiskManager(RiskLimits(max_open_positions=2))
    candidate = request().model_copy(update={"qty": Decimal(".00015")})
    if existing_slots is not None:
        env.journal.symbol_entry_slots = AsyncMock(return_value=existing_slots)
    if existing_slots is None or existing_slots == 1:
        with pytest.raises(RiskCheckRejected) as error:
            await env.service.prepare_order(candidate, actor="scalp", idempotency_key="portfolio")
        assert error.value.reason == "POSITION_LIMIT"
        assert not env.gateway.submitted
    else:
        intent = await env.service.prepare_order(
            candidate, actor="scalp", idempotency_key="portfolio"
        )
        await env.service.revalidate_prepared(intent)
        assert env.journal.symbol_entry_slots.await_args.kwargs["exclude_order_link_id"] == (
            intent.order_link_id
        )


class GuardedGateway(_FakeTradingGateway):
    before_guard = None

    async def submit_guarded(self, candidate, *, before_send):
        if self.before_guard is not None:
            self.before_guard()
        observe_post = before_send()
        if isawaitable(observe_post):
            observe_post = await observe_post
        if observe_post:
            observe_post(True)
        return await self.submit(candidate)


@pytest.fixture
def env():
    from types import SimpleNamespace

    events = []
    clock = [NOW]
    cache = MarketStateCache(["BTCUSDT"])
    cache.apply_restored("BTCUSDT", ticker=_ticker())

    def book(*, bid="59999", ask="60001", stamp=None):
        cache.apply_restored(
            "BTCUSDT",
            book=OrderBook(
                symbol="BTCUSDT",
                bids=[BookLevel(price=bid, qty="1")],
                asks=[BookLevel(price=ask, qty="1")],
                exchange_time=stamp or clock[0],
                received_at=stamp or clock[0],
                update_id=1,
            ),
        )

    # Explicitly invalidate before replacing a snapshot; live cache restore never overwrites it.
    def refresh(**kwargs):
        cache.mark_books_stale()
        book(**kwargs)

    refresh()
    journal = ProvenJournal(events)
    gateway = GuardedGateway(events)
    service = _service(
        events, journal=journal, gateway=gateway, market_state=cache, environment="demo"
    )
    service._utc_now = lambda: clock[0]
    return SimpleNamespace(
        service=service,
        journal=journal,
        gateway=gateway,
        clock=clock,
        refresh=refresh,
        cache=cache,
        events=events,
    )


async def test_fresh_persisted_signal_reaches_one_guarded_post_and_replay_never_posts_again(env):
    first = await env.service.place_order(request(), actor="scalp", idempotency_key="signal-1")
    env.clock[0] += timedelta(seconds=20)
    replay = await env.service.place_order(request(), actor="scalp", idempotency_key="signal-1")
    assert first.intent_id == replay.intent_id
    assert first.request.admission_guard.llm_run_id is None
    assert len(env.gateway.submitted) == 1


@pytest.mark.parametrize("change_before_post", [None, "wallet", "dust"])
async def test_fast_admission_uses_background_account_and_checks_claim_version(
    env, change_before_post
):
    instrument = _instrument()
    version = 7
    dust_current = True

    async def read_fast(own_link, since):
        return AdmissionSnapshot(
            version,
            instrument,
            DustSnapshot(),
            (AssetBalance(asset="USDT", free="100", locked="0"),),
            FeeRate(symbol="BTCUSDT", taker_fee_rate=".001", maker_fee_rate=".001"),
            NOW,
            monotonic_ns(),
            lambda: dust_current,
        )

    async def current_version():
        return version

    def update_during_transport_wait():
        nonlocal version, dust_current
        if change_before_post == "wallet":
            version += 1
        elif change_before_post == "dust":
            dust_current = False

    env.service._fast_admission = read_fast
    env.service._admission_version = current_version
    env.service._instruments = SimpleNamespace(current=lambda symbol: instrument)
    env.service._account_gateway = SimpleNamespace(balances=AsyncMock(), fee_rate=AsyncMock())
    env.service._timing = AdmissionTiming("prepare", "signal-1")
    intent = await env.service.prepare_order(request(), actor="scalp", idempotency_key="fast")
    env.service._timing = AdmissionTiming("outbox", "signal-1")
    await env.service.revalidate_prepared(intent)
    version += 2  # durable claim updates the outbox and the intent
    env.service.observe_claim_version(version)
    env.gateway.before_guard = update_during_transport_wait
    result = await env.service.dispatch_prepared(intent, actor="worker")
    assert result.status == (
        InternalOrderStatus.REJECTED if change_before_post else InternalOrderStatus.ACKNOWLEDGED
    )
    assert len(env.gateway.submitted) == (0 if change_before_post else 1)
    env.service._account_gateway.balances.assert_not_awaited()
    env.service._account_gateway.fee_rate.assert_not_awaited()
    trace = env.journal.audit_entries[-1]["payload"]
    assert trace["admission_ms"]["transport_journal_check"] >= 0
    if change_before_post == "wallet":
        assert trace["outcome"] == "guard_rejected"
        assert trace["post_started_at"] is None
        assert trace["risk_journal_version"] == 7
        assert trace["claim_journal_version"] == 9
        assert trace["transport_journal_version"] == 10
        assert trace["journal_revision_checked_at"] == NOW.isoformat()


async def test_window_deadline_blocks_legacy_ioc_at_final_transport_guard(env):
    policy = AutopilotSettings(
        _env_file=None,
        symbol="BTCUSDT",
        signal_mode="scalp_demo",
        interval_seconds=5,
        entry_timeout_seconds=10,
        max_hold_seconds=180,
        max_price_deviation_percent=".05",
    )
    boundary = NOW - timedelta(minutes=30) + timedelta(seconds=1)
    deadline = boundary + timedelta(minutes=30)
    evaluation = ScalpEvaluation(
        action="buy",
        strategy="impulse",
        as_of=NOW,
        valid_until=NOW + timedelta(seconds=10),
        reason_codes=[],
        features={},
        proposed_trade=ScalpProposal(
            entry_price="60002",
            stop_loss="59900",
            take_profit="60200",
            base_quantity="0.00013",
            quote_notional="7.80026",
        ),
    )
    candidate = scalp_entry_request("signal-1", evaluation, policy, window_end=deadline)
    assert candidate.admission_guard.valid_until == deadline < evaluation.valid_until
    intent = await env.service.prepare_order(candidate, actor="scalp", idempotency_key="boundary")

    def cross_boundary():
        env.clock[0] = deadline
        env.refresh()

    env.gateway.before_guard = cross_boundary
    result = await env.service.dispatch_prepared(intent, actor="worker")
    assert result.status == InternalOrderStatus.REJECTED
    assert env.journal.risk_events[-1]["reason"] == "PROPOSAL_EXPIRED"
    assert not env.gateway.submitted


async def test_recovered_request_normalizes_the_order_link_again_before_outbox_proof(env):
    intent = await env.service.prepare_order(request(), actor="scalp", idempotency_key="entry")
    restored = intent.model_copy(
        update={"request": intent.request.model_copy(update={"order_link_id": None})}
    )
    await env.service.revalidate_prepared(restored)
    assert not env.gateway.submitted


@pytest.mark.parametrize("environment", [None, "paper", "testnet", "live"])
async def test_scalp_guard_is_demo_only(env, environment):
    env.service._environment = environment
    with pytest.raises(RiskCheckRejected) as caught:
        await env.service.prepare_order(request(), actor="scalp", idempotency_key="entry")
    assert caught.value.reason == "SIGNAL_UNVERIFIED"
    assert not env.journal.saved_intents and not env.gateway.submitted


async def test_missing_journal_capability_cannot_admit_a_claimed_signal(env):
    env.service._journal = _FakeJournal(env.events)
    with pytest.raises(RiskCheckRejected) as caught:
        await env.service.prepare_order(request(), actor="scalp", idempotency_key="entry")
    assert caught.value.reason == "SIGNAL_UNVERIFIED"
    assert not env.gateway.submitted


async def _enable_timed_demo(env, *, exchange_offset=timedelta()):
    async def source():
        return env.clock[0] + exchange_offset

    clock = VerifiedExchangeClock(
        source,
        utc_now=lambda: env.clock[0],
        monotonic=lambda: (env.clock[0] - NOW).total_seconds(),
    )
    await clock.synchronize()
    env.service._signing_clock = clock
    env.service._time_sync = TimeSyncGuard(source, utc_now=clock.now)
    env.service._timing = AdmissionTiming("prepare", "signal-1")


async def test_guard_applies_the_500ms_limit_in_each_book_clock(env):
    offset = timedelta(milliseconds=430)
    await _enable_timed_demo(env, exchange_offset=offset)
    candidate = request(max_market_age_seconds=0.5)
    current_book = env.cache.book_snapshot("BTCUSDT")

    def replace_book(*, exchange_age, receive_age):
        env.cache.mark_books_stale()
        env.cache.apply_restored(
            "BTCUSDT",
            book=current_book.model_copy(
                update={
                    "exchange_time": NOW + offset - timedelta(milliseconds=exchange_age),
                    "received_at": NOW - timedelta(milliseconds=receive_age),
                }
            ),
        )

    replace_book(exchange_age=70, receive_age=30)
    assert env.service._admission_failure(candidate, _instrument(), None) is None
    for ages in ((501, 30), (70, 501), (-1, 30)):
        replace_book(exchange_age=ages[0], receive_age=ages[1])
        reason, _, diagnostics = env.service._admission_failure(candidate, _instrument(), None)
        assert reason.value == "STALE_MARKET_DATA"
        assert (diagnostics["exchange_age_ms"], diagnostics["receive_age_ms"]) == ages


async def test_demo_reads_account_in_parallel_and_reuses_only_fresh_claim_fee(env):
    await _enable_timed_demo(env)
    entered = asyncio.Event()
    calls = []

    class Account(_FakeAccountGateway):
        async def balances(self):
            calls.append("balances")
            await entered.wait()
            entered.clear()
            return await super().balances()

        async def fee_rate(self, symbol):
            calls.append("fee")
            entered.set()
            return await super().fee_rate(symbol)

    env.service._account_gateway = Account()
    async with asyncio.timeout(2):
        intent = await env.service.prepare_order(request(), actor="scalp", idempotency_key="demo")
        await env.service.revalidate_prepared(intent)
        await env.service.dispatch_prepared(intent, actor="worker")
    assert calls == ["balances", "fee", "balances", "fee"]
    assert len(env.gateway.submitted) == 1
    timing = next(
        item["payload"]["admission_ms"]
        for item in env.journal.audit_entries
        if item["action"] == IOC_SUBMISSION_AUDIT
    )
    assert {"lock", "clock", "instrument", "fee", "balances", "proof", "risk_sql"} <= timing.keys()
    assert 0 <= timing["final_guard_elapsed"] <= timing["elapsed"]
    assert "reused_fee_age" in timing and "dispatch_fee" not in timing


@pytest.mark.parametrize("change", ["expired", "different_intent", "aged_in_transport"])
async def test_demo_claim_fee_is_scoped_to_one_intent_and_original_observation(env, change):
    await _enable_timed_demo(env)
    intent = await env.service.prepare_order(
        request(max_market_age_seconds=0.5), actor="scalp", idempotency_key="demo"
    )
    await env.service.revalidate_prepared(intent)
    new_rates = []

    class Account(_FakeAccountGateway):
        async def fee_rate(self, symbol):
            new_rates.append(symbol)
            return await super().fee_rate(symbol)

    env.service._account_gateway = Account()

    def advance():
        env.clock[0] += timedelta(milliseconds=501)
        env.refresh()

    if change == "different_intent":
        intent = intent.model_copy(update={"intent_id": "different"})
    elif change == "expired":
        advance()
    else:
        env.gateway.before_guard = advance
    await env.service.dispatch_prepared(intent, actor="worker")
    if change == "aged_in_transport":
        assert not new_rates and not env.gateway.submitted
        assert env.journal.risk_events[-1]["reason"] == "BALANCE_UNVERIFIED"
    else:
        assert new_rates == ["BTCUSDT"] and len(env.gateway.submitted) == 1


async def test_expiry_during_proof_is_not_reported_as_unverified(env):
    await _enable_timed_demo(env)

    async def late_proof(candidate):
        env.clock[0] += timedelta(seconds=2)
        return False

    env.journal.scalp_signal_proven = late_proof
    with pytest.raises(RiskCheckRejected) as caught:
        await env.service.prepare_order(
            request(valid_until=NOW + timedelta(seconds=2)), actor="scalp", idempotency_key="demo"
        )
    assert caught.value.reason == "PROPOSAL_EXPIRED"
    assert not env.gateway.submitted and not env.journal.saved_intents
    context = env.journal.risk_events[-1]["context"]
    assert context["signal_id"] == "signal-1" and "proof" in context["admission_ms"]


async def test_demo_final_guard_requires_a_live_clock_even_after_successful_proof(env):
    await _enable_timed_demo(env)
    env.gateway.before_guard = lambda: env.clock.__setitem__(0, NOW + timedelta(seconds=30))
    await env.service.place_order(
        request(valid_until=NOW + timedelta(seconds=45)), actor="scalp", idempotency_key="demo"
    )
    assert env.journal.risk_events[-1]["reason"] == "TIME_SYNC"
    assert not env.gateway.submitted


async def test_slow_risk_io_cannot_extend_signal_ttl_at_prepare(env):
    original = env.journal.realized_pnl_since

    async def slow_pnl(*args, **kwargs):
        env.clock[0] += timedelta(seconds=10)
        env.refresh()
        return await original(*args, **kwargs)

    env.journal.realized_pnl_since = slow_pnl
    with pytest.raises(RiskCheckRejected) as caught:
        await env.service.prepare_order(request(), actor="scalp", idempotency_key="entry")
    assert caught.value.reason == "PROPOSAL_EXPIRED"
    assert not env.journal.saved_intents and not env.gateway.submitted


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ("expired", "PROPOSAL_EXPIRED"),
        ("stale", "STALE_MARKET_DATA"),
        ("spread", "SCALP_SPREAD_TOO_WIDE"),
        ("price", "PROPOSAL_PRICE_MOVED"),
        ("stop", "PROPOSAL_EXIT_CROSSED"),
        ("target", "PROPOSAL_EXIT_CROSSED"),
        ("fee_age", "BALANCE_UNVERIFIED"),
    ],
)
async def test_final_transport_guard_rejects_changed_facts_without_a_post(env, change, reason):
    intent = await env.service.prepare_order(request(), actor="scalp", idempotency_key="entry")

    def change_after_io():
        if change in {"expired", "stale", "fee_age"}:
            env.clock[0] += timedelta(seconds=10 if change == "expired" else 4)
            if change != "stale":
                env.refresh()
        else:
            bid, ask = {
                "spread": ("59980", "60020"),
                "price": ("60999", "61001"),
                "stop": ("59900", "59901"),
                "target": ("60200", "60201"),
            }[change]
            env.refresh(bid=bid, ask=ask)

    env.gateway.before_guard = change_after_io
    result = await env.service.dispatch_prepared(intent, actor="worker")
    assert result.status == InternalOrderStatus.REJECTED
    assert env.journal.intent_status_updates[-1][1] == InternalOrderStatus.REJECTED
    assert env.journal.risk_events[-1]["reason"] == reason
    assert not env.gateway.submitted
    trace = env.journal.audit_entries[-1]["payload"]
    assert trace["intent_id"] == intent.intent_id
    assert trace["outcome"] == "guard_rejected" and trace["code"] == reason
    assert trace["guard_at"] == env.clock[0].isoformat()
    assert trace["post_started_at"] is None


async def test_replaced_signal_provenance_and_missing_guarded_gateway_fail_before_post(env):
    intent = await env.service.prepare_order(request(), actor="scalp", idempotency_key="entry")
    env.journal.proven = False
    assert (
        await env.service.dispatch_prepared(intent, actor="worker")
    ).status == InternalOrderStatus.REJECTED
    assert not env.gateway.submitted
    env.journal.proven = True
    env.service._trading_gateway = _FakeTradingGateway(env.events)
    assert (
        await env.service.dispatch_prepared(intent, actor="worker")
    ).status == InternalOrderStatus.REJECTED
    assert not env.service._trading_gateway.submitted


async def test_fresh_actual_taker_fee_is_rechecked_instead_of_assuming_the_old_fee(env):
    intent = await env.service.prepare_order(request(), actor="scalp", idempotency_key="entry")

    class HigherFee(_FakeAccountGateway):
        async def fee_rate(self, symbol):
            return FeeRate(symbol=symbol, maker_fee_rate="0", taker_fee_rate=".003")

    env.service._account_gateway = HigherFee()
    result = await env.service.dispatch_prepared(intent, actor="worker")
    assert result.status == InternalOrderStatus.REJECTED
    assert env.journal.risk_events[-1]["reason"] == "SCALP_NET_TARGET_TOO_LOW"
    assert not env.gateway.submitted


async def test_retained_dust_is_part_of_target_nav_without_being_pretended_as_cash(env):
    class CoarseInstrument:
        async def instruments(self, symbols):
            return [_instrument(base_precision=4)]

    env.service._instruments = InstrumentService(
        CoarseInstrument(), ("BTCUSDT",), ttl_seconds=60, utc_now=lambda: env.clock[0]
    )
    result = await env.service.place_order(request(), actor="scalp", idempotency_key="entry")
    assert result.status == InternalOrderStatus.ACKNOWLEDGED
    assert len(env.gateway.submitted) == 1  # cash-only proceeds would be below the entry cost


@pytest.mark.parametrize(
    ("minimum", "actual_fee", "reason"),
    [
        ("7.98", "0.001", "BELOW_MIN_NOTIONAL"),
        ("5", "0.001293", "SCALP_NET_TARGET_TOO_LOW"),
    ],
)
def test_fresh_fee_guard_matches_evaluator_tick_floors_and_stop_exit_minimum(
    env, minimum, actual_fee, reason
):
    facts = scalp_inputs()
    evaluation = evaluate_scalp(**facts)
    assert evaluation.action == "buy"
    policy = AutopilotSettings(
        _env_file=None,
        signal_mode="scalp_demo",
        interval_seconds=5,
        poll_seconds=1,
        entry_timeout_seconds=10,
        max_hold_seconds=180,
        max_price_deviation_percent=".05",
    )
    candidate = scalp_entry_request("signal-1", evaluation, policy)
    assert candidate.qty * candidate.price == Decimal("7.9995604")
    env.service._utc_now = lambda: facts["now"]
    env.service._market_state = SimpleNamespace(
        book_snapshot=lambda symbol: facts["book"],
        flow_window_continuous=lambda symbol, start: None,
    )
    instrument = facts["instrument"].model_copy(update={"min_order_amt": Decimal(minimum)})
    current_fee = Decimal(actual_fee)
    current_evaluation = evaluate_scalp(
        **(facts | {"instrument": instrument, "taker_fee": current_fee})
    )
    failure = env.service._admission_failure(candidate, instrument, current_fee)
    assert failure is not None and failure[0] == reason
    if reason == "BELOW_MIN_NOTIONAL":
        assert current_evaluation.features["stop_exit_price"] == Decimal("100.04")
        assert current_evaluation.features["sellable_base_quantity"] * Decimal("100.04") == (
            Decimal("7.9771896")
        )
        assert "scalp_exit_below_minimum" in current_evaluation.reason_codes
    else:
        assert current_evaluation.features["target_exit_price"] == Decimal("100.56")
        assert current_evaluation.features["net_target_bps"] < 8
        assert (
            Decimal(failure[2]["net_target_bps"]) == current_evaluation.features["net_target_bps"]
        )


async def test_unknown_transmitted_post_stays_unknown_and_is_never_blindly_repeated(env):
    env.gateway._submit_error = TransportError("fixture transport loss after create")
    with pytest.raises(SubmissionOutcomeUnknownError):
        await env.service.place_order(request(), actor="scalp", idempotency_key="entry")
    trace = env.journal.audit_entries[-1]["payload"]
    assert trace["outcome"] == "unknown" and trace["code"] == "TransportError"
    assert trace["post_started_at"] == NOW.isoformat()
    assert "fixture transport loss" not in repr(trace)
    replay = await env.service.place_order(request(), actor="scalp", idempotency_key="entry")
    assert replay.status == InternalOrderStatus.UNKNOWN_SUBMISSION
    assert len(env.gateway.submitted) == 1


async def test_ioc_records_new_top_levels_even_when_limit_is_below_ask(env):
    intent = await env.service.prepare_order(
        request(), actor="scalp", idempotency_key="trace", correlation_id="iteration-1"
    )

    def replace_signal_quote():
        env.clock[0] += timedelta(seconds=1)
        env.refresh(bid="60002", ask="60003")

    env.gateway.before_guard = replace_signal_quote
    result = await env.service.dispatch_prepared(intent, actor="worker")
    entry = env.journal.audit_entries[-1]
    trace = entry["payload"]
    assert result.status == InternalOrderStatus.ACKNOWLEDGED
    assert entry["action"] == IOC_SUBMISSION_AUDIT
    assert trace["intent_id"] == intent.intent_id and trace["iteration_id"] == "iteration-1"
    assert trace["order_link_id"] == intent.order_link_id and trace["signal_id"] == "signal-1"
    assert trace["outcome"] == "acknowledged"
    assert trace["prepared_at"] == NOW.isoformat()
    assert trace["post_started_at"] == env.clock[0].isoformat()
    assert trace["signing_clock_verified"] is True
    assert trace["ttl_remaining_ms"] == 9000
    assert trace["limit"] == "60002"
    assert trace["quote_at_guard"] == {
        "ask": "60003",
        "ask_qty": "1",
        "ask_within_limit": False,
        "bid": "60002",
        "bid_qty": "1",
        "exchange_age_ms": 0.0,
        "exchange_at": env.clock[0].isoformat(),
        "receive_age_ms": 0.0,
        "received_at": env.clock[0].isoformat(),
    }
    assert trace["dispatch_to_guard_ms"] >= 0
    assert trace["guard_to_post_ms"] >= 0
    assert trace["post_to_outcome_ms"] >= 0
    assert env.gateway.submitted == [intent.request]
    assert env.journal.saved_orders[-1].filled_qty == 0


async def test_fresh_book_after_bridge_gap_cannot_revalidate_old_scalp_flow(env):
    env.clock[0] = NOW - timedelta(seconds=31)
    feed = RuntimeMarketFeed(
        ("BTCUSDT",), stale_after=timedelta(seconds=30), utc_now=lambda: env.clock[0]
    )
    env.clock[0] = NOW
    env.service._market_state = feed.cache
    feed.cache.apply_restored("BTCUSDT", ticker=_ticker())

    def observe_book():
        now = env.clock[0]
        book = env.cache.book_snapshot("BTCUSDT").model_copy(
            update={"exchange_time": now, "received_at": now}
        )
        feed.observe(
            PlatformEvent(
                type=EventChannel.MARKET_ORDERBOOK,
                event_id=now.isoformat(),
                timestamp_utc=now,
                source=EventSource.BYBIT,
                payload=book,
            )
        )

    observe_book()
    candidate = request(flow_window_start=NOW - timedelta(seconds=30))
    intent = await env.service.prepare_order(candidate, actor="scalp", idempotency_key="gap")

    def gap_then_new_book():
        env.clock[0] += timedelta(seconds=1)
        feed.mark_bridge_gap("listener_overflow")
        env.clock[0] += timedelta(seconds=1)
        observe_book()
        assert feed.cache.book_snapshot("BTCUSDT").received_at == env.clock[0]

    env.gateway.before_guard = gap_then_new_book
    result = await env.service.dispatch_prepared(intent, actor="worker")
    assert result.status == InternalOrderStatus.REJECTED
    assert not env.gateway.submitted
    trace = env.journal.audit_entries[-1]["payload"]
    assert trace["code"] == "STALE_MARKET_DATA" and trace["post_started_at"] is None


async def test_diagnostic_audit_failure_cannot_change_acknowledgment_or_retry_post(env):
    record_original = env.journal.record_audit_entry

    async def record_audit(**kwargs):
        if kwargs["action"] == IOC_SUBMISSION_AUDIT:
            raise RuntimeError("fixture diagnostics storage outage")
        await record_original(**kwargs)

    env.journal.record_audit_entry = record_audit
    first = await env.service.place_order(request(), actor="scalp", idempotency_key="trace")
    replay = await env.service.place_order(request(), actor="scalp", idempotency_key="trace")
    assert replay.intent_id == first.intent_id
    assert first.status == InternalOrderStatus.ACKNOWLEDGED
    assert len(env.gateway.submitted) == 1


async def test_concurrent_ioc_attempts_keep_each_symbol_and_quote(env):
    btc = await env.service.prepare_order(request(), actor="scalp", idempotency_key="btc")
    eth_request = request(signal_id="signal-eth").model_copy(
        update={"symbol": "ETHUSDT", "order_link_id": "eth-link"}
    )
    eth = btc.model_copy(
        update={"intent_id": "eth-intent", "request": eth_request, "order_link_id": "eth-link"}
    )
    book = env.cache.book_snapshot("BTCUSDT")
    env.service._market_state = SimpleNamespace(
        flow_window_continuous=lambda symbol, start: None,
        book_snapshot=lambda symbol: (
            book
            if symbol == "BTCUSDT"
            else book.model_copy(
                update={
                    "symbol": "ETHUSDT",
                    "asks": [BookLevel(price="60003", qty="2")],
                }
            )
        ),
    )
    env.service._load_instrument = AsyncMock(return_value=_instrument())
    both_sent = asyncio.Event()
    ordinary_submit = env.gateway.submit
    sent = []

    async def interleaved_submit(candidate):
        sent.append(candidate.symbol)
        if len(sent) == 2:
            both_sent.set()
        await both_sent.wait()
        return await ordinary_submit(candidate)

    env.gateway.submit = interleaved_submit
    results = await asyncio.wait_for(
        asyncio.gather(
            env.service.dispatch_prepared(btc, actor="worker"),
            env.service.dispatch_prepared(eth, actor="worker"),
        ),
        timeout=1,
    )
    assert all(result.status == InternalOrderStatus.ACKNOWLEDGED for result in results)
    traces = {
        row["payload"]["intent_id"]: row["payload"]
        for row in env.journal.audit_entries
        if row["action"] == IOC_SUBMISSION_AUDIT
    }
    assert traces[btc.intent_id]["symbol"] == "BTCUSDT"
    assert traces[btc.intent_id]["quote_at_guard"]["ask"] == "60001"
    assert traces[eth.intent_id]["symbol"] == "ETHUSDT"
    assert traces[eth.intent_id]["quote_at_guard"]["ask"] == "60003"
    assert traces[eth.intent_id]["signal_id"] == "signal-eth"
