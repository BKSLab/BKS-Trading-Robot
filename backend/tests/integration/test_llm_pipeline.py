"""Real PostgreSQL evidence for LLM admission, recovery, cache, fencing and budgets."""

import asyncio
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from pydantic import SecretStr
from sqlalchemy import func, select, update
from sqlalchemy.exc import IntegrityError
from src.clients.llm import LlmClient
from src.core.llm_settings import LlmSettings
from src.db.models import ContextSnapshotRecord, OrderIntentRecord
from src.db.models.llm import LlmReservationRecord, LlmRunRecord, LlmStageCacheRecord
from src.db.models.strategy_evaluations import StrategySelectorAttemptRecord
from src.domain.llm import LlmAttemptReservation, LlmInput, LlmValidation, PromptCallResult
from src.exceptions import NotFoundError
from src.exceptions.llm import LlmApiRequestError
from src.infrastructure.llm.runner import (
    StructuredPromptRunner,
    cache_identity,
    configuration_hash,
    prompt_registry,
)
from src.infrastructure.persistence.repositories.llm import LlmRepository, reserve_selector_attempt
from src.services.llm import LlmService, LlmWorker, canonical_hash
from src.services.ports.llm_journal import (
    LlmLeaseLostError,
    LlmQueueFullError,
    LlmReservationRejectedError,
)

T0 = datetime(2026, 10, 16, 12, tzinfo=UTC)


class FakePromptRunner:
    """A transport double that uses production output schemas and attempt admission."""

    def __init__(self, settings, sessions):
        self.settings, self.sessions = settings, sessions
        self.validator = StructuredPromptRunner(
            AsyncMock(spec=LlmClient), settings, semaphore=asyncio.Semaphore(1)
        )
        self.calls = []
        self.inputs = []
        self.pause_at = None
        self.paused = asyncio.Event()
        self.release = asyncio.Event()
        self.failure_at = None
        self.actual_cost = None

    def registry(self):
        return prompt_registry(self.settings)

    def configuration_hash(self):
        return configuration_hash(self.settings)

    def cache_identity(self, prompt_key):
        return cache_identity(self.settings, prompt_key)

    def validate_output(self, prompt_key, payload, input_payload):
        return self.validator.validate_output(prompt_key, payload, input_payload)

    async def run(self, prompt_key, input_payload, *, before_attempt):
        model = next(item.model_id for item in self.registry() if item.prompt_key == prompt_key)
        await before_attempt(
            LlmAttemptReservation(
                prompt_key,
                model,
                1,
                self.settings.request_cost_ceiling,
                self.settings.budget_currency,
            )
        )
        # A different session must see the committed reservation before the HTTP boundary.
        async with self.sessions() as session:
            assert await session.scalar(select(func.count()).select_from(LlmReservationRecord)) > 0
        self.calls.append(prompt_key)
        self.inputs.append(input_payload)
        if prompt_key == self.pause_at:
            self.paused.set()
            await self.release.wait()
        if prompt_key == self.failure_at:
            raise LlmApiRequestError("Synthetic request failure", attempts=1)
        await asyncio.sleep(0)
        output = self.output(prompt_key, input_payload)
        return PromptCallResult(
            output_payload=output,
            latency_ms=1,
            tokens_input=20,
            tokens_output=10,
            cost_usd=None,
            attempts=1,
            cost_amount=self.actual_cost,
            cost_currency=self.settings.budget_currency if self.actual_cost is not None else None,
        )

    @staticmethod
    def output(key, payload):
        base = {
            "as_of": payload["as_of"],
            "valid_until": payload["valid_until"],
            "evidence_ids": payload["evidence_ids"],
            "limitations": [],
        }
        if key == "news_extract":
            return base | {
                "items": [
                    {
                        "title": "Observed news",
                        "summary": "Observed facts.",
                        "evidence_ids": payload["evidence_ids"],
                        "assets": ["BTC"],
                        "sentiment": "positive",
                    }
                ]
            }
        if key == "news_match":
            return base | {
                "matches": [
                    {
                        "evidence_ids": payload["evidence_ids"],
                        "symbol": payload["symbol"],
                        "relevance": 0.7,
                        "reason": "Relevant observed facts.",
                    }
                ]
            }
        if key == "situation":
            return base | {
                "summary": "Observed trend.",
                "market_bias": "bullish",
                "confidence": 0.8,
                "risks": [],
            }
        if key == "decision":
            return {
                "action": "buy",
                "confidence": 0.8,
                "reason": "Observed proposal.",
                "evidence_ids": payload["evidence_ids"],
                "valid_until": payload["valid_until"],
                "proposed_trade": {
                    "quote_notional": "10",
                    "base_quantity": "0.0001",
                    "entry_price": "100000",
                    "stop_loss": "99000",
                    "take_profit": "102000",
                },
            }
        return base | {"summary": "Bounded observation."}


@pytest_asyncio.fixture
async def llm_env(session_factory, db_session):
    snapshot = ContextSnapshotRecord(
        as_of=T0,
        valid_until=T0 + timedelta(hours=1),
        symbols=["BTCUSDT", "ETHUSDT"],
        payload={},
        schema_version="1",
        input_item_ids=[1],
    )
    db_session.add(snapshot)
    await db_session.commit()
    clock = [T0 + timedelta(seconds=1)]
    context = LlmInput(
        snapshot_id=snapshot.id,
        symbol="BTCUSDT",
        environment="paper",
        as_of=T0,
        valid_until=T0 + timedelta(hours=1),
        market_source="bybit_public",
        context={"health": {"overall": "ok"}, "evidence": [{"id": 1}]},
        market={"ticker": {"last_price": "100000"}, "is_stale": False},
        portfolio={"verified": True},
        limits={"execution_allowed": False},
        evidence_ids=[1],
    )

    def build(*, settings=None, input_value=None, environment="paper", registry=None):
        settings = settings or LlmSettings(
            _env_file=None,
            enabled=True,
            api_key=SecretStr("synthetic-llm-test-credential"),
            daily_budget=Decimal("1000"),
            run_budget=Decimal("100"),
            request_cost_ceiling=Decimal(1),
        )
        value = input_value or context
        runner = FakePromptRunner(settings, session_factory)

        async def input_builder(snapshot_id, symbol):
            assert snapshot_id == snapshot.id
            return value.model_copy(update={"symbol": symbol, "environment": environment})

        def validate(input_payload, decision, now):
            return LlmValidation(accepted_action=decision.action, reason_codes=[], checks=[])

        service = LlmService(
            session_factory,
            settings,
            repository_factory=LlmRepository,
            environment=environment,
            registry=registry or runner.registry(),
            configuration_hash=runner.configuration_hash(),
            input_builder=input_builder,
            validator=validate,
            runner=runner,
            utc_now=lambda: clock[0],
        )
        return service, runner

    service, runner = build()
    return SimpleNamespace(
        service=service,
        runner=runner,
        build=build,
        context=context,
        clock=clock,
        sessions=session_factory,
        db=db_session,
        snapshot=snapshot,
    )


async def test_pipeline_journals_all_stages_and_keeps_model_direction(llm_env):
    env = llm_env
    run, replay = await env.service.create(env.snapshot.id, "BTCUSDT")
    assert not replay and run.status == "queued"
    assert await env.service.run_once("worker-1")
    saved = await env.service.get(run.run_id)
    assert saved.status == "completed" and saved.error_code is None
    assert saved.decision.action == saved.validation.accepted_action == "buy"
    assert saved.execution_allowed is saved.validation.execution_allowed is False
    assert all(stage.status == "completed" for stage in saved.stages)
    assert all(stage.cost_amount is None and stage.reserved_amount == 1 for stage in saved.stages)
    assert all(stage.reserved_currency == "RUB" for stage in saved.stages)
    assert env.runner.inputs[0]["upstream"] == {}
    assert list(env.runner.inputs[4]["upstream"]) == [
        "news_extract",
        "news_match",
        "news_summary",
        "situation",
    ]
    assert env.runner.inputs[5]["validation"]["accepted_action"] == "buy"
    assert await env.db.scalar(select(func.count()).select_from(LlmReservationRecord)) == 6
    assert await env.db.scalar(select(func.count()).select_from(OrderIntentRecord)) == 0
    assert saved.input_hash == canonical_hash(saved.input_payload.model_dump(mode="json"))


async def test_concurrent_replay_and_claims_are_exactly_once(llm_env):
    env = llm_env
    results = await asyncio.gather(
        *(env.service.create(env.snapshot.id, "BTCUSDT") for _ in range(6))
    )
    assert len({run.run_id for run, _ in results}) == 1
    assert sum(not replay for _, replay in results) == 1
    assert sum(await asyncio.gather(*(env.service.run_once(f"worker-{i}") for i in range(5)))) == 1
    assert len(env.runner.calls) == 6
    assert await env.db.scalar(select(func.count()).select_from(LlmRunRecord)) == 1


async def test_queue_limit_still_allows_exact_replay(llm_env):
    env = llm_env
    service, _ = env.build(settings=env.service.settings.model_copy(update={"max_queue_size": 1}))
    first, _ = await service.create(env.snapshot.id, "BTCUSDT")
    replay, flag = await service.create(env.snapshot.id, "BTCUSDT")
    assert replay.run_id == first.run_id and flag
    with pytest.raises(LlmQueueFullError):
        await service.create(env.snapshot.id, "ETHUSDT")


@pytest.mark.parametrize("error", ["stale", "market", "context", "portfolio"])
async def test_incomplete_or_stale_input_is_saved_without_model_call(llm_env, error):
    env = llm_env
    updates = {
        "stale": {"valid_until": T0 + timedelta(milliseconds=500)},
        "market": {"market_source": "unavailable"},
        "context": {"context": {"health": {"overall": "insufficient_data"}}},
        "portfolio": {"portfolio": {"verified": False}},
    }[error]
    service, runner = env.build(input_value=env.context.model_copy(update=updates))
    run, _ = await service.create(env.snapshot.id, "BTCUSDT")
    await service.run_once("worker")
    run = await service.get(run.run_id)
    assert run.status == "failed" and run.error_code
    assert run.decision.action == run.validation.accepted_action == "no_trade"
    assert all(stage.status == "skipped" for stage in run.stages)
    assert not runner.calls
    assert await env.db.scalar(select(func.count()).select_from(LlmReservationRecord)) == 0


async def test_degraded_context_with_valid_evidence_remains_usable(llm_env):
    env = llm_env
    context = env.context.model_copy(update={"context": {"health": {"overall": "degraded"}}})
    service, runner = env.build(input_value=context)
    run, _ = await service.create(env.snapshot.id, "BTCUSDT")
    await service.run_once("worker")
    assert (await service.get(run.run_id)).status == "completed"
    assert len(runner.calls) == 6


async def test_partial_failure_journals_no_trade_and_skips_remaining_stages(llm_env):
    env = llm_env
    env.runner.failure_at = "news_match"
    run, _ = await env.service.create(env.snapshot.id, "BTCUSDT")
    await env.service.run_once("worker")
    saved = await env.service.get(run.run_id)
    assert [stage.status for stage in saved.stages] == [
        "completed",
        "failed",
        "skipped",
        "skipped",
        "skipped",
        "skipped",
    ]
    assert saved.decision.action == "no_trade" and saved.error_code == "llm_unavailable"
    assert saved.stages[1].attempts == 1 and saved.stages[1].reserved_amount == 1


async def test_explanation_failure_keeps_model_decision_but_accepts_no_trade(llm_env):
    env = llm_env
    env.runner.failure_at = "explanation"
    run, _ = await env.service.create(env.snapshot.id, "BTCUSDT")
    await env.service.run_once("worker")
    saved = await env.service.get(run.run_id)
    assert saved.status == "failed" and saved.decision.action == "buy"
    assert saved.validation.accepted_action == "no_trade"
    assert saved.error_code in saved.validation.reason_codes
    assert saved.execution_allowed is False


async def test_restart_resumes_saved_stages_and_retains_unknown_attempt_reservation(llm_env):
    env = llm_env
    env.runner.pause_at = "news_summary"
    run, _ = await env.service.create(env.snapshot.id, "BTCUSDT")
    task = asyncio.create_task(env.service.run_once("original"))
    await asyncio.wait_for(env.runner.paused.wait(), 5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    stopped = await env.service.get(run.run_id)
    assert stopped.status == "queued" and stopped.stages[2].attempts == 1
    resumed, runner = env.build()
    assert await resumed.run_once("replacement")
    saved = await resumed.get(run.run_id)
    assert saved.status == "completed"
    assert runner.calls == ["news_summary", "situation", "decision", "explanation"]
    assert saved.stages[2].attempts == 2 and saved.stages[2].reserved_amount == 2
    assert await env.db.scalar(select(func.count()).select_from(LlmReservationRecord)) == 7


async def test_restart_cache_hit_preserves_unknown_attempt_reservation_and_cost(llm_env):
    env = llm_env
    env.runner.pause_at = "news_summary"
    run, _ = await env.service.create(env.snapshot.id, "BTCUSDT")
    task = asyncio.create_task(env.service.run_once("original"))
    await asyncio.wait_for(env.runner.paused.wait(), 5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    stopped = await env.service.get(run.run_id)
    interrupted = stopped.stages[2]
    assert interrupted.attempts == 1 and interrupted.reserved_amount == 1
    env.clock[0] += timedelta(seconds=2)
    # Another compatible run may warm the exact stage cache before this item resumes.
    key = canonical_hash(
        {
            "inference_identity": env.runner.cache_identity(interrupted.prompt_key),
            "prompt_key": interrupted.prompt_key,
            "model_id": interrupted.model_id,
            "prompt_version": interrupted.prompt_version,
            "schema_version": "1",
            "input": interrupted.input_payload,
        }
    )
    async with env.sessions() as session:
        session.add(
            LlmStageCacheRecord(
                cache_key=key,
                output_payload=env.runner.output(interrupted.prompt_key, interrupted.input_payload),
                expires_at=env.clock[0] + timedelta(seconds=300),
            )
        )
        await session.commit()
    resumed, runner = env.build()
    assert await resumed.run_once("replacement")
    saved = await resumed.get(run.run_id)
    cached = saved.stages[2]
    assert saved.status == "completed" and cached.status == "cached"
    assert runner.calls == ["situation", "decision", "explanation"]
    assert cached.attempts == 1 and cached.reserved_amount == 1
    assert cached.reserved_currency == "RUB"
    assert cached.cost_amount is None and cached.cost_currency is None
    assert cached.latency_ms is None and cached.started_at == interrupted.started_at
    assert await env.db.scalar(select(func.count()).select_from(LlmReservationRecord)) == 6


async def test_expired_owner_is_fenced_and_distributed_active_limit_is_enforced(llm_env):
    env = llm_env
    await env.service.create(env.snapshot.id, "BTCUSDT")
    await env.service.create(env.snapshot.id, "ETHUSDT")
    async with env.sessions() as session:
        first = await LlmRepository(session, "paper").claim(
            "first", env.clock[0], lease_seconds=1, max_concurrency=1
        )
    async with env.sessions() as session:
        assert (
            await LlmRepository(session, "paper").claim(
                "second", env.clock[0], lease_seconds=1, max_concurrency=1
            )
            is None
        )
    env.clock[0] += timedelta(seconds=2)
    async with env.sessions() as session:
        second = await LlmRepository(session, "paper").claim(
            "second", env.clock[0], lease_seconds=10, max_concurrency=1
        )
    assert second.run.run_id == first.run.run_id and second.fence == first.fence + 1
    async with env.sessions() as session:
        with pytest.raises(LlmLeaseLostError):
            await LlmRepository(session, "paper").save(first, first.run, env.clock[0])


async def test_abandoned_running_work_is_reclaimed_after_expiry(llm_env):
    env = llm_env
    run, _ = await env.service.create(env.snapshot.id, "BTCUSDT")
    async with env.sessions() as session:
        abandoned = await LlmRepository(session, "paper").claim(
            "dead-process", env.clock[0], lease_seconds=1, max_concurrency=1
        )
    assert abandoned is not None
    env.clock[0] += timedelta(seconds=2)
    assert await env.service.run_once("replacement")
    assert (await env.service.get(run.run_id)).status == "completed"
    assert len(env.runner.calls) == 6


async def test_cached_exact_stages_have_zero_requests_and_expired_cache_is_ignored(llm_env):
    env = llm_env
    first, _ = await env.service.create(env.snapshot.id, "BTCUSDT")
    await env.service.run_once("first")
    other_settings = env.service.settings.model_copy(update={"max_daily_requests": 199})
    second, runner = env.build(settings=other_settings)
    run, replay = await second.create(env.snapshot.id, "BTCUSDT")
    assert not replay and run.run_id != first.run_id
    await second.run_once("second")
    saved = await second.get(run.run_id)
    assert saved.status == "completed" and all(stage.status == "cached" for stage in saved.stages)
    assert not runner.calls and all(stage.reserved_amount == 0 for stage in saved.stages)
    env.clock[0] += timedelta(seconds=301)
    third, runner = env.build(
        settings=other_settings.model_copy(update={"max_daily_requests": 198})
    )
    run, _ = await third.create(env.snapshot.id, "BTCUSDT")
    await third.run_once("third")
    assert (await third.get(run.run_id)).status == "completed" and len(runner.calls) == 6
    assert await env.db.scalar(select(func.count()).select_from(LlmStageCacheRecord)) == 6


async def test_model_change_invalidates_its_stage_cache(llm_env):
    env = llm_env
    await env.service.create(env.snapshot.id, "BTCUSDT")
    await env.service.run_once("first")
    settings = env.service.settings.model_copy(update={"model_news_extract": "other/model"})
    second, runner = env.build(settings=settings)
    run, _ = await second.create(env.snapshot.id, "BTCUSDT")
    await second.run_once("second")
    assert (await second.get(run.run_id)).status == "completed"
    assert runner.calls == ["news_extract"]


@pytest.mark.parametrize(
    "change",
    [
        {"api_url": "https://another.example/completions"},
        {"provider": "another-provider"},
        {"max_output_tokens": 2500},
    ],
)
async def test_semantic_provider_configuration_invalidates_cached_outputs(llm_env, change):
    env = llm_env
    await env.service.create(env.snapshot.id, "BTCUSDT")
    await env.service.run_once("first")
    second, runner = env.build(settings=env.service.settings.model_copy(update=change))
    run, _ = await second.create(env.snapshot.id, "BTCUSDT")
    await second.run_once("second")
    assert (await second.get(run.run_id)).status == "completed" and len(runner.calls) == 6


async def test_configuration_change_fails_queued_work_before_transport(llm_env):
    env = llm_env
    run, _ = await env.service.create(env.snapshot.id, "BTCUSDT")
    replacement, runner = env.build(
        settings=env.service.settings.model_copy(update={"model_decision": "other/model"})
    )
    assert await replacement.run_once("replacement")
    saved = await replacement.get(run.run_id)
    assert saved.error_code == "configuration_changed" and saved.decision.action == "no_trade"
    assert not runner.calls


async def test_execution_permission_is_rejected_by_database_constraint(llm_env):
    env = llm_env
    run, _ = await env.service.create(env.snapshot.id, "BTCUSDT")
    async with env.sessions() as session:
        with pytest.raises(IntegrityError):
            await session.execute(
                update(LlmRunRecord)
                .where(LlmRunRecord.run_id == run.run_id)
                .values(execution_allowed=True)
            )
        await session.rollback()
    assert (await env.service.get(run.run_id)).execution_allowed is False


async def test_run_budget_blocks_transport_and_survives_reader_restart(llm_env):
    env = llm_env
    service, runner = env.build(
        settings=env.service.settings.model_copy(update={"run_budget": Decimal(2)})
    )
    run, _ = await service.create(env.snapshot.id, "BTCUSDT")
    await service.run_once("first")
    assert runner.calls == ["news_extract", "news_match"]
    saved = await service.get(run.run_id)
    assert saved.status == "failed" and saved.error_code == "llm_budget_exceeded"
    assert saved.stages[2].attempts == 0 and saved.decision.action == "no_trade"
    reader = LlmService(
        env.sessions,
        service.settings,
        repository_factory=LlmRepository,
        environment="paper",
        registry=runner.registry(),
        configuration_hash=runner.configuration_hash(),
    )
    assert (await reader.get(run.run_id)).stages == saved.stages
    assert await env.db.scalar(select(func.sum(LlmReservationRecord.reserved_amount))) == 2


async def test_parallel_runs_share_atomic_daily_request_limit(llm_env):
    env = llm_env
    service, runner = env.build(
        settings=env.service.settings.model_copy(update={"max_daily_requests": 3})
    )
    runs = [(await service.create(env.snapshot.id, symbol))[0] for symbol in ("BTCUSDT", "ETHUSDT")]
    await asyncio.gather(service.run_once("first"), service.run_once("second"))
    assert len(runner.calls) == 3
    assert await env.db.scalar(select(func.count()).select_from(LlmReservationRecord)) == 3
    saved = await asyncio.gather(*(service.get(run.run_id) for run in runs))
    assert all(run.error_code == "llm_budget_exceeded" for run in saved)


async def test_parallel_runs_share_atomic_daily_currency_budget(llm_env):
    env = llm_env
    service, runner = env.build(
        settings=env.service.settings.model_copy(update={"daily_budget": Decimal(2)})
    )
    await service.create(env.snapshot.id, "BTCUSDT")
    await service.create(env.snapshot.id, "ETHUSDT")
    await asyncio.gather(service.run_once("first"), service.run_once("second"))
    assert len(runner.calls) == 2
    assert await env.db.scalar(select(func.sum(LlmReservationRecord.reserved_amount))) == 2


async def _shared_budget_reservations(
    env, *, max_daily_requests=10, daily_budget=Decimal(10), run_budget=Decimal(10), selector_cap=10
):
    await env.service.create(env.snapshot.id, "BTCUSDT")
    async with env.sessions() as session:
        claim = await LlmRepository(session, "paper").claim(
            "worker", env.clock[0], lease_seconds=10, max_concurrency=1
        )
    assert claim is not None
    stage = claim.run.stages[0]

    async def journal():
        async with env.sessions() as session:
            return await LlmRepository(session, "paper").reserve(
                claim,
                LlmAttemptReservation(stage.prompt_key, stage.model_id, 1, Decimal(1), "RUB"),
                env.clock[0],
                provider="polza",
                currency="RUB",
                daily_budget=daily_budget,
                run_budget=run_budget,
                max_daily_requests=max_daily_requests,
            )

    async def selector(slot=1, currency="RUB"):
        async with env.sessions() as session, session.begin():
            return await reserve_selector_attempt(
                session,
                provider="polza",
                currency=currency,
                now=env.clock[0],
                slot=slot,
                requested_amount=Decimal(1),
                daily_budget=daily_budget,
                max_daily_requests=max_daily_requests,
                selector_max_calls_per_day=selector_cap,
            )

    return journal, selector


@pytest.mark.parametrize("selector_first", [False, True])
@pytest.mark.parametrize(
    ("max_daily_requests", "daily_budget", "reason"),
    [(1, Decimal(10), "daily_request_limit"), (10, Decimal(1), "daily_budget_exceeded")],
)
async def test_selector_and_journal_share_both_daily_limits(
    llm_env, selector_first, max_daily_requests, daily_budget, reason
):
    env = llm_env
    journal, selector = await _shared_budget_reservations(
        env, max_daily_requests=max_daily_requests, daily_budget=daily_budget
    )
    if selector_first:
        assert await selector()
        with pytest.raises(LlmReservationRejectedError, match=reason):
            await journal()
    else:
        assert await journal()
        assert not await selector()
    journal_count = await env.db.scalar(select(func.count()).select_from(LlmReservationRecord))
    selector_count = await env.db.scalar(
        select(func.count()).select_from(StrategySelectorAttemptRecord)
    )
    assert journal_count == int(not selector_first)
    assert selector_count == int(selector_first)


async def test_selector_and_journal_serialize_concurrent_admission(llm_env):
    journal, selector = await _shared_budget_reservations(llm_env, max_daily_requests=1)
    general_result, selector_result = await asyncio.gather(
        journal(), selector(), return_exceptions=True
    )
    if isinstance(general_result, LlmReservationRejectedError):
        assert general_result.code == "daily_request_limit" and selector_result is True
    else:
        assert isinstance(general_result, tuple) and selector_result is False


async def test_selector_cap_and_journal_per_run_budget_remain_independent(llm_env):
    journal, selector = await _shared_budget_reservations(
        llm_env, run_budget=Decimal(1), selector_cap=1
    )
    assert await selector()
    assert not await selector(slot=2, currency="USD")
    assert await journal()
    with pytest.raises(LlmReservationRejectedError, match="run_budget_exceeded"):
        await journal()


async def test_retry_is_reserved_again_before_transport_and_blocked_by_budget(llm_env):
    env = llm_env
    service, runner = env.build(
        settings=env.service.settings.model_copy(update={"run_budget": Decimal(1)})
    )
    attempts = []

    async def retry(prompt_key, payload, *, before_attempt):
        model = runner.registry()[0].model_id
        for attempt in (1, 2):
            await before_attempt(
                LlmAttemptReservation(prompt_key, model, attempt, Decimal(1), "RUB")
            )
            attempts.append(attempt)
        raise AssertionError("Budget must reject the second attempt before transport.")

    runner.run = retry
    run, _ = await service.create(env.snapshot.id, "BTCUSDT")
    await service.run_once("worker")
    saved = await service.get(run.run_id)
    assert attempts == [1] and saved.error_code == "llm_budget_exceeded"
    assert saved.stages[0].attempts == 1 and saved.stages[0].reserved_amount == 1
    assert await env.db.scalar(select(func.count()).select_from(LlmReservationRecord)) == 1


async def test_run_timeout_saves_failed_attempt_and_no_trade(llm_env):
    env = llm_env
    service, runner = env.build(
        settings=env.service.settings.model_copy(update={"run_timeout_seconds": 0.1})
    )
    runner.pause_at = "news_extract"
    run, _ = await service.create(env.snapshot.id, "BTCUSDT")
    await service.run_once("worker")
    saved = await service.get(run.run_id)
    assert saved.error_code == "run_timeout" and saved.status == "failed"
    assert saved.decision.action == "no_trade" and saved.stages[0].reserved_amount == 1


async def test_lifespan_worker_shutdown_releases_its_owned_work(llm_env):
    env = llm_env
    env.runner.pause_at = "news_summary"
    run, _ = await env.service.create(env.snapshot.id, "BTCUSDT")
    worker = LlmWorker(env.service)
    worker.start()
    await asyncio.wait_for(env.runner.paused.wait(), 5)
    await asyncio.wait_for(worker.close(), 5)
    saved = await env.service.get(run.run_id)
    assert saved.status == "queued" and saved.stages[0].status == "completed"


async def test_currency_mismatch_fails_closed_before_any_attempt(llm_env):
    env = llm_env
    await env.service.create(env.snapshot.id, "BTCUSDT")
    async with env.sessions() as session:
        claim = await LlmRepository(session, "paper").claim(
            "worker", env.clock[0], lease_seconds=10, max_concurrency=1
        )
    stage = claim.run.stages[0]
    async with env.sessions() as session:
        with pytest.raises(LlmReservationRejectedError, match="budget_currency_mismatch"):
            await LlmRepository(session, "paper").reserve(
                claim,
                LlmAttemptReservation(stage.prompt_key, stage.model_id, 1, Decimal(1), "USD"),
                env.clock[0],
                provider="polza",
                currency="RUB",
                daily_budget=Decimal(10),
                run_budget=Decimal(10),
                max_daily_requests=10,
            )
    assert await env.db.scalar(select(func.count()).select_from(LlmReservationRecord)) == 0


async def test_known_actual_cost_is_separate_from_budget_reservation(llm_env):
    env = llm_env
    env.runner.actual_cost = Decimal("0.125")
    run, _ = await env.service.create(env.snapshot.id, "BTCUSDT")
    await env.service.run_once("worker")
    saved = await env.service.get(run.run_id)
    assert all(stage.cost_amount == Decimal("0.125") for stage in saved.stages)
    assert all(stage.reserved_amount == 1 and not stage.cost_estimated for stage in saved.stages)
    assert await env.db.scalar(select(func.sum(LlmReservationRecord.actual_amount))) == Decimal(
        "0.750"
    )


async def test_environment_isolates_private_journals(llm_env):
    env = llm_env
    run, _ = await env.service.create(env.snapshot.id, "BTCUSDT")
    other, _ = env.build(environment="demo")
    assert await other.list(20, 0) == []
    with pytest.raises(NotFoundError):
        await other.get(run.run_id)


async def test_input_expiry_before_attempt_prevents_spending(llm_env):
    env = llm_env
    context = env.context.model_copy(update={"valid_until": env.clock[0] + timedelta(seconds=1)})
    service, runner = env.build(input_value=context)
    run, _ = await service.create(env.snapshot.id, "BTCUSDT")
    original = runner.run

    async def delayed(prompt_key, payload, *, before_attempt):
        env.clock[0] = context.valid_until
        return await original(prompt_key, payload, before_attempt=before_attempt)

    runner.run = delayed
    await service.run_once("worker")
    saved = await service.get(run.run_id)
    assert saved.error_code == "snapshot_stale" and saved.decision.action == "no_trade"
    assert not runner.calls


async def test_stale_model_output_is_not_reused_or_cached(llm_env):
    env = llm_env
    original = env.runner.output

    def stale(key, payload):
        return original(key, payload) | {"valid_until": env.clock[0].isoformat()}

    env.runner.output = stale
    run, _ = await env.service.create(env.snapshot.id, "BTCUSDT")
    await env.service.run_once("worker")
    saved = await env.service.get(run.run_id)
    assert saved.error_code == "response_stale" and saved.decision.action == "no_trade"
    assert await env.db.scalar(select(func.count()).select_from(LlmStageCacheRecord)) == 0
