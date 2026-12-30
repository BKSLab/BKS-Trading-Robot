"""Observation-only six-stage pipeline with durable work, exact cache and spending limits."""

import asyncio
import hashlib
import json
import logging
from collections.abc import Awaitable, Callable
from contextlib import suppress
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any
from uuid import NAMESPACE_URL, uuid4, uuid5

from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.core.clock import UtcNow, system_utc_now
from src.core.llm_settings import LlmSettings
from src.domain.llm import (
    LlmAttemptReservation,
    LlmDecision,
    LlmEnvironment,
    LlmInput,
    LlmPromptMetadata,
    LlmRun,
    LlmStage,
    LlmSymbol,
    LlmValidation,
    LlmValidationCheck,
)
from src.exceptions import DomainValidationError, NotFoundError, RepositoryError
from src.exceptions.llm import (
    LlmApiRequestError,
    LlmBudgetError,
    LlmBudgetExceededError,
    LlmInputError,
    LlmUnavailableError,
)
from src.schemas.llm_api import LlmConfigLimits, LlmConfigResponse
from src.services.ports.llm import PromptRunner
from src.services.ports.llm_journal import (
    LlmClaim,
    LlmLeaseLostError,
    LlmRepositoryFactory,
    LlmReservationRejectedError,
)

logger = logging.getLogger(__name__)
InputBuilder = Callable[[int, LlmSymbol], Awaitable[LlmInput]]
DecisionValidator = Callable[[LlmInput, LlmDecision, datetime], LlmValidation]
_STAGES = ("news_extract", "news_match", "news_summary", "situation", "decision", "explanation")


def canonical_hash(payload: dict[str, Any]) -> str:
    """Hash JSON facts exactly, independently of dictionary insertion order."""
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()
    return hashlib.sha256(raw).hexdigest()


class LlmService:
    """Reads require no provider; explicit commands use separately injected runtime dependencies."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        settings: LlmSettings,
        *,
        repository_factory: LlmRepositoryFactory,
        environment: LlmEnvironment,
        registry: list[LlmPromptMetadata],
        configuration_hash: str,
        input_builder: InputBuilder | None = None,
        validator: DecisionValidator | None = None,
        runner: PromptRunner | None = None,
        utc_now: UtcNow = system_utc_now,
    ) -> None:
        if tuple(item.prompt_key for item in registry) != _STAGES:
            raise ValueError("LLM registry must contain all six pipeline stages in order.")
        self._sessions, self._settings = sessions, settings
        self._repositories = repository_factory
        self.environment, self._registry = environment, registry
        self._configuration_hash = configuration_hash
        self._input_builder, self._validator, self._runner = input_builder, validator, runner
        self._now = utc_now
        self.work_available = asyncio.Event()

    @property
    def can_process(self) -> bool:
        """Runtime work is possible only with an explicitly complete, enabled graph."""
        return bool(
            self._settings.enabled
            and self._settings.api_key
            and self._settings.api_key.get_secret_value()
            and self._runner is not None
            and self._validator is not None
        )

    @property
    def settings(self) -> LlmSettings:
        """Expose resource settings to the worker, never to an API serializer."""
        return self._settings

    def config(self) -> LlmConfigResponse:
        """Return an explicit allowlist of non-secret configuration fields."""
        settings = self._settings
        return LlmConfigResponse(
            enabled=settings.enabled,
            configured=bool(settings.api_key and settings.api_key.get_secret_value()),
            provider=settings.provider,
            prompts=self._registry,
            limits=LlmConfigLimits(
                timeout_seconds=settings.timeout_seconds,
                run_timeout_seconds=settings.run_timeout_seconds,
                max_output_tokens=settings.max_output_tokens,
                max_concurrency=settings.max_concurrency,
                daily_budget=settings.daily_budget,
                run_budget=settings.run_budget,
                budget_currency=settings.budget_currency,
                max_daily_requests=settings.max_daily_requests,
            ),
            received_at=self._now(),
        )

    async def create(
        self, snapshot_id: int, symbol: LlmSymbol, *, idempotency_key: str | None = None
    ) -> tuple[LlmRun, bool]:
        """Build bounded facts and enqueue exactly once without holding a transaction over I/O."""
        if not self.can_process or self._input_builder is None:
            raise LlmUnavailableError()
        run_id = (
            str(uuid5(NAMESPACE_URL, f"bks:llm:{self.environment}:{idempotency_key}"))
            if idempotency_key else str(uuid4())
        )
        if idempotency_key:
            async with self._sessions() as session:
                existing = await self._repositories(session, self.environment).get_idempotent(
                    run_id
                )
            if existing is not None:
                if existing.snapshot_id != snapshot_id or existing.symbol != symbol:
                    raise DomainValidationError("LLM idempotency key belongs to different work.")
                return existing, True
        context = await self._input_builder(snapshot_id, symbol)
        if context.environment != self.environment or context.snapshot_id != snapshot_id:
            raise DomainValidationError(
                "LLM input does not match its requested snapshot/environment."
            )
        if context.symbol != symbol:
            raise DomainValidationError("LLM input does not match its requested symbol.")
        payload = context.model_dump(mode="json")
        if len(json.dumps(payload, ensure_ascii=False).encode()) > self._settings.max_input_bytes:
            raise LlmInputError("llm_input_too_large")
        run = LlmRun(
            run_id=run_id,
            environment=self.environment,
            snapshot_id=snapshot_id,
            symbol=symbol,
            status="queued",
            requested_at=self._now(),
            as_of=context.as_of,
            valid_until=context.valid_until,
            input_hash=canonical_hash(payload),
            configuration_hash=self._configuration_hash,
            input_payload=context,
            stages=[LlmStage(**item.model_dump(), status="pending") for item in self._registry],
        )
        async with self._sessions() as session:
            result = await self._repositories(session, self.environment).enqueue(
                run, max_queue_size=self._settings.max_queue_size,
                **({"request_key": run_id} if idempotency_key else {}),
            )
        self.work_available.set()
        return result

    async def get(self, run_id: str) -> LlmRun:
        """Read the exact saved input, stages and decision in this environment."""
        async with self._sessions() as session:
            run = await self._repositories(session, self.environment).get(run_id)
        if run is None:
            raise NotFoundError("LLM run not found in this environment.")
        return run

    async def list(self, limit: int, offset: int) -> list[LlmRun]:
        """Read only a bounded journal page, without invoking the model."""
        async with self._sessions() as session:
            return await self._repositories(session, self.environment).list(limit, offset)

    async def _save(self, claim: LlmClaim, run: LlmRun, **cache: Any) -> None:
        async with self._sessions() as session:
            await self._repositories(session, self.environment).save(
                claim, run, self._now(), **cache
            )

    @staticmethod
    def _replace_stage(run: LlmRun, stage: LlmStage) -> LlmRun:
        return run.model_copy(
            update={
                "stages": [
                    stage if item.prompt_key == stage.prompt_key else item for item in run.stages
                ]
            }
        )

    def _input_error(self, context: LlmInput) -> str | None:
        now = self._now()
        if context.valid_until <= now:
            return "snapshot_stale"
        if context.as_of > now:
            return "input_from_future"
        if context.market_source == "unavailable" or not context.market.get("ticker"):
            return "market_unavailable"
        if context.market.get("is_stale") is True:
            return "market_stale"
        health = context.context.get("health")
        if isinstance(health, dict) and health.get("overall") not in (None, "ok", "degraded"):
            return "context_unhealthy"
        if not context.evidence_ids and not context.context.get("aggregate_metrics"):
            return "insufficient_context"
        if not context.portfolio.get("verified"):
            return "portfolio_unverified"
        if "instrument_unavailable" in context.limitations:
            return "instrument_unavailable"
        return None

    async def _fallback(self, claim: LlmClaim, code: str) -> None:
        # Re-read reservations/attempt counts committed immediately before transport.
        run = await self.get(claim.run.run_id)
        now = self._now()
        stages = []
        for stage in run.stages:
            if stage.status == "running":
                stage = stage.model_copy(
                    update={
                        "status": "failed",
                        "error_code": code,
                        "finished_at": now,
                    }
                )
            elif stage.status == "pending":
                stage = stage.model_copy(update={"status": "skipped", "finished_at": now})
            stages.append(stage)
        decision = run.decision or LlmDecision(
            action="no_trade",
            confidence=0.0,
            reason=f"AI analysis did not produce a complete valid result: {code}.",
            evidence_ids=[],
            valid_until=run.valid_until,
            proposed_trade=None,
        )
        prior = run.validation
        validation = LlmValidation(
            accepted_action="no_trade",
            reason_codes=list(dict.fromkeys([code, *(prior.reason_codes if prior else [])]))[:50],
            checks=[
                *(prior.checks[:99] if prior else []),
                LlmValidationCheck(code=code, label="Complete valid AI analysis", passed=False),
            ],
        )
        await self._save(
            claim,
            run.model_copy(
                update={
                    "status": "failed",
                    "finished_at": now,
                    "stages": stages,
                    "decision": decision,
                    "validation": validation,
                    "error_code": code,
                }
            ),
        )

    async def _heartbeat(self, claim: LlmClaim) -> None:
        while True:
            await asyncio.sleep(self._settings.lease_seconds / 3)
            async with self._sessions() as session:
                await self._repositories(session, self.environment).renew(
                    claim, self._now(), lease_seconds=self._settings.lease_seconds
                )

    def _checked_output(
        self, stage: LlmStage, output: dict[str, Any], payload: dict[str, Any]
    ) -> dict[str, Any]:
        assert self._runner is not None
        result = self._runner.validate_output(stage.prompt_key, output, payload)
        if datetime.fromisoformat(result["valid_until"]) <= self._now():
            raise LlmInputError("response_stale")
        return result

    async def _stage(self, claim: LlmClaim, run: LlmRun, stage: LlmStage) -> LlmRun:
        assert self._runner is not None
        position = next(
            i for i, item in enumerate(run.stages) if item.prompt_key == stage.prompt_key
        )
        payload = run.input_payload.model_dump(mode="json") | {
            "upstream": {
                item.prompt_key: item.output_payload
                for item in run.stages[:position]
                if item.status in {"completed", "cached"}
            }
        }
        if stage.prompt_key == "explanation" and run.validation is not None:
            payload["validation"] = run.validation.model_dump(mode="json")
        if stage.status in {"completed", "cached"}:
            self._checked_output(stage, stage.output_payload or {}, payload)
            return run
        key = canonical_hash(
            {
                "inference_identity": self._runner.cache_identity(stage.prompt_key),
                "prompt_key": stage.prompt_key,
                "model_id": stage.model_id,
                "prompt_version": stage.prompt_version,
                "schema_version": "1",
                "input": payload,
            }
        )
        async with self._sessions() as session:
            cached = await self._repositories(session, self.environment).cached(key, self._now())
        if cached is not None:
            cached = self._checked_output(stage, cached, payload)
            now = self._now()
            stage = stage.model_copy(
                update={
                    "status": "cached",
                    "input_payload": payload,
                    "output_payload": cached,
                    "started_at": stage.started_at if stage.attempts else now,
                    "finished_at": now,
                    "latency_ms": stage.latency_ms if stage.attempts else 0,
                    "cost_amount": None if stage.attempts else Decimal(0),
                    "cost_currency": None if stage.attempts else self._settings.budget_currency,
                    "reserved_amount": stage.reserved_amount if stage.attempts else Decimal(0),
                    "reserved_currency": (
                        stage.reserved_currency
                        if stage.attempts
                        else self._settings.budget_currency
                    ),
                    "cost_estimated": False,
                }
            )
            run = self._replace_stage(run, stage)
            await self._save(claim, run)
            return run
        stage = stage.model_copy(
            update={
                "status": "running",
                "started_at": self._now(),
                "input_payload": payload,
            }
        )
        run = self._replace_stage(run, stage)
        await self._save(claim, run)
        last_reservation: int | None = None

        async def before_attempt(reservation: LlmAttemptReservation) -> None:
            nonlocal stage, run, last_reservation
            input_error = self._input_error(run.input_payload)
            if input_error is not None:
                raise LlmInputError(input_error)
            if reservation.prompt_key != stage.prompt_key or reservation.model_id != stage.model_id:
                raise LlmBudgetError()
            if reservation.reservation_amount != self._settings.request_cost_ceiling:
                raise LlmBudgetError()
            try:
                async with self._sessions() as session:
                    last_reservation, reserved = await self._repositories(
                        session, self.environment
                    ).reserve(
                        claim,
                        reservation,
                        self._now(),
                        provider=self._settings.provider,
                        currency=self._settings.budget_currency,
                        daily_budget=self._settings.daily_budget,
                        run_budget=self._settings.run_budget,
                        max_daily_requests=self._settings.max_daily_requests,
                    )
            except LlmReservationRejectedError as error:
                raise LlmBudgetExceededError() from error
            except RepositoryError as error:
                raise LlmBudgetError() from error
            stage = stage.model_copy(
                update={
                    "attempts": stage.attempts + 1,
                    "reserved_amount": reserved,
                    "reserved_currency": self._settings.budget_currency,
                }
            )
            run = self._replace_stage(run, stage)

        result = await self._runner.run(stage.prompt_key, payload, before_attempt=before_attempt)
        output = self._checked_output(stage, result.output_payload, payload)
        now = self._now()
        actual = (
            result.cost_amount if result.cost_currency == self._settings.budget_currency else None
        )
        if actual is not None and last_reservation is not None:
            async with self._sessions() as session:
                await self._repositories(session, self.environment).settle(
                    claim, last_reservation, actual, now
                )
        stage = stage.model_copy(
            update={
                "status": "completed",
                "finished_at": now,
                "latency_ms": result.latency_ms,
                "output_payload": output,
                "tokens_input": result.tokens_input,
                "tokens_output": result.tokens_output,
                "cost_amount": actual if stage.attempts == result.attempts else None,
                "cost_currency": (
                    result.cost_currency
                    if actual is not None and stage.attempts == result.attempts
                    else None
                ),
                "cost_estimated": result.cost_estimated,
            }
        )
        run = self._replace_stage(run, stage)
        await self._save(
            claim,
            run,
            cache_key=key,
            cache_output=output,
            cache_expires=min(
                run.valid_until,
                datetime.fromisoformat(output["valid_until"]),
                now + timedelta(seconds=self._settings.cache_ttl_seconds),
            ),
        )
        return run

    async def _process(self, claim: LlmClaim) -> None:
        run = claim.run
        if run.configuration_hash != self._configuration_hash:
            await self._fallback(claim, "configuration_changed")
            return
        error = self._input_error(run.input_payload)
        if error is not None:
            await self._fallback(claim, error)
            return
        assert self._validator is not None
        for stage in run.stages:
            input_error = self._input_error(run.input_payload)
            if input_error is not None:
                raise LlmInputError(input_error)
            run = await self._stage(claim, run, stage)
            if stage.prompt_key == "decision":
                saved = next(item for item in run.stages if item.prompt_key == "decision")
                decision = LlmDecision.model_validate(saved.output_payload)
                validation = self._validator(run.input_payload, decision, self._now())
                run = run.model_copy(update={"decision": decision, "validation": validation})
                await self._save(claim, run)
        decision_stage = next(item for item in run.stages if item.prompt_key == "decision")
        decision = LlmDecision.model_validate(decision_stage.output_payload)
        validation = self._validator(run.input_payload, decision, self._now())
        if validation.execution_allowed:
            raise LlmInputError("invalid_execution_permission")
        await self._save(
            claim,
            run.model_copy(
                update={
                    "status": "completed",
                    "finished_at": self._now(),
                    "decision": decision,
                    "validation": validation,
                }
            ),
        )

    async def run_once(self, owner: str) -> bool:
        """Claim and process one item; saved stages survive process shutdown/restart."""
        if not self.can_process:
            return False
        async with self._sessions() as session:
            claim = await self._repositories(session, self.environment).claim(
                owner,
                self._now(),
                lease_seconds=self._settings.lease_seconds,
                max_concurrency=self._settings.max_concurrency,
            )
        if claim is None:
            return False
        heartbeat = asyncio.create_task(self._heartbeat(claim))
        try:
            elapsed = (self._now() - (claim.run.started_at or self._now())).total_seconds()
            remaining = self._settings.run_timeout_seconds - elapsed
            if remaining <= 0:
                raise TimeoutError
            async with asyncio.timeout(remaining):
                await self._process(claim)
        except asyncio.CancelledError:
            with suppress(LlmLeaseLostError, RepositoryError):
                async with self._sessions() as session:
                    await self._repositories(session, self.environment).release(claim, self._now())
            raise
        except LlmLeaseLostError:
            logger.warning("⚠️ LLM run %s lost its work lease.", claim.run.run_id)
        except Exception as error:
            if isinstance(error, TimeoutError):
                code = "run_timeout"
            elif isinstance(error, LlmApiRequestError | LlmInputError | LlmBudgetError):
                code = error.code
            elif isinstance(error, ValidationError):
                code = "invalid_response"
            else:
                code = "internal_error"
            logger.warning("⚠️ LLM run %s failed: %s.", claim.run.run_id, code)
            with suppress(LlmLeaseLostError):
                await self._fallback(claim, code)
        finally:
            heartbeat.cancel()
            with suppress(asyncio.CancelledError, LlmLeaseLostError, RepositoryError):
                await heartbeat
        return True


class LlmWorker:
    """Lifespan-owned polling workers; PostgreSQL enforces cross-process admission."""

    def __init__(self, service: LlmService) -> None:
        self._service = service
        self._tasks: list[asyncio.Task[None]] = []
        self._owner = str(uuid4())

    def start(self) -> None:
        """Start bounded workers only when the explicit runtime graph is usable."""
        if not self._tasks and self._service.can_process:
            self._tasks = [
                asyncio.create_task(self._loop(f"{self._owner}:{index}"))
                for index in range(self._service.settings.max_concurrency)
            ]

    async def _loop(self, owner: str) -> None:
        while True:
            try:
                if await self._service.run_once(owner):
                    continue
            except RepositoryError:
                logger.warning("⚠️ LLM worker journal is temporarily unavailable.")
            self._service.work_available.clear()
            with suppress(TimeoutError):
                async with asyncio.timeout(self._service.settings.worker_poll_seconds):
                    await self._service.work_available.wait()

    async def close(self) -> None:
        """Cancel active transport work and release owned durable items for recovery."""
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
