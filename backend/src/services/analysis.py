"""Bounded explicit mock command: snapshot -> analysis journal -> no-trade decision."""

import asyncio
import hashlib
import json
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Literal
from uuid import uuid4

from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.core.clock import UtcNow, system_utc_now
from src.domain.analysis import (
    AnalysisInput,
    AnalysisPolicy,
    AnalysisResult,
    AnalysisRun,
    AnalysisStatus,
)
from src.domain.common import TradingEnvironment
from src.domain.context import ContextSnapshot
from src.domain.context.pipeline import MarketContextPayload
from src.domain.decisions import Decision, Signal
from src.exceptions import DomainValidationError, NotFoundError
from src.exceptions.analysis import AnalysisProviderError
from src.services.decisions import StrategyEngine
from src.services.ports.analysis import (
    AnalysisRepositoryFactory,
    LLMAnalysisPort,
    PromptContextProvider,
)
from src.services.ports.context_api import ContextQueries
from src.services.ports.decisions import DecisionRepositoryFactory


@dataclass(frozen=True)
class MockAnalysisCommandResult:
    analysis: AnalysisRun
    signal: Signal
    decision: Decision
    is_replay: bool


class AnalysisService:
    """Only a local mock adapter is composed; no order API is available to this service."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        analyses: AnalysisRepositoryFactory,
        decisions: DecisionRepositoryFactory,
        queries: ContextQueries,
        contexts: PromptContextProvider,
        adapter: LLMAnalysisPort,
        engine: StrategyEngine,
        policy: AnalysisPolicy,
        *,
        environment: TradingEnvironment,
        utc_now: UtcNow = system_utc_now,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self._sessions, self._analyses, self._decisions = sessions, analyses, decisions
        self._queries, self._contexts, self._adapter = queries, contexts, adapter
        self._engine, self._policy, self.environment = engine, policy, environment
        self._utc_now, self._monotonic = utc_now, monotonic

    async def _input(
        self, snapshot: ContextSnapshot, symbol: Literal["BTCUSDT", "ETHUSDT"]
    ) -> AnalysisInput:
        raw = json.dumps(
            snapshot.payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True
        ).encode()
        digest = hashlib.sha256(raw).hexdigest()
        payload = None
        limitations = []
        if len(raw) > self._policy.max_input_bytes:
            limitations.append("snapshot_input_exceeds_budget")
        elif snapshot.as_of > self._utc_now():
            limitations.append("snapshot_from_future")
        else:
            # Validate historical input at its own boundary. Current freshness
            # is checked separately, so replay hashes do not change with time.
            validated = await self._contexts.get_context(
                symbol, snapshot.as_of, snapshot_id=snapshot.id
            )
            if validated is None:
                limitations.append("invalid_snapshot")
            else:
                try:
                    payload = MarketContextPayload.model_validate(validated.payload)
                except ValidationError:
                    limitations.append("invalid_snapshot")
        if snapshot.id is None:
            raise DomainValidationError("Mock analysis requires a durable snapshot id.")
        values: dict[str, Any] = {
            "snapshot_id": snapshot.id,
            "symbol": symbol,
            "as_of": snapshot.as_of,
            "valid_until": snapshot.valid_until,
            "source_input_hash": digest,
            "context": payload,
            "limitations": limitations,
        }
        try:
            value = AnalysisInput.model_validate(values)
        except ValidationError:
            value = AnalysisInput.model_validate(
                values | {"context": None, "limitations": ["invalid_snapshot"]}
            )
        if len(value.model_dump_json().encode()) > self._policy.max_input_bytes:
            value = value.model_copy(
                update={"context": None, "limitations": ["snapshot_input_exceeds_budget"]}
            )
        return value

    @staticmethod
    def _fallback(context: AnalysisInput, status: AnalysisStatus, reason: str) -> AnalysisResult:
        return AnalysisResult(
            status=status,
            as_of=context.as_of,
            valid_until=context.valid_until,
            summary="MOCK ONLY: no valid observation.",
            limitations=["mock_only", reason, "strategy_spec_required"],
        )

    async def _analyze(self, context: AnalysisInput) -> tuple[AnalysisResult, str | None]:
        now = self._utc_now()
        if context.valid_until <= now:
            return self._fallback(context, "stale", "snapshot_stale"), "snapshot_stale"
        if context.context is None:
            return self._fallback(context, "invalid", "invalid_snapshot"), "invalid_snapshot"
        if context.context.health.overall != "ok" or not (
            context.context.evidence or context.context.aggregate_metrics
        ):
            return self._fallback(context, "insufficient_data", "insufficient_data"), None
        try:
            async with asyncio.timeout(self._policy.mock_timeout_seconds):
                raw = await self._adapter.analyze(context)
        except TimeoutError:
            return self._fallback(context, "failed", "analysis_timeout"), "analysis_timeout"
        except AnalysisProviderError:
            return self._fallback(context, "failed", "analysis_failed"), "analysis_failed"
        if not raw:
            return self._fallback(context, "invalid", "empty_response"), "empty_response"
        try:
            result = AnalysisResult.model_validate(raw)
            allowed = {fact.id for fact in context.context.evidence if fact.id is not None}
            text_size = len(result.summary) + sum(len(value) for value in result.limitations)
            if (
                text_size > self._policy.max_result_chars
                or result.as_of != context.as_of
                or result.valid_until > context.valid_until
                or not set(result.evidence_ids).issubset(allowed)
            ):
                return self._fallback(context, "invalid", "invalid_response"), "invalid_response"
            if result.valid_until <= self._utc_now():
                return self._fallback(context, "stale", "response_stale"), "response_stale"
            return result, None
        except ValidationError:
            return self._fallback(context, "invalid", "invalid_response"), "invalid_response"

    async def mock(
        self,
        snapshot_id: int,
        symbol: Literal["BTCUSDT", "ETHUSDT"],
        *,
        actor: str,
        correlation_id: str | None,
    ) -> MockAnalysisCommandResult:
        """Deduplicate input/version and atomically journal mock analysis plus no_trade."""
        snapshot = await self._queries.get_snapshot(snapshot_id)
        if snapshot is None:
            raise NotFoundError("Context snapshot not found.")
        if symbol not in snapshot.symbols:
            raise DomainValidationError("Snapshot does not cover the requested symbol.")
        context = await self._input(snapshot, symbol)
        encoded_input = json.dumps(
            context.model_dump(mode="json"),
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
        ).encode()
        input_hash = hashlib.sha256(encoded_input).hexdigest()
        async with self._sessions() as session:
            analyses, decisions = (
                self._analyses(session, self.environment),
                self._decisions(session, self.environment),
            )
            await analyses.lock_input(input_hash, "mock-1")
            run = await analyses.by_input(input_hash, "mock-1")
            replay = run is not None
            if run is None:
                start = self._monotonic()
                result, error = await self._analyze(context)
                run = AnalysisRun(
                    analysis_run_id=str(uuid4()),
                    snapshot_id=snapshot_id,
                    environment=self.environment,
                    symbol=symbol,
                    input_hash=input_hash,
                    input=context,
                    result=result,
                    generated_at=self._utc_now(),
                    latency_ms=max(0, int((self._monotonic() - start) * 1000)),
                    error_code=error,
                    correlation_id=correlation_id,
                )
                await analyses.save(run)
            pair = await decisions.by_analysis(run.analysis_run_id)
            if pair is None:
                signal, decision = self._engine.decide(run)
                await decisions.save(signal, decision, actor=actor)
            else:
                signal, decision = pair
            await analyses.commit()
        return MockAnalysisCommandResult(run, signal, decision, replay)

    async def get(self, analysis_run_id: str) -> AnalysisRun:
        """Read the exact input/result and versions within this environment."""
        async with self._sessions() as session:
            run = await self._analyses(session, self.environment).get(analysis_run_id)
        if run is None:
            raise NotFoundError("Analysis run not found in this environment.")
        return run

    async def list(self, limit: int, offset: int) -> list[AnalysisRun]:
        """Read a bounded private journal page."""
        async with self._sessions() as session:
            return await self._analyses(session, self.environment).list(limit, offset)

    def is_stale(self, run: AnalysisRun) -> bool:
        """Evaluate current UI freshness without changing the immutable journal result."""
        return run.result.valid_until <= self._utc_now() or run.result.status != "mock_observation"
