"""Mandatory no-trade strategy stub and private decision journal reads."""

from uuid import NAMESPACE_URL, uuid5

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.domain.analysis import AnalysisRun
from src.domain.common import TradingEnvironment
from src.domain.decisions import Decision, Signal
from src.exceptions import NotFoundError
from src.services.ports.decisions import DecisionRepositoryFactory


class StrategyEngine:
    """No execution dependency exists; strategy approval is a hard prerequisite."""

    def decide(self, run: AnalysisRun) -> tuple[Signal, Decision]:
        """Record a refusal for every analysis outcome, including a valid mock result."""
        signal = Signal(
            signal_id=str(uuid5(NAMESPACE_URL, f"bks:signal:{run.analysis_run_id}")),
            environment=run.environment,
            symbol=run.symbol,
            snapshot_id=run.snapshot_id,
            analysis_run_id=run.analysis_run_id,
            input_hash=run.input_hash,
            observed_at=run.generated_at,
            analysis_status=run.result.status,
        )
        reasons = ["STRATEGY_SPEC_REQUIRED", "MOCK_ANALYSIS_ONLY"]
        if run.result.status != "mock_observation":
            reasons.append(f"ANALYSIS_{run.result.status.upper()}")
        decision = Decision(
            decision_id=str(uuid5(NAMESPACE_URL, f"bks:decision:{run.analysis_run_id}")),
            signal_id=signal.signal_id,
            snapshot_id=run.snapshot_id,
            analysis_run_id=run.analysis_run_id,
            environment=run.environment,
            symbol=run.symbol,
            created_at=run.generated_at,
            input_hash=run.input_hash,
            reason_codes=reasons,
            correlation_id=run.correlation_id,
        )
        return signal, decision


class DecisionQueryService:
    """Read-only access to the configured environment's decisions and signal trace."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        repositories: DecisionRepositoryFactory,
        environment: TradingEnvironment,
    ) -> None:
        self._sessions, self._repositories, self.environment = sessions, repositories, environment

    async def list(self, limit: int, offset: int) -> list[Decision]:
        """Read a bounded no-trade timeline."""
        async with self._sessions() as session:
            return await self._repositories(session, self.environment).list(limit, offset)

    async def get(self, decision_id: str) -> tuple[Signal, Decision]:
        """Read exact signal/decision provenance without crossing environments."""
        async with self._sessions() as session:
            pair = await self._repositories(session, self.environment).get(decision_id)
        if pair is None:
            raise NotFoundError("Decision not found in this environment.")
        return pair
