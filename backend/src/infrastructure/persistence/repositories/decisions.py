"""Immutable signal/no-trade journal projection with scoped reads."""

from typing import NoReturn

from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement

from src.db.models.decisions import DecisionRecord, SignalRecord
from src.db.models.trading import TradingAuditRecord
from src.domain.common import TradingEnvironment
from src.domain.decisions import Decision, Signal
from src.exceptions import RepositoryError


def decision_from_row(row: DecisionRecord) -> Decision:
    return Decision.model_validate(
        {
            "decision_id": row.decision_id,
            "signal_id": row.signal_id,
            "snapshot_id": row.snapshot_id,
            "analysis_run_id": row.analysis_run_id,
            "environment": row.environment,
            "symbol": row.symbol,
            "created_at": row.created_at,
            "action": row.action,
            "strategy_version": row.strategy_version,
            "execution_allowed": row.execution_allowed,
            "reason_codes": row.reason_codes,
            "input_hash": row.input_hash,
            "trace": row.trace,
            "correlation_id": row.correlation_id,
        }
    )


class DecisionRepository:
    """Writes share the analysis transaction; there is no independent commit here."""

    def __init__(self, session: AsyncSession, environment: TradingEnvironment) -> None:
        self._session, self._environment = session, environment

    async def _pair(self, condition: ColumnElement[bool]) -> tuple[Signal, Decision] | None:
        try:
            pair = (
                await self._session.execute(
                    select(SignalRecord, DecisionRecord)
                    .join(
                        DecisionRecord,
                        DecisionRecord.signal_id == SignalRecord.signal_id,
                    )
                    .where(
                        condition,
                        DecisionRecord.environment == self._environment,
                        SignalRecord.environment == self._environment,
                    )
                )
            ).one_or_none()
            if pair is None:
                return None
            return Signal.model_validate(pair[0]), decision_from_row(pair[1])
        except SQLAlchemyError as error:
            await self._fail(error)

    async def by_analysis(self, analysis_run_id: str) -> tuple[Signal, Decision] | None:
        """Recover the stable decision associated with a replayed analysis."""
        return await self._pair(DecisionRecord.analysis_run_id == analysis_run_id)

    async def get(self, decision_id: str) -> tuple[Signal, Decision] | None:
        """Read a decision and its signal within the configured environment."""
        return await self._pair(DecisionRecord.decision_id == decision_id)

    async def list(self, limit: int, offset: int) -> list[Decision]:
        """Read an indexed decision timeline."""
        try:
            rows = await self._session.scalars(
                select(DecisionRecord)
                .where(
                    DecisionRecord.environment == self._environment,
                )
                .order_by(DecisionRecord.created_at.desc(), DecisionRecord.decision_id)
                .limit(limit)
                .offset(offset)
            )
            return [decision_from_row(row) for row in rows]
        except SQLAlchemyError as error:
            await self._fail(error)

    async def save(self, signal: Signal, decision: Decision, *, actor: str) -> None:
        """Persist the observation/refusal and audit without touching execution tables."""
        if signal.environment != self._environment or decision.environment != self._environment:
            raise RepositoryError("Decision environment mismatch.")
        try:
            self._session.add(
                SignalRecord(**signal.model_dump(exclude={"kind", "execution_allowed"}))
            )
            await self._session.flush()
            self._session.add(
                DecisionRecord(
                    **decision.model_dump(
                        mode="json",
                        exclude={"engine_mode", "outcome", "created_at"},
                    ),
                    created_at=decision.created_at,
                )
            )
            self._session.add(
                TradingAuditRecord(
                    actor=actor,
                    action="decision_no_trade",
                    created_at=decision.created_at,
                    payload={
                        "analysis_run_id": decision.analysis_run_id,
                        "decision_id": decision.decision_id,
                        "snapshot_id": decision.snapshot_id,
                        "execution_allowed": False,
                    },
                )
            )
            await self._session.flush()
        except SQLAlchemyError as error:
            await self._fail(error)

    async def _fail(self, error: SQLAlchemyError) -> NoReturn:
        await self._session.rollback()
        raise RepositoryError("Decision journal persistence failed.") from error
