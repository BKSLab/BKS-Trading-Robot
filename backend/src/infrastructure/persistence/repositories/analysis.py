"""Transactional immutable mock-analysis storage; no provider/client code."""

import hashlib
from typing import NoReturn

from sqlalchemy import BigInteger, cast, func, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from src.db.models.analysis import AnalysisRunRecord
from src.domain.analysis import AnalysisInput, AnalysisResult, AnalysisRun
from src.domain.common import TradingEnvironment
from src.exceptions import RepositoryError


def analysis_from_row(row: AnalysisRunRecord) -> AnalysisRun:
    return AnalysisRun.model_validate(
        {
            "analysis_run_id": row.analysis_run_id,
            "snapshot_id": row.snapshot_id,
            "environment": row.environment,
            "symbol": row.symbol,
            "mode": row.mode,
            "analysis_version": row.analysis_version,
            "input_hash": row.input_hash,
            "input": AnalysisInput.model_validate(row.input_payload),
            "result": AnalysisResult.model_validate(row.result_payload),
            "generated_at": row.generated_at,
            "latency_ms": row.latency_ms,
            "error_code": row.error_code,
            "correlation_id": row.correlation_id,
            "execution_allowed": row.execution_allowed,
        }
    )


class AnalysisRepository:
    """A transaction lock serializes the same bounded input across API processes."""

    def __init__(self, session: AsyncSession, environment: TradingEnvironment) -> None:
        self._session, self._environment = session, environment

    async def lock_input(self, input_hash: str, version: str) -> None:
        """Hold a per-input advisory lock until the run and decision commit together."""
        digest = hashlib.blake2b(
            f"analysis:{self._environment}:{input_hash}:{version}".encode(), digest_size=8
        ).digest()
        try:
            await self._session.execute(
                select(
                    func.pg_advisory_xact_lock(
                        cast(int.from_bytes(digest, "big", signed=True), BigInteger)
                    )
                )
            )
        except SQLAlchemyError as error:
            await self._fail(error)

    async def by_input(self, input_hash: str, version: str) -> AnalysisRun | None:
        """Find an immutable replay result within this environment."""
        try:
            row = await self._session.scalar(
                select(AnalysisRunRecord).where(
                    AnalysisRunRecord.environment == self._environment,
                    AnalysisRunRecord.input_hash == input_hash,
                    AnalysisRunRecord.analysis_version == version,
                )
            )
            return analysis_from_row(row) if row else None
        except SQLAlchemyError as error:
            await self._fail(error)

    async def get(self, analysis_run_id: str) -> AnalysisRun | None:
        """Read one run without revealing another execution environment."""
        try:
            row = await self._session.scalar(
                select(AnalysisRunRecord).where(
                    AnalysisRunRecord.analysis_run_id == analysis_run_id,
                    AnalysisRunRecord.environment == self._environment,
                )
            )
            return analysis_from_row(row) if row else None
        except SQLAlchemyError as error:
            await self._fail(error)

    async def list(self, limit: int, offset: int) -> list[AnalysisRun]:
        """Read an indexed environment/time journal page."""
        try:
            rows = await self._session.scalars(
                select(AnalysisRunRecord)
                .where(
                    AnalysisRunRecord.environment == self._environment,
                )
                .order_by(AnalysisRunRecord.generated_at.desc(), AnalysisRunRecord.analysis_run_id)
                .limit(limit)
                .offset(offset)
            )
            return [analysis_from_row(row) for row in rows]
        except SQLAlchemyError as error:
            await self._fail(error)

    async def save(self, run: AnalysisRun) -> None:
        """Flush the validated run; the command service owns the final atomic commit."""
        if run.environment != self._environment:
            raise RepositoryError("Analysis environment mismatch.")
        try:
            self._session.add(
                AnalysisRunRecord(
                    analysis_run_id=run.analysis_run_id,
                    snapshot_id=run.snapshot_id,
                    environment=run.environment,
                    symbol=run.symbol,
                    mode=run.mode,
                    analysis_version=run.analysis_version,
                    input_hash=run.input_hash,
                    input_payload=run.input.model_dump(mode="json"),
                    result_payload=run.result.model_dump(mode="json"),
                    generated_at=run.generated_at,
                    latency_ms=run.latency_ms,
                    error_code=run.error_code,
                    correlation_id=run.correlation_id,
                    execution_allowed=False,
                )
            )
            await self._session.flush()
        except SQLAlchemyError as error:
            await self._fail(error)

    async def commit(self) -> None:
        """Commit analysis, signal, decision and audit in one transaction."""
        try:
            await self._session.commit()
        except SQLAlchemyError as error:
            await self._fail(error)

    async def _fail(self, error: SQLAlchemyError) -> NoReturn:
        await self._session.rollback()
        raise RepositoryError("Analysis journal persistence failed.") from error
