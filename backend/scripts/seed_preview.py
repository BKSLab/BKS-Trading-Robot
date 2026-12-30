"""Populate only the isolated PAPER preview database; repeat runs preserve all owner edits.

Run explicitly as ``python -m scripts.seed_preview`` after Alembic upgrade.
Configuration comes from process environment, never a dotenv file.
"""

import asyncio
import logging
import os
from datetime import timedelta

from sqlalchemy import BigInteger, cast, func, select
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine
from src.core.clock import UtcNow, system_utc_now
from src.core.settings import DBSettings, RiskSettings
from src.db.base import Base
from src.db.models import TradingAuditRecord
from src.infrastructure.paper import PaperExecutionConfig
from src.infrastructure.persistence.repositories.paper import PaperStateRepository
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from src.infrastructure.preview.seed import ACTOR, seed_scenarios

logger = logging.getLogger(__name__)
PREVIEW_DATABASE = "bks_trading_preview"
_LOCK_ID = 0x424B535052455631
_ACTION = "preview.seed.completed"
_VERSION = "1"


class PreviewSeedRefused(RuntimeError):
    """A guard failed; the database has not been reseeded or reset."""


async def seed_preview(
    engine: AsyncEngine,
    *,
    preview_mode: bool,
    trading_mode: str,
    config: PaperExecutionConfig,
    utc_now: UtcNow = system_utc_now,
) -> bool:
    """Atomically seed an empty preview database, or return false for a completed seed.

    Nested repository commits release savepoints. Only the successful outer
    transaction publishes the account, history, context and completion marker.
    """
    if not preview_mode or trading_mode != "paper":
        raise PreviewSeedRefused("Preview seed requires preview mode and PAPER execution.")
    async with engine.begin() as connection:
        if await connection.scalar(select(func.current_database())) != PREVIEW_DATABASE:
            raise PreviewSeedRefused(
                "Preview seed refuses any database except bks_trading_preview."
            )
        await connection.execute(select(func.pg_advisory_xact_lock(cast(_LOCK_ID, BigInteger))))
        sessions = async_sessionmaker(
            connection, expire_on_commit=False, join_transaction_mode="create_savepoint"
        )
        async with sessions() as session:
            marker = await session.scalar(
                select(TradingAuditRecord).where(TradingAuditRecord.action == _ACTION)
            )
            if marker is not None:
                payload = marker.payload or {}
                if (
                    marker.actor != ACTOR
                    or payload.get("version") != _VERSION
                    or payload.get("environment") != "paper"
                    or await PaperStateRepository(session).load() is None
                ):
                    raise PreviewSeedRefused("Preview seed marker or account is incompatible.")
                return False
        # Even unrelated history is never adopted as preview data or silently reset.
        for table in Base.metadata.sorted_tables:
            if await connection.scalar(select(select(table).exists())):
                raise PreviewSeedRefused(
                    "Preview seed requires an empty database or its own marker."
                )
        now = utc_now()
        await seed_scenarios(sessions, now, config)
        async with sessions() as session:
            await TradingJournalRepository(session).record_audit_entry(
                actor=ACTOR,
                action=_ACTION,
                payload={"version": _VERSION, "environment": "paper", "synthetic": True},
                created_at=now,
            )
    return True


async def main() -> None:
    """Use only explicit preview process settings; no exchange clients or keys exist here."""
    if (
        os.environ.get("APP_PREVIEW_MODE", "").lower() != "true"
        or os.environ.get("TRADING_MODE") != "paper"
    ):
        raise PreviewSeedRefused(
            "Set APP_PREVIEW_MODE=true and TRADING_MODE=paper for preview seed."
        )
    # Pydantic's generated field-only signature omits this BaseSettings runtime option.
    database = DBSettings(_env_file=None)  # type: ignore[call-arg]
    if database.postgres_db != PREVIEW_DATABASE:
        raise PreviewSeedRefused("Preview seed requires POSTGRES_DB=bks_trading_preview.")
    risk = RiskSettings(_env_file=None)  # type: ignore[call-arg]
    engine = create_async_engine(database.database_url, pool_size=1, max_overflow=0)
    try:
        created = await seed_preview(
            engine,
            preview_mode=True,
            trading_mode="paper",
            config=PaperExecutionConfig(
                max_data_age=timedelta(seconds=risk.risk_data_max_age_seconds)
            ),
        )
        logger.info("[PREVIEW] synthetic seed %s", "created" if created else "already exists")
    finally:
        await engine.dispose()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    try:
        asyncio.run(main())
    except Exception as error:
        # SQL connection exceptions can embed credentials; never print their text/traceback.
        logger.error("[PREVIEW] seed refused or failed (%s)", type(error).__name__)
        raise SystemExit(1) from None
