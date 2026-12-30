"""0021 preserves legacy intents and supports the current guarded-intent repository."""

import asyncio
import os
import subprocess
import sys
from pathlib import Path
from uuid import uuid4

import asyncpg
from sqlalchemy import delete
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from src.db.models import OrderIntentRecord
from src.domain.trading.models import OrderIntent, SpotOrderRequest
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from src.infrastructure.persistence.repositories.trading_api import QueuedTradingJournal
from tests.integration.test_demo_runtime_recovery import _NOW
from tests.integration.test_order_admission_guard import _guarded_iteration


def test_admission_guard_upgrade_current_repository_and_empty_guarded_rollback(postgres_url):
    name = "admission_guard_migration_" + uuid4().hex
    source = make_url(postgres_url).set(drivername="postgresql")
    target = source.set(database=name)

    async def query(url, statement, *arguments):
        connection = await asyncpg.connect(url.render_as_string(hide_password=False))
        try:
            return await connection.fetch(statement, *arguments)
        finally:
            await connection.close()

    environment = {
        **os.environ,
        "POSTGRES_HOST": target.host or "localhost",
        "POSTGRES_PORT": str(target.port or 5432),
        "POSTGRES_USER": target.username or "",
        "POSTGRES_PASSWORD": target.password or "",
        "POSTGRES_DB": name,
        "TRADING_MODE": "paper",
        "LLM_ENABLED": "false",
        "AUTOPILOT_ENABLED": "false",
        "BYBIT_OBSERVATION_ENABLED": "false",
    }

    def migrate(direction, revision):
        result = subprocess.run(
            [sys.executable, "-m", "alembic", direction, revision],
            cwd=Path(__file__).resolve().parents[2],
            env=environment,
            capture_output=True,
            text=True,
            timeout=45,
            check=False,
        )
        assert result.returncode == 0, result.stderr

    async def current_repository_roundtrip():
        engine = create_async_engine(target.set(drivername="postgresql+asyncpg"))
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with sessions() as session:
                journal = TradingJournalRepository(session)
                legacy = await journal.get_order_journal("legacy-link")
                assert legacy.intent.request.admission_guard is None
                request = SpotOrderRequest.model_validate(_guarded_iteration().proposal)
                intent = OrderIntent(
                    intent_id="guarded-intent",
                    order_link_id="guarded-link",
                    environment="demo",
                    request=request,
                    created_at=_NOW,
                )
                await QueuedTradingJournal(session).save_intent(intent)
            async with sessions() as session:
                journal = TradingJournalRepository(session)
                restored = await journal.get_order_journal("guarded-link")
                assert restored.intent.request.admission_guard == request.admission_guard
                row = await session.get(OrderIntentRecord, intent.intent_id)
                assert row.admission_guard == request.admission_guard.model_dump(mode="json")
                # Roll back only after explicitly removing this test's guarded work.
                await session.execute(
                    delete(OrderIntentRecord).where(OrderIntentRecord.intent_id == intent.intent_id)
                )
                await session.commit()
        finally:
            await engine.dispose()

    asyncio.run(query(source, f'CREATE DATABASE "{name}"'))
    try:
        migrate("upgrade", "0020_native_stop_trigger")
        asyncio.run(
            query(
                target,
                "INSERT INTO order_intents (intent_id, environment, order_link_id, symbol, side, "
                "order_type, qty, price, time_in_force, order_filter, status, created_at) "
                "VALUES ('legacy-intent', 'demo', 'legacy-link', 'ETHUSDT', 'Buy', 'Limit', "
                "0.08, 100, 'GTC', 'Order', 'PENDING_SUBMISSION', $1)",
                _NOW,
            )
        )
        migrate("upgrade", "0021_order_admission_guard")
        asyncio.run(current_repository_roundtrip())
        migrate("downgrade", "0020_native_stop_trigger")
        assert not asyncio.run(
            query(
                target,
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_name='order_intents' AND column_name='admission_guard'",
            )
        )
        assert (
            asyncio.run(
                query(
                    target,
                    "SELECT order_link_id FROM order_intents WHERE intent_id='legacy-intent'",
                )
            )[0][0]
            == "legacy-link"
        )
        migrate("upgrade", "0021_order_admission_guard")
        assert (
            asyncio.run(
                query(
                    target,
                    "SELECT admission_guard FROM order_intents WHERE intent_id='legacy-intent'",
                )
            )[0][0]
            is None
        )
    finally:
        asyncio.run(query(source, f'DROP DATABASE "{name}" WITH (FORCE)'))
