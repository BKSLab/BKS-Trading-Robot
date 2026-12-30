"""Upgrade and rollback 0019 on a separate PostgreSQL database, preserving old guards."""

import asyncio
import os
import subprocess
import sys
from pathlib import Path
from uuid import uuid4

import asyncpg
from sqlalchemy.engine import make_url

BACKEND_ROOT = Path(__file__).resolve().parents[2]


def test_autopilot_migration_upgrade_downgrade(postgres_url):
    database_name = "autopilot_migration_" + uuid4().hex
    source = make_url(postgres_url).set(drivername="postgresql")
    target = source.set(database=database_name)

    async def execute(statement):
        connection = await asyncpg.connect(source.render_as_string(hide_password=False))
        try:
            await connection.execute(statement)
        finally:
            await connection.close()

    async def schema():
        connection = await asyncpg.connect(target.render_as_string(hide_password=False))
        try:
            tables = await connection.fetch(
                "SELECT table_name FROM information_schema.tables WHERE table_schema='public'"
            )
            guards = await connection.fetch(
                "SELECT conname, pg_get_constraintdef(oid) FROM pg_constraint "
                "WHERE conname IN ('ck_llm_run_observation_only', 'ck_manual_exit_execution_mode', "
                "'ck_autopilot_control_demo', 'ck_autopilot_iteration_demo', "
                "'ck_autopilot_iteration_symbol', "
                "'uq_autopilot_iteration_idempotency', 'uq_autopilot_iteration_schedule', "
                "'uq_strategy_evaluation_event', 'strategy_selector_attempts_pkey', "
                "'ck_strategy_selector_attempt_positive')"
            )
            return {row[0] for row in tables}, {row[0]: row[1] for row in guards}
        finally:
            await connection.close()

    environment = {
        **os.environ,
        "POSTGRES_HOST": target.host or "localhost",
        "POSTGRES_PORT": str(target.port or 5432),
        "POSTGRES_USER": target.username or "",
        "POSTGRES_PASSWORD": target.password or "",
        "POSTGRES_DB": database_name,
        "TRADING_MODE": "paper",
        "LLM_ENABLED": "false",
        "AUTOPILOT_ENABLED": "false",
    }

    def migrate(direction, revision):
        result = subprocess.run(
            [sys.executable, "-m", "alembic", direction, revision],
            cwd=BACKEND_ROOT,
            env=environment,
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
        assert result.returncode == 0, result.stderr

    async def verify_admission_revision():
        connection = await asyncpg.connect(target.render_as_string(hide_password=False))
        try:

            async def version():
                result = await connection.fetchrow(
                    "SELECT version, queued_buy_link FROM demo_admission_revision WHERE id=1"
                )
                return tuple(result)

            assert await version() == (0, None)
            await connection.execute(
                "INSERT INTO trading_control_state (environment, entries_paused, updated_at) "
                "VALUES ('paper', true, now())"
            )
            assert await version() == (0, None)
            await connection.execute(
                "INSERT INTO trading_control_state (environment, entries_paused, updated_at) "
                "VALUES ('demo', false, now())"
            )
            assert await version() == (1, None)
            await connection.execute(
                "UPDATE trading_control_state SET entries_paused=true WHERE environment='demo'"
            )
            assert await version() == (2, None)
            await connection.execute("""
                INSERT INTO private_stream_events (event_key, topic, payload, received_at)
                VALUES ('wallet:test', 'wallet', '{}', now())
                """)
            assert await version() == (3, None)
            await connection.execute(
                "UPDATE private_stream_events SET processed_at=now() WHERE event_key='wallet:test'"
            )
            assert await version() == (3, None)
            await connection.execute("""
                INSERT INTO trading_audit (actor, action, payload, created_at)
                SELECT 'autopilot', 'trading.pause', '{"environment":"demo"}', updated_at
                FROM trading_control_state WHERE environment = 'demo'
                """)
            await connection.execute("""
                INSERT INTO autopilot_controls
                    (environment, enabled, status, run_id,
                     max_completed_cycles, configuration, version)
                VALUES ('demo', false, 'paused', 'prior-run', 1, '{}', 0)
                """)
        finally:
            await connection.close()

    async def verify_pause_sources():
        connection = await asyncpg.connect(target.render_as_string(hide_password=False))
        try:
            rows = await connection.fetch("""
                SELECT environment, entries_paused, operator_paused, autopilot_paused,
                       position_pause_iteration_id
                FROM trading_control_state ORDER BY environment
                """)
            assert [tuple(row) for row in rows] == [
                ("demo", True, True, True, None),
                ("paper", True, True, False, None),
            ]
        finally:
            await connection.close()

    asyncio.run(execute(f'CREATE DATABASE "{database_name}"'))
    try:
        migrate("upgrade", "0018_demo_manual_exit")
        before_tables, before_guards = asyncio.run(schema())
        assert "autopilot_controls" not in before_tables
        migrate("upgrade", "0019_autopilot")
        after_tables, after_guards = asyncio.run(schema())
        assert {"autopilot_controls", "autopilot_iterations"}.issubset(after_tables)
        assert "demo" in after_guards["ck_autopilot_control_demo"]
        assert "demo" in after_guards["ck_autopilot_iteration_demo"]
        assert "scheduled_at" in after_guards["uq_autopilot_iteration_schedule"]
        assert "idempotency_key" in after_guards["uq_autopilot_iteration_idempotency"]
        assert all(after_guards[name] == value for name, value in before_guards.items())
        migrate("upgrade", "0023_autopilot_scalp_symbols")
        expanded_tables, expanded_guards = asyncio.run(schema())
        for symbol in ("BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "ADAUSDT", "LINKUSDT"):
            assert symbol in expanded_guards["ck_autopilot_iteration_symbol"]
        assert "DOGEUSDT" not in expanded_guards["ck_autopilot_iteration_symbol"]
        assert all(
            expanded_guards[name] == value
            for name, value in after_guards.items()
            if name != "ck_autopilot_iteration_symbol"
        )
        migrate("upgrade", "0024_strategy_evaluations")
        journal_tables, journal_guards = asyncio.run(schema())
        assert journal_tables - expanded_tables == {
            "strategy_evaluations",
            "strategy_selector_attempts",
        }
        assert "event_key" in journal_guards["uq_strategy_evaluation_event"]
        assert "(provider, budget_day, slot)" in journal_guards["strategy_selector_attempts_pkey"]
        assert "reserved_amount >" in journal_guards["ck_strategy_selector_attempt_positive"]
        migrate("upgrade", "0025_demo_admission_revision")
        asyncio.run(verify_admission_revision())
        migrate("upgrade", "0026_scoped_entry_pauses")
        asyncio.run(verify_pause_sources())
        migrate("downgrade", "0024_strategy_evaluations")
        assert asyncio.run(schema()) == (journal_tables, journal_guards)
        migrate("downgrade", "0023_autopilot_scalp_symbols")
        assert asyncio.run(schema()) == (expanded_tables, expanded_guards)
        migrate("downgrade", "0022_llm_request_keys")
        _, narrowed_guards = asyncio.run(schema())
        assert narrowed_guards == after_guards
        migrate("downgrade", "0018_demo_manual_exit")
        reverted_tables, reverted_guards = asyncio.run(schema())
        assert reverted_tables == before_tables and reverted_guards == before_guards
    finally:
        asyncio.run(execute(f'DROP DATABASE "{database_name}" WITH (FORCE)'))
