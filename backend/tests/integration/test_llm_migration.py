"""Exercise the LLM DDL upgrade and downgrade on an isolated PostgreSQL database."""

import asyncio
import os
import subprocess
import sys
from pathlib import Path
from uuid import uuid4

import asyncpg
from sqlalchemy.engine import make_url

BACKEND_ROOT = Path(__file__).resolve().parents[2]


def test_llm_migration_upgrade_downgrade_preserves_existing_mock_constraints(postgres_url):
    database_name = "llm_migration_" + uuid4().hex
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
            tables = set(
                await connection.fetch(
                    "SELECT table_name FROM information_schema.tables WHERE table_schema='public'"
                )
            )
            constraint = await connection.fetchval(
                "SELECT pg_get_constraintdef(oid) FROM pg_constraint "
                "WHERE conname='ck_analysis_mock_only'"
            )
            return {row[0] for row in tables}, constraint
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
    }

    def migrate(direction, revision):
        result = subprocess.run(
            [sys.executable, "-m", "alembic", direction, revision],
            cwd=BACKEND_ROOT,
            env=environment,
            capture_output=True,
            text=True,
            timeout=45,
            check=False,
        )
        assert result.returncode == 0, result.stderr

    asyncio.run(execute(f'CREATE DATABASE "{database_name}"'))
    try:
        migrate("upgrade", "0015_context_observation")
        before_tables, original_constraint = asyncio.run(schema())
        assert "llm_runs" not in before_tables
        migrate("upgrade", "0016_llm_pipeline")
        after_tables, constraint = asyncio.run(schema())
        assert {"llm_runs", "llm_stage_cache", "llm_reservations"}.issubset(after_tables)
        assert constraint == original_constraint and "mock" in constraint
        migrate("downgrade", "0015_context_observation")
        reverted_tables, constraint = asyncio.run(schema())
        assert reverted_tables == before_tables and constraint == original_constraint
    finally:
        asyncio.run(execute(f'DROP DATABASE "{database_name}" WITH (FORCE)'))
