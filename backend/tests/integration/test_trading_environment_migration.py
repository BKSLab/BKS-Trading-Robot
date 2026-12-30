"""Проверка реальной Alembic-цепочки и обратимости маркировки среды (T2.9)."""

import asyncio
import os
import subprocess
import sys
from pathlib import Path
from uuid import uuid4

import asyncpg
from sqlalchemy.engine import make_url

BACKEND_ROOT = Path(__file__).resolve().parents[2]


def test_environment_migration_upgrade_downgrade_on_clean_database(postgres_url: str) -> None:
    database_name = f"migration_{uuid4().hex}"
    source = make_url(postgres_url).set(drivername="postgresql")
    target = source.set(database=database_name)

    async def database_operation(statement: str) -> None:
        connection = await asyncpg.connect(source.render_as_string(hide_password=False))
        try:
            await connection.execute(statement)
        finally:
            await connection.close()

    async def environment_columns() -> int:
        connection = await asyncpg.connect(target.render_as_string(hide_password=False))
        try:
            return await connection.fetchval(
                "SELECT count(*) FROM information_schema.columns "
                "WHERE table_schema='public' AND column_name='environment' "
                "AND table_name IN ('order_intents','exchange_orders','fills','trade_cycles')"
            )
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
    }

    def migrate(direction: str, revision: str) -> None:
        result = subprocess.run(
            [sys.executable, "-m", "alembic", direction, revision],
            cwd=BACKEND_ROOT,
            env=environment,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        assert result.returncode == 0, result.stderr

    asyncio.run(database_operation(f'CREATE DATABASE "{database_name}"'))
    try:
        migrate("upgrade", "0004_private_stream_events")
        assert asyncio.run(environment_columns()) == 0
        migrate("upgrade", "head")
        assert asyncio.run(environment_columns()) == 4
        migrate("downgrade", "0004_private_stream_events")
        assert asyncio.run(environment_columns()) == 0
        migrate("upgrade", "head")
        assert asyncio.run(environment_columns()) == 4
    finally:
        asyncio.run(database_operation(f'DROP DATABASE "{database_name}" WITH (FORCE)'))
