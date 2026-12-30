"""A real pg_dump/pg_restore roundtrip without touching the user's database."""

import asyncio
from datetime import UTC, datetime
from uuid import uuid4

import asyncpg
import docker
import pytest
from scripts.database_backup import DatabaseTarget, backup, restore_new
from sqlalchemy import select
from sqlalchemy.engine import make_url
from src.db.models.operations import TradingControlRecord


async def test_backup_restore_roundtrip_into_new_database(postgres_url, db_session, tmp_path):
    url = make_url(postgres_url)
    client = docker.from_env()
    try:
        containers = [
            candidate
            for candidate in client.containers.list(filters={"ancestor": "postgres:16-alpine"})
            if any(
                binding["HostPort"] == str(url.port)
                for binding in candidate.attrs["NetworkSettings"]["Ports"].get("5432/tcp", []) or []
            )
        ]
        assert len(containers) == 1
        container = containers[0].id
    finally:
        client.close()
    now = datetime.now(UTC)
    db_session.add(TradingControlRecord(environment="paper", entries_paused=True, updated_at=now))
    await db_session.commit()
    archive = tmp_path / "verified-test.dump"
    await asyncio.to_thread(backup, DatabaseTarget(container, url.database), archive)
    assert archive.read_bytes()[:5] == b"PGDMP"
    with pytest.raises(FileExistsError):
        await asyncio.to_thread(backup, DatabaseTarget(container, url.database), archive)
    new_database = f"restore_{uuid4().hex}"
    source = url.set(drivername="postgresql")
    try:
        await asyncio.to_thread(restore_new, DatabaseTarget(container, new_database), archive)
        restored = await asyncpg.connect(
            source.set(database=new_database).render_as_string(hide_password=False)
        )
        try:
            assert await restored.fetchval(
                "SELECT entries_paused FROM trading_control_state WHERE environment='paper'"
            )
            assert (
                await restored.fetchval(
                    "SELECT count(*) FROM information_schema.tables WHERE table_schema='public'"
                )
                >= 15
            )
        finally:
            await restored.close()
        # Existing targets cannot be overwritten, and source data remains intact.
        with pytest.raises(RuntimeError, match="never overwritten"):
            await asyncio.to_thread(restore_new, DatabaseTarget(container, new_database), archive)
        assert (await db_session.scalars(select(TradingControlRecord))).one().entries_paused
    finally:
        admin = await asyncpg.connect(source.render_as_string(hide_password=False))
        try:
            await admin.execute(f'DROP DATABASE IF EXISTS "{new_database}" WITH (FORCE)')
        finally:
            await admin.close()
