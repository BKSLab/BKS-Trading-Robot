"""Context DDL and operational seed against real PostgreSQL (T4.1)."""

import asyncio
import os
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import asyncpg
import pytest
from alembic.autogenerate import compare_metadata
from alembic.migration import MigrationContext
from scripts.seed_context_sources import seed_context_sources
from sqlalchemy import MetaData, func, inspect, select
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.engine import Connection, make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from src.db.base import Base
from src.db.models import (
    ContextEventEvidenceRecord,
    ContextEventRecord,
    ContextJobRecord,
    ContextMetricSampleRecord,
    ContextRawItemRecord,
    ContextSnapshotRecord,
    ContextSourceRecord,
)
from src.domain.context import (
    ContextEvent,
    ContextEventEvidence,
    ContextJob,
    ContextMetricSample,
    ContextRawItem,
    ContextSnapshot,
    ContextSource,
)
from src.infrastructure.news.sources import source_catalog

BACKEND_ROOT = Path(__file__).resolve().parents[2]
_T0 = datetime(2026, 11, 1, tzinfo=UTC)
_CONTEXT_TABLES = {
    "context_sources",
    "context_raw_items",
    "context_events",
    "context_event_evidence",
    "context_metric_samples",
    "context_snapshots",
    "context_jobs",
    "context_event_revisions",
    "context_updates",
    "context_observations",
}


def _assert_context_schema_matches_orm(connection: Connection) -> None:
    metadata = MetaData()
    for table in Base.metadata.sorted_tables:
        if table.name in _CONTEXT_TABLES:
            table.to_metadata(metadata)
    context = MigrationContext.configure(
        connection,
        opts={
            "include_object": lambda obj, name, kind, reflected, compare_to: (
                name in _CONTEXT_TABLES if kind == "table" else True
            ),
            "compare_type": True,
            "compare_server_default": True,
        },
    )
    assert compare_metadata(context, metadata) == []
    inspector = inspect(connection)
    assert set(inspector.get_table_names()) >= _CONTEXT_TABLES
    for table in metadata.tables.values():
        actual = {column["name"]: column for column in inspector.get_columns(table.name)}
        assert set(actual) == set(table.columns.keys())
        for column in table.columns:
            if isinstance(column.type, JSONB):
                assert isinstance(actual[column.name]["type"], JSONB)
            if getattr(column.type, "timezone", False):
                assert actual[column.name]["type"].timezone is True


def test_context_migration_clean_upgrade_seed_replay_and_downgrade(postgres_url: str) -> None:
    database_name = f"context_migration_{uuid4().hex}"
    source = make_url(postgres_url).set(drivername="postgresql")
    target = source.set(database=database_name)
    environment = {
        **os.environ,
        "POSTGRES_HOST": target.host or "localhost",
        "POSTGRES_PORT": str(target.port or 5432),
        "POSTGRES_USER": target.username or "",
        "POSTGRES_PASSWORD": target.password or "",
        "POSTGRES_DB": database_name,
        "TRADING_MODE": "paper",
    }

    async def database_operation(statement: str) -> None:
        connection = await asyncpg.connect(source.render_as_string(hide_password=False))
        try:
            await connection.execute(statement)
        finally:
            await connection.close()

    def command(*arguments: str) -> str:
        result = subprocess.run(
            [sys.executable, "-m", *arguments],
            cwd=BACKEND_ROOT,
            env=environment,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        assert result.returncode == 0, result.stderr
        return result.stderr

    async def assert_schema_and_sources(expected_sources: int) -> None:
        engine = create_async_engine(target.set(drivername="postgresql+asyncpg"))
        try:
            async with engine.connect() as connection:
                await connection.run_sync(_assert_context_schema_matches_orm)
                assert (
                    await connection.scalar(select(func.count()).select_from(ContextSourceRecord))
                    == expected_sources
                )
                assert (
                    await connection.scalar(select(func.count()).select_from(ContextJobRecord)) == 0
                )
        finally:
            await engine.dispose()

    async def customize_source_or_compare(expected: dict | None = None) -> dict:
        engine = create_async_engine(target.set(drivername="postgresql+asyncpg"))
        try:
            async with async_sessionmaker(engine, expire_on_commit=False)() as session:
                row = (
                    await session.scalars(
                        select(ContextSourceRecord).where(
                            ContextSourceRecord.name == "Bybit announcements"
                        )
                    )
                ).one()
                if expected is None:
                    assert all(
                        not source.enabled
                        for source in (await session.scalars(select(ContextSourceRecord))).all()
                    )
                    row.enabled = True
                    row.url = "https://owner.example/catalog-source"
                    row.poll_interval_seconds = 1234
                    row.parser_config = {"owner_setting": "keep"}
                    row.health_status = "degraded"
                    row.last_checked_at = _T0
                    row.last_success_at = _T0
                    row.last_error = "owner diagnostic"
                    row.consecutive_errors = 4
                    row.etag = "owner-etag"
                    await session.commit()
                    await session.refresh(row)
                result = ContextSource.model_validate(row).model_dump()
                if expected is not None:
                    assert result == expected
                return result
        finally:
            await engine.dispose()

    asyncio.run(database_operation(f'CREATE DATABASE "{database_name}"'))
    try:
        base_count = len(source_catalog())
        all_count = len(source_catalog(include_optional=True))
        command("alembic", "upgrade", "head")
        asyncio.run(assert_schema_and_sources(0))
        assert f"added {base_count} disabled sources" in command("scripts.seed_context_sources")
        asyncio.run(assert_schema_and_sources(base_count))
        expected = asyncio.run(customize_source_or_compare())
        assert "added 0 disabled sources" in command("scripts.seed_context_sources")
        asyncio.run(customize_source_or_compare(expected))
        assert f"added {all_count - base_count} disabled sources" in command(
            "scripts.seed_context_sources", "--include-optional"
        )
        assert "added 0 disabled sources" in command(
            "scripts.seed_context_sources", "--include-optional"
        )
        asyncio.run(customize_source_or_compare(expected))
        asyncio.run(assert_schema_and_sources(all_count))
        command("alembic", "downgrade", "0006_protection_status")
        command("alembic", "upgrade", "head")
        asyncio.run(assert_schema_and_sources(0))
    finally:
        asyncio.run(database_operation(f'DROP DATABASE "{database_name}" WITH (FORCE)'))


async def test_optional_catalog_adds_only_missing_sources_without_changing_owner_settings(
    db_session: AsyncSession,
) -> None:
    base_catalog = source_catalog()
    all_catalog = source_catalog(include_optional=True)
    assert await seed_context_sources(db_session) == len(base_catalog)
    first = (
        await db_session.scalars(
            select(ContextSourceRecord).where(ContextSourceRecord.name == base_catalog[0].name)
        )
    ).one()
    first.enabled = True
    first.url = "https://owner.example/catalog-source"
    first.poll_interval_seconds = 1234
    first.timeout_seconds = 9
    first.max_items_per_poll = 17
    first.parser_config = {"owner_setting": "keep"}
    first.tags = ["owner-tag"]
    first.symbol_scope = ["ETHUSDT"]
    first.credential_ref = "owner-reference"
    first.etag = "owner-cache"
    first.last_modified = "owner-last-modified"
    first.health_status = "degraded"
    first.last_checked_at = _T0
    first.last_success_at = _T0
    first.last_error_at = _T0
    first.last_error = "owner diagnostic"
    first.consecutive_errors = 4
    await db_session.commit()
    await db_session.refresh(first)
    expected = ContextSource.model_validate(first).model_dump()

    assert await seed_context_sources(db_session, include_optional=True) == len(all_catalog) - len(
        base_catalog
    )
    assert await seed_context_sources(db_session, include_optional=True) == 0
    assert await seed_context_sources(db_session) == 0
    await db_session.refresh(first)
    assert ContextSource.model_validate(first).model_dump() == expected
    rows = (await db_session.scalars(select(ContextSourceRecord))).all()
    assert len(rows) == len(all_catalog)
    optional = [row for row in rows if "optional" in row.tags]
    assert len(optional) == len(all_catalog) - len(base_catalog)
    assert all(not row.enabled and row.health_status == "unavailable" for row in optional)
    assert all(row.last_success_at is None for row in optional)


@pytest.mark.parametrize("include_optional", [False, True])
async def test_concurrent_context_seeds_insert_catalog_once(
    db_session: AsyncSession, session_factory, include_optional: bool
) -> None:
    async def seed_once() -> int:
        async with session_factory() as session:
            return await seed_context_sources(session, include_optional=include_optional)

    counts = await asyncio.gather(seed_once(), seed_once())

    catalog = source_catalog(include_optional=include_optional)
    assert sorted(counts) == [0, len(catalog)]
    sources = (await db_session.scalars(select(ContextSourceRecord))).all()
    assert {source.name for source in sources} == {source.name for source in catalog}
    assert all(not source.enabled for source in sources)
    assert all(
        source.last_checked_at is None and source.last_success_at is None for source in sources
    )
    assert all(source.health_status == "unavailable" for source in sources)


async def test_context_typed_records_roundtrip_all_seven_tables(db_session: AsyncSession) -> None:
    source = ContextSourceRecord(
        name="local", kind="json_api", url="https://source.example/", poll_interval_seconds=60
    )
    event = ContextEventRecord(
        event_type="macro_scheduled", title="Calendar release", observed_at=_T0
    )
    db_session.add_all([source, event])
    await db_session.flush()
    records_and_contracts = [
        (source, ContextSource),
        (event, ContextEvent),
        (
            ContextRawItemRecord(source_id=source.id, source_url=source.url, fetched_at=_T0),
            ContextRawItem,
        ),
        (
            ContextEventEvidenceRecord(event_id=event.id, source_id=source.id, url=source.url),
            ContextEventEvidence,
        ),
        (
            ContextMetricSampleRecord(
                metric_name="example", value="1.23456789", observed_at=_T0, source_id=source.id
            ),
            ContextMetricSample,
        ),
        (ContextSnapshotRecord(as_of=_T0, valid_until=_T0, input_item_ids=[1]), ContextSnapshot),
        (ContextJobRecord(source_id=source.id, started_at=_T0), ContextJob),
    ]
    for record, _ in records_and_contracts:
        db_session.add(record)
    await db_session.commit()

    for record, contract in records_and_contracts:
        await db_session.refresh(record)
        restored = contract.model_validate(record)
        assert restored.id is not None
        assert set(contract.model_fields) == set(record.__table__.columns.keys())
    assert (
        ContextMetricSample.model_validate(records_and_contracts[4][0]).model_dump(mode="json")[
            "value"
        ]
        == "1.234567890000000000"
    )
