"""Isolated real-PG preview seed: no reset, no network, exact restorable accounting."""

import asyncio
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from scripts import seed_preview as seed_module
from scripts.seed_preview import PreviewSeedRefused, seed_preview
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from src.db.base import Base
from src.db.models import (
    AnalysisRunRecord,
    CandleRecord,
    ContextEventRecord,
    ContextRawItemRecord,
    ContextSnapshotRecord,
    ContextSourceRecord,
    DecisionRecord,
    ExchangeOrderRecord,
    FillRecord,
    PaperStateRecord,
    PortfolioEquityRecord,
    TradeCycleRecord,
    TradingAuditRecord,
    TradingControlRecord,
)
from src.domain.trading.enums import OrderSide
from src.infrastructure.paper import PaperExecutionConfig
from src.infrastructure.paper.durable import DurablePaperExecutionGateway
from src.infrastructure.persistence.repositories.paper import PaperStateRepository
from src.infrastructure.preview.market import PreviewMarketGateway, instruments
from src.infrastructure.preview.seed import INITIAL_USDT
from src.services.market_state import MarketStateCache

NOW = datetime(2030, 4, 12, 12, tzinfo=UTC)
CONFIG = PaperExecutionConfig(max_data_age=timedelta(seconds=120))


@pytest.fixture
async def preview_engine(db_engine):
    async with db_engine.connect() as connection:
        connection = await connection.execution_options(isolation_level="AUTOCOMMIT")
        await connection.exec_driver_sql("CREATE DATABASE bks_trading_preview")
    engine = create_async_engine(db_engine.url.set(database="bks_trading_preview"))
    try:
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)
        yield engine
    finally:
        await engine.dispose()
        async with db_engine.connect() as connection:
            connection = await connection.execution_options(isolation_level="AUTOCOMMIT")
            await connection.exec_driver_sql("DROP DATABASE bks_trading_preview WITH (FORCE)")


async def create(engine, *, now=NOW, preview=True, mode="paper"):
    return await seed_preview(
        engine, preview_mode=preview, trading_mode=mode, config=CONFIG, utc_now=lambda: now
    )


async def counts(engine):
    async with engine.connect() as connection:
        return {
            model.__tablename__: await connection.scalar(select(func.count()).select_from(model))
            for model in (
                CandleRecord,
                ExchangeOrderRecord,
                FillRecord,
                TradeCycleRecord,
                ContextSourceRecord,
                ContextRawItemRecord,
                ContextEventRecord,
                ContextSnapshotRecord,
                AnalysisRunRecord,
                DecisionRecord,
            )
        }


@pytest.mark.parametrize("preview,mode", [(False, "paper"), (True, "demo"), (True, "live")])
async def test_seed_refuses_nonpreview_or_nonpaper_before_writing(
    db_session, db_engine, preview, mode
):
    with pytest.raises(PreviewSeedRefused, match="preview mode and PAPER"):
        await create(db_engine, preview=preview, mode=mode)
    assert not any((await counts(db_engine)).values())


async def test_seed_refuses_actual_database_name_even_when_preview_flag_is_true(
    db_session, db_engine
):
    with pytest.raises(PreviewSeedRefused, match="except bks_trading_preview"):
        await create(db_engine)
    assert not any((await counts(db_engine)).values())


async def test_seed_restores_exact_account_and_cashflow_pnl_with_no_duplicate_or_reset(
    preview_engine,
):
    assert await create(preview_engine)
    expected = {
        "candles": 600,
        "exchange_orders": 8,
        "fills": 6,
        "trade_cycles": 4,
        "context_sources": 4,
        "context_raw_items": 4,
        "context_events": 4,
        "context_snapshots": 2,
        "analysis_runs": 2,
        "decisions": 2,
    }
    assert await counts(preview_engine) == expected
    sessions = async_sessionmaker(preview_engine, expire_on_commit=False)
    async with sessions() as session:
        orders = (await session.scalars(select(ExchangeOrderRecord))).all()
        assert {order.status for order in orders} >= {
            "FILLED",
            "PARTIALLY_FILLED",
            "ACKNOWLEDGED",
            "CANCELED",
        }
        fills = (await session.scalars(select(FillRecord))).all()
        cycles = (await session.scalars(select(TradeCycleRecord))).all()
        closed = [cycle for cycle in cycles if cycle.status == "CLOSED"]
        assert len(closed) == 2 and len([cycle for cycle in cycles if cycle.status == "OPEN"]) == 2
        assert {cycle.realized_pnl > 0 for cycle in closed} == {False, True}
        for cycle in closed:
            selected = [
                fill for fill in fills if fill.exec_id in cycle.entry_fill_ids + cycle.exit_fill_ids
            ]
            cashflow = sum(
                (
                    (fill.price * fill.qty if fill.side == "Sell" else -fill.price * fill.qty)
                    - fill.fee
                    for fill in selected
                ),
                Decimal(0),
            )
            assert cycle.realized_pnl == cashflow
            assert cycle.fees_total == sum((fill.fee for fill in selected), Decimal(0))
        sources = (await session.scalars(select(ContextSourceRecord))).all()
        assert all(not row.enabled and row.health_status == "unavailable" for row in sources)
        assert all(
            row.name.startswith("[PREVIEW]") and "example.invalid" in row.url for row in sources
        )
        snapshots = (await session.scalars(select(ContextSnapshotRecord))).all()
        assert all(
            row.input_item_ids and row.payload["health"]["overall"] != "ok" for row in snapshots
        )
        decisions = (await session.scalars(select(DecisionRecord))).all()
        assert all(row.action == "no_trade" and not row.execution_allowed for row in decisions)
        assert (await session.get(TradingControlRecord, "paper")).entries_paused
        assert await session.scalar(select(func.count()).select_from(PortfolioEquityRecord)) >= 8
        before = await PaperStateRepository(session).load()
        marker_count = await session.scalar(select(func.count()).select_from(TradingAuditRecord))
        await session.execute(update(ContextSourceRecord).values(last_error="[PREVIEW] owner edit"))
        await session.execute(update(TradingControlRecord).values(entries_paused=False))
        await session.commit()
    cache, market = (
        MarketStateCache([item.symbol for item in instruments()]),
        PreviewMarketGateway(utc_now=lambda: NOW),
    )
    for instrument in instruments():
        cache.apply_restored(
            instrument.symbol,
            ticker=await market.ticker(instrument.symbol),
            book=await market.orderbook_snapshot(instrument.symbol),
        )
    gateway = await DurablePaperExecutionGateway.create(
        sessions,
        cache,
        instruments(),
        {"USDT": Decimal("999999")},
        config=CONFIG,
        utc_now=lambda: NOW,
    )
    balances = {balance.asset: balance for balance in await gateway.balances()}
    usdt = INITIAL_USDT + sum(
        (
            (fill.price * fill.qty if fill.side == OrderSide.SELL.value else -fill.price * fill.qty)
            - fill.fee
            for fill in fills
        ),
        Decimal(0),
    )
    assert balances["USDT"].free + balances["USDT"].locked == usdt
    assert balances["USDT"].locked > 0
    for asset in ("BTC", "ETH"):
        net = sum(
            (
                fill.qty if fill.side == OrderSide.BUY.value else -fill.qty
                for fill in fills
                if fill.symbol == asset + "USDT"
            ),
            Decimal(0),
        )
        assert balances[asset].free + balances[asset].locked == net
    assert not await create(preview_engine, now=NOW + timedelta(days=1))
    assert await counts(preview_engine) == expected
    async with sessions() as session:
        after = await PaperStateRepository(session).load()
        assert before == after
        assert not (await session.get(TradingControlRecord, "paper")).entries_paused
        assert all(
            row.last_error == "[PREVIEW] owner edit"
            for row in await session.scalars(select(ContextSourceRecord))
        )
        assert (
            await session.scalar(select(func.count()).select_from(TradingAuditRecord))
            == marker_count
        )


async def test_concurrent_seeders_create_one_complete_scenario(preview_engine):
    assert sorted(await asyncio.gather(create(preview_engine), create(preview_engine))) == [
        False,
        True,
    ]
    assert (await counts(preview_engine))["fills"] == 6
    async with preview_engine.connect() as connection:
        assert await connection.scalar(select(func.count()).select_from(PaperStateRecord)) == 1


async def test_seed_never_adopts_unrelated_existing_history(preview_engine):
    sessions = async_sessionmaker(preview_engine)
    async with sessions() as session:
        session.add(
            TradingAuditRecord(actor="owner", action="existing.history", payload={}, created_at=NOW)
        )
        await session.commit()
    with pytest.raises(PreviewSeedRefused, match="empty database"):
        await create(preview_engine)
    assert not any((await counts(preview_engine)).values())
    async with sessions() as session:
        assert (await session.scalars(select(TradingAuditRecord))).one().actor == "owner"


async def test_failed_seed_rolls_back_even_repositories_with_internal_commits(
    preview_engine, monkeypatch
):
    original = seed_module.seed_scenarios

    async def fail_after_writes(*args):
        await original(*args)
        raise RuntimeError("injected failure before completion marker")

    monkeypatch.setattr(seed_module, "seed_scenarios", fail_after_writes)
    with pytest.raises(RuntimeError, match="injected failure"):
        await create(preview_engine)
    assert not any((await counts(preview_engine)).values())
    async with preview_engine.connect() as connection:
        assert await connection.scalar(select(func.count()).select_from(PaperStateRecord)) == 0
        assert await connection.scalar(select(func.count()).select_from(TradingAuditRecord)) == 0
