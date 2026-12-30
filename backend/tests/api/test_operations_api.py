"""Real PostgreSQL/paper operator isolation, pause and portfolio accounting."""

from datetime import timedelta
from decimal import Decimal

import pytest
from sqlalchemy import select, update
from src.db.models.operations import PortfolioEquityRecord, TradingControlRecord
from src.db.models.trading import ExchangeOrderRecord
from src.dependencies.operations import get_operations, get_portfolio
from src.domain.portfolio import EquityPoint
from src.domain.trading.enums import TradeCycleStatus
from src.domain.trading.models import TradeCycle
from src.infrastructure.persistence.repositories.context_observation import (
    ContextObservationRepository,
)
from src.infrastructure.persistence.repositories.operations import OperationsRepository
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from src.main import app
from src.services.operations import OperationsService
from src.services.portfolio import PortfolioService
from src.services.ports.context_pipeline import ContextProjectionObservation
from tests.api.test_trading_runtime_api import _login, _post
from tests.api.test_trading_runtime_api import trading_api as trading_api
from tests.integration.test_paper_trading import _NOW

__all__ = ["trading_api"]


@pytest.fixture(autouse=True)
def operation_overrides(trading_api):
    env = trading_api
    app.dependency_overrides[get_operations] = lambda: OperationsService(
        env.sessions,
        OperationsRepository,
        env.runtime,
        environment="paper",
        command_limit=100,
        utc_now=lambda: env.clock[0],
    )


@pytest.mark.parametrize("path", ["/system/status", "/account/summary", "/events"])
async def test_operator_reads_require_cookie_session(trading_api, path):
    response = await trading_api.client.get(f"/api/v1{path}")
    assert response.status_code == 401
    assert response.headers["cache-control"] == "no-store"


async def test_pause_preserves_queue_and_balances_and_resume_revalidates(trading_api):
    env = trading_api
    headers = await _login(env)
    created = await _post(env, headers=headers, limit=True)
    assert created.status_code == 202
    before = env.runtime.balances()[0]
    pause = await env.client.post(
        "/api/v1/trading/pause", json={"confirmed": True}, headers=headers
    )
    assert pause.status_code == 200
    assert pause.json()["entries_paused"] is True
    assert await env.runtime.process_queue_once() == 0
    assert env.gateway.submissions == 0
    assert env.runtime.balances()[0] == before
    # Durable state is visible through another session.
    async with env.sessions() as session:
        assert (await session.get(TradingControlRecord, "paper")).entries_paused
    rejected = await _post(env, key="paused-new", headers=headers)
    assert rejected.status_code == 422
    resumed = await env.client.post(
        "/api/v1/trading/resume", json={"confirmed": True}, headers=headers
    )
    assert resumed.status_code == 200
    assert await env.runtime.process_queue_once() == 1
    assert env.gateway.submissions == 1


@pytest.mark.parametrize(
    "headers,body,expected",
    [
        ({}, {"confirmed": True}, 403),
        (None, {"confirmed": False}, 422),
        (None, {}, 422),
    ],
)
async def test_operator_mutations_need_csrf_and_independent_confirmation(
    trading_api, headers, body, expected
):
    authenticated = await _login(trading_api)
    response = await trading_api.client.post(
        "/api/v1/trading/pause", json=body, headers=authenticated if headers is None else headers
    )
    assert response.status_code == expected


async def test_cancel_entries_is_explicit_and_does_not_pause_or_submit(trading_api):
    env = trading_api
    headers = await _login(env)
    order = await _post(env, headers=headers, limit=True)
    result = await env.client.post(
        "/api/v1/trading/cancel-entries", json={"confirmed": True}, headers=headers
    )
    assert result.status_code == 200
    assert result.json()["items"] == [
        {"intent_id": order.json()["intent_id"], "status": "CANCELED"}
    ]
    assert result.json()["errors"] == []
    assert await env.runtime.process_queue_once() == 0
    assert env.gateway.submissions == 0
    assert not (await env.client.get("/api/v1/system/status")).json()["trading"]["entries_paused"]


def _portfolio(env):
    return PortfolioService(
        env.sessions,
        OperationsRepository,
        env.runtime,
        env.runtime._cache,
        environment="paper",
        max_age=timedelta(seconds=30),
        sample_seconds=300,
        max_points=30000,
        utc_now=lambda: env.clock[0],
    )


async def test_account_summary_aggregates_all_closed_cycles_and_scopes_environment(trading_api):
    env = trading_api
    await _login(env)
    app.dependency_overrides[get_portfolio] = lambda: _portfolio(env)
    async with env.sessions() as session:
        journal = TradingJournalRepository(session)
        for identifier, pnl, mode in [
            ("win", "2", "paper"),
            ("loss", "-1", "paper"),
            ("flat", "0", "paper"),
            ("other", "500", "demo"),
        ]:
            await journal.save_trade_cycle(
                TradeCycle(
                    trade_cycle_id=identifier,
                    environment=mode,
                    symbol="BTCUSDT",
                    side="Buy",
                    realized_pnl=Decimal(pnl),
                    status=TradeCycleStatus.CLOSED,
                    opened_at=_NOW - timedelta(minutes=2),
                    closed_at=_NOW,
                )
            )
    response = await env.client.get(
        "/api/v1/account/summary",
        params={
            "period": "custom",
            "start": (_NOW - timedelta(days=1)).isoformat(),
            "end": (_NOW + timedelta(seconds=1)).isoformat(),
        },
    )
    assert response.status_code == 200, response.text
    result = response.json()
    assert result["closed_trades"] == 3
    assert Decimal(result["realized_pnl"]) == Decimal("1")
    assert Decimal(result["win_rate"]) == Decimal(1) / 3
    assert Decimal(result["profit_factor"]) == 2
    assert Decimal(result["average_loss"]) == -1
    assert result["equity_curve"] == []


async def test_equity_sample_retains_actual_observation_time_and_deduplicates_bucket(trading_api):
    env = trading_api
    env.clock[0] += timedelta(seconds=17)
    service = _portfolio(env)
    assert await service.sample_once()
    assert await service.sample_once()
    async with env.sessions() as session:
        rows = (await session.scalars(select(PortfolioEquityRecord))).all()
        assert len(rows) == 1
        assert rows[0].sampled_at == env.clock[0]
        assert rows[0].bucket_at <= rows[0].sampled_at
    # A past interval must not see the later valuation in the same bucket.
    result = await service.summary(_NOW - timedelta(seconds=1), _NOW + timedelta(seconds=10))
    assert result.equity_curve == []


async def test_recorded_equity_drawdown_is_exact_and_stale_quotes_do_not_create_samples(
    trading_api,
):
    env = trading_api
    service = _portfolio(env)
    async with env.sessions() as session:
        repository = OperationsRepository(session, "paper")
        for index, value in enumerate(["100", "80", "120"]):
            when = _NOW + timedelta(minutes=index)
            await repository.save_equity(EquityPoint(time=when, equity_usdt=Decimal(value)), when)
    result = await service.summary(_NOW, _NOW + timedelta(minutes=3))
    assert result.max_drawdown_pct == Decimal("20")
    assert [point.drawdown_pct for point in result.equity_curve] == [0, 20, 0]
    env.clock[0] += timedelta(minutes=2)
    assert not await service.sample_once()


async def test_custom_portfolio_interval_is_validated(trading_api):
    env = trading_api
    await _login(env)
    app.dependency_overrides[get_portfolio] = lambda: _portfolio(env)
    response = await env.client.get("/api/v1/account/summary?period=custom")
    assert response.status_code == 422
    naive = await env.client.get(
        "/api/v1/account/summary?period=custom&start=2026-01-01T00:00:00&end=2026-01-02T00:00:00"
    )
    assert naive.status_code == 422


async def test_metrics_export_is_private_and_marks_unmeasured_values(trading_api):
    env = trading_api
    assert (await env.client.get("/api/v1/system/metrics")).status_code == 401
    await _login(env)
    response = await env.client.get("/api/v1/system/metrics")
    assert response.status_code == 200, response.text
    assert response.headers["cache-control"] == "no-store"
    result = response.json()
    assert result["metrics"]["trading_enabled"] == 1
    assert result["metrics"]["prompt_tokens"] is None
    assert "prompt_tokens" in result["unavailable"]
    assert result["metrics"]["context_pipeline_duration"] is None
    assert "context_pipeline_duration" in result["unavailable"]
    assert result["metrics"]["bybit_order_submit_attempts_total{result=started}"] == 0


async def test_metrics_read_measured_worker_observation_without_overwriting_it(trading_api):
    env = trading_api
    await _login(env)
    now = env.clock[0]
    async with env.sessions() as session:
        await ContextObservationRepository(session).save(
            ContextProjectionObservation(
                started_at=now - timedelta(seconds=2),
                finished_at=now - timedelta(seconds=1),
                duration_seconds=0.125,
                succeeded=False,
            )
        )
    response = await env.client.get("/api/v1/system/metrics")
    assert response.status_code == 200
    assert response.headers["cache-control"] == "no-store"
    result = response.json()
    assert result["metrics"]["context_pipeline_duration"] == 0.125
    assert result["metrics"]["context_pipeline_success"] == 0
    assert result["metrics"]["context_pipeline_observation_age_seconds"] == 1
    assert "context_pipeline_duration" not in result["unavailable"]
    assert result["metrics"]["prompt_tokens"] is None


async def test_trade_detail_loads_all_linked_fills_and_computes_actual_weighted_price(trading_api):
    env = trading_api
    headers = await _login(env)
    app.dependency_overrides[get_portfolio] = lambda: _portfolio(env)
    created = await _post(env, headers=headers)
    assert created.status_code == 202
    assert await env.runtime.process_queue_once() == 1
    await env.runtime.reconcile()
    cycle_id = "tc-" + created.json()["order_link_id"]
    response = await env.client.get(f"/api/v1/trades/{cycle_id}")
    assert response.status_code == 200, response.text
    result = response.json()
    assert result["fills_complete"] is True
    # The fixture buys 2 BTC: 1 at100 and1 at101, with0.002 quote fee.
    assert Decimal(result["entry_qty"]) == 2
    assert Decimal(result["entry_avg_price"]) == Decimal("100.5")
    assert Decimal(result["exit_qty"]) == 0
    assert result["exit_avg_price"] is None
    assert len(result["entry_fills"]) == 2
    assert Decimal(result["fees"][0]["total"]) == Decimal("0.402")
    assert result["decision_id"] is None
    assert len(result["orders"]) == 1
    async with env.sessions() as session:
        await session.execute(
            update(ExchangeOrderRecord)
            .where(
                ExchangeOrderRecord.order_link_id == created.json()["order_link_id"],
            )
            .values(qty=Decimal(3), filled_qty=Decimal(3))
        )
        await session.commit()
    incomplete = await env.client.get(f"/api/v1/trades/{cycle_id}")
    assert incomplete.json()["fills_complete"] is False
    assert incomplete.json()["entry_avg_price"] is None


async def test_trade_detail_missing_fills_never_invents_averages(trading_api):
    env = trading_api
    await _login(env)
    app.dependency_overrides[get_portfolio] = lambda: _portfolio(env)
    async with env.sessions() as session:
        await TradingJournalRepository(session).save_trade_cycle(
            TradeCycle(
                trade_cycle_id="incomplete",
                environment="paper",
                symbol="BTCUSDT",
                side="Buy",
                entry_fill_ids=["not-observed"],
                opened_at=_NOW,
            )
        )
        await TradingJournalRepository(session).save_trade_cycle(
            TradeCycle(
                trade_cycle_id="other-mode",
                environment="demo",
                symbol="BTCUSDT",
                side="Buy",
                entry_fill_ids=["not-observed"],
                opened_at=_NOW,
            )
        )
    response = await env.client.get("/api/v1/trades/incomplete")
    assert response.status_code == 200
    assert response.json()["fills_complete"] is False
    assert response.json()["entry_avg_price"] is None
    assert response.json()["entry_qty"] is None
    assert (await env.client.get("/api/v1/trades/other-mode")).status_code == 404
