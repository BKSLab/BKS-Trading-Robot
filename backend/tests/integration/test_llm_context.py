"""Read-only LLM facts use real PostgreSQL journals and exact snapshot provenance."""

from datetime import timedelta
from decimal import Decimal
from unittest.mock import Mock

import pytest
import pytest_asyncio
from src.core.llm_settings import LlmSettings
from src.domain.risk.risk_manager import RiskLimits
from src.domain.trading.models import AssetBalance
from src.exceptions import DomainValidationError, NotFoundError
from src.infrastructure.llm.runner import prompt_registry
from src.infrastructure.persistence.repositories.operations import OperationsRepository
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from src.infrastructure.persistence.repositories.trading_api import TradingApiRepository
from src.infrastructure.preview.market import PreviewMarketGateway
from src.services.context_normalization import EventNormalizationService
from src.services.context_snapshot import ContextPipelineReadService, MarketContextService
from src.services.instrument_service import InstrumentService
from src.services.llm import LlmService
from src.services.llm_context import LlmContextPolicy, LlmInputBuilder
from src.services.market_state import MarketStateCache
from tests.integration.test_context_pipeline import T0, raw, repositories, source


class Account:
    reconciliation_healthy = True

    def __init__(self, clock):
        self.clock = clock

    def balances(self):
        return (
            [
                AssetBalance(
                    asset="USDT", environment="paper", free=Decimal("1000"), locked=Decimal(0)
                )
            ],
            self.clock[0],
            False,
        )

    def public_health(self):
        return self.clock[0], self.clock[0]


@pytest_asyncio.fixture
async def context_input(session_factory, db_session):
    from types import SimpleNamespace

    from src.domain.context.pipeline import ContextPolicy

    clock = [T0 + timedelta(seconds=30)]
    identifier = await source(session_factory)
    await raw(
        session_factory,
        identifier,
        at=T0,
        description="Проверяемая новость об обновлении сети",
        payload={"published_at": T0.isoformat()},
    )
    repos = repositories(session_factory)
    policy = ContextPolicy()
    await EventNormalizationService(repos, policy).normalize_pending()
    snapshots = MarketContextService(repos, policy, utc_now=lambda: clock[0])
    snapshot = await snapshots.build_snapshot(["BTCUSDT"], T0)
    gateway = PreviewMarketGateway(utc_now=lambda: clock[0])
    market = MarketStateCache(["BTCUSDT", "ETHUSDT"])

    async def refresh():
        # A new cache is deliberate: restore never overwrites an existing live ticker.
        fresh = MarketStateCache(["BTCUSDT", "ETHUSDT"])
        fresh.apply_restored(
            "BTCUSDT",
            ticker=await gateway.ticker("BTCUSDT"),
            book=await gateway.orderbook_snapshot("BTCUSDT"),
        )
        return fresh

    market = await refresh()

    def builder(max_bytes=32768, cache=market, account=None, instruments=None):
        return LlmInputBuilder(
            ContextPipelineReadService(repos, policy, utc_now=lambda: clock[0]),
            cache,
            account if account is not None else Account(clock),
            instruments
            if instruments is not None
            else InstrumentService(gateway, ("BTCUSDT", "ETHUSDT"), ttl_seconds=60),
            session_factory,
            TradingJournalRepository,
            OperationsRepository,
            TradingApiRepository,
            LlmContextPolicy(
                environment="paper",
                preview_mode=True,
                max_input_bytes=max_bytes,
                max_data_age=timedelta(seconds=120),
                risk=RiskLimits(),
                expected_context_config=policy.model_dump(mode="json"),
            ),
            utc_now=lambda: clock[0],
        )

    yield SimpleNamespace(
        clock=clock,
        snapshot=snapshot,
        builder=builder,
        snapshots=snapshots,
        refresh=refresh,
        repositories=repos,
        policy=policy,
    )


async def test_exact_facts_stay_repeatable_and_do_not_modify_snapshot(context_input) -> None:
    env = context_input
    before = env.snapshot.model_dump(mode="json")
    first = await env.builder().build(env.snapshot.id, "BTCUSDT")
    second = await env.builder().build(env.snapshot.id, "BTCUSDT")
    assert first == second
    assert first.as_of == env.clock[0]
    assert first.context["as_of"] == T0.isoformat()
    assert first.market_source == "preview_synthetic"
    assert first.portfolio["verified"] is True
    assert first.portfolio["open_positions"] == 0
    assert first.limits["max_order_notional"] == "10"
    assert first.limits["execution_allowed"] is False
    assert first.evidence_ids
    after = await env.snapshots.get_snapshot(env.snapshot.id)
    assert after.model_dump(mode="json") == before


@pytest.mark.parametrize(
    "old_config",
    [{"version": "2"}, {"snapshot_history_hours": 24}, {"burst_ratio": Decimal("3")}],
)
async def test_saved_snapshot_with_old_configuration_cannot_reach_market_account_or_queue(
    context_input, session_factory, old_config
) -> None:
    env = context_input
    legacy_policy = env.policy.model_copy(update=old_config)
    legacy_snapshots = MarketContextService(
        env.repositories, legacy_policy, utc_now=lambda: env.clock[0]
    )
    legacy = await legacy_snapshots.build_snapshot(["BTCUSDT"], T0)
    before = legacy.model_dump(mode="json")
    assert legacy.valid_until > env.clock[0]
    assert legacy.payload["detector_config"] == legacy_policy.model_dump(mode="json")
    market, account, instruments, queue = (Mock() for _ in range(4))
    builder = env.builder(cache=market, account=account, instruments=instruments)
    settings = LlmSettings(_env_file=None, enabled=True, api_key="fixture-unused-model-secret")
    service = LlmService(
        session_factory,
        settings,
        repository_factory=queue,
        environment="paper",
        registry=prompt_registry(settings),
        configuration_hash="fixture-configuration",
        input_builder=builder.build,
        validator=Mock(),
        runner=Mock(),
        utc_now=lambda: env.clock[0],
    )
    with pytest.raises(DomainValidationError, match="context configuration"):
        await service.create(legacy.id, "BTCUSDT")
    assert not market.mock_calls
    assert not account.mock_calls
    assert not instruments.mock_calls
    assert not queue.mock_calls
    assert not service.work_available.is_set()
    saved = await env.snapshots.get_snapshot(legacy.id)
    assert saved.model_dump(mode="json") == before


async def test_expired_news_interval_keeps_observed_timestamps(context_input) -> None:
    env = context_input
    env.clock[0] = T0 + timedelta(hours=1)
    fresh_market = await env.refresh()
    value = await env.builder(cache=fresh_market).build(env.snapshot.id, "BTCUSDT")
    assert value.as_of == env.clock[0]
    assert value.valid_until == env.snapshot.valid_until < value.as_of
    assert "snapshot_stale" in value.limitations


async def test_unknown_or_cross_symbol_snapshot_is_rejected(context_input) -> None:
    env = context_input
    with pytest.raises(NotFoundError):
        await env.builder().build(env.snapshot.id + 1000, "BTCUSDT")
    with pytest.raises(DomainValidationError):
        await env.builder().build(env.snapshot.id, "ETHUSDT")


async def test_input_budget_keeps_an_explicit_bounded_subset(context_input) -> None:
    env = context_input
    value = await env.builder(max_bytes=4096).build(env.snapshot.id, "BTCUSDT")
    assert len(value.model_dump_json().encode()) <= 4096
    assert set(value.evidence_ids) == {item["id"] for item in value.context["evidence"]}
    for view in value.context["recent_events"]:
        assert set(view["evidence_ids"]).issubset(value.evidence_ids)


async def test_utf8_budget_does_not_escape_russian_text(context_input) -> None:
    env = context_input
    original = await env.builder().build(env.snapshot.id, "BTCUSDT")
    size = len(original.model_dump_json().encode())
    bounded = await env.builder(max_bytes=size + 1).build(env.snapshot.id, "BTCUSDT")
    assert bounded == original


async def test_missing_market_and_account_timestamps_remain_journalable(context_input) -> None:
    class UnavailableAccount:
        reconciliation_healthy = False

        def balances(self):
            return [], None, True

        def public_health(self):
            return None, None

    env = context_input
    value = await env.builder(
        cache=MarketStateCache(["BTCUSDT"]), account=UnavailableAccount()
    ).build(env.snapshot.id, "BTCUSDT")
    assert value.as_of == env.snapshot.as_of
    assert value.market_source == "unavailable"
    assert value.portfolio["verified"] is False
    assert {"market_stale", "portfolio_unverified"}.issubset(value.limitations)
