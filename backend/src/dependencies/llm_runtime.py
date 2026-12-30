"""Compose the shared reference transport, durable observer and read-only context graph."""

import asyncio
import hashlib
import json
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import cast

import httpx
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.clients.llm import LlmClient
from src.core.settings import Settings
from src.domain.llm import LlmEnvironment
from src.domain.llm_validation import validate_llm_decision
from src.domain.market.models import Candle
from src.domain.risk.risk_manager import RiskLimits
from src.domain.trading.dust import DustSnapshot
from src.infrastructure.llm.runner import (
    StructuredPromptRunner,
    configuration_hash,
    prompt_registry,
)
from src.infrastructure.persistence.repositories.llm import LlmRepository
from src.infrastructure.persistence.repositories.operations import OperationsRepository
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from src.infrastructure.persistence.repositories.trading_api import TradingApiRepository
from src.services.context_snapshot import ContextPipelineReadService
from src.services.instrument_service import InstrumentService
from src.services.llm import LlmService, LlmWorker
from src.services.llm_context import LlmContextPolicy, LlmInputBuilder, closed_minute_history
from src.services.market_state import MarketStateCache
from src.services.ports.bybit import BybitMarketGateway
from src.services.runtime import TradingRuntime


@dataclass(frozen=True)
class LlmResources:
    service: LlmService
    worker: LlmWorker
    transport: httpx.AsyncClient

    async def close(self) -> None:
        """Release work leases before closing the process-owned HTTP connection pool."""
        await self.worker.close()
        await self.transport.aclose()


def runtime_configuration_hash(settings: Settings) -> str:
    """Fingerprint LLM semantics and current risk policy without credentials."""
    return hashlib.sha256(
        json.dumps(
            {
                "llm": configuration_hash(settings.llm),
                "risk": settings.risk.model_dump(mode="json"),
                "news_pipeline": settings.news.pipeline.model_dump(mode="json"),
                "environment": settings.bybit.trading_mode.value,
                "preview_mode": settings.app.preview_mode,
            },
            sort_keys=True,
        ).encode()
    ).hexdigest()


def build_llm_resources(
    settings: Settings,
    sessions: async_sessionmaker[AsyncSession],
    snapshots: ContextPipelineReadService,
    market: MarketStateCache,
    account: TradingRuntime,
    instruments: InstrumentService,
    *,
    history_market: BybitMarketGateway | None = None,
) -> LlmResources:
    """Build an explicit observer graph with no exchange command dependency."""
    policy = settings.llm
    transport = httpx.AsyncClient(
        timeout=httpx.Timeout(policy.timeout_seconds),
        limits=httpx.Limits(
            max_connections=policy.max_concurrency,
            max_keepalive_connections=policy.max_concurrency,
        ),
        trust_env=False,
        follow_redirects=False,
    )
    client = LlmClient(
        httpx_client=transport,
        model=policy.model_news_extract,
        url=policy.api_url,
        headers={
            "Authorization": "Bearer "
            + (policy.api_key.get_secret_value() if policy.api_key else ""),
        },
        temperature=None,
        stream=False,
        timeout=policy.timeout_seconds,
        retries=policy.retries,
        delay=policy.retry_delay_seconds,
        max_delay=policy.max_retry_delay_seconds,
    )
    runner = StructuredPromptRunner(
        client, policy, semaphore=asyncio.Semaphore(policy.max_concurrency)
    )
    risk = settings.risk
    environment = cast(LlmEnvironment, settings.bybit.trading_mode.value)

    async def history(symbol: str, now: datetime) -> list[Candle]:
        assert history_market is not None
        # Host UTC may differ from the exchange by a bounded offset. Keep the newest
        # incomplete exchange minute out even before the host clock is synchronized.
        end = (now - timedelta(minutes=1)).replace(second=0, microsecond=0)
        rows = await history_market.candles(
            symbol,
            "1",
            int((end - timedelta(minutes=30)).timestamp() * 1000),
            int(end.timestamp() * 1000),
        )
        return closed_minute_history(rows, end)

    async def dust(since: datetime) -> DustSnapshot:
        return await account.dust_snapshot(since=since)

    builder = LlmInputBuilder(
        snapshots,
        market,
        account,
        instruments,
        sessions,
        TradingJournalRepository,
        OperationsRepository,
        TradingApiRepository,
        LlmContextPolicy(
            environment=environment,
            preview_mode=settings.app.preview_mode,
            # Downstream calls also carry the bounded outputs of earlier stages.
            max_input_bytes=policy.max_input_bytes // 2,
            max_data_age=timedelta(seconds=risk.risk_data_max_age_seconds),
            fee_reserve_rate=policy.proposal_fee_reserve_rate,
            expected_context_config=settings.news.pipeline.model_dump(mode="json"),
            autopilot_policy=settings.autopilot.model_dump(mode="json")
            if settings.autopilot.enabled
            else None,
            risk=RiskLimits(
                max_order_notional=risk.risk_max_order_notional,
                max_open_positions=risk.risk_max_open_positions,
                max_daily_loss=risk.risk_max_daily_loss,
                leverage_allowed=risk.risk_leverage_allowed,
                quote_asset=risk.risk_quote_asset,
                day_start_hour_utc=risk.risk_day_start_hour_utc,
            ),
        ),
        history_reader=history if settings.autopilot.enabled and history_market else None,
        dust_reader=dust if settings.autopilot.enabled else None,
    )
    service = LlmService(
        sessions,
        policy,
        environment=environment,
        registry=prompt_registry(policy),
        configuration_hash=runtime_configuration_hash(settings),
        repository_factory=LlmRepository,
        input_builder=builder.build,
        validator=validate_llm_decision,
        runner=runner,
    )
    return LlmResources(service, LlmWorker(service), transport)
