"""Composition of the DEMO-only coordinator and existing audited execution ports."""

import asyncio
from collections.abc import Sequence
from datetime import datetime, timedelta
from decimal import Decimal
from os import getenv
from pathlib import Path
from typing import Annotated, cast

import httpx
from fastapi import Depends, Request
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.core.clock import UtcNow, system_utc_now
from src.core.settings import Settings
from src.dependencies.demo_strategy_selector import build_demo_strategy_selector
from src.dependencies.llm_runtime import runtime_configuration_hash
from src.dependencies.manual_exit import exit_journal, exit_repository
from src.domain.autopilot import AutopilotSymbol
from src.domain.market.freshness import order_book_ages
from src.domain.market.models import OrderBook
from src.domain.market.orderbook import StaleOrderBookError
from src.domain.scalp_selection_history import ScalpSignalCoverage
from src.infrastructure.llm.scalp_selection import ScalpSelectionModel
from src.infrastructure.persistence.repositories.autopilot import AutopilotRepository
from src.infrastructure.persistence.repositories.operations import OperationsRepository
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from src.infrastructure.persistence.scalp_replay import ScalpReplayArchive
from src.services.autopilot import AutopilotService
from src.services.autopilot_execution import AutopilotExecutionAdapter
from src.services.context_snapshot import ContextPipelineReadService
from src.services.demo_strategy_selector import DemoStrategyWindowSelector
from src.services.instrument_service import InstrumentService
from src.services.llm import LlmService
from src.services.market_state import MarketStateCache
from src.services.ports.bybit import BybitMarketGateway
from src.services.ports.runtime import TradingJournalFactory
from src.services.ports.trading import TradingJournalRepository as TradingJournalPort
from src.services.runtime import TradingRuntime
from src.services.scalp_selection import ScalpHourSelector, ScalpSelectionNews, selection_news
from src.services.scalping import ScalpSignalService
from src.services.strategy_observer import StrategyObserver
from src.services.time_sync import TimeSyncError, VerifiedExchangeClock
from src.services.trading.manual_exit import ManualExitProjector, ManualExitService
from src.services.trading.spot_exit import DemoNativeStopProtection


def build_autopilot(
    settings: Settings,
    sessions: async_sessionmaker[AsyncSession],
    runtime: TradingRuntime,
    analysis: LlmService,
    market: MarketStateCache,
    instruments: InstrumentService,
    context: ContextPipelineReadService,
    history_market: BybitMarketGateway | None = None,
    *,
    history_utc_now: UtcNow | None = None,
    history_clock: VerifiedExchangeClock | None = None,
    llm_transport: httpx.AsyncClient | None = None,
    strategy_observer: StrategyObserver | None = None,
) -> AutopilotService:
    if history_clock is not None:
        history_utc_now = history_clock.lower_bound_now
    if (
        settings.autopilot.enabled
        and settings.autopilot.signal_mode != "llm"
        and (history_market is None or history_utc_now is None)
    ):
        raise ValueError(
            "Enabled scalp history requires a verified exchange clock and market gateway."
        )
    repositories = exit_repository("demo")

    def exit_journals(cycle: str, command: str, step: Decimal | None) -> TradingJournalFactory:
        return exit_journal(cycle, command, step, environment="demo")

    def protection(journal: TradingJournalPort) -> DemoNativeStopProtection:
        # Only the composition root touches process-owned concrete gateway resources.
        runtime._require_ready()
        assert runtime._gateway is not None and runtime._account is not None
        return DemoNativeStopProtection(
            runtime._service(journal),
            runtime._gateway,
            runtime._account,
            journal,
            environment="demo",
        )

    close = ManualExitService(
        sessions,
        repositories,
        exit_journals,
        runtime,
        command_limit=settings.trading.bulk_command_limit,
        projector=ManualExitProjector(sessions, repositories),
    )
    execution = AutopilotExecutionAdapter(
        sessions,
        runtime,
        settings.autopilot,
        market,
        instruments,
        context,
        TradingJournalRepository,
        repositories,
        exit_journals,
        OperationsRepository,
        close,
        protection,
        exchange_utc_now=history_clock.now if history_clock is not None else None,
    )
    replay_directory = getenv("SCALP_REPLAY_DIRECTORY")
    replay_archive = ScalpReplayArchive(Path(replay_directory)) if replay_directory else None
    signals = (
        ScalpSignalService(
            market,
            history_market,
            instruments,
            runtime.fee_rate,
            history_utc_now=history_utc_now,
            refresh_history_clock=history_clock.synchronize if history_clock is not None else None,
            capture_replay=replay_archive is not None,
        )
        if (
            history_market is not None
            and history_utc_now is not None
            and settings.autopilot.signal_mode != "llm"
        )
        else None
    )
    hour_selector: ScalpHourSelector | DemoStrategyWindowSelector | None = None
    if settings.autopilot.all_strategy_demo:
        if strategy_observer is None or llm_transport is None or history_clock is None:
            raise ValueError(
                "All-strategy DEMO requires the committed strategy feed and LLM transport."
            )
        verified_clock = history_clock

        def candidate_book(symbol: str, max_age_ms: int) -> OrderBook | None:
            try:
                book = market.book_snapshot(symbol)
                exchange_now = verified_clock.now()
            except (KeyError, StaleOrderBookError, TimeSyncError):
                return None
            age_limit = timedelta(milliseconds=max_age_ms)
            if (
                book.best_bid is not None
                and book.best_ask is not None
                and order_book_ages(
                    book, local_now=system_utc_now(), exchange_now=exchange_now
                ).is_fresh(age_limit)
            ):
                return book
            return None

        hour_selector = build_demo_strategy_selector(
            settings,
            sessions,
            llm_transport,
            strategy_observer.selection_inputs,
            recent_ready=strategy_observer.recent_ready_count,
            book_reader=candidate_book,
        )
    elif signals is not None and settings.autopilot.selection_mode == "llm":
        model = (
            ScalpSelectionModel(llm_transport, settings.llm) if llm_transport is not None else None
        )

        async def recent_signals(
            symbols: Sequence[AutopilotSymbol], cutoff: datetime
        ) -> tuple[ScalpSignalCoverage, ...]:
            async with sessions() as session:
                return await AutopilotRepository(session, "demo").recent_scalp_signal_coverage(
                    symbols, cutoff
                )

        async def news(
            symbols: Sequence[AutopilotSymbol], cutoff: datetime
        ) -> tuple[ScalpSelectionNews, ...]:
            async def read(symbol: AutopilotSymbol) -> ScalpSelectionNews | None:
                snapshot = await context.latest_snapshot(symbols=(symbol,), as_of=cutoff)
                return selection_news(snapshot, symbol, cutoff) if snapshot is not None else None

            # The existing context pipeline produces pair-specific snapshots for BTC/ETH.
            covered = (symbol for symbol in symbols if symbol in {"BTCUSDT", "ETHUSDT"})
            results = await asyncio.gather(*(read(symbol) for symbol in covered))
            return tuple(row for row in results if row is not None)

        hour_selector = ScalpHourSelector(signals, model, recent_signals=recent_signals, news=news)
    return AutopilotService(
        sessions,
        AutopilotRepository,
        execution,
        analysis,
        settings.autopilot,
        analysis_configuration_hash=runtime_configuration_hash(settings),
        replay_writer=replay_archive.write if replay_archive is not None else None,
        signals=signals,
        hour_selector=hour_selector,
        strategy_signals=strategy_observer.ready_signal
        if settings.autopilot.all_strategy_demo and strategy_observer
        else None,
        strategy_policy=settings.strategies if settings.autopilot.all_strategy_demo else None,
    )


def get_autopilot(request: Request) -> AutopilotService:
    service = getattr(request.app.state, "autopilot", None)
    if service is None:
        from src.exceptions import DomainValidationError

        raise DomainValidationError("Autopilot lifecycle is not initialized.")
    return cast(AutopilotService, service)


AutopilotDep = Annotated[AutopilotService, Depends(get_autopilot)]
