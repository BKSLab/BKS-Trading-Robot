"""Production composition root paper/demo; live API здесь исключён."""

from datetime import datetime, timedelta
from typing import cast

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.core.clock import system_utc_now
from src.core.settings import Settings
from src.domain.autopilot import autopilot_configuration_hash
from src.domain.common import TradingEnvironment
from src.domain.risk.risk_manager import RiskLimits, RiskManager
from src.domain.trading.dust import BoundedDustPolicy
from src.infrastructure.bybit.client import BybitHttpClient
from src.infrastructure.bybit.private_clients import build_execution_clients
from src.infrastructure.paper.durable import DurablePaperExecutionGateway
from src.infrastructure.paper.execution_simulator import (
    PaperExecutionConfig,
)
from src.infrastructure.persistence.demo_admission import pending_demo_buy, read_demo_revision
from src.infrastructure.persistence.repositories.manual_exit import (
    ExitQueuedTradingJournal,
    ManualExitRepository,
)
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from src.infrastructure.persistence.repositories.trading_api import (
    TradingApiRepository,
)
from src.infrastructure.persistence.runtime_lease import RuntimeLease
from src.services.instrument_service import InstrumentService
from src.services.ports.bybit import BybitAccountGateway, BybitMarketGateway, BybitTradingGateway
from src.services.runtime import RuntimeUnavailableError, TradingRuntime
from src.services.runtime_market import RuntimeMarketFeed
from src.services.time_sync import TimeSyncGuard
from src.services.trading.admission_snapshot import DemoAdmissionSnapshots
from src.services.trading.manual_exit import BoundedDustService, ManualExitProjector


class _PrivateHealth:
    def __init__(self, feed: RuntimeMarketFeed, environment: TradingEnvironment) -> None:
        self._feed, self._environment = feed, environment

    def last_heartbeat_at(self) -> datetime | None:
        return self._feed.private_last_heartbeat_at(self._environment)


def build_trading_runtime(
    settings: Settings,
    sessions: async_sessionmaker[AsyncSession],
    feed: RuntimeMarketFeed,
    instruments: InstrumentService,
    market: BybitMarketGateway,
    transport: BybitHttpClient,
) -> TradingRuntime:
    """Собрать один simulator для paper или раздельно подписанный demo gateway."""
    environment = cast(TradingEnvironment, settings.bybit.trading_mode.value)

    async def gateways() -> tuple[BybitTradingGateway, BybitAccountGateway]:
        if environment == "paper":
            simulator = await DurablePaperExecutionGateway.create(
                sessions,
                feed.cache,
                await instruments.get_all(),
                {"USDT": settings.trading.paper_initial_usdt},
                config=PaperExecutionConfig(
                    max_data_age=timedelta(seconds=settings.risk.risk_data_max_age_seconds),
                ),
            )
            return simulator, simulator
        if environment != "demo":
            raise RuntimeUnavailableError("Only paper and demo are supported by trading API.")
        clients = build_execution_clients(settings.bybit, transport)
        return clients.orders, clients.account

    risk = settings.risk
    expected_autopilot_hash = (
        autopilot_configuration_hash(settings.autopilot.model_dump(mode="json"), "")
        if environment == "demo" and settings.autopilot.signal_mode != "llm"
        else None
    )

    def journal(session: AsyncSession) -> TradingJournalRepository:
        result = TradingJournalRepository(session)
        result.expected_autopilot_configuration_hash = expected_autopilot_hash
        return result

    def exit_repository(session: AsyncSession) -> ManualExitRepository:
        return ManualExitRepository(session, environment)

    def queued_journal(session: AsyncSession) -> ExitQueuedTradingJournal:
        result = ExitQueuedTradingJournal(session, environment=environment)
        result.expected_autopilot_configuration_hash = expected_autopilot_hash
        return result

    dust = None
    if (
        environment == "demo"
        and settings.autopilot.enabled
        and settings.autopilot.max_cycle_dust_quote > 0
    ):
        dust = BoundedDustService(
            sessions,
            exit_repository,
            feed.cache,
            instruments,
            policy=BoundedDustPolicy(
                enabled=True,
                max_cycle_quote=settings.autopilot.max_cycle_dust_quote,
                max_total_quote=settings.autopilot.max_total_dust_quote,
            ),
            data_max_age=timedelta(seconds=risk.risk_data_max_age_seconds),
        )
    demo_admission = None
    if (
        dust is not None
        and settings.autopilot.all_strategy_demo
        and risk.risk_max_open_positions == 1
        and settings.autopilot.trading_symbols == ("ETHUSDT",)
        and settings.autopilot.watch_symbols == ("ETHUSDT",)
    ):
        demo_admission = DemoAdmissionSnapshots(
            sessions, read_demo_revision, pending_demo_buy, dust, instruments, symbol="ETHUSDT"
        )

    return TradingRuntime(
        sessions,
        gateways,
        RuntimeLease(sessions.kw["bind"]),
        feed.cache,
        instruments,
        TimeSyncGuard(
            transport.synchronized_server_time if environment == "demo" else market.server_time,
            utc_now=transport.exchange_clock.now if environment == "demo" else system_utc_now,
            recv_window_ms=settings.bybit.bybit_recv_window_ms,
        ),
        feed if environment == "paper" else _PrivateHealth(feed, environment),
        RiskManager(
            RiskLimits(
                max_order_notional=risk.risk_max_order_notional,
                verified_eth_demo_entry_max_order_notional=(
                    settings.verified_eth_demo_entry_max_order_notional
                    if environment == "demo"
                    else None
                ),
                max_open_positions=risk.risk_max_open_positions,
                max_daily_loss=risk.risk_max_daily_loss,
                quote_asset=risk.risk_quote_asset,
                day_start_hour_utc=risk.risk_day_start_hour_utc,
            )
        ),
        journal_factory=journal,
        queued_journal_factory=queued_journal,
        repository_factory=TradingApiRepository,
        environment=environment,
        manual_enabled=settings.trading.manual_orders_enabled,
        demo_clock=transport.exchange_clock
        if environment == "demo" and settings.autopilot.all_strategy_demo
        else None,
        demo_admission=demo_admission,
        interval_seconds=settings.trading.runtime_interval_seconds,
        data_max_age=timedelta(seconds=risk.risk_data_max_age_seconds),
        private_stream_max_silence=timedelta(seconds=risk.risk_private_stream_max_silence_seconds),
        publish=lambda event: None,
        exit_projector=ManualExitProjector(sessions, exit_repository)
        if environment in ("paper", "demo")
        else None,
        dust_allowances=dust,
    )
