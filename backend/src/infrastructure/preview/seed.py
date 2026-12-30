"""Bounded synthetic scenarios; every balance and execution is produced locally."""

import hashlib
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from decimal import Decimal

from sqlalchemy import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.db.models import (
    CandleRecord,
    ContextSourceRecord,
    ManualExitAllocationRecord,
    ManualExitCommandRecord,
    TradingControlRecord,
)
from src.domain.analysis import AnalysisPolicy
from src.domain.context import ContextRawItem
from src.domain.context.pipeline import ContextPolicy
from src.domain.events import EventChannel, EventSource, PlatformEvent
from src.domain.market.models import BookLevel, OrderBookUpdate, Ticker
from src.domain.portfolio import EquityPoint
from src.domain.trading.enums import InternalOrderStatus, OrderSide, OrderType
from src.domain.trading.models import OrderIntent, SpotOrderRequest
from src.infrastructure.analysis.mock import MockAnalysisAdapter
from src.infrastructure.paper import PaperExecutionConfig, PaperExecutionSimulator
from src.infrastructure.persistence.repositories.analysis import AnalysisRepository
from src.infrastructure.persistence.repositories.context import ContextRepository
from src.infrastructure.persistence.repositories.context_pipeline import ContextPipelineRepository
from src.infrastructure.persistence.repositories.decisions import DecisionRepository
from src.infrastructure.persistence.repositories.manual_exit import ManualExitRepository
from src.infrastructure.persistence.repositories.operations import OperationsRepository
from src.infrastructure.persistence.repositories.paper import PaperStateRepository
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from src.infrastructure.preview.market import instruments, reference_price
from src.services.analysis import AnalysisService
from src.services.context_normalization import EventNormalizationService
from src.services.context_snapshot import MarketContextService, PromptContextProvider
from src.services.decisions import StrategyEngine
from src.services.market_state import MarketStateCache
from src.services.trading.lifecycle import OrderLifecycleService
from src.services.trading.manual_exit import ManualExitProjector

ACTOR = "[PREVIEW] synthetic seed"
INITIAL_USDT = Decimal("10000")


class _PreviewContextRepository(ContextPipelineRepository):
    async def read_consistent(self) -> None:
        """The seed owns all input writes in one exclusively locked outer transaction."""


class _PaperScenario:
    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        now: datetime,
        config: PaperExecutionConfig,
    ) -> None:
        self.sessions, self.now = sessions, now - timedelta(days=2)
        self.config = config
        self.cache = MarketStateCache([item.symbol for item in instruments()])
        self.simulator = PaperExecutionSimulator(
            self.cache,
            instruments(),
            {"USDT": INITIAL_USDT},
            config=config,
            utc_now=lambda: self.now,
        )
        self.prices = {item.symbol: reference_price(item.symbol) for item in instruments()}
        self.sequence = 0

    def market(
        self, symbol: str, price: Decimal, *, ask_qty: Decimal = Decimal("10"), sell: bool = False
    ) -> None:
        """Publish an explicitly synthetic historical book to the real simulator."""
        self.sequence += 1
        self.prices[symbol] = price
        ticker = Ticker(
            symbol=symbol,
            last_price=price,
            high_price_24h=price * Decimal("1.02"),
            low_price_24h=price * Decimal("0.98"),
            volume_24h=Decimal("100"),
            turnover_24h=price * 100,
            price_change_24h=Decimal(0),
            observed_at=self.now,
        )
        book = OrderBookUpdate(
            symbol=symbol,
            is_snapshot=True,
            bids=[BookLevel(price=price if sell else price - Decimal("0.01"), qty=Decimal("10"))],
            asks=[BookLevel(price=price + Decimal("0.01") if sell else price, qty=ask_qty)],
            update_id=self.sequence,
            received_at=self.now,
        )
        for channel, payload in (
            (EventChannel.MARKET_TICKER, ticker),
            (EventChannel.MARKET_ORDERBOOK, book),
        ):
            self.cache.apply_event(
                PlatformEvent(
                    type=channel,
                    event_id=f"preview-{self.sequence}-{channel.value}",
                    timestamp_utc=self.now,
                    source=EventSource.PAPER,
                    environment="paper",
                    payload=payload,
                )
            )

    async def equity(self) -> None:
        """Record a valuation of actual simulated free+reserved asset balances."""
        total = Decimal(0)
        for balance in await self.simulator.balances():
            quote = Decimal(1) if balance.asset == "USDT" else self.prices[balance.asset + "USDT"]
            total += (balance.free + balance.locked) * quote
        async with self.sessions() as session:
            await OperationsRepository(session, "paper").save_equity(
                EquityPoint(time=self.now, equity_usdt=total),
                self.now.replace(second=0, microsecond=0),
            )

    async def order(
        self, key: str, symbol: str, side: OrderSide, qty: str, *, price: Decimal | None = None
    ) -> str:
        link = f"preview-{key}"
        request = SpotOrderRequest(
            symbol=symbol,
            side=side,
            order_type=OrderType.LIMIT if price else OrderType.MARKET,
            qty=Decimal(qty),
            price=price,
            order_link_id=link,
        )
        ack = await self.simulator.submit(request)
        if not ack.accepted:
            raise RuntimeError("Preview synthetic order was not accepted.")
        intent = OrderIntent(
            intent_id=link,
            order_link_id=link,
            environment="paper",
            request=request,
            status=InternalOrderStatus.ACKNOWLEDGED,
            created_at=self.now,
        )
        async with self.sessions() as session:
            journal = TradingJournalRepository(session)
            await journal.save_intent(intent)
        await self.project(link, symbol)
        await self.equity()
        return link

    async def project(self, link: str, symbol: str) -> None:
        active = await self.simulator.open_orders(symbol)
        terminal, _ = await self.simulator.order_history(symbol)
        observed = next(order for order in [*active, *terminal] if order.order_link_id == link)
        fills = [
            fill for fill in await self.simulator.executions(symbol) if fill.order_link_id == link
        ]
        async with self.sessions() as session:
            await OrderLifecycleService(
                TradingJournalRepository(session), environment="paper", utc_now=lambda: self.now
            ).apply_observation(link, observed=observed, fills=fills)

    async def close(self, entry: str, exit_link: str, qty: Decimal) -> None:
        """Associate real exit fills explicitly, then use production cash-flow projection."""
        command = f"preview-close-{entry}"
        async with self.sessions() as session:
            session.add(
                ManualExitCommandRecord(
                    command_id=command,
                    environment="paper",
                    cycle_ids=[f"tc-{entry}"],
                    errors={},
                    actor=ACTOR,
                    created_at=self.now,
                )
            )
            await session.flush()
            session.add(
                ManualExitAllocationRecord(
                    intent_id=exit_link,
                    cycle_id=f"tc-{entry}",
                    command_id=command,
                    requested_qty=qty,
                    active=True,
                    created_at=self.now,
                )
            )
            await session.commit()
        await ManualExitProjector(
            self.sessions, ManualExitRepository, utc_now=lambda: self.now
        ).project()

    async def run(self, boundary: datetime) -> None:
        for symbol, price in self.prices.items():
            self.market(symbol, price)
        await self.equity()
        win = await self.order("btc-win-entry", "BTCUSDT", OrderSide.BUY, "0.005")
        self.now += timedelta(hours=4)
        self.market("BTCUSDT", reference_price("BTCUSDT") * Decimal("1.01"), sell=True)
        exit_link = await self.order("btc-win-exit", "BTCUSDT", OrderSide.SELL, "0.005")
        await self.close(win, exit_link, Decimal("0.005"))
        self.now += timedelta(hours=4)
        self.market("ETHUSDT", reference_price("ETHUSDT"))
        loss = await self.order("eth-loss-entry", "ETHUSDT", OrderSide.BUY, "0.1")
        self.now += timedelta(hours=4)
        self.market("ETHUSDT", reference_price("ETHUSDT") * Decimal("0.99"), sell=True)
        exit_link = await self.order("eth-loss-exit", "ETHUSDT", OrderSide.SELL, "0.1")
        await self.close(loss, exit_link, Decimal("0.1"))
        self.now += timedelta(hours=12)
        self.market("BTCUSDT", reference_price("BTCUSDT"))
        await self.order("btc-open", "BTCUSDT", OrderSide.BUY, "0.003")
        self.now += timedelta(hours=12)
        self.market("ETHUSDT", reference_price("ETHUSDT"), ask_qty=Decimal("0.04"))
        await self.order(
            "eth-partial", "ETHUSDT", OrderSide.BUY, "0.1", price=reference_price("ETHUSDT")
        )
        self.now += timedelta(hours=4)
        self.market("BTCUSDT", reference_price("BTCUSDT"))
        await self.order(
            "btc-active",
            "BTCUSDT",
            OrderSide.BUY,
            "0.001",
            price=reference_price("BTCUSDT") * Decimal("0.95"),
        )
        self.now += timedelta(hours=4)
        self.market("ETHUSDT", reference_price("ETHUSDT"))
        canceled = await self.order(
            "eth-canceled",
            "ETHUSDT",
            OrderSide.BUY,
            "0.02",
            price=reference_price("ETHUSDT") * Decimal("0.95"),
        )
        await self.simulator.cancel(None, canceled, "ETHUSDT")
        await self.project(canceled, "ETHUSDT")
        self.now = boundary
        for symbol in self.prices:
            self.market(symbol, reference_price(symbol))
        await self.equity()
        # The complete journal was persisted; do not replay old private events as new UI messages.
        self.simulator.drain_events()
        snapshot = self.simulator.snapshot()
        validator = PaperExecutionSimulator(
            self.cache, instruments(), {}, config=self.config, utc_now=lambda: self.now
        )
        validator.restore_snapshot(snapshot)
        async with self.sessions() as session:
            await PaperStateRepository(session).save(snapshot, expected_revision=None, now=boundary)


async def seed_scenarios(
    sessions: async_sessionmaker[AsyncSession], now: datetime, config: PaperExecutionConfig
) -> None:
    """Create a bounded internally consistent paper account and clearly marked UI facts."""
    await _PaperScenario(sessions, now, config).run(now)
    async with sessions() as session:
        candles = []
        end = now.replace(second=0, microsecond=0)
        for instrument in instruments():
            base = reference_price(instrument.symbol)
            for index in range(300):
                opened = end - timedelta(minutes=300 - index)
                drift = Decimal((index % 40) - 20) / Decimal("10000")
                price = (base * (1 + drift)).quantize(Decimal("0.01"))
                close = price + (Decimal("0.01") if index % 2 else Decimal("-0.01"))
                volume = Decimal("0.02") if instrument.base_coin == "BTC" else Decimal("0.5")
                candles.append(
                    dict(
                        symbol=instrument.symbol,
                        interval="1",
                        open_time=opened,
                        open=price,
                        high=max(price, close) + base * Decimal("0.0002"),
                        low=min(price, close) - base * Decimal("0.0002"),
                        close=close,
                        volume=volume,
                        turnover=volume * close,
                        is_closed=True,
                        recorded_at=now,
                    )
                )
        await session.execute(insert(CandleRecord), candles)
        session.add(TradingControlRecord(environment="paper", entries_paused=True, updated_at=now))
        await session.commit()
    await _seed_context(sessions, now)


async def _seed_context(sessions: async_sessionmaker[AsyncSession], now: datetime) -> None:
    titles = (
        "[PREVIEW] Bitcoin network maintenance exercise",
        "[PREVIEW] Ethereum research briefing for the test dashboard",
        "[ТЕСТ] Synthetic calendar: scheduled market statistics",
        "[PREVIEW] Bitcoin and Ethereum example market context",
    )
    async with sessions() as session:
        for index, title in enumerate(titles):
            source = ContextSourceRecord(
                name=f"[PREVIEW] Synthetic source {index + 1}",
                kind="rss",
                url=f"https://example.invalid/preview/source-{index + 1}",
                enabled=False,
                priority="P2",
                poll_interval_seconds=3600,
                health_status="unavailable",
                last_error="preview_synthetic_data_only",
                tags=["preview", "synthetic"],
                created_at=now - timedelta(days=1),
                updated_at=now,
            )
            session.add(source)
            await session.flush()
            digest = hashlib.sha256(title.encode()).hexdigest()
            await ContextRepository(session, notify_channel="preview_seed").append_raw_items(
                [
                    ContextRawItem(
                        source_id=source.id,
                        external_id=f"preview-news-{index + 1}",
                        source_url=f"https://example.invalid/preview/news-{index + 1}",
                        fetched_at=now - timedelta(minutes=20 - index),
                        title=title,
                        description="[PREVIEW] Synthetic fixture; never fetched externally.",
                        content_hash=digest,
                        ingestion_key=digest,
                    )
                ],
                commit=False,
            )
        await session.commit()

    @asynccontextmanager
    async def repositories() -> AsyncIterator[ContextPipelineRepository]:
        async with sessions() as session:
            yield _PreviewContextRepository(session)

    policy = ContextPolicy()
    report = await EventNormalizationService(repositories, policy).normalize_pending()
    if report.failed or report.processed != len(titles):
        raise RuntimeError("Preview context normalization failed.")
    snapshots = MarketContextService(repositories, policy, utc_now=lambda: now)
    analyses = AnalysisService(
        sessions,
        AnalysisRepository,
        DecisionRepository,
        snapshots,
        PromptContextProvider(snapshots),
        MockAnalysisAdapter(),
        StrategyEngine(),
        AnalysisPolicy(max_input_bytes=65536, max_result_chars=4000, mock_timeout_seconds=5),
        environment="paper",
        utc_now=lambda: now,
    )
    for symbol in ("BTCUSDT", "ETHUSDT"):
        snapshot = await snapshots.build_snapshot([symbol], now)
        assert snapshot.id is not None
        await analyses.mock(snapshot.id, symbol, actor=ACTOR, correlation_id="[PREVIEW] mock-only")
