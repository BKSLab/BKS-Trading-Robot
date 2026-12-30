"""Snapshot для WS-подключений (T1.8): состояние пары на момент коннекта.

Политика replay (спека §6, UC-04): после подключения/переподключения клиент
получает полный snapshot состояния, затем — дельты. Snapshot собирается из
доступного backend-процессу (ADR-0004): тикер и стакан — on-demand REST через
порт gateway, последняя свеча — из CandleRepository (БД). Чего нет — того нет:
в метаданных символа `is_stale=true` и `source_time=null`, события не шлём.

Сессия БД открывается коротко на сборку snapshot — провайдер не удерживает
ресурсы между вызовами (долгоживущий WS-обработчик безопасен).
"""

import logging
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any
from uuid import uuid4

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.core.clock import UtcNow, system_utc_now
from src.core.settings import TradingMode
from src.domain.events import EventChannel, EventSource, PlatformEvent
from src.domain.market.intervals import interval_to_ms
from src.domain.market.models import Candle, OrderBook
from src.services.ports.bybit import BybitMarketGateway
from src.services.ports.market_data import CandleRepository

logger = logging.getLogger(__name__)

CandleRepositoryFactory = Callable[[AsyncSession], CandleRepository]

# Глубина стакана в snapshot: UI получает полную глубину через REST,
# в стриме достаточно топ-уровней (глубину NOTIFY см. ADR-0003).
_SNAPSHOT_ORDERBOOK_DEPTH = 20


@dataclass
class SnapshotSymbolState:
    """Метаданные символа в snapshot_begin: честная свежесть данных."""

    symbol: str
    is_stale: bool
    source_time: datetime | None


@dataclass
class SnapshotBundle:
    """Snapshot: framing-метаданные + события для выдачи между begin/end."""

    environment: str
    states: list[SnapshotSymbolState]
    events: list[PlatformEvent[Any]] = field(default_factory=list)

    @property
    def is_fully_stale(self) -> bool:
        """True, когда ни по одному символу нет живых данных."""
        return all(state.is_stale for state in self.states)


class StreamSnapshotProvider:
    """Собирает snapshot состояния по символам для нового WS-подключения."""

    def __init__(
        self,
        gateway: BybitMarketGateway,
        session_factory: async_sessionmaker[AsyncSession],
        candles_repository: CandleRepositoryFactory,
        *,
        trading_mode: TradingMode,
        stale_after: timedelta,
        snapshot_interval: str = "1",
        event_source: EventSource = EventSource.BYBIT,
        utc_now: UtcNow = system_utc_now,
    ) -> None:
        self._gateway = gateway
        self._session_factory = session_factory
        self._candles_repository = candles_repository
        self._environment = trading_mode.value
        self._stale_after = stale_after
        self._snapshot_interval = snapshot_interval
        self._event_source = event_source
        self._utc_now = utc_now

    async def build(self, symbols: Sequence[str]) -> SnapshotBundle:
        """Собрать snapshot по символам; отказ по символу -> stale, без событий."""
        received_at = self._utc_now()
        bundle = SnapshotBundle(environment=self._environment, states=[])
        for symbol in symbols:
            state, events = await self._build_symbol(symbol, received_at)
            bundle.states.append(state)
            bundle.events.extend(events)
        logger.info(
            "📸 Snapshot собран: символов=%s, событий=%s",
            len(bundle.states),
            len(bundle.events),
        )
        return bundle

    # Блок приватных методов

    async def _build_symbol(
        self, symbol: str, received_at: datetime
    ) -> tuple[SnapshotSymbolState, list[PlatformEvent[Any]]]:
        """Один символ: тикер + стакан (REST), последняя свеча (БД)."""
        events: list[PlatformEvent[Any]] = []
        source_candidates: list[datetime] = []
        try:
            ticker = await self._gateway.ticker(symbol)
            events.append(self._wrap(EventChannel.MARKET_TICKER, ticker))
            source_candidates.append(ticker.observed_at)
        except Exception as error:
            logger.warning("⚠️ Snapshot: тикер %s недоступен (%s)", symbol, error)
        try:
            book: OrderBook = await self._gateway.orderbook_snapshot(
                symbol, depth=_SNAPSHOT_ORDERBOOK_DEPTH
            )
            events.append(self._wrap(EventChannel.MARKET_ORDERBOOK, book))
            if book.exchange_time is not None:
                source_candidates.append(book.exchange_time)
        except Exception as error:
            logger.warning("⚠️ Snapshot: стакан %s недоступен (%s)", symbol, error)
        try:
            candle = await self._latest_candle(symbol, received_at)
        except Exception as error:
            logger.warning("⚠️ Snapshot: свечи %s недоступны (%s)", symbol, error)
            candle = None
        if candle is not None:
            events.append(self._wrap(EventChannel.MARKET_KLINE, candle))
            interval_ms = interval_to_ms(self._snapshot_interval)
            source_candidates.append(candle.open_time + timedelta(milliseconds=interval_ms))
        source_time = max(source_candidates, default=None)
        is_stale = source_time is None or (received_at - source_time) > self._stale_after
        state = SnapshotSymbolState(symbol=symbol, is_stale=is_stale, source_time=source_time)
        return state, events

    async def _latest_candle(self, symbol: str, received_at: datetime) -> Candle | None:
        """Последняя свеча символа из БД в окне актуальности."""
        interval_ms = interval_to_ms(self._snapshot_interval)
        start = received_at - (self._stale_after + timedelta(milliseconds=2 * interval_ms))
        async with self._session_factory() as session:
            candles = await self._candles_repository(session).get_candles(
                symbol, self._snapshot_interval, start, received_at, limit=1
            )
        return candles[-1] if candles else None

    def _wrap(self, channel: EventChannel, payload: Any) -> PlatformEvent[Any]:
        """Обернуть payload в envelope с новым event_id (дедупликация на клиенте)."""
        return PlatformEvent(
            type=channel,
            event_id=uuid4().hex,
            timestamp_utc=self._utc_now(),
            source=self._event_source,
            payload=payload,
        )
