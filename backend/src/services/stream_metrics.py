"""Наблюдатель M1-метрик рыночного контура (T1.9, spec §10).

Backend-процесс не владеет WS worker'ом (ADR-0003/ADR-0004), поэтому метрики
собираются с того, что реально видно здесь: ретрансляция pipeline -> bridge
-> StreamHub. Задержка bridge (throttle + LISTEN/NOTIFY) включена в
`bybit_ws_last_message_age_seconds` — это честный лаг, видимый UI, а не
внутреннее время worker'а.

Метрики (имена — из spec §10):
- `bybit_ws_connected`: 1/0 по последнему system.status компонента
  `bybit.ws.public`; None, пока статус ни разу не приходил;
- `bybit_ws_last_message_age_seconds`: возраст последнего рыночного события
  любого канала (все каналы живут на одном WS-подключении);
- `market_orderbook_stale{symbol}`: 1, пока книгу нельзя считать живой:
  WS не подключён, снапшот ещё не получен, либо обновления молчат дольше
  порога (gap/обрыв видны как молчание — pipeline не публикует неживую
  книгу, T1.6).
"""

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

from src.core.clock import UtcNow, system_utc_now
from src.core.metrics import MetricsRegistry
from src.domain.events import EventChannel, PlatformEvent
from src.domain.market.models import ConnectionState, ConnectionStatus, OrderBook

BYBIT_WS_COMPONENT = "bybit.ws.public"
METRIC_WS_CONNECTED = "bybit_ws_connected"
METRIC_WS_MESSAGE_AGE = "bybit_ws_last_message_age_seconds"
METRIC_ORDERBOOK_STALE = "market_orderbook_stale"

# Рыночные каналы, по которым измеряется лаг последнего сообщения.
_MARKET_CHANNELS = frozenset(
    {
        EventChannel.MARKET_TICKER,
        EventChannel.MARKET_TRADE,
        EventChannel.MARKET_ORDERBOOK,
        EventChannel.MARKET_KLINE,
    }
)


@dataclass
class StreamMetricsView:
    """Значения M1-метрик на момент чтения."""

    bybit_ws_connected: int | None
    bybit_ws_last_message_age_seconds: float | None
    market_orderbook_stale: dict[str, int] = field(default_factory=dict)


class StreamMetricsTracker:
    """Обновляет метрики по ретранслируемым событиям; читается эндпоинтом."""

    def __init__(
        self,
        symbols: Any,
        *,
        stale_after: timedelta,
        registry: MetricsRegistry | None = None,
        component: str = BYBIT_WS_COMPONENT,
        utc_now: UtcNow = system_utc_now,
    ) -> None:
        self._symbols = tuple(symbols)
        self._stale_after = stale_after
        self._registry = registry if registry is not None else MetricsRegistry()
        self._component = component
        self._utc_now = utc_now
        self._ws_connected: bool | None = None
        self._last_market_event_at: datetime | None = None
        self._last_book_at: dict[str, datetime] = {}

    @property
    def registry(self) -> MetricsRegistry:
        """Реестр, в который трекер публикует значения (экспорт/тесты)."""
        return self._registry

    def observe(self, event: PlatformEvent[Any]) -> None:
        """Учесть одно ретранслируемое событие (вызывается StreamHub)."""
        if event.type == EventChannel.SYSTEM_STATUS and isinstance(
            event.payload, ConnectionStatus
        ):
            if event.payload.component == self._component:
                self._ws_connected = event.payload.state == ConnectionState.CONNECTED
                self._registry.set_gauge(METRIC_WS_CONNECTED, self._ws_connected)
            return
        if event.type not in _MARKET_CHANNELS:
            return
        now = self._utc_now()
        self._last_market_event_at = now
        if event.type == EventChannel.MARKET_ORDERBOOK and isinstance(
            event.payload, OrderBook
        ):
            symbol = event.payload.symbol
            self._last_book_at[symbol] = now
            self._registry.set_gauge(METRIC_ORDERBOOK_STALE, 0, {"symbol": symbol})

    def view(self) -> StreamMetricsView:
        """Текущие значения метрик; заодно синхронизирует gauge'и реестра."""
        now = self._utc_now()
        age: float | None = None
        if self._last_market_event_at is not None:
            age = max(0.0, (now - self._last_market_event_at).total_seconds())
            self._registry.set_gauge(METRIC_WS_MESSAGE_AGE, age)
        connected = self._ws_connected
        if connected is not None:
            self._registry.set_gauge(METRIC_WS_CONNECTED, connected)
        stale: dict[str, int] = {}
        for symbol in self._symbols:
            is_stale = self._book_is_stale(symbol, now)
            stale[symbol] = is_stale
            self._registry.set_gauge(METRIC_ORDERBOOK_STALE, is_stale, {"symbol": symbol})
        return StreamMetricsView(
            bybit_ws_connected=connected,
            bybit_ws_last_message_age_seconds=age,
            market_orderbook_stale=stale,
        )

    def _book_is_stale(self, symbol: str, now: datetime) -> int:
        """1, пока книгу символа нельзя считать живой (см. модульный docstring)."""
        if self._ws_connected is not True:
            return 1
        last_book_at = self._last_book_at.get(symbol)
        if last_book_at is None:
            return 1
        return int((now - last_book_at) > self._stale_after)
