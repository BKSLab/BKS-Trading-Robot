"""Фильтр подписок WS /api/v1/stream (T1.8): символы x каналы.

Живёт в api-слое: презентационная логика протокола WS, зависит только от domain.

None = «всё» в пределах серверного allowed_channels. Каналы без символа
(system.status и будущие торговые/системные) проходят фильтр символов всегда.
"""

from typing import Any

from src.domain.events import EventChannel, PlatformEvent


class SubscriptionFilter:
    """Пропускает события по подписке клиента (символы и каналы)."""

    def __init__(
        self,
        *,
        symbols: set[str] | None = None,
        channels: set[str] | None = None,
        allowed_channels: set[str] | None = None,
    ) -> None:
        self.symbols = symbols
        self.channels = channels
        self._allowed_channels = (
            frozenset(allowed_channels) if allowed_channels is not None else None
        )

    def allows(self, event: PlatformEvent[Any]) -> bool:
        """True, когда событие входит в подписку."""
        if self._allowed_channels is not None and event.type.value not in self._allowed_channels:
            return False
        if self.channels is not None and event.type.value not in self.channels:
            return False
        if self.symbols is None:
            return True
        symbol = getattr(event.payload, "symbol", None)
        if not isinstance(symbol, str):
            return True  # события без символа (system.status и др.) — всем
        return symbol in self.symbols

    def describe(self) -> dict[str, Any]:
        """Состояние фильтра для control-сообщений."""
        return {
            "symbols": sorted(self.symbols) if self.symbols is not None else "all",
            "channels": sorted(self.channels) if self.channels is not None else "all",
        }


def tracked_market_channels() -> list[str]:
    """Каналы потока по умолчанию: рыночные + системные."""
    return [
        EventChannel.MARKET_TICKER.value,
        EventChannel.MARKET_KLINE.value,
        EventChannel.MARKET_ORDERBOOK.value,
        EventChannel.MARKET_TRADE.value,
        EventChannel.SYSTEM_STATUS.value,
    ]
