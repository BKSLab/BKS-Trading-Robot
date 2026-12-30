"""Outbound ports (contracts) of the application layer.

Порты — это контракты, которым следуют инфраструктурные адаптеры (Bybit REST/WS,
paper-симулятор). Application зависит только от этих протоколов; реализации
подставляются через DI. Контракты соответствуют Bybit-спеке §7.
"""

from src.services.ports.bybit import (
    BybitAccountGateway,
    BybitMarketGateway,
    BybitTradingGateway,
    SpotExitManager,
)
from src.services.ports.market_data import CandleRepository, OrderBookMetricsRepository
from src.services.ports.trading import (
    OrderJournal,
    PendingStreamEvent,
    PrivateStreamEventLog,
    TradingJournalRepository,
)

__all__ = [
    "BybitAccountGateway",
    "BybitMarketGateway",
    "BybitTradingGateway",
    "CandleRepository",
    "OrderBookMetricsRepository",
    "OrderJournal",
    "PendingStreamEvent",
    "PrivateStreamEventLog",
    "SpotExitManager",
    "TradingJournalRepository",
]
