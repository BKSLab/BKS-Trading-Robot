"""Trading-side enumerations shared by domain models and gateways.

Values for `OrderSide`/`OrderType`/`TimeInForce` match the Bybit V5 wire
format (verified in ADR-0002); internal order statuses are platform-owned.
"""

from enum import StrEnum


class OrderSide(StrEnum):
    """Order side (Bybit wire values)."""

    BUY = "Buy"
    SELL = "Sell"


class OrderType(StrEnum):
    """Spot order type (Bybit wire values)."""

    LIMIT = "Limit"
    MARKET = "Market"


class TimeInForce(StrEnum):
    """Time in force (Bybit wire values)."""

    GTC = "GTC"
    IOC = "IOC"
    FOK = "FOK"


class OrderFilter(StrEnum):
    """Spot `orderFilter` values (ADR-0002).

    ORDER — обычный ордер; TP_SL — резервирует актив до срабатывания защиты;
    STOP_ORDER — резерв после триггера.
    """

    ORDER = "Order"
    TP_SL = "tpslOrder"
    STOP_ORDER = "StopOrder"


class TpSlOrderType(StrEnum):
    """Тип защитного ордера: Market или Limit (для Limit нужны limit-цены)."""

    MARKET = "Market"
    LIMIT = "Limit"


class InternalOrderStatus(StrEnum):
    """Platform-internal order lifecycle status (unified for UI).

    Bybit status mapping is fixed separately (T2.4); `FILLED` is only
    reachable on a confirmed fill — never optimistic.
    """

    PENDING_SUBMISSION = "PENDING_SUBMISSION"
    ACKNOWLEDGED = "ACKNOWLEDGED"
    PARTIALLY_FILLED = "PARTIALLY_FILLED"
    FILLED = "FILLED"
    CANCELED = "CANCELED"
    REJECTED = "REJECTED"
    # Ответ биржи на отправку утерян (таймаут): состояние проверяется по
    # orderLinkId/истории до любого повтора; новые входы блокируются.
    UNKNOWN_SUBMISSION = "UNKNOWN_SUBMISSION"
    # Позиция/вход без подтверждённой защиты: новые входы блокируются.
    UNPROTECTED = "UNPROTECTED"


class TradeCycleStatus(StrEnum):
    """Lifecycle of a logical trade cycle (entry, exits, costs)."""

    OPEN = "OPEN"
    CLOSED = "CLOSED"


class ProtectionState(StrEnum):
    """State of protective orders attached to an entry."""

    UNPROTECTED = "UNPROTECTED"
    PENDING_CONFIRMATION = "PENDING_CONFIRMATION"
    PROTECTED = "PROTECTED"
