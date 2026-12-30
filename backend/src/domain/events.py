"""Platform event envelope and the channel registry (master plan §8).

Политика `schema_version` (закрывает открытый вопрос №3):

- `schema_version` — целое число в виде строки («1», «2», …), единое для
  envelope и payload канала.
- Ломающее изменение — удаление или переименование поля, изменение типа
  или смысла существующего поля, изменение формата значения — инкрементирует
  мажор. Потребители обязаны уметь старый мажор или явно отказаться.
- Добавление нового опционального поля — обратно совместимо, мажор не
  меняется (минорные версии в значении не вводятся на этапе MVP).
- Каждое событие несёт `event_id` (дедупликация) и `sequence` там, где
  порядок имеет значение; UI сверяется через REST после reconnect.
"""

from enum import StrEnum
from typing import Generic, TypeVar

from pydantic import BaseModel, Field

from src.domain.common import TradingEnvironment, UtcDatetime

EVENT_SCHEMA_VERSION = "1"


class EventChannel(StrEnum):
    """Реестр каналов — фиксирован списком из мастер-плана §8."""

    MARKET_TICKER = "market.ticker"
    MARKET_KLINE = "market.kline"
    MARKET_ORDERBOOK = "market.orderbook"
    MARKET_TRADE = "market.trade"
    ACCOUNT_BALANCE = "account.balance"
    ORDER_UPDATED = "order.updated"
    EXECUTION_CREATED = "execution.created"
    RISK_ALERT = "risk.alert"
    NEWS_ITEM = "news.item"
    CONTEXT_UPDATED = "context.updated"
    DECISION_CREATED = "decision.created"
    SYSTEM_STATUS = "system.status"
    CONTEXT_EVENT_ADDED = "context.event_added"
    CONTEXT_EVENT_UPDATED = "context.event_updated"
    CONTEXT_SNAPSHOT_READY = "context.snapshot_ready"
    CONTEXT_SOURCE_UNHEALTHY = "context.source_unhealthy"


# Порядок совпадает с мастер-планом §8; тест на соответствие защищает его.
CHANNELS: tuple[str, ...] = tuple(channel.value for channel in EventChannel)


class EventSource(StrEnum):
    """Who produced the event."""

    BYBIT = "bybit"
    PLATFORM = "platform"
    PAPER = "paper"
    NEWS = "news"
    RISK = "risk"
    SYSTEM = "system"
    PREVIEW_SYNTHETIC = "preview.synthetic"


PayloadT = TypeVar("PayloadT", bound=BaseModel)


class PlatformEvent(BaseModel, Generic[PayloadT]):
    """Типизированный envelope всех событий платформы (REST/WS).

    Для биржевых событий дополнительно заполняется `exchange_timestamp`;
    для бизнес-операций — `correlation_id`/`order_id`/`decision_id`, когда
    применимо (мастер-план §8).
    """

    type: EventChannel = Field(description="Channel from the master plan §8 registry.")
    schema_version: str = Field(
        default=EVENT_SCHEMA_VERSION,
        description="Breaking-change major version of the envelope+payload contract.",
        examples=["1"],
    )
    event_id: str = Field(description="Platform-generated unique id (deduplication).")
    timestamp_utc: UtcDatetime = Field(description="Event time on the platform (UTC).")
    source: EventSource
    environment: TradingEnvironment | None = Field(default=None, description="Trading environment.")
    payload: PayloadT
    sequence: int | None = Field(
        default=None, description="Monotonic per-stream sequence when order matters."
    )
    correlation_id: str | None = Field(default=None, description="Trace id of the operation.")
    order_id: str | None = Field(default=None, description="Related exchange order id.")
    decision_id: str | None = Field(default=None, description="Related algorithm decision id.")
    exchange_timestamp: UtcDatetime | None = Field(
        default=None, description="Exchange-side event time when known (UTC)."
    )
