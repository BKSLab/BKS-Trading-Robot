"""Типизированный разбор PlatformEvent из JSON bridge (T1.8/T1.9).

`PlatformEvent[Any].model_validate_json` оставляет payload словарём: фильтр
подписок, WS-обработчики и трекер M1-метрик (T1.9) работают с доменными
моделями. Кодек по каналу выбирает payload-модель и валидирует её; канал вне
реестра парсится без модели (совместимость вперёд, envelope живёт сам).
"""

import json
from typing import Any

from pydantic import BaseModel

from src.domain.events import EventChannel, PlatformEvent
from src.domain.market.models import (
    Candle,
    ConnectionStatus,
    OrderBook,
    PublicTrade,
    Ticker,
)

# Реестр payload-типов по каналам мастер-плана §8 (рыночные + system.status).
_PAYLOAD_MODELS: dict[EventChannel, type[BaseModel]] = {
    EventChannel.MARKET_TICKER: Ticker,
    EventChannel.MARKET_KLINE: Candle,
    EventChannel.MARKET_ORDERBOOK: OrderBook,
    EventChannel.MARKET_TRADE: PublicTrade,
    EventChannel.SYSTEM_STATUS: ConnectionStatus,
}


def parse_platform_event(raw: str) -> PlatformEvent[Any]:
    """JSON envelope -> PlatformEvent с типизированным payload.

    Raises ValueError (включая pydantic ValidationError), когда raw не
    envelope или payload канала не проходит валидацию модели.
    """
    data = json.loads(raw)
    if not isinstance(data, dict):
        raise ValueError("envelope must be a JSON object")
    raw_channel = data.get("type")
    if not isinstance(raw_channel, str):
        raise ValueError("envelope has no channel")
    channel = EventChannel(raw_channel)
    model = _PAYLOAD_MODELS.get(channel)
    payload = data.get("payload")
    if model is not None and isinstance(payload, dict):
        data["payload"] = model.model_validate(payload)
    return PlatformEvent[Any].model_validate(data)
