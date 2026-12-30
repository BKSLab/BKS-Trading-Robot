"""Unit tests for the typed envelope codec (T1.9).

Regression: PlatformEvent[Any] оставлял payload словарём, и ретрансляция
теряла типы (фильтр символов, метрики). Кодек восстанавливает модели.
"""

import pytest
from src.domain.events import EventChannel
from src.domain.market.models import ConnectionState, OrderBook, Ticker
from src.infrastructure.streaming.envelope_codec import parse_platform_event

_TICKER_ENVELOPE = """
{
  "type": "market.ticker",
  "schema_version": "1",
  "event_id": "evt-1",
  "timestamp_utc": "2026-11-06T12:00:00+00:00",
  "source": "bybit",
  "payload": {
    "symbol": "BTCUSDT",
    "last_price": "65000.10",
    "bid1_price": "65000.00",
    "ask1_price": "65000.20",
    "high_price_24h": "66000",
    "low_price_24h": "64000",
    "volume_24h": "100",
    "turnover_24h": "6500000",
    "price_change_24h": "0.01",
    "observed_at": "2026-11-06T12:00:00+00:00"
  }
}
"""

_BOOK_ENVELOPE = """
{
  "type": "market.orderbook",
  "schema_version": "1",
  "event_id": "evt-2",
  "timestamp_utc": "2026-11-06T12:00:00+00:00",
  "source": "bybit",
  "payload": {
    "symbol": "BTCUSDT",
    "bids": [{"price": "100.0", "qty": "1.0"}, {"price": "99.0", "qty": "2.0"}],
    "asks": [{"price": "101.0", "qty": "1.5"}],
    "update_id": 7,
    "sequence": null,
    "exchange_time": null,
    "received_at": "2026-11-06T12:00:00+00:00"
  }
}
"""

_STATUS_ENVELOPE = """
{
  "type": "system.status",
  "schema_version": "1",
  "event_id": "evt-3",
  "timestamp_utc": "2026-11-06T12:00:00+00:00",
  "source": "system",
  "payload": {"component": "bybit.ws.public", "state": "CONNECTED"}
}
"""


def test_parse_restores_typed_payloads() -> None:
    ticker = parse_platform_event(_TICKER_ENVELOPE)
    assert isinstance(ticker.payload, Ticker)
    assert ticker.payload.symbol == "BTCUSDT"

    book = parse_platform_event(_BOOK_ENVELOPE)
    assert isinstance(book.payload, OrderBook)
    assert book.payload.update_id == 7

    status = parse_platform_event(_STATUS_ENVELOPE)
    assert status.payload.state == ConnectionState.CONNECTED


def test_parse_rejects_invalid_payload_for_channel() -> None:
    broken = _BOOK_ENVELOPE.replace(
        '"bids": [{"price": "100.0", "qty": "1.0"}, {"price": "99.0", "qty": "2.0"}]',
        '"bids": "not-levels"',
    )

    with pytest.raises(ValueError):
        parse_platform_event(broken)


def test_parse_rejects_non_envelope_json() -> None:
    with pytest.raises(ValueError):
        parse_platform_event("not json")
    with pytest.raises(ValueError):
        parse_platform_event('["not", "an", "object"]')
    with pytest.raises(ValueError):
        parse_platform_event('{"type": "no.such.channel", "payload": {}}')


def test_unknown_channel_keeps_payload_untyped() -> None:
    """Канал вне реестра парсится без модели — envelope живёт сам."""
    raw = """
    {
      "type": "news.item",
      "schema_version": "1",
      "event_id": "evt-4",
      "timestamp_utc": "2026-11-06T12:00:00+00:00",
      "source": "news",
      "payload": {"headline": "anything"}
    }
    """

    event = parse_platform_event(raw)

    assert event.type == EventChannel.NEWS_ITEM
    assert event.payload == {"headline": "anything"}
