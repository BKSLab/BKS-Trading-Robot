"""Envelope and channel registry tests (master plan §8, Frontend spec §6.1)."""

import json
from datetime import UTC, datetime

import pytest
from pydantic import ValidationError
from src.domain.events import (
    CHANNELS,
    EVENT_SCHEMA_VERSION,
    EventChannel,
    EventSource,
    PlatformEvent,
)
from src.domain.market.models import Ticker

NOW = datetime(2026, 10, 12, 12, 0, 0, 123000, tzinfo=UTC)

# Список каналов зафиксирован мастер-планом §8 — единый источник для теста.
MASTER_PLAN_SECTION_8_CHANNELS = [
    "market.ticker",
    "market.kline",
    "market.orderbook",
    "market.trade",
    "account.balance",
    "order.updated",
    "execution.created",
    "risk.alert",
    "news.item",
    "context.updated",
    "decision.created",
    "system.status",
]


def _ticker() -> Ticker:
    return Ticker(
        symbol="BTCUSDT",
        last_price="65000.12",
        high_price_24h="66000",
        low_price_24h="64000",
        volume_24h="1200.5",
        turnover_24h="78000000",
        price_change_24h="-0.0156",
        observed_at=NOW,
    )


def _event() -> PlatformEvent[Ticker]:
    return PlatformEvent[Ticker](
        type=EventChannel.MARKET_TICKER,
        event_id="evt_01ABC",
        timestamp_utc=NOW,
        source=EventSource.BYBIT,
        payload=_ticker(),
        sequence=10542,
        exchange_timestamp=NOW,
    )


def test_channel_registry_matches_master_plan_section_8() -> None:
    assert list(CHANNELS) == [
        *MASTER_PLAN_SECTION_8_CHANNELS,
        "context.event_added",
        "context.event_updated",
        "context.snapshot_ready",
        "context.source_unhealthy",
    ]
    assert len(set(CHANNELS)) == len(CHANNELS)


def test_envelope_carries_required_fields_and_defaults() -> None:
    event = _event()
    payload = event.model_dump()

    assert payload["schema_version"] == EVENT_SCHEMA_VERSION == "1"
    assert payload["type"] == "market.ticker"
    assert payload["event_id"] == "evt_01ABC"
    assert payload["sequence"] == 10542
    assert payload["exchange_timestamp"] == NOW
    # Опциональные бизнес-поля по умолчанию пусты.
    assert payload["correlation_id"] is None
    assert payload["order_id"] is None
    assert payload["decision_id"] is None


def test_envelope_missing_required_field_fails() -> None:
    with pytest.raises(ValidationError):
        PlatformEvent[Ticker](
            type=EventChannel.MARKET_TICKER,
            # event_id intentionally omitted
            timestamp_utc=NOW,
            source=EventSource.BYBIT,
            payload=_ticker(),
        )


def test_envelope_payload_serializes_decimal_as_string() -> None:
    event = _event()

    payload = json.loads(event.model_dump_json())

    assert payload["payload"]["last_price"] == "65000.12"
    assert payload["payload"]["observed_at"].startswith("2026-10-12T12:00:00.123")


def test_envelope_business_trace_fields_roundtrip() -> None:
    event = PlatformEvent[Ticker](
        type=EventChannel.ORDER_UPDATED,
        event_id="evt_02",
        timestamp_utc=NOW,
        source=EventSource.PLATFORM,
        payload=_ticker(),
        correlation_id="corr-1",
        order_id="order-9",
        decision_id="decision-3",
    )

    payload = json.loads(event.model_dump_json())

    assert payload["correlation_id"] == "corr-1"
    assert payload["order_id"] == "order-9"
    assert payload["decision_id"] == "decision-3"
