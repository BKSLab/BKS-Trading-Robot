"""Pure normalization of untrusted HTML, identity URLs and explicit UTC times."""

from datetime import UTC, datetime
from decimal import Decimal

import pytest
from src.domain.context import ContextRawItem, ContextSource
from src.domain.context.normalization import (
    NormalizationError,
    canonical_url,
    clean_text,
    normalize_item,
    parse_timestamp,
)


def test_clean_markup_and_tracking_identity():
    assert clean_text("<script>steal()</script><b>Bitcoin</b>\x00 &amp; ETH Zurich") == (
        "Bitcoin & ETH Zurich"
    )
    assert canonical_url("HTTPS://EXAMPLE.COM:443/story?utm_source=a&b=2&a=1#x") == (
        "https://example.com/story?a=1&b=2"
    )
    with pytest.raises(NormalizationError):
        canonical_url("javascript:alert(1)")


def test_ambiguous_eth_is_not_a_ticker_and_floating_time_is_not_guessed():
    source = ContextSource(
        id=1, name="fixture", kind="rss", url="https://example.com/feed", poll_interval_seconds=60
    )
    item = normalize_item(
        ContextRawItem(
            id=1,
            source_id=1,
            source_url="https://example.com/story",
            fetched_at=datetime(2030, 1, 1, tzinfo=UTC),
            title="ETH Zurich publishes new research",
            description="Bitcoin and Ethereum network update",
        ),
        source,
    )
    assert item.event.symbols == ["BTCUSDT", "ETHUSDT"]
    item = normalize_item(
        ContextRawItem(
            id=2,
            source_id=1,
            source_url="https://example.com/story",
            fetched_at=datetime(2030, 1, 1, tzinfo=UTC),
            title="ETH Zurich publishes new research",
        ),
        source,
    )
    assert item.event.symbols == []
    with pytest.raises(NormalizationError):
        parse_timestamp("2030-01-01T12:00:00")


def _provider_item(selector, *, payload, title="Bitcoin network update", kind="json_api"):
    source = ContextSource(
        id=1,
        name=selector,
        kind=kind,
        url="https://example.com/feed",
        parser_config={"adapter": selector},
        poll_interval_seconds=60,
    )
    return normalize_item(
        ContextRawItem(
            id=1,
            source_id=1,
            source_url="https://example.com/story",
            fetched_at=datetime(2030, 1, 2, tzinfo=UTC),
            title=title,
            parser_payload=payload,
        ),
        source,
    )


def test_gdelt_seen_time_is_not_a_publication_time():
    item = _provider_item(
        "gdelt_doc",
        payload={
            "seendate": "20300101T120000Z",
            "source_seen_at": "2030-01-01T12:00:00+00:00",
        },
    )
    assert item.event.published_at is None
    assert item.evidence.published_at is None
    assert item.event.observed_at == datetime(2030, 1, 2, tzinfo=UTC)


@pytest.mark.parametrize("event_type", ["market_news", "exchange_operational"])
def test_bybit_parser_classification_survives_normalization(event_type):
    item = _provider_item("bybit_announcements", payload={"event_type": event_type})
    assert item.event.event_type == event_type


def test_fred_period_is_preserved_without_manufacturing_publication():
    item = _provider_item(
        "fred_observations",
        title=None,
        payload={
            "metric_name": "fed_funds_rate",
            "value": "4.3300000000000000001",
            "unit": "percent",
            "period": "2029-12-01",
        },
    )
    assert item.event is None
    assert item.metrics[0].period == "2029-12-01"
    assert item.metrics[0].value == Decimal("4.3300000000000000001")
    assert item.metrics[0].published_at is None


@pytest.mark.parametrize("selector", ["alternative_fng", "bybit_announcements"])
def test_validated_provider_date_handles_fractional_epochs(selector):
    item = _provider_item(
        selector,
        payload={
            "provider": selector,
            ("timestamp" if selector == "alternative_fng" else "publishTime"): "1792065600.5",
            "published": "2026-10-15T12:00:00.500000+00:00",
            "value": "40",
        },
    )
    publication = datetime(2026, 10, 15, 12, 0, 0, 500000, tzinfo=UTC)
    if selector == "alternative_fng":
        assert item.metrics[0].published_at == publication
    else:
        assert item.event.published_at == publication


@pytest.mark.parametrize(
    "start", ["DTSTART;tzid=US-Eastern", "DTSTART;VALUE=DATE-TIME;TZID=US-Eastern"]
)
def test_ical_parameter_names_and_explicit_datetime_type_are_preserved(start):
    item = _provider_item(
        "bls_ics",
        kind="ics",
        title="Consumer Price Index",
        payload={"ical": f"BEGIN:VEVENT\n{start}:20261110T083000\nEND:VEVENT"},
    )
    assert item.event.event_time == datetime(2026, 11, 10, 13, 30, tzinfo=UTC)
