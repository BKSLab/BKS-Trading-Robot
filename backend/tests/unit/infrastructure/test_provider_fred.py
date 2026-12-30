"""FRED observations retain date precision and explicit missing data."""

import json
from datetime import UTC, datetime
from unittest.mock import AsyncMock

import pytest
from src.domain.context import ContextRawItem
from src.domain.context.fetch import FetchedDocument
from src.domain.context.normalization import normalize_item
from src.infrastructure.news.client import NewsFetcher
from src.infrastructure.news.errors import NewsFetchError
from src.infrastructure.news.providers.fred import FREDObservationsAdapter
from src.infrastructure.news.sources import source_catalog

NOW = datetime(2026, 10, 15, tzinfo=UTC)


def source():
    return next(
        row
        for row in source_catalog(include_optional=True)
        if row.parser_config["adapter"] == "fred_observations"
    )


def record(value="4.25"):
    return {
        "date": "2026-09-01",
        "value": value,
        "realtime_start": "2026-10-01",
        "realtime_end": "2026-10-15",
    }


def parse(payload):
    selected = source()
    document = FetchedDocument(selected.url, json.dumps(payload).encode(), 200, NOW)
    return FREDObservationsAdapter(AsyncMock(spec=NewsFetcher))._parse(document, selected)


def test_fred_period_is_not_invented_publication_time_and_value_is_exact():
    batch = parse({"units": "lin", "observations": [record("4.250000000001")]})
    item = batch.items[0]
    assert item.data["value"] == "4.250000000001"
    assert item.data["period"] == "2026-09-01"
    assert "published_at" not in item.data and not batch.partial
    normalized = normalize_item(
        ContextRawItem(
            id=1,
            source_id=1,
            source_url=item.source_url,
            fetched_at=NOW,
            external_id=item.external_id,
            parser_payload=item.data,
        ),
        source().model_copy(update={"id": 1}),
    )
    assert normalized.event is None
    assert normalized.metrics[0].period == "2026-09-01"
    assert normalized.metrics[0].published_at is None
    assert str(normalized.metrics[0].value) == "4.250000000001"


@pytest.mark.parametrize("value", [".", "NaN", "Infinity", "", None, True])
def test_missing_or_non_finite_fred_value_never_becomes_zero(value):
    with pytest.raises(NewsFetchError) as error:
        parse({"units": "lin", "observations": [record(value)]})
    assert error.value.code == "fred_observations_unavailable"


def test_fred_partial_and_duplicate_records_preserve_usable_observation():
    batch = parse({"units": "lin", "observations": [record(), record(), record(".")]})
    assert len(batch.items) == 1 and batch.partial
    assert batch.items == parse({"units": "lin", "observations": [record()]}).items


@pytest.mark.parametrize(
    "payload", [{"error_code": 400}, {"observations": []}, {"units": "chg", "observations": []}]
)
def test_fred_error_envelopes_and_unknown_units_fail(payload):
    with pytest.raises(NewsFetchError):
        parse(payload)


async def test_fred_missing_transport_prerequisite_never_fetches_or_resolves_keys():
    fetcher = AsyncMock(spec=NewsFetcher)
    with pytest.raises(NewsFetchError) as error:
        await FREDObservationsAdapter(fetcher).fetch(source())
    assert error.value.code == "fred_requires_query_credential_unsupported"
    fetcher.fetch.assert_not_called()
