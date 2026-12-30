"""Alternative.me contract: strict index facts, publication time and partial batches."""

import json
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from src.domain.context import ContextRawItem, ContextSource
from src.domain.context.fetch import FetchedDocument
from src.domain.context.normalization import normalize_item
from src.infrastructure.news.client import NewsFetcher
from src.infrastructure.news.errors import NewsFetchError
from src.infrastructure.news.providers.alternative import AlternativeFearGreedAdapter

_FIXTURE = Path(__file__).parents[2] / "fixtures/news/providers/alternative.json"
_NOW = datetime(2026, 10, 15, 16, tzinfo=UTC)
_URL = "https://api.alternative.me/fng/?limit=2"


def _source(**kwargs) -> ContextSource:
    return ContextSource(
        name="Alternative.me Fear & Greed",
        kind="json_api",
        url=_URL,
        poll_interval_seconds=86400,
        parser_config={"adapter": "alternative_fng"},
        **kwargs,
    )


def _fetcher(body: bytes | None = None, *, status=200, url=_URL) -> AsyncMock:
    fetcher = AsyncMock(spec=NewsFetcher)
    fetcher.fetch.return_value = FetchedDocument(
        url, _FIXTURE.read_bytes() if body is None else body, status, _NOW
    )
    return fetcher


async def test_official_shape_keeps_exact_facts_and_repeat_identity_for_normalizer() -> None:
    fetcher = _fetcher()
    adapter = AlternativeFearGreedAdapter(fetcher)
    first = await adapter.fetch(_source())
    assert first == await adapter.fetch(_source())
    assert not first.partial and len(first.items) == 2
    item = first.items[0]
    assert item.title == "Fear and Greed Index: Fear (40)"
    assert item.source_url == "https://alternative.me/crypto/fear-and-greed-index/"
    assert item.external_id == "2026-10-15T12:00:00+00:00"
    assert item.data == {
        "provider": "alternative_fng",
        "parser_version": "1",
        "name": "Fear and Greed Index",
        "value": "40",
        "value_classification": "Fear",
        "timestamp": "1792065600",
        "published": "2026-10-15T12:00:00+00:00",
        "time_until_update": "600",
    }
    normalized = normalize_item(
        ContextRawItem(
            id=1,
            source_id=1,
            source_url=item.source_url,
            external_id=item.external_id,
            title=item.title,
            fetched_at=_NOW,
            parser_payload=item.data,
        ),
        _source(id=1),
    )
    assert [(metric.metric_name, metric.value) for metric in normalized.metrics] == [
        ("fear_greed_index", Decimal("40"))
    ]
    assert normalized.metrics[0].published_at == datetime(2026, 10, 15, 12, tzinfo=UTC)
    fetcher.fetch.assert_awaited_with(
        _source(),
        accept=adapter.accept,
        allowed_hosts=frozenset({"api.alternative.me"}),
        credential=None,
    )


@pytest.mark.parametrize("value", [0, "0", 100, "100"])
async def test_index_boundaries_are_facts_not_default_values(value) -> None:
    payload = json.loads(_FIXTURE.read_bytes())
    payload["data"] = [{**payload["data"][0], "value": value}]
    batch = await AlternativeFearGreedAdapter(_fetcher(json.dumps(payload).encode())).fetch(
        _source()
    )
    assert batch.items[0].data["value"] == str(value) and not batch.partial


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("value", None),
        ("value", True),
        ("value", -1),
        ("value", 101),
        ("value", "NaN"),
        ("value", "Infinity"),
        ("value", "50.5"),
        ("value", "missing"),
        ("timestamp", None),
        ("timestamp", True),
        ("timestamp", "-1"),
        ("timestamp", "NaN"),
        ("timestamp", "15/10/2026"),
        ("value_classification", "Buy now"),
        ("value_classification", None),
        ("time_until_update", True),
        ("time_until_update", -1),
    ],
)
async def test_invalid_record_never_becomes_zero_or_fetch_time(key, value) -> None:
    payload = json.loads(_FIXTURE.read_bytes())
    payload["data"] = [{**payload["data"][0], key: value}]
    with pytest.raises(NewsFetchError) as error:
        await AlternativeFearGreedAdapter(_fetcher(json.dumps(payload).encode())).fetch(_source())
    assert error.value.code == "invalid_source_payload"


@pytest.mark.parametrize("key", ["value", "timestamp", "value_classification"])
async def test_required_record_fields_cannot_disappear(key) -> None:
    payload = json.loads(_FIXTURE.read_bytes())
    payload["data"] = [payload["data"][0]]
    del payload["data"][0][key]
    with pytest.raises(NewsFetchError):
        await AlternativeFearGreedAdapter(_fetcher(json.dumps(payload).encode())).fetch(_source())


@pytest.mark.parametrize(
    "metadata", [None, {}, {"error": "upstream unavailable"}, {"error": False}, {"error": 0}]
)
async def test_metadata_requires_explicit_null_error(metadata) -> None:
    payload = json.loads(_FIXTURE.read_bytes())
    payload["metadata"] = metadata
    with pytest.raises(NewsFetchError) as error:
        await AlternativeFearGreedAdapter(_fetcher(json.dumps(payload).encode())).fetch(_source())
    assert error.value.code == "alternative_api_error"


async def test_invalid_item_is_partial_without_discarding_good_history() -> None:
    payload = json.loads(_FIXTURE.read_bytes())
    payload["data"][0]["value"] = None
    batch = await AlternativeFearGreedAdapter(_fetcher(json.dumps(payload).encode())).fetch(
        _source()
    )
    assert batch.partial and len(batch.items) == 1
    assert batch.items[0].data["value"] == "47"


async def test_exact_repeats_and_untrusted_fields_do_not_create_new_observations() -> None:
    payload = json.loads(_FIXTURE.read_bytes())
    payload["name"] = "<b>Fear and Greed Index</b><script>hidden()</script>"
    payload["data"][0]["value_classification"] = "<b>Fear</b><script>hidden()</script>"
    payload["data"][0]["untrusted_link"] = "https://attacker.example/?token=discarded"
    payload["data"].append(payload["data"][0].copy())
    batch = await AlternativeFearGreedAdapter(_fetcher(json.dumps(payload).encode())).fetch(
        _source()
    )
    assert len(batch.items) == 2 and not batch.partial
    assert "hidden" not in repr(batch.items) and "attacker.example" not in repr(batch.items)


@pytest.mark.parametrize("body", [b'{"data":[NaN]}', b'{"data":[Infinity]}', b"not JSON"])
async def test_nonfinite_json_and_decode_failures_are_typed(body) -> None:
    with pytest.raises(NewsFetchError) as error:
        await AlternativeFearGreedAdapter(_fetcher(body)).fetch(_source())
    assert error.value.code == "invalid_json"


@pytest.mark.parametrize("status", [204, 304])
async def test_no_content_does_not_decode(status) -> None:
    batch = await AlternativeFearGreedAdapter(_fetcher(b"not JSON", status=status)).fetch(_source())
    assert batch.items == () and not batch.partial


async def test_credentials_and_changed_response_origin_fail_closed() -> None:
    fetcher = _fetcher()
    with pytest.raises(NewsFetchError) as error:
        await AlternativeFearGreedAdapter(fetcher).fetch(_source(credential_ref="unexpected"))
    assert error.value.code == "credential_transport_not_approved"
    fetcher.fetch.assert_not_called()
    with pytest.raises(NewsFetchError) as error:
        await AlternativeFearGreedAdapter(
            _fetcher(b"", status=304, url="https://attacker.example/fng/")
        ).fetch(_source())
    assert error.value.code == "invalid_publisher_url"
