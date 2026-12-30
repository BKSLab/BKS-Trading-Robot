"""GDELT article identities and first-seen semantics without invented publication dates."""

import json
from copy import deepcopy
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from src.domain.context import ContextSource
from src.domain.context.fetch import FetchedDocument
from src.infrastructure.news.client import NewsFetcher
from src.infrastructure.news.errors import NewsFetchError
from src.infrastructure.news.providers.gdelt import GDELTDocAdapter

_FIXTURE = Path(__file__).parents[2] / "fixtures/news/providers/gdelt.json"
_URL = "https://api.gdeltproject.org/api/v2/doc/doc?query=bitcoin&mode=artlist&format=json"
_NOW = datetime(2026, 10, 15, 18, tzinfo=UTC)


def _payload():
    return json.loads(_FIXTURE.read_bytes())


async def _fetch(payload=None, *, body=None, status=200, limit=25):
    fetcher = AsyncMock(spec=NewsFetcher)
    fetcher.fetch.return_value = FetchedDocument(
        _URL,
        body
        if body is not None
        else json.dumps(_payload() if payload is None else payload).encode(),
        status,
        _NOW,
    )
    source = ContextSource(
        name="GDELT",
        kind="json_api",
        url=_URL,
        poll_interval_seconds=1800,
        max_items_per_poll=limit,
    )
    batch = await GDELTDocAdapter(fetcher).fetch(source)
    fetcher.fetch.assert_awaited_once()
    return batch


def _single(**values):
    record = deepcopy(_payload()["articles"][0])
    record.update(values)
    return {"articles": [record]}


async def test_gdelt_keeps_only_identity_title_and_first_seen_provider_metadata():
    batch = await _fetch()
    assert not batch.partial and len(batch.items) == 2
    item = batch.items[0]
    assert item.source_url == "https://www.example.com/news/test-bitcoin-report"
    assert item.external_id == item.source_url
    assert item.title == "[TEST] Bitcoin & Ethereum market report"
    assert item.description is None
    assert item.data == {
        "provider": "gdelt_doc",
        "parser_version": "1",
        "domain": "example.com",
        "seendate": "20261015T160000Z",
        "source_seen_at": "2026-10-15T16:00:00+00:00",
        "event_type": "general_news",
        "language": "English",
        "sourcecountry": "United States",
    }
    assert "published" not in item.data and "published_at" not in item.data
    assert "socialimage" not in item.data and "url_mobile" not in item.data
    assert batch.items[1].source_url.startswith("http://news.example.org/")


@pytest.mark.parametrize(
    "payload", [[], {"articles": None}, {"articles": {}}, {"error": "bad query"}]
)
async def test_gdelt_requires_an_actual_article_array(payload):
    with pytest.raises(NewsFetchError, match="invalid_source_payload"):
        await _fetch(payload)


async def test_gdelt_error_envelope_cannot_hide_behind_an_empty_article_array():
    with pytest.raises(NewsFetchError, match="gdelt_api_error"):
        await _fetch({"articles": [], "error": "rate limit"})


@pytest.mark.parametrize(
    "patch",
    [
        {"url": "http://127.0.0.1/private"},
        {"url": "http://localhost/private"},
        {"url": "https://user:password@example.com/story"},
        {"url": "file:///etc/passwd"},
        {"url": "https://example.com.attacker.com/story"},
        {"domain": "attacker.com"},
        {"domain": "https://example.com"},
        {"domain": "example.com@attacker.com"},
        {"seendate": "20261015T160000"},
        {"seendate": "20261315T160000Z"},
        {"seendate": "20270101T000000Z"},
        {"seendate": None},
        {"title": "<script>only hidden text</script>"},
        {"title": []},
        {"language": []},
        {"sourcecountry": {}},
    ],
)
async def test_gdelt_invalid_identity_domain_time_or_title_is_not_silently_accepted(patch):
    with pytest.raises(NewsFetchError, match="gdelt_items_invalid"):
        await _fetch(_single(**patch))


async def test_gdelt_missing_seen_date_cannot_fall_back_to_fetch_or_fake_publication():
    payload = _single(published="2026-10-15T12:00:00Z", content="An unrequested full article")
    del payload["articles"][0]["seendate"]
    with pytest.raises(NewsFetchError, match="gdelt_items_invalid"):
        await _fetch(payload)
    valid = await _fetch(_single(published="2026-10-15T12:00:00Z", content="Full article"))
    assert "published" not in valid.items[0].data and "content" not in valid.items[0].data


async def test_gdelt_partial_results_preserve_good_items_and_repeat_identity():
    payload = _payload()
    payload["articles"].append({"url": "https://example.org/malformed"})
    batch = await _fetch(payload)
    assert batch.partial and len(batch.items) == 2
    replay = await _fetch(payload)
    assert replay.items == batch.items
    assert (await _fetch(limit=1)).partial


async def test_gdelt_empty_array_and_304_do_not_invent_news_and_nonjson_is_an_error():
    assert not (await _fetch({"articles": []})).items
    assert (await _fetch(body=b"not JSON", status=304)).not_modified
    with pytest.raises(NewsFetchError, match="invalid_json"):
        await _fetch(body=b"query rejected")
