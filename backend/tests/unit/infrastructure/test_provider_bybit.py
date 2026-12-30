"""Bybit announcement envelope, trusted publication fields and deliberate noise filters."""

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
from src.infrastructure.news.providers.bybit import BybitAnnouncementsAdapter

_FIXTURE = Path(__file__).parents[2] / "fixtures/news/providers/bybit.json"
_URL = "https://api.bybit.com/v5/announcements/index?locale=en-US&limit=20"
_NOW = datetime(2026, 10, 15, 18, tzinfo=UTC)


def _payload():
    return json.loads(_FIXTURE.read_bytes())


async def _fetch(payload=None, *, body=None, status=200, limit=20):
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
        name="Bybit",
        kind="json_api",
        url=_URL,
        poll_interval_seconds=600,
        max_items_per_poll=limit,
    )
    batch = await BybitAnnouncementsAdapter(fetcher).fetch(source)
    fetcher.fetch.assert_awaited_once()
    return batch


def _single(**values):
    payload = _payload()
    record = deepcopy(payload["result"]["list"][0])
    record.update(values)
    payload["result"]["list"] = [record]
    return payload


async def test_bybit_short_fields_publication_and_article_identity_are_source_specific():
    batch = await _fetch()
    assert len(batch.items) == 2 and not batch.partial
    operational, editorial = batch.items
    assert operational.external_id == "artabc123"
    assert editorial.external_id == "bltdef456"
    assert operational.description == "[TEST] Ethereum wallet maintenance."
    assert operational.data["publishTime"] == 1792060800000
    assert operational.data["published"] == "2026-10-15T10:40:00+00:00"
    assert operational.data["event_type"] == "exchange_operational"
    assert editorial.data["event_type"] == "market_news"
    assert operational.data["tags"] == ["Spot", "Ethereum"]
    assert operational.data["parser_version"] == "1"
    assert "severity" not in operational.data and "critical" not in str(editorial.data)


@pytest.mark.parametrize("ret_code", [True, "0", 1, None])
async def test_bybit_api_retcode_error_is_not_a_successful_empty_poll(ret_code):
    payload = _payload()
    payload["retCode"] = ret_code
    with pytest.raises(NewsFetchError, match="bybit_api_error"):
        await _fetch(payload)


@pytest.mark.parametrize("result", [None, [], {"list": None}, {"list": {}}])
async def test_bybit_requires_its_documented_result_list(result):
    payload = _payload()
    payload["result"] = result
    with pytest.raises(NewsFetchError, match="invalid_source_payload"):
        await _fetch(payload)


@pytest.mark.parametrize(
    "patch",
    [
        {"title": "<script>only executable noise</script>"},
        {"title": {}},
        {"type": None},
        {"type": {"key": [], "title": "bad"}},
        {"type": {"key": "unknown_future_type", "title": "Unknown"}},
        {"tags": "Spot"},
        {"tags": [{}]},
        {"publishTime": True},
        {"publishTime": 0},
        {"publishTime": "not-an-epoch"},
        {"publishTime": 1999999999999},
        {"url": "https://attacker.example/en-US/article/test-artabc123/"},
        {"url": "https://announcements.bybit.com/en-US/"},
    ],
)
async def test_bybit_malformed_record_is_reported_without_metadata_fallback(patch):
    with pytest.raises(NewsFetchError, match="bybit_items_invalid"):
        await _fetch(_single(**patch))


async def test_bybit_date_timestamp_does_not_replace_missing_publish_time():
    payload = _single()
    del payload["result"]["list"][0]["publishTime"]
    with pytest.raises(NewsFetchError, match="bybit_items_invalid"):
        await _fetch(payload)


@pytest.mark.parametrize(
    "title",
    [
        "[TEST] Scheduled System Maintenance",
        "[TEST] Changes to Spot Trading Rules",
        "[TEST] API Order Service Temporarily Unavailable",
    ],
)
async def test_bybit_real_global_service_changes_are_not_lost_without_asset_names(title):
    batch = await _fetch(_single(title=title))
    assert len(batch.items) == 1 and batch.items[0].data["event_type"] == "exchange_operational"


@pytest.mark.parametrize(
    "title",
    [
        "[TEST] Critical ETH Market Opportunity",
        "[TEST] Ethereum Infrastructure Report",
    ],
)
async def test_bybit_marketing_words_do_not_invent_operational_criticality(title):
    batch = await _fetch(_single(title=title, type={"key": "latest_bybit_news", "title": "News"}))
    assert batch.items[0].data["event_type"] == "market_news"
    assert "severity" not in batch.items[0].data


@pytest.mark.parametrize(
    "title",
    [
        "[TEST] System Maintenance Rewards Campaign",
        "[TEST] BTC Trading Competition",
        "[TEST] ETH Prize Pool",
        "[TEST] BTC Cashback Bonus",
    ],
)
async def test_bybit_explicit_marketing_does_not_become_a_service_event(title):
    assert not (await _fetch(_single(title=title))).items


async def test_bybit_relevant_spot_listing_and_delisting_have_distinct_semantics():
    listing = await _fetch(
        _single(
            title="[TEST] BTC Spot New Listing",
            type={"key": "new_crypto", "title": "Listings"},
        )
    )
    assert listing.items[0].data["event_type"] == "market_news"
    delisting = await _fetch(
        _single(
            title="[TEST] ETH Spot Delisting",
            type={"key": "delistings", "title": "Delistings"},
        )
    )
    assert delisting.items[0].data["event_type"] == "exchange_operational"


async def test_bybit_bad_records_are_partial_and_repeat_urls_are_deduplicated():
    payload = _payload()
    bad = deepcopy(payload["result"]["list"][0])
    bad["publishTime"] = None
    payload["result"]["list"].append(bad)
    duplicate = deepcopy(payload["result"]["list"][0])
    duplicate["url"] += "?utm_source=second"
    payload["result"]["list"].append(duplicate)
    batch = await _fetch(payload)
    assert batch.partial and len(batch.items) == 2
    assert (await _fetch(limit=1)).partial


async def test_bybit_empty_valid_list_and_304_are_supported_without_guessing_rows():
    assert not (await _fetch({"retCode": 0, "result": {"list": []}})).items
    assert (await _fetch(body=b"not parsed", status=304)).not_modified
    with pytest.raises(NewsFetchError, match="invalid_json"):
        await _fetch(body=b"service unavailable")
