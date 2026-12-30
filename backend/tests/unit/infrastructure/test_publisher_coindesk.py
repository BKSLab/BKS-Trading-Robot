"""Synthetic CoinDesk contracts matching the verified official Arc RSS structure."""

from copy import deepcopy
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import AsyncMock
from xml.etree import ElementTree

import pytest
from src.domain.context import ContextSource
from src.domain.context.fetch import FetchedDocument
from src.infrastructure.news.client import NewsFetcher
from src.infrastructure.news.errors import NewsFetchError
from src.infrastructure.news.publishers.coindesk import CoinDeskRSSAdapter

_FIXTURE = Path(__file__).parents[2] / "fixtures/news/publishers/coindesk.xml"
_FEED = "https://www.coindesk.com/arc/outboundfeeds/rss/?outputType=xml"
_NOW = datetime(2026, 10, 15, 16, 30, tzinfo=UTC)


async def _fetch(body=None, *, status=200, limit=20):
    fetcher = AsyncMock(spec=NewsFetcher)
    fetcher.fetch.return_value = FetchedDocument(
        _FEED, _FIXTURE.read_bytes() if body is None else body, status, _NOW
    )
    source = ContextSource(
        name="CoinDesk",
        kind="rss",
        url=_FEED,
        poll_interval_seconds=1800,
        max_items_per_poll=limit,
    )
    return await CoinDeskRSSAdapter(fetcher).fetch(source)


def _one(*, key=None, value=None):
    root = ElementTree.fromstring(_FIXTURE.read_bytes())
    channel = root.find("channel")
    items = channel.findall("item")
    for node in items[1:]:
        channel.remove(node)
    if key is not None:
        node = items[0].find(key)
        if value is None:
            items[0].remove(node)
        else:
            node.text = value
    return root, channel, items[0]


async def test_coindesk_arc_fields_are_canonical_and_only_short_description_is_retained():
    batch = await _fetch()
    assert not batch.partial and len(batch.items) == 1
    item = batch.items[0]
    assert item.source_url == "https://www.coindesk.com/markets/2026/10/15/test-market-briefing"
    assert item.external_id == "synthetic-arc-story-one"
    assert item.title == "[TEST] Bitcoin & Ethereum market briefing"
    assert item.description == "[TEST] Short market summary."
    assert item.data == {
        "publisher": "coindesk_rss",
        "parser_version": "1",
        "published": "2026-10-15T16:00:00+00:00",
        "categories": ["Markets", "Bitcoin"],
        "section": "markets",
        "author": "Test Reporter",
    }
    assert "Full syndicated" not in str(item)


@pytest.mark.parametrize("date", [None, "not a date", "2026-10-15T12:00:00"])
async def test_coindesk_missing_invalid_or_naive_publication_never_uses_fetch_time(date):
    root, _, _ = _one(key="pubDate", value=date)
    with pytest.raises(NewsFetchError, match="publisher_items_invalid"):
        await _fetch(ElementTree.tostring(root))


@pytest.mark.parametrize(
    "link",
    [
        "https://attacker.invalid/markets/2026/10/15/story",
        "http://www.coindesk.com/markets/2026/10/15/story",
        "https://www.coindesk.com.attacker.invalid/markets/2026/10/15/story",
        "https://user:password@www.coindesk.com/markets/2026/10/15/story",
    ],
)
async def test_coindesk_foreign_or_credential_urls_are_not_accepted(link):
    root, _, _ = _one(key="link", value=link)
    with pytest.raises(NewsFetchError, match="publisher_items_invalid"):
        await _fetch(ElementTree.tostring(root))


@pytest.mark.parametrize(
    "link",
    [
        "https://www.coindesk.com/learn/2026/10/15/tutorial",
        "https://www.coindesk.com/price/bitcoin",
        "https://www.coindesk.com/sponsored/2026/10/15/paid",
        "https://www.coindesk.com/markets",
        "https://www.coindesk.com/coindesk-indices/2026/10/15/test-index-roundup",
        "https://www.coindesk.com/daybook-us/2026/10/15/test-daily-roundup",
        "https://www.coindesk.com/opinion/2026/10/15/test-opinion",
    ],
)
async def test_coindesk_navigation_education_and_paid_routes_are_deliberate_filters(link):
    root, _, _ = _one(key="link", value=link)
    batch = await _fetch(ElementTree.tostring(root))
    assert not batch.items and not batch.partial


@pytest.mark.parametrize(
    "title", ["Sponsored: [TEST] Paid placement", "[AD] [TEST] Partner content"]
)
async def test_coindesk_explicit_promo_labels_are_filtered(title):
    root, _, _ = _one(key="title", value=title)
    assert not (await _fetch(ElementTree.tostring(root))).items


async def test_verified_channel_opaque_guid_and_missing_excerpt_keep_repeat_identity():
    root, channel, item = _one(key="description")
    assert channel.find("title").text == ("CoinDesk: Bitcoin, Ethereum, Crypto News and Price Data")
    first = await _fetch(ElementTree.tostring(root))
    second = await _fetch(ElementTree.tostring(root))
    assert first.items == second.items and not first.partial
    assert first.items[0].external_id == item.find("guid").text
    assert first.items[0].description == ""
    assert "Full syndicated" not in repr(first.items)


async def test_coindesk_malformed_item_is_partial_and_duplicates_ignore_tracking():
    root, channel, item = _one()
    invalid = deepcopy(item)
    invalid.find("pubDate").text = "2026-10-15T12:00:00"
    channel.append(invalid)
    duplicate = deepcopy(item)
    duplicate.find("link").text = item.find("link").text + "&utm_medium=second"
    channel.append(duplicate)
    batch = await _fetch(ElementTree.tostring(root))
    assert len(batch.items) == 1 and batch.partial


async def test_coindesk_publisher_identity_and_xml_entities_are_fail_closed():
    root, channel, _ = _one()
    channel.find("title").text = "Another publisher"
    with pytest.raises(NewsFetchError, match="publisher_identity_mismatch"):
        await _fetch(ElementTree.tostring(root))
    with pytest.raises(NewsFetchError, match="invalid_xml"):
        await _fetch(b'<!DOCTYPE rss [<!ENTITY x SYSTEM "file:///private">]><rss>&x;</rss>')


async def test_coindesk_304_has_no_items_and_does_not_parse_a_body():
    batch = await _fetch(b"unparsed body", status=304)
    assert batch.not_modified and not batch.items
