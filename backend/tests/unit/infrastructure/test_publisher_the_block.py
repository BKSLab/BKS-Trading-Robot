"""The Block RSS parsing against minimal synthetic publisher-specific layouts."""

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
from src.infrastructure.news.publishers.the_block import TheBlockRSSAdapter

_FIXTURE = Path(__file__).parents[2] / "fixtures/news/publishers/the_block.xml"
_FEED = "https://www.theblock.co/rss.xml"
_NOW = datetime(2026, 10, 15, 16, 30, tzinfo=UTC)


async def _fetch(body=None, *, status=200, limit=20):
    fetcher = AsyncMock(spec=NewsFetcher)
    fetcher.fetch.return_value = FetchedDocument(
        _FEED, _FIXTURE.read_bytes() if body is None else body, status, _NOW
    )
    source = ContextSource(
        name="The Block",
        kind="rss",
        url=_FEED,
        poll_interval_seconds=1800,
        max_items_per_poll=limit,
    )
    return await TheBlockRSSAdapter(fetcher).fetch(source)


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


async def test_the_block_current_news_route_uses_uuid_taxonomy_and_short_summary():
    batch = await _fetch()
    assert not batch.partial and len(batch.items) == 2
    item = batch.items[0]
    assert (
        item.source_url
        == "https://www.theblock.co/news/infrastructure/2026-10-15-test-ethereum-update-123456"
    )
    assert item.external_id == "7a9e3599-cc45-4f2b-900d-1dc46906cd36"
    assert item.description == "[TEST] Short Ethereum summary from the feed."
    assert item.data == {
        "publisher": "the_block_rss",
        "parser_version": "1",
        "published": "2026-10-15T16:00:02+00:00",
        "categories": ["News", "Ethereum", "Infrastructure"],
        "section": "infrastructure",
        "author": "Test Author",
    }
    assert batch.items[1].source_url == "https://www.theblock.co/post/123457/test-bitcoin-report"
    assert "image.jpg" not in str(batch.items)


@pytest.mark.parametrize("date", [None, "broken", "Thu, 15 Oct 2026 16:00:02"])
async def test_the_block_dates_require_explicit_timezone(date):
    root, _, _ = _one(key="pubDate", value=date)
    with pytest.raises(NewsFetchError, match="publisher_items_invalid"):
        await _fetch(ElementTree.tostring(root))


@pytest.mark.parametrize(
    "link",
    [
        "https://attacker.invalid/news/business/2026-10-15-test-123456",
        "http://www.theblock.co/news/business/2026-10-15-test-123456",
        "https://www.theblock.co.attacker.invalid/news/business/2026-10-15-test-123456",
    ],
)
async def test_the_block_link_must_belong_to_the_publisher(link):
    root, _, _ = _one(key="link", value=link)
    with pytest.raises(NewsFetchError, match="publisher_items_invalid"):
        await _fetch(ElementTree.tostring(root))


@pytest.mark.parametrize(
    "link",
    [
        "https://www.theblock.co/data",
        "https://www.theblock.co/news/business",
        "https://www.theblock.co/news/sponsored-content/2026-10-15-test-123456",
        "https://www.theblock.co/news/press-releases/2026-10-15-test-123456",
    ],
)
async def test_the_block_navigation_and_promo_sections_are_filters(link):
    root, _, _ = _one(key="link", value=link)
    batch = await _fetch(ElementTree.tostring(root))
    assert not batch.items and not batch.partial


@pytest.mark.parametrize("category", ["Sponsored", "Press Releases", "Partner Content"])
async def test_the_block_promo_categories_do_not_become_market_facts(category):
    root, _, item = _one()
    ElementTree.SubElement(item, "category").text = category
    assert not (await _fetch(ElementTree.tostring(root))).items


async def test_the_block_news_about_sponsored_legislation_is_not_a_promo_label():
    root, _, item = _one(key="title", value="[TEST] Senator-sponsored crypto bill is debated")
    ElementTree.SubElement(
        item, "{http://purl.org/rss/1.0/modules/content/}encoded"
    ).text = "A full body must never be copied from content:encoded."
    batch = await _fetch(ElementTree.tostring(root))
    assert len(batch.items) == 1
    assert "full body" not in str(batch.items[0])


async def test_the_block_missing_description_does_not_fall_back_to_full_body():
    root, _, item = _one(key="description", value=None)
    item.find("{http://purl.org/rss/1.0/modules/content/}encoded").text = "Full article body."
    batch = await _fetch(ElementTree.tostring(root))
    assert len(batch.items) == 1 and batch.items[0].description == ""


async def test_the_block_bad_item_is_partial_good_items_and_canonical_dedup_survive():
    root, channel, item = _one()
    broken = deepcopy(item)
    broken.find("pubDate").text = "naive 2026"
    channel.append(broken)
    duplicate = deepcopy(item)
    duplicate.find("link").text = item.find("link").text + "&utm_source=second"
    channel.append(duplicate)
    batch = await _fetch(ElementTree.tostring(root))
    assert batch.partial and len(batch.items) == 1


async def test_the_block_item_limit_marks_incomplete_and_304_skips_parse():
    batch = await _fetch(limit=1)
    assert len(batch.items) == 1 and batch.partial
    not_modified = await _fetch(b"not XML", status=304)
    assert not_modified.not_modified and not not_modified.items


async def test_the_block_channel_identity_is_not_generic_rss_acceptance():
    root, channel, _ = _one()
    channel.find("title").text = "Another crypto feed"
    with pytest.raises(NewsFetchError, match="publisher_identity_mismatch"):
        await _fetch(ElementTree.tostring(root))
