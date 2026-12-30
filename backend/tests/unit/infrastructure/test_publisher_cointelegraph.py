"""Cointelegraph RSS contract: permalink identity, explicit exclusions and drift."""

from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import AsyncMock
from xml.etree.ElementTree import fromstring, tostring

import pytest
from src.domain.context import ContextSource
from src.domain.context.fetch import FetchedDocument
from src.infrastructure.news.client import NewsFetcher
from src.infrastructure.news.errors import NewsFetchError
from src.infrastructure.news.publishers.cointelegraph import CointelegraphRSSAdapter

_FIXTURE = Path(__file__).parents[2] / "fixtures/news/publishers/cointelegraph.xml"
_NOW = datetime(2026, 10, 15, 16, tzinfo=UTC)


def _document(body: bytes | None = None, status: int = 200) -> FetchedDocument:
    return FetchedDocument(
        "https://cointelegraph.com/rss",
        body if body is not None else _FIXTURE.read_bytes(),
        status,
        _NOW,
    )


def _source(**kwargs) -> ContextSource:
    return ContextSource(
        name="Cointelegraph",
        kind="rss",
        url="https://cointelegraph.com/rss",
        poll_interval_seconds=300,
        parser_config={"adapter": "cointelegraph_rss"},
        **kwargs,
    )


def _adapter(document: FetchedDocument) -> CointelegraphRSSAdapter:
    fetcher = AsyncMock(spec=NewsFetcher)
    fetcher.fetch.return_value = document
    return CointelegraphRSSAdapter(fetcher)


async def test_verified_shape_preserves_dates_categories_and_stable_permalink_on_replay() -> None:
    adapter = _adapter(_document())
    first = await adapter.fetch(_source())
    second = await adapter.fetch(_source())

    assert first.items == second.items
    assert not first.partial
    assert len(first.items) == 2  # Three labelled exclusions and one tracked duplicate.
    first_item, markets = first.items
    assert first_item.source_url == "https://cointelegraph.com/news/bitcoin-custody-reporting"
    assert first_item.external_id == first_item.source_url
    assert first_item.description == "A synthetic custody excerpt."
    assert first_item.data == {
        "article_section": "news",
        "author": "Example Reporter",
        "updated": "2026-10-15T14:15:00+00:00",
        "publisher": "cointelegraph_rss",
        "parser_version": "1",
        "published": "2026-10-15T14:00:00+00:00",
        "categories": ["Latest News"],
    }
    assert markets.data["categories"] == ["Markets"]
    assert markets.data["published"] == "2026-10-15T14:00:00+00:00"
    assert markets.data["article_section"] == "markets"


@pytest.mark.parametrize("section", ["news", "markets", "magazine"])
def test_editorial_sections_are_not_semantically_filtered(section: str) -> None:
    document = _document()
    node = fromstring(document.body).find("channel/item")
    assert node is not None
    for tag in ("link", "guid"):
        element = node.find(tag)
        assert element is not None
        element.text = f"https://cointelegraph.com/{section}/bitcoin-price-report"
    item = _adapter(document).parse_item(node, document)
    assert item is not None and item.data["article_section"] == section


@pytest.mark.parametrize(
    "category", ["Sponsored", "PRESS RELEASE", "Price Prediction", "Partner Content"]
)
def test_explicit_category_exclusions_are_intentional_skips(category: str) -> None:
    document = _document()
    node = fromstring(document.body).find("channel/item")
    assert node is not None
    element = node.find("category")
    assert element is not None
    element.text = category
    assert _adapter(document).parse_item(node, document) is None


@pytest.mark.parametrize(
    ("tag", "value", "code"),
    [
        ("title", " ", "invalid_publisher_title"),
        ("pubDate", "Thu, 15 Oct 2026 14:00:00", "invalid_publisher_date"),
        ("pubDate", "not a date", "invalid_publisher_date"),
        ("{http://www.w3.org/2005/Atom}updated", "2026-10-15", "invalid_publisher_date"),
        (
            "link",
            "https://cointelegraph.com/new-layout/article",
            "invalid_cointelegraph_article_path",
        ),
        (
            "guid",
            "https://cointelegraph.com/news/other-story",
            "invalid_cointelegraph_item_identity",
        ),
    ],
)
def test_item_errors_are_typed_and_never_replaced_with_fetch_time(tag, value, code) -> None:
    document = _document()
    node = fromstring(document.body).find("channel/item")
    assert node is not None
    element = node.find(tag)
    assert element is not None
    element.text = value
    with pytest.raises(NewsFetchError) as error:
        _adapter(document).parse_item(node, document)
    assert error.value.code == code


@pytest.mark.parametrize(
    "url",
    [
        "http://cointelegraph.com/news/story",
        "https://cointelegraph.com.attacker.example/news/story",
        "https://decrypt.co/123/story",
        "https://127.0.0.1/news/story",
        "https://user:password@cointelegraph.com/news/story",
        "https://cointelegraph.com:444/news/story",
    ],
)
def test_article_host_is_not_inherited_from_feed_host(url: str) -> None:
    document = _document()
    node = fromstring(document.body).find("channel/item")
    assert node is not None
    element = node.find("link")
    assert element is not None
    element.text = url
    with pytest.raises(NewsFetchError) as error:
        _adapter(document).parse_item(node, document)
    assert error.value.code == "invalid_publisher_url"


async def test_one_bad_date_marks_partial_and_does_not_hide_other_valid_news() -> None:
    root = fromstring(_FIXTURE.read_bytes())
    date = root.find("channel/item/pubDate")
    assert date is not None
    date.text = "Thu, 15 Oct 2026 14:00:00"
    # Also remove the repeated item so it cannot supply the invalid article's date.
    channel = root.find("channel")
    assert channel is not None
    channel.remove(channel.findall("item")[-1])
    batch = await _adapter(_document(tostring(root))).fetch(_source())
    assert batch.partial
    assert len(batch.items) == 1 and batch.items[0].data["article_section"] == "markets"


async def test_channel_identity_drift_is_explicit() -> None:
    body = _FIXTURE.read_bytes().replace(b"Cointelegraph.com News", b"Another RSS feed")
    with pytest.raises(NewsFetchError) as error:
        await _adapter(_document(body)).fetch(_source())
    assert error.value.code == "publisher_identity_mismatch"


async def test_not_modified_never_parses_and_item_budget_remains_bounded() -> None:
    unchanged = await _adapter(_document(b"not XML", 304)).fetch(_source())
    assert unchanged.not_modified and unchanged.items == () and not unchanged.partial
    limited = await _adapter(_document()).fetch(_source(max_items_per_poll=1))
    assert limited.partial and len(limited.items) == 1
