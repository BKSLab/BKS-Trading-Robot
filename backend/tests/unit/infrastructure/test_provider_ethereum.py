"""Ethereum's dated RSS contract, not a full-article archive."""

from copy import deepcopy
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import AsyncMock
from xml.etree.ElementTree import Element, SubElement, fromstring, tostring

import pytest
from src.domain.context import ContextSource
from src.domain.context.fetch import FetchedDocument
from src.infrastructure.news.client import NewsFetcher
from src.infrastructure.news.errors import NewsFetchError
from src.infrastructure.news.providers.ethereum import EthereumBlogRSSAdapter
from src.infrastructure.news.source_registry import SourceAdapterRegistry
from src.infrastructure.news.sources import source_catalog

_FIXTURE = Path(__file__).parents[2] / "fixtures/news/providers/ethereum.xml"
_NOW = datetime(2026, 10, 15, tzinfo=UTC)


def _document(
    body: bytes | None = None,
    *,
    url: str = "https://blog.ethereum.org/en/feed.xml",
    status: int = 200,
) -> FetchedDocument:
    return FetchedDocument(url, _FIXTURE.read_bytes() if body is None else body, status, _NOW)


def _source(limit: int = 20) -> ContextSource:
    return ContextSource(
        name="Ethereum test",
        kind="rss",
        url="https://blog.ethereum.org/feed.xml",
        poll_interval_seconds=3600,
        max_items_per_poll=limit,
    )


def _adapter() -> EthereumBlogRSSAdapter:
    return EthereumBlogRSSAdapter(AsyncMock(spec=NewsFetcher))


def _item() -> Element:
    node = fromstring(_FIXTURE.read_bytes()).find("channel/item")
    assert node is not None
    return node


def test_dated_posts_excerpts_and_dates_are_preserved_without_fake_authors() -> None:
    batch = _adapter()._parse(_document(), _source())
    assert len(batch.items) == 2 and not batch.partial
    item = batch.items[0]
    assert item.title == "Ethereum testnet update"
    assert item.source_url == "https://blog.ethereum.org/en/2026/10/01/synthetic-testnet-update"
    assert item.data["published"] == "2026-10-01T00:00:00+00:00"
    assert item.data["article_date"] == "2026-10-01"
    assert item.data["authors"] == []
    assert item.data["categories"] == ["Protocol Announcements"]
    assert item.data["publisher"] == "ethereum_blog_rss" and item.data["parser_version"] == "1"
    assert item.description == "Short synthetic Ethereum protocol announcement."
    assert "FULL_ENCODED_ARTICLE" not in repr(batch.items)


def test_repeated_polls_url_dedup_optional_authors_and_limit() -> None:
    root = fromstring(_FIXTURE.read_bytes())
    channel = root.find("channel")
    assert channel is not None
    node = channel.find("item")
    assert node is not None
    SubElement(node, "{http://purl.org/dc/elements/1.1/}creator").text = "<b>Test Team</b>"
    SubElement(node, "author").text = "Test Team"
    channel.append(deepcopy(node))
    document = _document(tostring(root))
    adapter = _adapter()
    batch = adapter._parse(document, _source())
    assert len(batch.items) == 2 and batch.items[0].data["authors"] == ["Test Team"]
    assert adapter._parse(document, _source()).items == batch.items
    limited = adapter._parse(document, _source(limit=1))
    assert limited.partial and len(limited.items) == 1


@pytest.mark.parametrize(
    ("count", "invalid_last", "expected_count", "partial"),
    [(642, False, 642, False), (1001, False, 1000, True), (642, True, 641, True)],
)
async def test_catalog_limit_accepts_complete_archive_but_exposes_overflow_and_parse_errors(
    count: int, invalid_last: bool, expected_count: int, partial: bool
) -> None:
    source = next(
        source
        for source in source_catalog()
        if source.parser_config["adapter"] == "ethereum_blog_rss"
    )
    assert source.max_items_per_poll == 1000
    root = fromstring(_FIXTURE.read_bytes())
    channel = root.find("channel")
    assert channel is not None
    for node in list(channel):
        if node.tag == "item":
            channel.remove(node)
    for index in range(count):
        node = _item()
        url = f"https://blog.ethereum.org/en/2026/10/01/synthetic-archive-{index}"
        node.find("link").text = url  # type: ignore[union-attr]
        node.find("guid").text = url  # type: ignore[union-attr]
        if invalid_last and index == count - 1:
            node.find("pubDate").text = "invalid-date"  # type: ignore[union-attr]
        channel.append(node)
    fetcher = AsyncMock(spec=NewsFetcher)
    fetcher.fetch.return_value = _document(tostring(root))
    batch = await SourceAdapterRegistry(fetcher).fetch(source)
    assert len(batch.items) == expected_count
    assert batch.partial is partial
    fetcher.fetch.assert_awaited_once()


@pytest.mark.parametrize(
    "url",
    [
        "https://evil.example/en/2026/10/01/update",
        "http://blog.ethereum.org/en/2026/10/01/update",
        "https://blog.ethereum.org.evil.example/en/2026/10/01/update",
        "https://user:password@blog.ethereum.org/en/2026/10/01/update",
        "https://blog.ethereum.org/en/2026/02/30/update",
        "https://blog.ethereum.org/en/undated/update",
        "https://blog.ethereum.org/en/2026/10/01/update%2Fother",
    ],
)
def test_dated_official_article_identity_is_required(url: str) -> None:
    node = _item()
    node.find("link").text = url  # type: ignore[union-attr]
    with pytest.raises(NewsFetchError):
        _adapter().parse_item(node, _document())


def test_verified_unicode_slug_and_live_devcon_taxonomy_are_accepted() -> None:
    node = _item()
    node.find("link").text = "https://blog.ethereum.org/en/2015/05/14/synthetic-e%CF%80-update"  # type: ignore[union-attr]
    node.find("category").text = "Events"  # type: ignore[union-attr]
    SubElement(node, "category").text = "Devcon"
    item = _adapter().parse_item(node, _document())
    assert item is not None and item.data["categories"] == ["Events", "Devcon"]


@pytest.mark.parametrize("date", [None, "bad-date", "2026-10-01T00:00:00"])
def test_publication_requires_source_timezone(date: str | None) -> None:
    node = _item()
    node.find("pubDate").text = date  # type: ignore[union-attr]
    with pytest.raises(NewsFetchError, match="invalid_publisher_date"):
        _adapter().parse_item(node, _document())


def test_unknown_taxonomy_is_partial_and_full_encoded_body_is_not_a_summary_fallback() -> None:
    root = fromstring(_FIXTURE.read_bytes())
    root.find("channel/item/category").text = "Unknown new category"  # type: ignore[union-attr]
    batch = _adapter()._parse(_document(tostring(root)), _source())
    assert batch.partial and len(batch.items) == 1
    node = _item()
    description = node.find("description")
    assert description is not None
    node.remove(description)
    item = _adapter().parse_item(node, _document())
    assert item is not None and item.description == ""
    SubElement(node, "description").text = "<script>hidden()</script>Ethereum " + "x" * 3000
    item = _adapter().parse_item(node, _document())
    assert item is not None and item.description is not None
    assert len(item.description) == 1000 and "hidden()" not in item.description


@pytest.mark.parametrize(
    "body",
    [
        b"<html>Challenge</html>",
        b"<rss><channel><title>Unrelated Blog</title><link>https://blog.ethereum.org</link></channel></rss>",
        b"<feed xmlns='http://www.w3.org/2005/Atom'><title>Ethereum Foundation Blog</title></feed>",
    ],
)
def test_schema_drift_is_not_silently_treated_as_empty_rss(body: bytes) -> None:
    with pytest.raises(NewsFetchError):
        _adapter()._parse(_document(body), _source())


async def test_existing_feed_redirect_and_304_remain_host_pinned() -> None:
    fetcher = AsyncMock(spec=NewsFetcher)
    fetcher.fetch.return_value = _document(b"", status=304)
    batch = await EthereumBlogRSSAdapter(fetcher).fetch(_source())
    assert batch.not_modified
    fetcher.fetch.assert_awaited_once_with(
        _source(),
        accept=EthereumBlogRSSAdapter.accept,
        allowed_hosts=frozenset({"blog.ethereum.org"}),
    )
    fetcher.fetch.return_value = _document(b"", status=304, url="https://evil.example/feed.xml")
    with pytest.raises(NewsFetchError):
        await EthereumBlogRSSAdapter(fetcher).fetch(_source())
