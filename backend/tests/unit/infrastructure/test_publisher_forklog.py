"""Synthetic ForkLog records reproduce verified news, nested-AI and brief routes."""

from copy import deepcopy
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import AsyncMock
from xml.etree.ElementTree import Element, fromstring, tostring

import pytest
from src.domain.context import ContextSource
from src.domain.context.fetch import FetchedDocument
from src.infrastructure.news.client import NewsFetcher
from src.infrastructure.news.errors import NewsFetchError
from src.infrastructure.news.publishers.forklog import ForkLogRSSAdapter

_FIXTURE = Path(__file__).parents[2] / "fixtures" / "news" / "publishers" / "forklog.xml"
_NOW = datetime(2026, 10, 15, 7, 30, tzinfo=UTC)


def _document(body: bytes | None = None, status: int = 200) -> FetchedDocument:
    return FetchedDocument(
        "https://forklog.com/feed", _FIXTURE.read_bytes() if body is None else body, status, _NOW
    )


def _source(limit: int = 25) -> ContextSource:
    return ContextSource(
        name="ForkLog test",
        kind="rss",
        url="https://forklog.com/feed",
        poll_interval_seconds=1800,
        timeout_seconds=8,
        max_items_per_poll=limit,
        parser_config={"adapter": "forklog_rss"},
    )


def _adapter() -> ForkLogRSSAdapter:
    return ForkLogRSSAdapter(AsyncMock(spec=NewsFetcher))


def _item() -> Element:
    return fromstring(_FIXTURE.read_bytes()).find("channel/item")  # type: ignore[return-value]


def test_forklog_cleans_excerpts_preserves_utc_and_filters_ai_promo_navigation() -> None:
    batch = _adapter()._parse(_document(), _source())
    assert len(batch.items) == 2
    assert not batch.partial
    bitcoin, ethereum = batch.items
    assert bitcoin.source_url == "https://forklog.com/news/test-bitcoin-market"
    assert bitcoin.external_id == "https://forklog.com/?p=9001"
    assert bitcoin.title == "Биткоин: изменение спроса & ликвидности"
    assert bitcoin.description == "Короткое синтетическое сообщение о спросе на BTC."
    assert bitcoin.data == {
        "publisher": "forklog_rss",
        "parser_version": "1",
        "published": "2026-10-15T07:00:00+00:00",
        "categories": ["Новости", "Биткоин"],
    }
    assert ethereum.source_url == "https://www.forklog.com/news/test-ethereum-monitoring"
    assert ethereum.data["published"] == "2026-10-15T07:05:00+00:00"
    assert "ENCODED_ARTICLE" not in repr(batch.items)


@pytest.mark.parametrize(
    ("link", "brief"),
    [
        ("https://forklog.com/news/ai/test-bitcoin-monitoring", False),
        ("https://forklog.com/test-bitcoin-brief", True),
    ],
)
def test_verified_nested_ai_and_oneliner_routes_keep_relevant_crypto_news(link, brief) -> None:
    node = _item()
    node.find("link").text = link
    if brief:
        for category in node.findall("category"):
            node.remove(category)
        category = Element("category")
        category.text = "OneLiners"
        node.append(category)
    item = _adapter().parse_item(node, _document())
    assert item is not None
    assert item.source_url == link
    assert item.external_id == "https://forklog.com/?p=9001"
    assert item.data["published"] == "2026-10-15T07:00:00+00:00"


@pytest.mark.parametrize(
    "guid",
    [
        None,
        "https://forklog.com/?p=not-numeric",
        "https://forklog.com/?p=0",
        "https://forklog.com/?p=9001&p=9002",
        "https://forklog.com/news/test-bitcoin-market",
        "https://attacker.example/?p=9001",
    ],
)
def test_root_brief_requires_verified_wordpress_identity(guid) -> None:
    node = _item()
    node.find("link").text = "https://forklog.com/test-bitcoin-brief"
    for category in node.findall("category"):
        node.remove(category)
    category = Element("category")
    category.text = "OneLiners"
    node.append(category)
    node.find("guid").text = guid
    with pytest.raises(NewsFetchError):
        _adapter().parse_item(node, _document())


def test_unknown_root_route_cannot_be_accepted_without_explicit_brief_category() -> None:
    node = _item()
    node.find("link").text = "https://forklog.com/test-bitcoin-brief"
    with pytest.raises(NewsFetchError, match="invalid_forklog_article_path"):
        _adapter().parse_item(node, _document())


def test_repeated_polls_and_tracking_variants_have_stable_identity_and_limits() -> None:
    root = fromstring(_FIXTURE.read_bytes())
    channel = root.find("channel")
    assert channel is not None
    duplicate = deepcopy(_item())
    duplicate.find("link").text = "https://forklog.com/news/test-bitcoin-market?utm_medium=feed"  # type: ignore[union-attr]
    channel.append(duplicate)
    document = _document(tostring(root))
    adapter = _adapter()
    first = adapter._parse(document, _source())
    assert adapter._parse(document, _source()).items == first.items
    assert len(first.items) == 2
    limited = adapter._parse(document, _source(limit=1))
    assert len(limited.items) == 1
    assert limited.partial


@pytest.mark.parametrize(
    "url",
    [
        "https://c0rp.forklog.com/news/test-bitcoin-market",
        "https://forklog.com.evil.example/news/test-bitcoin-market",
        "https://evil.example/news/test-bitcoin-market",
        "http://forklog.com/news/test-bitcoin-market",
        "https://user:password@forklog.com/news/test-bitcoin-market",
    ],
)
def test_official_article_hosts_and_https_are_required(url: str) -> None:
    node = _item()
    node.find("link").text = url  # type: ignore[union-attr]
    with pytest.raises(NewsFetchError, match="invalid_publisher_url"):
        _adapter().parse_item(node, _document())


@pytest.mark.parametrize("date", [None, "not-a-date", "2026-10-15T07:00:00"])
def test_publication_date_never_falls_back_to_fetch_time(date: str | None) -> None:
    node = _item()
    node.find("pubDate").text = date  # type: ignore[union-attr]
    with pytest.raises(NewsFetchError, match="invalid_publisher_date"):
        _adapter().parse_item(node, _document())


@pytest.mark.parametrize(
    "body",
    [
        b"<html><title>ForkLog</title></html>",
        b"<rss><channel><title>Another Publisher</title><link>https://forklog.com</link></channel></rss>",
        b"<rss><channel><title>ForkLog</title><link>https://evil.example/</link></channel></rss>",
        b'<!DOCTYPE rss [<!ENTITY x "unsafe">]><rss><channel><title>&x;</title></channel></rss>',
    ],
)
def test_publisher_identity_and_xml_drift_are_explicit(body: bytes) -> None:
    with pytest.raises(NewsFetchError):
        _adapter()._parse(_document(body), _source())


def test_unknown_article_paths_and_missing_title_are_invalid_not_guessed() -> None:
    node = _item()
    node.find("link").text = "https://forklog.com/changed-layout/test-bitcoin-market"  # type: ignore[union-attr]
    with pytest.raises(NewsFetchError, match="invalid_forklog_article_path"):
        _adapter().parse_item(node, _document())
    node = _item()
    node.find("title").text = ""  # type: ignore[union-attr]
    with pytest.raises(NewsFetchError, match="invalid_publisher_title"):
        _adapter().parse_item(node, _document())


def test_partial_bad_dates_are_reported_and_encoded_full_text_is_never_a_fallback() -> None:
    root = fromstring(_FIXTURE.read_bytes())
    root.find("channel/item/pubDate").text = "bad-date"  # type: ignore[union-attr]
    batch = _adapter()._parse(_document(tostring(root)), _source())
    assert batch.partial
    assert len(batch.items) == 1
    node = _item()
    description = node.find("description")
    assert description is not None
    node.remove(description)
    item = _adapter().parse_item(node, _document())
    assert item is not None
    assert item.description == ""
    assert "ENCODED_ARTICLE" not in repr(item)


def test_excerpt_is_bounded_and_does_not_retain_executable_markup() -> None:
    node = _item()
    node.find("description").text = (  # type: ignore[union-attr]
        "<script>do_not_retain()</script><p>BTC test. " + "x" * 3000 + "</p>"
    )
    item = _adapter().parse_item(node, _document())
    assert item is not None and item.description is not None
    assert len(item.description) == 1000
    assert "do_not_retain" not in item.description
    assert "<" not in item.description


async def test_conditional_304_uses_existing_fetcher_without_parsing_or_extra_requests() -> None:
    fetcher = AsyncMock(spec=NewsFetcher)
    fetcher.fetch.return_value = _document(b"", status=304)
    source = _source()
    batch = await ForkLogRSSAdapter(fetcher).fetch(source)
    assert batch.not_modified and not batch.items
    fetcher.fetch.assert_awaited_once_with(
        source,
        accept=ForkLogRSSAdapter.accept,
        allowed_hosts=ForkLogRSSAdapter.allowed_hosts,
    )
