"""Decrypt RSS contract: numeric IDs, WordPress GUIDs and bounded excerpts."""

from copy import deepcopy
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import AsyncMock
from xml.etree.ElementTree import fromstring, tostring

import pytest
from src.domain.context import ContextSource
from src.domain.context.fetch import FetchedDocument
from src.infrastructure.news.client import NewsFetcher
from src.infrastructure.news.errors import NewsFetchError
from src.infrastructure.news.publishers.decrypt import DecryptRSSAdapter

_FIXTURE = Path(__file__).parents[2] / "fixtures/news/publishers/decrypt.xml"
_NOW = datetime(2026, 10, 15, 16, tzinfo=UTC)


def _document(body: bytes | None = None, status: int = 200) -> FetchedDocument:
    return FetchedDocument(
        "https://decrypt.co/feed",
        body if body is not None else _FIXTURE.read_bytes(),
        status,
        _NOW,
    )


def _source(**kwargs) -> ContextSource:
    return ContextSource(
        name="Decrypt",
        kind="rss",
        url="https://decrypt.co/feed",
        poll_interval_seconds=300,
        parser_config={"adapter": "decrypt_rss"},
        **kwargs,
    )


def _adapter(document: FetchedDocument) -> DecryptRSSAdapter:
    fetcher = AsyncMock(spec=NewsFetcher)
    fetcher.fetch.return_value = document
    return DecryptRSSAdapter(fetcher)


async def test_verified_shape_preserves_numeric_identity_empty_categories_and_repeat() -> None:
    adapter = _adapter(_document())
    first = await adapter.fetch(_source())
    second = await adapter.fetch(_source())

    assert first.items == second.items and not first.partial
    assert len(first.items) == 2  # Three explicit exclusions and one tracked duplicate.
    first_item, policy = first.items
    assert first_item.external_id == "decrypt:101"
    assert first_item.source_url == "https://decrypt.co/101/bitcoin-exchange-reporting"
    assert first_item.description == "A synthetic exchange excerpt."
    assert first_item.data == {
        "publisher_article_id": "101",
        "author": "Example Reporter",
        "publisher": "decrypt_rss",
        "parser_version": "1",
        "published": "2026-10-15T14:00:00+00:00",
        "categories": ["Markets"],
    }
    assert policy.data["categories"] == ["Artificial Intelligence", "Technology"]
    assert policy.data["published"] == "2026-10-15T14:00:00+00:00"


@pytest.mark.parametrize("category", ["Markets", "Business", "Artificial Intelligence", "NFTs"])
def test_editorial_categories_are_not_an_invented_relevance_model(category: str) -> None:
    document = _document()
    node = fromstring(document.body).find("channel/item")
    assert node is not None
    element = node.find("category")
    assert element is not None
    element.text = category
    item = _adapter(document).parse_item(node, document)
    assert item is not None and item.data["categories"] == [category]


@pytest.mark.parametrize(
    "category", ["Sponsored Content", "PRESS RELEASES", "Price Predictions", "Advertorial"]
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
        ("link", "https://decrypt.co/news/new-layout", "invalid_decrypt_article_path"),
        ("guid", "https://decrypt.co/?p=999", "invalid_decrypt_item_identity"),
        ("guid", "https://decrypt.co/?p=101&p=999", "invalid_decrypt_item_identity"),
        ("guid", "https://decrypt.co/?p=not-numeric", "invalid_decrypt_item_identity"),
        ("guid", "https://decrypt.co/101/different-guid-shape", "invalid_decrypt_item_identity"),
    ],
)
def test_date_identity_and_format_drift_fail_explicitly(tag, value, code) -> None:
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
        "http://decrypt.co/101/story",
        "https://decrypt.co.attacker.example/101/story",
        "https://cointelegraph.com/news/story",
        "https://127.0.0.1/101/story",
        "https://user:password@decrypt.co/101/story",
        "https://decrypt.co:444/101/story",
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


def test_missing_optional_guid_retains_id_from_verified_permalink_shape() -> None:
    document = _document()
    node = fromstring(document.body).find("channel/item")
    assert node is not None
    guid = node.find("guid")
    assert guid is not None
    node.remove(guid)
    item = _adapter(document).parse_item(node, document)
    assert item is not None and item.external_id == "decrypt:101"


async def test_bad_item_marks_partial_but_does_not_erase_other_valid_news() -> None:
    root = fromstring(_FIXTURE.read_bytes())
    guid = root.find("channel/item/guid")
    assert guid is not None
    guid.text = "https://decrypt.co/?p=999"
    channel = root.find("channel")
    assert channel is not None
    channel.remove(channel.findall("item")[-1])
    batch = await _adapter(_document(tostring(root))).fetch(_source())
    assert batch.partial and [item.external_id for item in batch.items] == ["decrypt:102"]


@pytest.mark.parametrize("path", ["/videos/interviews/123/example-interview", "/videos/news/456"])
async def test_official_video_sections_do_not_make_text_news_partial(path: str) -> None:
    root = fromstring(_FIXTURE.read_bytes())
    channel = root.find("channel")
    assert channel is not None
    video = deepcopy(channel.findall("item")[0])
    link = video.find("link")
    assert link is not None
    link.text = f"https://decrypt.co{path}"
    channel.append(video)

    batch = await _adapter(_document(tostring(root))).fetch(_source())

    assert not batch.partial
    assert [item.external_id for item in batch.items] == ["decrypt:101", "decrypt:102"]


@pytest.mark.parametrize("path", ["/news/unknown-layout", "/videos-extra/interviews/123/example"])
async def test_unknown_routes_still_mark_mixed_feed_partial(path: str) -> None:
    root = fromstring(_FIXTURE.read_bytes())
    channel = root.find("channel")
    assert channel is not None
    unknown = deepcopy(channel.findall("item")[0])
    link = unknown.find("link")
    assert link is not None
    link.text = f"https://decrypt.co{path}"
    channel.append(unknown)

    batch = await _adapter(_document(tostring(root))).fetch(_source())

    assert batch.partial
    assert [item.external_id for item in batch.items] == ["decrypt:101", "decrypt:102"]


@pytest.mark.parametrize("host", ["attacker.example", "decrypt.co.attacker.example"])
def test_video_filter_never_bypasses_official_host_validation(host: str) -> None:
    document = _document()
    node = fromstring(document.body).find("channel/item")
    assert node is not None
    link = node.find("link")
    assert link is not None
    link.text = f"https://{host}/videos/interviews/123/example-interview"

    with pytest.raises(NewsFetchError) as error:
        _adapter(document).parse_item(node, document)

    assert error.value.code == "invalid_publisher_url"


async def test_channel_identity_drift_is_explicit() -> None:
    body = _FIXTURE.read_bytes().replace(b"<title>Decrypt</title>", b"<title>Unknown feed</title>")
    with pytest.raises(NewsFetchError) as error:
        await _adapter(_document(body)).fetch(_source())
    assert error.value.code == "publisher_identity_mismatch"


async def test_not_modified_never_parses_and_item_budget_remains_bounded() -> None:
    unchanged = await _adapter(_document(b"not XML", 304)).fetch(_source())
    assert unchanged.not_modified and unchanged.items == () and not unchanged.partial
    limited = await _adapter(_document()).fetch(_source(max_items_per_poll=1))
    assert limited.partial and len(limited.items) == 1
