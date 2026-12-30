"""Shared publisher guards: malformed input stays visible and identities stay stable."""

from datetime import UTC, datetime
from unittest.mock import AsyncMock
from xml.etree.ElementTree import Element

import pytest
from src.domain.context import ContextSource
from src.domain.context.fetch import FetchedDocument, RawSourceItem
from src.infrastructure.news.client import NewsFetcher
from src.infrastructure.news.errors import NewsFetchError
from src.infrastructure.news.publishers.base import (
    PublisherRSSAdapter,
    article_url,
    field,
    fields,
    make_item,
    plain_text,
    published_at,
)

NOW = datetime(2026, 10, 15, tzinfo=UTC)


class ExamplePublisher(PublisherRSSAdapter):
    selector = "example_rss"
    publisher_name = "Example"
    allowed_hosts = frozenset({"publisher.example"})
    feed_title_pattern = r"Example News"

    def parse_item(self, node: Element, document: FetchedDocument) -> RawSourceItem | None:
        if field(node, "category") == "Sponsored":
            return None
        return make_item(
            selector=self.selector,
            url=article_url(field(node, "link"), self.allowed_hosts),
            title=field(node, "title"),
            description=field(node, "description"),
            published=published_at(field(node, "pubDate")),
            external_id=field(node, "guid"),
            categories=fields(node, "category"),
        )


def feed(items: str = "", *, title: str = "Example News") -> bytes:
    return (
        f"<rss><channel><title>{title}</title><link>https://publisher.example/</link>"
        f"{items}</channel></rss>"
    ).encode()


def item(
    *, url: str = "https://publisher.example/story", date: str = "Thu, 15 Oct 2026 10:00:00 +0000"
) -> str:
    return (
        f"<item><title>Bitcoin network update</title><link>{url}</link>"
        f"<pubDate>{date}</pubDate><description>Verified feed excerpt.</description>"
        "<category>Bitcoin</category></item>"
    )


async def parse(body: bytes):
    fetcher = AsyncMock(spec=NewsFetcher)
    fetcher.fetch.return_value = FetchedDocument("https://publisher.example/rss", body, 200, NOW)
    return await ExamplePublisher(fetcher).fetch(
        ContextSource(
            name="Example",
            kind="rss",
            url="https://publisher.example/rss",
            poll_interval_seconds=600,
        )
    )


@pytest.mark.parametrize(
    ("body", "code"),
    [
        (b"<html>challenge page</html>", "invalid_publisher_feed"),
        (feed(title="Unknown feed"), "publisher_identity_mismatch"),
        (b'<!DOCTYPE rss [<!ENTITY payload "bad">]><rss/>', "invalid_xml"),
    ],
)
async def test_foreign_feed_challenge_and_xml_entities_fail_explicitly(body, code) -> None:
    with pytest.raises(NewsFetchError) as error:
        await parse(body)
    assert error.value.code == code


async def test_invalid_record_degrades_batch_but_does_not_drop_valid_evidence() -> None:
    batch = await parse(feed(item() + item(url="https://other.example/story")))
    assert batch.partial and len(batch.items) == 1
    assert batch.items[0].data["published"] == "2026-10-15T10:00:00+00:00"
    with pytest.raises(NewsFetchError) as error:
        await parse(feed(item(date="2026-10-15 10:00:00")))
    assert error.value.code == "publisher_items_invalid"


async def test_noise_filter_and_repeat_do_not_invent_partial_data_or_duplicate_articles() -> None:
    promo = item(url="https://publisher.example/promo").replace(
        "<category>Bitcoin</category>", "<category>Sponsored</category>"
    )
    first = await parse(feed(item() + item() + promo))
    second = await parse(feed(item() + promo))
    assert first.items == second.items and len(first.items) == 1
    assert not first.partial and not second.partial
    assert first.items[0].data["parser_version"] == "1"


def test_dates_urls_and_excerpt_are_independent_of_fetch_time_and_page_noise() -> None:
    assert published_at("Thu, 15 Oct 2026 12:00:00 +0200") == "2026-10-15T10:00:00+00:00"
    assert (
        article_url(
            "https://publisher.example/story?utm_source=mail&id=1#share",
            ExamplePublisher.allowed_hosts,
        )
        == "https://publisher.example/story?id=1"
    )
    assert plain_text("<nav>menu</nav><p>Bitcoin &amp; Ethereum</p><script>bad</script>") == (
        "Bitcoin & Ethereum"
    )
    for unsafe in (
        "http://publisher.example/story",
        "https://user:password@publisher.example/story",
    ):
        with pytest.raises(NewsFetchError):
            article_url(unsafe, ExamplePublisher.allowed_hosts)


async def test_redirect_host_is_pinned_and_foreign_response_cannot_impersonate_publisher() -> None:
    source = ContextSource(
        name="Example", kind="rss", url="https://publisher.example/rss", poll_interval_seconds=600
    )
    fetcher = AsyncMock(spec=NewsFetcher)
    fetcher.fetch.return_value = FetchedDocument(
        "https://other.example/spoofed-feed", feed(item()), 200, NOW
    )
    with pytest.raises(NewsFetchError) as error:
        await ExamplePublisher(fetcher).fetch(source)
    assert error.value.code == "invalid_publisher_url"
    fetcher.fetch.assert_awaited_once_with(
        source, accept=ExamplePublisher.accept, allowed_hosts=ExamplePublisher.allowed_hosts
    )
