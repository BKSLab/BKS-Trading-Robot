"""Shared safe XML mechanics for individually maintained publisher parsers."""

import asyncio
import re
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from html.parser import HTMLParser
from urllib.parse import urlsplit
from xml.etree.ElementTree import Element, ParseError

from defusedxml import ElementTree
from defusedxml.common import DefusedXmlException

from src.domain.context.fetch import FetchBatch, FetchedDocument, RawSourceItem
from src.domain.context.models import ContextSource
from src.domain.context.normalization import canonical_url
from src.infrastructure.news.adapters import RSSAdapter
from src.infrastructure.news.errors import NewsFetchError


def fields(node: Element, name: str) -> list[str]:
    """Read immediate children by XML local name, retaining source order."""
    return [
        text
        for child in node
        if child.tag.rsplit("}", 1)[-1] == name and (text := "".join(child.itertext()).strip())
    ]


def field(node: Element, name: str) -> str | None:
    values = fields(node, name)
    return values[0] if values else None


class _FeedText(HTMLParser):
    HIDDEN = frozenset(
        {
            "script",
            "style",
            "nav",
            "aside",
            "header",
            "footer",
            "form",
            "iframe",
            "object",
            "svg",
            "template",
            "noscript",
        }
    )

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.parts: list[str] = []
        self.hidden: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag in self.HIDDEN:
            self.hidden.append(tag)
        if not self.hidden:
            self.parts.append(" ")

    def handle_endtag(self, tag: str) -> None:
        if self.hidden and self.hidden[-1] == tag:
            self.hidden.pop()
        if not self.hidden:
            self.parts.append(" ")

    def handle_data(self, data: str) -> None:
        if not self.hidden:
            self.parts.append(data)


def plain_text(value: str | None, limit: int = 2000) -> str:
    """Bounded feed excerpt without executable markup or page navigation."""
    parser = _FeedText()
    parser.feed((value or "")[:131_072])
    parser.close()
    return " ".join(" ".join(parser.parts).split())[:limit]


def article_url(value: str | None, allowed_hosts: frozenset[str]) -> str:
    """Accept only this publisher's public HTTPS identities, never credentials."""
    try:
        parts = urlsplit(value or "")
        if (
            parts.scheme != "https"
            or parts.hostname not in allowed_hosts
            or parts.username is not None
            or parts.password is not None
            or parts.port not in (None, 443)
        ):
            raise ValueError("Invalid publisher origin")
        return canonical_url(value or "")
    except (ValueError, UnicodeError) as error:
        raise NewsFetchError("invalid_publisher_url") from error


def published_at(value: str | None) -> str:
    """Require an explicit publisher timezone; never use fetch time as publication."""
    try:
        if not value:
            raise ValueError("Missing publication date")
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            parsed = parsedate_to_datetime(value)
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            raise ValueError("Missing publication timezone")
        return parsed.astimezone(UTC).isoformat()
    except (ValueError, TypeError, OverflowError) as error:
        raise NewsFetchError("invalid_publisher_date") from error


def make_item(
    *,
    selector: str,
    url: str,
    title: str | None,
    description: str | None,
    published: str,
    external_id: str | None,
    categories: list[str],
    extra: dict[str, object] | None = None,
) -> RawSourceItem:
    """Stable identities and bounded excerpts; no full-article retention."""
    clean_title = plain_text(title, 1024)
    if not clean_title:
        raise NewsFetchError("invalid_publisher_title")
    return RawSourceItem(
        source_url=url,
        external_id=(external_id or url)[:2048],
        title=clean_title,
        description=plain_text(description),
        data={
            **(extra or {}),
            "publisher": selector,
            "parser_version": "1",
            "published": published_at(published),
            "categories": [plain_text(category, 200) for category in categories[:50]],
        },
    )


class PublisherRSSAdapter(RSSAdapter):
    """XML transport/identity guard; each subclass owns its article rules."""

    selector: str
    publisher_name: str
    allowed_hosts: frozenset[str]
    feed_title_pattern: str

    async def fetch(self, source: ContextSource, since: datetime | None = None) -> FetchBatch:
        """Keep initial requests and redirects within the publisher's installed hosts."""
        if source.kind != self.kind:
            raise NewsFetchError("adapter_kind_mismatch")
        article_url(source.url, self.allowed_hosts)
        document = await self._fetcher.fetch(
            source, accept=self.accept, allowed_hosts=self.allowed_hosts
        )
        article_url(document.url, self.allowed_hosts)
        if document.status_code in (204, 304):
            return FetchBatch(document)
        return await asyncio.to_thread(self._parse, document, source)

    def parse_item(self, node: Element, document: FetchedDocument) -> RawSourceItem | None:
        raise NotImplementedError

    def _parse(self, document: FetchedDocument, source: ContextSource) -> FetchBatch:
        article_url(document.url, self.allowed_hosts)
        try:
            root = ElementTree.fromstring(
                document.body, forbid_dtd=True, forbid_entities=True, forbid_external=True
            )
        except (ParseError, DefusedXmlException) as error:
            raise NewsFetchError("invalid_xml") from error
        channel = next((node for node in root if node.tag == "channel"), None)
        if root.tag != "rss" or channel is None:
            raise NewsFetchError("invalid_publisher_feed")
        title = field(channel, "title") or ""
        if re.fullmatch(self.feed_title_pattern, title, re.IGNORECASE) is None:
            raise NewsFetchError("publisher_identity_mismatch")
        article_url(field(channel, "link"), self.allowed_hosts)
        items: list[RawSourceItem] = []
        seen: set[str] = set()
        invalid = 0
        for node in channel:
            if node.tag != "item":
                continue
            try:
                item = self.parse_item(node, document)
                if item is None:
                    continue
                article_url(item.source_url, self.allowed_hosts)
                if item.source_url not in seen:
                    items.append(item)
                    seen.add(item.source_url)
            except NewsFetchError:
                invalid += 1
        if invalid and not items:
            raise NewsFetchError("publisher_items_invalid")
        return self._batch(document, source, items, partial=invalid > 0)
