"""The Block RSS article rules, including its current dated /news section routes."""

import re
from urllib.parse import unquote, urlsplit
from xml.etree.ElementTree import Element

from src.domain.context.fetch import FetchedDocument, RawSourceItem
from src.infrastructure.news.publishers.base import (
    PublisherRSSAdapter,
    article_url,
    field,
    fields,
    make_item,
    plain_text,
    published_at,
)

_ARTICLE = re.compile(
    r"^(?:/news/[a-z0-9-]+/\d{4}-\d{2}-\d{2}-[a-z0-9][a-z0-9-]*-\d+"
    r"|/post/\d+/[a-z0-9][a-z0-9-]*)/?$"
)
_PROMO_SECTIONS = frozenset(
    {
        "sponsored",
        "sponsored-content",
        "press-releases",
        "press-release",
        "branded-content",
    }
)
_PROMO = frozenset(
    {
        "sponsored",
        "sponsored content",
        "press release",
        "press releases",
        "partner content",
        "brand studio",
        "paid content",
        "advertising",
    }
)
_PROMO_TITLE = re.compile(
    r"^(?:\[(?:sponsored|advertisement|ad|press release)\]|"
    r"(?:sponsored|press release|partner content)\s*:)",
    re.IGNORECASE,
)


class TheBlockRSSAdapter(PublisherRSSAdapter):
    """Use short description, UUID guid and repeated taxonomy; media/full bodies are ignored."""

    selector = "the_block_rss"
    publisher_name = "The Block"
    allowed_hosts = frozenset({"www.theblock.co", "theblock.co"})
    feed_title_pattern = r"The Block"

    def parse_item(self, node: Element, document: FetchedDocument) -> RawSourceItem | None:
        """Accept current /news/<section>/<dated-slug-id> and legacy /post/<id>/<slug>."""
        url = article_url(field(node, "link"), self.allowed_hosts)
        path = unquote(urlsplit(url).path)
        if not _ARTICLE.fullmatch(path):
            return None
        section = path.split("/")[2] if path.startswith("/news/") else "news"
        title = plain_text(field(node, "title"), 1024)
        categories = list(
            dict.fromkeys(plain_text(value, 200) for value in fields(node, "category"))
        )
        if (
            section in _PROMO_SECTIONS
            or _PROMO_TITLE.match(title)
            or any(value.casefold().replace("-", " ") in _PROMO for value in categories)
        ):
            return None
        return make_item(
            selector=self.selector,
            url=url,
            title=title,
            description=field(node, "description"),
            published=published_at(field(node, "pubDate")),
            external_id=field(node, "guid"),
            categories=categories,
            extra={"section": section, "author": plain_text(field(node, "creator"), 200)},
        )
