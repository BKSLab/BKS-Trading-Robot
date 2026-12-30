"""Cointelegraph's permalink RSS identities and explicit editorial labels."""

import re
from urllib.parse import urlsplit
from xml.etree.ElementTree import Element

from src.domain.context.fetch import FetchedDocument, RawSourceItem
from src.infrastructure.news.errors import NewsFetchError

from .base import (
    PublisherRSSAdapter,
    article_url,
    field,
    fields,
    make_item,
    plain_text,
    published_at,
)


class CointelegraphRSSAdapter(PublisherRSSAdapter):
    """Parse feed excerpts; advertising and prediction labels are intentional skips."""

    selector = "cointelegraph_rss"
    publisher_name = "Cointelegraph"
    allowed_hosts = frozenset({"cointelegraph.com"})
    feed_title_pattern = r"Cointelegraph\.com News"

    _EXCLUDED_CATEGORIES = frozenset(
        {
            "sponsored",
            "sponsored content",
            "advertorial",
            "partner content",
            "press release",
            "press releases",
            "price prediction",
            "price predictions",
        }
    )
    _EXCLUDED_SECTIONS = frozenset(
        {"press-releases", "sponsored", "price-prediction", "price-predictions"}
    )
    _ARTICLE_PATH = re.compile(r"/(news|markets|magazine)/[^/]+/?")

    def parse_item(self, node: Element, document: FetchedDocument) -> RawSourceItem | None:
        url = article_url(field(node, "link"), self.allowed_hosts)
        path = urlsplit(url).path
        categories = [plain_text(value, 200) for value in fields(node, "category")]
        if (
            any(value.casefold() in self._EXCLUDED_CATEGORIES for value in categories)
            or path.strip("/").split("/", 1)[0].casefold() in self._EXCLUDED_SECTIONS
        ):
            return None
        match = self._ARTICLE_PATH.fullmatch(path)
        if match is None:
            raise NewsFetchError("invalid_cointelegraph_article_path")

        # Actual feed GUIDs are canonical permalinks; links additionally carry UTM tags.
        identity = article_url(field(node, "guid") or url, self.allowed_hosts)
        if urlsplit(identity).path.rstrip("/") != path.rstrip("/"):
            raise NewsFetchError("invalid_cointelegraph_item_identity")
        extra: dict[str, object] = {"article_section": match.group(1)}
        if author := plain_text(field(node, "creator"), 200):
            extra["author"] = author
        if updated := field(node, "updated"):
            extra["updated"] = published_at(updated)
        return make_item(
            selector=self.selector,
            url=url,
            title=field(node, "title"),
            description=field(node, "description"),
            published=field(node, "pubDate") or "",
            external_id=identity,
            categories=categories,
            extra=extra,
        )
