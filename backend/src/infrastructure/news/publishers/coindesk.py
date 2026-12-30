"""CoinDesk Arc RSS article rules verified against the bounded official feed."""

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
    r"^/(?:markets|finance|policy|tech|business|focus|coindesk-news)/"
    r"\d{4}/\d{2}/\d{2}/[^/]+/?$"
)
_PROMO = frozenset(
    {
        "sponsored",
        "sponsored content",
        "press release",
        "press releases",
        "partner content",
        "paid content",
        "advertiser content",
        "advertising",
        "thought leadership",
    }
)
_PROMO_TITLE = re.compile(
    r"^(?:\[(?:sponsored|advertisement|ad|press release)\]|"
    r"(?:sponsored|press release|partner content)\s*:)",
    re.IGNORECASE,
)


class CoinDeskRSSAdapter(PublisherRSSAdapter):
    """Keep dated editorial stories; do not retain Arc content:encoded article bodies."""

    selector = "coindesk_rss"
    publisher_name = "CoinDesk"
    allowed_hosts = frozenset({"www.coindesk.com", "coindesk.com"})
    # Verified channel title from the complete official gzip response, 2026-10-15.
    feed_title_pattern = r"CoinDesk(?:\s*:\s*Bitcoin, Ethereum, Crypto News and Price Data)?"

    def parse_item(self, node: Element, document: FetchedDocument) -> RawSourceItem | None:
        """Parse Arc guid/categories and explicit date; ignore educational/promotional routes."""
        url = article_url(field(node, "link"), self.allowed_hosts)
        path = unquote(urlsplit(url).path)
        if not _ARTICLE.fullmatch(path):
            return None
        title = plain_text(field(node, "title"), 1024)
        categories = list(
            dict.fromkeys(plain_text(value, 200) for value in fields(node, "category"))
        )
        if _PROMO_TITLE.match(title) or any(
            value.casefold().replace("-", " ") in _PROMO for value in categories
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
            extra={
                "section": path.split("/")[1],
                "author": plain_text(field(node, "creator"), 200),
            },
        )
