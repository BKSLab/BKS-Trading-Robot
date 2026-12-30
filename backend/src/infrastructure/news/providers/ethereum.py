"""Ethereum Foundation's English RSS contract, checked against the public feed."""

import re
from datetime import date
from urllib.parse import unquote, urlsplit
from xml.etree.ElementTree import Element

from src.domain.context.fetch import FetchedDocument, RawSourceItem
from src.infrastructure.news.errors import NewsFetchError
from src.infrastructure.news.publishers.base import (
    PublisherRSSAdapter,
    article_url,
    field,
    fields,
    make_item,
    plain_text,
)


class EthereumBlogRSSAdapter(PublisherRSSAdapter):
    """Keep dated foundation posts and short excerpts, never full encoded articles."""

    selector = "ethereum_blog_rss"
    publisher_name = "Ethereum Foundation Blog"
    allowed_hosts = frozenset({"blog.ethereum.org"})
    feed_title_pattern = r"Ethereum Foundation Blog"
    _ARTICLE_PATH = re.compile(r"/(?:en/)?(\d{4})/(\d{2})/(\d{2})/[\w-]+/?")
    _CATEGORIES = frozenset(
        {
            "Research & Development",
            "Protocol Announcements",
            "Security",
            "Events",
            "Ecosystem Support Program",
            "Funding Coordination",
            "Organizational",
            "Ecosystem Development",
            "Next Billion",
            "Ethereum.org",
            "Devcon",
            "Devconnect",
        }
    )
    _PROMO = re.compile(r"\b(?:sponsored|advertorial|advertisement|press release)\b", re.I)
    _AI = re.compile(
        r"\b(?:AI|LLMs?|GPT\w*|chatbots?|artificial intelligence|machine learning)\b", re.I
    )
    _CONTEXT = re.compile(
        r"\b(?:ethereum|eth|evm|eip[ -]?\d+|beacon|validator\w*|staking|rollups?|"
        r"blockchain|consensus|devcon|devconnect|snarks?|zero[ -]knowledge|"
        r"(?:execution|consensus) layer)\b",
        re.IGNORECASE,
    )

    def parse_item(self, node: Element, document: FetchedDocument) -> RawSourceItem | None:
        """Require an official dated post, known taxonomy and explicit publication date."""
        url = article_url(field(node, "link"), self.allowed_hosts)
        try:
            path = unquote(urlsplit(url).path, errors="strict")
        except UnicodeDecodeError as error:
            raise NewsFetchError("invalid_ethereum_article_path") from error
        if path in {"/", "/en", "/en/", "/feed.xml", "/en/feed.xml"} or path.startswith(
            ("/en/category/", "/category/", "/en/authors/", "/authors/", "/en/archive")
        ):
            return None
        match = self._ARTICLE_PATH.fullmatch(path)
        if match is None:
            raise NewsFetchError("invalid_ethereum_article_path")
        try:
            article_date = date(*(int(value) for value in match.groups())).isoformat()
        except ValueError as error:
            raise NewsFetchError("invalid_ethereum_article_date") from error
        title = plain_text(field(node, "title"), limit=1024)
        if not title:
            raise NewsFetchError("invalid_publisher_title")
        categories = [plain_text(value, limit=200) for value in fields(node, "category")]
        if any(self._PROMO.search(value) for value in [title, *categories]):
            return None
        if not categories or any(value not in self._CATEGORIES for value in categories):
            raise NewsFetchError("invalid_ethereum_category")
        # The actual feed exposes excerpts but no authors. Optional future author
        # fields stay optional; do not crawl articles to invent missing metadata.
        authors = list(
            dict.fromkeys(
                plain_text(value, limit=200)
                for value in [*fields(node, "creator"), *fields(node, "author")]
            )
        )[:20]
        description = plain_text(field(node, "description"), limit=1000)
        text = f"{title} {description}"
        if self._AI.search(text) is not None and self._CONTEXT.search(text) is None:
            return None
        return make_item(
            selector=self.selector,
            url=url,
            title=title,
            description=description,
            published=field(node, "pubDate") or "",
            external_id=field(node, "guid"),
            categories=categories,
            extra={"authors": authors, "article_date": article_date},
        )
