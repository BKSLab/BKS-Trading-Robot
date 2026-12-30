"""Decrypt's numeric article identities and explicitly labelled RSS exclusions."""

import re
from urllib.parse import parse_qs, urlsplit
from xml.etree.ElementTree import Element

from src.domain.context.fetch import FetchedDocument, RawSourceItem
from src.infrastructure.news.errors import NewsFetchError

from .base import PublisherRSSAdapter, article_url, field, fields, make_item, plain_text


class DecryptRSSAdapter(PublisherRSSAdapter):
    """Keep text news, excluding video-only sections and explicit promotional labels."""

    selector = "decrypt_rss"
    publisher_name = "Decrypt"
    allowed_hosts = frozenset({"decrypt.co"})
    feed_title_pattern = r"Decrypt"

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
        {"press-releases", "sponsored", "price-prediction", "price-predictions", "videos"}
    )
    _ARTICLE_PATH = re.compile(r"/([1-9][0-9]*)/[^/]+/?")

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
            raise NewsFetchError("invalid_decrypt_article_path")
        article_id = match.group(1)

        # The verified feed uses a WordPress GUID, not the article permalink.
        if guid := field(node, "guid"):
            identity = urlsplit(article_url(guid, self.allowed_hosts))
            guid_id = parse_qs(identity.query).get("p")
            if identity.path not in ("", "/") or guid_id != [article_id]:
                raise NewsFetchError("invalid_decrypt_item_identity")
        extra: dict[str, object] = {"publisher_article_id": article_id}
        if author := plain_text(field(node, "creator"), 200):
            extra["author"] = author
        return make_item(
            selector=self.selector,
            url=url,
            title=field(node, "title"),
            description=field(node, "description"),
            published=field(node, "pubDate") or "",
            external_id=f"decrypt:{article_id}",
            categories=categories,
            extra=extra,
        )
