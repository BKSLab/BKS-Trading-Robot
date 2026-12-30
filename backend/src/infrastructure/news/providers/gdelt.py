"""GDELT DOC article identities and provider observation time, without publisher dates."""

import re
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urlsplit

from src.domain.context import ContextSource
from src.domain.context.fetch import FetchBatch, FetchedDocument, RawSourceItem
from src.infrastructure.news.errors import NewsFetchError
from src.infrastructure.news.providers.base import SourceJSONAdapter, public_article_url
from src.infrastructure.news.publishers.base import plain_text

_PROMO = re.compile(
    r"^(?:\[(?:sponsored|advertisement|ad|press release)\]|"
    r"(?:sponsored|press release|partner content)\s*:)",
    re.I,
)


class GDELTDocAdapter(SourceJSONAdapter):
    """ArticleList metadata only; no URL, mobile variant or social image is downloaded."""

    selector = "gdelt_doc"
    allowed_hosts = frozenset({"api.gdeltproject.org"})

    def parse_payload(
        self, payload: Any, document: FetchedDocument, source: ContextSource
    ) -> FetchBatch:
        """Keep a bounded validated article array, never translate seendate into publication."""
        if not isinstance(payload, dict) or not isinstance(payload.get("articles"), list):
            raise NewsFetchError("invalid_source_payload")
        if payload.get("error"):
            raise NewsFetchError("gdelt_api_error")
        items, seen, invalid = [], set(), 0
        for record in payload["articles"]:
            try:
                item = self._item(record, document)
                if item is not None and item.source_url not in seen:
                    items.append(item)
                    seen.add(item.source_url)
            except NewsFetchError:
                invalid += 1
        if invalid and not items:
            raise NewsFetchError("gdelt_items_invalid")
        return self._batch(document, source, items, partial=invalid > 0)

    def _item(self, record: Any, document: FetchedDocument) -> RawSourceItem | None:
        if not isinstance(record, dict) or not all(
            isinstance(record.get(key), str) for key in ("url", "title", "domain", "seendate")
        ):
            raise NewsFetchError("invalid_gdelt_item")
        url = public_article_url(record["url"])
        title = plain_text(record["title"], 1024)
        if not title:
            raise NewsFetchError("invalid_gdelt_title")
        domain = record["domain"].lower().rstrip(".")
        if any(char in domain for char in "/:@?#") or not domain:
            raise NewsFetchError("invalid_gdelt_domain")
        domain = urlsplit(public_article_url("https://" + domain)).hostname or ""
        host = urlsplit(url).hostname or ""
        domain, host = domain.removeprefix("www."), host.removeprefix("www.")
        if host != domain and not host.endswith("." + domain):
            raise NewsFetchError("gdelt_domain_mismatch")
        seen = record["seendate"]
        if not re.fullmatch(r"\d{8}T\d{6}Z", seen):
            raise NewsFetchError("invalid_gdelt_seen_date")
        try:
            instant = datetime.strptime(seen, "%Y%m%dT%H%M%SZ").replace(tzinfo=UTC)
        except ValueError as error:
            raise NewsFetchError("invalid_gdelt_seen_date") from error
        if instant > document.fetched_at:
            raise NewsFetchError("invalid_gdelt_seen_date")
        metadata: dict[str, object] = {
            "provider": self.selector,
            "parser_version": "1",
            "domain": domain,
            "seendate": seen,
            "source_seen_at": instant.isoformat(),
            "event_type": "general_news",
        }
        for key in ("language", "sourcecountry"):
            value = record.get(key)
            if value is not None:
                if not isinstance(value, str):
                    raise NewsFetchError("invalid_gdelt_item")
                metadata[key] = plain_text(value, 200)
        if _PROMO.match(title):
            return None
        return RawSourceItem(
            source_url=url,
            external_id=url,
            title=title,
            description=None,
            data=metadata,
        )
