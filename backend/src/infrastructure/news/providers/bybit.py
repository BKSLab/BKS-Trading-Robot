"""Bybit public announcement schema, identities and conservative spot relevance."""

import re
from datetime import datetime
from typing import Any
from urllib.parse import unquote, urlsplit

from src.domain.context import ContextSource
from src.domain.context.fetch import FetchBatch, FetchedDocument, RawSourceItem
from src.infrastructure.news.errors import NewsFetchError
from src.infrastructure.news.providers.base import SourceJSONAdapter, epoch_timestamp
from src.infrastructure.news.publishers.base import article_url, plain_text

_TYPES = frozenset(
    {
        "new_crypto",
        "latest_bybit_news",
        "delistings",
        "latest_activities",
        "product_updates",
        "maintenance_updates",
        "new_fiat_listings",
        "other",
    }
)
_ARTICLE = re.compile(r"^/[a-z]{2}-[A-Z]{2}/article/[^/]+-((?:blt|art)[a-zA-Z0-9]+)/?$")
_ASSETS = re.compile(r"\b(?:bitcoin|ethereum|BTC(?:[/_-]?USDT)?|ETH(?:[/_-]?USDT)?)\b", re.I)
_PROMO = re.compile(
    r"\b(?:airdrop|giveaway|prize\s+pool|cashback|rewards?|bonus|referral|campaign|"
    r"sponsored|trading\s+(?:competition|challenge)|(?:trade|deposit)\s+to\s+(?:earn|win))\b",
    re.I,
)
_NON_SPOT = re.compile(
    r"\b(?:perpetuals?|futures|options|margin|loans?|lending|collateral|card|NFT|Web3|TradFi|MT5)\b",
    re.I,
)
_SERVICE_TARGET = re.compile(r"\b(?:deposits?|withdrawals?|spot\s+trading|orders?|API)\b", re.I)
_SERVICE_ACTION = re.compile(
    r"\b(?:suspend(?:ed|ing)?|suspension|resume[ds]?|resumption|halt(?:ed)?|"
    r"unavailable|outage|interruption|discontinued|delist(?:ing|ed)?)\b",
    re.I,
)
_SYSTEM_CHANGE = re.compile(
    r"\b(?:system\s+(?:maintenance|upgrade)|(?:spot\s+)?trading\s+(?:rules?|limits?)|"
    r"(?:tick|lot)\s+size|order\s+(?:size|price)\s+limits?|spot\s+(?:fee|fees))\b",
    re.I,
)


class BybitAnnouncementsAdapter(SourceJSONAdapter):
    """The type label alone never establishes an outage or criticality."""

    selector = "bybit_announcements"
    allowed_hosts = frozenset({"api.bybit.com"})

    def parse_payload(
        self, payload: Any, document: FetchedDocument, source: ContextSource
    ) -> FetchBatch:
        """Reject API errors and malformed records; intentional relevance filters are not errors."""
        if (
            not isinstance(payload, dict)
            or type(payload.get("retCode")) is not int
            or payload["retCode"] != 0
        ):
            raise NewsFetchError("bybit_api_error")
        result = payload.get("result")
        if not isinstance(result, dict) or not isinstance(result.get("list"), list):
            raise NewsFetchError("invalid_source_payload")
        items, seen, invalid = [], set(), 0
        for record in result["list"]:
            try:
                item = self._item(record, document)
                if item is not None and item.source_url not in seen:
                    items.append(item)
                    seen.add(item.source_url)
            except NewsFetchError:
                invalid += 1
        if invalid and not items:
            raise NewsFetchError("bybit_items_invalid")
        return self._batch(document, source, items, partial=invalid > 0)

    def _item(self, record: Any, document: FetchedDocument) -> RawSourceItem | None:
        if not isinstance(record, dict):
            raise NewsFetchError("invalid_bybit_item")
        if not all(isinstance(record.get(key), str) for key in ("title", "description", "url")):
            raise NewsFetchError("invalid_bybit_item")
        title, description = plain_text(record["title"], 1024), plain_text(record["description"])
        category, tags = record.get("type"), record.get("tags")
        if (
            not title
            or not isinstance(category, dict)
            or not isinstance(category.get("key"), str)
            or category["key"] not in _TYPES
            or not isinstance(category.get("title"), str)
            or not category["title"].strip()
            or not isinstance(tags, list)
            or any(not isinstance(tag, str) for tag in tags)
        ):
            raise NewsFetchError("invalid_bybit_item")
        url = article_url(record["url"], frozenset({"announcements.bybit.com"}))
        identity = _ARTICLE.fullmatch(unquote(urlsplit(url).path))
        if identity is None:
            raise NewsFetchError("invalid_bybit_article_url")
        published = epoch_timestamp(record.get("publishTime"))
        instant = datetime.fromisoformat(published)
        if instant.year < 2000 or instant > document.fetched_at:
            raise NewsFetchError("invalid_bybit_publication_time")
        category_key = category["key"]
        relevant_asset = bool(_ASSETS.search(title))
        promo = bool(_PROMO.search(title)) or category_key == "latest_activities"
        service_impact = bool(_SERVICE_TARGET.search(title) and _SERVICE_ACTION.search(title))
        spot_delisting = (
            category_key == "delistings"
            and relevant_asset
            and any(tag.casefold() == "spot" for tag in tags)
            and not _NON_SPOT.search(title)
        )
        operational = (
            service_impact or spot_delisting or (not promo and bool(_SYSTEM_CHANGE.search(title)))
        )
        if promo and not service_impact:
            return None
        if category_key in {"new_crypto", "new_fiat_listings", "delistings"} and not relevant_asset:
            return None
        if not relevant_asset and _NON_SPOT.search(title) and not operational:
            return None
        if category_key in {"product_updates", "other"} and not relevant_asset and not operational:
            return None
        clean_tags = list(dict.fromkeys(plain_text(tag, 200) for tag in tags[:50]))
        return RawSourceItem(
            source_url=url,
            external_id=identity[1],
            title=title,
            description=description,
            data={
                "provider": self.selector,
                "parser_version": "1",
                "publishTime": record["publishTime"],
                "published": published,
                "event_type": "exchange_operational" if operational else "market_news",
                "type": {"key": category_key, "title": plain_text(category["title"], 200)},
                "tags": clean_tags,
                "categories": [category_key, *clean_tags],
            },
        )
