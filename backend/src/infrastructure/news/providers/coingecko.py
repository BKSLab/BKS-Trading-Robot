"""Strict Bitcoin/Ethereum market context from the origin-bound CoinGecko Demo API."""

from decimal import Decimal, InvalidOperation
from typing import Any, ClassVar

import httpx

from src.domain.context import ContextSource
from src.domain.context.fetch import FetchBatch, FetchedDocument, RawSourceItem
from src.domain.context.normalization import clean_text
from src.infrastructure.news.client import NewsFetcher
from src.infrastructure.news.credentials import CredentialProvider, OriginCredential
from src.infrastructure.news.errors import NewsFetchError
from src.infrastructure.news.publishers.base import plain_text, published_at

from .base import SourceJSONAdapter


def _metric(value: Any) -> str:
    """CoinGecko documents JSON numbers, with null explicitly unavailable."""
    try:
        if isinstance(value, bool) or not isinstance(value, int | float | Decimal):
            raise ValueError("Invalid metric")
        number = Decimal(str(value))
        if not number.is_finite() or number < 0:
            raise ValueError("Invalid metric")
        return str(number)
    except (ValueError, InvalidOperation, OverflowError) as error:
        raise NewsFetchError("invalid_source_payload") from error


class CoinGeckoMarketsAdapter(SourceJSONAdapter):
    """Keep supported asset facts, excluding arbitrary API extensions from persistence."""

    selector = "coingecko_markets"
    allowed_hosts = frozenset({"api.coingecko.com"})
    _ASSETS: ClassVar = {"bitcoin": "btc", "ethereum": "eth"}

    def __init__(
        self, fetcher: NewsFetcher, credential_provider: CredentialProvider | None = None
    ) -> None:
        super().__init__(fetcher)
        self._credential_provider = credential_provider

    def credential(self, source: ContextSource) -> OriginCredential:
        try:
            url = httpx.URL(source.url)
        except httpx.InvalidURL as error:
            raise NewsFetchError("credential_origin_not_approved") from error
        OriginCredential.check_origin(url)
        secret = (
            self._credential_provider.resolve(source.credential_ref)
            if self._credential_provider is not None and source.credential_ref
            else None
        )
        if secret is None:
            raise NewsFetchError("credential_unavailable")
        credential = OriginCredential(secret)
        # Reject query credentials and invalid header bytes before the transport/DNS boundary.
        credential.headers(url)
        return credential

    def parse_payload(
        self, payload: Any, document: FetchedDocument, source: ContextSource
    ) -> FetchBatch:
        if not isinstance(payload, list):
            raise NewsFetchError("invalid_source_payload")
        items: list[RawSourceItem] = []
        seen: set[str] = set()
        invalid = False
        for record in payload:
            try:
                item = self._asset(record)
            except NewsFetchError:
                invalid = True
                continue
            if item.external_id not in seen:
                items.append(item)
                assert item.external_id is not None
                seen.add(item.external_id)
        if payload and not items:
            raise NewsFetchError("invalid_source_payload")
        return self._batch(document, source, items, partial=invalid)

    def _asset(self, record: Any) -> RawSourceItem:
        if not isinstance(record, dict):
            raise NewsFetchError("invalid_source_payload")
        asset_id = record.get("id")
        if not isinstance(asset_id, str) or asset_id not in self._ASSETS:
            raise NewsFetchError("unsupported_coingecko_asset")
        symbol = record.get("symbol")
        if not isinstance(symbol, str) or symbol != self._ASSETS[asset_id]:
            raise NewsFetchError("invalid_source_payload")
        name = record.get("name")
        if not isinstance(name, str) or not (clean_name := clean_text(plain_text(name, 200), 200)):
            raise NewsFetchError("invalid_source_payload")
        updated = record.get("last_updated")
        if not isinstance(updated, str):
            raise NewsFetchError("invalid_source_payload")
        data = {
            "provider": self.selector,
            "parser_version": "1",
            "id": asset_id,
            "symbol": symbol,
            "name": clean_name,
            "last_updated": published_at(updated),
            **{
                key: _metric(record.get(key))
                for key in ("current_price", "market_cap", "total_volume")
            },
        }
        return RawSourceItem(
            source_url=f"https://www.coingecko.com/en/coins/{asset_id}",
            external_id=asset_id,
            title=clean_name,
            data=data,
        )
