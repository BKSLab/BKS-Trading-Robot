"""Approved source parsers behind the shared bounded, SSRF-pinned fetcher."""

from collections.abc import Mapping
from datetime import datetime

import httpx
from pydantic import ValidationError

from src.domain.context import ContextSource
from src.domain.context.fetch import FetchBatch
from src.infrastructure.news.adapters import (
    HTMLAdapter,
    ICSAdapter,
    JSONAPIAdapter,
    RSSAdapter,
    _JSONOptions,
)
from src.infrastructure.news.client import NewsFetcher
from src.infrastructure.news.credentials import CredentialProvider
from src.infrastructure.news.errors import NewsFetchError
from src.infrastructure.news.fomc import FOMCCalendarExtractor
from src.infrastructure.news.providers.alternative import AlternativeFearGreedAdapter
from src.infrastructure.news.providers.bls import BLSCalendarAdapter
from src.infrastructure.news.providers.bybit import BybitAnnouncementsAdapter
from src.infrastructure.news.providers.coingecko import CoinGeckoMarketsAdapter
from src.infrastructure.news.providers.ethereum import EthereumBlogRSSAdapter
from src.infrastructure.news.providers.fred import FREDObservationsAdapter
from src.infrastructure.news.providers.gdelt import GDELTDocAdapter
from src.infrastructure.news.providers.sec import SECSubmissionsAdapter
from src.infrastructure.news.publishers.coindesk import CoinDeskRSSAdapter
from src.infrastructure.news.publishers.cointelegraph import CointelegraphRSSAdapter
from src.infrastructure.news.publishers.decrypt import DecryptRSSAdapter
from src.infrastructure.news.publishers.forklog import ForkLogRSSAdapter
from src.infrastructure.news.publishers.the_block import TheBlockRSSAdapter
from src.services.ports.context import SourceAdapter


class SourceAdapterRegistry:
    """A DB selector chooses installed parsers; arbitrary HTML/code is never loaded.

    Rows without a selector keep the T4.2 generic format contracts. New RSS,
    JSON and ICS sources need only a registry row, not a change to this class.
    """

    def __init__(
        self,
        fetcher: NewsFetcher,
        *,
        credential_provider: CredentialProvider | None = None,
    ) -> None:
        self._generic: dict[str, SourceAdapter] = {
            "rss": RSSAdapter(fetcher),
            "json_api": JSONAPIAdapter(fetcher),
            "ics": ICSAdapter(fetcher),
        }
        self._specific: dict[str, tuple[str, str, SourceAdapter]] = {
            "bybit_announcements": (
                "json_api",
                "api.bybit.com",
                BybitAnnouncementsAdapter(fetcher),
            ),
            "fomc_calendar": (
                "html",
                "www.federalreserve.gov",
                HTMLAdapter(
                    fetcher,
                    FOMCCalendarExtractor(),
                    allowed_hosts=frozenset({"www.federalreserve.gov"}),
                ),
            ),
            "bls_ics": ("ics", "www.bls.gov", BLSCalendarAdapter(fetcher)),
            "alternative_fng": (
                "json_api",
                "api.alternative.me",
                AlternativeFearGreedAdapter(fetcher),
            ),
            "coingecko_markets": (
                "json_api",
                "api.coingecko.com",
                CoinGeckoMarketsAdapter(fetcher, credential_provider=credential_provider),
            ),
            "gdelt_doc": ("json_api", "api.gdeltproject.org", GDELTDocAdapter(fetcher)),
            "fred_observations": (
                "json_api",
                "api.stlouisfed.org",
                FREDObservationsAdapter(fetcher),
            ),
            "ethereum_blog_rss": ("rss", "blog.ethereum.org", EthereumBlogRSSAdapter(fetcher)),
            "sec_submissions": ("json_api", "data.sec.gov", SECSubmissionsAdapter(fetcher)),
            "coindesk_rss": ("rss", "www.coindesk.com", CoinDeskRSSAdapter(fetcher)),
            "the_block_rss": ("rss", "www.theblock.co", TheBlockRSSAdapter(fetcher)),
            "cointelegraph_rss": ("rss", "cointelegraph.com", CointelegraphRSSAdapter(fetcher)),
            "decrypt_rss": ("rss", "decrypt.co", DecryptRSSAdapter(fetcher)),
            "forklog_rss": ("rss", "forklog.com", ForkLogRSSAdapter(fetcher)),
        }

    def adapters_by_kind(self) -> Mapping[str, SourceAdapter]:
        """Compatible with the ingestion worker's existing mapping boundary."""
        return dict.fromkeys(("rss", "json_api", "ics", "html"), self)

    async def fetch(self, source: ContextSource, since: datetime | None = None) -> FetchBatch:
        """Select a parser without interpreting scripts or arbitrary secret references."""
        adapter, configured = self._resolve(source)
        return await adapter.fetch(configured, since)

    def validate_config(self, source: ContextSource) -> None:
        """Validate an installed parser configuration without resolving DNS or fetching."""
        self._resolve(source)

    def _resolve(self, source: ContextSource) -> tuple[SourceAdapter, ContextSource]:
        try:
            url = httpx.URL(source.url)
        except httpx.InvalidURL as error:
            raise NewsFetchError("unsafe_url") from error
        forbidden_query = {
            "api_key",
            "apikey",
            "x_cg_demo_api_key",
            "x_cg_pro_api_key",
            "access_token",
            "token",
        }
        if any(key.lower() in forbidden_query for key in url.params):
            raise NewsFetchError("query_credential_forbidden")
        selector = source.parser_config.get("adapter")
        if selector is None:
            if source.credential_ref is not None:
                raise NewsFetchError("credential_transport_not_approved")
            adapter = self._generic.get(source.kind)
            if adapter is None:
                raise NewsFetchError("adapter_unavailable")
            try:
                if source.kind == "json_api":
                    _JSONOptions.model_validate(source.parser_config)
                elif source.parser_config:
                    raise NewsFetchError("invalid_parser_config")
            except ValidationError as error:
                raise NewsFetchError("invalid_parser_config") from error
            return adapter, source
        if not isinstance(selector, str) or selector not in self._specific:
            raise NewsFetchError("adapter_unavailable")
        if set(source.parser_config) != {"adapter"}:
            raise NewsFetchError("invalid_parser_config")
        kind, host, adapter = self._specific[selector]
        if source.kind != kind:
            raise NewsFetchError("adapter_kind_mismatch")
        if url.scheme != "https" or url.host != host or url.port not in (None, 443) or url.userinfo:
            raise NewsFetchError("source_origin_not_approved")
        if source.credential_ref is not None and selector not in (
            "coingecko_markets",
            "fred_observations",
        ):
            raise NewsFetchError("credential_transport_not_approved")
        clean = source.model_copy(update={"parser_config": {}})
        return adapter, clean
