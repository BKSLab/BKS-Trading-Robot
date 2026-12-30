"""Verified public defaults and explicitly optional installed source profiles."""

from src.domain.context import ContextSource

_OPTIONAL_REASONS = {
    "bls_ics": "access-unavailable",
    "coingecko_markets": "needs-credentials",
    "gdelt_doc": "access-unavailable",
    "fred_observations": "needs-credentials",
    "sec_submissions": "needs-configuration",
}


def source_catalog(*, include_optional: bool = False) -> tuple[ContextSource, ...]:
    """Default to usable public sources; retain other parsers for explicit setup/checks.

    Availability describes the verified deployment, not permanent publisher status.
    Fresh models protect the catalog against caller/ORM mutation.
    """
    sources = (
        ContextSource(
            name="Bybit announcements",
            kind="json_api",
            priority="P0",
            url="https://api.bybit.com/v5/announcements/index?locale=en-US&limit=20",
            poll_interval_seconds=600,
            max_items_per_poll=20,
            tags=["exchange_operational"],
            parser_config={"adapter": "bybit_announcements"},
        ),
        ContextSource(
            name="Federal Reserve FOMC calendar",
            kind="html",
            priority="P0",
            url="https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm",
            poll_interval_seconds=43200,
            max_items_per_poll=100,
            tags=["macro_scheduled"],
            parser_config={"adapter": "fomc_calendar"},
        ),
        ContextSource(
            name="BLS release calendar",
            kind="ics",
            priority="P0",
            url="https://www.bls.gov/schedule/news_release/bls.ics",
            poll_interval_seconds=43200,
            max_items_per_poll=500,
            tags=["macro_scheduled"],
            parser_config={"adapter": "bls_ics"},
        ),
        ContextSource(
            name="Alternative.me Fear & Greed",
            kind="json_api",
            priority="P1",
            url="https://api.alternative.me/fng/?limit=2",
            poll_interval_seconds=86400,
            max_items_per_poll=2,
            tags=["market_breadth", "sentiment"],
            parser_config={"adapter": "alternative_fng"},
        ),
        ContextSource(
            name="CoinGecko Demo API",
            kind="json_api",
            priority="P1",
            url="https://api.coingecko.com/api/v3/coins/markets?vs_currency=usd&ids=bitcoin%2Cethereum&per_page=2&page=1",
            poll_interval_seconds=3600,
            max_items_per_poll=2,
            tags=["market_breadth"],
            credential_ref="COINGECKO_DEMO_API_KEY",
            parser_config={"adapter": "coingecko_markets"},
        ),
        ContextSource(
            name="GDELT DOC 2.0",
            kind="json_api",
            priority="P1",
            url="https://api.gdeltproject.org/api/v2/doc/doc?query=(bitcoin%20OR%20ethereum)&mode=artlist&format=json&maxrecords=25&timespan=1h&sort=datedesc",
            poll_interval_seconds=1800,
            max_items_per_poll=25,
            tags=["general_news"],
            symbol_scope=["BTCUSDT", "ETHUSDT"],
            parser_config={"adapter": "gdelt_doc"},
        ),
        ContextSource(
            name="FRED",
            kind="json_api",
            priority="P2",
            url="https://api.stlouisfed.org/fred/series/observations?series_id=FEDFUNDS&file_type=json&sort_order=desc&limit=2",
            poll_interval_seconds=86400,
            max_items_per_poll=2,
            tags=["macro_published"],
            credential_ref="FRED_API_KEY",
            parser_config={"adapter": "fred_observations"},
        ),
        ContextSource(
            name="Ethereum Foundation blog",
            kind="rss",
            priority="P2",
            url="https://blog.ethereum.org/feed.xml",
            poll_interval_seconds=10800,
            max_items_per_poll=1000,
            tags=["protocol"],
            symbol_scope=["ETHUSDT"],
            parser_config={"adapter": "ethereum_blog_rss"},
        ),
        ContextSource(
            name="SEC EDGAR",
            kind="json_api",
            priority="P2",
            url="https://data.sec.gov/submissions/CIK0000320193.json",
            poll_interval_seconds=21600,
            max_items_per_poll=20,
            tags=["regulation", "etf_institutional"],
            parser_config={"adapter": "sec_submissions"},
        ),
        ContextSource(
            name="CoinDesk",
            kind="rss",
            priority="P1",
            url="https://www.coindesk.com/arc/outboundfeeds/rss/",
            poll_interval_seconds=600,
            max_items_per_poll=50,
            tags=["general_news"],
            symbol_scope=["BTCUSDT", "ETHUSDT"],
            parser_config={"adapter": "coindesk_rss"},
        ),
        ContextSource(
            name="The Block",
            kind="rss",
            priority="P1",
            url="https://www.theblock.co/rss.xml",
            poll_interval_seconds=600,
            max_items_per_poll=50,
            tags=["general_news"],
            symbol_scope=["BTCUSDT", "ETHUSDT"],
            parser_config={"adapter": "the_block_rss"},
        ),
        ContextSource(
            name="Cointelegraph",
            kind="rss",
            priority="P1",
            url="https://cointelegraph.com/rss",
            poll_interval_seconds=600,
            max_items_per_poll=50,
            tags=["general_news"],
            symbol_scope=["BTCUSDT", "ETHUSDT"],
            parser_config={"adapter": "cointelegraph_rss"},
        ),
        ContextSource(
            name="Decrypt",
            kind="rss",
            priority="P1",
            url="https://decrypt.co/feed",
            poll_interval_seconds=900,
            max_items_per_poll=50,
            tags=["general_news"],
            symbol_scope=["BTCUSDT", "ETHUSDT"],
            parser_config={"adapter": "decrypt_rss"},
        ),
        ContextSource(
            name="ForkLog",
            kind="rss",
            priority="P1",
            language="ru",
            url="https://forklog.com/feed",
            poll_interval_seconds=900,
            max_items_per_poll=50,
            tags=["general_news"],
            symbol_scope=["BTCUSDT", "ETHUSDT"],
            parser_config={"adapter": "forklog_rss"},
        ),
    )
    result = []
    for source in sources:
        reason = _OPTIONAL_REASONS.get(source.parser_config["adapter"])
        if reason is None:
            result.append(source)
        elif include_optional:
            result.append(source.model_copy(update={"tags": [*source.tags, "optional", reason]}))
    return tuple(result)
