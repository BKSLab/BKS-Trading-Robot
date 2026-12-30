"""ForkLog news excerpts with explicit crypto relevance, excluding promotional feeds."""

import re
from urllib.parse import parse_qs, urlsplit
from xml.etree.ElementTree import Element

from src.domain.context.fetch import FetchedDocument, RawSourceItem
from src.infrastructure.news.errors import NewsFetchError

from .base import PublisherRSSAdapter, article_url, field, fields, make_item, plain_text


class ForkLogRSSAdapter(PublisherRSSAdapter):
    """Parse the Russian WordPress news contract without retaining encoded articles."""

    selector = "forklog_rss"
    publisher_name = "ForkLog"
    allowed_hosts = frozenset({"forklog.com", "www.forklog.com"})
    feed_title_pattern = r"ForkLog(?:\s*[:|—–-]\s*[^\n]{1,200})?"
    _ARTICLE_PATH = re.compile(r"/news/(?:ai/)?[a-z0-9]+(?:-[a-z0-9]+)*/?", re.IGNORECASE)
    _BRIEF_PATH = re.compile(r"/[a-z0-9]+(?:-[a-z0-9]+)*/?", re.IGNORECASE)
    _NOISE_CATEGORY = re.compile(
        r"(?:реклам\w*|промо\w*|спецпроект\w*|партн[её]р\w*|пресс[ -]?релиз\w*|"
        r"крипториум|лонгриды|corporates|sponsored|press releases?|advertorials?)",
        re.IGNORECASE,
    )
    _PROMO_TITLE = re.compile(r"^\s*(?:\[(?:реклама|промо|sponsored)\]|реклама\s*:)", re.I)
    _CRYPTO = re.compile(
        r"\b(?:битко[ий]н\w*|крипто\w*|блокчейн\w*|эфириум\w*|стейбл[к]?о[ий]н\w*|"
        r"альтко[ий]н\w*|токенизац\w*|bitcoin|ethereum|blockchain|stablecoins?|altcoins?|"
        r"btc|eth|usdt|usdc|defi|web3|nft|binance|bybit|coinbase|tether|solana|hyperliquid|"
        r"metamask)\b",
        re.IGNORECASE,
    )
    _SUMMARY_FOOTER = re.compile(
        r"\s*(?:Читать\s+(?:далее|полностью|дальше)|Read\s+more|The post\s+).*$",
        re.IGNORECASE,
    )

    def parse_item(self, node: Element, document: FetchedDocument) -> RawSourceItem | None:
        """Keep short crypto-news facts; missing identities/dates fail explicitly."""
        url = article_url(field(node, "link"), self.allowed_hosts)
        title = plain_text(field(node, "title"), limit=1024)
        if not title:
            raise NewsFetchError("invalid_publisher_title")
        categories = [plain_text(value, limit=200) for value in fields(node, "category")]
        if any(self._NOISE_CATEGORY.search(value) for value in categories):
            return None
        if self._PROMO_TITLE.search(title):
            return None
        path = urlsplit(url).path
        if path in {"/", "/news", "/news/", "/feed", "/feed/"} or path.startswith(
            ("/tag/", "/category/", "/author/", "/wp-content/")
        ):
            return None
        # The verified feed also has root-level OneLiners, identified by both
        # the explicit category and a publisher WordPress numeric GUID.
        brief = self._BRIEF_PATH.fullmatch(path) is not None and any(
            value.casefold() == "oneliners" for value in categories
        )
        if self._ARTICLE_PATH.fullmatch(path) is None and not brief:
            raise NewsFetchError("invalid_forklog_article_path")
        identity = field(node, "guid")
        if brief:
            identity = article_url(identity, self.allowed_hosts)
            guid = urlsplit(identity)
            values = parse_qs(guid.query, keep_blank_values=True).get("p", [])
            if (
                guid.path not in ("", "/")
                or len(values) != 1
                or re.fullmatch(r"[1-9][0-9]*", values[0]) is None
            ):
                raise NewsFetchError("invalid_forklog_item_identity")
        # WordPress content:encoded can contain an entire article. Never use it
        # as a fallback for an absent excerpt or for relevance classification.
        description = self._SUMMARY_FOOTER.sub(
            "", plain_text(field(node, "description"), limit=1000)
        ).strip()
        if self._CRYPTO.search(" ".join([title, description, *categories])) is None:
            return None
        return make_item(
            selector=self.selector,
            url=url,
            title=title,
            description=description,
            published=field(node, "pubDate") or "",
            external_id=identity,
            categories=categories,
        )
