"""Pure bounded text/URL/time/metric normalization of untrusted source fields."""

import hashlib
import re
import unicodedata
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from email.utils import parsedate_to_datetime
from html.parser import HTMLParser
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from src.domain.context.models import (
    ContextEvent,
    ContextEventEvidence,
    ContextMetricSample,
    ContextRawItem,
    ContextSource,
)
from src.domain.context.pipeline import NormalizedItem


class NormalizationError(ValueError):
    """Safe stable error code, without source text or URLs."""


class _Text(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.parts: list[str] = []
        self.hidden: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag in {"script", "style", "iframe", "object", "svg", "template"}:
            self.hidden.append(tag)
        if not self.hidden:
            self.parts.append(" ")

    def handle_endtag(self, tag: str) -> None:
        if self.hidden and self.hidden[-1] == tag:
            self.hidden.pop()
        if not self.hidden:
            self.parts.append(" ")

    def handle_data(self, data: str) -> None:
        if not self.hidden:
            self.parts.append(data)


def clean_text(value: str | None, limit: int = 2000) -> str:
    """Remove executable/non-visible markup and PostgreSQL-invalid controls."""
    parser = _Text()
    parser.feed((value or "")[:131_072])
    parser.close()
    text = unicodedata.normalize("NFKC", "".join(parser.parts))
    text = "".join(c for c in text if not unicodedata.category(c).startswith("C") or c.isspace())
    return " ".join(text.split())[:limit]


def canonical_url(value: str) -> str:
    """Canonical HTTP identity; tracking removed, semantic query values retained."""
    try:
        parts = urlsplit(value)
        if parts.scheme.lower() not in {"http", "https"} or not parts.hostname or parts.username:
            raise NormalizationError("invalid_evidence_url")
        host = parts.hostname.encode("idna").decode().lower().rstrip(".")
        if ":" in host:
            host = f"[{host}]"
        port = parts.port
        if port is not None and port != {"https": 443, "http": 80}[parts.scheme.lower()]:
            host += f":{port}"
        query = [
            (k, v)
            for k, v in parse_qsl(parts.query, keep_blank_values=True)
            if not k.lower().startswith("utm_")
            and k.lower()
            not in {
                "fbclid",
                "gclid",
                "dclid",
                "msclkid",
                "mc_cid",
                "mc_eid",
            }
        ]
        return urlunsplit(
            (parts.scheme.lower(), host, parts.path or "/", urlencode(sorted(query)), "")
        )
    except (ValueError, UnicodeError) as error:
        raise NormalizationError("invalid_evidence_url") from error


def fingerprint(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()


def parse_timestamp(value: Any) -> datetime | None:
    """Accept explicit timezone or epoch; never guess a floating timezone."""
    if value is None or value == "":
        return None
    try:
        if isinstance(value, datetime):
            result = value
        elif isinstance(value, int | Decimal) or (isinstance(value, str) and value.isdigit()):
            epoch = Decimal(str(value))
            if epoch > Decimal("100000000000"):
                epoch /= 1000
            seconds = int(epoch)
            result = datetime.fromtimestamp(seconds, UTC).replace(
                microsecond=int((epoch - seconds) * 1_000_000)
            )
        else:
            try:
                result = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
            except ValueError:
                result = parsedate_to_datetime(str(value))
        if result.tzinfo is None or result.utcoffset() is None:
            raise NormalizationError("ambiguous_timestamp")
        return result.astimezone(UTC)
    except (ValueError, TypeError, OverflowError, OSError, InvalidOperation) as error:
        raise NormalizationError("invalid_timestamp") from error


def _calendar(payload: dict[str, Any]) -> tuple[datetime | None, datetime | None, bool]:
    raw = payload.get("ical")
    if not isinstance(raw, str):
        return parse_timestamp(payload.get("event_time")), None, False
    event_time, published, cancelled = None, None, False
    for line in raw.splitlines():
        key, _, value = line.partition(":")
        base = key.split(";", 1)[0].upper()
        if base in {"DTSTAMP", "LAST-MODIFIED"} and value.endswith("Z"):
            published = datetime.strptime(value, "%Y%m%dT%H%M%SZ").replace(tzinfo=UTC)
        if base == "STATUS" and value.upper() == "CANCELLED":
            cancelled = True
        date_only = any(p.upper() == "VALUE=DATE" for p in key.split(";")[1:])
        if base != "DTSTART" or date_only or len(value) == 8:
            continue
        if value.endswith("Z"):
            event_time = datetime.strptime(value, "%Y%m%dT%H%M%SZ").replace(tzinfo=UTC)
        else:
            tzid = next(
                (p[5:].strip('"') for p in key.split(";") if p.upper().startswith("TZID=")), None
            )
            if tzid is not None:
                try:
                    zone = ZoneInfo("America/New_York" if tzid == "US-Eastern" else tzid)
                except ZoneInfoNotFoundError as error:
                    raise NormalizationError("unknown_calendar_timezone") from error
                # RFC5545 ambiguous local time refers to the first occurrence.
                event_time = (
                    datetime.strptime(value, "%Y%m%dT%H%M%S")
                    .replace(tzinfo=zone, fold=0)
                    .astimezone(UTC)
                )
    return event_time, published, cancelled


def _symbols(text: str) -> list[str]:
    symbols = []
    if re.search(r"\bbitcoin\b|\bBTC(?:[/\-]?USDT)?\b|\$BTC\b", text, re.I):
        symbols.append("BTCUSDT")
    if re.search(
        r"\bethereum\b|\bether\b|\$ETH\b|\bETH[/\-]?USDT\b|"
        r"\bETH\b(?=\s+(?:token|coin|spot|network|trading|pair)\b)",
        text,
        re.I,
    ):
        symbols.append("ETHUSDT")
    return symbols


def normalize_item(raw: ContextRawItem, source: ContextSource) -> NormalizedItem:
    """Normalize one immutable observation, preserving source and observed time."""
    if raw.id is None:
        raise NormalizationError("missing_raw_identity")
    payload = raw.parser_payload
    selector = source.parser_config.get("adapter")
    url = canonical_url(raw.source_url)
    title = clean_text(raw.title, 1024)
    summary = clean_text(raw.description)
    language = (
        source.language if re.fullmatch(r"[a-z]{2}(?:-[A-Z]{2})?", source.language) else "und"
    )
    if re.search("[А-Яа-яЁё]", title + summary):
        language = "ru"
    publication_fields = (
        ("publisher_published_at",)
        if selector == "gdelt_doc"
        else ("published",)
        if selector == "bybit_announcements" and payload.get("provider") == selector
        else ("published_at", "publishTime", "dateTimestamp", "pubDate", "published", "seendate")
    )
    published = next(
        (
            parse_timestamp(payload[key])
            for key in publication_fields
            if payload.get(key) is not None
        ),
        None,
    )
    metrics = []
    metric_fields: list[tuple[str, str, str]] = []
    if selector == "alternative_fng":
        metric_fields = [("fear_greed_index", "value", "index")]
        published = published or parse_timestamp(payload.get("timestamp"))
    elif selector == "coingecko_markets":
        asset = {"bitcoin": "btc", "ethereum": "eth"}.get(str(payload.get("id")))
        if asset:
            metric_fields = [
                (f"{asset}_{name}", field, unit)
                for name, field, unit in (
                    ("price_usd", "current_price", "usd"),
                    ("market_cap_usd", "market_cap", "usd"),
                    ("volume_usd", "total_volume", "usd"),
                )
                if payload.get(field) is not None
            ]
        published = parse_timestamp(payload.get("last_updated"))
    elif isinstance(payload.get("metric_name"), str) and payload.get("value") is not None:
        metric_fields = [
            (str(payload["metric_name"])[:128], "value", str(payload.get("unit", "index")))
        ]
    for name, field, unit in metric_fields:
        try:
            value = Decimal(str(payload[field]))
            if not value.is_finite() or (name == "fear_greed_index" and not 0 <= value <= 100):
                raise InvalidOperation
        except (KeyError, InvalidOperation) as error:
            raise NormalizationError("invalid_metric") from error
        metrics.append(
            ContextMetricSample(
                metric_name=name,
                value=value,
                unit=unit,
                period=(
                    "day"
                    if name == "fear_greed_index"
                    else str(payload["period"])
                    if selector == "fred_observations" and payload.get("period") is not None
                    else None
                ),
                published_at=published,
                observed_at=raw.fetched_at,
                source_id=source.id,
                raw_item_id=raw.id,
            )
        )
    official = {
        "bybit_announcements": "announcements.bybit.com",
        "fomc_calendar": "www.federalreserve.gov",
        "bls_ics": "www.bls.gov",
        "ethereum_blog_rss": "blog.ethereum.org",
    }
    primary = selector in official and urlsplit(url).hostname == official[selector]
    event_time, cancelled = parse_timestamp(payload.get("event_time")), False
    if source.kind == "ics":
        event_time, calendar_pub, cancelled = _calendar(payload)
        published = calendar_pub or published
    event_type = (
        "macro_scheduled"
        if source.kind == "ics" or selector == "fomc_calendar"
        else "exchange_operational"
        if selector == "bybit_announcements"
        else "technology"
        if selector == "ethereum_blog_rss"
        else "market_news"
    )
    if selector == "bybit_announcements" and payload.get("event_type") in {
        "exchange_operational",
        "market_news",
    }:
        event_type = str(payload["event_type"])
    elif selector == "sec_submissions":
        event_type = "regulation"
    identity = fingerprint(f"{source.id}:{raw.external_id or url}")
    text = (title + " " + summary).strip().casefold()
    content = fingerprint(
        "|".join(
            (
                text,
                event_time.isoformat() if event_time else "",
                "cancelled" if cancelled else "",
            )
        )
    )
    words = re.findall(r"\w+", title.casefold())
    cluster = fingerprint(" ".join(words)) if len(words) >= 5 else content
    if event_type == "macro_scheduled":
        cluster = identity
    if (metrics and not title) or metric_fields:
        event = evidence = None
    else:
        if not title:
            raise NormalizationError("missing_event_title")
        event = ContextEvent(
            event_type=event_type,
            title=title,
            summary=summary or None,
            symbols=_symbols(text),
            published_at=published,
            observed_at=raw.fetched_at,
            event_time=event_time,
            status="retracted" if cancelled else "confirmed" if primary else "rumor",
            severity="critical" if re.search(r"hack|exploit|delist|suspend", text) else "info",
            confidence=Decimal("0.9") if primary else Decimal("0.3"),
            cluster_id=cluster,
        )
        evidence = ContextEventEvidence(
            event_id=0,
            source_id=raw.source_id,
            url=url,
            published_at=published,
            role="primary" if primary else "secondary",
            excerpt=summary or title,
            fingerprint=content,
            raw_item_id=raw.id,
            observed_at=raw.fetched_at,
        )
    return NormalizedItem(
        raw_item_id=raw.id,
        source_id=raw.source_id,
        identity_key=identity,
        canonical_url=url,
        fingerprint=content,
        cluster_key=cluster,
        language=language,
        event=event,
        evidence=evidence,
        metrics=metrics,
        primary=primary,
        article_identity=event_type != "macro_scheduled" and url != canonical_url(source.url),
    )
