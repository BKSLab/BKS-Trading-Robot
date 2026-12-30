"""BLS release-calendar validation; a blocked live endpoint is not a schema proof."""

import asyncio
import re
from datetime import UTC, datetime
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from src.domain.context import ContextSource
from src.domain.context.fetch import FetchBatch, FetchedDocument, RawSourceItem
from src.infrastructure.news.adapters import ICSAdapter
from src.infrastructure.news.errors import NewsFetchError
from src.infrastructure.news.publishers.base import article_url, plain_text


class BLSCalendarAdapter(ICSAdapter):
    """Validate individual macro releases while retaining their original iCalendar fields."""

    selector = "bls_ics"
    allowed_hosts = frozenset({"www.bls.gov"})
    calendar_url = "https://www.bls.gov/schedule/news_release/bls.ics"
    _RELEASE = re.compile(
        r"(?:consumer price|producer price|employment situation|employment cost|"
        r"job openings|labor turnover|productivity|real earnings|import.*price|export.*price|"
        r"employment and unemployment|weekly earnings|business employment dynamics|"
        r"consumer expenditures|employer costs|occupational employment|occupational injur|"
        r"labor force|compensation|workplace injur|work stoppages|labor productivity)",
        re.IGNORECASE,
    )
    _SINGLE = frozenset({"UID", "SUMMARY", "URL", "DTSTART", "DTEND", "DTSTAMP", "LAST-MODIFIED"})

    @classmethod
    def _calendar_identity(cls, value: str) -> str:
        url = article_url(value, cls.allowed_hosts)
        if urlsplit(url).path != "/schedule/news_release/bls.ics":
            raise NewsFetchError("invalid_bls_calendar_identity")
        return url

    async def fetch(self, source: ContextSource, since: datetime | None = None) -> FetchBatch:
        """Pin the official calendar origin through every redirect, including 304 responses."""
        if source.kind != self.kind:
            raise NewsFetchError("adapter_kind_mismatch")
        self._calendar_identity(source.url)
        document = await self._fetcher.fetch(
            source, accept=self.accept, allowed_hosts=self.allowed_hosts
        )
        self._calendar_identity(document.url)
        if document.status_code in (204, 304):
            return FetchBatch(document)
        return await asyncio.to_thread(self._parse, document, source)

    @staticmethod
    def _text(value: str) -> str:
        return re.sub(r"\\([nN,;\\])", lambda match: " " if match[1] in "nN" else match[1], value)

    @staticmethod
    def _scheduled(key: str, value: str) -> dict[str, str]:
        entries = [part.split("=", 1) for part in key.split(";")[1:]]
        if any(len(entry) != 2 for entry in entries):
            raise NewsFetchError("invalid_bls_event_time")
        parameters = {name.upper(): value for name, value in entries}
        if len(parameters) != len(entries) or set(parameters) - {"VALUE", "TZID"}:
            raise NewsFetchError("invalid_bls_event_time")
        timezone = parameters.get("TZID", "").strip('"')
        value_type = parameters.get("VALUE", "DATE-TIME").upper()
        try:
            if value_type == "DATE":
                if timezone or re.fullmatch(r"\d{8}", value) is None:
                    raise ValueError("Invalid date-only event")
                day = datetime.strptime(value, "%Y%m%d").date()
                return {"time_kind": "date", "scheduled_date": day.isoformat()}
            if value_type != "DATE-TIME":
                raise ValueError("Unsupported date precision")
            if value.endswith("Z"):
                if timezone or re.fullmatch(r"\d{8}T\d{6}Z", value) is None:
                    raise ValueError("Invalid UTC event")
                timestamp = datetime.strptime(value, "%Y%m%dT%H%M%SZ").replace(tzinfo=UTC)
                return {"time_kind": "utc", "event_time": timestamp.isoformat()}
            if not timezone or re.fullmatch(r"\d{8}T\d{6}", value) is None:
                raise ValueError("Floating event time")
            local = datetime.strptime(value, "%Y%m%dT%H%M%S")
            zone = ZoneInfo("America/New_York" if timezone == "US-Eastern" else timezone)
            timestamp = local.replace(tzinfo=zone, fold=0)
            if timestamp.utcoffset() != local.replace(tzinfo=zone, fold=1).utcoffset():
                raise ValueError("Ambiguous or nonexistent event time")
            if timestamp.astimezone(UTC).astimezone(zone).replace(tzinfo=None) != local:
                raise ValueError("Nonexistent event time")
            return {
                "time_kind": "zoned",
                "scheduled_timezone": timezone,
                "scheduled_local": value,
                "event_time": timestamp.astimezone(UTC).isoformat(),
            }
        except (ValueError, ZoneInfoNotFoundError, OverflowError) as error:
            raise NewsFetchError("invalid_bls_event_time") from error

    def _release(self, item: RawSourceItem) -> RawSourceItem | None:
        ical = item.data["ical"]
        properties: dict[str, tuple[str, str]] = {}
        for line in ical.splitlines()[1:-1]:
            key, separator, value = line.partition(":")
            name = key.split(";", 1)[0].upper()
            if not separator or name in {
                "BEGIN",
                "END",
                "RRULE",
                "RDATE",
                "EXDATE",
                "RECURRENCE-ID",
            }:
                raise NewsFetchError("unsupported_bls_event_structure")
            if name in self._SINGLE and name in properties:
                raise NewsFetchError("duplicate_bls_property")
            properties[name] = (key, value)
        uid = self._text(properties.get("UID", ("", ""))[1]).strip()
        title = plain_text(self._text(properties.get("SUMMARY", ("", ""))[1]), limit=1024)
        if not uid or len(uid) > 2048 or not title:
            raise NewsFetchError("invalid_bls_event_identity")
        if self._RELEASE.search(title) is None:
            return None
        if "DTSTART" not in properties:
            raise NewsFetchError("invalid_bls_event_time")
        scheduled = self._scheduled(*properties["DTSTART"])
        if "DTEND" in properties:
            end = self._scheduled(*properties["DTEND"])
            field = "scheduled_date" if scheduled["time_kind"] == "date" else "event_time"
            if end["time_kind"] != scheduled["time_kind"] or end[field] <= scheduled[field]:
                raise NewsFetchError("invalid_bls_event_time")
        for name in ("DTSTAMP", "LAST-MODIFIED"):
            if name in properties:
                stamp = self._scheduled(*properties[name])
                if stamp["time_kind"] != "utc":
                    raise NewsFetchError("invalid_bls_event_time")
        raw_url = properties.get("URL", ("", ""))[1]
        url = article_url(raw_url, self.allowed_hosts) if raw_url else self.calendar_url
        if raw_url and not urlsplit(url).path.startswith(("/news.release/", "/schedule/")):
            raise NewsFetchError("invalid_bls_release_url")
        return RawSourceItem(
            source_url=url,
            external_id=uid,
            title=title,
            description=plain_text(self._text(item.description or ""), limit=1000),
            data={
                "ical": ical,
                "provider": self.selector,
                "parser_version": "1",
                "calendar_url": self.calendar_url,
                **scheduled,
            },
        )

    def _parse(self, document: FetchedDocument, source: ContextSource) -> FetchBatch:
        self._calendar_identity(document.url)
        # The generic parser already bounds XML-independent unfolding/VEVENT
        # structure. Validate records before applying this source's output limit.
        expanded = source.model_copy(
            update={
                "max_items_per_poll": max(
                    source.max_items_per_poll, document.body.count(b"BEGIN:VEVENT")
                ),
            }
        )
        batch = super()._parse(document, expanded)
        lines = document.body.decode("utf-8-sig").splitlines()
        header = lines[: lines.index("BEGIN:VEVENT")] if "BEGIN:VEVENT" in lines else lines
        if header.count("VERSION:2.0") != 1:
            raise NewsFetchError("invalid_bls_calendar_version")
        items: dict[str, RawSourceItem] = {}
        invalid = 0
        for raw in batch.items:
            try:
                item = self._release(raw)
                if item is None:
                    continue
                previous = items.get(item.external_id or "")
                if previous is not None and previous != item:
                    raise NewsFetchError("conflicting_bls_uid")
                items[item.external_id or ""] = item
            except NewsFetchError:
                invalid += 1
        if invalid and not items:
            raise NewsFetchError("invalid_bls_items")
        return self._batch(
            document, source, list(items.values()), partial=invalid > 0 or batch.partial
        )
