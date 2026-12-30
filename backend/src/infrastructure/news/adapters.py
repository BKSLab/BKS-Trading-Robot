"""Format-level RSS/Atom, JSON, ICS and explicitly approved HTML adapters.

These return unnormalized source fields. Dates, ticker recognition, HTML
sanitization and source-specific routes belong to later ingestion steps.
"""

import asyncio
import json
from collections.abc import Sequence
from datetime import datetime
from decimal import Decimal
from typing import Any, Protocol
from xml.etree.ElementTree import Element, ParseError

from defusedxml import ElementTree
from defusedxml.common import DefusedXmlException
from pydantic import BaseModel, ConfigDict, ValidationError

from src.domain.context import ContextSource
from src.domain.context.fetch import FetchBatch, FetchedDocument, RawSourceItem
from src.infrastructure.news.client import NewsFetcher
from src.infrastructure.news.errors import NewsFetchError


class _FormatAdapter:
    kind = ""
    accept = "*/*"

    def __init__(self, fetcher: NewsFetcher) -> None:
        self._fetcher = fetcher

    async def fetch(self, source: ContextSource, since: datetime | None = None) -> FetchBatch:
        """Получить форматный batch; базовый адаптер не угадывает семантику since."""
        if source.kind != self.kind:
            raise NewsFetchError("adapter_kind_mismatch")
        document = await self._fetcher.fetch(source, accept=self.accept)
        if document.status_code in (204, 304):
            return FetchBatch(document)
        return await asyncio.to_thread(self._parse, document, source)

    def _parse(self, document: FetchedDocument, source: ContextSource) -> FetchBatch:
        raise NotImplementedError

    @staticmethod
    def _batch(
        document: FetchedDocument,
        source: ContextSource,
        items: list[RawSourceItem],
        *,
        partial: bool = False,
    ) -> FetchBatch:
        return FetchBatch(
            document,
            tuple(items[: source.max_items_per_poll]),
            partial or len(items) > source.max_items_per_poll,
        )


class RSSAdapter(_FormatAdapter):
    """RSS/Atom с запретом DTD/entities/external XML через defusedxml."""

    kind = "rss"
    accept = "application/rss+xml, application/atom+xml, application/xml"

    @staticmethod
    def _field(node: Element, name: str) -> str | None:
        for child in node:
            if child.tag.rsplit("}", 1)[-1] == name:
                return "".join(child.itertext()).strip() or None
        return None

    def _parse(self, document: FetchedDocument, source: ContextSource) -> FetchBatch:
        try:
            root = ElementTree.fromstring(
                document.body, forbid_dtd=True, forbid_entities=True, forbid_external=True
            )
        except (ParseError, DefusedXmlException) as error:
            raise NewsFetchError("invalid_xml") from error
        if root.tag.rsplit("}", 1)[-1].lower() not in ("rss", "feed", "rdf"):
            raise NewsFetchError("invalid_feed")
        items = []
        for node in root.iter():
            if node.tag.rsplit("}", 1)[-1] not in ("item", "entry"):
                continue
            link = self._field(node, "link")
            if not link:
                link = next(
                    (
                        child.attrib["href"]
                        for child in node
                        if child.tag.rsplit("}", 1)[-1] == "link"
                        and "href" in child.attrib
                        and child.attrib.get("rel", "alternate") == "alternate"
                    ),
                    None,
                )
            items.append(
                RawSourceItem(
                    source_url=link or document.url,
                    external_id=self._field(node, "guid") or self._field(node, "id"),
                    title=self._field(node, "title"),
                    description=self._field(node, "description") or self._field(node, "summary"),
                    data={
                        "published": self._field(node, "pubDate") or self._field(node, "published")
                    },
                )
            )
        return self._batch(document, source, items)


class _JSONOptions(BaseModel):
    model_config = ConfigDict(extra="forbid")

    items_path: tuple[str, ...] = ()
    id_field: str = "id"
    url_field: str = "url"
    title_field: str = "title"
    description_field: str = "description"


def _invalid_constant(value: str) -> Any:
    raise ValueError("Non-finite JSON value.")


class JSONAPIAdapter(_FormatAdapter):
    """Ограниченный JSON path по ключам, без eval/скриптов parser_config."""

    kind = "json_api"
    accept = "application/json"

    def _parse(self, document: FetchedDocument, source: ContextSource) -> FetchBatch:
        try:
            options = _JSONOptions.model_validate(source.parser_config)
            data = json.loads(document.body, parse_float=Decimal, parse_constant=_invalid_constant)
            for key in options.items_path:
                data = data[key]
        except (
            ValueError,
            KeyError,
            TypeError,
            UnicodeError,
            ValidationError,
            RecursionError,
        ) as error:
            raise NewsFetchError("invalid_json") from error
        records = data if isinstance(data, list) else [data]
        items = []
        for record in records:
            if not isinstance(record, dict):
                continue
            external_id = record.get(options.id_field)
            source_url = record.get(options.url_field)
            items.append(
                RawSourceItem(
                    source_url=source_url if isinstance(source_url, str) else document.url,
                    external_id=str(external_id) if isinstance(external_id, str | int) else None,
                    title=record.get(options.title_field)
                    if isinstance(record.get(options.title_field), str)
                    else None,
                    description=record.get(options.description_field)
                    if isinstance(record.get(options.description_field), str)
                    else None,
                    data=record,
                )
            )
        if not items and records:
            raise NewsFetchError("invalid_json_items")
        return self._batch(document, source, items, partial=len(items) != len(records))


class ICSAdapter(_FormatAdapter):
    """Raw VEVENT с unfolding; даты/recurrence не интерпретируются до T4.5."""

    kind = "ics"
    accept = "text/calendar"

    def _parse(self, document: FetchedDocument, source: ContextSource) -> FetchBatch:
        try:
            raw_lines = document.body.decode("utf-8-sig").splitlines()
        except UnicodeError as error:
            raise NewsFetchError("invalid_calendar") from error
        lines: list[str] = []
        for line in raw_lines:
            if line.startswith((" ", "\t")) and lines:
                lines[-1] += line[1:]
            else:
                lines.append(line)
        if not lines or lines[0] != "BEGIN:VCALENDAR" or lines[-1] != "END:VCALENDAR":
            raise NewsFetchError("invalid_calendar")
        items: list[RawSourceItem] = []
        current: list[str] | None = None
        for line in lines:
            if line == "BEGIN:VEVENT":
                if current is not None:
                    raise NewsFetchError("invalid_calendar")
                current = []
            elif line == "END:VEVENT":
                if current is None:
                    raise NewsFetchError("invalid_calendar")
                fields = {
                    key.split(";", 1)[0].upper(): value
                    for key, _, value in (entry.partition(":") for entry in current)
                }
                items.append(
                    RawSourceItem(
                        source_url=fields.get("URL", document.url),
                        external_id=fields.get("UID"),
                        title=fields.get("SUMMARY"),
                        description=fields.get("DESCRIPTION"),
                        data={"ical": "\r\n".join(["BEGIN:VEVENT", *current, "END:VEVENT"])},
                    )
                )
                current = None
            elif current is not None:
                current.append(line)
        if current is not None:
            raise NewsFetchError("invalid_calendar")
        return self._batch(document, source, items)


class HTMLExtractor(Protocol):
    """Явно установленный доверенный parser для согласованного домена."""

    def extract(self, body: bytes, url: str) -> Sequence[RawSourceItem]: ...


class HTMLAdapter(_FormatAdapter):
    """HTML только с явным parser/host allowlist; универсального scraper нет."""

    kind = "html"
    accept = "text/html"

    def __init__(
        self, fetcher: NewsFetcher, extractor: HTMLExtractor, *, allowed_hosts: frozenset[str]
    ) -> None:
        super().__init__(fetcher)
        if not allowed_hosts:
            raise ValueError("HTML requires explicit approved hosts.")
        self._extractor = extractor
        self._allowed_hosts = frozenset(host.lower().rstrip(".") for host in allowed_hosts)

    async def fetch(self, source: ContextSource, since: datetime | None = None) -> FetchBatch:
        """Проверить allowlist и для исходной страницы, и до каждого redirect."""
        if source.kind != self.kind:
            raise NewsFetchError("adapter_kind_mismatch")
        document = await self._fetcher.fetch(
            source, accept=self.accept, allowed_hosts=self._allowed_hosts
        )
        if document.status_code in (204, 304):
            return FetchBatch(document)
        return await asyncio.to_thread(self._parse, document, source)

    def _parse(self, document: FetchedDocument, source: ContextSource) -> FetchBatch:
        return self._batch(
            document, source, list(self._extractor.extract(document.body, document.url))
        )
