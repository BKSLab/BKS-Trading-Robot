"""SEC submissions columnar records, preserving acceptance time and document identity."""

import re
from datetime import date, datetime
from typing import Any
from urllib.parse import urlsplit

from src.domain.context import ContextSource
from src.domain.context.fetch import FetchBatch, FetchedDocument, RawSourceItem
from src.infrastructure.news.errors import NewsFetchError
from src.infrastructure.news.publishers.base import plain_text, published_at

from .base import SourceJSONAdapter


class SECSubmissionsAdapter(SourceJSONAdapter):
    """Offline schema validation; owner identification and a relevant CIK universe are pending."""

    selector = "sec_submissions"
    allowed_hosts = frozenset({"data.sec.gov"})
    _COLUMNS = ("accessionNumber", "filingDate", "acceptanceDateTime", "form", "primaryDocument")

    async def fetch(self, source: ContextSource, since: datetime | None = None) -> FetchBatch:
        raise NewsFetchError("sec_identified_user_agent_required")

    def parse_payload(
        self, payload: Any, document: FetchedDocument, source: ContextSource
    ) -> FetchBatch:
        match = re.fullmatch(r"/submissions/CIK(\d{10})\.json", urlsplit(source.url).path)
        if not match or not isinstance(payload, dict):
            raise NewsFetchError("invalid_sec_payload")
        cik = payload.get("cik")
        if isinstance(cik, bool) or not isinstance(cik, int | str) or not str(cik).isdigit():
            raise NewsFetchError("invalid_sec_identity")
        if int(cik) != int(match[1]):
            raise NewsFetchError("invalid_sec_identity")
        name = plain_text(
            payload.get("name") if isinstance(payload.get("name"), str) else None, 200
        )
        filings = payload.get("filings")
        recent = filings.get("recent") if isinstance(filings, dict) else None
        if not name or not isinstance(recent, dict):
            raise NewsFetchError("invalid_sec_payload")
        if any(not isinstance(recent.get(column), list) for column in self._COLUMNS):
            raise NewsFetchError("invalid_sec_columns")
        size = len(recent[self._COLUMNS[0]])
        if any(len(recent[column]) != size for column in self._COLUMNS):
            raise NewsFetchError("invalid_sec_columns")
        items: list[RawSourceItem] = []
        seen: set[str] = set()
        invalid = 0
        for index in range(size):
            try:
                accession, filed, accepted, form, filename = (
                    recent[column][index] for column in self._COLUMNS
                )
                if not isinstance(accession, str) or not re.fullmatch(
                    r"\d{10}-\d{2}-\d{6}", accession
                ):
                    raise ValueError("Invalid accession")
                if not isinstance(filed, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", filed):
                    raise ValueError("Invalid filing date")
                filing_date = date.fromisoformat(filed).isoformat()
                if not isinstance(form, str) or not re.fullmatch(
                    r"[A-Z0-9][A-Z0-9 /-]{0,39}", form
                ):
                    raise ValueError("Invalid form")
                if not isinstance(filename, str) or not re.fullmatch(
                    r"[A-Za-z0-9][A-Za-z0-9_.-]{0,254}", filename
                ):
                    raise ValueError("Invalid filing document")
                if not isinstance(accepted, str):
                    raise ValueError("Missing acceptance time")
                publication = published_at(accepted)
            except (ValueError, NewsFetchError):
                invalid += 1
                continue
            if accession in seen:
                continue
            seen.add(accession)
            path = f"{int(cik)}/{accession.replace('-', '')}/{filename}"
            items.append(
                RawSourceItem(
                    source_url=f"https://www.sec.gov/Archives/edgar/data/{path}",
                    external_id=f"sec:{int(cik)}:{accession}",
                    title=f"{name}: {form}",
                    description=f"SEC filing {form}, filed {filing_date}.",
                    data={
                        "cik": str(int(cik)),
                        "accession_number": accession,
                        "filing_date": filing_date,
                        "published_at": publication,
                        "event_type": "regulation",
                        "parser_version": "1",
                    },
                )
            )
        if invalid and not items:
            raise NewsFetchError("sec_records_unavailable")
        return self._batch(document, source, items, partial=invalid > 0)
