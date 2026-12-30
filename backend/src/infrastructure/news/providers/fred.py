"""FRED FEDFUNDS observations with explicit period/vintage and missing-value handling."""

import re
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from typing import Any
from urllib.parse import parse_qs, urlsplit

from src.domain.context import ContextSource
from src.domain.context.fetch import FetchBatch, FetchedDocument, RawSourceItem
from src.infrastructure.news.errors import NewsFetchError

from .base import SourceJSONAdapter


def _date(value: object) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
        raise ValueError("Invalid observation date")
    return date.fromisoformat(value).isoformat()


class FREDObservationsAdapter(SourceJSONAdapter):
    """A complete offline parser; live transport still requires an approved credential path."""

    selector = "fred_observations"
    allowed_hosts = frozenset({"api.stlouisfed.org"})

    async def fetch(self, source: ContextSource, since: datetime | None = None) -> FetchBatch:
        # FRED v1 requires a query credential. Never invent header authentication
        # or put an owner key into the shared URL/redirect/logging pipeline.
        raise NewsFetchError("fred_requires_query_credential_unsupported")

    def parse_payload(
        self, payload: Any, document: FetchedDocument, source: ContextSource
    ) -> FetchBatch:
        query = parse_qs(urlsplit(source.url).query)
        if query.get("series_id") != ["FEDFUNDS"]:
            raise NewsFetchError("fred_series_not_supported")
        if (
            not isinstance(payload, dict)
            or "error_code" in payload
            or not isinstance(payload.get("observations"), list)
            or payload.get("units") != "lin"
        ):
            raise NewsFetchError("invalid_fred_payload")
        items: list[RawSourceItem] = []
        seen: set[str] = set()
        invalid = 0
        for record in payload["observations"]:
            try:
                if not isinstance(record, dict):
                    raise ValueError("Invalid observation")
                period = _date(record.get("date"))
                vintage_start = _date(record.get("realtime_start"))
                vintage_end = _date(record.get("realtime_end"))
                if vintage_start > vintage_end:
                    raise ValueError("Invalid vintage range")
                value = record.get("value")
                if not isinstance(value, str) or not re.fullmatch(r"[+-]?\d+(?:\.\d+)?", value):
                    raise ValueError("Missing or invalid FRED value")
                number = Decimal(value)
                if not number.is_finite():
                    raise ValueError("Invalid FRED value")
                identity = f"FEDFUNDS:{period}:{vintage_start}:{vintage_end}"
            except (ValueError, InvalidOperation):
                invalid += 1
                continue
            if identity in seen:
                continue
            seen.add(identity)
            items.append(
                RawSourceItem(
                    source_url="https://fred.stlouisfed.org/series/FEDFUNDS",
                    external_id=identity,
                    data={
                        "series_id": "FEDFUNDS",
                        "metric_name": "fed_funds_rate",
                        "value": str(number),
                        "unit": "percent",
                        "period": period,
                        "vintage_start": vintage_start,
                        "vintage_end": vintage_end,
                        "time_precision": "date",
                        "parser_version": "1",
                    },
                )
            )
        if invalid and not items:
            raise NewsFetchError("fred_observations_unavailable")
        return self._batch(document, source, items, partial=invalid > 0)
