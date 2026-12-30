"""Alternative.me's documented Bitcoin Fear & Greed observations."""

from decimal import Decimal, InvalidOperation
from typing import Any

from src.domain.context import ContextSource
from src.domain.context.fetch import FetchBatch, FetchedDocument, RawSourceItem
from src.infrastructure.news.errors import NewsFetchError
from src.infrastructure.news.publishers.base import plain_text

from .base import SourceJSONAdapter, epoch_timestamp


def _integer(value: Any, *, maximum: int | None = None) -> str:
    """API numeric strings remain exact; booleans and missing values are not numbers."""
    try:
        if isinstance(value, bool) or not isinstance(value, str | int | Decimal):
            raise ValueError("Invalid integer")
        number = Decimal(str(value))
        if (
            not number.is_finite()
            or number != number.to_integral_value()
            or number < 0
            or (maximum is not None and number > maximum)
        ):
            raise ValueError("Invalid integer")
        return str(int(number))
    except (ValueError, InvalidOperation, OverflowError) as error:
        raise NewsFetchError("invalid_source_payload") from error


class AlternativeFearGreedAdapter(SourceJSONAdapter):
    """Validate provider facts; the provider's label is not our trading sentiment."""

    selector = "alternative_fng"
    allowed_hosts = frozenset({"api.alternative.me"})
    _LABELS = frozenset({"Extreme Fear", "Fear", "Neutral", "Greed", "Extreme Greed"})

    def parse_payload(
        self, payload: Any, document: FetchedDocument, source: ContextSource
    ) -> FetchBatch:
        metadata = payload.get("metadata") if isinstance(payload, dict) else None
        if (
            not isinstance(metadata, dict)
            or "error" not in metadata
            or metadata["error"] is not None
        ):
            raise NewsFetchError("alternative_api_error")
        name = payload.get("name")
        if not isinstance(name, str) or plain_text(name, 200) != "Fear and Greed Index":
            raise NewsFetchError("invalid_source_payload")
        records = payload.get("data")
        if not isinstance(records, list):
            raise NewsFetchError("invalid_source_payload")

        items: list[RawSourceItem] = []
        seen: set[str] = set()
        invalid = False
        for record in records:
            try:
                item = self._observation(record)
            except NewsFetchError:
                invalid = True
                continue
            if item.external_id not in seen:
                items.append(item)
                assert item.external_id is not None
                seen.add(item.external_id)
        if records and not items:
            raise NewsFetchError("invalid_source_payload")
        return self._batch(document, source, items, partial=invalid)

    def _observation(self, record: Any) -> RawSourceItem:
        if not isinstance(record, dict):
            raise NewsFetchError("invalid_source_payload")
        value = _integer(record.get("value"), maximum=100)
        timestamp = record.get("timestamp")
        published = epoch_timestamp(timestamp)
        classification = record.get("value_classification")
        if not isinstance(classification, str):
            raise NewsFetchError("invalid_source_payload")
        label = plain_text(classification, 200)
        if label not in self._LABELS:
            raise NewsFetchError("invalid_source_payload")
        data = {
            "provider": self.selector,
            "parser_version": "1",
            "name": "Fear and Greed Index",
            "value": value,
            "value_classification": label,
            "timestamp": str(timestamp),
            "published": published,
        }
        if "time_until_update" in record:
            data["time_until_update"] = _integer(record["time_until_update"], maximum=2**31 - 1)
        return RawSourceItem(
            source_url="https://alternative.me/crypto/fear-and-greed-index/",
            external_id=published,
            title=f"Fear and Greed Index: {label} ({value})",
            data=data,
        )
