"""Provisional BLS contract: the official live endpoint returned HTTP 403."""

from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from src.domain.context import ContextRawItem, ContextSource
from src.domain.context.fetch import FetchedDocument
from src.domain.context.normalization import normalize_item
from src.infrastructure.news.client import NewsFetcher
from src.infrastructure.news.errors import NewsFetchError
from src.infrastructure.news.providers.bls import BLSCalendarAdapter

_FIXTURE = Path(__file__).parents[2] / "fixtures/news/providers/bls.ics"
_NOW = datetime(2026, 10, 15, tzinfo=UTC)
_URL = BLSCalendarAdapter.calendar_url


def _source(limit: int = 500, url: str = _URL) -> ContextSource:
    return ContextSource(
        id=7,
        name="BLS fixture",
        kind="ics",
        url=url,
        poll_interval_seconds=43200,
        max_items_per_poll=limit,
        parser_config={"adapter": "bls_ics"},
    )


def _document(body: bytes | None = None, *, url: str = _URL, status: int = 200) -> FetchedDocument:
    return FetchedDocument(url, _FIXTURE.read_bytes() if body is None else body, status, _NOW)


def _adapter() -> BLSCalendarAdapter:
    return BLSCalendarAdapter(AsyncMock(spec=NewsFetcher))


def _calendar(*events: str) -> bytes:
    return (
        "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Synthetic BLS test//EN\r\n"
        + "\r\n".join(f"BEGIN:VEVENT\r\n{event}\r\nEND:VEVENT" for event in events)
        + "\r\nEND:VCALENDAR"
    ).encode()


def _event(start: str = "DTSTART:20261015T123000Z", *, uid: str = "test-cpi") -> str:
    return f"UID:{uid}\r\nSUMMARY:Consumer Price Index\r\n{start}"


def test_bls_keeps_explicit_utc_zoned_and_date_only_semantics_and_official_identity() -> None:
    batch = _adapter()._parse(_document(), _source())
    assert len(batch.items) == 3 and not batch.partial
    utc, zoned, day = batch.items
    assert utc.source_url == "https://www.bls.gov/news.release/cpi.htm"
    assert utc.data["event_time"] == "2026-10-15T12:30:00+00:00"
    assert utc.data["provider"] == "bls_ics" and utc.data["parser_version"] == "1"
    assert zoned.source_url == _URL
    assert zoned.data["scheduled_timezone"] == "US-Eastern"
    assert zoned.data["event_time"] == "2026-11-06T13:30:00+00:00"
    assert day.data["time_kind"] == "date" and day.data["scheduled_date"] == "2026-11-12"
    assert "event_time" not in day.data
    assert "DTSTART;VALUE=DATE:20261112" in day.data["ical"]
    assert "DTSTART;TZID=US-Eastern:20261106T083000" in zoned.data["ical"]
    raw = ContextRawItem(
        id=1,
        source_id=7,
        source_url=day.source_url,
        external_id=day.external_id,
        title=day.title,
        description=day.description,
        fetched_at=_NOW,
        parser_payload=day.data,
    )
    normalized = normalize_item(raw, _source())
    assert normalized.event is not None and normalized.event.event_time is None


def test_bls_repeat_uid_dedup_unfolding_and_output_limit() -> None:
    event = _event() + "\r\nDESCRIPTION:Synthetic\r\n  folded excerpt."
    document = _document(_calendar(event, event, _event(uid="another-cpi")))
    adapter = _adapter()
    batch = adapter._parse(document, _source())
    assert len(batch.items) == 2
    assert batch.items[0].description == "Synthetic folded excerpt."
    assert adapter._parse(document, _source()).items == batch.items
    limited = adapter._parse(document, _source(limit=1))
    assert len(limited.items) == 1 and limited.partial


@pytest.mark.parametrize(
    "start",
    [
        "DTSTART:20261015T083000",
        "DTSTART:20261015",
        "DTSTART:20260230T123000Z",
        "DTSTART;VALUE=DATE:20260230",
        "DTSTART;VALUE=DATE;TZID=US-Eastern:20261015",
        "DTSTART;TZID=Unknown/Zone:20261015T083000",
        "DTSTART;TZID=US-Eastern:20261015T123000Z",
        "DTSTART;TZID=America/New_York:20260308T023000",
        "DTSTART;TZID=America/New_York:20261101T013000",
        "DTSTART;TZID=UTC;TZID=US-Eastern:20261015T083000",
        "DTSTART;VALUE=PERIOD:20261015T123000Z",
    ],
)
def test_invalid_floating_unknown_or_dst_transition_times_are_not_guessed(start: str) -> None:
    with pytest.raises(NewsFetchError, match="invalid_bls_items"):
        _adapter()._parse(_document(_calendar(_event(start))), _source())


def test_mixed_bad_dates_are_partial_while_all_bad_records_fail() -> None:
    body = _calendar(_event("DTSTART:bad", uid="bad"), _event())
    batch = _adapter()._parse(_document(body), _source())
    assert batch.partial and [item.external_id for item in batch.items] == ["test-cpi"]


@pytest.mark.parametrize(
    "extra",
    [
        "\r\nRRULE:FREQ=MONTHLY",
        "\r\nDTSTART:20261015T130000Z",
        "\r\nDTSTAMP:20261015T083000",
        "\r\nDTEND:20261015T120000Z",
        "\r\nURL:https://evil.example/news.release/cpi.htm",
        "\r\nURL:http://www.bls.gov/news.release/cpi.htm",
        "\r\nURL:https://www.bls.gov.evil.example/news.release/cpi.htm",
        "\r\nURL:https://www.bls.gov/unrelated/page.htm",
    ],
)
def test_recurrence_duplicates_invalid_ranges_and_non_release_urls_fail(extra: str) -> None:
    with pytest.raises(NewsFetchError, match="invalid_bls_items"):
        _adapter()._parse(_document(_calendar(_event() + extra)), _source())


@pytest.mark.parametrize(
    "event",
    [
        "SUMMARY:Consumer Price Index\r\nDTSTART:20261015T123000Z",
        "UID:test\r\nDTSTART:20261015T123000Z",
    ],
)
def test_uid_and_summary_are_required(event: str) -> None:
    with pytest.raises(NewsFetchError, match="invalid_bls_items"):
        _adapter()._parse(_document(_calendar(event)), _source())


@pytest.mark.parametrize(
    "body",
    [
        b"<html>Access denied</html>",
        b"BEGIN:VCALENDAR\r\nVERSION:1.0\r\nEND:VCALENDAR",
        b"BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:test\r\nEND:VCALENDAR",
    ],
)
def test_invalid_calendar_structure_is_explicit(body: bytes) -> None:
    with pytest.raises(NewsFetchError):
        _adapter()._parse(_document(body), _source())


def test_non_macro_noise_and_conflicting_uids_are_distinct_from_clean_repeats() -> None:
    body = _calendar(_event().replace("Consumer Price Index", "Sponsored webinar"))
    assert not _adapter()._parse(_document(body), _source()).items
    body = _calendar(_event(), _event("DTSTART:20261015T133000Z"))
    batch = _adapter()._parse(_document(body), _source())
    assert len(batch.items) == 1 and batch.partial


async def test_fetch_uses_pinned_hosts_and_preserves_304() -> None:
    fetcher = AsyncMock(spec=NewsFetcher)
    fetcher.fetch.return_value = _document(b"", status=304)
    batch = await BLSCalendarAdapter(fetcher).fetch(_source())
    assert batch.not_modified and not batch.items
    fetcher.fetch.assert_awaited_once_with(
        _source(), accept="text/calendar", allowed_hosts=frozenset({"www.bls.gov"})
    )


async def test_initial_and_redirected_identities_are_validated_even_on_304() -> None:
    fetcher = AsyncMock(spec=NewsFetcher)
    adapter = BLSCalendarAdapter(fetcher)
    with pytest.raises(NewsFetchError):
        await adapter.fetch(_source(url="https://evil.example/bls.ics"))
    fetcher.fetch.assert_not_awaited()
    fetcher.fetch.return_value = _document(b"", url="https://evil.example/bls.ics", status=304)
    with pytest.raises(NewsFetchError):
        await adapter.fetch(_source())
    with pytest.raises(NewsFetchError, match="invalid_bls_calendar_identity"):
        adapter._parse(_document(url="https://www.bls.gov/schedule/other.ics"), _source())
