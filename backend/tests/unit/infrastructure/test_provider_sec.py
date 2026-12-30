"""SEC columnar filings require coherent identities and explicit acceptance times."""

import copy
import json
from datetime import UTC, datetime
from unittest.mock import AsyncMock

import pytest
from src.domain.context.fetch import FetchedDocument
from src.infrastructure.news.client import NewsFetcher
from src.infrastructure.news.errors import NewsFetchError
from src.infrastructure.news.providers.sec import SECSubmissionsAdapter
from src.infrastructure.news.sources import source_catalog

NOW = datetime(2026, 10, 15, tzinfo=UTC)


def source():
    return next(
        row
        for row in source_catalog(include_optional=True)
        if row.parser_config["adapter"] == "sec_submissions"
    )


def payload():
    return {
        "cik": "0000320193",
        "name": "<b>Example company</b>",
        "filings": {
            "recent": {
                "accessionNumber": ["0000320193-26-000001"],
                "filingDate": ["2026-10-15"],
                "acceptanceDateTime": ["2026-10-15T13:00:00Z"],
                "form": ["8-K"],
                "primaryDocument": ["example.htm"],
            }
        },
    }


def parse(value):
    selected = source()
    document = FetchedDocument(selected.url, json.dumps(value).encode(), 200, NOW)
    return SECSubmissionsAdapter(AsyncMock(spec=NewsFetcher))._parse(document, selected)


def test_sec_columns_become_canonical_filing_with_actual_acceptance_time():
    batch = parse(payload())
    item = batch.items[0]
    assert item.external_id == "sec:320193:0000320193-26-000001"
    assert (
        item.source_url
        == "https://www.sec.gov/Archives/edgar/data/320193/000032019326000001/example.htm"
    )
    assert item.title == "Example company: 8-K"
    assert item.data["published_at"] == "2026-10-15T13:00:00+00:00"
    assert item.data["filing_date"] == "2026-10-15" and not batch.partial
    assert parse(payload()).items == batch.items


@pytest.mark.parametrize(
    "column,value",
    [
        ("acceptanceDateTime", "2026-10-15T13:00:00"),
        ("primaryDocument", "../../outside.htm"),
        ("primaryDocument", "https://evil.example/item"),
        ("filingDate", "2026-02-31"),
        ("accessionNumber", "not-an-accession"),
        ("form", "<script>bad</script>"),
    ],
)
def test_sec_invalid_dates_documents_and_ids_do_not_become_facts(column, value):
    data = payload()
    data["filings"]["recent"][column][0] = value
    with pytest.raises(NewsFetchError) as error:
        parse(data)
    assert error.value.code == "sec_records_unavailable"


def test_sec_misaligned_columns_and_wrong_company_fail():
    data = payload()
    data["filings"]["recent"]["form"].append("10-K")
    with pytest.raises(NewsFetchError) as error:
        parse(data)
    assert error.value.code == "invalid_sec_columns"
    data = payload() | {"cik": 1}
    with pytest.raises(NewsFetchError) as error:
        parse(data)
    assert error.value.code == "invalid_sec_identity"


def test_sec_mixed_invalid_record_marks_partial_without_hiding_valid_filing():
    data = payload()
    recent = data["filings"]["recent"]
    for values in recent.values():
        values.append(copy.deepcopy(values[0]))
    recent["primaryDocument"][1] = "../bad.htm"
    batch = parse(data)
    assert len(batch.items) == 1 and batch.partial


async def test_sec_owner_identification_is_required_before_any_network():
    fetcher = AsyncMock(spec=NewsFetcher)
    with pytest.raises(NewsFetchError) as error:
        await SECSubmissionsAdapter(fetcher).fetch(source())
    assert error.value.code == "sec_identified_user_agent_required"
    fetcher.fetch.assert_not_called()
