"""Installed parser contracts and source registry fail-closed decisions."""

import json
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from pydantic import SecretStr
from scripts.smoke_context_sources import main, smoke_source
from src.domain.context import ContextSource
from src.domain.context.fetch import FetchedDocument
from src.infrastructure.news.client import NewsFetcher
from src.infrastructure.news.credentials import MappingCredentialProvider
from src.infrastructure.news.errors import NewsFetchError
from src.infrastructure.news.fomc import FOMCCalendarExtractor
from src.infrastructure.news.source_registry import SourceAdapterRegistry
from src.infrastructure.news.sources import source_catalog

_FIXTURES = Path(__file__).parents[2] / "fixtures" / "news"
_NOW = datetime(2026, 10, 15, tzinfo=UTC)


def _source(selector: str) -> ContextSource:
    return next(
        source
        for source in source_catalog(include_optional=True)
        if source.parser_config["adapter"] == selector
    )


def _fetcher(body: bytes = b"[]", *, status: int = 200):
    fetcher = AsyncMock(spec=NewsFetcher)

    async def response(source, **kwargs):
        return FetchedDocument(source.url, body, status, _NOW)

    fetcher.fetch.side_effect = response
    return fetcher


def test_catalog_is_disabled_bounded_and_does_not_share_models() -> None:
    sources = source_catalog(include_optional=True)
    assert len(sources) == 14
    assert all(not source.enabled for source in sources)
    assert len({source.parser_config["adapter"] for source in sources}) == 14
    assert all(
        source.poll_interval_seconds > 0 and source.max_items_per_poll > 0 for source in sources
    )
    sources[0].parser_config.clear()
    assert source_catalog(include_optional=True)[0].parser_config == {
        "adapter": "bybit_announcements"
    }


def test_default_catalog_contains_only_verified_public_sources() -> None:
    sources = source_catalog()
    assert {source.parser_config["adapter"] for source in sources} == {
        "bybit_announcements",
        "fomc_calendar",
        "alternative_fng",
        "ethereum_blog_rss",
        "coindesk_rss",
        "the_block_rss",
        "cointelegraph_rss",
        "decrypt_rss",
        "forklog_rss",
    }
    assert all(not source.enabled and "optional" not in source.tags for source in sources)
    assert all(source.credential_ref is None for source in sources)


def test_optional_sources_explain_access_prerequisites_without_enabling_collection() -> None:
    sources = {
        source.parser_config["adapter"]: source for source in source_catalog(include_optional=True)
    }
    prerequisites = {
        "coingecko_markets": "needs-credentials",
        "fred_observations": "needs-credentials",
        "sec_submissions": "needs-configuration",
        "bls_ics": "access-unavailable",
        "gdelt_doc": "access-unavailable",
    }
    for selector, prerequisite in prerequisites.items():
        source = sources[selector]
        assert {"optional", prerequisite}.issubset(source.tags)
        assert not source.enabled


@pytest.mark.parametrize(
    "selector",
    ["coindesk_rss", "the_block_rss", "cointelegraph_rss", "decrypt_rss", "forklog_rss"],
)
async def test_publisher_registry_routes_to_individual_parsers(selector) -> None:
    source = _source(selector)
    filename = selector.removesuffix("_rss") + ".xml"
    body = (_FIXTURES / "publishers" / filename).read_bytes()
    fetcher = _fetcher(body)
    fetcher.fetch.return_value = FetchedDocument(source.url, body, 200, _NOW)
    batch = await SourceAdapterRegistry(fetcher).fetch(source)
    assert batch.items
    assert all(item.data["publisher"] == selector for item in batch.items)
    assert all(item.data["parser_version"] == "1" for item in batch.items)
    assert all(item.data["published"] for item in batch.items)


@pytest.mark.parametrize(
    "selector",
    ["coindesk_rss", "the_block_rss", "cointelegraph_rss", "decrypt_rss", "forklog_rss"],
)
async def test_publisher_parser_cannot_be_used_on_another_origin(selector) -> None:
    fetcher = _fetcher()
    source = _source(selector).model_copy(update={"url": "https://unknown.example/rss"})
    with pytest.raises(NewsFetchError) as error:
        await SourceAdapterRegistry(fetcher).fetch(source)
    assert error.value.code == "source_origin_not_approved"
    fetcher.fetch.assert_not_called()


def test_fomc_preserves_cross_month_and_special_meeting_labels_without_date_guessing() -> None:
    source = _source("fomc_calendar")
    items = FOMCCalendarExtractor().extract(
        (_FIXTURES / "fomc_calendar.html").read_bytes(), source.url
    )
    assert len(items) == 3
    assert items[0].external_id == "fomc:2027:Jan/Feb:31-1*"
    assert items[0].data == {
        "year": "2027",
        "month": "Jan/Feb",
        "date": "31-1*",
        "links": [
            {
                "label": "HTML",
                "url": "https://www.federalreserve.gov/newsevents/pressreleases/monetary20270201a.htm",
            }
        ],
    }
    assert items[1].data["date"] == "22 (notation vote)"
    assert items[2].data["year"] == "2026"
    assert all("event_time" not in item.data for item in items)


@pytest.mark.parametrize(
    "body",
    [
        b"<html>Changed site</html>",
        b"<h4>2027 FOMC Meetings</h4><div class='fomc-meeting'></div>",
        b"\xff",
    ],
)
def test_fomc_layout_drift_is_explicit_failure(body: bytes) -> None:
    with pytest.raises(NewsFetchError) as error:
        FOMCCalendarExtractor().extract(body, _source("fomc_calendar").url)
    assert error.value.code == "invalid_fomc_structure"


@pytest.mark.parametrize(
    "heading",
    [
        "2027 FOMC Meetings (tentative)",
        "2027 Meetings",
        "Future FOMC Meetings",
        "Future schedule",
    ],
)
@pytest.mark.parametrize("heading_tag", ["h2", "h5"])
def test_fomc_changed_section_heading_cannot_inherit_previous_year(heading, heading_tag) -> None:
    body = (
        "<h2>2026 FOMC Meetings</h2><div class='fomc-meeting'>"
        "<div class='fomc-meeting__month'>January</div>"
        "<div class='fomc-meeting__date'>27-28</div></div>"
        f"<{heading_tag}>{heading}</{heading_tag}><div class='fomc-meeting'>"
        "<div class='fomc-meeting__month'>January</div>"
        "<div class='fomc-meeting__date'>26-27</div></div>"
    ).encode()
    with pytest.raises(NewsFetchError) as error:
        FOMCCalendarExtractor().extract(body, _source("fomc_calendar").url)
    assert error.value.code == "invalid_fomc_structure"


@pytest.mark.parametrize(
    ("selector", "fixture", "count"),
    [
        ("bybit_announcements", "bybit_announcements.json", 1),
        ("alternative_fng", "alternative_fng.json", 2),
    ],
)
async def test_available_json_fixture_keeps_raw_source_fields(selector, fixture, count) -> None:
    body = (_FIXTURES / fixture).read_bytes()
    registry = SourceAdapterRegistry(_fetcher(body))
    batch = await registry.fetch(_source(selector))
    assert len(batch.items) == count and not batch.partial
    payload = json.loads(body)
    records = payload["result"]["list"] if selector == "bybit_announcements" else payload["data"]
    assert all(item.data["provider"] == selector for item in batch.items)
    assert all(item.data["parser_version"] == "1" for item in batch.items)
    if selector == "bybit_announcements":
        assert batch.items[0].data["publishTime"] == records[0]["publishTime"]
    else:
        assert [item.data["value"] for item in batch.items] == [row["value"] for row in records]


@pytest.mark.parametrize(
    ("selector", "body", "code"),
    [
        ("bybit_announcements", b'{"retCode":10001,"result":{"list":[]}}', "bybit_api_error"),
        ("bybit_announcements", b'{"retCode":0,"result":{}}', "invalid_source_payload"),
        ("alternative_fng", b'{"metadata":{"error":"failed"},"data":[]}', "alternative_api_error"),
        ("alternative_fng", b'{"metadata":{"error":null},"data":[{}]}', "invalid_source_payload"),
        ("gdelt_doc", b'{"error":"query failed"}', "invalid_source_payload"),
        ("gdelt_doc", b"rate limit text", "invalid_json"),
    ],
)
async def test_api_error_envelopes_are_not_successful_empty_batches(selector, body, code) -> None:
    with pytest.raises(NewsFetchError) as error:
        await SourceAdapterRegistry(_fetcher(body)).fetch(_source(selector))
    assert error.value.code == code


async def test_generic_db_source_needs_no_installed_source_code() -> None:
    source = ContextSource(
        name="Additional JSON feed",
        kind="json_api",
        url="https://source.example/data",
        poll_interval_seconds=60,
        parser_config={"items_path": ["records"]},
    )
    registry = SourceAdapterRegistry(_fetcher(b'{"records":[{"id":"one","title":"Raw"}]}'))
    batch = await registry.adapters_by_kind()[source.kind].fetch(source)
    assert batch.items[0].external_id == "one"


@pytest.mark.parametrize(
    ("updates", "code"),
    [
        ({"url": "https://unapproved.example/fng/"}, "source_origin_not_approved"),
        ({"url": "http://api.alternative.me/fng/"}, "source_origin_not_approved"),
        (
            {"parser_config": {"adapter": "alternative_fng", "script": "anything"}},
            "invalid_parser_config",
        ),
        ({"parser_config": {"adapter": "unknown"}}, "adapter_unavailable"),
        ({"credential_ref": "UNKNOWN_KEY"}, "credential_transport_not_approved"),
        (
            {"url": "https://api.alternative.me/fng/?api_key=synthetic"},
            "query_credential_forbidden",
        ),
    ],
)
async def test_unapproved_registry_configuration_never_fetches(updates, code) -> None:
    fetcher = _fetcher()
    with pytest.raises(NewsFetchError) as error:
        await SourceAdapterRegistry(fetcher).fetch(
            _source("alternative_fng").model_copy(update=updates)
        )
    assert error.value.code == code
    fetcher.fetch.assert_not_called()


@pytest.mark.parametrize("selector", ["fred_observations", "sec_submissions", "coingecko_markets"])
async def test_missing_access_prerequisites_remain_fail_closed(selector) -> None:
    fetcher = _fetcher()
    with pytest.raises(NewsFetchError):
        await SourceAdapterRegistry(fetcher).fetch(_source(selector))
    fetcher.fetch.assert_not_called()


async def test_credential_provider_resolves_only_explicit_mapping(monkeypatch) -> None:
    monkeypatch.setenv("OWNER_SECRET", "synthetic-value")
    provider = MappingCredentialProvider({"known": SecretStr("synthetic-key")})
    assert provider.resolve("OWNER_SECRET") is None
    fetcher = _fetcher(
        b'[{"id":"bitcoin","symbol":"btc","name":"Bitcoin","current_price":123.45,'
        b'"market_cap":1000000,"total_volume":10000,"last_updated":"2026-10-15T00:00:00Z"}]'
    )
    registry = SourceAdapterRegistry(fetcher, credential_provider=provider)
    source = _source("coingecko_markets").model_copy(update={"credential_ref": "known"})
    batch = await registry.fetch(source)
    assert batch.items[0].external_id == "bitcoin"
    assert "synthetic-key" not in repr(fetcher.fetch.call_args.kwargs["credential"])
    assert "synthetic-key" not in repr(batch)


async def test_smoke_respects_robots_without_requesting_disallowed_resource() -> None:
    fetcher = _fetcher(b"User-agent: *\nDisallow: /monetarypolicy/\n")
    registry = SourceAdapterRegistry(fetcher)
    result = await smoke_source(_source("fomc_calendar"), fetcher, registry)
    assert result["reason"] == "robots_disallow"
    assert fetcher.fetch.await_count == 1
    assert "body" not in result


async def test_documented_api_smoke_checks_endpoint_despite_crawler_robots() -> None:
    fetcher = _fetcher()
    fetcher.fetch.side_effect = [
        FetchedDocument(
            "https://api.alternative.me/robots.txt", b"User-agent: *\nDisallow: /\n", 200, _NOW
        ),
        FetchedDocument(
            _source("alternative_fng").url,
            (_FIXTURES / "alternative_fng.json").read_bytes(),
            200,
            _NOW,
        ),
    ]
    result = await smoke_source(_source("alternative_fng"), fetcher, SourceAdapterRegistry(fetcher))
    assert result["status"] == "available" and result["robots"] == "crawler_disallow"
    assert fetcher.fetch.await_count == 2


async def test_coingecko_smoke_reports_missing_key_without_network() -> None:
    fetcher = _fetcher()
    result = await smoke_source(
        _source("coingecko_markets"), fetcher, SourceAdapterRegistry(fetcher)
    )
    assert result["reason"] == "credential_unavailable"
    fetcher.fetch.assert_not_called()


def test_smoke_requires_explicit_network_flag(monkeypatch, capsys) -> None:
    monkeypatch.setattr("sys.argv", ["smoke_context_sources"])
    with pytest.raises(SystemExit) as error:
        main()
    assert error.value.code == 2
    assert "--allow-network" in capsys.readouterr().err
