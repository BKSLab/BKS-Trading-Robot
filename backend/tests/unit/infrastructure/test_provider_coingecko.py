"""CoinGecko Demo contract without network or real credentials."""

import json
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import httpx
import pytest
from pydantic import SecretStr
from src.domain.context import ContextRawItem, ContextSource
from src.domain.context.fetch import FetchedDocument
from src.domain.context.normalization import normalize_item
from src.infrastructure.news.client import NewsFetcher
from src.infrastructure.news.credentials import CredentialProvider, MappingCredentialProvider
from src.infrastructure.news.errors import NewsFetchError
from src.infrastructure.news.models import FetchPolicy
from src.infrastructure.news.network import DNSResolver
from src.infrastructure.news.providers.coingecko import CoinGeckoMarketsAdapter

_FIXTURE = Path(__file__).parents[2] / "fixtures/news/providers/coingecko.json"
_NOW = datetime(2026, 10, 15, 16, tzinfo=UTC)
_URL = "https://api.coingecko.com/api/v3/coins/markets?vs_currency=usd&ids=bitcoin,ethereum"


def _source(**kwargs) -> ContextSource:
    return ContextSource(
        name="CoinGecko Demo API",
        kind="json_api",
        url=_URL,
        poll_interval_seconds=3600,
        credential_ref="known",
        parser_config={"adapter": "coingecko_markets"},
        **kwargs,
    )


def _fetcher(body: bytes | None = None, *, status=200, url=_URL) -> AsyncMock:
    fetcher = AsyncMock(spec=NewsFetcher)
    fetcher.fetch.return_value = FetchedDocument(
        url, _FIXTURE.read_bytes() if body is None else body, status, _NOW
    )
    return fetcher


def _adapter(fetcher: AsyncMock) -> CoinGeckoMarketsAdapter:
    return CoinGeckoMarketsAdapter(
        fetcher, MappingCredentialProvider({"known": SecretStr("synthetic-demo-key")})
    )


async def test_official_shape_keeps_exact_metrics_and_normalizer_compatibility_on_replay() -> None:
    fetcher = _fetcher()
    adapter = _adapter(fetcher)
    first = await adapter.fetch(_source())
    assert first == await adapter.fetch(_source())
    assert not first.partial and len(first.items) == 2
    item = first.items[0]
    assert item.external_id == "bitcoin" and item.title == "Bitcoin"
    assert item.source_url == "https://www.coingecko.com/en/coins/bitcoin"
    assert item.data == {
        "provider": "coingecko_markets",
        "parser_version": "1",
        "id": "bitcoin",
        "symbol": "btc",
        "name": "Bitcoin",
        "current_price": "67000.123456789",
        "market_cap": "1300000000000",
        "total_volume": "25000000000",
        "last_updated": "2026-10-15T14:00:00.123000+00:00",
    }
    assert first.items[1].data["last_updated"] == "2026-10-15T14:00:00+00:00"
    normalized = normalize_item(
        ContextRawItem(
            id=1,
            source_id=1,
            source_url=item.source_url,
            external_id=item.external_id,
            title=item.title,
            fetched_at=_NOW,
            parser_payload=item.data,
        ),
        _source(id=1),
    )
    assert [(metric.metric_name, metric.value) for metric in normalized.metrics] == [
        ("btc_price_usd", Decimal("67000.123456789")),
        ("btc_market_cap_usd", Decimal("1300000000000")),
        ("btc_volume_usd", Decimal("25000000000")),
    ]
    kwargs = fetcher.fetch.call_args.kwargs
    assert kwargs["allowed_hosts"] == frozenset({"api.coingecko.com"})
    assert kwargs["credential"].headers(httpx.URL(_URL)) == {
        "x-cg-demo-api-key": "synthetic-demo-key"
    }
    assert "synthetic-demo-key" not in repr(kwargs["credential"])
    assert "synthetic-demo-key" not in repr(first)


@pytest.mark.parametrize("key", ["current_price", "market_cap", "total_volume"])
@pytest.mark.parametrize("value", [None, True, -1, "NaN", "1.25", {}, []])
async def test_missing_or_invalid_metrics_never_turn_into_zero(key, value) -> None:
    payload = json.loads(_FIXTURE.read_bytes())
    payload = [{**payload[0], key: value}]
    with pytest.raises(NewsFetchError) as error:
        await _adapter(_fetcher(json.dumps(payload).encode())).fetch(_source())
    assert error.value.code == "invalid_source_payload"


@pytest.mark.parametrize("key", ["current_price", "market_cap", "total_volume", "last_updated"])
async def test_required_field_absence_is_explicit(key) -> None:
    payload = json.loads(_FIXTURE.read_bytes())[:1]
    del payload[0][key]
    with pytest.raises(NewsFetchError) as error:
        await _adapter(_fetcher(json.dumps(payload).encode())).fetch(_source())
    assert error.value.code == "invalid_source_payload"


@pytest.mark.parametrize("value", [None, True, "2026-10-15T14:00:00", "not a date"])
async def test_publication_requires_provider_timezone_not_fetch_time(value) -> None:
    payload = json.loads(_FIXTURE.read_bytes())[:1]
    payload[0]["last_updated"] = value
    with pytest.raises(NewsFetchError):
        await _adapter(_fetcher(json.dumps(payload).encode())).fetch(_source())


@pytest.mark.parametrize("updates", [{"symbol": "eth"}, {"id": "dogecoin"}, {"id": "Bitcoin"}])
async def test_asset_identity_errors_mark_partial_without_hiding_valid_eth(updates) -> None:
    payload = json.loads(_FIXTURE.read_bytes())
    payload[0].update(updates)
    batch = await _adapter(_fetcher(json.dumps(payload).encode())).fetch(_source())
    assert batch.partial and [item.external_id for item in batch.items] == ["ethereum"]


async def test_zero_is_allowed_only_when_explicit_and_extensions_are_not_retained() -> None:
    payload = json.loads(_FIXTURE.read_bytes())
    payload[0].update(
        {
            "name": "<b>Bitcoin</b>\u0000<script>hidden()</script>",
            "current_price": 0,
            "market_cap": 0,
            "total_volume": 0,
            "image": "https://attacker.example/?token=discarded",
            "sparkline_in_7d": {"price": [1, 2, 3]},
        }
    )
    payload.append(payload[0].copy())
    batch = await _adapter(_fetcher(json.dumps(payload).encode())).fetch(_source())
    assert not batch.partial and len(batch.items) == 2
    assert batch.items[0].title == "Bitcoin"
    assert batch.items[0].data["current_price"] == "0"
    assert "hidden" not in repr(batch.items) and "attacker.example" not in repr(batch.items)
    assert "\u0000" not in batch.items[0].data["name"]
    assert "sparkline_in_7d" not in batch.items[0].data


@pytest.mark.parametrize("body", [b"{}", b'{"error":"rate limit"}', b"null"])
async def test_error_envelopes_are_not_empty_success(body) -> None:
    with pytest.raises(NewsFetchError) as error:
        await _adapter(_fetcher(body)).fetch(_source())
    assert error.value.code == "invalid_source_payload"


@pytest.mark.parametrize("body", [b"[NaN]", b"[Infinity]", b"not JSON"])
async def test_nonfinite_json_is_rejected_before_record_projection(body) -> None:
    with pytest.raises(NewsFetchError) as error:
        await _adapter(_fetcher(body)).fetch(_source())
    assert error.value.code == "invalid_json"


@pytest.mark.parametrize(
    "url",
    [
        "https://attacker.example/collect",
        "https://api.coingecko.com.attacker.example/collect",
        "http://api.coingecko.com/api/v3/coins/markets",
        "https://api.coingecko.com:8443/collect",
        "https://user:password@api.coingecko.com/collect",
    ],
)
async def test_origin_is_rejected_before_secret_resolution_or_dns(url) -> None:
    provider = Mock(spec=CredentialProvider)
    resolver = AsyncMock(spec=DNSResolver)
    fetcher = NewsFetcher(FetchPolicy(max_attempts=1), resolver=resolver)
    try:
        adapter = CoinGeckoMarketsAdapter(fetcher, provider)
        with pytest.raises(NewsFetchError) as error:
            await adapter.fetch(_source().model_copy(update={"url": url}))
        assert error.value.code == "credential_origin_not_approved"
        provider.resolve.assert_not_called()
        resolver.resolve.assert_not_called()
    finally:
        await fetcher.aclose()


async def test_only_explicit_mapping_resolves_even_if_arbitrary_env_ref_exists(monkeypatch) -> None:
    monkeypatch.setenv("UNMAPPED_CG_KEY", "synthetic-environment-value")
    fetcher = _fetcher()
    source = _source().model_copy(update={"credential_ref": "UNMAPPED_CG_KEY"})
    with pytest.raises(NewsFetchError) as error:
        await _adapter(fetcher).fetch(source)
    assert error.value.code == "credential_unavailable"
    fetcher.fetch.assert_not_called()
    with pytest.raises(NewsFetchError) as error:
        await CoinGeckoMarketsAdapter(fetcher).fetch(_source())
    assert error.value.code == "credential_unavailable"


@pytest.mark.parametrize(
    "query", ["api_key=anything", "x_cg_demo_api_key=anything", "echo=synthetic-demo-key"]
)
async def test_credentials_in_query_are_rejected_before_fetch(query) -> None:
    fetcher = _fetcher()
    source = _source().model_copy(update={"url": _URL + "&" + query})
    with pytest.raises(NewsFetchError) as error:
        await _adapter(fetcher).fetch(source)
    assert error.value.code == "credential_in_url_forbidden"
    fetcher.fetch.assert_not_called()


@pytest.mark.parametrize("status", [204, 304])
async def test_empty_responses_skip_decode_but_still_require_credential_and_origin(status) -> None:
    batch = await _adapter(_fetcher(b"not JSON", status=status)).fetch(_source())
    assert batch.items == () and not batch.partial
    with pytest.raises(NewsFetchError) as error:
        await _adapter(_fetcher(b"", status=status, url="https://attacker.example/collect")).fetch(
            _source()
        )
    assert error.value.code == "invalid_publisher_url"
