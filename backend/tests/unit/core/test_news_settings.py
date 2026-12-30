"""News worker receives one explicit credential and bounded resource settings."""

import pytest
from pydantic import ValidationError
from src.core.settings import NewsSettings
from src.infrastructure.news.credentials import MappingCredentialProvider


def test_only_explicit_coingecko_environment_alias_is_configured(monkeypatch):
    monkeypatch.setenv("COINGECKO_DEMO_API_KEY", "fixture-demo-key")
    monkeypatch.setenv("ARBITRARY_DB_SECRET", "fixture-unrelated")
    settings = NewsSettings(_env_file=None)
    key = settings.coingecko_demo_api_key
    assert key.get_secret_value() == "fixture-demo-key"
    assert "fixture-demo-key" not in repr(settings)
    provider = MappingCredentialProvider({"COINGECKO_DEMO_API_KEY": key})
    assert provider.resolve("COINGECKO_DEMO_API_KEY") is key
    assert provider.resolve("ARBITRARY_DB_SECRET") is None


@pytest.mark.parametrize(
    "values",
    [
        {"http_timeout_seconds": float("inf")},
        {"lease_check_seconds": float("nan")},
        {"max_attempts": 11},
        {"http_max_connections": 0},
        {"raw_parser_max_bytes": 0},
    ],
)
def test_news_worker_limits_reject_unbounded_or_invalid_values(values):
    with pytest.raises(ValidationError):
        NewsSettings(_env_file=None, **values)
