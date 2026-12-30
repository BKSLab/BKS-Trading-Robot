"""Preview source admission never adopts main settings or enables optional feeds."""

from datetime import UTC, datetime
from unittest.mock import AsyncMock

import pytest
from scripts.configure_preview_news import configure_sources, require_preview_environment
from src.infrastructure.news.sources import source_catalog
from src.services.context_api import ContextApiService
from src.services.ports.context_api import SourceCheckResult


@pytest.mark.parametrize(
    "overrides",
    [
        {"APP_PREVIEW_MODE": "false"},
        {"TRADING_MODE": "demo"},
        {"TRADING_MODE": "live"},
        {"POSTGRES_DB": "bks_trading"},
    ],
)
def test_setup_refuses_other_profiles_before_loading_database(monkeypatch, tmp_path, overrides):
    monkeypatch.chdir(tmp_path)
    for key, value in ({
        "APP_PREVIEW_MODE": "true",
        "TRADING_MODE": "paper",
        "POSTGRES_DB": "bks_trading_preview",
    } | overrides).items():
        monkeypatch.setenv(key, value)
    with pytest.raises(RuntimeError, match="isolated"):
        require_preview_environment()


def test_setup_refuses_dotenv_even_with_preview_environment(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("APP_PREVIEW_MODE", "true")
    monkeypatch.setenv("TRADING_MODE", "paper")
    monkeypatch.setenv("POSTGRES_DB", "bks_trading_preview")
    (tmp_path / ".env").write_text("do-not-load-this-file", encoding="utf-8")
    with pytest.raises(RuntimeError, match="isolated"):
        require_preview_environment()


def _sources():
    return [
        source.model_copy(update={"id": index, "enabled": True})
        for index, source in enumerate(source_catalog(include_optional=True), 1)
    ]


async def test_only_healthy_baseline_sources_enabled_and_optional_sources_disabled():
    sources = _sources()
    service = AsyncMock(spec=ContextApiService)
    failed_id = next(source.id for source in sources if source.name == "CoinDesk")

    async def check(source_id, *, actor):
        return SourceCheckResult(
            datetime.now(UTC),
            "unavailable" if source_id == failed_id else "healthy",
            http_status=503 if source_id == failed_id else 200,
        )

    service.check_source.side_effect = check
    result = await configure_sources(service, sources, poll_seconds=60)
    assert len(result) == 9
    assert sum(item["enabled"] for item in result) == 8
    assert next(item for item in result if item["source"] == "CoinDesk")["enabled"] is False
    baseline_names = {source.name for source in source_catalog()}
    optional_ids = {source.id for source in sources if source.name not in baseline_names}
    enabled_ids = {
        call.args[0]
        for call in service.patch_source.await_args_list
        if call.args[1] == {"enabled": True}
    }
    disabled_ids = {
        call.args[0]
        for call in service.patch_source.await_args_list
        if call.args[1] == {"enabled": False}
    }
    assert not enabled_ids & optional_ids
    assert optional_ids <= disabled_ids
    assert failed_id in disabled_ids
    assert service.check_source.await_count == 9


async def test_owner_modified_source_refuses_all_changes():
    sources = _sources()
    sources[-1] = sources[-1].model_copy(update={"url": "https://owner.example/feed"})
    service = AsyncMock(spec=ContextApiService)
    with pytest.raises(RuntimeError, match="owner-modified"):
        await configure_sources(service, sources)
    service.patch_source.assert_not_awaited()
    service.check_source.assert_not_awaited()


async def test_normal_configuration_restores_catalog_intervals_after_acceptance():
    sources = [source.model_copy(update={"poll_interval_seconds": 60}) for source in _sources()]
    service = AsyncMock(spec=ContextApiService)
    service.check_source.return_value = SourceCheckResult(datetime.now(UTC), "healthy")
    results = await configure_sources(service, sources)
    expected = {source.name: source.poll_interval_seconds for source in source_catalog()}
    assert {result["source"]: result["poll_interval_seconds"] for result in results} == expected
    assert all(result["enabled"] for result in results)
