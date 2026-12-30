"""DEMO source setup stays isolated and reports partial public admission honestly."""

import json
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from scripts import configure_demo_context as setup
from scripts.configure_preview_news import configure_sources
from src.exceptions import DomainValidationError
from src.infrastructure.news.sources import source_catalog
from src.services.context_api import ContextApiService
from src.services.ports.context_api import SourceCheckResult


def profile(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    for key, value in {
        "TRADING_MODE": "demo",
        "POSTGRES_DB": "bks_trading_demo",
        "APP_PREVIEW_MODE": "false",
        "BYBIT_OBSERVATION_ENABLED": "false",
    }.items():
        monkeypatch.setenv(key, value)


@pytest.mark.parametrize(
    "changes",
    [
        {"TRADING_MODE": "paper"},
        {"TRADING_MODE": "live"},
        {"TRADING_MODE": "testnet"},
        {"POSTGRES_DB": "bks_trading"},
        {"POSTGRES_DB": "bks_trading_preview"},
        {"APP_PREVIEW_MODE": "true"},
        {"BYBIT_OBSERVATION_ENABLED": "true"},
        {"APP_PREVIEW_MODE": None},
        {"BYBIT_OBSERVATION_ENABLED": None},
    ],
)
async def test_profile_guard_precedes_settings_and_db(monkeypatch, tmp_path, changes):
    profile(monkeypatch, tmp_path)
    for key, value in changes.items():
        if value is None:
            monkeypatch.delenv(key)
        else:
            monkeypatch.setenv(key, value)
    settings = AsyncMock()
    monkeypatch.setattr(setup, "get_settings", settings)
    with pytest.raises(RuntimeError, match="isolated"):
        await setup.run()
    settings.assert_not_called()


def test_valid_profile_requires_no_dotenv(monkeypatch, tmp_path):
    profile(monkeypatch, tmp_path)
    setup.require_demo_environment()
    (tmp_path / ".env").write_text("do-not-load-mainnet-settings", encoding="utf-8")
    with pytest.raises(RuntimeError, match="isolated"):
        setup.require_demo_environment()


@pytest.mark.parametrize("database", ["bks_trading", "bks_trading_preview", "bks_trading_demo"])
async def test_actual_database_identity_is_checked_before_writes(database):
    connection = SimpleNamespace(scalar=AsyncMock(return_value=database))
    context = AsyncMock()
    context.__aenter__.return_value = connection
    engine = SimpleNamespace(connect=lambda: context)
    if database == setup.DATABASE:
        await setup.require_demo_database(engine)
    else:
        with pytest.raises(RuntimeError, match="Connected database"):
            await setup.require_demo_database(engine)
    connection.scalar.assert_awaited_once()


def sources():
    return [
        source.model_copy(update={"id": index}) for index, source in enumerate(source_catalog(), 1)
    ]


async def test_one_healthy_source_is_enough_and_all_changes_use_demo_actor(capsys):
    catalog = sources()
    service = AsyncMock(spec=ContextApiService)

    async def check(source_id, *, actor):
        return SourceCheckResult(
            datetime.now(UTC),
            "healthy" if source_id == catalog[-1].id else "unavailable",
            http_status=200 if source_id == catalog[-1].id else 503,
            error_code=None if source_id == catalog[-1].id else "http_503",
        )

    service.check_source.side_effect = check
    report = await setup.configure_demo_sources(service, catalog)
    assert report["status"] == "limited" and report["enabled_sources"] == 1
    assert len(report["limitations"]) == len(catalog) - 1
    assert service.check_source.await_count == len(catalog)
    assert all(call.kwargs["actor"] == setup.ACTOR for call in service.check_source.await_args_list)
    assert all(call.kwargs["actor"] == setup.ACTOR for call in service.patch_source.await_args_list)
    assert all(
        set(call.args[1]) <= {"enabled", "poll_interval_seconds"}
        for call in service.patch_source.await_args_list
    )
    assert json.loads(capsys.readouterr().out.splitlines()[-1]) == report


async def test_dns_admission_failure_is_disabled_while_other_sources_continue(capsys):
    service = AsyncMock(spec=ContextApiService)
    catalog = sources()

    async def check(source_id, *, actor):
        if source_id == catalog[0].id:
            raise DomainValidationError("unsafe upstream detail fixture-secret")
        return SourceCheckResult(datetime.now(UTC), "healthy", http_status=200)

    service.check_source.side_effect = check
    report = await setup.configure_demo_sources(service, catalog)
    assert report["enabled_sources"] == len(catalog) - 1
    assert "DomainValidationError" in report["limitations"][0]
    assert "fixture-secret" not in capsys.readouterr().out
    service.patch_source.assert_any_await(catalog[0].id, {"enabled": False}, actor=setup.ACTOR)


async def test_zero_healthy_sources_report_limitations_and_fail(capsys):
    service = AsyncMock(spec=ContextApiService)
    service.check_source.return_value = SourceCheckResult(
        datetime.now(UTC), "degraded", error_code="partial_batch"
    )
    with pytest.raises(RuntimeError, match="At least one"):
        await setup.configure_demo_sources(service, sources())
    report = json.loads(capsys.readouterr().out.splitlines()[-1])
    assert report["status"] == "unavailable" and report["enabled_sources"] == 0
    assert len(report["limitations"]) == 9


async def test_preview_default_stays_strict_on_admission_errors():
    service = AsyncMock(spec=ContextApiService)
    service.check_source.side_effect = DomainValidationError("rejected")
    with pytest.raises(DomainValidationError):
        await configure_sources(service, sources())


def test_cli_error_output_contains_only_a_fixed_exception_type(monkeypatch, capsys):
    async def fail():
        raise RuntimeError("fixture-password fixture-provider-key")

    monkeypatch.setattr(setup, "run", fail)
    with pytest.raises(SystemExit) as stopped:
        setup.main()
    assert stopped.value.code == 1
    assert json.loads(capsys.readouterr().out) == {"status": "error", "error_type": "RuntimeError"}
