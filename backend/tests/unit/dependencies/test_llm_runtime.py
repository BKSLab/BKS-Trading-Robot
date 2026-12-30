"""Runtime fingerprints bind saved analysis to current risk limits, without secrets."""

import json
from decimal import Decimal
from unittest.mock import Mock

import pytest
from src.core.autopilot_settings import AutopilotSettings
from src.core.llm_settings import LlmSettings
from src.core.settings import (
    AppSettings,
    BybitSettings,
    NewsSettings,
    RiskSettings,
    Settings,
    TradingMode,
)
from src.dependencies import llm_runtime


def settings(
    max_notional: str = "10",
    api_key: str = "fixture-first-secret",
    news_key: str = "fixture-first-news-secret",
) -> Settings:
    # Build only the groups used by the fingerprint; never read a local .env file.
    result = object.__new__(Settings)
    result.app = AppSettings(_env_file=None, preview_mode=False)
    result.bybit = BybitSettings(_env_file=None, trading_mode=TradingMode.PAPER)
    result.risk = RiskSettings(_env_file=None, risk_max_order_notional=Decimal(max_notional))
    result.llm = LlmSettings(_env_file=None, api_key=api_key)
    result.news = NewsSettings(_env_file=None, coingecko_demo_api_key=news_key)
    return result


def test_runtime_fingerprint_changes_when_hard_notional_limit_is_lowered():
    original = settings("10")
    stricter = settings("5")
    assert llm_runtime.runtime_configuration_hash(original) != (
        llm_runtime.runtime_configuration_hash(stricter)
    )


def test_runtime_fingerprint_ignores_key_rotation_and_hashes_no_secret(monkeypatch):
    hash_inputs = []
    real_sha256 = llm_runtime.hashlib.sha256

    def record_hash(value):
        hash_inputs.append(value)
        return real_sha256(value)

    monkeypatch.setattr(llm_runtime.hashlib, "sha256", record_hash)
    original = llm_runtime.runtime_configuration_hash(settings())
    rotated = llm_runtime.runtime_configuration_hash(
        settings(api_key="fixture-second-secret", news_key="fixture-second-news-secret")
    )
    assert original == rotated
    assert hash_inputs
    assert b"fixture-first-secret" not in b"".join(hash_inputs)
    assert b"fixture-second-secret" not in b"".join(hash_inputs)
    assert b"fixture-first-news-secret" not in b"".join(hash_inputs)
    assert b"fixture-second-news-secret" not in b"".join(hash_inputs)
    context_hash_inputs = [
        json.loads(value) for value in hash_inputs if b'"news_pipeline"' in value
    ]
    assert context_hash_inputs
    assert all(
        value["news_pipeline"] == settings().news.pipeline.model_dump(mode="json")
        for value in context_hash_inputs
    )


@pytest.mark.parametrize(
    "changed",
    [{"version": "2"}, {"snapshot_history_hours": 24}, {"burst_ratio": Decimal("3")}],
)
def test_runtime_fingerprint_binds_the_entire_context_policy(changed):
    original = settings()
    changed_settings = settings()
    changed_settings.news.pipeline = original.news.pipeline.model_copy(update=changed)
    assert llm_runtime.runtime_configuration_hash(original) != (
        llm_runtime.runtime_configuration_hash(changed_settings)
    )


async def test_production_composition_requires_the_current_context_policy(monkeypatch):
    runtime_settings = settings()
    runtime_settings.autopilot = AutopilotSettings(_env_file=None, enabled=False)
    builder = Mock(wraps=llm_runtime.LlmInputBuilder)
    monkeypatch.setattr(llm_runtime, "LlmInputBuilder", builder)
    resources = llm_runtime.build_llm_resources(
        runtime_settings,
        sessions=Mock(),
        snapshots=Mock(),
        market=Mock(),
        account=Mock(),
        instruments=Mock(),
    )
    try:
        context_policy = builder.call_args.args[-1]
        assert context_policy.expected_context_config == (
            runtime_settings.news.pipeline.model_dump(mode="json")
        )
    finally:
        await resources.close()
