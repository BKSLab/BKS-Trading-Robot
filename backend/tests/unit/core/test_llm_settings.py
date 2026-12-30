"""LLM settings have explicit limits and no activation through implicit credentials."""

from decimal import Decimal

import pytest
from pydantic import ValidationError
from src.core.llm_settings import LlmSettings


def test_default_llm_is_disabled_and_uses_separate_light_and_complex_models():
    settings = LlmSettings(_env_file=None)
    assert settings.enabled is False
    assert settings.api_url == "https://polza.ai/api/v1/chat/completions"
    assert settings.model_news_extract == "qwen/qwen3-30b-a3b-instruct-2507"
    assert settings.model_news_match == settings.model_news_extract
    assert settings.model_news_summary == settings.model_news_extract
    assert settings.model_explanation == settings.model_news_extract
    assert settings.model_situation == "deepseek/deepseek-v4.1-flash-1214"
    assert settings.model_decision == settings.model_situation
    assert settings.budget_currency == "RUB"
    assert settings.request_cost_ceiling == Decimal("5")


def test_env_prefix_and_secret_representation(monkeypatch):
    monkeypatch.setenv("LLM_API_KEY", "fixture-llm-secret")
    monkeypatch.setenv("LLM_MODEL_DECISION", "fixture/decision")
    monkeypatch.setenv("MODEL_NEWS_EXTRACT", "unrelated-model")
    settings = LlmSettings(_env_file=None)
    assert settings.api_key.get_secret_value() == "fixture-llm-secret"
    assert settings.model_decision == "fixture/decision"
    assert settings.model_news_extract != "unrelated-model"
    assert "fixture-llm-secret" not in repr(settings)


@pytest.mark.parametrize(
    "values",
    [
        {"timeout_seconds": 121},
        {"timeout_seconds": 0},
        {"run_timeout_seconds": 601},
        {"timeout_seconds": float("inf")},
        {"worker_poll_seconds": float("nan")},
        {"max_concurrency": 0},
        {"max_input_bytes": 262145},
        {"max_output_tokens": 0},
        {"retries": 0},
        {"retries": 6},
        {"daily_budget": "NaN"},
        {"run_budget": -1},
        {"request_cost_ceiling": 0},
        {"budget_currency": "rub"},
        {"lease_seconds": 300},
        {"model_decision": " "},
        {"max_daily_requests": 0},
        {"proposal_fee_reserve_rate": "Infinity"},
        {"proposal_fee_reserve_rate": "1.01"},
        {"api_url": "https://user:password@provider.invalid/chat"},
        {"api_url": "https://provider.invalid/chat?api_key=fixture-secret"},
        {"api_url": "file:///fixture"},
    ],
)
def test_settings_reject_unbounded_or_invalid_resources(values):
    with pytest.raises(ValidationError):
        LlmSettings(_env_file=None, **values)


def test_missing_key_can_be_reported_by_service_without_blocking_startup():
    assert LlmSettings(_env_file=None, enabled=True, api_key=None).api_key is None
