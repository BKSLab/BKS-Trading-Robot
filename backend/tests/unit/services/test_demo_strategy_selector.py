"""Exercise the half-hour selector without network calls or billable reservations."""

import json
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
from src.core.autopilot_settings import AutopilotSettings
from src.core.llm_settings import LlmSettings
from src.core.strategy_settings import StrategyResearchSettings
from src.dependencies.demo_strategy_selector import build_demo_strategy_selector
from src.dependencies.strategy_research import build_strategy_selector
from src.domain.autopilot import configured_hour_trade_plan
from src.domain.strategies.contracts import LEGACY_STRATEGY_IDS, STRATEGY_IDS, StrategyContext
from src.exceptions.llm import LlmApiRequestError
from src.services.demo_strategy_selector import DemoStrategyWindowSelector, WindowModelAnswer
from tests.unit.domain import test_scalping as facts


def _policy():
    return AutopilotSettings(
        _env_file=None,
        enabled=True,
        selection_mode="llm",
        selection_review_seconds=1800,
        all_strategy_demo=True,
        max_run_seconds=7200,
        signal_mode="scalp_demo",
        watch_symbols=("ETHUSDT", "BTCUSDT", "SOLUSDT"),
        interval_seconds=10,
        entry_timeout_seconds=10,
        max_hold_seconds=300,
        max_price_deviation_percent="0.1",
    )


def _inputs(symbols=("ETHUSDT",)):
    contexts = {
        symbol: StrategyContext(
            symbol=symbol,
            as_of=facts.NOW,
            book_continuous=True,
            book=facts.book().model_copy(update={"symbol": symbol}),
            candles_1m=tuple(c.model_copy(update={"symbol": symbol}) for c in facts.candles()),
        )
        for symbol in symbols
    }
    news = {
        "ETHUSDT": {
            "snapshot_id": 7,
            "risk": "normal",
            "trends": ["macro_upcoming"],
            "news_shock": False,
            "as_of": facts.NOW.isoformat(),
            "generated_at": facts.NOW.isoformat(),
            "valid_until": (facts.NOW + timedelta(minutes=5)).isoformat(),
            "text": "excluded publication",
        }
    }
    return contexts, news


def _selector(inputs, picks=(), **settings):
    choose = AsyncMock(
        return_value=WindowModelAnswer(picks=picks, cost_amount="0.05", cost_currency="RUB")
    )
    reserve = AsyncMock(return_value=True)
    selector = DemoStrategyWindowSelector(
        StrategyResearchSettings(_env_file=None, enabled=True, selector_enabled=True, **settings),
        lambda: inputs,
        choose,
        reserve,
        model="deepseek/test",
        max_input_bytes=65536,
        utc_now=lambda: facts.NOW,
    )
    return selector, choose, reserve


@pytest.mark.asyncio
async def test_window_selector_sends_only_supported_facts_and_returns_auditable_plan():
    policy = _policy()
    picks = [
        {"symbol": "ETHUSDT", "strategy": "orderbook_imbalance"},
        {"symbol": "BTCUSDT", "strategy": "impulse"},
    ]
    selector, choose, reserve = _selector(_inputs(policy.watch_symbols), picks)
    audit = (await selector.select(policy)).model_dump(mode="json")
    assert audit["picks"] == picks
    assert (audit["cost_amount"], audit["cost_currency"]) == ("0.05", "RUB")
    assert (audit["model_status"], audit["reason"], audit["model_attempted"]) == (
        "success",
        "selected",
        True,
    )
    reserve.assert_awaited_once_with(facts.NOW, int(facts.NOW.timestamp()) // 1800)
    payload = choose.await_args.args[0]
    assert "excluded publication" not in payload
    pair = json.loads(payload)["pairs"][0]
    assert pair["allowed_strategies"] == [*STRATEGY_IDS, *LEGACY_STRATEGY_IDS]
    assert pair["news"] == audit["candidates"][0]["news"]
    assert len(pair["minutes"]) == 12


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "picks",
    [
        [("ETHUSDT", "pullback")],
        [("XRPUSDT", "impulse")],
        [("ETHUSDT", "impulse"), ("ETHUSDT", "microtrend")],
        [("ETHUSDT", "impulse"), ("BTCUSDT", "pullback"), ("SOLUSDT", "rebound")],
    ],
)
async def test_reject_entire_response_for_duplicates_excess_or_unoffered_choices(picks):
    policy = _policy()
    selector, _, _ = _selector(
        _inputs(policy.watch_symbols),
        [{"symbol": symbol, "strategy": strategy} for symbol, strategy in picks],
        markets={"ETHUSDT": {"active": ["microtrend"]}},
    )
    result = await selector.select(policy)
    assert not result.picks and result.model_status == "invalid_response"


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["future", "expired", "shock", "stale", "unclosed", "book"])
async def test_bad_facts_do_not_consume_budget(failure):
    contexts, news = _inputs()
    context = contexts["ETHUSDT"]
    if failure == "future":
        news["ETHUSDT"]["generated_at"] = facts.NOW + timedelta(seconds=1)
    if failure == "expired":
        news["ETHUSDT"]["valid_until"] = facts.NOW
    if failure == "shock":
        news["ETHUSDT"]["news_shock"] = True
    if failure == "stale":
        contexts["ETHUSDT"] = context.model_copy(update={"as_of": facts.NOW - timedelta(minutes=2)})
    if failure == "unclosed":
        context.candles_1m[-1].is_closed = False
    if failure == "book":
        contexts["ETHUSDT"] = context.model_copy(update={"book_continuous": False})
    selector, choose, reserve = _selector((contexts, news))
    result = await selector.select(_policy())
    assert result.reason == "no_eligible_pairs" and not result.picks
    choose.assert_not_awaited()
    reserve.assert_not_awaited()


@pytest.mark.asyncio
async def test_abstention_and_denied_reservation_never_fallback():
    selector, choose, reserve = _selector(_inputs())
    first = await selector.select(_policy())
    assert not first.picks and first.reason == "abstain" and first.model_attempted
    reserve.return_value = False
    blocked = await selector.select(_policy())
    assert not blocked.picks and blocked.model_status == "budget_blocked"
    assert not blocked.model_attempted
    choose.assert_awaited_once()


@pytest.mark.asyncio
async def test_demo_rank_limits_choices_and_uses_fresh_fallback_after_provider_failure():
    policy = _policy().model_copy(
        update={"rank_by_recent_signals": True, "rank_fallback_on_abstain": True}
    )
    selector, choose, _ = _selector(_inputs(("ETHUSDT", "BTCUSDT")))
    selector._recent_ready = lambda symbol, strategy, at: (
        3 if (symbol, strategy) == ("ETHUSDT", "orderbook_imbalance") else 0
    )
    choose.side_effect = LlmApiRequestError(code="llm_invalid_response")
    result = await selector.select(policy)
    assert result.model_attempted and result.model_status == "invalid_response"
    assert not result.picks
    assert result.candidates[0].allowed_strategies == ("orderbook_imbalance",)
    assert [row.symbol for row in result.candidates] == ["ETHUSDT"]
    configuration = policy.model_dump(mode="json") | {
        "hour_selection": result.model_dump(mode="json")
    }
    assert configured_hour_trade_plan(configuration) == (
        "ranking",
        {"ETHUSDT": "orderbook_imbalance"},
    )
    assert configured_hour_trade_plan(configuration | {"rank_fallback_on_abstain": False}) == (
        "none",
        {},
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("status,expected", [(503, "provider_error"), (200, "invalid_response")])
async def test_one_shared_reservation_no_background_or_retry(monkeypatch, status, expected):
    settings = SimpleNamespace(
        strategies=StrategyResearchSettings(_env_file=None, enabled=True, selector_enabled=True),
        llm=LlmSettings(_env_file=None, api_key="fixture", retries=3),
        autopilot=_policy(),
    )
    reserve = AsyncMock(return_value=True)
    monkeypatch.setattr("src.dependencies.strategy_research.reserve_selector_attempt", reserve)
    sessions = MagicMock()
    session = sessions.return_value.__aenter__.return_value
    session.begin = MagicMock()
    requests = []

    def respond(request):
        requests.append(request)
        return httpx.Response(status, json={"choices": [{"message": {"content": "{}"}}]})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as transport:
        assert build_strategy_selector(settings, sessions, transport) is None
        selector = build_demo_strategy_selector(settings, sessions, transport, _inputs)
        monkeypatch.setattr(selector, "_now", lambda: facts.NOW)
        answer = await selector.select(settings.autopilot)
    assert answer.model_status == expected and answer.model_attempted and not answer.picks
    reserve.assert_awaited_once()
    assert len(requests) == 1
    assert json.loads(requests[0].content)["reasoning"] == {"enabled": False}
