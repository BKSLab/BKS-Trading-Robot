import json
from datetime import timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from src.core.autopilot_settings import AutopilotSettings
from src.core.llm_settings import LlmSettings
from src.domain.scalp_selection_history import ScalpSignalCoverage
from src.domain.scalping import ScalpEvaluation
from src.domain.trading.enums import OrderSide
from src.domain.trading.models import FeeRate
from src.exceptions import RepositoryError
from src.exceptions.llm import LlmBudgetExceededError
from src.infrastructure.llm.scalp_selection import SCALP_SELECTION_MODEL, ScalpSelectionModel
from src.services.scalp_selection import (
    ScalpHourSelector,
    ScalpSelectionCall,
    ScalpSelectionCandidate,
    ScalpSelectionNews,
)
from src.services.scalping import ScalpMarketObservation
from tests.unit.domain import test_scalping as market

WATCH = ("BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "ADAUSDT", "LINKUSDT")


def policy():
    return AutopilotSettings(
        _env_file=None,
        signal_mode="scalp_demo",
        selection_mode="llm",
        watch_symbols=WATCH,
        symbols=("BTCUSDT", "ETHUSDT"),
        max_positions=2,
        max_completed_cycles=4,
        target_notional="10",
        interval_seconds=5,
        poll_seconds=0.5,
        max_hold_seconds=180,
        entry_timeout_seconds=10,
        max_price_deviation_percent=".05",
    )


def facts(symbol, *, width=".35", candle_count=60, continuous=True, flow_side=OrderSide.SELL):
    end = market.NOW.replace(second=0, microsecond=0)
    half = Decimal(width) / 2
    candles = tuple(
        market.candles()[0].model_copy(
            update={
                "symbol": symbol,
                "open_time": end - timedelta(minutes=candle_count - index),
                "open": Decimal(100),
                "close": Decimal(100),
                "high": Decimal(100) + half,
                "low": Decimal(100) - half,
            }
        )
        for index in range(candle_count)
    )
    book = market.book().model_copy(update={"symbol": symbol})
    # Deliberately negative book/flow direction. Neither should exclude an hourly candidate.
    book = book.model_copy(
        update={"asks": [level.model_copy(update={"qty": Decimal(100)}) for level in book.asks]}
    )
    trades = tuple(
        trade.model_copy(update={"symbol": symbol, "side": flow_side}) for trade in market.trades()
    )
    return ScalpMarketObservation(
        candles=candles,
        book=book,
        trades=trades,
        instrument=market.instrument().model_copy(
            update={"symbol": symbol, "base_coin": symbol.removesuffix("USDT")}
        ),
        fee=FeeRate(
            symbol=symbol, environment="demo", maker_fee_rate=".001", taker_fee_rate=".001"
        ),
        as_of=market.NOW,
        history_cutoff=end,
        flow_continuity=continuous,
    )


def sources():
    async def observe(symbol, _):
        return {
            "BTCUSDT": facts("BTCUSDT", width=".33"),
            "ETHUSDT": facts("ETHUSDT"),
            "SOLUSDT": facts("SOLUSDT", candle_count=59),
            "XRPUSDT": facts("XRPUSDT", continuous=False),
            "ADAUSDT": facts("ADAUSDT", width=".12"),
            "LINKUSDT": facts("LINKUSDT"),
        }[symbol]

    return SimpleNamespace(observe_market=AsyncMock(side_effect=observe))


def llm_settings(**changes):
    return LlmSettings(_env_file=None, api_key="fixture-polza", **changes)


def response(picks):
    return httpx.Response(
        200, json={"choices": [{"message": {"content": json.dumps({"picks": picks})}}]}
    )


async def test_review_retries_unavailable_fee_and_omits_late_news():
    observed = sources()
    original = observed.observe_market.side_effect
    attempts = 0

    async def observe(symbol, settings):
        nonlocal attempts
        if symbol == "ETHUSDT":
            attempts += 1
            if attempts == 1:
                return ScalpEvaluation(
                    action="no_trade",
                    as_of=market.NOW,
                    strategy=None,
                    valid_until=market.NOW + timedelta(seconds=10),
                    proposed_trade=None,
                    reason_codes=["scalp_fee_unavailable"],
                    features={},
                )
        return await original(symbol, settings)

    observed.observe_market.side_effect = observe
    timely = ScalpSelectionNews(
        symbol="BTCUSDT",
        snapshot_id=3,
        as_of=market.NOW - timedelta(minutes=1),
        generated_at=market.NOW,
        valid_until=market.NOW + timedelta(minutes=1),
        health="ok",
        market_risk="elevated",
        upcoming_topics=("macro_scheduled",),
        recent_topics=(),
        trend_kinds=(),
    )
    late = timely.model_copy(
        update={"symbol": "ETHUSDT", "generated_at": market.NOW + timedelta(seconds=1)}
    )

    def request(http_request):
        body = json.loads(http_request.content)
        context = json.loads(body["messages"][1]["content"])
        assert {item["symbol"] for item in context["qualified"]} >= {"BTCUSDT", "ETHUSDT"}
        assert {item["symbol"] for item in context["excluded"]} == {"SOLUSDT", "XRPUSDT"}
        assert [item["symbol"] for item in context["news"]] == ["BTCUSDT"]
        return response([{"symbol": "ETHUSDT", "strategy": "rebound"}])

    async with httpx.AsyncClient(transport=httpx.MockTransport(request)) as client:
        selector = ScalpHourSelector(
            observed,
            ScalpSelectionModel(client, llm_settings()),
            utc_now=lambda: market.NOW,
            news=AsyncMock(return_value=(timely, late)),
        )
        result = await selector.select(
            policy().model_copy(update={"selection_review_seconds": 1800})
        )
    assert attempts == 2 and result.news_context == (timely,)
    assert result.picks[0].strategy == "rebound"


@pytest.mark.parametrize(("output_limit", "expected_limit"), [(3500, 2000), (256, 256)])
async def test_same_observations_rank_six_and_only_eligible_are_sent_once(
    output_limit, expected_limit
):
    requests, reservations = [], []
    original = sources()

    def request(http_request):
        body = json.loads(http_request.content)
        requests.append(body)
        candidates = json.loads(body["messages"][1]["content"])
        symbols = [row["symbol"] for row in candidates]
        assert symbols == ["ETHUSDT", "LINKUSDT", "BTCUSDT", "ADAUSDT"]
        assert candidates[0]["taker_fee"] == "0.001"
        assert candidates[0]["target_notional"] == "10"
        assert candidates[0]["flow_buy_ratio"] == "0.0000"
        assert Decimal(candidates[0]["book_imbalance"]) < 0
        assert Decimal(candidates[0]["movement_bps"]) > Decimal(
            candidates[0]["round_trip_cost_bps"]
        )
        return response(
            [
                {"symbol": "LINKUSDT", "strategy": "rebound"},
                {"symbol": "BTCUSDT", "strategy": "impulse"},
            ]
        )

    async def reserve(amount, currency):
        reservations.append((amount, currency))

    async with httpx.AsyncClient(transport=httpx.MockTransport(request)) as client:
        model = ScalpSelectionModel(
            client,
            llm_settings(enabled=False, retries=5, max_output_tokens=output_limit),
            reserve=reserve,
        )
        result = await ScalpHourSelector(original, model, utc_now=lambda: market.NOW).select(
            policy()
        )

    assert original.observe_market.await_count == 6
    assert len(requests) == 1
    assert requests[0]["model"] == SCALP_SELECTION_MODEL
    assert requests[0]["response_format"] == {"type": "json_object"}
    assert requests[0]["max_completion_tokens"] == expected_limit
    assert reservations == [(Decimal(5), "RUB")]
    assert (
        result.model_attempted and result.model_status == "success" and result.reason == "selected"
    )
    assert result.selected_at == market.NOW
    assert [row.symbol for row in result.ranking] == ["ETHUSDT", "LINKUSDT"]
    assert [(row.symbol, row.strategy) for row in result.picks] == [
        ("LINKUSDT", "rebound"),
        ("BTCUSDT", "impulse"),
    ]
    by_symbol = {row.symbol: row for row in result.candidates}
    assert by_symbol["SOLUSDT"].reason_codes == ("selection_requires_60_closed_candles",)
    assert by_symbol["XRPUSDT"].reason_codes == ("scalp_flow_continuity_unavailable",)
    assert by_symbol["ADAUSDT"].eligible and by_symbol["ADAUSDT"].movement_to_cost < 1


@pytest.mark.parametrize(
    ("answer", "reason", "status"),
    [
        ([], "abstain", "success"),
        ([{"symbol": "SOLUSDT", "strategy": "rebound"}], "invalid_response", "invalid_response"),
        ([{"symbol": "ETHUSDT", "strategy": "breakout"}], "invalid_response", "invalid_response"),
        (
            [{"symbol": "ETHUSDT", "strategy": "rebound", "qty": "50"}],
            "invalid_response",
            "invalid_response",
        ),
        (
            [
                {"symbol": "ETHUSDT", "strategy": "rebound"},
                {"symbol": "ETHUSDT", "strategy": "impulse"},
            ],
            "invalid_response",
            "invalid_response",
        ),
        (None, "model_error", "provider_error"),
    ],
)
async def test_abstain_failure_and_untrusted_output_do_not_promote_baseline(answer, reason, status):
    calls = []

    def request(http_request):
        calls.append(http_request)
        return httpx.Response(503) if answer is None else response(answer)

    async with httpx.AsyncClient(transport=httpx.MockTransport(request)) as client:
        model = ScalpSelectionModel(client, llm_settings(retries=5))
        result = await ScalpHourSelector(sources(), model, utc_now=lambda: market.NOW).select(
            policy()
        )

    assert len(calls) == 1
    assert result.model_attempted and result.model_status == status and result.reason == reason
    assert not result.picks and len(result.ranking) == 2


async def test_no_suitable_pair_does_not_call_model():
    async def observe(symbol, _):
        return facts(symbol, continuous=None)

    model = SimpleNamespace(model_id=SCALP_SELECTION_MODEL, choose=AsyncMock())
    result = await ScalpHourSelector(
        SimpleNamespace(observe_market=observe),
        model,
        utc_now=lambda: market.NOW,
    ).select(policy())
    model.choose.assert_not_awaited()
    assert result.reason == "no_eligible_pairs"
    assert not result.model_attempted and not result.picks and not result.ranking


def recent_coverage(symbol, observed_minutes=32, raw_buy_minutes=0):
    return ScalpSignalCoverage(
        symbol=symbol,
        observed_minutes=observed_minutes,
        raw_buy_minutes=raw_buy_minutes,
        last_closed_at=market.NOW.replace(second=0) - timedelta(minutes=20)
        if observed_minutes
        else None,
    )


def test_recent_buy_ties_consider_spread_then_both_sides_of_depth_then_motion():
    rows = []
    for symbol, spread, bid, ask, motion in (
        ("SOLUSDT", "1.1", "8000", "8000", "3"),
        ("BTCUSDT", "1.0", "1500", "1300", "2"),
        ("ETHUSDT", "1.0", "1000", "2000", "5"),
        ("XRPUSDT", "1.0", "1500", "1300", "3"),
        ("LINKUSDT", "1.0", "1500", "1300", "3"),
    ):
        rows.append(
            ScalpSelectionCandidate(
                symbol=symbol,
                as_of=market.NOW,
                spread_bps=spread,
                bid_depth_quote=bid,
                ask_depth_quote=ask,
                movement_to_cost=motion,
                recent_signal_history=recent_coverage(symbol, raw_buy_minutes=5),
            )
        )
    ranked = sorted(rows, key=ScalpHourSelector._recent_key)
    assert [row.symbol for row in ranked] == [
        "LINKUSDT",
        "XRPUSDT",
        "BTCUSDT",
        "ETHUSDT",
        "SOLUSDT",
    ]


async def test_recent_unique_buy_minutes_defeat_movement_ranking_and_are_sent_once():
    coverage = (
        recent_coverage("BTCUSDT", raw_buy_minutes=5),
        recent_coverage("ETHUSDT", raw_buy_minutes=1),
        recent_coverage("ADAUSDT", raw_buy_minutes=8),
        recent_coverage("LINKUSDT", raw_buy_minutes=1),
    )
    read = AsyncMock(return_value=coverage)
    bodies = []

    def request(http_request):
        body = json.loads(http_request.content)
        bodies.append(body)
        candidates = json.loads(body["messages"][1]["content"])
        assert [row["symbol"] for row in candidates] == [
            "ADAUSDT",
            "BTCUSDT",
            "ETHUSDT",
            "LINKUSDT",
        ]
        assert all(row["recent_history_comparable"] is True for row in candidates)
        assert candidates[0]["recent_signal_history"]["raw_buy_minutes"] == 8
        return response([])

    async with httpx.AsyncClient(transport=httpx.MockTransport(request)) as client:
        model = ScalpSelectionModel(client, llm_settings())
        result = await ScalpHourSelector(
            sources(), model, recent_signals=read, utc_now=lambda: market.NOW
        ).select(policy().model_copy(update={"rank_by_recent_signals": True}))
    read.assert_awaited_once_with(WATCH, market.NOW)
    assert result.rank_method == "recent_raw_buy_minutes"
    assert result.recent_history.status == "sufficient"
    assert result.recent_history.coverage == coverage
    assert result.recent_history.window_start == market.NOW - timedelta(hours=1)
    assert result.recent_history.cutoff == market.NOW
    assert [row.symbol for row in result.ranking] == ["ADAUSDT", "BTCUSDT"]
    assert not result.picks and result.reason == "abstain" and len(bodies) == 1


@pytest.mark.parametrize("reason", ["incomplete", "invalid", "db_unavailable"])
async def test_unreliable_recent_history_falls_back_to_the_current_movement_data(reason):
    rows = (
        recent_coverage("BTCUSDT", raw_buy_minutes=8),
        recent_coverage("ETHUSDT"),
        recent_coverage("ADAUSDT", raw_buy_minutes=5),
        recent_coverage("LINKUSDT", observed_minutes=29),
    )
    requests = []

    def request(http_request):
        requests.append(http_request)
        body = json.loads(http_request.content)
        candidates = json.loads(body["messages"][1]["content"])
        assert [row["symbol"] for row in candidates] == [
            "ETHUSDT",
            "LINKUSDT",
            "BTCUSDT",
            "ADAUSDT",
        ]
        assert all("recent_signal_history" not in row for row in candidates)
        return response([])

    async def read(_symbols, _cutoff):
        if reason == "db_unavailable":
            raise RepositoryError("fixture database unavailable")
        if reason == "invalid":
            return (*rows, rows[0])
        return rows

    async with httpx.AsyncClient(transport=httpx.MockTransport(request)) as client:
        result = await ScalpHourSelector(
            sources(),
            ScalpSelectionModel(client, llm_settings()),
            recent_signals=read,
            utc_now=lambda: market.NOW,
        ).select(policy().model_copy(update={"rank_by_recent_signals": True}))
    assert result.rank_method == "movement_to_cost"
    assert result.recent_history.status == (
        "insufficient_coverage" if reason == "incomplete" else "unavailable"
    )
    assert [item.symbol for item in result.ranking] == ["ETHUSDT", "LINKUSDT"]
    assert not result.picks and len(requests) == 1


async def test_budget_rejection_keeps_baseline_without_provider_call():
    def request(_):
        pytest.fail("No network call is permitted after a budget refusal.")

    async def reserve(_amount, _currency):
        raise LlmBudgetExceededError

    async with httpx.AsyncClient(transport=httpx.MockTransport(request)) as client:
        model = ScalpSelectionModel(client, llm_settings(), reserve=reserve)
        result = await ScalpHourSelector(sources(), model, utc_now=lambda: market.NOW).select(
            policy()
        )

    assert result.reason == "budget_unavailable"
    assert result.model_status == "budget_blocked"
    assert not result.model_attempted and not result.picks and result.ranking


async def test_market_filters_keep_model_away_from_bad_book_and_order_minimums():
    async def observe(symbol, _):
        candidate = facts(symbol)
        if symbol == "ETHUSDT":
            instrument = candidate.instrument.model_copy(update={"min_order_amt": Decimal("12")})
            return ScalpMarketObservation(**{**vars(candidate), "instrument": instrument})
        old = market.NOW - timedelta(seconds=10)
        book = candidate.book.model_copy(update={"exchange_time": old, "received_at": old})
        return ScalpMarketObservation(**{**vars(candidate), "book": book})

    choose = AsyncMock(return_value=ScalpSelectionCall(status="success", attempted=True))
    model = SimpleNamespace(model_id=SCALP_SELECTION_MODEL, choose=choose)
    result = await ScalpHourSelector(
        SimpleNamespace(observe_market=observe),
        model,
        utc_now=lambda: market.NOW,
    ).select(policy())
    choose.assert_not_awaited()
    by_symbol = {row.symbol: row for row in result.candidates}
    assert "scalp_entry_below_minimum" in by_symbol["ETHUSDT"].reason_codes
    assert "scalp_book_stale" in by_symbol["BTCUSDT"].reason_codes
