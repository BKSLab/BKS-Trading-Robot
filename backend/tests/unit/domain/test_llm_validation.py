"""A model chooses directions; immutable facts and hard limits decide acceptance."""

from copy import deepcopy
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from src.domain.llm import LlmDecision, LlmInput, TradeProposal
from src.domain.llm_validation import validate_llm_decision
from src.domain.risk.risk_manager import RiskLimits
from src.infrastructure.preview.market import PreviewMarketGateway, instruments

NOW = datetime(2026, 10, 16, 10, 0, tzinfo=UTC)


@pytest.fixture
async def llm_input() -> LlmInput:
    gateway = PreviewMarketGateway(utc_now=lambda: NOW)
    ticker = await gateway.ticker("BTCUSDT")
    book = await gateway.orderbook_snapshot("BTCUSDT")
    return LlmInput(
        snapshot_id=1,
        symbol="BTCUSDT",
        environment="paper",
        as_of=NOW,
        valid_until=NOW + timedelta(seconds=120),
        market_source="preview_synthetic",
        context={
            "as_of": NOW.isoformat(),
            "health": {"overall": "degraded"},
            "evidence": [{"id": 1, "observed_at": NOW.isoformat()}],
        },
        market={
            "ticker": ticker.model_dump(mode="json"),
            "orderbook": book.model_dump(mode="json"),
            "instrument": instruments()[0].model_dump(mode="json"),
            "is_stale": False,
        },
        portfolio={
            "balances": [
                {"asset": "USDT", "free": "1000", "locked": "0", "environment": "paper"},
                {"asset": "BTC", "free": "0.001", "locked": "0", "environment": "paper"},
            ],
            "synced_at": NOW.isoformat(),
            "verified": True,
            "open_positions": 0,
            "daily_realized_pnl": "0",
            "unknown_submission_pending": False,
            "unprotected_entry": False,
            "entries_paused": False,
            "private_stream_healthy": True,
            "reconciliation_healthy": True,
        },
        limits=RiskLimits().model_dump(mode="json")
        | {"max_data_age_seconds": 120, "fee_reserve_rate": "0.002"},
        evidence_ids=[1],
    )


def decision(action: str = "buy") -> LlmDecision:
    return LlmDecision.model_validate({
        "action": action,
        "confidence": 0.75,
        "reason": "Оценка наблюдаемых фактов и доступного спотового остатка.",
        "evidence_ids": [1],
        "valid_until": (NOW + timedelta(seconds=90)).isoformat(),
        "proposed_trade": {
            "quote_notional": "10", "base_quantity": None,
            "entry_price": "67000", "stop_loss": "66000", "take_profit": "68000",
        } if action in {"buy", "sell"} else None,
    })


async def test_valid_buy_is_preserved_without_execution_permission(llm_input: LlmInput) -> None:
    result = validate_llm_decision(llm_input, decision(), NOW)
    assert result.accepted_action == "buy"
    assert result.reason_codes == []
    assert result.execution_allowed is False


async def test_sell_reduces_owned_spot_instead_of_opening_short(llm_input: LlmInput) -> None:
    sell = decision("sell")
    assert sell.proposed_trade is not None
    sell = sell.model_copy(update={"proposed_trade": sell.proposed_trade.model_copy(
        update={"stop_loss": Decimal("68000"), "take_profit": Decimal("66000")}
    )})
    assert validate_llm_decision(llm_input, sell, NOW).accepted_action == "sell"
    portfolio = deepcopy(llm_input.portfolio)
    portfolio["balances"] = [portfolio["balances"][0]]
    result = validate_llm_decision(llm_input.model_copy(update={"portfolio": portfolio}), sell, NOW)
    assert result.accepted_action == "no_trade"
    assert "risk_insufficient_balance" in result.reason_codes


@pytest.mark.parametrize(("section", "field", "value", "code"), [
    ("portfolio", "entries_paused", True, "entries_paused"),
    ("portfolio", "open_positions", 1, "risk_position_limit"),
    ("portfolio", "daily_realized_pnl", "-1", "risk_daily_loss_limit"),
    ("portfolio", "verified", False, "risk_balance_unverified"),
    ("portfolio", "unknown_submission_pending", True, "risk_unknown_submission_pending"),
    ("portfolio", "unprotected_entry", True, "risk_unprotected_position"),
    ("portfolio", "private_stream_healthy", False, "risk_private_stream_lost"),
    ("portfolio", "reconciliation_healthy", False, "reconciliation_unhealthy"),
    ("market", "is_stale", True, "risk_stale_market_data"),
    ("portfolio", "daily_realized_pnl", "NaN", "incomplete_risk_input"),
])
async def test_hard_risk_rejections(
    llm_input: LlmInput, section: str, field: str, value: object, code: str
) -> None:
    changed = deepcopy(getattr(llm_input, section))
    changed[field] = value
    result = validate_llm_decision(llm_input.model_copy(update={section: changed}), decision(), NOW)
    assert result.accepted_action == "no_trade"
    assert code in result.reason_codes


async def test_unknown_evidence_expired_result_and_future_data(llm_input: LlmInput) -> None:
    changed = decision().model_copy(update={"evidence_ids": [999]})
    assert "unknown_evidence" in validate_llm_decision(llm_input, changed, NOW).reason_codes
    changed = decision().model_copy(update={"valid_until": NOW + timedelta(hours=1)})
    assert "decision_expired" in validate_llm_decision(llm_input, changed, NOW).reason_codes
    context = deepcopy(llm_input.context)
    context["evidence"][0]["observed_at"] = (NOW + timedelta(seconds=1)).isoformat()
    result = validate_llm_decision(
        llm_input.model_copy(update={"context": context}), decision(), NOW
    )
    assert result.accepted_action == "no_trade"
    assert "future_data" in result.reason_codes


async def test_oversized_proposal_not_resized_to_make_it_pass(llm_input: LlmInput) -> None:
    changed = decision().model_copy(update={"proposed_trade": TradeProposal(
        quote_notional=Decimal("20"), base_quantity=None, entry_price=Decimal("67000"),
        stop_loss=Decimal("66000"), take_profit=Decimal("68000"),
    )})
    assert "risk_max_notional" in validate_llm_decision(llm_input, changed, NOW).reason_codes
    assert changed.proposed_trade is not None and changed.proposed_trade.quote_notional == 20


async def test_proposal_cannot_claim_more_quantity_than_its_budget(llm_input: LlmInput) -> None:
    changed = decision()
    assert changed.proposed_trade is not None
    changed = changed.model_copy(update={"proposed_trade": changed.proposed_trade.model_copy(
        update={"base_quantity": Decimal("0.01")}
    )})
    assert "trade_parameters_invalid" in validate_llm_decision(llm_input, changed, NOW).reason_codes


async def test_hold_requires_existing_spot_position(llm_input: LlmInput) -> None:
    assert validate_llm_decision(llm_input, decision("hold"), NOW).accepted_action == "hold"
    portfolio = deepcopy(llm_input.portfolio)
    portfolio["balances"] = [portfolio["balances"][0]]
    result = validate_llm_decision(
        llm_input.model_copy(update={"portfolio": portfolio}), decision("hold"), NOW
    )
    assert result.accepted_action == "no_trade"
    assert "hold_without_position" in result.reason_codes


async def test_input_expires_during_model_call(llm_input: LlmInput) -> None:
    result = validate_llm_decision(llm_input, decision(), NOW + timedelta(seconds=121))
    assert result.accepted_action == "no_trade"
    assert "snapshot_stale" in result.reason_codes
