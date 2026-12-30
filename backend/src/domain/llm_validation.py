"""Deterministic validation of LLM spot proposals; no execution capability exists here."""

from collections.abc import Callable
from datetime import datetime, timedelta
from decimal import ROUND_DOWN, Decimal, InvalidOperation
from typing import Any

from pydantic import ValidationError

from src.domain.llm import LlmDecision, LlmInput, LlmValidation, LlmValidationCheck
from src.domain.market.models import Instrument, OrderBook, Ticker
from src.domain.risk.risk_manager import RiskContext, RiskLimits, RiskManager
from src.domain.trading.enums import OrderSide
from src.domain.trading.models import AssetBalance
from src.exceptions import RiskCheckRejected


def _decimal(value: Any) -> Decimal | None:
    if isinstance(value, bool) or not isinstance(value, str | int | Decimal):
        return None
    try:
        result = Decimal(value)
    except (InvalidOperation, ValueError):
        return None
    return result if result.is_finite() else None


def _timestamp(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        result = datetime.fromisoformat(value)
    except ValueError:
        return None
    return result if result.tzinfo is not None else None


def _future_observation(value: Any, boundary: datetime) -> bool:
    """Event occurrence/expiry may be future; knowledge timestamps may not."""
    if isinstance(value, list):
        return any(_future_observation(item, boundary) for item in value)
    if not isinstance(value, dict):
        return False
    for key, item in value.items():
        if key in {"observed_at", "published_at", "generated_at", "synced_at", "as_of"}:
            timestamp = _timestamp(item)
            if timestamp is not None and timestamp > boundary:
                return True
        elif _future_observation(item, boundary):
            return True
    return False


def validate_llm_decision(
    input: LlmInput, decision: LlmDecision, now: datetime
) -> LlmValidation:
    """Validate provenance, freshness, proposal geometry and existing hard risk limits.

    Returns:
        A journalable acceptance/refusal. Even an accepted direction cannot dispatch an order.
    """
    checks: list[LlmValidationCheck] = []

    def check(code: str, label: str, passed: bool) -> None:
        checks.append(LlmValidationCheck(code=code, label=label, passed=passed))

    check("snapshot_stale", "Срок актуальности входных данных", input.valid_until > now)
    check(
        "future_data",
        "Использованы только уже наблюдавшиеся данные",
        input.as_of <= now
        and not _future_observation(input.context, input.as_of)
        and not _future_observation(input.market, input.as_of)
        and not _future_observation(input.portfolio, input.as_of),
    )
    context_boundary = _timestamp(input.context.get("as_of"))
    check(
        "context_provenance",
        "Новости соответствуют времени сохранённого снимка",
        context_boundary is not None
        and context_boundary <= input.as_of
        and not _future_observation(input.context, context_boundary),
    )
    check(
        "decision_expired",
        "Решение действительно и не продлевает срок входных данных",
        now < decision.valid_until <= input.valid_until,
    )
    check(
        "unknown_evidence",
        "Ссылки модели присутствуют во входных данных",
        set(decision.evidence_ids).issubset(input.evidence_ids),
    )
    health = input.context.get("health", {})
    check(
        "context_unavailable",
        "Контекст доступен; ограничения источников учтены",
        isinstance(health, dict) and health.get("overall") in {"ok", "degraded"},
    )
    proposal = decision.proposed_trade
    if decision.action in {"buy", "sell"} and proposal is not None:
        _validate_trade(input, decision, now, check)
    elif decision.action == "hold":
        raw_balances = input.portfolio.get("balances", [])
        owned = any(
            isinstance(item, dict)
            and item.get("asset") == input.symbol.removesuffix("USDT")
            and (_decimal(item.get("free")) or Decimal(0))
            + (_decimal(item.get("locked")) or Decimal(0))
            > 0
            for item in raw_balances
        ) if isinstance(raw_balances, list) else False
        check("hold_without_position", "Есть позиция, которую предлагается удерживать", owned)
    failed = [item.code for item in checks if not item.passed]
    return LlmValidation(
        accepted_action="no_trade" if failed else decision.action,
        reason_codes=failed,
        checks=checks,
    )


def _validate_trade(
    input: LlmInput,
    decision: LlmDecision,
    now: datetime,
    check: Callable[[str, str, bool], None],
) -> None:
    proposal = decision.proposed_trade
    assert proposal is not None
    try:
        limits = RiskLimits.model_validate(
            {key: value for key, value in input.limits.items() if key in RiskLimits.model_fields}
        )
        instrument = Instrument.model_validate(input.market.get("instrument"))
        ticker = Ticker.model_validate(input.market.get("ticker"))
        book = OrderBook.model_validate(input.market.get("orderbook"))
        balances = [AssetBalance.model_validate(item) for item in input.portfolio["balances"]]
        max_age = timedelta(seconds=float(input.limits["max_data_age_seconds"]))
    except (ValidationError, KeyError, TypeError, ValueError, OverflowError):
        check("incomplete_risk_input", "Достаточно проверенных фактов для риск-проверки", False)
        return
    if instrument.tick_size <= 0 or not 0 <= instrument.base_precision <= 18:
        check("instrument_constraints", "Корректны шаг цены и точность инструмента", False)
        return
    side = OrderSide.BUY if decision.action == "buy" else OrderSide.SELL
    step = Decimal(1).scaleb(-instrument.base_precision)
    qty = proposal.base_quantity
    if qty is None:
        qty = (proposal.quote_notional / proposal.entry_price / step).to_integral_value(
            rounding=ROUND_DOWN
        ) * step
    notional = qty * proposal.entry_price
    check(
        "trade_parameters_invalid",
        "Количество, сумма и цены согласованы",
        qty > 0
        and notional <= proposal.quote_notional
        and proposal.quote_notional - notional < step * proposal.entry_price
        and qty % step == 0
        and proposal.entry_price % instrument.tick_size == 0,
    )
    geometry = (
        proposal.stop_loss < proposal.entry_price < proposal.take_profit
        if side == OrderSide.BUY
        else proposal.take_profit < proposal.entry_price < proposal.stop_loss
    )
    check(
        "protection_parameters_invalid",
        "Защитные цены соответствуют направлению",
        geometry
        and proposal.stop_loss % instrument.tick_size == 0
        and proposal.take_profit % instrument.tick_size == 0,
    )
    check(
        "risk_max_notional",
        "Предложенная сумма укладывается в лимит заявки",
        proposal.quote_notional <= limits.max_order_notional,
    )
    check(
        "instrument_constraints",
        "Инструмент и максимумы заявки соответствуют ограничениям",
        instrument.symbol == input.symbol
        and ticker.symbol == input.symbol
        and book.symbol == input.symbol
        and (instrument.max_order_qty is None or qty <= instrument.max_order_qty)
        and (instrument.max_order_amt is None or notional <= instrument.max_order_amt),
    )
    check(
        "entries_paused",
        "Новые входы разрешены оператором",
        side == OrderSide.SELL or input.portfolio.get("entries_paused") is False,
    )
    check(
        "reconciliation_unhealthy",
        "Торговый журнал сверён",
        input.portfolio.get("reconciliation_healthy") is True,
    )
    synced = _timestamp(input.portfolio.get("synced_at"))
    verified = (
        input.portfolio.get("verified") is True
        and synced is not None
        and timedelta(0) <= now - synced <= max_age
        and all(balance.environment == input.environment for balance in balances)
    )
    pnl = _decimal(input.portfolio.get("daily_realized_pnl"))
    fee_rate = _decimal(input.limits.get("fee_reserve_rate"))
    positions = input.portfolio.get("open_positions")
    facts_complete = (
        isinstance(positions, int)
        and not isinstance(positions, bool)
        and positions >= 0
        and pnl is not None
        and fee_rate is not None
        and Decimal(0) <= fee_rate <= Decimal(1)
        and isinstance(input.portfolio.get("unknown_submission_pending"), bool)
        and isinstance(input.portfolio.get("unprotected_entry"), bool)
    )
    check("incomplete_risk_input", "Состояние позиций и дневной результат известны", facts_complete)
    if not facts_complete:
        return
    assert isinstance(positions, int) and pnl is not None and fee_rate is not None
    context = RiskContext(
        symbol=input.symbol,
        side=side,
        qty=qty,
        notional=notional,
        instrument=instrument,
        opens_new_position=side == OrderSide.BUY,
        market_data_fresh=input.market.get("is_stale") is False
        and input.market_source != "unavailable"
        and timedelta(0) <= now - ticker.observed_at <= max_age
        and book.exchange_time is not None
        and timedelta(0) <= now - book.exchange_time <= max_age,
        private_stream_healthy=input.portfolio.get("private_stream_healthy") is True,
        balances_verified=verified,
        balances=tuple(balances),
        estimated_taker_fee=fee_rate,
        open_positions=positions,
        daily_realized_pnl=pnl,
        unknown_submission_pending=input.portfolio["unknown_submission_pending"],
        unprotected_entry=input.portfolio["unprotected_entry"],
        time_sync_ok=False,
        now=now,
    )
    try:
        RiskManager(limits).check_proposal(context)
    except RiskCheckRejected as error:
        check("risk_" + error.reason.lower(), "Жёсткие ограничения риска: " + error.reason, False)
    else:
        check("risk_limits", "Жёсткие ограничения риска соблюдены", True)
