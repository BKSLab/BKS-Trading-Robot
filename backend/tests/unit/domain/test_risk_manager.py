"""RiskManager tests (T2.6): каждый запрет спеки §11 — отдельный тест.

RiskManager — чистое доменное ядро без I/O: тесты строят валидный RiskContext
и ломают ровно один факт, ожидая RiskCheckRejected с точным кодом причины
(остальные факты валидны — проверки независимы). Границы лимитов инклюзивны:
ровно minOrderQty/minOrderAmt/max_order_notional — проходит.
"""

from datetime import UTC, datetime
from decimal import Decimal

import pytest
from src.domain.market.models import Instrument, InstrumentStatus
from src.domain.risk.risk_manager import (
    RiskContext,
    RiskLimits,
    RiskManager,
    RiskRejectionReason,
)
from src.domain.trading.enums import OrderSide
from src.domain.trading.models import AssetBalance
from src.exceptions import RiskCheckRejected

NOW = datetime(2026, 10, 12, 12, 0, 0, tzinfo=UTC)

LIMITS = RiskLimits(
    max_order_notional=Decimal("100"),
    max_open_positions=1,
    max_daily_loss=Decimal("10"),
    quote_asset="USDT",
)


def _instrument(**overrides: object) -> Instrument:
    values: dict[str, object] = {
        "symbol": "BTCUSDT",
        "base_coin": "BTC",
        "quote_coin": "USDT",
        "tick_size": "0.01",
        "min_order_qty": "0.0001",
        "min_order_amt": "5",
        "base_precision": 8,
        "quote_precision": 8,
        "status": InstrumentStatus.TRADING,
    }
    values.update(overrides)
    return Instrument(**values)  # type: ignore[arg-type]


def _context(**overrides: object) -> RiskContext:
    """Валидный контекст; тест ломает ровно один факт через overrides."""
    values: dict[str, object] = {
        "symbol": "BTCUSDT",
        "side": OrderSide.BUY,
        "qty": Decimal("0.001"),
        "notional": Decimal("50"),
        "instrument": _instrument(),
        "opens_new_position": False,
        "market_data_fresh": True,
        "private_stream_healthy": True,
        "balances_verified": True,
        "balances": (AssetBalance(asset="USDT", free="1000", locked="0"),),
        "estimated_taker_fee": Decimal("0.001"),
        "open_positions": 0,
        "daily_realized_pnl": Decimal("0"),
        "unknown_submission_pending": False,
        "time_sync_ok": True,
        "uses_leverage": False,
        "now": NOW,
    }
    values.update(overrides)
    return RiskContext(**values)  # type: ignore[arg-type]


def _assert_rejected(context: RiskContext, reason: RiskRejectionReason) -> None:
    """Команда отклонена именно этой проверкой: код причины совпадает."""
    with pytest.raises(RiskCheckRejected) as exc_info:
        RiskManager(LIMITS).check_new_order(context)
    assert exc_info.value.reason == reason.value


# --- Happy path ---


def test_valid_context_passes_all_checks() -> None:
    RiskManager(LIMITS).check_new_order(_context())


def test_owned_sell_close_ignores_entry_notional_and_daily_loss_limits() -> None:
    RiskManager(LIMITS).check_new_order(
        _context(
            side=OrderSide.SELL,
            closes_owned_cycle=True,
            notional=Decimal("101"),
            daily_realized_pnl=Decimal("-100"),
            balances=(AssetBalance(asset="BTC", free="1", locked="0"),),
        )
    )


@pytest.mark.parametrize(
    "reason,overrides",
    [
        (RiskRejectionReason.TIME_SYNC, {"time_sync_ok": False}),
        (RiskRejectionReason.STALE_MARKET_DATA, {"market_data_fresh": False}),
        (RiskRejectionReason.PRIVATE_STREAM_LOST, {"private_stream_healthy": False}),
        (RiskRejectionReason.BALANCE_UNVERIFIED, {"balances_verified": False}),
        (RiskRejectionReason.UNKNOWN_SUBMISSION_PENDING, {"unknown_submission_pending": True}),
        (RiskRejectionReason.LEVERAGE_FORBIDDEN, {"uses_leverage": True}),
        (RiskRejectionReason.BELOW_MIN_NOTIONAL, {"notional": Decimal("0.01")}),
        (RiskRejectionReason.BELOW_MIN_QTY, {"qty": Decimal("0.000001")}),
        (RiskRejectionReason.INSUFFICIENT_BALANCE, {"qty": Decimal("2")}),
    ],
)
def test_owned_exit_retains_platform_balance_and_exchange_checks(reason, overrides) -> None:
    _assert_rejected(
        _context(
            side=OrderSide.SELL,
            closes_owned_cycle=True,
            balances=(AssetBalance(asset="BTC", free="1", locked="0"),),
            **overrides,
        ),
        reason,
    )


@pytest.mark.parametrize("proven,side", [(False, OrderSide.SELL), (True, OrderSide.BUY)])
def test_unallocated_sell_and_buy_cannot_bypass_entry_limits(proven, side) -> None:
    _assert_rejected(
        _context(
            side=side,
            closes_owned_cycle=proven,
            daily_realized_pnl=Decimal("-10"),
            balances=(
                AssetBalance(asset="BTC", free="1", locked="0"),
                AssetBalance(asset="USDT", free="1000", locked="0"),
            ),
        ),
        RiskRejectionReason.DAILY_LOSS_LIMIT,
    )


def test_unprotected_entry_prevents_opening_a_new_position() -> None:
    _assert_rejected(
        _context(opens_new_position=True, unprotected_entry=True),
        RiskRejectionReason.UNPROTECTED_POSITION,
    )


def test_protection_guard_allows_risk_reducing_order() -> None:
    RiskManager(LIMITS).check_new_order(_context(opens_new_position=False, unprotected_entry=True))


# --- Каждый запрет спеки §11: отдельный тест с одним сломанным фактом ---


def test_time_sync_violation_is_rejected() -> None:
    _assert_rejected(_context(time_sync_ok=False), RiskRejectionReason.TIME_SYNC)


def test_stale_market_data_is_rejected() -> None:
    _assert_rejected(_context(market_data_fresh=False), RiskRejectionReason.STALE_MARKET_DATA)


def test_private_stream_lost_is_rejected() -> None:
    _assert_rejected(
        _context(private_stream_healthy=False), RiskRejectionReason.PRIVATE_STREAM_LOST
    )


def test_unverified_balance_is_rejected() -> None:
    _assert_rejected(_context(balances_verified=False), RiskRejectionReason.BALANCE_UNVERIFIED)


def test_insufficient_balance_buy_is_rejected() -> None:
    # notional 50 + комиссия 0.1% = 50.05 требуется; свободно 50.04.
    _assert_rejected(
        _context(
            side=OrderSide.BUY,
            notional=Decimal("50"),
            estimated_taker_fee=Decimal("0.001"),
            balances=(AssetBalance(asset="USDT", free="50.04", locked="0"),),
        ),
        RiskRejectionReason.INSUFFICIENT_BALANCE,
    )


def test_unknown_submission_pending_is_rejected() -> None:
    _assert_rejected(
        _context(unknown_submission_pending=True),
        RiskRejectionReason.UNKNOWN_SUBMISSION_PENDING,
    )


def test_position_limit_is_rejected() -> None:
    _assert_rejected(
        _context(opens_new_position=True, open_positions=1),
        RiskRejectionReason.POSITION_LIMIT,
    )


def test_daily_loss_limit_is_rejected() -> None:
    # Дневной реализованный убыток достиг лимита -10.
    _assert_rejected(
        _context(daily_realized_pnl=Decimal("-10")),
        RiskRejectionReason.DAILY_LOSS_LIMIT,
    )


def test_leverage_is_rejected_when_forbidden() -> None:
    _assert_rejected(_context(uses_leverage=True), RiskRejectionReason.LEVERAGE_FORBIDDEN)


def test_instrument_not_trading_is_rejected() -> None:
    _assert_rejected(
        _context(instrument=_instrument(status=InstrumentStatus.CLOSED)),
        RiskRejectionReason.INSTRUMENT_NOT_TRADING,
    )


def test_below_min_qty_is_rejected() -> None:
    _assert_rejected(_context(qty=Decimal("0.00009")), RiskRejectionReason.BELOW_MIN_QTY)


def test_below_min_notional_is_rejected() -> None:
    _assert_rejected(_context(notional=Decimal("4.99")), RiskRejectionReason.BELOW_MIN_NOTIONAL)


def test_max_notional_exceeded_is_rejected() -> None:
    _assert_rejected(
        _context(notional=Decimal("100.01")), RiskRejectionReason.MAX_NOTIONAL_EXCEEDED
    )


# --- Порядок и независимость проверок ---


def test_first_violation_in_check_order_wins() -> None:
    # Сломаны time sync и market data: отказ по первой проверке в порядке §11.
    with pytest.raises(RiskCheckRejected) as exc_info:
        RiskManager(LIMITS).check_new_order(_context(time_sync_ok=False, market_data_fresh=False))
    assert exc_info.value.reason == RiskRejectionReason.TIME_SYNC.value


def test_checks_are_independent_single_fact_breaks_only_own_check() -> None:
    # При сломанном market data причина именно STALE_MARKET_DATA, а не другая
    # проверка (балансы/позиции/лимиты в контексте валидны).
    with pytest.raises(RiskCheckRejected) as exc_info:
        RiskManager(LIMITS).check_new_order(_context(market_data_fresh=False))
    assert exc_info.value.reason == RiskRejectionReason.STALE_MARKET_DATA.value


# --- Границы (инклюзивные) ---


def test_notional_equal_to_max_order_notional_passes() -> None:
    RiskManager(LIMITS).check_new_order(_context(notional=Decimal("100")))


def test_qty_equal_to_min_order_qty_passes() -> None:
    RiskManager(LIMITS).check_new_order(_context(qty=Decimal("0.0001")))


def test_buy_balance_exactly_covering_notional_and_fee_passes() -> None:
    # Требуется ровно 50 * 1.001 = 50.05 — граница инклюзивна (free < required).
    RiskManager(LIMITS).check_new_order(
        _context(
            side=OrderSide.BUY,
            notional=Decimal("50"),
            estimated_taker_fee=Decimal("0.001"),
            balances=(AssetBalance(asset="USDT", free="50.05", locked="0"),),
        )
    )


def test_sell_insufficient_free_base_is_rejected() -> None:
    _assert_rejected(
        _context(
            side=OrderSide.SELL,
            qty=Decimal("0.001"),
            notional=Decimal("50"),
            balances=(AssetBalance(asset="BTC", free="0.0005", locked="0"),),
        ),
        RiskRejectionReason.INSUFFICIENT_BALANCE,
    )


def test_sell_free_base_exactly_equal_to_qty_passes() -> None:
    RiskManager(LIMITS).check_new_order(
        _context(
            side=OrderSide.SELL,
            qty=Decimal("0.001"),
            notional=Decimal("50"),
            balances=(AssetBalance(asset="BTC", free="0.001", locked="0"),),
        )
    )


def test_missing_asset_in_balances_means_zero_free() -> None:
    # USDT нет в ответе биржи — свободный остаток 0, покупка отклонена.
    _assert_rejected(_context(balances=()), RiskRejectionReason.INSUFFICIENT_BALANCE)
