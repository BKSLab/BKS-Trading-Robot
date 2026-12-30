"""Trading model tests: order shape rules and money serialization."""

import json
from datetime import UTC, datetime
from decimal import Decimal

import pytest
from pydantic import ValidationError
from src.domain.trading.enums import (
    InternalOrderStatus,
    OrderFilter,
    OrderSide,
    OrderType,
    TpSlOrderType,
)
from src.domain.trading.models import AssetBalance, Fill, SpotOrderRequest

NOW = datetime(2026, 10, 12, 12, 0, 0, 123000, tzinfo=UTC)


@pytest.mark.parametrize(
    "changes",
    [
        {"side": "Buy"},
        {"order_filter": "Order"},
        {"trigger_price": "0"},
        {"slippage_tolerance": "0.5"},
        {"stop_loss": "2100"},
    ],
)
def test_standalone_trigger_cannot_become_an_unconditional_or_attached_order(changes):
    request = dict(
        symbol="ETHUSDT",
        side="Sell",
        order_type="Market",
        qty="0.0035",
        order_filter="tpslOrder",
        trigger_price="2200",
    )
    with pytest.raises(ValidationError):
        SpotOrderRequest(**(request | changes))


def test_standalone_stop_preserves_decimal_trigger():
    request = SpotOrderRequest(
        symbol="ETHUSDT",
        side="Sell",
        order_type="Market",
        qty="0.0035",
        order_filter="tpslOrder",
        trigger_price="2200.01",
    )
    assert request.model_dump(mode="json")["trigger_price"] == "2200.01"


def test_limit_order_requires_price() -> None:
    with pytest.raises(ValidationError, match="Limit order requires price"):
        SpotOrderRequest(symbol="BTCUSDT", side="Buy", order_type="Limit", qty="0.001")


def test_market_order_must_not_carry_price() -> None:
    with pytest.raises(ValidationError, match="must not carry a limit price"):
        SpotOrderRequest(
            symbol="BTCUSDT", side="Buy", order_type="Market", qty="0.001", price="65000"
        )


def test_tp_limit_type_requires_limit_price() -> None:
    with pytest.raises(ValidationError, match="requires its limit price"):
        SpotOrderRequest(
            symbol="BTCUSDT",
            side="Buy",
            order_type="Limit",
            qty="0.001",
            price="65000",
            take_profit="70000",
            tp_order_type=TpSlOrderType.LIMIT,
        )


def test_valid_limit_with_attached_protection() -> None:
    request = SpotOrderRequest(
        symbol="BTCUSDT",
        side=OrderSide.BUY,
        order_type=OrderType.LIMIT,
        qty="0.001",
        price="65000",
        take_profit="70000",
        stop_loss="63000",
        tp_order_type="Market",
        sl_order_type="Market",
    )

    assert request.order_filter == OrderFilter.ORDER


def test_fill_serializes_money_and_fee_as_strings() -> None:
    fill = Fill(
        exec_id="exec-1",
        order_id="order-1",
        order_link_id="intent-1",
        symbol="BTCUSDT",
        side="Buy",
        price="65000.12",
        qty="0.001",
        fee="0.06500012",
        fee_asset="USDT",
        exchange_time=NOW,
        observed_at=NOW,
    )

    payload = json.loads(fill.model_dump_json())

    assert payload["price"] == "65000.12"
    assert payload["qty"] == "0.001"
    assert payload["fee"] == "0.06500012"
    assert fill.fee == Decimal("0.06500012")


def test_internal_status_enum_values_are_platform_owned() -> None:
    assert InternalOrderStatus.UNKNOWN_SUBMISSION == "UNKNOWN_SUBMISSION"
    assert InternalOrderStatus.UNPROTECTED == "UNPROTECTED"
    assert len(InternalOrderStatus) == 8


def test_asset_balance_total() -> None:
    balance = AssetBalance(asset="BTC", free="0.5", locked="0.1")

    assert balance.total == Decimal("0.6")


@pytest.mark.parametrize("value", ["0", "-1", "10.01", "0.001", "NaN", "Infinity"])
def test_market_slippage_rejects_out_of_range_or_non_finite_percent(value: str) -> None:
    with pytest.raises(ValidationError):
        SpotOrderRequest(
            symbol="ETHUSDT",
            side="Buy",
            order_type="Market",
            qty="0.003",
            slippage_tolerance=value,
        )


@pytest.mark.parametrize(
    "changes",
    [
        {"order_type": "Limit", "price": "2500"},
        {"order_filter": "tpslOrder"},
        {"order_filter": "StopOrder"},
        {"stop_loss": "2400"},
        {"tp_order_type": "Market"},
    ],
)
def test_slippage_is_only_valid_for_plain_market_orders(changes: dict[str, object]) -> None:
    values = {
        "symbol": "ETHUSDT",
        "side": "Buy",
        "order_type": "Market",
        "qty": "0.003",
        "slippage_tolerance": "0.5",
        **changes,
    }
    with pytest.raises(ValidationError, match="plain Market"):
        SpotOrderRequest.model_validate(values)


@pytest.mark.parametrize("value", ["0.01", "0.5", "10"])
def test_market_slippage_serializes_as_decimal_percent(value: str) -> None:
    order = SpotOrderRequest(
        symbol="ETHUSDT",
        side="Buy",
        order_type="Market",
        qty="0.003",
        slippage_tolerance=value,
    )
    assert order.model_dump(mode="json")["slippage_tolerance"] == value
