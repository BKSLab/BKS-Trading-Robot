"""Mapper tests: Bybit raw payloads -> domain models at the adapter boundary."""

from datetime import UTC, datetime
from decimal import Decimal

import pytest
from src.domain.trading.enums import InternalOrderStatus, OrderSide, OrderType
from src.domain.trading.order_state import BYBIT_TO_INTERNAL
from src.exceptions import InvalidOrderTransitionError
from src.infrastructure.bybit.errors import BybitApiError
from src.infrastructure.bybit.mappers import (
    map_asset_balance,
    map_candle,
    map_exchange_order,
    map_fee_rate,
    map_fill,
    map_instrument,
    map_order_book,
    map_public_trade,
    map_ticker,
    ms_to_utc,
    parse_decimal,
    parse_required_decimal,
)

NOW = datetime(2026, 10, 12, 12, 0, 0, tzinfo=UTC)


def test_ms_to_utc_converts_exchange_milliseconds() -> None:
    assert ms_to_utc(1760606400123) == datetime(2025, 10, 16, 9, 20, 0, 123000, tzinfo=UTC)


def test_parse_decimal_maps_empty_and_none_to_none() -> None:
    assert parse_decimal("") is None
    assert parse_decimal(None) is None
    assert parse_decimal("0.010") == Decimal("0.010")


def test_parse_required_decimal_rejects_empty() -> None:
    with pytest.raises(BybitApiError, match="tickSize"):
        parse_required_decimal("", "tickSize")


def test_map_instrument_reads_spot_filters() -> None:
    raw = {
        "symbol": "BTCUSDT",
        "baseCoin": "BTC",
        "quoteCoin": "USDT",
        "status": "Trading",
        "priceFilter": {"tickSize": "0.01"},
        "lotSizeFilter": {
            "basePrecision": "0.000001",
            "quotePrecision": "0.00000001",
            "minOrderQty": "0.000048",
            "maxOrderQty": "100",
            "minOrderAmt": "5",
            "maxOrderAmt": "8000000",
        },
    }

    instrument = map_instrument(raw)

    assert instrument.symbol == "BTCUSDT"
    assert instrument.tick_size == Decimal("0.01")
    assert instrument.min_order_qty == Decimal("0.000048")
    assert instrument.min_order_amt == Decimal("5")
    assert instrument.status == "Trading"


def test_map_ticker_keeps_decimal_precision_and_observed_at() -> None:
    raw = {
        "symbol": "ETHUSDT",
        "lastPrice": "3500.50",
        "bid1Price": "3500.40",
        "ask1Price": "3500.60",
        "highPrice24h": "3600",
        "lowPrice24h": "3400",
        "volume24h": "12345.678",
        "turnover24h": "43210987.65",
        "price24hPcnt": "0.0123",
    }

    ticker = map_ticker(raw, observed_at=NOW)

    assert ticker.last_price == Decimal("3500.50")
    assert ticker.bid1_price == Decimal("3500.40")
    assert ticker.price_change_24h == Decimal("0.0123")
    assert ticker.observed_at == NOW


def test_map_ticker_tolerates_absent_bid_ask() -> None:
    raw = {
        "symbol": "ETHUSDT",
        "lastPrice": "3500.50",
        "bid1Price": "",
        "ask1Price": "",
        "highPrice24h": "3600",
        "lowPrice24h": "3400",
        "volume24h": "1",
        "turnover24h": "1",
        "price24hPcnt": "0",
    }

    ticker = map_ticker(raw, observed_at=NOW)

    assert ticker.bid1_price is None
    assert ticker.ask1_price is None


def test_map_candle_parses_rest_array_form() -> None:
    row = ["1760606400000", "65000.1", "65100", "64900", "65050.5", "12.5", "812500"]

    candle = map_candle("BTCUSDT", "1", row)

    assert candle.open_time == datetime(2025, 10, 16, 9, 20, tzinfo=UTC)
    assert candle.open == Decimal("65000.1")
    assert candle.close == Decimal("65050.5")
    assert candle.turnover == Decimal("812500")


def test_map_public_trade() -> None:
    raw = {
        "execId": "2100000000001234567",
        "price": "65000.10",
        "size": "0.001",
        "side": "Buy",
        "time": "1760606400123",
    }

    trade = map_public_trade("BTCUSDT", raw, observed_at=NOW)

    assert trade.trade_id == "2100000000001234567"
    assert trade.price == Decimal("65000.10")
    assert trade.side == "Buy"
    assert trade.observed_at == NOW


def test_map_order_book_reads_short_bybit_keys() -> None:
    raw = {
        "s": "BTCUSDT",
        "b": [["65000.10", "1.5"], ["65000.00", "2"]],
        "a": [["65000.20", "1"]],
        "ts": 1760606400123,
        "u": 42,
    }

    book = map_order_book("BTCUSDT", raw, received_at=NOW)

    assert book.bids[0].price == Decimal("65000.10")
    assert book.bids[1].qty == Decimal("2")
    assert book.asks[0].price == Decimal("65000.20")
    assert book.update_id == 42
    assert book.exchange_time == datetime(2025, 10, 16, 9, 20, 0, 123000, tzinfo=UTC)


# Блок T2.2: приватные REST-мапперы (ордера, исполнения, балансы, комиссии).

_ORDER_BASE: dict = {
    "orderId": "1900000000001234567",
    "orderLinkId": "bks-intent-0001",
    "symbol": "BTCUSDT",
    "side": "Buy",
    "orderType": "Limit",
    "price": "65000.00",
    "qty": "0.002",
    "createdTime": "1760606400000",
    "updatedTime": "1760606460000",
}


def test_map_exchange_order_filled_limit() -> None:
    raw = {
        **_ORDER_BASE,
        "cumExecQty": "0.002",
        "avgPrice": "65000.00",
        "orderStatus": "Filled",
    }

    order = map_exchange_order(raw)

    assert order.order_id == "1900000000001234567"
    assert order.order_link_id == "bks-intent-0001"
    assert order.side is OrderSide.BUY
    assert order.order_type is OrderType.LIMIT
    assert order.qty == Decimal("0.002")
    assert order.price == Decimal("65000.00")
    assert order.filled_qty == Decimal("0.002")
    assert order.avg_fill_price == Decimal("65000.00")
    assert order.status is InternalOrderStatus.FILLED
    assert order.created_at == datetime(2025, 10, 16, 9, 20, tzinfo=UTC)
    assert order.updated_at == datetime(2025, 10, 16, 9, 21, tzinfo=UTC)
    assert order.exchange_updated_at == order.updated_at


def test_map_exchange_order_partial_fill_keeps_executed_volume() -> None:
    raw = {
        **_ORDER_BASE,
        "cumExecQty": "0.0005",
        "avgPrice": "65010.00",
        "orderStatus": "PartiallyFilled",
    }

    order = map_exchange_order(raw)

    assert order.status is InternalOrderStatus.PARTIALLY_FILLED
    assert order.filled_qty == Decimal("0.0005")
    assert order.avg_fill_price == Decimal("65010.00")


def test_map_exchange_order_partially_filled_canceled_is_canceled_with_volume() -> None:
    """Отмена с исполненным объёмом: статус CANCELED, объём сохраняется (§8.6)."""
    raw = {
        **_ORDER_BASE,
        "cumExecQty": "0.001",
        "avgPrice": "65005.00",
        "orderStatus": "PartiallyFilledCanceled",
    }

    order = map_exchange_order(raw)

    assert order.status is InternalOrderStatus.CANCELED
    assert order.filled_qty == Decimal("0.001")


def test_map_exchange_order_market_price_zero_maps_to_none() -> None:
    raw = {
        **_ORDER_BASE,
        "orderType": "Market",
        "price": "0",
        "avgPrice": "",
        "cumExecQty": "0",
        "orderStatus": "New",
    }

    order = map_exchange_order(raw)

    assert order.price is None
    assert order.avg_fill_price is None
    assert order.filled_qty == Decimal(0)
    assert order.status is InternalOrderStatus.ACKNOWLEDGED


@pytest.mark.parametrize(("wire", "internal"), list(BYBIT_TO_INTERNAL.items()))
def test_map_exchange_order_covers_all_bybit_statuses(wire, internal) -> None:
    raw = {**_ORDER_BASE, "orderStatus": wire.value}

    order = map_exchange_order(raw)

    assert order.status is internal


def test_map_exchange_order_rejects_unknown_status() -> None:
    raw = {**_ORDER_BASE, "orderStatus": "Suspended"}

    with pytest.raises(InvalidOrderTransitionError, match="Suspended"):
        map_exchange_order(raw)


_FILL_BASE: dict = {
    "execId": "2100000000000765432",
    "orderId": "1900000000001234567",
    "orderLinkId": "bks-intent-0001",
    "symbol": "BTCUSDT",
    "side": "Buy",
    "execPrice": "65000.10",
    "execQty": "0.001",
    "execFee": "0.0000005",
    "feeCurrency": "BTC",
    "execTime": "1760606400123",
}


def test_map_fill_keeps_exec_id_fee_and_exchange_time() -> None:
    fill = map_fill({**_FILL_BASE, "isMaker": False}, observed_at=NOW)

    assert fill.exec_id == "2100000000000765432"
    assert fill.order_id == "1900000000001234567"
    assert fill.order_link_id == "bks-intent-0001"
    assert fill.price == Decimal("65000.10")
    assert fill.qty == Decimal("0.001")
    assert fill.fee == Decimal("0.0000005")
    assert fill.fee_asset == "BTC"
    assert fill.is_maker is False
    assert fill.exchange_time == datetime(2025, 10, 16, 9, 20, 0, 123000, tzinfo=UTC)
    assert fill.observed_at == NOW


def test_map_fill_parses_string_is_maker_and_missing_link_id() -> None:
    raw = {**_FILL_BASE, "orderLinkId": "", "isMaker": "true"}

    fill = map_fill(raw, observed_at=NOW)

    assert fill.is_maker is True
    assert fill.order_link_id is None


def test_map_fill_rejects_missing_fee_currency() -> None:
    raw = {**_FILL_BASE, "feeCurrency": ""}

    with pytest.raises(BybitApiError, match="feeCurrency"):
        map_fill(raw, observed_at=NOW)


def test_map_asset_balance_reads_free_and_locked() -> None:
    balance = map_asset_balance({"coin": "BTC", "free": "0.5", "locked": "0.1"})

    assert balance.asset == "BTC"
    assert balance.free == Decimal("0.5")
    assert balance.locked == Decimal("0.1")
    assert balance.total == Decimal("0.6")


def test_map_fee_rate_reads_maker_taker_fractions() -> None:
    rate = map_fee_rate({"symbol": "BTCUSDT", "makerFeeRate": "0.001", "takerFeeRate": "0.0016"})

    assert rate.symbol == "BTCUSDT"
    assert rate.maker_fee_rate == Decimal("0.001")
    assert rate.taker_fee_rate == Decimal("0.0016")
