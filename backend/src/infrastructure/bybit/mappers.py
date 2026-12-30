"""Mappers: raw Bybit V5 payloads -> domain models (Decimal, UTC datetimes).

All string-to-Decimal conversions happen here, at the adapter boundary;
inner layers never see exchange strings. Bybit returns empty strings for
absent numeric fields — they map to None, never to Decimal errors.
"""

from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from src.domain.market.models import (
    BookLevel,
    Candle,
    Instrument,
    OrderBook,
    OrderBookUpdate,
    PublicTrade,
    Ticker,
)
from src.domain.trading.enums import OrderFilter, OrderSide, OrderType
from src.domain.trading.models import (
    AssetBalance,
    ExchangeOrder,
    FeeRate,
    Fill,
    SubmissionAck,
)
from src.domain.trading.order_state import map_bybit_status
from src.infrastructure.bybit.errors import BybitApiError


def ms_to_utc(ms: int | float | str) -> datetime:
    """Exchange millisecond timestamp -> aware UTC datetime."""
    return datetime.fromtimestamp(int(ms) / 1000, tz=UTC)


def parse_decimal(value: Any) -> Decimal | None:
    """Bybit numeric string -> Decimal; empty/None -> None."""
    if value is None or value == "":
        return None
    return Decimal(str(value))


def parse_required_decimal(value: Any, field: str) -> Decimal:
    """Decimal for fields Bybit must always provide; empty means a bad payload."""
    parsed = parse_decimal(value)
    if parsed is None:
        raise BybitApiError(f"Bybit payload: required numeric field '{field}' is empty.")
    return parsed


def _precision_to_decimals(value: Any) -> int:
    """Bybit precision step ('0.000001') -> number of decimal places (6)."""
    parsed = parse_decimal(value)
    if parsed is None:
        return 0
    exponent = parsed.as_tuple().exponent
    return max(0, -exponent) if isinstance(exponent, int) else 0


def map_instrument(raw: dict[str, Any]) -> Instrument:
    """instruments-info list item -> Instrument (filters per ADR-0002 §7)."""
    lot_size = raw.get("lotSizeFilter", {})
    price_filter = raw.get("priceFilter", {})
    return Instrument(
        symbol=raw["symbol"],
        base_coin=raw["baseCoin"],
        quote_coin=raw["quoteCoin"],
        tick_size=parse_required_decimal(price_filter.get("tickSize"), "tickSize"),
        min_order_qty=parse_required_decimal(lot_size.get("minOrderQty"), "minOrderQty"),
        max_order_qty=parse_decimal(lot_size.get("maxOrderQty")),
        min_order_amt=parse_required_decimal(lot_size.get("minOrderAmt"), "minOrderAmt"),
        max_order_amt=parse_decimal(lot_size.get("maxOrderAmt")),
        base_precision=_precision_to_decimals(lot_size.get("basePrecision")),
        quote_precision=_precision_to_decimals(lot_size.get("quotePrecision")),
        status=raw["status"],
    )


def map_ticker(raw: dict[str, Any], *, observed_at: datetime) -> Ticker:
    """tickers list item -> Ticker. `observed_at` is the platform receive time."""
    return Ticker(
        symbol=raw["symbol"],
        last_price=parse_required_decimal(raw.get("lastPrice"), "lastPrice"),
        bid1_price=parse_decimal(raw.get("bid1Price")),
        ask1_price=parse_decimal(raw.get("ask1Price")),
        high_price_24h=parse_required_decimal(raw.get("highPrice24h"), "highPrice24h"),
        low_price_24h=parse_required_decimal(raw.get("lowPrice24h"), "lowPrice24h"),
        volume_24h=parse_required_decimal(raw.get("volume24h"), "volume24h"),
        turnover_24h=parse_required_decimal(raw.get("turnover24h"), "turnover24h"),
        price_change_24h=parse_required_decimal(raw.get("price24hPcnt"), "price24hPcnt"),
        observed_at=observed_at,
    )


def map_candle(symbol: str, interval: str, raw: list[Any]) -> Candle:
    """kline list item (array form) -> Candle; `confirm` -> is_closed."""
    return Candle(
        symbol=symbol,
        interval=interval,
        open_time=ms_to_utc(raw[0]),
        open=Decimal(str(raw[1])),
        high=Decimal(str(raw[2])),
        low=Decimal(str(raw[3])),
        close=Decimal(str(raw[4])),
        volume=Decimal(str(raw[5])),
        turnover=parse_decimal(raw[6]) if len(raw) > 6 else None,
        is_closed=bool(raw[7]) if len(raw) > 7 else False,
    )


def map_public_trade(symbol: str, raw: dict[str, Any], *, observed_at: datetime) -> PublicTrade:
    """recent-trade list item -> PublicTrade."""
    return PublicTrade(
        trade_id=str(raw["execId"]),
        symbol=symbol,
        price=parse_required_decimal(raw.get("price"), "price"),
        qty=parse_required_decimal(raw.get("size"), "size"),
        side=raw["side"],
        exchange_time=ms_to_utc(raw["time"]),
        observed_at=observed_at,
    )


def map_ws_public_trade(symbol: str, raw: dict[str, Any], *, observed_at: datetime) -> PublicTrade:
    """WS publicTrade data item -> PublicTrade (short keys i/T/p/v/S)."""
    return PublicTrade(
        trade_id=str(raw["i"]),
        symbol=symbol,
        price=parse_required_decimal(raw.get("p"), "p"),
        qty=parse_required_decimal(raw.get("v"), "v"),
        side=raw["S"],
        exchange_time=ms_to_utc(raw["T"]),
        observed_at=observed_at,
    )


def map_order_book(symbol: str, raw: dict[str, Any], *, received_at: datetime) -> OrderBook:
    """orderbook payload -> OrderBook. Levels arrive as [price, size] pairs.

    Bybit uses short keys `b`/`a` on both REST and WS; `bids`/`asks` are
    accepted for hand-built payloads.
    """
    bids_raw = raw.get("b", raw.get("bids", []))
    asks_raw = raw.get("a", raw.get("asks", []))
    bids = [BookLevel(price=Decimal(p), qty=Decimal(s)) for p, s in bids_raw]
    asks = [BookLevel(price=Decimal(p), qty=Decimal(s)) for p, s in asks_raw]
    return OrderBook(
        symbol=symbol,
        bids=bids,
        asks=asks,
        update_id=raw.get("u"),
        sequence=None,
        exchange_time=ms_to_utc(raw["ts"]) if raw.get("ts") is not None else None,
        received_at=received_at,
    )


def map_order_book_update(
    symbol: str,
    msg_type: str,
    raw: dict[str, Any],
    *,
    received_at: datetime,
    engine_time_ms: int | str | None = None,
) -> OrderBookUpdate:
    """WS orderbook message data -> OrderBookUpdate (snapshot or delta).

    `msg_type` is the WS envelope `type` field ("snapshot"/"delta"); engine
    time comes from envelope `cts`. Older captures may carry `data.cts`.
    Publication `ts` stays on the event. Levels stay in received order — deltas are
    applied by price key downstream.
    """
    cts = engine_time_ms if engine_time_ms is not None else raw.get("cts")
    bids = [BookLevel(price=Decimal(p), qty=Decimal(s)) for p, s in raw.get("b", [])]
    asks = [BookLevel(price=Decimal(p), qty=Decimal(s)) for p, s in raw.get("a", [])]
    return OrderBookUpdate(
        symbol=symbol,
        is_snapshot=msg_type == "snapshot",
        bids=bids,
        asks=asks,
        update_id=raw.get("u"),
        sequence=raw.get("seq"),
        exchange_time=ms_to_utc(cts) if cts is not None else None,
        received_at=received_at,
    )


def map_ws_candle(symbol: str, raw: dict[str, Any]) -> Candle:
    """WS kline data item (dict form) -> Candle; `confirm` -> is_closed."""
    return Candle(
        symbol=symbol,
        interval=str(raw["interval"]),
        open_time=ms_to_utc(raw["start"]),
        open=parse_required_decimal(raw.get("open"), "open"),
        high=parse_required_decimal(raw.get("high"), "high"),
        low=parse_required_decimal(raw.get("low"), "low"),
        close=parse_required_decimal(raw.get("close"), "close"),
        volume=parse_required_decimal(raw.get("volume"), "volume"),
        turnover=parse_decimal(raw.get("turnover")),
        is_closed=bool(raw.get("confirm", False)),
    )


def _zero_or_none(value: Any) -> Decimal | None:
    """Optional price: Bybit answers `"0"`/"" when a price does not exist."""
    parsed = parse_decimal(value)
    if parsed is None or parsed == 0:
        return None
    return parsed


def map_exchange_order(raw: dict[str, Any]) -> ExchangeOrder:
    """order/realtime|order/history list item -> ExchangeOrder.

    `orderStatus` goes through `map_bybit_status` (BYBIT_TO_INTERNAL, T2.4):
    an unknown wire status is rejected, never guessed. Bybit reports `"0"`
    price for market orders and `"0"`/`""` avgPrice until the first fill —
    both map to None. Исполненный объём (`cumExecQty`) сохраняется и при
    отменённом ордере (`PartiallyFilledCanceled`).
    """
    filled_qty = parse_decimal(raw.get("cumExecQty")) or Decimal(0)
    return ExchangeOrder(
        order_id=raw.get("orderId"),
        order_link_id=raw.get("orderLinkId") or "",
        symbol=raw["symbol"],
        side=OrderSide(raw["side"]),
        order_type=OrderType(raw["orderType"]),
        qty=parse_required_decimal(raw.get("qty"), "qty"),
        price=_zero_or_none(raw.get("price")),
        filled_qty=filled_qty,
        avg_fill_price=_zero_or_none(raw.get("avgPrice")),
        status=map_bybit_status(raw["orderStatus"]),
        exchange_status=raw["orderStatus"],
        stop_order_type=raw.get("stopOrderType") or None,
        trigger_price=_zero_or_none(raw.get("triggerPrice")),
        take_profit=_zero_or_none(raw.get("takeProfit")),
        stop_loss=_zero_or_none(raw.get("stopLoss")),
        tp_limit_price=_zero_or_none(raw.get("tpLimitPrice")),
        sl_limit_price=_zero_or_none(raw.get("slLimitPrice")),
        order_filter=(
            OrderFilter(raw["orderFilter"])
            if raw.get("orderFilter") in {value.value for value in OrderFilter}
            else None
        ),
        leaves_qty=parse_decimal(raw.get("leavesQty")),
        oco_trigger_by=raw.get("ocoTriggerBy") or None,
        created_at=ms_to_utc(raw["createdTime"]),
        updated_at=ms_to_utc(raw["updatedTime"]),
        exchange_updated_at=ms_to_utc(raw["updatedTime"]),
    )


def _parse_optional_bool(value: Any) -> bool | None:
    """Bybit boolean that arrives as bool or "true"/"false" string."""
    if value is None or value == "":
        return None
    if isinstance(value, bool):
        return value
    return str(value).lower() == "true"


def map_fill(raw: dict[str, Any], *, observed_at: datetime) -> Fill:
    """execution/list item -> Fill. `execId` — ключ дедупликации (spec §5.2).

    `observed_at` is the platform receive time, never mixed up with the
    exchange `execTime`. Комиссия берётся из `execFee` в валюте `feeCurrency`
    (для spot `cumExecFee` deprecated — ADR-0002 §3).
    """
    fee_asset = raw.get("feeCurrency")
    if not fee_asset:
        raise BybitApiError("Bybit payload: execution item has no 'feeCurrency'.")
    return Fill(
        exec_id=str(raw["execId"]),
        order_id=raw.get("orderId"),
        order_link_id=raw.get("orderLinkId") or None,
        symbol=raw["symbol"],
        side=OrderSide(raw["side"]),
        price=parse_required_decimal(raw.get("execPrice"), "execPrice"),
        qty=parse_required_decimal(raw.get("execQty"), "execQty"),
        fee=parse_required_decimal(raw.get("execFee"), "execFee"),
        fee_asset=str(fee_asset),
        is_maker=_parse_optional_bool(raw.get("isMaker")),
        exchange_time=ms_to_utc(raw["execTime"]),
        observed_at=observed_at,
    )


def map_asset_balance(raw: dict[str, Any]) -> AssetBalance:
    """wallet-balance coin item -> AssetBalance (spot free/locked)."""
    return AssetBalance(
        asset=raw["coin"],
        free=parse_required_decimal(raw.get("free"), "free"),
        locked=parse_required_decimal(raw.get("locked"), "locked"),
    )


def map_unified_asset_balance(raw: dict[str, Any]) -> AssetBalance:
    """Owned cash less Spot locks; this is not Unified margin buying power.

    Unified no longer supplies the legacy `free` value. Under the current
    manual-borrow contract net owned cash is walletBalance minus spotBorrow.
    Keep negative balances visible; never invent zero for missing numbers.
    """
    wallet = parse_required_decimal(raw.get("walletBalance"), "walletBalance")
    borrowed = parse_required_decimal(raw.get("spotBorrow"), "spotBorrow")
    locked = parse_required_decimal(raw.get("locked"), "locked")
    if not all(value.is_finite() for value in (wallet, borrowed, locked)):
        raise BybitApiError("Bybit payload: non-finite Unified cash balance.")
    if borrowed < 0 or locked < 0:
        raise BybitApiError("Bybit payload: negative Unified borrow or lock.")
    return AssetBalance(asset=raw["coin"], free=wallet - borrowed - locked, locked=locked)


def map_fee_rate(raw: dict[str, Any]) -> FeeRate:
    """fee-rate list item -> FeeRate (maker/taker fractions, 0.001 = 0.1%)."""
    return FeeRate(
        symbol=raw["symbol"],
        maker_fee_rate=parse_required_decimal(raw.get("makerFeeRate"), "makerFeeRate"),
        taker_fee_rate=parse_required_decimal(raw.get("takerFeeRate"), "takerFeeRate"),
    )


def map_submission_ack(result: dict[str, Any], *, order_link_id: str | None) -> SubmissionAck:
    """order/create|amend|cancel `result` -> SubmissionAck.

    Транспорт уже проверил `retCode == 0`, поэтому accepted=True; отсутствие
    `orderId` в успешном ответе — битый payload, а не «мягкий» отказ.
    """
    order_id = result.get("orderId")
    if not order_id:
        raise BybitApiError("Bybit payload: submission result has no 'orderId'.")
    return SubmissionAck(
        accepted=True,
        order_id=str(order_id),
        order_link_id=result.get("orderLinkId") or order_link_id,
    )
