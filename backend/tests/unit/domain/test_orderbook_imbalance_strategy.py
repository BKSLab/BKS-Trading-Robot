from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from src.domain.market.models import BookLevel, OrderBook, PublicTrade
from src.domain.strategies.contracts import StrategyContext, StrategyStatus
from src.domain.strategies.orderbook_imbalance import (
    OrderbookParameters,
    _ofi_event,
    evaluate_orderbook,
)
from src.domain.trading.enums import OrderSide

_NOW = datetime(2026, 12, 29, tzinfo=UTC)
_SYMBOL = "BTCUSDT"


def _book(milliseconds: int, *, bid: str = "100", ask: str = "100.02", qty: str = "3") -> OrderBook:
    at = _NOW + timedelta(milliseconds=milliseconds)
    return OrderBook(
        symbol=_SYMBOL,
        bids=[BookLevel(price=Decimal(bid), qty=Decimal(qty))],
        asks=[BookLevel(price=Decimal(ask), qty=Decimal(1))],
        update_id=50_000 + milliseconds,
        received_at=at,
        exchange_time=at,
    )


def _trade(
    milliseconds: int,
    *,
    trade_id: str = "buy",
    side: OrderSide = OrderSide.BUY,
    observed_milliseconds: int | None = None,
) -> PublicTrade:
    observed = milliseconds if observed_milliseconds is None else observed_milliseconds
    return PublicTrade(
        trade_id=trade_id,
        symbol=_SYMBOL,
        side=side,
        price=Decimal(100),
        qty=Decimal(3),
        exchange_time=_NOW + timedelta(milliseconds=milliseconds),
        observed_at=_NOW + timedelta(milliseconds=observed),
    )


def _context() -> StrategyContext:
    books = tuple(_book(index) for index in range(-30_000, 1, 200))
    return StrategyContext(
        symbol=_SYMBOL,
        as_of=_NOW,
        book=books[-1],
        books=books,
        trades=(_trade(-500),),
        book_continuous=True,
        trade_continuous=True,
        tick_size=Decimal("0.01"),
    )


def test_fixed_samples_dedupe_trades_and_create_stable_bracket() -> None:
    context = _context().model_copy(
        update={
            "trades": (
                _trade(-500),
                _trade(-200, side=OrderSide.SELL),
                _trade(-5000, trade_id="outside", side=OrderSide.SELL),
                _trade(-100, trade_id="delayed", side=OrderSide.SELL, observed_milliseconds=5),
            ),
        }
    )
    parameters = OrderbookParameters()
    result = evaluate_orderbook(context, parameters)
    later = evaluate_orderbook(
        context.model_copy(update={"as_of": _NOW + timedelta(milliseconds=4)}),
        parameters,
    )

    assert result.status is StrategyStatus.READY
    assert result.features["valid_samples"] == 25
    assert result.features["persistence"] == 1
    assert result.features["ti5"] == 1
    assert result.features["trade_notional_5s"] == 300
    assert result.proposed_entry == Decimal("100.02")
    assert result.proposed_stop == Decimal("99.99")
    assert result.proposed_target == Decimal("100.37")
    assert result.expires_at == _NOW + timedelta(seconds=2)
    assert result.setup_id == later.setup_id and result.expires_at == later.expires_at
    replay = StrategyContext.model_validate_json(context.model_dump_json())
    assert result == evaluate_orderbook(replay, parameters)


@pytest.mark.parametrize("lead_ms", [-650, 650])
def test_verified_exchange_time_keeps_signal_identity_and_local_expiry(lead_ms: int) -> None:
    context = _context()
    offset = timedelta(milliseconds=lead_ms)
    exchange_as_of = _NOW + offset
    books = tuple(
        book.model_copy(update={"exchange_time": book.received_at + offset})
        for book in context.books
    )
    trades = tuple(
        trade.model_copy(update={"exchange_time": trade.observed_at + offset})
        for trade in context.trades
    )
    verified = context.model_copy(
        update={
            "exchange_as_of": exchange_as_of,
            "book": books[-1],
            "books": books,
            "trades": trades,
        }
    )
    decision = evaluate_orderbook(verified, OrderbookParameters())
    assert decision.status is StrategyStatus.READY
    assert decision.features["book_age_ms"] == decision.features["book_receive_age_ms"] == 0
    assert decision.features["trade_age_ms"] == 500
    assert decision.features["book_clock_synced"] is True
    assert decision.evaluated_at == _NOW
    assert decision.expires_at == _NOW + timedelta(seconds=2)
    assert decision.setup_id is not None and exchange_as_of.isoformat() in decision.setup_id

    for advance in ("as_of", "exchange_as_of"):
        stale = verified.model_copy(
            update={
                advance: getattr(verified, advance) + timedelta(milliseconds=501),
            }
        )
        assert evaluate_orderbook(stale, OrderbookParameters()).reason_codes == ("BOOK_STALE",)


def test_book_uses_notional_and_only_first_ten_levels() -> None:
    context = _context()
    latest = _book(0, bid="90", ask="110", qty="2")
    latest.bids.extend(BookLevel(price=Decimal(n), qty=Decimal(2)) for n in range(89, 80, -1))
    latest.asks.extend(BookLevel(price=Decimal(n), qty=Decimal(1)) for n in range(111, 120))
    latest.asks.append(BookLevel(price=Decimal(120), qty=Decimal(1000)))
    result = evaluate_orderbook(
        context.model_copy(
            update={
                "books": (*context.books[:-1], latest),
            }
        ),
        OrderbookParameters(),
    )
    bid = 2 * sum(range(81, 91))
    ask = sum(range(110, 120))
    assert result.features["i10"] == pytest.approx((bid - ask) / Decimal(bid + ask))


def test_burst_of_imbalanced_updates_cannot_outweigh_longer_neutral_interval() -> None:
    context = _context()
    books = tuple(_book(index, qty="1") for index in range(-30_000, -199, 200))
    burst = tuple(_book(index) for index in range(-150, 1))
    result = evaluate_orderbook(
        context.model_copy(update={"books": (*books, *burst)}), OrderbookParameters()
    )
    assert result.status is StrategyStatus.REJECTED
    assert result.features["persistence"] == Decimal("0.04")
    assert result.reason_codes == ("LOW_BOOK_PERSISTENCE",)


@pytest.mark.parametrize(
    ("bid", "ask", "qty", "expected"),
    [
        ("101", "103", "3", Decimal(4)),
        ("99", "101", "3", Decimal(-4)),
        ("100", "102", "5", Decimal(2)),
    ],
)
def test_ofi_accounts_for_best_price_and_size_changes(
    bid: str,
    ask: str,
    qty: str,
    expected: Decimal,
) -> None:
    assert (
        _ofi_event(_book(-200, bid="100", ask="102"), _book(0, bid=bid, ask=ask, qty=qty))
        == expected
    )


def test_stale_empty_tape_and_reversal_refuse_readiness() -> None:
    context = _context()
    parameters = OrderbookParameters()
    cases = (
        ({"as_of": _NOW + timedelta(milliseconds=501)}, "BOOK_STALE"),
        ({"trades": ()}, "NO_TRADES"),
        ({"trades": (_trade(-2500),)}, "TRADE_STALE"),
        ({"trade_continuous": False}, "TRADE_UNVERIFIED"),
        ({"books": (*context.books[:-1], _book(0, qty="0.5"))}, "LOW_BOOK_IMBALANCE"),
        ({"books": (*context.books[:-1], _book(0, bid="100.10", ask="100.13"))}, "ENTRY_CHASE"),
    )
    for update, reason in cases:
        result = evaluate_orderbook(context.model_copy(update=update), parameters)
        assert result.status is StrategyStatus.REJECTED
        assert reason in result.reason_codes

    positive_ofi = OrderbookParameters(require_positive_ofi=True)
    assert evaluate_orderbook(context, positive_ofi).reason_codes == ("OFI_NOT_POSITIVE",)
    strengthening = context.model_copy(update={"books": (*context.books[:-1], _book(0, qty="4"))})
    assert evaluate_orderbook(strengthening, positive_ofi).status is StrategyStatus.READY


def test_receive_age_fallback_and_short_expiry_are_visible() -> None:
    context = _context()
    no_exchange_time = context.books[-1].model_copy(update={"exchange_time": None})
    fallback = context.model_copy(update={"books": (*context.books[:-1], no_exchange_time)})
    parameters = OrderbookParameters(signal_ttl_ms=100)
    decision = evaluate_orderbook(fallback, parameters)
    assert decision.status is StrategyStatus.READY
    assert decision.features["book_age_basis"] == "received"
    assert decision.features["book_clock_synced"] is False

    after_ttl = fallback.model_copy(update={"as_of": _NOW + timedelta(milliseconds=100)})
    expired = evaluate_orderbook(after_ttl, parameters)
    assert expired.status is StrategyStatus.EXPIRED
    assert expired.setup_id == decision.setup_id


def test_bid_reduction_is_reported_and_filtered_only_with_configured_limit() -> None:
    context = _context()
    large_bid = _book(-200, qty="10")
    reduction = context.model_copy(update={"books": (*context.books[:-2], large_bid, _book(0))})
    result = evaluate_orderbook(reduction, OrderbookParameters())
    assert result.status is StrategyStatus.READY
    assert result.features["cancel_to_trade_ratio"] == pytest.approx(Decimal(7) / 3)

    parameters = OrderbookParameters(max_cancel_to_trade_ratio=Decimal(2))
    assert evaluate_orderbook(reduction, parameters).reason_codes == ("EXCESS_BID_REDUCTION",)
