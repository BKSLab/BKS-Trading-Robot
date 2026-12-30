"""TradingService tests (T2.6): идемпотентность и fail-closed отказы до сети.

Фейки протоколов вместо адаптеров: сеть и БД не поднимаются. Отказ риск-проверки
проверяется парой «gateway.submit не вызван» + «risk_event записан с кодом
причины». Порядок «save_intent строго до submit» — через общий список событий.
"""

import asyncio
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any
from unittest.mock import AsyncMock, Mock

import pytest
from src.domain.market.models import BookLevel, Instrument, InstrumentStatus, OrderBook, Ticker
from src.domain.risk.risk_manager import RiskLimits, RiskManager
from src.domain.trading.enums import (
    InternalOrderStatus,
    OrderFilter,
    OrderSide,
    OrderType,
    TimeInForce,
)
from src.domain.trading.models import (
    AssetBalance,
    ExchangeOrder,
    FeeRate,
    OrderAdmissionGuard,
    OrderIntent,
    SpotOrderRequest,
    SubmissionAck,
)
from src.exceptions import (
    AppError,
    DomainValidationError,
    DuplicateOrderIntentError,
    NotFoundError,
    RiskCheckRejected,
    SubmissionOutcomeUnknownError,
)
from src.infrastructure.bybit.errors import TransportError
from src.services.instrument_service import InstrumentService
from src.services.market_state import MarketStateCache
from src.services.ports.trading import OrderJournal
from src.services.time_sync import TimeSyncError
from src.services.trading import TradingService, order_link_id_for

NOW = datetime(2026, 10, 12, 12, 0, 0, tzinfo=UTC)

LIMITS = RiskLimits(
    max_order_notional=Decimal("100000"),
    max_open_positions=1,
    max_daily_loss=Decimal("1000"),
    quote_asset="USDT",
)

DATA_MAX_AGE = timedelta(seconds=30)
STREAM_MAX_SILENCE = timedelta(seconds=30)


def _utc_now() -> datetime:
    return NOW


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


def _ticker(observed_at: datetime = NOW) -> Ticker:
    return Ticker(
        symbol="BTCUSDT",
        last_price="60000",
        high_price_24h="61000",
        low_price_24h="59000",
        volume_24h="100",
        turnover_24h="6000000",
        price_change_24h="0.01",
        observed_at=observed_at,
    )


def _request(**overrides: object) -> SpotOrderRequest:
    """Limit BUY 0.001 BTC @ 60000 (notional 60 — внутри всех лимитов)."""
    values: dict[str, object] = {
        "symbol": "BTCUSDT",
        "side": OrderSide.BUY,
        "order_type": OrderType.LIMIT,
        "qty": Decimal("0.001"),
        "price": Decimal("60000"),
    }
    values.update(overrides)
    return SpotOrderRequest(**values)  # type: ignore[arg-type]


# --- Фейки протоколов (порты), без сети и БД ---


class _FakeTradingGateway:
    """Шпион: фиксирует события и аргументы; ack настраивается тестом."""

    def __init__(
        self,
        events: list[str],
        *,
        ack: SubmissionAck | None = None,
        submit_error: Exception | None = None,
    ) -> None:
        self._events = events
        self._ack = ack or SubmissionAck(accepted=True, order_id="ord-1", order_link_id="ol-1")
        self._submit_error = submit_error
        self.submitted: list[SpotOrderRequest] = []
        self.amended: list[dict[str, Any]] = []
        self.cancelled: list[tuple[str | None, str | None, str]] = []
        self.cancel_filters: list[OrderFilter] = []
        self.open_orders_result: list[ExchangeOrder] = []

    async def submit(self, order: SpotOrderRequest) -> SubmissionAck:
        self._events.append("gateway.submit")
        self.submitted.append(order)
        if self._submit_error is not None:
            raise self._submit_error
        return self._ack

    async def amend(
        self,
        *,
        order_link_id: str,
        symbol: str,
        qty: Decimal | None = None,
        price: Decimal | None = None,
    ) -> SubmissionAck:
        self._events.append("gateway.amend")
        self.amended.append(
            {"order_link_id": order_link_id, "symbol": symbol, "qty": qty, "price": price}
        )
        return self._ack

    async def cancel(
        self,
        order_id: str | None,
        order_link_id: str | None,
        symbol: str,
        *,
        order_filter: OrderFilter = OrderFilter.ORDER,
    ) -> SubmissionAck:
        self._events.append("gateway.cancel")
        self.cancelled.append((order_id, order_link_id, symbol))
        self.cancel_filters.append(order_filter)
        return self._ack

    async def open_orders(self, symbol: str) -> list[ExchangeOrder]:
        self._events.append("gateway.open_orders")
        return self.open_orders_result


class _FakeAccountGateway:
    """Read-only аккаунт; fail=True имитирует недоступность биржи."""

    def __init__(self, *, fail: bool = False) -> None:
        self._fail = fail

    async def balances(self) -> list[AssetBalance]:
        if self._fail:
            raise AppError("balances endpoint unavailable")
        return [
            AssetBalance(asset="USDT", free="100000", locked="0"),
            AssetBalance(asset="BTC", free="1", locked="0"),
        ]

    async def fee_rate(self, symbol: str) -> FeeRate:
        if self._fail:
            raise AppError("fee rate endpoint unavailable")
        return FeeRate(symbol=symbol, maker_fee_rate="0.001", taker_fee_rate="0.001")


class _FakeJournal:
    """Журнал в памяти: дедупликация orderLinkId, risk_events, аудит."""

    def __init__(self, events: list[str]) -> None:
        self._events = events
        self.entries: dict[str, OrderJournal] = {}
        self.saved_intents: list[OrderIntent] = []
        self.saved_orders: list[ExchangeOrder] = []
        self.intent_status_updates: list[tuple[str, InternalOrderStatus]] = []
        self.risk_events: list[dict[str, Any]] = []
        self.audit_entries: list[dict[str, Any]] = []
        self.unknown_pending = False
        self.unprotected_entry = False
        # Триггеры для гонки: save_intent падает один раз; первая get прячет запись.
        self.fail_next_save = False
        self.hide_entry_once = False

    async def acquire_entry_lock(self) -> None:
        self._events.append("journal.acquire_entry_lock")

    async def release_entry_lock(self) -> None:
        self._events.append("journal.release_entry_lock")

    async def save_intent(self, intent: OrderIntent, *, commit: bool = True) -> None:
        self._events.append("journal.save_intent")
        if self.fail_next_save:
            self.fail_next_save = False
            raise DuplicateOrderIntentError(f"intent for {intent.order_link_id} already exists")
        if intent.order_link_id in self.entries:
            raise DuplicateOrderIntentError(f"intent for {intent.order_link_id} already exists")
        self.saved_intents.append(intent)
        self.entries[intent.order_link_id] = OrderJournal(intent=intent, order=None)

    async def get_order_journal(self, order_link_id: str) -> OrderJournal | None:
        if self.hide_entry_once:
            self.hide_entry_once = False
            return None
        return self.entries.get(order_link_id)

    async def save_exchange_order(self, order: ExchangeOrder, *, commit: bool = True) -> None:
        self.saved_orders.append(order)

    async def record_risk_event(
        self,
        *,
        reason: str,
        context: dict[str, Any],
        symbol: str | None = None,
        created_at: datetime,
    ) -> None:
        self.risk_events.append({"reason": reason, "context": dict(context), "symbol": symbol})

    async def record_audit_entry(
        self,
        *,
        actor: str,
        action: str,
        payload: dict[str, Any],
        created_at: datetime,
    ) -> None:
        self._events.append(f"journal.audit:{action}")
        self.audit_entries.append({"actor": actor, "action": action, "payload": dict(payload)})

    async def has_unknown_submission_intents(self) -> bool:
        return self.unknown_pending

    async def has_unprotected_entries(self, environment=None) -> bool:
        return self.unprotected_entry

    async def intents_with_status(self, status: InternalOrderStatus) -> list[OrderIntent]:
        return [entry.intent for entry in self.entries.values() if entry.intent.status == status]

    async def update_intent_status(
        self, order_link_id: str, status: InternalOrderStatus, *, commit: bool = True
    ) -> None:
        self.intent_status_updates.append((order_link_id, status))
        entry = self.entries.get(order_link_id)
        if entry is not None:
            entry.intent.status = status

    async def count_open_trade_cycles(self) -> int:
        return 0

    async def realized_pnl_since(self, since: datetime, *, environment=None) -> Decimal:
        return Decimal(0)


_TICKER_MISSING: Any = object()  # сентинел: тикер отсутствует (отличен от None)


class _FakeMarketState:
    """Оперативный снапшот: только то, что читает TradingService."""

    def __init__(
        self,
        *,
        stale: bool = False,
        ticker: Ticker | None | Any = _TICKER_MISSING,
    ) -> None:
        self._stale = stale
        self._ticker = _ticker() if ticker is _TICKER_MISSING else ticker

    def ticker(self, symbol: str) -> Ticker | None:
        return self._ticker

    def is_stale(self, symbol: str) -> bool:
        return self._stale


class _FakeMarketGateway:
    async def instruments(self, symbols: list[str]) -> list[Instrument]:
        return [_instrument(symbol=symbol) for symbol in symbols]


class _FakeTimeSync:
    def __init__(self, *, fail: bool = False) -> None:
        self._fail = fail

    async def verify(self) -> None:
        if self._fail:
            raise TimeSyncError("local clock drift beyond the exchange window")


class _FakePrivateStream:
    def __init__(self, heartbeat: datetime | None = None) -> None:
        self._heartbeat = NOW if heartbeat is None else heartbeat

    def last_heartbeat_at(self) -> datetime | None:
        return self._heartbeat


def _service(
    events: list[str],
    *,
    gateway: _FakeTradingGateway | None = None,
    journal: _FakeJournal | None = None,
    market_state: _FakeMarketState | None = None,
    account: _FakeAccountGateway | None = None,
    time_sync: _FakeTimeSync | None = None,
    private_stream: _FakePrivateStream | None = None,
    limits: RiskLimits = LIMITS,
    environment=None,
    allow_verified_eth_demo_entry: bool = False,
) -> TradingService:
    instruments = InstrumentService(
        _FakeMarketGateway(), ("BTCUSDT",), ttl_seconds=3600, utc_now=_utc_now
    )
    return TradingService(
        trading_gateway=gateway or _FakeTradingGateway(events),
        account_gateway=account or _FakeAccountGateway(),
        journal=journal or _FakeJournal(events),
        market_state=market_state or _FakeMarketState(),
        instruments=instruments,
        time_sync=time_sync or _FakeTimeSync(),
        risk_manager=RiskManager(limits),
        private_stream=private_stream or _FakePrivateStream(),
        data_max_age=DATA_MAX_AGE,
        private_stream_max_silence=STREAM_MAX_SILENCE,
        environment=environment,
        allow_verified_eth_demo_entry=allow_verified_eth_demo_entry,
        utc_now=_utc_now,
    )


def _assert_rejected_before_network(
    exc_info: pytest.ExceptionInfo[RiskCheckRejected],
    journal: _FakeJournal,
    events: list[str],
    reason: str,
) -> None:
    """Отказ до сети: код причины верный, submit не вызван, risk_event записан."""
    assert exc_info.value.reason == reason
    assert "gateway.submit" not in events
    assert journal.saved_intents == []
    assert journal.risk_events[-1]["reason"] == reason


async def test_ticker_received_during_clock_verification_is_fresh():
    events: list[str] = []
    tick_at = NOW + timedelta(milliseconds=200)
    market = _FakeMarketState(ticker=_ticker(tick_at))
    clock = [NOW]

    class TimeSync(_FakeTimeSync):
        async def verify(self) -> None:
            clock[0] = tick_at

    service = _service(events, market_state=market, time_sync=TimeSync())
    service._utc_now = lambda: clock[0]
    intent = await service.prepare_order(_request(), actor="test", idempotency_key="clock-refresh")
    assert intent.status == InternalOrderStatus.PENDING_SUBMISSION


@pytest.mark.parametrize(
    "environment,symbol,qty,allow_verified_entry,proof,reason",
    [
        ("demo", "ETHUSDT", "0.005", True, True, None),
        ("demo", "ETHUSDT", "0.005", True, False, "SIGNAL_UNVERIFIED"),
        ("demo", "ETHUSDT", "0.005", True, None, "MAX_NOTIONAL_EXCEEDED"),
        ("demo", "ETHUSDT", "0.005", False, True, "MAX_NOTIONAL_EXCEEDED"),
        ("demo", "ETHUSDT", "0.0051", True, True, "MAX_NOTIONAL_EXCEEDED"),
        ("demo", "BTCUSDT", "0.005", True, True, "MAX_NOTIONAL_EXCEEDED"),
        ("paper", "ETHUSDT", "0.005", True, True, "MAX_NOTIONAL_EXCEEDED"),
    ],
)
async def test_eth_demo_cap_requires_verified_proposal_at_prepare_and_claim(
    monkeypatch, environment, symbol, qty, allow_verified_entry, proof, reason
):
    events: list[str] = []
    journal = _FakeJournal(events)
    journal.scalp_signal_proven = AsyncMock(return_value=proof)
    service = _service(
        events,
        journal=journal,
        environment=environment,
        limits=RiskLimits(verified_eth_demo_entry_max_order_notional=Decimal("15")),
        allow_verified_eth_demo_entry=allow_verified_entry,
    )
    # Keep market admission independent of this test of durable ownership and risk.
    monkeypatch.setattr(service, "_admission_failure", lambda *_args, **_kwargs: None)
    guard = (
        OrderAdmissionGuard(
            source="scalp_v1",
            signal_id="selected-iteration",
            valid_until=NOW + timedelta(seconds=2),
            flow_window_start=NOW - timedelta(seconds=5),
            entry_price=Decimal("3000"),
            stop_loss=Decimal("2999"),
            take_profit=Decimal("3010"),
            max_price_deviation_percent=Decimal("0.05"),
        )
        if proof is not None
        else None
    )
    request = _request(
        symbol=symbol,
        qty=Decimal(qty),
        price=Decimal("3000"),
        time_in_force=TimeInForce.IOC,
        admission_guard=guard,
    )
    if reason is not None:
        with pytest.raises(RiskCheckRejected) as exc_info:
            await service.prepare_order(request, actor="test", idempotency_key="eth-demo")
        _assert_rejected_before_network(exc_info, journal, events, reason)
        return

    intent = await service.prepare_order(request, actor="test", idempotency_key="eth-demo")
    assert intent.status == InternalOrderStatus.PENDING_SUBMISSION
    journal.scalp_signal_proven.assert_awaited_once_with(intent.request)
    await service.revalidate_prepared(intent)
    assert journal.scalp_signal_proven.await_count == 2
    journal.scalp_signal_proven.return_value = False
    with pytest.raises(RiskCheckRejected, match="persisted scalp signal"):
        await service.revalidate_prepared(intent)
    assert "gateway.submit" not in events


# --- Идемпотентность / replay ---


@pytest.mark.parametrize("stored_environment", ["paper", None])
async def test_replay_cannot_return_an_intent_from_another_environment(stored_environment) -> None:
    events: list[str] = []
    journal = _FakeJournal(events)
    link = order_link_id_for("shared-key")
    journal.entries[link] = OrderJournal(
        intent=OrderIntent(
            intent_id="old-mode-intent",
            order_link_id=link,
            request=_request(),
            environment=stored_environment,
            status=InternalOrderStatus.ACKNOWLEDGED,
            created_at=NOW,
        ),
        order=None,
    )
    service = _service(events, journal=journal, environment="demo")

    with pytest.raises(DomainValidationError, match="another execution environment"):
        await service.place_order(_request(), actor="test", idempotency_key="shared-key")

    assert "gateway.submit" not in events


async def test_replay_returns_existing_intent_without_network() -> None:
    events: list[str] = []
    journal = _FakeJournal(events)
    existing = OrderIntent(
        intent_id="intent-1",
        order_link_id=order_link_id_for("key-1"),
        request=_request(),
        status=InternalOrderStatus.ACKNOWLEDGED,
        created_at=NOW,
    )
    journal.entries[existing.order_link_id] = OrderJournal(intent=existing, order=None)
    gateway = _FakeTradingGateway(events)
    service = _service(events, journal=journal, gateway=gateway)

    result = await service.place_order(_request(), actor="tester", idempotency_key="key-1")

    assert result is existing
    assert gateway.submitted == []
    assert journal.saved_intents == []
    assert journal.risk_events == []
    assert journal.audit_entries[-1]["action"] == "place_order.replay"


async def test_repeated_place_order_with_same_key_creates_single_order() -> None:
    events: list[str] = []
    journal = _FakeJournal(events)
    gateway = _FakeTradingGateway(events)
    service = _service(events, journal=journal, gateway=gateway)

    first = await service.place_order(_request(), actor="tester", idempotency_key="key-1")
    second = await service.place_order(_request(), actor="tester", idempotency_key="key-1")

    assert second.order_link_id == first.order_link_id
    assert len(gateway.submitted) == 1  # второй ордер не создан
    assert len(journal.saved_intents) == 1
    assert len(journal.saved_orders) == 1


async def test_duplicate_save_race_returns_existing_intent() -> None:
    # save_intent падает с дубликатом, но get_order_journal находит чужую запись
    # (гонка двух одинаковых ключей) — победивший intent возвращается как replay.
    events: list[str] = []
    journal = _FakeJournal(events)
    raced = OrderIntent(
        intent_id="intent-raced",
        order_link_id=order_link_id_for("key-1"),
        request=_request(),
        status=InternalOrderStatus.ACKNOWLEDGED,
        created_at=NOW,
    )
    journal.entries[raced.order_link_id] = OrderJournal(intent=raced, order=None)
    journal.hide_entry_once = True
    journal.fail_next_save = True
    gateway = _FakeTradingGateway(events)
    service = _service(events, journal=journal, gateway=gateway)

    result = await service.place_order(_request(), actor="tester", idempotency_key="key-1")

    assert result is raced
    assert "gateway.submit" not in events


# --- Fail-closed отказы ДО сетевого вызова ---


async def test_unprotected_entry_blocks_new_order_before_network() -> None:
    events: list[str] = []
    journal = _FakeJournal(events)
    journal.unprotected_entry = True
    service = _service(events, journal=journal)

    with pytest.raises(RiskCheckRejected) as error:
        await service.place_order(_request(), actor="tester", idempotency_key="new-entry")

    _assert_rejected_before_network(error, journal, events, "UNPROTECTED_POSITION")


@pytest.mark.parametrize(
    "market_state",
    [
        pytest.param(_FakeMarketState(stale=True), id="is_stale_true"),
        pytest.param(_FakeMarketState(ticker=None), id="ticker_missing"),
        pytest.param(
            _FakeMarketState(ticker=_ticker(NOW - timedelta(seconds=31))),
            id="ticker_older_than_data_max_age",
        ),
    ],
)
async def test_stale_market_data_rejected_before_network(
    market_state: _FakeMarketState,
) -> None:
    events: list[str] = []
    journal = _FakeJournal(events)
    gateway = _FakeTradingGateway(events)
    service = _service(events, journal=journal, gateway=gateway, market_state=market_state)

    with pytest.raises(RiskCheckRejected) as exc_info:
        await service.place_order(_request(), actor="tester", idempotency_key="key-1")

    _assert_rejected_before_network(exc_info, journal, events, "STALE_MARKET_DATA")


async def test_time_sync_failure_rejected_before_network() -> None:
    events: list[str] = []
    journal = _FakeJournal(events)
    gateway = _FakeTradingGateway(events)
    service = _service(events, journal=journal, gateway=gateway, time_sync=_FakeTimeSync(fail=True))

    with pytest.raises(RiskCheckRejected) as exc_info:
        await service.place_order(_request(), actor="tester", idempotency_key="key-1")

    _assert_rejected_before_network(exc_info, journal, events, "TIME_SYNC")


async def test_unavailable_balances_rejected_before_network() -> None:
    events: list[str] = []
    journal = _FakeJournal(events)
    gateway = _FakeTradingGateway(events)
    service = _service(
        events,
        journal=journal,
        gateway=gateway,
        account=_FakeAccountGateway(fail=True),
    )

    with pytest.raises(RiskCheckRejected) as exc_info:
        await service.place_order(_request(), actor="tester", idempotency_key="key-1")

    _assert_rejected_before_network(exc_info, journal, events, "BALANCE_UNVERIFIED")


async def test_unknown_submission_pending_rejected_before_network() -> None:
    events: list[str] = []
    journal = _FakeJournal(events)
    journal.unknown_pending = True
    gateway = _FakeTradingGateway(events)
    service = _service(events, journal=journal, gateway=gateway)

    with pytest.raises(RiskCheckRejected) as exc_info:
        await service.place_order(_request(), actor="tester", idempotency_key="key-1")

    _assert_rejected_before_network(exc_info, journal, events, "UNKNOWN_SUBMISSION_PENDING")


async def test_risk_manager_rejection_recorded_before_network() -> None:
    events: list[str] = []
    journal = _FakeJournal(events)
    gateway = _FakeTradingGateway(events)
    strict_limits = LIMITS.model_copy(update={"max_order_notional": Decimal("10")})
    service = _service(events, journal=journal, gateway=gateway, limits=strict_limits)

    with pytest.raises(RiskCheckRejected) as exc_info:
        await service.place_order(_request(), actor="tester", idempotency_key="key-1")

    _assert_rejected_before_network(exc_info, journal, events, "MAX_NOTIONAL_EXCEEDED")


# --- Happy path place_order ---


async def test_place_order_acknowledged_saves_intent_before_submit() -> None:
    events: list[str] = []
    journal = _FakeJournal(events)
    gateway = _FakeTradingGateway(events)
    service = _service(events, journal=journal, gateway=gateway)

    result = await service.place_order(
        _request(), actor="tester", idempotency_key="key-1", correlation_id="corr-1"
    )

    assert result.status == InternalOrderStatus.ACKNOWLEDGED
    assert result.order_link_id == order_link_id_for("key-1")
    assert result.request.order_link_id == order_link_id_for("key-1")
    # Порядок инварианта: намерение записано ДО сетевого вызова.
    assert events.index("journal.save_intent") < events.index("gateway.submit")
    assert events.index("journal.audit:place_order") < events.index("journal.acquire_entry_lock")
    assert events.index("journal.acquire_entry_lock") < events.index("journal.save_intent")
    assert events.index("journal.release_entry_lock") < events.index("gateway.submit")
    assert gateway.submitted[0].order_link_id == order_link_id_for("key-1")
    assert len(journal.saved_orders) == 1
    saved = journal.saved_orders[0]
    assert saved.status == InternalOrderStatus.ACKNOWLEDGED
    assert saved.order_id == "ord-1"
    assert saved.order_link_id == order_link_id_for("key-1")
    # Статус намерения в журнале приведён к итогу ack (replay вернёт его же).
    assert journal.intent_status_updates == [
        (order_link_id_for("key-1"), InternalOrderStatus.ACKNOWLEDGED)
    ]
    assert journal.entries[order_link_id_for("key-1")].intent.status == (
        InternalOrderStatus.ACKNOWLEDGED
    )


async def test_place_order_rejected_ack_marks_intent_rejected() -> None:
    events: list[str] = []
    journal = _FakeJournal(events)
    ack = SubmissionAck(accepted=False, order_link_id="ol-1", reject_reason="minNotional")
    gateway = _FakeTradingGateway(events, ack=ack)
    service = _service(events, journal=journal, gateway=gateway)

    result = await service.place_order(_request(), actor="tester", idempotency_key="key-1")

    assert result.status == InternalOrderStatus.REJECTED
    assert len(journal.saved_orders) == 1
    assert journal.saved_orders[0].status == InternalOrderStatus.REJECTED
    assert journal.intent_status_updates == [
        (order_link_id_for("key-1"), InternalOrderStatus.REJECTED)
    ]
    assert "gateway.submit" in events  # отказ биржи — ПОСЛЕ сети, intent сохранён


# --- Сбой транспорта при submit: UNKNOWN_SUBMISSION, без слепых повторов (T2.7) ---


async def test_submit_transport_failure_marks_intent_unknown_submission() -> None:
    # Таймаут POST: ордер мог доехать до биржи, исход неизвестен (спека §8.3).
    events: list[str] = []
    journal = _FakeJournal(events)
    gateway = _FakeTradingGateway(events, submit_error=TransportError("connection timeout"))
    service = _service(events, journal=journal, gateway=gateway)

    with pytest.raises(SubmissionOutcomeUnknownError, match="UNKNOWN_SUBMISSION"):
        await service.place_order(_request(), actor="tester", idempotency_key="key-1")

    assert events.count("gateway.submit") == 1  # слепых повторов нет
    assert journal.intent_status_updates == [
        (order_link_id_for("key-1"), InternalOrderStatus.UNKNOWN_SUBMISSION)
    ]
    assert journal.entries[order_link_id_for("key-1")].intent.status == (
        InternalOrderStatus.UNKNOWN_SUBMISSION
    )
    assert journal.saved_orders == []  # ack не получен — биржевая заявка не писалась
    assert journal.audit_entries[-1]["action"] == "place_order.unknown_submission"


async def test_replay_after_unknown_submission_returns_same_intent_without_network() -> None:
    # Повтор с тем же Idempotency-Key после потери ACK — replay, не второй ордер:
    # reconciler (T2.7) разрешит статус по orderLinkId/истории/fills.
    events: list[str] = []
    journal = _FakeJournal(events)
    gateway = _FakeTradingGateway(events, submit_error=TransportError("connection timeout"))
    service = _service(events, journal=journal, gateway=gateway)

    with pytest.raises(SubmissionOutcomeUnknownError):
        await service.place_order(_request(), actor="tester", idempotency_key="key-1")
    replay = await service.place_order(_request(), actor="tester", idempotency_key="key-1")

    assert replay.status == InternalOrderStatus.UNKNOWN_SUBMISSION
    assert replay.order_link_id == order_link_id_for("key-1")
    assert events.count("gateway.submit") == 1
    assert journal.audit_entries[-1]["action"] == "place_order.replay"


# --- Отмена не режется риск-проверками ---


async def test_cancel_order_works_despite_stale_market_data() -> None:
    events: list[str] = []
    journal = _FakeJournal(events)
    gateway = _FakeTradingGateway(events)
    service = _service(
        events, journal=journal, gateway=gateway, market_state=_FakeMarketState(stale=True)
    )

    ack = await service.cancel_order(symbol="BTCUSDT", actor="tester", order_link_id="ol-1")

    assert ack.accepted
    assert gateway.cancelled == [(None, "ol-1", "BTCUSDT")]
    assert journal.risk_events == []  # отмена уменьшает экспозицию — без риск-проверок


async def test_cancel_order_requires_order_id_or_link_id() -> None:
    events: list[str] = []
    service = _service(events)

    with pytest.raises(DomainValidationError, match="order_id or order_link_id"):
        await service.cancel_order(symbol="BTCUSDT", actor="tester")

    assert "gateway.cancel" not in events


async def test_cancel_all_without_confirm_is_rejected_without_network() -> None:
    events: list[str] = []
    gateway = _FakeTradingGateway(events)
    service = _service(events, gateway=gateway)

    with pytest.raises(DomainValidationError, match="confirm=True"):
        await service.cancel_all_open_orders(symbol="BTCUSDT", actor="tester", confirm=False)

    assert "gateway.open_orders" not in events
    assert "gateway.cancel" not in events


def _open_order(order_link_id: str) -> ExchangeOrder:
    return ExchangeOrder(
        order_id=f"ord-{order_link_id}",
        order_link_id=order_link_id,
        symbol="BTCUSDT",
        side=OrderSide.BUY,
        order_type=OrderType.LIMIT,
        qty=Decimal("0.001"),
        price=Decimal("60000"),
        status=InternalOrderStatus.ACKNOWLEDGED,
        created_at=NOW,
        updated_at=NOW,
    )


async def test_cancel_all_with_confirm_cancels_every_open_order() -> None:
    events: list[str] = []
    gateway = _FakeTradingGateway(events)
    gateway.open_orders_result = [_open_order("ol-1"), _open_order("ol-2")]
    service = _service(events, gateway=gateway)

    acks = await service.cancel_all_open_orders(symbol="BTCUSDT", actor="tester", confirm=True)

    assert len(acks) == 2
    assert [call[1] for call in gateway.cancelled] == ["ol-1", "ol-2"]
    assert all(call[2] == "BTCUSDT" for call in gateway.cancelled)


async def test_cancel_routes_native_filter_into_gateway_and_audit() -> None:
    events: list[str] = []
    journal = _FakeJournal(events)
    gateway = _FakeTradingGateway(events)
    service = _service(events, journal=journal, gateway=gateway)
    await service.cancel_order(
        symbol="BTCUSDT", actor="tester", order_id="owned-child", order_filter=OrderFilter.TP_SL
    )
    assert gateway.cancel_filters == [OrderFilter.TP_SL]
    assert journal.audit_entries[-1]["payload"]["order_filter"] == "tpslOrder"


async def test_cancel_all_preflights_unknown_native_filter_before_any_commands() -> None:
    events: list[str] = []
    gateway = _FakeTradingGateway(events)
    gateway.open_orders_result = [
        _open_order("ol-1"),
        _open_order("native").model_copy(update={"stop_order_type": "BidirectionalTpslOrder"}),
    ]
    service = _service(events, gateway=gateway)
    with pytest.raises(DomainValidationError, match="verified filter"):
        await service.cancel_all_open_orders(symbol="BTCUSDT", actor="tester", confirm=True)
    assert not gateway.cancelled


def test_market_slippage_risk_estimate_includes_best_ask_and_tolerance() -> None:
    service = _service([])
    order = SpotOrderRequest(
        symbol="BTCUSDT", side="Buy", order_type="Market", qty="0.001", slippage_tolerance="0.5"
    )
    ticker = _ticker().model_copy(update={"ask1_price": Decimal("61000")})
    assert service._estimate_notional(order, ticker) == Decimal("61.305")


@pytest.mark.parametrize("side, expected", [("Buy", "61.305"), ("Sell", "60.300")])
def test_spot_ws_ticker_uses_fresh_orderbook_quote_for_slippage(side, expected) -> None:
    cache = Mock(spec=MarketStateCache)
    cache.book_is_stale.return_value = False
    cache.book_snapshot.return_value = OrderBook(
        symbol="BTCUSDT",
        bids=[BookLevel(price="59000", qty="1")],
        asks=[BookLevel(price="61000", qty="1")],
        received_at=NOW,
    )
    service = _service([], market_state=cache)
    order = SpotOrderRequest(
        symbol="BTCUSDT", side=side, order_type="Market", qty="0.001", slippage_tolerance="0.5"
    )
    assert _ticker().ask1_price is None and _ticker().bid1_price is None
    assert service._estimate_notional(order, _ticker()) == Decimal(expected)


async def test_market_sell_slippage_uses_verified_exchange_clock_for_book_cts() -> None:
    cache = Mock(spec=MarketStateCache)
    cache.ticker.return_value = _ticker()
    cache.is_stale.return_value = False
    cache.book_is_stale.return_value = False
    cache.book_snapshot.return_value = OrderBook(
        symbol="BTCUSDT",
        bids=[BookLevel(price="59000", qty="1")],
        asks=[BookLevel(price="61000", qty="1")],
        received_at=NOW - timedelta(milliseconds=20),
        exchange_time=NOW + timedelta(milliseconds=450),
    )
    service = _service([], market_state=cache)
    clock = Mock()
    clock.now.return_value = NOW + timedelta(milliseconds=650)
    service._signing_clock = clock
    request = SpotOrderRequest(
        symbol="BTCUSDT", side="Sell", order_type="Market", qty="0.001", slippage_tolerance="0.5"
    )

    assert service._estimate_notional(request, _ticker()) == Decimal("60.300")
    cache.book_snapshot.return_value = cache.book_snapshot.return_value.model_copy(
        update={"received_at": NOW - DATA_MAX_AGE - timedelta(milliseconds=1)}
    )
    with pytest.raises(RiskCheckRejected) as exc_info:
        await service._build_context(request, opens_new_position=False)
    assert exc_info.value.reason == "STALE_MARKET_DATA"


@pytest.mark.parametrize("offset", [-31, 1])
def test_slippage_does_not_use_old_or_future_orderbook_when_ticker_has_no_quote(offset) -> None:
    cache = Mock(spec=MarketStateCache)
    cache.book_is_stale.return_value = False
    cache.book_snapshot.return_value = OrderBook(
        symbol="BTCUSDT",
        bids=[BookLevel(price="59000", qty="1")],
        asks=[BookLevel(price="61000", qty="1")],
        received_at=NOW + timedelta(seconds=offset),
    )
    service = _service([], market_state=cache)
    order = SpotOrderRequest(
        symbol="BTCUSDT", side="Buy", order_type="Market", qty="0.001", slippage_tolerance="0.5"
    )
    with pytest.raises(DomainValidationError, match="fresh best quote"):
        service._estimate_notional(order, _ticker())


# --- Amend ---


async def test_amend_without_qty_and_price_is_rejected() -> None:
    events: list[str] = []
    gateway = _FakeTradingGateway(events)
    service = _service(events, gateway=gateway)

    with pytest.raises(DomainValidationError, match="qty or price"):
        await service.amend_order(order_link_id="ol-1", symbol="BTCUSDT", actor="tester")

    assert "gateway.amend" not in events


async def test_amend_unknown_order_link_id_raises_not_found() -> None:
    events: list[str] = []
    gateway = _FakeTradingGateway(events)
    service = _service(events, gateway=gateway)

    with pytest.raises(NotFoundError, match="ol-missing"):
        await service.amend_order(
            order_link_id="ol-missing",
            symbol="BTCUSDT",
            actor="tester",
            qty=Decimal("0.002"),
        )

    assert "gateway.amend" not in events


async def test_replay_after_waiting_for_entry_lock_precedes_risk_checks() -> None:
    events: list[str] = []
    journal = _FakeJournal(events)
    existing = OrderIntent(
        intent_id="pending-same-key",
        order_link_id=order_link_id_for("same-key"),
        request=_request(),
        status=InternalOrderStatus.PENDING_SUBMISSION,
        created_at=NOW,
    )
    journal.entries[existing.order_link_id] = OrderJournal(intent=existing, order=None)
    journal.hide_entry_once = True
    journal.unknown_pending = journal.unprotected_entry = True

    result = await _service(events, journal=journal).place_order(
        _request(),
        actor="test",
        idempotency_key="same-key",
    )

    assert result is existing
    assert not journal.risk_events
    assert "gateway.submit" not in events
    assert "journal.acquire_entry_lock" in events
    assert "journal.release_entry_lock" in events
    assert journal.audit_entries[-1]["action"] == "place_order.replay"


async def test_sell_reducing_exposure_skips_entry_admission_lock() -> None:
    events: list[str] = []

    await _service(events).place_order(
        _request(side=OrderSide.SELL),
        actor="test",
        idempotency_key="exit",
    )

    assert "gateway.submit" in events
    assert "journal.acquire_entry_lock" not in events
    assert "journal.release_entry_lock" not in events


@pytest.mark.parametrize(
    "error", [RuntimeError("unexpected context failure"), asyncio.CancelledError()]
)
async def test_admission_releases_lock_after_unexpected_failure_or_cancellation(
    error: BaseException,
) -> None:
    class _BrokenTimeSync(_FakeTimeSync):
        async def verify(self) -> None:
            raise error

    events: list[str] = []
    journal = _FakeJournal(events)
    service = _service(events, journal=journal, time_sync=_BrokenTimeSync())

    with pytest.raises(type(error)):
        await service.place_order(_request(), actor="test", idempotency_key="failed-entry")

    assert events[-1] == "journal.release_entry_lock"
    assert "gateway.submit" not in events
    assert not journal.saved_intents


async def test_admission_releases_lock_after_risk_rejection() -> None:
    events: list[str] = []
    service = _service(events, time_sync=_FakeTimeSync(fail=True))

    with pytest.raises(RiskCheckRejected):
        await service.place_order(_request(), actor="test", idempotency_key="rejected-entry")

    assert events[-1] == "journal.release_entry_lock"
    assert "gateway.submit" not in events


async def test_waiting_replay_keeps_environment_check_and_releases_entry_lock() -> None:
    events: list[str] = []
    journal = _FakeJournal(events)
    intent = OrderIntent(
        intent_id="other-environment",
        order_link_id=order_link_id_for("same-key"),
        environment="paper",
        request=_request(),
        created_at=NOW,
    )
    journal.entries[intent.order_link_id] = OrderJournal(intent=intent, order=None)
    journal.hide_entry_once = True

    with pytest.raises(DomainValidationError, match="another execution environment"):
        await _service(events, journal=journal, environment="demo").place_order(
            _request(),
            actor="test",
            idempotency_key="same-key",
        )

    assert events[-1] == "journal.release_entry_lock"
    assert "gateway.submit" not in events


# --- order_link_id_for ---


def test_order_link_id_is_deterministic() -> None:
    assert order_link_id_for("key-1") == order_link_id_for("key-1")
    assert order_link_id_for("key-1") != order_link_id_for("key-2")


def test_order_link_id_format_is_ol_prefix_and_36_chars() -> None:
    order_link_id = order_link_id_for("key-1")
    assert len(order_link_id) == 36
    assert order_link_id.startswith("ol")


def test_order_link_id_key_is_trimmed() -> None:
    assert order_link_id_for("  key-1  ") == order_link_id_for("key-1")


@pytest.mark.parametrize("key", ["", "   "])
def test_order_link_id_rejects_empty_key(key: str) -> None:
    with pytest.raises(DomainValidationError, match="non-empty"):
        order_link_id_for(key)
