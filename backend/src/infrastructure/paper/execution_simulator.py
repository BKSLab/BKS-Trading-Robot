"""Paper execution gateway (T2.9): виртуальный Spot-счёт поверх MarketStateCache.

Модель намеренно упрощена и не предсказывает реальное исполнение Bybit:

* Market — немедленный IOC по свежим уровням противоположной стороны книги;
  GTC Limit сохраняет остаток, IOC/FOK Limit отменяет неисполненный остаток.
* Видимый объём расходуется всеми paper-ордерами совместно; resting Limit
  обрабатываются FIFO по приёму внутри match_orders.
  Повтор того же снимка не восполняет объём; новый снимок восполняет его целиком.
  Нет очереди реальных участников, задержек, скрытой ликвидности и price impact.
* Если свежей книги нет, resting Limit может исполняться по закрытой свече
  выбранного интервала: только ордера с текущими qty/price до её начала, касание
  low/high, цена исполнения = limit, общий объём <= volume * participation.
  Незакрытые, будущие и старые свечи не используются; повтор свечи не даёт
  дополнительного объёма. Market без свежей книги отклоняется.
* Первый crossing Limit — taker; resting Limit и свечные fills — maker.
  Комиссия удерживается в quote asset с округлением вниз до quote_precision;
  стоимость = точное Decimal price * qty. Buy резервирует limit * остаток
  с запасом на большую из комиссий и округлением резерва вверх. Sell
  резервирует базовый актив, комиссию платит из полученной quote currency.
* TP/SL и conditional orders явно отклоняются: симулятор не подтверждает
  защиту, которой ещё нет (T2.8). Все возвращаемые торговые DTO — paper.

Сам симулятор держит состояние в памяти; production gateway сохраняет его
версионированный снимок перед подтверждением команды и восстанавливает при рестарте.
Владелец процесса вызывает match_orders после обновления рыночного cache и
регулярно забирает drain_events для журнала/публикации. Автоматического polling,
фонового торгового цикла, HTTP-клиента и обращения к Bybit здесь нет.
"""

import asyncio
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import ROUND_DOWN, ROUND_UP, Decimal
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, ValidationError

from src.core.clock import UtcNow, system_utc_now
from src.domain.events import EventChannel, EventSource, PlatformEvent
from src.domain.market.intervals import interval_to_ms
from src.domain.market.models import Candle, Instrument, OrderBook
from src.domain.market.orderbook import StaleOrderBookError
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
    Fill,
    SpotOrderRequest,
    SubmissionAck,
)
from src.domain.trading.order_state import (
    OrderStateMachine,
    OrderStateTransition,
    OrderUpdatedPayload,
    build_order_updated_event,
)
from src.exceptions import DomainValidationError, InvalidOrderTransitionError
from src.infrastructure.paper.state import (
    PAPER_STATE_VERSION,
    PaperBookState,
    PaperCandleState,
    PaperConfigState,
    PaperLevelState,
    PaperOrderState,
    PaperSnapshot,
    PaperStateUnavailableError,
    snapshot_digest,
)
from src.services.instrument_service import round_quantity_down, validate_order_constraints
from src.services.market_state import MarketStateCache

_ZERO = Decimal(0)
_ONE = Decimal(1)
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_OPEN_STATUSES = frozenset({InternalOrderStatus.ACKNOWLEDGED, InternalOrderStatus.PARTIALLY_FILLED})


@dataclass(frozen=True)
class PaperExecutionConfig:
    """Параметры упрощённой модели; ставки — доли, 0.001 = 0.1%."""

    maker_fee_rate: Decimal = Decimal("0.001")
    taker_fee_rate: Decimal = Decimal("0.001")
    max_data_age: timedelta = timedelta(seconds=30)
    candle_participation: Decimal = Decimal("0.1")
    candle_interval: str = "1"

    def __post_init__(self) -> None:
        for name, value in (
            ("maker_fee_rate", self.maker_fee_rate),
            ("taker_fee_rate", self.taker_fee_rate),
            ("candle_participation", self.candle_participation),
        ):
            if (
                not isinstance(value, Decimal)
                or not value.is_finite()
                or not _ZERO <= value <= _ONE
            ):
                raise DomainValidationError(f"{name} must be a finite Decimal in [0, 1].")
        if self.maker_fee_rate == _ONE or self.taker_fee_rate == _ONE:
            raise DomainValidationError("Paper fee rates must be below 1.")
        if self.max_data_age <= timedelta(0):
            raise DomainValidationError("Paper max_data_age must be positive.")
        interval_to_ms(self.candle_interval)


@dataclass
class _Level:
    price: Decimal
    remaining: Decimal


@dataclass
class _BookLiquidity:
    fingerprint: tuple[Any, ...]
    bids: list[_Level]
    asks: list[_Level]


@dataclass
class _CandleLiquidity:
    open_time: datetime
    remaining: Decimal


@dataclass
class _PlannedFill:
    level: _Level
    qty: Decimal


@dataclass
class _PaperOrder:
    ordinal: int
    request: SpotOrderRequest
    machine: OrderStateMachine
    created_at: datetime
    updated_at: datetime
    terms_active_at: datetime
    reserved_asset: str | None = None
    reserved: Decimal = _ZERO

    @property
    def remaining(self) -> Decimal:
        return self.request.qty - self.machine.filled_qty


class PaperExecutionSimulator:
    """Реализация BybitTradingGateway и BybitAccountGateway без сетевого I/O.

    Один объект владеет виртуальным счётом и используется обоими портами.
    Команды/reads сериализуются asyncio.Lock; публикуемые события — снимки,
    внешнее изменение возвращённого DTO не меняет счёт. Вызовы выполняются
    в одном event loop, drain_events не предназначен для другого потока.
    """

    environment = "paper"

    def __init__(
        self,
        market_state: MarketStateCache,
        instruments: Sequence[Instrument],
        initial_balances: Mapping[str, Decimal],
        *,
        config: PaperExecutionConfig,
        utc_now: UtcNow = system_utc_now,
    ) -> None:
        self._market_state = market_state
        self._instruments = {item.symbol: item.model_copy(deep=True) for item in instruments}
        if not self._instruments or len(self._instruments) != len(instruments):
            raise DomainValidationError("Paper instruments must be non-empty and unique.")
        for instrument in self._instruments.values():
            if (
                instrument.base_precision < 0
                or instrument.quote_precision < 0
                or not instrument.tick_size.is_finite()
                or instrument.tick_size <= 0
                or instrument.base_coin == instrument.quote_coin
            ):
                raise DomainValidationError("Paper instrument has invalid precision or assets.")
        self._free: dict[str, Decimal] = {}
        for asset, amount in initial_balances.items():
            if not asset or not isinstance(amount, Decimal) or not amount.is_finite() or amount < 0:
                raise DomainValidationError("Paper initial balances must be non-negative Decimals.")
            self._free[asset] = amount
        for instrument in self._instruments.values():
            self._free.setdefault(instrument.base_coin, _ZERO)
            self._free.setdefault(instrument.quote_coin, _ZERO)
        self._config = config
        self._utc_now = utc_now
        self._orders: dict[str, _PaperOrder] = {}
        self._submissions: dict[str, tuple[SpotOrderRequest, SubmissionAck]] = {}
        self._order_ids: dict[str, str] = {}
        self._fills: list[Fill] = []
        self._events: list[PlatformEvent[Any]] = []
        self._books: dict[str, _BookLiquidity] = {}
        self._candles: dict[str, _CandleLiquidity] = {}
        self._event_sequence = 0
        self._lock = asyncio.Lock()

    # Блок durable snapshot; владелец сериализует доступ вместе с командами.

    def _snapshot_config(self) -> PaperConfigState:
        return PaperConfigState(
            maker_fee_rate=self._config.maker_fee_rate,
            taker_fee_rate=self._config.taker_fee_rate,
            max_data_age_microseconds=self._config.max_data_age // timedelta(microseconds=1),
            candle_participation=self._config.candle_participation,
            candle_interval=self._config.candle_interval,
        )

    def snapshot(self) -> dict[str, Any]:
        """Encode exact state, including consumed liquidity and pending event IDs.

        The owner must serialize this synchronous operation with mutations.
        Event replay after restart is at least once; fills retain stable exec_id.
        """
        books = {}
        for symbol, book in self._books.items():
            update_id, sequence, received_at, bids, asks = book.fingerprint
            books[symbol] = PaperBookState(
                update_id=update_id,
                sequence=sequence,
                unversioned_received_at=received_at,
                bids=[
                    PaperLevelState(price=price, qty=qty, remaining=level.remaining)
                    for (price, qty), level in zip(bids, book.bids, strict=True)
                ],
                asks=[
                    PaperLevelState(price=price, qty=qty, remaining=level.remaining)
                    for (price, qty), level in zip(asks, book.asks, strict=True)
                ],
            )
        state = PaperSnapshot(
            schema_version=PAPER_STATE_VERSION,
            config=self._snapshot_config(),
            instruments=[self._instruments[key] for key in sorted(self._instruments)],
            free=self._free,
            orders=[
                PaperOrderState(
                    ordinal=record.ordinal,
                    request=record.request,
                    original_request=self._submissions[key][0],
                    acknowledgment=self._submissions[key][1],
                    status=record.machine.status,
                    filled_qty=record.machine.filled_qty,
                    avg_fill_price=record.machine.avg_fill_price,
                    created_at=record.created_at,
                    updated_at=record.updated_at,
                    terms_active_at=record.terms_active_at,
                    reserved_asset=record.reserved_asset,
                    reserved=record.reserved,
                )
                for key, record in self._orders.items()
            ],
            fills=self._fills,
            events=[event.model_dump(mode="json") for event in self._events],
            books=books,
            candles={
                symbol: PaperCandleState(open_time=budget.open_time, remaining=budget.remaining)
                for symbol, budget in self._candles.items()
            },
            event_sequence=self._event_sequence,
        )
        payload = state.model_dump(mode="json")
        snapshot_digest(payload)
        return payload

    def restore_snapshot(self, payload: dict[str, Any]) -> None:
        """Validate a full versioned snapshot before atomically replacing memory.

        Unknown formats, changed execution rules and incoherent balances/orders
        block startup. Market data itself must be restored independently.
        """
        try:
            snapshot_digest(payload)
            state = PaperSnapshot.model_validate(payload)
            if state.config != self._snapshot_config() or state.instruments != [
                self._instruments[key] for key in sorted(self._instruments)
            ]:
                raise ValueError("Paper execution configuration or instruments changed.")
            orders, submissions, order_ids = self._restore_orders(state)
            books = {}
            for symbol, book in state.books.items():
                self._instrument(symbol)
                if (book.update_id is None and book.sequence is None) != (
                    book.unversioned_received_at is not None
                ) or any(level.remaining > level.qty for level in (*book.bids, *book.asks)):
                    raise ValueError("Invalid paper liquidity budget.")
                books[symbol] = _BookLiquidity(
                    fingerprint=(
                        book.update_id,
                        book.sequence,
                        book.unversioned_received_at,
                        tuple((level.price, level.qty) for level in book.bids),
                        tuple((level.price, level.qty) for level in book.asks),
                    ),
                    bids=[_Level(level.price, level.remaining) for level in book.bids],
                    asks=[_Level(level.price, level.remaining) for level in book.asks],
                )
            for symbol in state.candles:
                self._instrument(symbol)
            events: list[PlatformEvent[Any]] = []
            for raw in state.events:
                channel = EventChannel(raw["type"])
                payload_type: type[BaseModel]
                if channel == EventChannel.ORDER_UPDATED:
                    payload_type = OrderUpdatedPayload
                elif channel == EventChannel.EXECUTION_CREATED:
                    payload_type = Fill
                elif channel == EventChannel.ACCOUNT_BALANCE:
                    payload_type = AssetBalance
                else:
                    raise ValueError("Unexpected paper event channel.")
                event = PlatformEvent[Any].model_validate(raw)
                event.payload = payload_type.model_validate(raw["payload"])
                if (
                    event.source != EventSource.PAPER
                    or event.environment != "paper"
                    or event.schema_version != "1"
                    or event.sequence is None
                    or not 0 < event.sequence <= state.event_sequence
                ):
                    raise ValueError("Invalid paper event metadata.")
                events.append(event)
            if len({event.event_id for event in events}) != len(events):
                raise ValueError("Duplicate paper event ID.")
            self._free = dict(state.free)
            self._orders, self._submissions, self._order_ids = orders, submissions, order_ids
            self._fills, self._events, self._books = state.fills, events, books
            self._candles = {
                symbol: _CandleLiquidity(budget.open_time, budget.remaining)
                for symbol, budget in state.candles.items()
            }
            self._event_sequence = state.event_sequence
        except (
            ValidationError,
            ValueError,
            KeyError,
            ArithmeticError,
            DomainValidationError,
            InvalidOrderTransitionError,
        ) as error:
            raise PaperStateUnavailableError(
                "Paper account snapshot is incompatible or corrupt."
            ) from error

    def _restore_orders(
        self, state: PaperSnapshot
    ) -> tuple[
        dict[str, _PaperOrder],
        dict[str, tuple[SpotOrderRequest, SubmissionAck]],
        dict[str, str],
    ]:
        orders: dict[str, _PaperOrder] = {}
        submissions: dict[str, tuple[SpotOrderRequest, SubmissionAck]] = {}
        order_ids: dict[str, str] = {}
        grouped_fills: dict[str, list[Fill]] = {}
        seen_exec_ids: set[str] = set()
        for fill in state.fills:
            if (
                fill.environment != "paper"
                or not fill.order_link_id
                or fill.exec_id in seen_exec_ids
                or any(not value.is_finite() for value in (fill.price, fill.qty, fill.fee))
                or fill.price <= 0
                or fill.qty <= 0
                or fill.fee < 0
            ):
                raise ValueError("Invalid or duplicate paper fill.")
            seen_exec_ids.add(fill.exec_id)
            grouped_fills.setdefault(fill.order_link_id, []).append(fill)
        for saved in state.orders:
            request, original, ack = saved.request, saved.original_request, saved.acknowledgment
            key, order_id = request.order_link_id, ack.order_id
            instrument = self._instruments.get(request.symbol)
            if (
                not key
                or not key.strip()
                or key in orders
                or saved.ordinal != len(orders) + 1
                or not order_id
                or order_id in order_ids
                or ack.environment != "paper"
                or ack.order_link_id != key
                or original.order_link_id != key
                or (ack.accepted and instrument is None)
                or original.model_copy(update={"qty": request.qty, "price": request.price})
                != request
                or saved.updated_at < saved.created_at
                or not saved.created_at <= saved.terms_active_at <= saved.updated_at
            ):
                raise ValueError("Incoherent paper order metadata.")
            machine = OrderStateMachine(
                order_link_id=key,
                symbol=request.symbol,
                side=request.side,
                order_qty=request.qty,
            )
            machine.apply_submission_ack(ack, saved.created_at)
            for fill in grouped_fills.get(key, []):
                if (
                    instrument is None
                    or fill.order_id != order_id
                    or fill.symbol != request.symbol
                    or fill.side != request.side
                    or fill.fee_asset != instrument.quote_coin
                ):
                    raise ValueError("Paper fill does not match its order.")
                machine.apply_fill(fill, fill.observed_at)
            if saved.status == InternalOrderStatus.CANCELED:
                machine.apply_cancel(saved.updated_at)
            expected_asset = (
                None
                if instrument is None
                else instrument.quote_coin
                if request.side == OrderSide.BUY
                else instrument.base_coin
            )
            if (
                machine.status != saved.status
                or machine.filled_qty != saved.filled_qty
                or machine.avg_fill_price != saved.avg_fill_price
                or (ack.accepted and (not request.qty.is_finite() or request.qty <= 0))
                or (ack.accepted and saved.filled_qty > request.qty)
                or (saved.status not in _OPEN_STATUSES and saved.reserved != 0)
                or saved.reserved_asset not in (None, expected_asset)
                or (saved.reserved > 0 and saved.reserved_asset is None)
            ):
                raise ValueError("Incoherent paper order execution or reserve.")
            orders[key] = _PaperOrder(
                saved.ordinal,
                request,
                machine,
                saved.created_at,
                saved.updated_at,
                saved.terms_active_at,
                saved.reserved_asset,
                saved.reserved,
            )
            submissions[key] = (original, ack)
            order_ids[order_id] = key
        if set(grouped_fills) - set(orders):
            raise ValueError("Paper fills without an order.")
        required_assets = {
            asset
            for instrument in self._instruments.values()
            for asset in (instrument.base_coin, instrument.quote_coin)
        }
        if not required_assets <= set(state.free) or any(not asset for asset in state.free):
            raise ValueError("Paper account assets are missing.")
        return orders, submissions, order_ids

    # Блок торговых команд

    async def submit(self, order: SpotOrderRequest) -> SubmissionAck:
        """Принять/отклонить заявку; одинаковый order_link_id не создаёт второй.

        Args:
            order: Заявка с заранее сгенерированным непустым order_link_id.

        Returns:
            ACK принятия; fills и финальный статус читаются отдельно, как у Bybit.

        Raises:
            DomainValidationError: Ключ отсутствует или повторён с другой заявкой.
        """
        async with self._lock:
            key = order.order_link_id
            if not key or not key.strip():
                raise DomainValidationError("Paper submission requires order_link_id.")
            existing = self._submissions.get(key)
            if existing is not None:
                original, ack = existing
                if original != order:
                    raise DomainValidationError(
                        "order_link_id was already used for another request."
                    )
                return ack.model_copy(deep=True)

            now = self._utc_now()
            machine = OrderStateMachine(
                order_link_id=key,
                symbol=order.symbol,
                side=order.side,
                order_qty=order.qty,
            )
            machine.order_id = f"paper-order-{uuid4().hex}"
            record = _PaperOrder(
                ordinal=len(self._orders) + 1,
                request=order.model_copy(deep=True),
                machine=machine,
                created_at=now,
                updated_at=now,
                terms_active_at=now,
            )
            self._orders[key] = record
            self._order_ids[machine.order_id] = key
            try:
                instrument = self._instrument(order.symbol)
                liquidity = self._fresh_book(order.symbol, now)
                if liquidity is None:
                    raise DomainValidationError("Fresh order book required for paper submission.")
                self._validate_request(order, instrument, liquidity)
                plan = self._book_plan(record, liquidity)
                if order.order_type == OrderType.MARKET and not plan:
                    raise DomainValidationError("No executable paper market liquidity.")
                record.reserved_asset = (
                    instrument.quote_coin if order.side == OrderSide.BUY else instrument.base_coin
                )
                self._set_reserve(record, self._initial_reserve(record, plan))
            except DomainValidationError as error:
                ack = self._ack(record, accepted=False, reason=error.detail)
                transition = machine.apply_submission_ack(ack, now)
                self._emit_transition(record, transition)
            else:
                ack = self._ack(record)
                transition = machine.apply_submission_ack(ack, now)
                self._emit_transition(record, transition)
                if record.reserved:
                    self._emit_balance(record.reserved_asset)
                if order.time_in_force == TimeInForce.FOK and order.order_type == OrderType.LIMIT:
                    if sum((item.qty for item in plan), _ZERO) < order.qty:
                        self._cancel_record(record, "FOK liquidity unavailable.")
                    else:
                        self._apply_plan(record, plan, is_maker=False, exchange_time=now)
                else:
                    self._apply_plan(record, plan, is_maker=False, exchange_time=now)
                    if machine.status in _OPEN_STATUSES and (
                        order.order_type == OrderType.MARKET
                        or order.time_in_force == TimeInForce.IOC
                    ):
                        self._cancel_record(record, "IOC remainder canceled.")
            self._submissions[key] = (order.model_copy(deep=True), ack.model_copy(deep=True))
            return ack

    async def amend(
        self,
        *,
        order_link_id: str,
        symbol: str,
        qty: Decimal | None = None,
        price: Decimal | None = None,
    ) -> SubmissionAck:
        """Изменить открытый Limit и атомарно пересчитать резерв.

        Объём — новый полный qty, включая уже исполненный. При отказе
        старые параметры, резерв и ликвидность сохраняются. Изменение цены
        рассматривается как новая taker-попытка; первоначальный submit-key
        продолжает возвращать исходный ACK. Свечное исполнение новых условий
        доступно только со свечи, начавшейся после успешного amend.

        Raises:
            DomainValidationError: Ни qty, ни price не переданы.
        """
        if qty is None and price is None:
            raise DomainValidationError("Amend requires qty or price.")
        async with self._lock:
            record = self._orders.get(order_link_id)
            if record is None or record.request.symbol != symbol:
                return self._refusal(order_link_id, "Paper order not found.")
            if record.machine.status not in _OPEN_STATUSES:
                return self._ack(record, accepted=False, reason="Paper order is already terminal.")
            updated = record.request.model_copy(
                update={
                    "qty": qty if qty is not None else record.request.qty,
                    "price": price if price is not None else record.request.price,
                },
                deep=True,
            )
            try:
                liquidity = self._fresh_book(symbol, self._utc_now())
                if liquidity is None:
                    raise DomainValidationError("Fresh order book required for paper amendment.")
                self._validate_request(updated, self._instrument(symbol), liquidity)
                if updated.qty <= record.machine.filled_qty:
                    raise DomainValidationError("Amended qty must exceed already filled qty.")
                desired = self._limit_reserve(record, request=updated)
                self._set_reserve(record, desired)
            except DomainValidationError as error:
                return self._ack(record, accepted=False, reason=error.detail)
            record.request = updated
            record.machine.order_qty = updated.qty
            record.updated_at = self._utc_now()
            record.terms_active_at = record.updated_at
            self._emit_balance(record.reserved_asset)
            self._apply_plan(
                record,
                self._book_plan(record, liquidity),
                is_maker=False,
                exchange_time=self._utc_now(),
            )
            return self._ack(record)

    async def cancel(
        self,
        order_id: str | None,
        order_link_id: str | None,
        symbol: str,
        *,
        order_filter: OrderFilter = OrderFilter.ORDER,
    ) -> SubmissionAck:
        """Отменить остаток по id/ключу; повтор отмены не возвращает резерв дважды.

        Отмена разрешена и без свежего рынка. Если переданы оба id,
        они обязаны указывать на одну заявку указанного символа.

        Raises:
            DomainValidationError: Оба идентификатора отсутствуют.
        """
        if order_id is None and order_link_id is None:
            raise DomainValidationError("Cancel requires order_id or order_link_id.")
        async with self._lock:
            key = (
                order_link_id if order_link_id is not None else self._order_ids.get(order_id or "")
            )
            record = self._orders.get(key or "")
            if (
                record is None
                or record.request.symbol != symbol
                or record.request.order_filter != order_filter
                or (order_id is not None and record.machine.order_id != order_id)
            ):
                return self._refusal(order_link_id, "Paper order identifiers do not match.")
            if record.machine.status == InternalOrderStatus.CANCELED:
                return self._ack(record)
            if record.machine.status not in _OPEN_STATUSES:
                return self._ack(record, accepted=False, reason="Paper order is already terminal.")
            self._cancel_record(record, "Canceled by caller.")
            return self._ack(record)

    async def match_orders(self, symbol: str) -> list[Fill]:
        """Исполнить resting Limit по текущему рынку и вернуть только новые fills.

        Владелец вызывает метод после обновления MarketStateCache. При
        недоступной свежей книге используется закрытая свеча; отсутствие
        пригодных данных сохраняет резерв и открытые ордера без изменений.
        """
        async with self._lock:
            self._instrument(symbol)
            before = len(self._fills)
            now = self._utc_now()
            liquidity = self._fresh_book(symbol, now)
            if liquidity is not None:
                for record in self._open_records(symbol):
                    self._apply_plan(
                        record,
                        self._book_plan(record, liquidity),
                        is_maker=True,
                        exchange_time=now,
                    )
            else:
                self._match_candle(symbol, now)
            return [item.model_copy(deep=True) for item in self._fills[before:]]

    # Блок чтения и событий

    async def open_orders(self, symbol: str) -> list[ExchangeOrder]:
        """Вернуть снимки открытых заявок; чтение не запускает исполнение."""
        async with self._lock:
            self._instrument(symbol)
            return [self._exchange_order(record) for record in self._open_records(symbol)]

    async def order_history(
        self, symbol: str, *, limit: int = 50, cursor: str | None = None
    ) -> tuple[list[ExchangeOrder], str | None]:
        """Завершённые заявки от новых к старым; курсор не сдвигается от вставок.

        Курсор — ordinal последней заявки страницы, следующий запрос читает
        строго меньшие ordinal. Лимит страницы соответствует Bybit (1..50).
        """
        if not 1 <= limit <= 50:
            raise DomainValidationError("Paper history limit must be in [1, 50].")
        if cursor is not None and (not cursor.isdecimal() or int(cursor) <= 0):
            raise DomainValidationError("Invalid paper history cursor.")
        async with self._lock:
            self._instrument(symbol)
            records = [
                record
                for record in reversed(list(self._orders.values()))
                if record.request.symbol == symbol
                and record.machine.status not in _OPEN_STATUSES
                and (cursor is None or record.ordinal < int(cursor))
            ]
            page = records[:limit]
            next_cursor = str(page[-1].ordinal) if len(records) > limit else None
            return [self._exchange_order(record) for record in page], next_cursor

    async def executions(self, symbol: str, since_ms: int | None = None) -> list[Fill]:
        """Исполнения от новых к старым; since_ms включителен, exec_id стабилен."""
        if since_ms is not None and since_ms < 0:
            raise DomainValidationError("since_ms must be non-negative.")
        async with self._lock:
            self._instrument(symbol)
            return [
                item.model_copy(deep=True)
                for item in reversed(self._fills)
                if item.symbol == symbol
                and (
                    since_ms is None
                    or (item.exchange_time - _EPOCH) // timedelta(milliseconds=1) >= since_ms
                )
            ]

    async def balances(self) -> list[AssetBalance]:
        """Снимок free/locked всех активов виртуального счёта, включая нулевые."""
        async with self._lock:
            return [self._balance(asset) for asset in sorted(self._free)]

    async def fee_rate(self, symbol: str) -> FeeRate:
        """Настроенные maker/taker ставки для известной paper-пары."""
        self._instrument(symbol)
        return FeeRate(
            symbol=symbol,
            maker_fee_rate=self._config.maker_fee_rate,
            taker_fee_rate=self._config.taker_fee_rate,
            environment="paper",
        )

    def last_heartbeat_at(self) -> datetime:
        """Живость локального адаптера для PrivateStreamHealth без private WS."""
        return self._utc_now()

    def drain_events(self) -> list[PlatformEvent[Any]]:
        """Забрать накопленные typed events для durable-журнала/публикации.

        События не отбрасываются; владелец обязан регулярно опустошать буфер.
        order.updated использует принятый OrderUpdatedPayload, execution.created
        — Fill, account.balance — AssetBalance; source/environment = paper.
        """
        events, self._events = self._events, []
        return events

    # Блок ликвидности и валидации

    def _instrument(self, symbol: str) -> Instrument:
        try:
            return self._instruments[symbol]
        except KeyError:
            raise DomainValidationError(f"Unknown paper symbol {symbol!r}.") from None

    def _validate_request(
        self, request: SpotOrderRequest, instrument: Instrument, liquidity: _BookLiquidity
    ) -> None:
        if not request.qty.is_finite() or request.qty <= 0:
            raise DomainValidationError("Paper qty must be positive and finite.")
        if request.qty != round_quantity_down(instrument, request.qty):
            raise DomainValidationError("Paper qty exceeds instrument base precision.")
        if request.order_filter != OrderFilter.ORDER or any(
            value is not None
            for value in (
                request.take_profit,
                request.stop_loss,
                request.tp_order_type,
                request.sl_order_type,
                request.tp_limit_price,
                request.sl_limit_price,
            )
        ):
            raise DomainValidationError("Paper TP/SL and conditional orders are not supported.")
        if request.order_type == OrderType.LIMIT:
            price = request.price
            if price is None or not price.is_finite() or price <= 0:
                raise DomainValidationError("Paper limit price must be positive and finite.")
            if price % instrument.tick_size:
                raise DomainValidationError("Paper limit price does not match tick_size.")
        else:
            levels = liquidity.asks if request.side == OrderSide.BUY else liquidity.bids
            if not levels:
                raise DomainValidationError("No executable paper market liquidity.")
            price = levels[0].price
        validate_order_constraints(instrument, price, request.qty)

    def _fresh_book(self, symbol: str, now: datetime) -> _BookLiquidity | None:
        if self._market_state.book_is_stale(symbol):
            return None
        try:
            book = self._market_state.book_snapshot(symbol)
        except (StaleOrderBookError, KeyError):
            return None
        if not timedelta(0) <= now - book.received_at <= self._config.max_data_age:
            return None
        if any(
            not level.price.is_finite()
            or level.price <= 0
            or not level.qty.is_finite()
            or level.qty < 0
            for level in (*book.bids, *book.asks)
        ):
            return None
        fingerprint = self._book_fingerprint(book)
        current = self._books.get(symbol)
        if current is None or current.fingerprint != fingerprint:
            current = _BookLiquidity(
                fingerprint=fingerprint,
                bids=[_Level(level.price, level.qty) for level in book.bids],
                asks=[_Level(level.price, level.qty) for level in book.asks],
            )
            self._books[symbol] = current
        return current

    @staticmethod
    def _book_fingerprint(book: OrderBook) -> tuple[Any, ...]:
        return (
            book.update_id,
            book.sequence,
            # Повтор exchange-снимка может получить новый local received_at.
            # Если версия известна, это всё ещё та же ликвидность.
            book.received_at if book.update_id is None and book.sequence is None else None,
            tuple((level.price, level.qty) for level in book.bids),
            tuple((level.price, level.qty) for level in book.asks),
        )

    def _book_plan(self, record: _PaperOrder, liquidity: _BookLiquidity) -> list[_PlannedFill]:
        request = record.request
        levels = liquidity.asks if request.side == OrderSide.BUY else liquidity.bids
        remaining = record.remaining
        plan: list[_PlannedFill] = []
        price_limit = request.price
        if request.slippage_tolerance is not None and levels:
            fraction = request.slippage_tolerance / Decimal(100)
            price_limit = levels[0].price * (
                _ONE + fraction if request.side == OrderSide.BUY else _ONE - fraction
            )
        for level in levels:
            if price_limit is not None and (
                (request.side == OrderSide.BUY and level.price > price_limit)
                or (request.side == OrderSide.SELL and level.price < price_limit)
            ):
                break
            qty = round_quantity_down(
                self._instrument(request.symbol), min(remaining, level.remaining)
            )
            if qty <= 0:
                continue
            plan.append(_PlannedFill(level=level, qty=qty))
            remaining -= qty
            if remaining == 0:
                break
        return plan

    def _match_candle(self, symbol: str, now: datetime) -> None:
        candle = self._market_state.last_candle(symbol)
        if candle is None or not self._valid_candle(candle, now):
            return
        budget = self._candles.get(symbol)
        if budget is not None and candle.open_time < budget.open_time:
            return
        if budget is None or candle.open_time > budget.open_time:
            budget = _CandleLiquidity(
                open_time=candle.open_time,
                remaining=round_quantity_down(
                    self._instrument(symbol), candle.volume * self._config.candle_participation
                ),
            )
            self._candles[symbol] = budget
        closed_at = candle.open_time + timedelta(milliseconds=interval_to_ms(candle.interval))
        for record in self._open_records(symbol):
            price = record.request.price
            if record.terms_active_at > candle.open_time or price is None:
                continue
            touched = (
                candle.low <= price
                if record.request.side == OrderSide.BUY
                else candle.high >= price
            )
            qty = min(record.remaining, budget.remaining)
            if not touched or qty <= 0:
                continue
            budget.remaining -= qty
            self._apply_fill(record, price, qty, is_maker=True, exchange_time=closed_at)

    def _valid_candle(self, candle: Candle, now: datetime) -> bool:
        if not candle.is_closed or candle.interval != self._config.candle_interval:
            return False
        closed_at = candle.open_time + timedelta(milliseconds=interval_to_ms(candle.interval))
        return (
            timedelta(0) <= now - closed_at <= self._config.max_data_age
            and candle.volume.is_finite()
            and candle.volume >= 0
            and all(value.is_finite() and value > 0 for value in (candle.low, candle.high))
            and candle.low <= candle.high
        )

    # Блок резервов и исполнения

    def _initial_reserve(self, record: _PaperOrder, plan: list[_PlannedFill]) -> Decimal:
        if record.request.side == OrderSide.SELL:
            return record.request.qty
        if record.request.order_type == OrderType.LIMIT:
            return self._limit_reserve(record)
        return sum(
            (
                item.level.price * item.qty
                + self._fee(record.request.symbol, item.level.price * item.qty, is_maker=False)
                for item in plan
            ),
            _ZERO,
        )

    def _limit_reserve(
        self, record: _PaperOrder, *, request: SpotOrderRequest | None = None
    ) -> Decimal:
        requested = request if request is not None else record.request
        remaining = requested.qty - record.machine.filled_qty
        if requested.side == OrderSide.SELL:
            return remaining
        assert requested.price is not None
        max_fee = max(self._config.maker_fee_rate, self._config.taker_fee_rate)
        amount = requested.price * remaining * (_ONE + max_fee)
        quantum = Decimal(1).scaleb(-self._instrument(requested.symbol).quote_precision)
        return amount.quantize(quantum, rounding=ROUND_UP)

    def _set_reserve(self, record: _PaperOrder, desired: Decimal) -> None:
        asset = record.reserved_asset
        assert asset is not None
        difference = desired - record.reserved
        if difference > self._free[asset]:
            raise DomainValidationError(f"Insufficient virtual {asset} balance.")
        self._free[asset] -= difference
        record.reserved = desired

    def _apply_plan(
        self,
        record: _PaperOrder,
        plan: list[_PlannedFill],
        *,
        is_maker: bool,
        exchange_time: datetime,
    ) -> None:
        for item in plan:
            item.level.remaining -= item.qty
            self._apply_fill(
                record, item.level.price, item.qty, is_maker=is_maker, exchange_time=exchange_time
            )

    def _apply_fill(
        self,
        record: _PaperOrder,
        price: Decimal,
        qty: Decimal,
        *,
        is_maker: bool,
        exchange_time: datetime,
    ) -> None:
        request = record.request
        instrument = self._instrument(request.symbol)
        notional = price * qty
        fee = self._fee(request.symbol, notional, is_maker=is_maker)
        now = self._utc_now()
        fill = Fill(
            exec_id=f"paper-exec-{uuid4().hex}",
            order_id=record.machine.order_id,
            order_link_id=request.order_link_id,
            symbol=request.symbol,
            side=request.side,
            price=price,
            qty=qty,
            fee=fee,
            fee_asset=instrument.quote_coin,
            is_maker=is_maker,
            exchange_time=exchange_time,
            observed_at=now,
            environment="paper",
        )
        if request.side == OrderSide.BUY:
            record.reserved -= notional + fee
            self._free[instrument.base_coin] += qty
        else:
            record.reserved -= qty
            self._free[instrument.quote_coin] += notional - fee
        assert record.reserved >= 0, "Paper fill must be covered by its own reservation."
        transition_count = len(record.machine.transitions)
        record.machine.apply_fill(fill, now)
        record.updated_at = now
        if record.machine.status == InternalOrderStatus.FILLED:
            self._set_reserve(record, _ZERO)
        elif request.order_type == OrderType.LIMIT:
            # У округлённого резерва после маленького fill может остаться
            # меньше ceil(остаток), но достаточно для его точной стоимости.
            # Исполнение уже зарезервированного ордера не списывает новый free.
            self._set_reserve(record, min(record.reserved, self._limit_reserve(record)))
        self._fills.append(fill)
        self._emit(EventChannel.EXECUTION_CREATED, fill, order_id=fill.order_id)
        for transition in record.machine.transitions[transition_count:]:
            self._emit_transition(record, transition)
        self._emit_balance(instrument.base_coin)
        self._emit_balance(instrument.quote_coin)

    def _fee(self, symbol: str, notional: Decimal, *, is_maker: bool) -> Decimal:
        rate = self._config.maker_fee_rate if is_maker else self._config.taker_fee_rate
        quantum = Decimal(1).scaleb(-self._instrument(symbol).quote_precision)
        return (notional * rate).quantize(quantum, rounding=ROUND_DOWN)

    def _cancel_record(self, record: _PaperOrder, reason: str) -> None:
        self._set_reserve(record, _ZERO)
        record.updated_at = self._utc_now()
        transition = record.machine.apply_cancel(record.updated_at, reason=reason)
        self._emit_transition(record, transition)
        self._emit_balance(record.reserved_asset)

    # Блок представления состояния

    def _open_records(self, symbol: str) -> list[_PaperOrder]:
        return [
            item
            for item in self._orders.values()
            if item.request.symbol == symbol and item.machine.status in _OPEN_STATUSES
        ]

    @staticmethod
    def _exchange_order(record: _PaperOrder) -> ExchangeOrder:
        return ExchangeOrder(
            order_id=record.machine.order_id,
            order_link_id=record.machine.order_link_id,
            symbol=record.request.symbol,
            side=record.request.side,
            order_type=record.request.order_type,
            qty=record.request.qty,
            price=record.request.price,
            filled_qty=record.machine.filled_qty,
            avg_fill_price=record.machine.avg_fill_price,
            status=record.machine.status,
            created_at=record.created_at,
            updated_at=record.updated_at,
            environment="paper",
        )

    def _balance(self, asset: str) -> AssetBalance:
        return AssetBalance(
            asset=asset,
            free=self._free[asset],
            locked=sum(
                (
                    record.reserved
                    for record in self._orders.values()
                    if record.reserved_asset == asset
                ),
                _ZERO,
            ),
            environment="paper",
        )

    @staticmethod
    def _ack(
        record: _PaperOrder, *, accepted: bool = True, reason: str | None = None
    ) -> SubmissionAck:
        return SubmissionAck(
            accepted=accepted,
            order_id=record.machine.order_id,
            order_link_id=record.machine.order_link_id,
            reject_reason=reason,
            environment="paper",
        )

    @staticmethod
    def _refusal(order_link_id: str | None, reason: str) -> SubmissionAck:
        return SubmissionAck(
            accepted=False, order_link_id=order_link_id, reject_reason=reason, environment="paper"
        )

    def _emit_transition(self, record: _PaperOrder, transition: OrderStateTransition) -> None:
        self._event_sequence += 1
        event = build_order_updated_event(
            transition,
            event_id=f"paper-event-{uuid4().hex}",
            timestamp_utc=self._utc_now(),
            filled_qty=record.machine.filled_qty,
            avg_fill_price=record.machine.avg_fill_price,
            sequence=self._event_sequence,
        )
        self._events.append(
            event.model_copy(update={"source": EventSource.PAPER, "environment": "paper"})
        )

    def _emit_balance(self, asset: str | None) -> None:
        if asset is not None:
            self._emit(EventChannel.ACCOUNT_BALANCE, self._balance(asset))

    def _emit(
        self, channel: EventChannel, payload: BaseModel, *, order_id: str | None = None
    ) -> None:
        self._event_sequence += 1
        self._events.append(
            PlatformEvent[Any](
                type=channel,
                event_id=f"paper-event-{uuid4().hex}",
                timestamp_utc=self._utc_now(),
                source=EventSource.PAPER,
                sequence=self._event_sequence,
                payload=payload.model_copy(deep=True),
                order_id=order_id,
                exchange_timestamp=payload.exchange_time if isinstance(payload, Fill) else None,
                environment="paper",
            )
        )
