"""Fault-приёмка T2.3 на настоящем PostgreSQL (testcontainers).

Сценарии (спека §5.3): повторная доставка события не меняет состояние;
рестарт worker'а между приёмом и обработкой восстанавливается докруткой
durable-журнала; обрыв → reconnect → REST-сверка поднимает пропущенные
fills/заявки идемпотентно (повторная сверка — тоже no-op).

Схема создаётся conftest-фикстурой db_engine; processor берёт session_factory
и работает со своими сессиями, как production-воркер.
"""

import asyncio
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import pytest
from sqlalchemy import select
from src.db.models import ExchangeOrderRecord, FillRecord, PrivateStreamEventRecord
from src.domain.trading.enums import InternalOrderStatus, OrderSide, OrderType
from src.domain.trading.models import ExchangeOrder, Fill, OrderIntent, SpotOrderRequest
from src.exceptions import RepositoryError
from src.infrastructure.bybit.errors import BybitApiError
from src.infrastructure.bybit.ws_private import PrivateStreamMessage
from src.infrastructure.persistence.repositories.private_stream import (
    PrivateStreamEventRepository,
)
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from src.workers.private_stream_worker import PrivateStreamProcessor

_T0 = datetime(2026, 11, 1, 12, 0, 0, tzinfo=UTC)

EXECUTION_ITEM: dict[str, Any] = {
    "symbol": "BTCUSDT",
    "orderId": "oid-1",
    "orderLinkId": "link-1",
    "side": "Buy",
    "execId": "exec-1",
    "execPrice": "50000",
    "execQty": "0.001",
    "execFee": "0.05",
    "feeCurrency": "USDT",
    "execTime": "1760606400000",
    "isMaker": False,
}

ORDER_ITEM: dict[str, Any] = {
    "orderId": "oid-1",
    "orderLinkId": "link-1",
    "symbol": "BTCUSDT",
    "side": "Buy",
    "orderType": "Limit",
    "qty": "0.001",
    "price": "50000",
    "cumExecQty": "0",
    "avgPrice": "0",
    "orderStatus": "New",
    "createdTime": "1760606400000",
    "updatedTime": "1760606400000",
}

WALLET_ITEM: dict[str, Any] = {
    "accountType": "UNIFIED",
    "accountIMRate": "0",
    "totalEquity": "1000",
    "coin": [{"coin": "BTC", "free": "0.5", "locked": "0"}],
}


def _message(topic: str, data: list[dict[str, Any]]) -> PrivateStreamMessage:
    return PrivateStreamMessage(
        topic=topic, data=data, received_at=_T0, exchange_time=_T0
    )


def _processor(session_factory, *, environment=None) -> PrivateStreamProcessor:
    return PrivateStreamProcessor(
        asyncio.Queue(),
        session_factory,
        event_log=PrivateStreamEventRepository,
        journal=TradingJournalRepository,
        environment=environment,
        utc_now=lambda: _T0,
    )


async def _save_intent(session_factory, order_link_id: str = "link-1", *, environment=None) -> None:
    async with session_factory() as session:
        await TradingJournalRepository(session).save_intent(
            OrderIntent(
                intent_id=f"intent-{order_link_id}",
                environment=environment,
                order_link_id=order_link_id,
                request=SpotOrderRequest(
                    symbol="BTCUSDT",
                    side=OrderSide.BUY,
                    order_type=OrderType.LIMIT,
                    qty=Decimal("0.001"),
                    price=Decimal("50000"),
                ),
                status=InternalOrderStatus.PENDING_SUBMISSION,
                created_at=_T0,
            )
        )


async def _fill_rows(session_factory) -> list[FillRecord]:
    async with session_factory() as session:
        return (await session.scalars(select(FillRecord))).all()


async def _event_rows(session_factory) -> list[PrivateStreamEventRecord]:
    async with session_factory() as session:
        return (await session.scalars(select(PrivateStreamEventRecord))).all()


async def test_execution_journaled_before_processing_and_fill_appended(
    session_factory, db_session
) -> None:
    await _save_intent(session_factory)
    processor = _processor(session_factory)

    await processor.process_message(_message("execution", [EXECUTION_ITEM]))

    fills = await _fill_rows(session_factory)
    assert len(fills) == 1
    assert fills[0].exec_id == "exec-1"
    assert fills[0].qty == Decimal("0.001")
    events = await _event_rows(session_factory)
    assert len(events) == 1
    assert events[0].processed_at == _T0  # обработка зафиксирована
    assert events[0].payload["execId"] == "exec-1"  # raw сохранён
    assert processor.metrics.events_processed == 1


async def test_duplicate_delivery_does_not_change_state(session_factory, db_session) -> None:
    await _save_intent(session_factory)
    processor = _processor(session_factory)
    message = _message("execution", [EXECUTION_ITEM])

    await processor.process_message(message)
    await processor.process_message(message)  # повторная доставка (at-least-once)

    assert len(await _fill_rows(session_factory)) == 1
    assert len(await _event_rows(session_factory)) == 1
    assert processor.metrics.events_processed == 1
    assert processor.metrics.duplicates_skipped == 1

    # Даже «под полом»: вставка дубликата exec_id обрабатывается как no-op.
    async with session_factory() as session:
        inserted = await TradingJournalRepository(session).append_fills(
            [
                Fill(
                    exec_id="exec-1",
                    order_id="oid-1",
                    order_link_id="link-1",
                    symbol="BTCUSDT",
                    side=OrderSide.BUY,
                    price=Decimal("50000"),
                    qty=Decimal("0.001"),
                    fee=Decimal("0.05"),
                    fee_asset="USDT",
                    exchange_time=_T0,
                    observed_at=_T0,
                )
            ]
        )
    assert inserted == 0
    assert len(await _fill_rows(session_factory)) == 1


async def test_restart_between_receive_and_process_recovers_pending_event(
    session_factory,
    db_session,
) -> None:
    """Рестарт между журналированием и обработкой: событие не теряется."""
    await _save_intent(session_factory)
    # Симуляция обрыва: событие зажурналировано (коммит), processed_at = NULL.
    async with session_factory() as session:
        inserted = await PrivateStreamEventRepository(session).record_event(
            event_key="execution:exec-1",
            topic="execution",
            payload=EXECUTION_ITEM,
            received_at=_T0,
        )
    assert inserted is True

    # «Новый» процесс после рестарта: докрутка необработанных событий.
    processor = _processor(session_factory)
    recovered = await processor.recover_pending()

    assert recovered == 1
    assert processor.metrics.recovered == 1
    assert len(await _fill_rows(session_factory)) == 1
    events = await _event_rows(session_factory)
    assert all(event.processed_at is not None for event in events)

    # Повторная докрутка — no-op (двойная приёмка недопустима).
    recovered_again = await _processor(session_factory).recover_pending()
    assert recovered_again == 0
    assert len(await _fill_rows(session_factory)) == 1


async def test_order_event_upserts_and_versioned_dedup(session_factory, db_session) -> None:
    await _save_intent(session_factory)
    processor = _processor(session_factory)

    await processor.process_message(_message("order", [ORDER_ITEM]))

    async with session_factory() as session:
        order = await session.get(ExchangeOrderRecord, "link-1")
    assert order is not None
    assert order.status == InternalOrderStatus.ACKNOWLEDGED.value

    # Тот же orderId + та же версия (updatedTime) — повтор: no-op.
    await processor.process_message(_message("order", [ORDER_ITEM]))
    assert processor.metrics.duplicates_skipped == 1

    # Новая версия события (updatedTime изменился) — статус обновляется.
    filled_version = {**ORDER_ITEM, "orderStatus": "Filled", "updatedTime": "1760606400999"}
    await processor.process_message(_message("order", [filled_version]))
    async with session_factory() as session:
        order = await session.get(ExchangeOrderRecord, "link-1")
    assert order is not None
    assert order.status == InternalOrderStatus.FILLED.value
    assert len(await _event_rows(session_factory)) == 2  # две версии в журнале


async def test_order_without_platform_intent_is_skipped_not_fatal(
    session_factory, db_session
) -> None:
    processor = _processor(session_factory)
    foreign = {**ORDER_ITEM, "orderLinkId": "foreign-link", "orderId": "oid-foreign"}

    await processor.process_message(_message("order", [foreign]))

    # Запись о событии осталась (raw), обработка пропущена без падения процесса.
    events = await _event_rows(session_factory)
    assert len(events) == 1
    assert events[0].processed_at == _T0
    assert processor.metrics.unknown_orders_skipped == 1
    async with session_factory() as session:
        assert await session.get(ExchangeOrderRecord, "foreign-link") is None


async def test_execution_projects_intent_and_trade_cycle(session_factory, db_session) -> None:
    await _save_intent(session_factory)
    processor = _processor(session_factory)

    await processor.process_message(_message("execution", [EXECUTION_ITEM]))

    async with session_factory() as session:
        entry = await TradingJournalRepository(session).get_order_journal("link-1")
    assert entry is not None
    assert entry.intent.status == InternalOrderStatus.FILLED
    assert entry.order is not None and entry.order.order_id == "oid-1"
    assert entry.order.filled_qty == Decimal("0.001")
    assert entry.trade_cycle is not None
    assert entry.trade_cycle.entry_fill_ids == ["exec-1"]
    assert (await _event_rows(session_factory))[0].processed_at == _T0


async def test_demo_private_stream_does_not_project_paper_order(
    session_factory, db_session
) -> None:
    await _save_intent(session_factory, environment="paper")
    processor = _processor(session_factory, environment="demo")

    await processor.process_message(_message("execution", [EXECUTION_ITEM]))

    async with session_factory() as session:
        entry = await TradingJournalRepository(session).get_order_journal("link-1")
    assert entry is not None and entry.intent.status == InternalOrderStatus.PENDING_SUBMISSION
    assert entry.order is None and entry.fills == []
    assert processor.metrics.unknown_orders_skipped == 1


async def test_stale_order_event_cannot_erase_confirmed_execution(
    session_factory, db_session
) -> None:
    await _save_intent(session_factory)
    processor = _processor(session_factory)
    await processor.process_message(_message("execution", [EXECUTION_ITEM]))

    await processor.process_message(_message("order", [ORDER_ITEM]))

    async with session_factory() as session:
        entry = await TradingJournalRepository(session).get_order_journal("link-1")
    assert entry is not None and entry.order is not None
    assert entry.intent.status == entry.order.status == InternalOrderStatus.FILLED
    assert entry.order.filled_qty == Decimal("0.001")
    assert entry.trade_cycle is not None


async def test_canceled_entry_accepts_late_execution_without_losing_cycle(
    session_factory, db_session
) -> None:
    await _save_intent(session_factory)
    processor = _processor(session_factory)
    canceled = {
        **ORDER_ITEM,
        "orderStatus": "PartiallyFilledCanceled",
        "cumExecQty": "0.0004",
        "avgPrice": "50000",
        "updatedTime": "1760606400999",
    }
    await processor.process_message(_message("order", [canceled]))
    late_fill = {**EXECUTION_ITEM, "execQty": "0.0004", "execFee": "0.02"}

    await processor.process_message(_message("execution", [late_fill]))

    async with session_factory() as session:
        entry = await TradingJournalRepository(session).get_order_journal("link-1")
    assert entry is not None and entry.order is not None
    assert entry.intent.status == entry.order.status == InternalOrderStatus.CANCELED
    assert entry.order.filled_qty == Decimal("0.0004")
    assert len(entry.fills) == 1
    assert entry.trade_cycle is not None
    assert entry.trade_cycle.entry_fill_ids == ["exec-1"]
    assert entry.trade_cycle.fees_total == Decimal("0.02")


async def test_lifecycle_failure_leaves_event_for_recovery(
    session_factory, db_session, monkeypatch
) -> None:
    await _save_intent(session_factory)
    processor = _processor(session_factory)

    async def fail_save(self, order, *, commit=True):
        raise RepositoryError("temporary journal failure")

    with monkeypatch.context() as patch:
        patch.setattr(TradingJournalRepository, "save_exchange_order", fail_save)
        with pytest.raises(RepositoryError, match="temporary journal failure"):
            await processor.process_message(_message("execution", [EXECUTION_ITEM]))

    events = await _event_rows(session_factory)
    assert len(events) == 1 and events[0].processed_at is None
    assert await processor.recover_pending() == 1
    async with session_factory() as session:
        entry = await TradingJournalRepository(session).get_order_journal("link-1")
    assert entry is not None and entry.intent.status == InternalOrderStatus.FILLED
    assert entry.trade_cycle is not None


async def test_wallet_event_journaled_and_marked_processed(session_factory, db_session) -> None:
    processor = _processor(session_factory)

    await processor.process_message(_message("wallet", [WALLET_ITEM]))

    events = await _event_rows(session_factory)
    assert len(events) == 1
    assert events[0].topic == "wallet"
    assert events[0].processed_at == _T0

    # Повтор — дедупликация по хешу payload.
    await processor.process_message(_message("wallet", [WALLET_ITEM]))
    assert len(await _event_rows(session_factory)) == 1
    assert processor.metrics.duplicates_skipped == 1


class _FakeOrderClient:
    """REST-заглушка сверки: пропущенные события «на бирже»."""

    def __init__(self, orders: list[ExchangeOrder], fills: list[Fill]) -> None:
        self._orders = orders
        self._fills = fills
        self.calls = 0

    async def open_orders(self, symbol: str) -> list[ExchangeOrder]:
        self.calls += 1
        return [order for order in self._orders if order.symbol == symbol]

    async def executions(self, symbol: str, since_ms: int | None) -> list[Fill]:
        return [fill for fill in self._fills if fill.symbol == symbol]


def _domain_fill(exec_id: str = "exec-missed") -> Fill:
    return Fill(
        exec_id=exec_id,
        order_id="oid-1",
        order_link_id="link-1",
        symbol="BTCUSDT",
        side=OrderSide.BUY,
        price=Decimal("50000"),
        qty=Decimal("0.001"),
        fee=Decimal("0.05"),
        fee_asset="USDT",
        exchange_time=_T0,
        observed_at=_T0,
    )


def _domain_order() -> ExchangeOrder:
    return ExchangeOrder(
        order_id="oid-1",
        order_link_id="link-1",
        symbol="BTCUSDT",
        side=OrderSide.BUY,
        order_type=OrderType.LIMIT,
        qty=Decimal("0.001"),
        price=Decimal("50000"),
        filled_qty=Decimal("0"),
        status=InternalOrderStatus.ACKNOWLEDGED,
        created_at=_T0,
        updated_at=_T0,
    )


async def test_reconcile_after_drop_restores_missed_events_idempotently(
    session_factory,
    db_session,
) -> None:
    await _save_intent(session_factory)
    processor = _processor(session_factory)
    fake = _FakeOrderClient(orders=[_domain_order()], fills=[_domain_fill()])
    # WS упал: пока соединение лежало, на бирже исполнился fill.

    await processor.reconcile(
        order_client=fake, since_ms=1_760_606_100_000, symbols=("BTCUSDT",)
    )

    assert len(await _fill_rows(session_factory)) == 1
    async with session_factory() as session:
        order = await session.get(ExchangeOrderRecord, "link-1")
    assert order is not None
    assert processor.metrics.reconciles == 1

    # Та же сверка ещё раз (повторный reconnect / наложение на live-поток).
    await processor.reconcile(
        order_client=fake, since_ms=1_760_606_100_000, symbols=("BTCUSDT",)
    )
    assert len(await _fill_rows(session_factory)) == 1
    assert processor.metrics.reconciles == 2


async def test_reconcile_continues_after_symbol_failure(session_factory, db_session) -> None:
    await _save_intent(session_factory)
    processor = _processor(session_factory)

    class _FailingClient(_FakeOrderClient):
        async def open_orders(self, symbol: str) -> list[ExchangeOrder]:
            if symbol == "ETHUSDT":
                raise BybitApiError("symbol not found")
            return await super().open_orders(symbol)

    failing = _FailingClient(orders=[_domain_order()], fills=[_domain_fill()])

    await processor.reconcile(
        order_client=failing, since_ms=1_760_606_100_000, symbols=("ETHUSDT", "BTCUSDT")
    )

    assert processor.metrics.reconcile_errors == 1
    assert len(await _fill_rows(session_factory)) == 1  # BTCUSDT всё же сверен


@pytest.mark.parametrize("topic", ["execution", "order"])
async def test_bad_payload_marked_processed_not_looped(
    session_factory, db_session, topic: str
) -> None:
    processor = _processor(session_factory)

    await processor.process_message(_message(topic, [{"broken": True}]))
    await processor.recover_pending()  # битые события не крутятся по кругу

    assert processor.metrics.write_errors + processor.metrics.bad_events >= 1
    assert processor.metrics.recovered == 0
