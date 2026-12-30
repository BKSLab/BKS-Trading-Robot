"""Порты торгового журнала (T2.5).

Контракты, которым следуют реализации в
`src/infrastructure/persistence/repositories/`. Инварианты идемпотентности —
ответственность реализации: дубликат `orderLinkId` намерения отклоняется,
дубликат `execId` fill поглощается без второй записи (повторные события
private WS, спека §8). `record_submission` сохраняет связку
intent → order → fills одной транзакцией.
"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from typing import Any, Literal, Protocol, runtime_checkable

from src.domain.common import TradingEnvironment
from src.domain.trading.enums import InternalOrderStatus
from src.domain.trading.models import (
    ExchangeOrder,
    Fill,
    OrderIntent,
    ProtectionStatus,
    SpotOrderRequest,
    TradeCycle,
)


@dataclass
class OrderJournal:
    """Связка intent → order → fills → trade_cycle, читаемая целиком."""

    intent: OrderIntent
    order: ExchangeOrder | None
    fills: list[Fill] = field(default_factory=list)
    trade_cycle: TradeCycle | None = None


@runtime_checkable
class UnclaimedSubmissionProof(Protocol):
    async def order_submission_never_claimed(self, order_link_id: str) -> bool:
        """Prove a PENDING intent is still QUEUED and has never crossed its claim fence."""
        ...


@runtime_checkable
class NativeStopSubmissionProof(Protocol):
    async def native_stop_submission_state(
        self, entry_id: str
    ) -> Literal["queued", "cancelled"] | None:
        """Prove the exact allocated DEMO stop has never crossed its claim fence."""
        ...

    async def cancel_queued_native_stop(self, entry_id: str, *, actor: str, now: datetime) -> bool:
        """Atomically fence and locally cancel the exact never-claimed own stop."""
        ...


@runtime_checkable
class SymbolEntryExposureProof(Protocol):
    async def symbol_entry_slots(
        self,
        symbol: str,
        *,
        environment: TradingEnvironment,
        exclude_cycle_ids: Sequence[str] = (),
        exclude_order_link_id: str | None = None,
    ) -> int:
        """Count actual owned cycles and reserved BUYs for a single instrument."""
        ...


@runtime_checkable
class ScalpSignalAdmissionProof(Protocol):
    """Only a current DEMO run's immutable persisted signal can authorize its entry."""

    async def scalp_signal_proven(self, request: SpotOrderRequest) -> bool: ...


@runtime_checkable
class TradingJournalRepository(Protocol):
    """Хранение торгового журнала: намерения, заявки, fills, сделки, аудит."""

    async def acquire_entry_lock(self) -> None:
        """Сериализовать admission входа до commit/rollback в single-account MVP."""
        ...

    async def release_entry_lock(self) -> None:
        """Откатить незавершённую admission-транзакцию и освободить её блокировку."""
        ...

    async def save_intent(self, intent: OrderIntent, *, commit: bool = True) -> None:
        """Записать намерение ДО сетевого вызова; дубликат orderLinkId отклоняется."""
        ...

    async def save_exchange_order(self, order: ExchangeOrder, *, commit: bool = True) -> None:
        """Сохранить/обновить биржевую заявку, привязанную к намерению по orderLinkId."""
        ...

    async def append_fills(self, fills: Sequence[Fill], *, commit: bool = True) -> int:
        """Дописать fills, поглощая дубликаты execId; вернуть число вставленных."""
        ...

    async def record_submission(
        self,
        intent: OrderIntent,
        order: ExchangeOrder | None = None,
        fills: Sequence[Fill] = (),
    ) -> None:
        """Транзакционно сохранить intent (и, если есть, order/fills) одним коммитом.

        При любой ошибке вся связка откатывается: частичного состояния
        (намерение без заявки и т.п.) быть не должно.
        """
        ...

    async def get_order_journal(self, order_link_id: str) -> OrderJournal | None:
        """Связку intent → order → fills → trade_cycle по orderLinkId; None если нет."""
        ...

    async def intents_with_status(self, status: InternalOrderStatus) -> list[OrderIntent]:
        """Все намерения в заданном статусе.

        Источник reconciler'а (T2.7): UNKNOWN_SUBMISSION (сверка после потери
        ответа POST) и PENDING_SUBMISSION (рестарт между записью intent и POST).
        """
        ...

    async def update_intent_status(
        self, order_link_id: str, status: InternalOrderStatus, *, commit: bool = True
    ) -> None:
        """Обновить статус существующего намерения; NotFoundError если нет в журнале.

        Разрешение UNKNOWN_SUBMISSION — только сверкой (reconciler, T2.7) или
        итогом ack в TradingService; произвольная смена статуса запрещена.
        """
        ...

    async def save_trade_cycle(self, cycle: TradeCycle, *, commit: bool = True) -> None:
        """Сохранить/обновить торговую сделку по trade_cycle_id."""
        ...

    async def get_trade_cycle(self, trade_cycle_id: str) -> TradeCycle | None:
        """Торговую сделку по id; None если нет."""
        ...

    async def save_protection_status(
        self, status: ProtectionStatus, *, commit: bool = True
    ) -> None:
        """Сохранить проверку защиты; устаревший checked_at не заменяет новую."""
        ...

    async def get_protection_status(self, entry_id: str) -> ProtectionStatus | None:
        """Вернуть последнюю проверку защиты платформенного входа по orderLinkId."""
        ...

    async def has_unprotected_entries(
        self,
        environment: TradingEnvironment | None = None,
        *,
        exclude_entry_ids: Sequence[str] = (),
    ) -> bool:
        """Есть неподтверждённая защита остатка или исполненный вход без проверки.

        При выбранной среде legacy NULL тоже блокирует вход. PROTECTED без
        проверенной ассоциации дочерних ордеров не считается защитой.
        """
        ...

    async def record_risk_event(
        self,
        *,
        reason: str,
        context: Mapping[str, Any],
        symbol: str | None = None,
        created_at: datetime,
    ) -> None:
        """Записать отказ риск-менеджера: причина и контекст проверки (JSON)."""
        ...

    async def record_audit_entry(
        self,
        *,
        actor: str,
        action: str,
        payload: Mapping[str, Any],
        created_at: datetime,
        commit: bool = True,
    ) -> None:
        """Записать аудит торговой команды: кто, что и когда (payload JSON, без секретов)."""
        ...

    async def has_unknown_submission_intents(self) -> bool:
        """True если в журнале есть намерения в статусе UNKNOWN_SUBMISSION.

        По спеке §8.3 пока статус предыдущего ордера не разрешён сверкой,
        новые входы блокируются (fail-closed).
        """
        ...

    async def count_open_trade_cycles(self, *, exclude_cycle_ids: Sequence[str] = ()) -> int:
        """OPEN cycles + активные BUY без OPEN cycle; единый snapshot лимита позиций."""
        ...

    async def realized_pnl_since(
        self, since: datetime, *, environment: TradingEnvironment | None = None
    ) -> Decimal:
        """Суммарный realized_pnl сделок, закрытых не раньше `since` (дневной убыток, §11)."""
        ...


@dataclass
class PendingStreamEvent:
    """Необработанная запись durable-журнала, вычитанная для докрутки (T2.3)."""

    event_key: str
    topic: str
    payload: dict[str, Any]
    received_at: datetime


@runtime_checkable
class PrivateStreamEventLog(Protocol):
    """Durable-журнал сырых событий приватного WS (spec §5.3).

    Инварианты идемпотентности — ответственность реализации: вставка
    поглощается по уникальному ключу события (`record_event` возвращает
    False для повтора), поэтому повторная доставка/рестарт/повторная сверка
    не плодят записи и не меняют состояние.
    """

    async def record_event(
        self,
        *,
        event_key: str,
        topic: str,
        payload: Mapping[str, Any],
        received_at: datetime,
    ) -> bool:
        """Зафиксировать событие до обработки; False если ключ уже есть."""
        ...

    async def mark_processed(self, event_key: str, *, processed_at: datetime) -> None:
        """Отметить событие обработанным; сырой payload при этом сохраняется."""
        ...

    async def pending_events(self, *, limit: int = 500) -> list[PendingStreamEvent]:
        """Незакрытые события (processed_at IS NULL) для докрутки после рестарта."""
        ...


@runtime_checkable
class PrivateStreamHealth(Protocol):
    """Оперативная живость приватного WS-потока — источник риск-проверки
    «потерян private WS» (спека §11, fail-closed).

    Реализация обязана отличать «соединение живо» от «рыночных событий не
    было»: это heartbeat/watchdog потока, а не время последнего fill/order
    события. Пока боевой реализации нет (paper-режим идёт через T2.9),
    TradingService получает порт через конструктор.
    """

    def last_heartbeat_at(self) -> datetime | None:
        """Момент последнего подтверждения живости потока (UTC); None — потерян."""
        ...
