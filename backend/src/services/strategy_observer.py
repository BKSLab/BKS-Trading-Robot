"""Read-only market loop for the additional strategies and their evaluation journal."""

import asyncio
import logging
from collections import deque
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from itertools import count
from time import monotonic_ns
from typing import Any, Protocol

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.core.clock import UtcNow, system_utc_now
from src.core.scalping_settings import ScalpSettings
from src.core.strategy_settings import StrategyResearchSettings
from src.domain.events import EventChannel, PlatformEvent
from src.domain.market.models import Candle
from src.domain.scalp_replay import canonical, decision_trade_window, digest
from src.domain.strategies.contracts import (
    STRATEGY_IDS,
    StrategyContext,
    StrategyEvaluation,
    StrategyStatus,
    TradingStrategyId,
)
from src.domain.trading.models import FeeRate
from src.exceptions import AppError
from src.services.demo_strategy_execution import JournaledStrategySignal, StrategySignalWake
from src.services.instrument_service import InstrumentService
from src.services.market_state import MarketStateCache
from src.services.ports.bybit import BybitMarketGateway
from src.services.strategy_evaluation import evaluate_snapshot, strategy_configuration_hash
from src.services.strategy_microstructure import StrategyMicrostructureCollector
from src.services.strategy_selector import StrategySelector
from src.services.time_sync import TimeSyncError, VerifiedExchangeClock

logger = logging.getLogger(__name__)
NewsReader = Callable[[str, datetime], Awaitable[dict[str, Any] | None]]
ReplayWriter = Callable[
    [
        StrategyContext,
        dict[str, Any],
        bool,
        Sequence[TradingStrategyId],
        Sequence[StrategyEvaluation],
        dict[str, Any] | None,
    ],
    dict[str, Any],
]
_TECHNICAL_REASONS = {"PATTERN_READY", "RETEST_CONFIRMED", "BOOK_PRESSURE_CONFIRMED"}
_CAPTURE_QUEUE = 32


@dataclass(frozen=True, slots=True)
class _CaptureJob:
    snapshot: StrategyContext
    orderbook_only: bool
    selected: tuple[TradingStrategyId, ...]
    evaluations: tuple[StrategyEvaluation, ...]
    events: tuple[tuple[str, str], ...]


@dataclass(frozen=True, slots=True)
class _PublishedTiming:
    committed_ns: int
    published_ns: int
    notified_ns: int | None

    def at_read(self, read_ns: int, wake: StrategySignalWake | None) -> dict[str, object]:
        fields: dict[str, object] = {
            "commit_to_read_ms": (read_ns - self.committed_ns) / 1e6,
            "publish_to_read_ms": (read_ns - self.published_ns) / 1e6,
        }
        if (
            wake is not None
            and self.notified_ns is not None
            and self.notified_ns <= wake.monotonic_ns <= read_ns
        ):
            fields.update(
                wake_at=wake.at.isoformat(),
                publish_to_wake_ms=(wake.monotonic_ns - self.published_ns) / 1e6,
                notify_to_wake_ms=(wake.monotonic_ns - self.notified_ns) / 1e6,
                wake_to_read_ms=(read_ns - wake.monotonic_ns) / 1e6,
            )
        return fields


def _news_is_stale(news: dict[str, Any] | None, as_of: datetime) -> bool:
    if news is None:
        return False
    valid_until = news.get("valid_until")
    return not isinstance(valid_until, str) or as_of >= datetime.fromisoformat(valid_until)


def _diagnostics(
    evaluation: StrategyEvaluation, *, orderbook_only: bool, selected: bool | None
) -> dict[str, Any]:
    reasons = evaluation.reason_codes
    ready = evaluation.status is StrategyStatus.READY
    technical = ready or not _TECHNICAL_REASONS.isdisjoint(reasons)
    rejected_stage = evaluation.features.get("rejected_stage")
    costs_observed = "projected_net_bps" in evaluation.features
    microstructure: bool | None = True if ready or costs_observed else None
    cost: bool | None = True if costs_observed else None
    stage_reasons: dict[str, str] = {}
    if rejected_stage == "microstructure_confirmed" and reasons:
        microstructure = False
        stage_reasons["microstructure_confirmed"] = reasons[-1]
    elif rejected_stage == "cost_gate_passed" and reasons:
        microstructure = True
        cost = False
        stage_reasons["cost_gate_passed"] = reasons[-1]
    elif orderbook_only and evaluation.status is StrategyStatus.REJECTED and not technical:
        if reasons and reasons[0] not in {"STALE_REFERENCE_DATA", "STALE_NEWS_CONTEXT"}:
            microstructure = False
            stage_reasons["microstructure_confirmed"] = reasons[0]
    if selected is False:
        stage_reasons["selected_by_llm"] = "NOT_SELECTED"
    if ready:
        stage_reasons["order_sent"] = "SHADOW_ONLY"
    return {
        "setup_found": technical or evaluation.setup_id is not None,
        "candle_confirmed": True if technical and not orderbook_only else None,
        "microstructure_confirmed": microstructure,
        "cost_gate_passed": cost,
        "selected_by_llm": selected,
        "risk_allowed": None,
        "order_sent": False if ready else None,
        "filled": None,
        "stage_reason_codes": stage_reasons,
    }


class EvaluationJournal(Protocol):
    async def append(
        self,
        evaluation: StrategyEvaluation,
        *,
        event_key: str,
        config_hash: str,
        data_source: str,
        shadow_all_pairs: bool,
        metadata: Mapping[str, object] | None,
    ) -> bool: ...

    async def annotate(
        self,
        symbol: str,
        config_hash: str,
        events: Sequence[tuple[str, str]],
        *,
        delivery: Mapping[str, object] | None = None,
        replay: Mapping[str, object] | None = None,
    ) -> None: ...

    async def interrupt_pending_captures(self, config_hash: str, started_at: datetime) -> None: ...


class StrategyObserver:
    """Consume closed candle events and sample eligible book windows without an order port."""

    def __init__(
        self,
        policy: StrategyResearchSettings,
        symbols: Sequence[str],
        market: BybitMarketGateway,
        clock: VerifiedExchangeClock,
        instruments: InstrumentService,
        fees: Callable[[str], Awaitable[FeeRate]],
        sessions: async_sessionmaker[AsyncSession],
        collector: StrategyMicrostructureCollector,
        *,
        news: NewsReader,
        legacy_policy: ScalpSettings,
        legacy_notional: Decimal,
        legacy_market: MarketStateCache,
        journal: Callable[[AsyncSession], EvaluationJournal],
        capture: ReplayWriter | None = None,
        selector: StrategySelector | None = None,
        retain_signals: bool = False,
        utc_now: UtcNow = system_utc_now,
    ) -> None:
        self._policy = policy
        self._symbols = tuple(symbols)
        self._market, self._clock, self._instruments = market, clock, instruments
        self._fees, self._sessions, self._collector = fees, sessions, collector
        self._news, self._selector, self._now = news, selector, utc_now
        self._legacy_policy, self._legacy_notional = legacy_policy, legacy_notional
        self._legacy_market = legacy_market
        self._journal, self._capture = journal, capture
        self._pending: dict[str, Candle] = {}
        self._last_closed: dict[str, Candle] = {}
        self._history5: dict[str, tuple[datetime, tuple[Candle, ...]]] = {}
        self._contexts: dict[str, StrategyContext] = {}
        self._news_context: dict[str, dict[str, Any] | None] = {}
        self._tasks: list[asyncio.Task[None]] = []
        self._background: list[asyncio.Task[None]] = []
        self._archive_queue: asyncio.PriorityQueue[tuple[int, int, _CaptureJob]] = (
            asyncio.PriorityQueue(_CAPTURE_QUEUE)
        )
        self._delivery_queue: asyncio.Queue[tuple[str, tuple[str, str], dict[str, object]]] = (
            asyncio.Queue(512)
        )
        self._capture_order = count()
        self._retain_signals = retain_signals
        self._signals: dict[tuple[str, TradingStrategyId], JournaledStrategySignal] = {}
        self._published_timing: dict[tuple[str, TradingStrategyId], _PublishedTiming] = {}
        self._recent_ready: dict[tuple[str, TradingStrategyId], deque[datetime]] = {}
        self._read_signals: set[tuple[str, TradingStrategyId]] = set()
        self._signal_listener: Callable[[str, TradingStrategyId], bool] | None = None
        self._micro_state: dict[str, tuple[StrategyStatus, tuple[str, ...], str | None]] = {}
        self._config = policy.model_dump(mode="json", exclude={"replay_directory"})
        self._legacy_config = legacy_policy.model_dump(mode="json")
        self.config_hash = strategy_configuration_hash(policy, legacy_policy, legacy_notional)

    def selection_inputs(
        self,
    ) -> tuple[Mapping[str, StrategyContext], Mapping[str, dict[str, Any] | None]]:
        """Return the latest dated inputs available before a plan request."""
        return self._contexts.copy(), self._news_context.copy()

    def recent_ready_count(self, symbol: str, strategy: TradingStrategyId, at: datetime) -> int:
        start = at - timedelta(minutes=15)
        return sum(start <= stamp <= at for stamp in self._recent_ready.get((symbol, strategy), ()))

    def ready_signal(
        self, symbol: str, strategy: TradingStrategyId, *, wake: StrategySignalWake | None = None
    ) -> JournaledStrategySignal | None:
        """Read an observation from this process that has already committed to the journal."""
        key = symbol, strategy
        signal = self._signals.get(key)
        if signal is None:
            return None
        read_at, read_ns = self._now(), monotonic_ns()
        expires_at = signal.evaluation.expires_at
        if expires_at is None or expires_at <= read_at:
            self._invalidate(key, "expired", at=read_at)
            return None
        if key not in self._read_signals:
            self._read_signals.add(key)
            fields: dict[str, object] = {
                "read_at": read_at.isoformat(),
                "read_remaining_ms": (expires_at - read_at).total_seconds() * 1000,
            }
            if timing := self._published_timing.pop(key, None):
                fields.update(timing.at_read(read_ns, wake))
            self._delivery(signal.evaluation, fields)
        return signal

    def set_signal_listener(self, listener: Callable[[str, TradingStrategyId], bool]) -> None:
        """Wake a consumer after commit and record whether it accepted the notification."""
        self._signal_listener = listener

    def _delivery(self, evaluation: StrategyEvaluation, fields: dict[str, object]) -> None:
        if not self._background or evaluation.setup_id is None:
            return
        try:
            self._delivery_queue.put_nowait(
                (
                    evaluation.symbol,
                    (evaluation.strategy_id, f"ready:{evaluation.setup_id}"),
                    fields,
                )
            )
        except asyncio.QueueFull:
            logger.warning("Strategy delivery telemetry queue is full")

    def _invalidate(
        self, key: tuple[str, TradingStrategyId], reason: str, *, at: datetime | None = None
    ) -> None:
        original = self._signals.pop(key, None)
        self._published_timing.pop(key, None)
        self._read_signals.discard(key)
        if original is not None:
            invalidated_at = at or self._now()
            fields: dict[str, object] = {
                "invalidated_at": invalidated_at.isoformat(),
                "terminal_reason": reason,
            }
            if expires_at := original.evaluation.expires_at:
                fields["invalidation_remaining_ms"] = (
                    expires_at - invalidated_at
                ).total_seconds() * 1000
            self._delivery(original.evaluation, fields)

    async def _write_delivery(self) -> None:
        while True:
            symbol, event, fields = await self._delivery_queue.get()
            try:
                async with self._sessions() as session, session.begin():
                    await self._journal(session).annotate(
                        symbol, self.config_hash, (event,), delivery=fields
                    )
            except Exception as error:
                logger.warning("Strategy delivery telemetry failed (%s)", type(error).__name__)
            finally:
                self._delivery_queue.task_done()

    async def _write_captures(self, started_at: datetime) -> None:
        assert self._capture is not None
        try:
            async with self._sessions() as session, session.begin():
                await self._journal(session).interrupt_pending_captures(
                    self.config_hash, started_at
                )
        except Exception as error:
            logger.warning("Strategy replay recovery failed (%s)", type(error).__name__)
        while True:
            _, _, job = await self._archive_queue.get()
            try:
                try:
                    replay = await asyncio.to_thread(
                        self._capture,
                        job.snapshot,
                        self._config,
                        job.orderbook_only,
                        job.selected,
                        job.evaluations,
                        self._legacy_config,
                    )
                except Exception as error:
                    logger.warning("Strategy replay capture failed (%s)", type(error).__name__)
                    replay = {"replayable": False, "reason": "capture_error"}
                async with self._sessions() as session, session.begin():
                    await self._journal(session).annotate(
                        job.snapshot.symbol, self.config_hash, job.events, replay=replay
                    )
            except Exception as error:
                logger.warning("Strategy replay result unavailable (%s)", type(error).__name__)
            finally:
                self._archive_queue.task_done()

    def observe(self, event: PlatformEvent[Any]) -> None:
        """Receive the confirmed minute close from the existing public event relay."""
        candle = event.payload
        if (
            event.type is not EventChannel.MARKET_KLINE
            or not isinstance(candle, Candle)
            or not candle.is_closed
            or candle.interval != "1"
            or candle.symbol not in self._symbols
        ):
            return
        previous = self._last_closed.get(candle.symbol)
        if previous is not None and (candle.open_time < previous.open_time or candle == previous):
            return
        self._pending[candle.symbol] = self._last_closed[candle.symbol] = candle

    def start(self) -> None:
        """Start at most one runner of each kind in this backend."""
        if self._tasks:
            return
        self._background.append(
            asyncio.create_task(self._write_delivery(), name="strategy-delivery")
        )
        if self._capture is not None:
            self._background.append(
                asyncio.create_task(self._write_captures(self._now()), name="strategy-replay")
            )
        self._tasks.append(asyncio.create_task(self._candle_loop(), name="strategy-candles"))
        if "orderbook_imbalance" in self._policy.active:
            self._tasks.append(asyncio.create_task(self._book_loop(), name="strategy-orderbook"))
        if self._selector is not None:
            self._tasks.append(asyncio.create_task(self._selector_loop(), name="strategy-selector"))

    async def close(self) -> None:
        """Stop observers before their shared market and database transports close."""
        for task in self._tasks:
            task.cancel()
        for task in self._tasks:
            with suppress(asyncio.CancelledError):
                await task
        self._tasks.clear()
        for key in tuple(self._signals):
            self._invalidate(key, "observer_stopped")
        try:
            async with asyncio.timeout(2):
                await asyncio.gather(self._archive_queue.join(), self._delivery_queue.join())
        except TimeoutError:
            logger.info("Strategy telemetry is still pending at shutdown")
        for task in self._background:
            task.cancel()
        for task in self._background:
            with suppress(asyncio.CancelledError):
                await task
        self._background.clear()

    async def _history(
        self, symbol: str, interval: int, end: datetime, count: int
    ) -> tuple[Candle, ...]:
        start = end - timedelta(minutes=interval * count)
        rows = await self._market.candles(
            symbol, str(interval), int(start.timestamp() * 1000), int(end.timestamp() * 1000)
        )
        return tuple(
            sorted(
                (
                    row.model_copy(update={"is_closed": True})
                    for row in rows
                    if row.symbol == symbol
                    and row.interval == str(interval)
                    and start <= row.open_time
                    and row.open_time + timedelta(minutes=interval) <= end
                ),
                key=lambda row: row.open_time,
            )
        )

    async def _candle_context(self, candle: Candle) -> StrategyContext | None:
        await self._clock.synchronize()
        close = candle.open_time + timedelta(minutes=1)
        if self._clock.lower_bound_now() < close or self._now() < close:
            return None
        symbol = candle.symbol
        cutoff5 = close.replace(minute=close.minute - close.minute % 5)
        cached = self._history5.get(symbol)
        if cached is None or cached[0] != cutoff5:
            history = await self._history(symbol, 5, cutoff5, self._policy.lookback_5m)
            if history and history[-1].open_time + timedelta(minutes=5) == cutoff5:
                self._history5[symbol] = cutoff5, history
        else:
            history = cached[1]
        candles = await self._history(symbol, 1, close, self._policy.lookback_1m)
        one = (*[bar for bar in candles if bar.open_time < candle.open_time], candle)
        instrument, fee = await asyncio.gather(self._instruments.get(symbol), self._fees(symbol))
        if fee.environment != "demo" or fee.symbol != symbol:
            raise ValueError("Strategy fee observation is outside its DEMO pair scope")
        news = await self._news(symbol, self._now())
        now = self._now()
        exchange_as_of = self._clock.now() if self._retain_signals else None
        window = self._collector.snapshot(
            symbol,
            now,
            trade_window=timedelta(seconds=self._policy.candle.trade_window_seconds),
            exchange_as_of=exchange_as_of,
        )
        start = now - timedelta(seconds=self._legacy_policy.flow_window_seconds)
        legacy_trades = (
            decision_trade_window(self._legacy_market.trades(symbol), symbol, now, start)
            if self._policy.observe_legacy
            else None
        )
        context = StrategyContext(
            symbol=symbol,
            as_of=now,
            exchange_as_of=exchange_as_of,
            candles_1m=one,
            candles_5m=history,
            book=window.book,
            trades=window.trades,
            legacy_trades=legacy_trades,
            legacy_trade_continuous=self._legacy_market.flow_window_continuous(symbol, start),
            tick_size=instrument.tick_size,
            taker_fee=fee.taker_fee_rate,
            maker_fee=fee.maker_fee_rate,
            instrument=instrument,
            notional=self._legacy_notional,
            book_continuous=window.book_continuous,
            trade_continuous=window.trade_continuous,
            news_shock=bool((news or {}).get("news_shock")),
            news_context_stale=_news_is_stale(news, now),
            reference_stale=now - close > timedelta(seconds=self._policy.reference_max_age_seconds),
        )
        self._news_context[symbol] = news
        return context

    async def _process_candle(self, candle: Candle) -> None:
        try:
            async with asyncio.timeout(7):
                snapshot = await self._candle_context(candle)
            if snapshot is None:
                self._pending.setdefault(candle.symbol, candle)
                return
        except (AppError, OSError, TimeoutError, ValueError) as error:
            logger.warning(
                "Strategy candle facts unavailable for %s (%s)", candle.symbol, type(error).__name__
            )
            snapshot = StrategyContext(
                symbol=candle.symbol, as_of=self._now(), reference_stale=True
            )
            self._news_context.pop(candle.symbol, None)
        self._contexts[candle.symbol] = snapshot
        revision = digest(canonical(candle.model_dump(mode="json")))
        await self._publish(snapshot, f"candle:{candle.open_time.isoformat()}:{revision}")

    async def _candle_loop(self) -> None:
        while True:
            current, self._pending = self._pending, {}
            await asyncio.gather(*(self._guard_candle(candle) for candle in current.values()))
            await asyncio.sleep(0.5)

    async def _guard_candle(self, candle: Candle) -> None:
        try:
            await self._process_candle(candle)
        except Exception as error:
            logger.warning(
                "Strategy journal failed for %s (%s)", candle.symbol, type(error).__name__
            )
            if self._now() - candle.open_time < timedelta(minutes=2):
                self._pending.setdefault(candle.symbol, candle)

    async def _book_loop(self) -> None:
        period = self._policy.microstructure_interval_ms / 1000
        while True:
            started = asyncio.get_running_loop().time()
            await asyncio.gather(*(self._book_tick(symbol) for symbol in self._symbols))
            await asyncio.sleep(max(0, period - (asyncio.get_running_loop().time() - started)))

    async def _book_tick(self, symbol: str) -> None:
        cached = self._contexts.get(symbol)
        if cached is None:
            return
        now = self._now()
        try:
            exchange_as_of = self._clock.now() if self._retain_signals else None
        except TimeSyncError:
            self._invalidate((symbol, "orderbook_imbalance"), "exchange_clock_unavailable")
            return
        window = self._collector.snapshot(symbol, now, exchange_as_of=exchange_as_of)
        reference_at = (
            cached.candles_1m[-1].open_time + timedelta(minutes=1)
            if cached.candles_1m
            else cached.as_of
        )
        reference_age = now - min(reference_at, cached.as_of)
        snapshot = cached.model_copy(
            update={
                "as_of": now,
                "exchange_as_of": exchange_as_of,
                "book": window.book,
                "books": window.books,
                "trades": window.trades,
                "book_continuous": window.book_continuous,
                "trade_continuous": window.trade_continuous,
                "legacy_trades": None,
                "legacy_trade_continuous": None,
                "reference_stale": cached.reference_stale
                or not timedelta(0)
                <= reference_age
                <= timedelta(seconds=self._policy.reference_max_age_seconds),
                "news_context_stale": _news_is_stale(self._news_context.get(symbol), now),
            }
        )
        slot = int(now.timestamp() * 1000) // self._policy.microstructure_interval_ms
        try:
            await self._publish(snapshot, f"book:{slot}", orderbook_only=True)
        except Exception as error:
            logger.warning(
                "Strategy book evaluation failed for %s (%s)", symbol, type(error).__name__
            )

    async def _selector_loop(self) -> None:
        assert self._selector is not None
        while True:
            if self._contexts:
                try:
                    await self._selector.refresh(self._contexts, self._news_context)
                except Exception as error:
                    logger.warning("Strategy selector refresh failed (%s)", type(error).__name__)
                await asyncio.sleep(self._policy.selector_interval_seconds)
            else:
                await asyncio.sleep(1)

    async def _publish(
        self, snapshot: StrategyContext, event_key: str, *, orderbook_only: bool = False
    ) -> None:
        candle_at = (
            snapshot.candles_1m[-1].open_time + timedelta(minutes=1)
            if snapshot.candles_1m
            else None
        )
        book_at = None
        if snapshot.book is not None:
            book_at = snapshot.book.received_at
            if snapshot.exchange_as_of is None and snapshot.book.exchange_time is not None:
                book_at = snapshot.book.exchange_time
        signal_at = book_at if orderbook_only else candle_at
        news = self._news_context.get(snapshot.symbol) or {}
        plan = (
            self._selector.current(snapshot.as_of, signal_at=signal_at)
            if self._selector is not None and signal_at is not None
            else None
        )
        selected: tuple[TradingStrategyId, ...] = plan.for_symbol(snapshot.symbol) if plan else ()
        started = asyncio.get_running_loop().time()
        evaluations = await asyncio.to_thread(
            evaluate_snapshot,
            snapshot,
            self._policy,
            orderbook_only=orderbook_only,
            selected=selected,
            legacy_policy=self._legacy_policy,
        )
        elapsed_ms = (asyncio.get_running_loop().time() - started) * 1000
        evaluated_at = self._now()
        if not evaluations:
            return
        if self._retain_signals:
            for evaluation in evaluations:
                key = snapshot.symbol, evaluation.strategy_id
                existing = self._signals.get(key)
                if evaluation.status is not StrategyStatus.READY or (
                    existing is not None and existing.evaluation.setup_id != evaluation.setup_id
                ):
                    self._invalidate(
                        key,
                        "superseded"
                        if evaluation.status is StrategyStatus.READY
                        else "updated_not_ready",
                    )
        capture: dict[str, Any] = {"replayable": False, "reason": "capture_disabled"}
        first = evaluations[0]
        signature = (
            first.status,
            first.reason_codes,
            first.setup_id if first.status is StrategyStatus.READY else None,
        )
        capture_needed = not orderbook_only or signature != self._micro_state.get(snapshot.symbol)
        priority = 0 if any(row.status is StrategyStatus.READY for row in evaluations) else 1
        deferred = False
        if self._capture is not None and capture_needed and self._background:
            limit = _CAPTURE_QUEUE if priority == 0 else _CAPTURE_QUEUE // 2
            deferred = self._archive_queue.qsize() < limit
            capture["reason"] = "capture_pending" if deferred else "capture_queue_full"
        elif self._capture is not None:
            capture = (
                await asyncio.to_thread(
                    self._capture,
                    snapshot,
                    self._config,
                    orderbook_only,
                    selected,
                    evaluations,
                    self._legacy_config,
                )
                if capture_needed
                else {"replayable": False, "reason": "unchanged_book_outcome"}
            )
        signal_group = f"{snapshot.symbol}:{event_key}"
        news_id = news.get("snapshot_id")
        data_at = max((value for value in (candle_at, book_at) if value is not None), default=None)
        recorded = []
        recorded_ready = []
        async with self._sessions() as session, session.begin():
            repository = self._journal(session)
            for evaluation in evaluations:
                ready = evaluation.status is StrategyStatus.READY
                identity = evaluation.setup_id if ready and evaluation.setup_id else event_key
                chosen = evaluation.strategy_id in selected if plan else None
                journal_key = f"{'ready' if ready else 'evaluation'}:{identity}"
                inserted = await repository.append(
                    evaluation,
                    event_key=journal_key,
                    config_hash=self.config_hash,
                    data_source="bybit_spot_v1",
                    shadow_all_pairs=self._policy.shadow_all_pairs,
                    metadata={
                        "data_asof": data_at.isoformat() if data_at is not None else None,
                        "signal_group": signal_group if ready else None,
                        "signal_id": digest(canonical([evaluation.strategy_id, identity]))
                        if ready
                        else None,
                        "selector_id": plan.selection_id if plan else None,
                        "selection_data_asof": plan.data_asof.isoformat() if plan else None,
                        "selection_activated_at": plan.activated_at.isoformat() if plan else None,
                        "selection_valid_until": plan.valid_until.isoformat() if plan else None,
                        "selected": chosen,
                        "news_context_id": str(news_id) if news_id is not None else None,
                        "strategy_signal_at": signal_at.isoformat()
                        if signal_at is not None
                        else None,
                        "book_exchange_at": snapshot.book.exchange_time.isoformat()
                        if snapshot.book and snapshot.book.exchange_time is not None
                        else None,
                        "book_received_at": snapshot.book.received_at.isoformat()
                        if snapshot.book
                        else None,
                        "book_exchange_as_of": snapshot.exchange_as_of.isoformat()
                        if snapshot.exchange_as_of is not None
                        else None,
                        "delivery": {"evaluation_finished_at": evaluated_at.isoformat()}
                        if ready
                        else None,
                        "risk_check": "not_evaluated",
                        "replay": capture,
                        "feature_latency_ms": elapsed_ms,
                        "signal_latency_ms": max(
                            0, (snapshot.as_of - signal_at).total_seconds() * 1000
                        )
                        if ready and signal_at is not None
                        else None,
                        "fee_bps": str(snapshot.taker_fee * Decimal(10_000))
                        if snapshot.taker_fee is not None
                        else None,
                        "diagnostics": _diagnostics(
                            evaluation, orderbook_only=orderbook_only, selected=chosen
                        ),
                    },
                )
                if inserted:
                    recorded.append((evaluation.strategy_id, journal_key))
                    if ready and evaluation.setup_id is not None:
                        recorded_ready.append(evaluation)
        committed_at, committed_ns = self._now(), monotonic_ns()
        for evaluation in recorded_ready:
            key = evaluation.symbol, evaluation.strategy_id
            if self._retain_signals:
                self._recent_ready.setdefault(key, deque(maxlen=2000)).append(
                    evaluation.evaluated_at
                )
            published_at, published_ns = self._now(), monotonic_ns()
            fields: dict[str, object] = {
                "journal_committed_at": committed_at.isoformat(),
                "published_at": published_at.isoformat(),
                "commit_to_publish_ms": (published_ns - committed_ns) / 1e6,
            }
            expires_at = evaluation.expires_at
            if expires_at is not None:
                fields["publish_remaining_ms"] = (expires_at - published_at).total_seconds() * 1000
            if self._retain_signals and evaluation.strategy_id in STRATEGY_IDS:
                # Received-time-only evidence remains useful in shadow and cannot authorize IOC.
                if (
                    signal_at is None
                    or snapshot.book is None
                    or snapshot.book.exchange_time is None
                ):
                    fields["terminal_reason"] = "unverified_book_time"
                elif expires_at is None or expires_at <= published_at:
                    fields["terminal_reason"] = "expired_before_publication"
                else:
                    self._signals[key] = JournaledStrategySignal(
                        snapshot,
                        evaluation,
                        signal_at,
                        self.config_hash,
                        capture,
                        published_at=published_at,
                        journal_committed_at=committed_at,
                    )
                    notified_ns = None
                    if self._signal_listener is not None:
                        notified_at, notified = self._now(), monotonic_ns()
                        if self._signal_listener(snapshot.symbol, evaluation.strategy_id):
                            notified_ns = notified
                            fields["notified_at"] = notified_at.isoformat()
                    self._published_timing[key] = _PublishedTiming(
                        committed_ns, published_ns, notified_ns
                    )
            self._delivery(evaluation, fields)
        if deferred and recorded:
            try:
                self._archive_queue.put_nowait(
                    (
                        priority,
                        next(self._capture_order),
                        _CaptureJob(
                            snapshot, orderbook_only, selected, evaluations, tuple(recorded)
                        ),
                    )
                )
            except asyncio.QueueFull:
                async with self._sessions() as session, session.begin():
                    await self._journal(session).annotate(
                        snapshot.symbol,
                        self.config_hash,
                        recorded,
                        replay={"replayable": False, "reason": "capture_queue_full"},
                    )
        if orderbook_only:
            self._micro_state[snapshot.symbol] = signature
