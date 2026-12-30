"""Project strategy journals into a read-only operator matrix and diagnostics."""

import asyncio
from collections import defaultdict
from collections.abc import Sequence
from datetime import datetime, timedelta
from decimal import Decimal
from math import ceil
from statistics import median
from typing import cast

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.core.clock import UtcNow, system_utc_now
from src.domain.autopilot import (
    configured_trade_strategies,
    configured_trade_symbols,
    selection_window_tradable,
)
from src.domain.strategies.contracts import LEGACY_STRATEGY_IDS, STRATEGY_IDS, StrategyStatus
from src.schemas.strategies import (
    EvaluationDelivery,
    EvaluationDiagnostics,
    EvaluationProvenance,
    MatrixStatus,
    MatrixStrategyId,
    MetricsWindow,
    StrategyCatalog,
    StrategyDefinition,
    StrategyHistoryResponse,
    StrategyJournalItem,
    StrategyMatrixCell,
    StrategyMatrixResponse,
    StrategyMetricsResponse,
    StrategyMetricsRow,
    StrategyStageCounts,
)
from src.services.autopilot import AutopilotService
from src.services.ports.strategy_monitor import (
    StrategyEvaluationRow,
    StrategyMetricCounts,
    StrategyMetricSample,
    StrategyMonitorRepositoryFactory,
)

_WINDOW_HOURS: dict[MetricsWindow, int] = {"1h": 1, "24h": 24, "7d": 168}
_SAMPLE_LIMIT = 10_000
_STAGES = tuple(name for name in EvaluationDiagnostics.model_fields if name != "stage_reason_codes")
_POSITIVE_CODES = (
    "PATTERN_READY",
    "RETEST_CONFIRMED",
    "BOOK_PRESSURE_CONFIRMED",
    "BREAKOUT_SEEN",
    "RETEST_TOUCHED",
)
_STATUS: dict[str, MatrixStatus] = {
    "candidate": "CANDIDATE",
    "ready": "READY",
    "rejected": "BLOCKED",
}


def _commit_to_read_ms(delivery: EvaluationDelivery | None) -> float | None:
    if delivery is None:
        return None
    if delivery.commit_to_read_ms is not None:
        return delivery.commit_to_read_ms
    if (
        delivery.journal_committed_at is not None
        and delivery.read_at is not None
        and delivery.read_at >= delivery.journal_committed_at
    ):
        return (delivery.read_at - delivery.journal_committed_at).total_seconds() * 1000
    return None


def _shadow_enabled(definition: StrategyDefinition, symbol: str) -> bool:
    enabled = definition.shadow_enabled if definition.mode == "legacy" else definition.enabled
    return enabled and (definition.symbols is None or symbol in definition.symbols)


def _journal_item(record: StrategyEvaluationRow) -> StrategyJournalItem:
    return StrategyJournalItem.model_validate(
        {
            **record.evaluation,
            "id": record.id,
            "event_key": record.event_key,
            "config_hash": record.config_hash,
            "data_source": record.data_source,
            "shadow_all_pairs": record.shadow_all_pairs,
            "provenance": EvaluationProvenance.model_validate(record.provenance),
        }
    )


def _shadow_cell(
    symbol: str,
    definition: StrategyDefinition,
    evaluation: StrategyJournalItem | None,
    now: datetime,
    shadow_all_pairs: bool,
) -> StrategyMatrixCell:
    if not _shadow_enabled(definition, symbol):
        return StrategyMatrixCell(symbol=symbol, strategy_id=definition.strategy_id, status="OFF")
    if evaluation is None:
        return StrategyMatrixCell(
            symbol=symbol,
            strategy_id=definition.strategy_id,
            status="OBSERVING",
            shadow=True,
            shadow_all_pairs=shadow_all_pairs,
        )
    expired = evaluation.expires_at is not None and evaluation.expires_at <= now
    status = _STATUS.get(evaluation.status, "OBSERVING")
    reasons = evaluation.reason_codes
    if expired and status in ("CANDIDATE", "READY"):
        status = "OBSERVING"
        reasons = (*reasons, "EVALUATION_EXPIRED")
    return StrategyMatrixCell(
        symbol=symbol,
        strategy_id=definition.strategy_id,
        status=status,
        evaluated_at=evaluation.evaluated_at,
        expires_at=evaluation.expires_at,
        reason_codes=reasons,
        shadow=True,
        shadow_all_pairs=evaluation.shadow_all_pairs,
    )


def _matrix_cell(
    symbol: str,
    definition: StrategyDefinition,
    evaluation: StrategyJournalItem | None,
    now: datetime,
    shadow_all_pairs: bool,
    runtime: MatrixStatus | None,
) -> StrategyMatrixCell:
    if runtime == "ENABLED" or (
        definition.mode == "legacy"
        and (runtime == "OBSERVING" or not _shadow_enabled(definition, symbol))
    ):
        return StrategyMatrixCell(symbol=symbol, strategy_id=definition.strategy_id, status=runtime)
    return _shadow_cell(symbol, definition, evaluation, now, shadow_all_pairs)


async def _runtime_matrix(
    autopilot: AutopilotService | None,
    symbols: Sequence[str],
    now: datetime,
) -> dict[tuple[str, str], MatrixStatus | None]:
    strategies = LEGACY_STRATEGY_IDS
    if autopilot is None:
        return {(symbol, strategy): None for symbol in symbols for strategy in strategies}
    control = await autopilot.control() if autopilot.configured else None
    if control is None or control.status != "running" or not autopilot.supervision_active:
        return {(symbol, strategy): "OFF" for symbol in symbols for strategy in strategies}
    configuration = control.configuration
    all_strategy_demo = configuration.get("all_strategy_demo") is True
    signal_mode = configuration.get("signal_mode")
    watch = configuration.get("watch_symbols") or configured_trade_symbols(configuration)
    if signal_mode not in ("scalp_shadow", "scalp_demo"):
        return {(symbol, strategy): "OFF" for symbol in symbols for strategy in strategies}
    result: dict[tuple[str, str], MatrixStatus | None] = {}
    for symbol in symbols:
        admitted = configured_trade_strategies(configuration, symbol)
        if configuration.get("selection_mode", "fixed") == "fixed":
            admitted = strategies if symbol in configured_trade_symbols(configuration) else ()
        for strategy in (*strategies, *STRATEGY_IDS) if all_strategy_demo else strategies:
            status: MatrixStatus = "OFF"
            if symbol in watch:
                status = "OBSERVING"
            if (
                signal_mode == "scalp_demo"
                and strategy in admitted
                and (
                    not all_strategy_demo
                    or selection_window_tradable(configuration, control.started_at, now)
                )
            ):
                status = "ENABLED"
            result[symbol, strategy] = status
    return result


def _p95(measurements: list[float]) -> float | None:
    return sorted(measurements)[ceil(0.95 * len(measurements)) - 1] if measurements else None


def _mean(values: list[Decimal]) -> Decimal | None:
    return sum(values, start=Decimal(0)) / len(values) if values else None


def _time_in_market(
    trades: Sequence[EvaluationProvenance],
    since: datetime,
    through: datetime,
) -> float | None:
    observed = [
        (max(since, trade.entry_filled_at), min(through, trade.closed_at))
        for trade in trades
        if trade.entry_filled_at is not None and trade.closed_at is not None
    ]
    if not observed or through <= since:
        return None
    occupied_until = since
    occupied_seconds = 0.0
    for start, end in sorted(observed):
        if end > max(start, occupied_until):
            occupied_seconds += (end - max(start, occupied_until)).total_seconds()
            occupied_until = end
    return occupied_seconds / (through - since).total_seconds()


def _metric_row(
    counts: StrategyMetricCounts,
    sample: list[StrategyMetricSample],
    since: datetime,
    sample_since: datetime,
    through: datetime,
) -> StrategyMetricsRow:
    stages = {
        stage: StrategyStageCounts(
            observed=observed,
            passed=passed,
            main_reason=counts.stage_main_reasons.get(stage),
        )
        for stage, (observed, passed) in counts.stages.items()
    }
    selected = stages["selected_by_llm"]
    order_sent = stages["order_sent"].passed
    filled = stages["filled"].passed
    provenance = [EvaluationProvenance.model_validate(item.provenance) for item in sample]
    realised = {
        item.trade_id: (entry.evaluated_at, entry.id, item)
        for entry, item in zip(reversed(sample), reversed(provenance), strict=True)
        if item.trade_id is not None and item.net_pnl is not None
    }
    ordered_trades = [
        item for _, _, item in sorted(realised.values(), key=lambda entry: (entry[0], entry[1]))
    ]
    pnl = [cast(Decimal, item.net_pnl) for item in ordered_trades]
    wins = [value for value in pnl if value > 0]
    losses = [-value for value in pnl if value < 0]
    cumulative = peak = drawdown = Decimal(0)
    for value in pnl:
        cumulative += value
        peak = max(peak, cumulative)
        drawdown = max(drawdown, peak - cumulative)
    holding_times = [
        item.holding_seconds for item in ordered_trades if item.holding_seconds is not None
    ]
    elapsed = (through - since).total_seconds()
    return StrategyMetricsRow(
        strategy_id=cast(MatrixStrategyId, counts.strategy_id),
        symbol=counts.symbol,
        evaluation_count=counts.evaluation_count,
        sample_evaluation_count=len(sample),
        candidate_count=counts.candidate_count,
        ready_count=counts.ready_count,
        blocked_by_reason=counts.blocked_by_reason,
        signal_count=counts.signal_count,
        signals_per_hour=counts.signal_count * 3600 / elapsed if elapsed > 0 else None,
        trades_count=counts.trades_count,
        fill_rate=filled / order_sent if order_sent and filled <= order_sent else None,
        fee_bps=_mean([item.fee_bps for item in provenance if item.fee_bps is not None]),
        slippage_bps=_mean(
            [item.slippage_bps for item in ordered_trades if item.slippage_bps is not None]
        ),
        net_pnl=cumulative if pnl else None,
        expectancy_net=_mean(pnl),
        profit_factor=sum(wins, start=Decimal(0)) / sum(losses) if losses else None,
        win_rate=len(wins) / len(pnl) if pnl else None,
        avg_win=_mean(wins),
        avg_loss=_mean(losses),
        max_drawdown=drawdown if pnl else None,
        median_holding_time=median(holding_times) if holding_times else None,
        time_in_market=_time_in_market(
            [item for item in provenance if item.trade_id is not None],
            sample_since,
            through,
        ),
        p95_feature_latency=_p95(
            [item.feature_latency_ms for item in provenance if item.feature_latency_ms is not None]
        ),
        p95_signal_latency=_p95(
            [item.signal_latency_ms for item in provenance if item.signal_latency_ms is not None]
        ),
        p95_delivery_latency=_p95(
            [
                latency
                for item in provenance
                if (latency := _commit_to_read_ms(item.delivery)) is not None
            ]
        ),
        stale_data_seconds=max(
            (item.stale_data_seconds for item in provenance if item.stale_data_seconds is not None),
            default=None,
        ),
        selector_coverage=selected.observed / counts.evaluation_count,
        stages=stages,
    )


def _metrics_response(
    window: MetricsWindow,
    since: datetime,
    through: datetime,
    counts: list[StrategyMetricCounts],
    sample: list[StrategyMetricSample],
) -> StrategyMetricsResponse:
    by_group: defaultdict[tuple[str, str], list[StrategyMetricSample]] = defaultdict(list)
    for entry in sample:
        by_group[entry.strategy_id, entry.symbol].append(entry)
    truncated = sum(group.evaluation_count for group in counts) > len(sample)
    sample_since = sample[-1].evaluated_at if truncated and sample else since
    return StrategyMetricsResponse(
        window=window,
        since=since,
        through=through,
        sample_since=sample_since,
        sample_truncated=truncated,
        rows=[
            _metric_row(
                group, by_group[group.strategy_id, group.symbol], since, sample_since, through
            )
            for group in sorted(counts, key=lambda result: (result.strategy_id, result.symbol))
        ],
        received_at=through,
    )


class StrategyMonitor:
    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        catalog: StrategyCatalog,
        autopilot: AutopilotService | None,
        *,
        repository: StrategyMonitorRepositoryFactory,
        utc_now: UtcNow = system_utc_now,
    ) -> None:
        self._sessions = sessions
        self._repository = repository
        self._catalog = catalog
        self._autopilot = autopilot
        self._utc_now = utc_now

    def definition(self, strategy_id: str) -> StrategyDefinition | None:
        """Find one current strategy definition, with the effective parameters."""
        return next(
            (item for item in self._catalog.strategies if item.strategy_id == strategy_id),
            None,
        )

    async def matrix(self) -> StrategyMatrixResponse:
        """Read the most recent decision for each configured pair and algorithm."""
        now = self._utc_now()
        pairs = [
            (item.strategy_id, symbol)
            for item in self._catalog.strategies
            for symbol in self._catalog.symbols
            if _shadow_enabled(item, symbol)
        ]
        async with self._sessions() as session:
            records = await self._repository(session).latest(
                pairs,
                config_hash=self._catalog.config_hash,
                through=now,
            )
            recent = {
                (record.strategy_id, record.symbol): _journal_item(record) for record in records
            }
        runtime = await _runtime_matrix(self._autopilot, self._catalog.symbols, now)
        cells = [
            _matrix_cell(
                symbol,
                item,
                recent.get((item.strategy_id, symbol)),
                now,
                self._catalog.shadow_all_pairs,
                runtime.get((symbol, item.strategy_id)),
            )
            for symbol in self._catalog.symbols
            for item in self._catalog.strategies
        ]
        return StrategyMatrixResponse(
            **self._catalog.model_dump(),
            cells=cells,
            received_at=now,
        )

    async def history(
        self,
        *,
        limit: int,
        symbol: str | None,
        strategy_id: MatrixStrategyId | None,
        status: StrategyStatus | None,
        before_id: int | None,
    ) -> StrategyHistoryResponse:
        """Read a bounded page, retaining rejected and shadow assessments."""
        async with self._sessions() as session:
            records = await self._repository(session).history(
                limit=limit + 1,
                symbol=symbol,
                strategy_id=strategy_id,
                status=status,
                before_id=before_id,
            )
        return StrategyHistoryResponse(
            items=[_journal_item(record) for record in records[:limit]],
            next_before_id=records[limit - 1].id if len(records) > limit else None,
            received_at=self._utc_now(),
        )

    async def metrics(
        self,
        *,
        window: MetricsWindow,
        symbol: str | None,
        strategy_id: MatrixStrategyId | None,
    ) -> StrategyMetricsResponse:
        """Summarize measured counts and execution data for each strategy and pair."""
        now = self._utc_now()
        since = now - timedelta(hours=_WINDOW_HOURS[window])
        async with self._sessions() as session:
            await session.connection(execution_options={"isolation_level": "REPEATABLE READ"})
            repository = self._repository(session)
            counts = await repository.metric_counts(
                since=since,
                through=now,
                symbol=symbol,
                strategy_id=strategy_id,
                stages=_STAGES,
                positive_codes=_POSITIVE_CODES,
            )
            sample = await repository.metric_sample(
                since=since,
                through=now,
                symbol=symbol,
                strategy_id=strategy_id,
                limit=_SAMPLE_LIMIT,
            )
        return await asyncio.to_thread(_metrics_response, window, since, now, counts, sample)

    async def feed_cursor(self) -> int:
        """Read the current append cursor for a fresh live subscription."""
        async with self._sessions() as session:
            return await self._repository(session).latest_id()

    async def feed(self, after_id: int, limit: int) -> list[StrategyJournalItem]:
        """Load a live batch, releasing the session before writing to the socket."""
        async with self._sessions() as session:
            records = await self._repository(session).tail(
                after_id=after_id,
                limit=limit,
            )
        return [_journal_item(record) for record in records]
