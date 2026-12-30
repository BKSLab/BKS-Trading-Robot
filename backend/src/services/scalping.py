"""Read-only, cached market facts for the separate deterministic DEMO signal path."""

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from math import isfinite
from typing import Protocol, cast

from src.core.autopilot_settings import AutopilotSettings
from src.core.clock import UtcNow, system_utc_now
from src.domain.autopilot import AutopilotSymbol
from src.domain.market.models import Candle, Instrument, OrderBook, PublicTrade
from src.domain.market.orderbook import StaleOrderBookError
from src.domain.scalp_replay import ScalpReplayInputs, decision_trade_window
from src.domain.scalping import (
    ScalpEvaluation,
    ScalpStrategy,
    candle_history_reasons,
    evaluate_scalp,
)
from src.domain.trading.enums import OrderSide, OrderType, TimeInForce
from src.domain.trading.models import FeeRate, OrderAdmissionGuard, SpotOrderRequest
from src.exceptions import AppError
from src.services.instrument_service import InstrumentService
from src.services.llm_context import closed_minute_history
from src.services.market_state import MarketStateCache
from src.services.ports.bybit import BybitMarketGateway
from src.services.time_sync import TimeSyncError

_MAX_REPLAY_MARKET_ROWS = 2500


class ScalpSignalProvider(Protocol):
    async def evaluate(
        self,
        symbol: str,
        policy: AutopilotSettings,
        *,
        preferred_strategy: ScalpStrategy | None = None,
    ) -> ScalpEvaluation: ...


@dataclass(frozen=True)
class ScalpMarketObservation:
    """Facts shared by read-only universe screening and a five-second signal."""

    candles: tuple[Candle, ...]
    book: OrderBook
    trades: tuple[PublicTrade, ...]
    instrument: Instrument
    fee: FeeRate
    as_of: datetime
    history_cutoff: datetime
    flow_continuity: bool | None

    def evaluate(
        self,
        symbol: str,
        policy: AutopilotSettings,
        *,
        trades: tuple[PublicTrade, ...] | None = None,
        preferred_strategy: ScalpStrategy | None = None,
    ) -> ScalpEvaluation:
        return evaluate_scalp(
            symbol=symbol,
            candles=self.candles,
            book=self.book,
            trades=self.trades if trades is None else trades,
            instrument=self.instrument,
            maker_fee=self.fee.maker_fee_rate,
            taker_fee=self.fee.taker_fee_rate,
            now=self.as_of,
            notional=policy.target_notional,
            settings=policy.scalp,
            flow_continuity=self.flow_continuity,
            preferred_strategy=preferred_strategy,
        )


class ScalpSignalService:
    """Public history once per minute and account fees once per minute; no LLM calls."""

    def __init__(
        self,
        market: MarketStateCache,
        gateway: BybitMarketGateway,
        instruments: InstrumentService,
        fees: Callable[[str], Awaitable[FeeRate]],
        *,
        utc_now: UtcNow = system_utc_now,
        history_utc_now: UtcNow,
        refresh_history_clock: Callable[[], Awaitable[object]] | None = None,
        capture_replay: bool = False,
        fact_timeout_seconds: float = 3,
    ) -> None:
        if (
            isinstance(fact_timeout_seconds, bool)
            or not isinstance(fact_timeout_seconds, int | float)
            or not isfinite(fact_timeout_seconds)
            or not 0 < fact_timeout_seconds <= 10
        ):
            raise ValueError("Fact fetch timeout must be positive, finite and at most ten seconds.")
        self._market, self._gateway, self._instruments = market, gateway, instruments
        self._fees, self._now = fees, utc_now
        self._history_utc_now = history_utc_now
        self._refresh_history_clock = refresh_history_clock
        self._capture_replay = capture_replay
        self._fact_timeout_seconds = fact_timeout_seconds
        self._history: dict[str, tuple[datetime, list[Candle]]] = {}
        self._fee_cache: dict[str, tuple[datetime, FeeRate]] = {}

    def _no_trade(self, policy: AutopilotSettings, reason: str) -> ScalpEvaluation:
        now = self._now()
        return ScalpEvaluation(
            action="no_trade",
            strategy=None,
            as_of=now,
            valid_until=now + timedelta(seconds=policy.scalp.ttl_seconds),
            reason_codes=[reason],
            features={},
            proposed_trade=None,
        )

    async def observe_market(
        self, symbol: str, policy: AutopilotSettings
    ) -> ScalpMarketObservation | ScalpEvaluation:
        # A transient read skips a flat signal poll; accepted positions remain supervised
        # by the separate durable execution path. Programming faults still propagate.
        try:
            async with asyncio.timeout(self._fact_timeout_seconds):
                facts = await self._facts(symbol, policy)
        except TimeoutError:
            return self._no_trade(policy, "scalp_facts_timeout")
        if isinstance(facts, ScalpEvaluation):
            return facts
        candles, fee, instrument, cutoff = facts
        # Read the live book AFTER potentially slow history, fee and instrument I/O.
        try:
            book = self._market.book_snapshot(symbol)
        except StaleOrderBookError:
            return self._no_trade(policy, "market_unavailable")
        trades = self._market.trades(symbol)
        now = self._now()
        flow_start = now - timedelta(seconds=policy.scalp.flow_window_seconds)
        flow_continuity = self._market.flow_window_continuous(symbol, flow_start)
        return ScalpMarketObservation(
            candles=tuple(candles),
            book=book,
            trades=trades,
            instrument=instrument,
            fee=fee,
            as_of=now,
            history_cutoff=cutoff,
            flow_continuity=flow_continuity,
        )

    async def evaluate(
        self,
        symbol: str,
        policy: AutopilotSettings,
        *,
        preferred_strategy: ScalpStrategy | None = None,
    ) -> ScalpEvaluation:
        observation = await self.observe_market(symbol, policy)
        if isinstance(observation, ScalpEvaluation):
            return observation
        if not self._capture_replay:
            return observation.evaluate(symbol, policy, preferred_strategy=preferred_strategy)
        flow_start = observation.as_of - timedelta(seconds=policy.scalp.flow_window_seconds)
        trades = decision_trade_window(observation.trades, symbol, observation.as_of, flow_start)
        evaluation = observation.evaluate(
            symbol, policy, trades=trades, preferred_strategy=preferred_strategy
        )
        if (
            len(trades) + len(observation.book.bids) + len(observation.book.asks)
            > _MAX_REPLAY_MARKET_ROWS
        ):
            return evaluation.with_replay_inputs(None, reason="capture_row_limit")
        try:
            inputs = (
                ScalpReplayInputs(
                    symbol=cast(AutopilotSymbol, symbol),
                    candles=list(observation.candles),
                    book=observation.book,
                    trades=trades,
                    instrument=observation.instrument,
                    maker_fee=observation.fee.maker_fee_rate,
                    taker_fee=observation.fee.taker_fee_rate,
                    now=observation.as_of,
                    verified_history_cutoff=observation.history_cutoff,
                    notional=policy.target_notional,
                    scalp=policy.scalp.model_dump(mode="json"),
                    flow_continuity=observation.flow_continuity,
                    preferred_strategy=preferred_strategy,
                )
                .model_dump_json(
                    exclude={"preferred_strategy"} if preferred_strategy is None else None
                )
                .encode()
            )
        except ValueError:
            return evaluation.with_replay_inputs(None, reason="capture_serialization_error")
        return evaluation.with_replay_inputs(inputs)

    async def _facts(
        self, symbol: str, policy: AutopilotSettings
    ) -> tuple[list[Candle], FeeRate, Instrument, datetime] | ScalpEvaluation:
        try:
            if self._refresh_history_clock is not None:
                await self._refresh_history_clock()
            exchange_now = self._history_utc_now()
        except TimeSyncError as error:
            evaluation = self._no_trade(policy, "scalp_exchange_clock_unavailable")
            evaluation.features["history_clock_reason"] = error.reason
            return evaluation
        except (AppError, OSError):
            return self._no_trade(policy, "scalp_exchange_clock_unavailable")
        if (
            not isinstance(exchange_now, datetime)
            or exchange_now.tzinfo is None
            or exchange_now.utcoffset() is None
        ):
            raise ValueError("Verified history clock must return a timezone-aware datetime.")
        # A host minute can end before the exchange minute. Only the verified lower
        # bound confirms REST history; host UTC still dates the live book/flow signal.
        end = exchange_now.astimezone(UTC).replace(second=0, microsecond=0)
        cached = self._history.get(symbol)
        if cached is None or cached[0] != end:
            try:
                rows = await self._gateway.candles(
                    symbol,
                    "1",
                    int((end - timedelta(minutes=60)).timestamp() * 1000),
                    int(end.timestamp() * 1000),
                )
            except TimeoutError:
                raise
            except (AppError, OSError):
                return self._no_trade(policy, "scalp_history_unavailable")
            candles = closed_minute_history(rows, end)
            if candles and max(bar.open_time for bar in candles) != end - timedelta(minutes=1):
                return self._no_trade(policy, "scalp_candle_latest_missing")
            if not candle_history_reasons(symbol, candles, end):
                self._history[symbol] = end, candles
        else:
            candles = cached[1]
        # History I/O may cross the fee TTL; inspect its age at the time of use.
        now = self._now()
        fee_cached = self._fee_cache.get(symbol)
        refresh_fee = fee_cached is None or not (
            timedelta(0) <= now - fee_cached[0] < timedelta(seconds=60)
        )
        if refresh_fee:
            try:
                fee = await self._fees(symbol)
            except TimeoutError:
                raise
            except (AppError, OSError):
                self._fee_cache.pop(symbol, None)
                return self._no_trade(policy, "scalp_fee_unavailable")
        else:
            assert fee_cached is not None
            fee = fee_cached[1]
        if not isinstance(fee, FeeRate) or any(
            not value.is_finite() or not 0 <= value < 1
            for value in (fee.maker_fee_rate, fee.taker_fee_rate)
        ):
            self._fee_cache.pop(symbol, None)
            return self._no_trade(policy, "scalp_fee_unavailable")
        if fee.symbol != symbol or fee.environment != "demo":
            self._fee_cache.pop(symbol, None)
            return self._no_trade(policy, "scalp_fee_scope_invalid")
        if refresh_fee:
            self._fee_cache[symbol] = self._now(), fee
        try:
            instrument = await self._instruments.get(symbol)
        except TimeoutError:
            raise
        except (AppError, OSError):
            return self._no_trade(policy, "scalp_instrument_unavailable")
        return candles, fee, instrument, end


def scalp_entry_request(
    signal_id: str,
    evaluation: ScalpEvaluation,
    policy: AutopilotSettings,
    *,
    window_end: datetime | None = None,
) -> SpotOrderRequest:
    """Persist this signal-bound request before using the ordinary durable outbox."""
    proposal = evaluation.proposed_trade
    if evaluation.action != "buy" or proposal is None or policy.signal_mode != "scalp_demo":
        raise ValueError("A DEMO scalp BUY signal is required")
    return SpotOrderRequest(
        symbol=policy.symbol,
        side=OrderSide.BUY,
        order_type=OrderType.LIMIT,
        time_in_force=TimeInForce.IOC,
        qty=proposal.base_quantity,
        price=proposal.entry_price,
        admission_guard=OrderAdmissionGuard(
            source="scalp_v1",
            signal_id=signal_id,
            valid_until=min(evaluation.valid_until, window_end)
            if window_end
            else evaluation.valid_until,
            flow_window_start=(
                evaluation.as_of - timedelta(seconds=policy.scalp.flow_window_seconds)
            ),
            entry_price=proposal.entry_price,
            stop_loss=proposal.stop_loss,
            take_profit=proposal.take_profit,
            max_price_deviation_percent=policy.max_price_deviation_percent,
            max_market_age_seconds=policy.scalp.max_book_age_seconds,
            max_spread_bps=policy.scalp.max_spread_bps,
            min_net_target_bps=policy.scalp.min_net_target_bps,
            exit_slippage_bps=policy.scalp.exit_slippage_bps,
        ),
    )
