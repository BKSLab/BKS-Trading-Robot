"""Build a bounded factual input without creating or dispatching trading commands."""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any

from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.core.clock import UtcNow, system_utc_now
from src.domain.context.pipeline import ContextEventView, MarketContextPayload
from src.domain.llm import LlmEnvironment, LlmInput, LlmSymbol
from src.domain.market.models import Candle
from src.domain.market.orderbook import StaleOrderBookError
from src.domain.risk.risk_manager import RiskLimits
from src.domain.trading.dust import DustSnapshot
from src.domain.trading.models import AssetBalance
from src.exceptions import AppError, DomainValidationError, NotFoundError
from src.services.market_state import MarketStateCache
from src.services.ports.llm_context import (
    LlmAccountReader,
    LlmInstrumentReader,
    LlmSnapshotReader,
)
from src.services.ports.operations import OperationsRepositoryFactory
from src.services.ports.runtime import TradingApiRepositoryFactory, TradingJournalFactory
from src.services.runtime import RuntimeUnavailableError


@dataclass(frozen=True)
class LlmContextPolicy:
    environment: LlmEnvironment
    preview_mode: bool
    max_input_bytes: int
    max_data_age: timedelta
    risk: RiskLimits
    fee_reserve_rate: Decimal = Decimal("0.002")
    max_news: int = 8
    max_metrics: int = 20
    max_evidence: int = 24
    excerpt_chars: int = 600
    autopilot_policy: dict[str, Any] | None = None
    expected_context_config: dict[str, Any] | None = None


def closed_minute_history(candles: list[Candle], through: datetime) -> list[Candle]:
    """REST has no confirm flag; only already-ended periods are confirmed here."""
    return [
        candle.model_copy(update={"is_closed": True})
        for candle in candles
        if candle.interval == "1" and candle.open_time + timedelta(minutes=1) <= through
    ]


def _news(view: ContextEventView, allowed: set[int]) -> dict[str, Any]:
    return {
        "event": view.event.model_dump(mode="json"),
        "evidence_ids": [item.id for item in view.evidence if item.id in allowed],
        "significance_score": str(view.significance_score),
    }


class LlmInputBuilder:
    """Combine stored news with observed market/account facts and explicit limitations."""

    def __init__(
        self,
        snapshots: LlmSnapshotReader,
        market: MarketStateCache,
        account: LlmAccountReader,
        instruments: LlmInstrumentReader,
        sessions: async_sessionmaker[AsyncSession],
        journal_factory: TradingJournalFactory,
        operations_factory: OperationsRepositoryFactory,
        trading_factory: TradingApiRepositoryFactory,
        policy: LlmContextPolicy,
        *,
        utc_now: UtcNow = system_utc_now,
        history_reader: Callable[[str, datetime], Awaitable[list[Candle]]] | None = None,
        dust_reader: Callable[[datetime], Awaitable[DustSnapshot]] | None = None,
    ) -> None:
        self._snapshots, self._market = snapshots, market
        self._account, self._instruments = account, instruments
        self._sessions, self._journal = sessions, journal_factory
        self._operations, self._trading = operations_factory, trading_factory
        self._policy, self._now = policy, utc_now
        self._history_reader, self._dust_reader = history_reader, dust_reader

    async def build(self, snapshot_id: int, symbol: LlmSymbol) -> LlmInput:
        """Capture the exact bounded facts that will be sent to the model.

        Raises:
            NotFoundError: The durable news snapshot does not exist.
            DomainValidationError: Its symbol, interval or schema is invalid.
        """
        snapshot = await self._snapshots.get_snapshot(snapshot_id)
        if snapshot is None:
            raise NotFoundError("Context snapshot not found.")
        if symbol not in snapshot.symbols:
            raise DomainValidationError("Snapshot does not cover the requested symbol.")
        try:
            payload = MarketContextPayload.model_validate(snapshot.payload)
        except ValidationError:
            raise DomainValidationError("Snapshot has an invalid context schema.") from None
        if (
            payload.as_of != snapshot.as_of
            or payload.valid_until != snapshot.valid_until
            or symbol not in payload.symbols
            or payload.input_hash != snapshot.input_hash
            or payload.input_item_ids != snapshot.input_item_ids
        ):
            raise DomainValidationError("Snapshot metadata does not match its payload.")
        if (
            self._policy.expected_context_config is not None
            and payload.detector_config != self._policy.expected_context_config
        ):
            raise DomainValidationError(
                "Snapshot context configuration does not match the current policy."
            )
        limitations = list(payload.limitations)
        context = self._bounded_context(payload, limitations)
        market, market_limitations = await self._market_facts(symbol)
        limitations.extend(market_limitations)
        portfolio = await self._portfolio_facts()
        captured_at = self._now()
        if not portfolio["verified"]:
            limitations.append("portfolio_unverified")
        if snapshot.as_of > captured_at:
            limitations.append("snapshot_from_future")
        if snapshot.valid_until <= captured_at:
            limitations.append("snapshot_stale")
        bounds = [snapshot.valid_until]
        book = market.get("orderbook") or {}
        observations = (
            market.get("observed_at"),
            book.get("exchange_time"),
            book.get("received_at"),
            portfolio.get("synced_at"),
        )
        for timestamp in observations:
            if isinstance(timestamp, str):
                bounds.append(datetime.fromisoformat(timestamp) + self._policy.max_data_age)
        expires = min(bounds)
        as_of = max(
            [
                snapshot.as_of,
                *[
                    datetime.fromisoformat(stamp)
                    for stamp in observations
                    if isinstance(stamp, str)
                ],
            ]
        )
        limits = self._policy.risk.model_dump(mode="json") | {
            "max_data_age_seconds": self._policy.max_data_age.total_seconds(),
            "execution_allowed": False,
            "fee_reserve_rate": str(self._policy.fee_reserve_rate),
        }
        if self._policy.autopilot_policy is not None:
            limits["autopilot"] = self._policy.autopilot_policy
        result = LlmInput(
            snapshot_id=snapshot_id,
            symbol=symbol,
            environment=self._policy.environment,
            as_of=as_of,
            valid_until=expires,
            market_source=(
                "unavailable"
                if not market.get("ticker")
                else "preview_synthetic"
                if self._policy.preview_mode
                else "bybit_public"
            ),
            context=context,
            market=market,
            portfolio=portfolio,
            limits=limits,
            limitations=list(dict.fromkeys(limitations))[:50],
            evidence_ids=[item["id"] for item in context["evidence"]],
        )
        return self._fit_budget(result)

    def _bounded_context(
        self, payload: MarketContextPayload, limitations: list[str]
    ) -> dict[str, Any]:
        policy = self._policy

        def known(view: ContextEventView) -> bool:
            return view.event.observed_at <= payload.as_of and (
                view.event.published_at is None or view.event.published_at <= payload.as_of
            )

        upcoming = [item for item in payload.upcoming_events if known(item)][: policy.max_news // 2]
        recent = [item for item in payload.recent_events if known(item)][
            : policy.max_news - len(upcoming)
        ]
        selected = {item.id for view in [*upcoming, *recent] for item in view.evidence}
        evidence = [
            item
            for item in payload.evidence
            if item.id is not None
            and item.id in selected
            and item.observed_at is not None
            and item.observed_at <= payload.as_of
            and (item.published_at is None or item.published_at <= payload.as_of)
        ][: policy.max_evidence]
        allowed = {item.id for item in evidence if item.id is not None}
        if len(recent) + len(upcoming) < len(payload.recent_events) + len(payload.upcoming_events):
            limitations.append("news_input_truncated")
        metrics = [
            item
            for item in payload.aggregate_metrics
            if item.observed_at <= payload.as_of
            and (item.published_at is None or item.published_at <= payload.as_of)
        ][: policy.max_metrics]
        if len(metrics) < len(payload.aggregate_metrics):
            limitations.append("metrics_input_truncated")
        return {
            "schema_version": payload.schema_version,
            "as_of": payload.as_of.isoformat(),
            "valid_until": payload.valid_until.isoformat(),
            "symbols": payload.symbols,
            "health": payload.health.model_dump(mode="json"),
            "market_regime_context": payload.market_regime_context.model_dump(mode="json"),
            "recent_events": [_news(view, allowed) for view in recent],
            "upcoming_events": [_news(view, allowed) for view in upcoming],
            "evidence": [
                item.model_dump(mode="json")
                | {"excerpt": (item.excerpt or "")[: policy.excerpt_chars]}
                for item in evidence
            ],
            "aggregate_metrics": [item.model_dump(mode="json") for item in metrics],
            "trends": [item.model_dump(mode="json") for item in payload.trends[:10]],
            "input_hash": payload.input_hash,
            "limitations": payload.limitations,
        }

    async def _market_facts(self, symbol: str) -> tuple[dict[str, Any], list[str]]:
        limitations: list[str] = []
        ticker = self._market.ticker(symbol)
        value: dict[str, Any] = {
            "ticker": ticker.model_dump(mode="json") if ticker else None,
            "observed_at": ticker.observed_at.isoformat() if ticker else None,
            "is_stale": self._market.is_stale(symbol),
            "instrument": None,
            "orderbook": None,
        }
        try:
            instrument = await self._instruments.get(symbol)
            value["instrument"] = instrument.model_dump(mode="json")
        except AppError:
            limitations.append("instrument_unavailable")
        try:
            book = self._market.book_snapshot(symbol)
            value["orderbook"] = book.model_dump(mode="json") | {
                "bids": [level.model_dump(mode="json") for level in book.bids[:5]],
                "asks": [level.model_dump(mode="json") for level in book.asks[:5]],
            }
            bid, ask = book.bids[0].price, book.asks[0].price
            midpoint = (bid + ask) / 2
            value["features"] = {
                "spread_bps": str((ask - bid) / midpoint * 10000) if midpoint else None,
                "book_observed_at": book.exchange_time.isoformat() if book.exchange_time else None,
            }
        except (StaleOrderBookError, IndexError):
            value["is_stale"] = True
            limitations.append("market_unavailable")
        candle = self._market.last_candle(symbol)
        value["last_candle"] = candle.model_dump(mode="json") if candle else None
        if self._history_reader is not None:
            now = self._now()
            history = await self._history_reader(symbol, now)
            closed = sorted(
                (
                    item
                    for item in history
                    if item.symbol == symbol
                    and item.interval == "1"
                    and item.is_closed
                    and item.open_time + timedelta(minutes=1) <= now
                ),
                key=lambda item: item.open_time,
            )[-30:]
            value["closed_candles_1m"] = [item.model_dump(mode="json") for item in closed]
            if len(closed) < 15:
                limitations.append("insufficient_closed_candle_history")
        if ticker is None or value["is_stale"]:
            limitations.append("market_stale")
        return value, limitations

    async def _portfolio_facts(self) -> dict[str, Any]:
        now = self._now()
        synced_at = None
        balances: list[AssetBalance] = []
        verified = False
        try:
            balances, synced_at, stale = self._account.balances()
            verified = not stale and synced_at is not None and bool(balances)
        except RuntimeUnavailableError:
            pass
        heartbeat, _ = self._account.public_health()
        day = now.replace(
            hour=self._policy.risk.day_start_hour_utc, minute=0, second=0, microsecond=0
        )
        if day > now:
            day -= timedelta(days=1)
        dust = await self._dust_reader(day) if self._dust_reader is not None else DustSnapshot()
        excluded_cycles = [item.cycle_id for item in dust.allowances]
        excluded_entries = [item.entry_order_link_id for item in dust.allowances]
        async with self._sessions() as session:
            await session.connection(execution_options={"isolation_level": "REPEATABLE READ"})
            journal = self._journal(session)
            positions = (
                await journal.count_open_trade_cycles(exclude_cycle_ids=excluded_cycles)
                if excluded_cycles
                else await journal.count_open_trade_cycles()
            )
            pnl = await journal.realized_pnl_since(day, environment=self._policy.environment)
            pnl += dust.realized_pnl
            unknown = await journal.has_unknown_submission_intents()
            unprotected = (
                await journal.has_unprotected_entries(
                    self._policy.environment, exclude_entry_ids=excluded_entries
                )
                if excluded_entries
                else await journal.has_unprotected_entries(self._policy.environment)
            )
            controls = await self._operations(session, self._policy.environment).controls()
            cycles = await self._trading(session, self._policy.environment).trades(100, 0)
        return {
            "balances": [item.model_dump(mode="json") for item in balances],
            "verified": verified,
            "synced_at": synced_at.isoformat() if synced_at else None,
            "open_positions": positions,
            "positions": [
                item.model_dump(mode="json")
                for item in cycles
                if item.status.value == "OPEN" and item.trade_cycle_id not in excluded_cycles
            ],
            "bounded_dust": [
                {
                    "cycle_id": item.cycle_id,
                    "remaining": str(item.remaining),
                    "quote_value": str(item.quote_value),
                    "reason": item.reason,
                }
                for item in dust.allowances
            ],
            "positions_history_limit": 100,
            "daily_realized_pnl": str(pnl),
            "unknown_submission_pending": unknown,
            "unprotected_entry": unprotected,
            "entries_paused": controls.entries_paused,
            "private_stream_healthy": heartbeat is not None
            and timedelta(0) <= now - heartbeat <= self._policy.max_data_age,
            "reconciliation_healthy": self._account.reconciliation_healthy,
        }

    def _fit_budget(self, value: LlmInput) -> LlmInput:
        context = dict(value.context)
        limitations = list(value.limitations)
        for key in ("trends", "aggregate_metrics", "upcoming_events", "recent_events", "evidence"):
            while len(value.model_dump_json().encode()) > self._policy.max_input_bytes:
                rows = context.get(key)
                if not isinstance(rows, list) or not rows:
                    break
                context[key] = rows[:-1]
                if "context_input_truncated" not in limitations:
                    limitations.append("context_input_truncated")
                allowed = {item["id"] for item in context["evidence"]}
                for section in ("recent_events", "upcoming_events"):
                    context[section] = [
                        item | {"evidence_ids": [i for i in item["evidence_ids"] if i in allowed]}
                        for item in context[section]
                    ]
                value = value.model_copy(
                    update={
                        "context": context,
                        "limitations": limitations,
                        "evidence_ids": sorted(allowed),
                    }
                )
        if len(value.model_dump_json().encode()) > self._policy.max_input_bytes:
            raise DomainValidationError("Market/account facts exceed the LLM input budget.")
        return value
