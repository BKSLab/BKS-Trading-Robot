"""Bounded technical paper soak against public Bybit data in a disposable PostgreSQL DB.

Run from backend/: python -m scripts.paper_soak --artifacts <outside-repository-dir>
The supervisor owns a NEW testcontainer and restarts a hidden worker process.
No settings/.env, private API, strategy, demo or live credentials are used.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import subprocess
import sys
import time
import traceback
from collections import Counter, defaultdict
from contextlib import suppress
from datetime import UTC, datetime, timedelta
from decimal import ROUND_DOWN, Decimal
from pathlib import Path
from typing import TYPE_CHECKING, Any, NotRequired, TextIO, TypedDict, Unpack, cast
from uuid import uuid4

import httpx
from scripts.database_backup import DatabaseTarget, backup
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from src.db.base import Base
from src.db.models import PaperStateRecord  # imports every ORM model for isolated schema creation
from src.domain.events import EventChannel, EventSource, PlatformEvent
from src.domain.market.models import BookLevel
from src.domain.risk.risk_manager import RiskLimits, RiskManager
from src.domain.trading.enums import InternalOrderStatus, OrderSide, OrderType
from src.domain.trading.models import SpotOrderRequest
from src.exceptions import RiskCheckRejected
from src.infrastructure.bybit.client import BybitHttpClient
from src.infrastructure.bybit.rest import BybitRestClient
from src.infrastructure.bybit.ws_public import PublicStreamWorker
from src.infrastructure.paper import PaperExecutionConfig
from src.infrastructure.paper.durable import DurablePaperExecutionGateway
from src.infrastructure.persistence.repositories.manual_exit import (
    ExitQueuedTradingJournal,
    ManualExitRepository,
)
from src.infrastructure.persistence.repositories.operations import OperationsRepository
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from src.infrastructure.persistence.repositories.trading_api import TradingApiRepository
from src.infrastructure.persistence.runtime_lease import RuntimeLease
from src.infrastructure.streaming.broadcaster import Broadcaster
from src.services.instrument_service import InstrumentService
from src.services.market_state import MarketStateCache
from src.services.runtime import TradingQueryService, TradingRuntime
from src.services.runtime_market import RuntimeMarketFeed
from src.services.time_sync import TimeSyncGuard
from src.services.trading import order_link_id_for
from src.services.trading.manual_exit import ManualExitProjector, ManualExitService
from src.workers.market_state_pipeline import MarketStatePipeline

if TYPE_CHECKING:
    from src.domain.market.models import Ticker
    from src.domain.trading.models import AssetBalance, ExchangeOrder, Fill, OrderIntent, TradeCycle
    from src.services.ports.runtime import TradingJournalFactory
    from src.services.ports.trading import OrderJournal
    from testcontainers.postgres import PostgresContainer
    from websockets.asyncio.client import ClientConnection

JsonObject = dict[str, Any]


class PrepareOptions(TypedDict):
    actor: str
    key: str
    correlation_id: str | None
    journal_factory: NotRequired[TradingJournalFactory]


SYMBOLS = ("BTCUSDT", "ETHUSDT")
INITIAL_USDT = Decimal("10000")
STALE_SECONDS = 5


def write_json(path: Path, value: JsonObject) -> None:
    path.write_text(json.dumps(value, indent=2, default=str) + "\n", encoding="utf-8")


def ledger_checks(
    snapshot: JsonObject,
    fills: list[Fill],
    orders: list[ExchangeOrder],
    cycles: list[TradeCycle],
    balances: list[AssetBalance],
) -> JsonObject:
    """Independently reconstruct cash/asset balances and cycle PnL from immutable fills."""
    expected = defaultdict(Decimal, {"USDT": INITIAL_USDT})
    quote_steps = {
        item["symbol"]: Decimal(1).scaleb(-item["quote_precision"])
        for item in snapshot["instruments"]
    }
    by_id = {fill.exec_id: fill for fill in fills}
    assert len(by_id) == len(fills), "Duplicate execution IDs"
    assert set(by_id) == {fill["exec_id"] for fill in snapshot["fills"]}, "Unaccounted fills"
    snapshot_orders = {item["acknowledgment"]["order_id"] for item in snapshot["orders"]}
    assert len({order.order_id for order in orders}) == len(orders), "Duplicate order IDs"
    assert {order.order_id for order in orders} == snapshot_orders, "Unaccounted orders"
    for fill in fills:
        assert fill.environment == "paper" and fill.fee_asset == "USDT"
        notional = fill.price * fill.qty
        expected_fee = (notional * Decimal("0.001")).quantize(
            quote_steps[fill.symbol], rounding=ROUND_DOWN
        )
        assert fill.fee == expected_fee, "Fee mismatch"
        sign = Decimal(1) if fill.side == OrderSide.BUY else Decimal(-1)
        expected[fill.symbol.removesuffix("USDT")] += sign * fill.qty
        expected["USDT"] -= sign * notional
        expected[fill.fee_asset] -= fill.fee
    actual = {balance.asset: balance.free + balance.locked for balance in balances}
    for balance in balances:
        assert balance.free >= 0 and balance.locked >= 0, "Negative balance/reservation"
    for asset in set(expected) | set(actual):
        assert abs(expected[asset] - actual.get(asset, Decimal(0))) < Decimal("1e-16"), (
            f"Balance mismatch for {asset}"
        )
    allocated = []
    realized = Decimal(0)
    for cycle in cycles:
        assert str(cycle.status) == "CLOSED", "Open cycle after explicit close"
        entry = [by_id[item] for item in cycle.entry_fill_ids]
        exits = [by_id[item] for item in cycle.exit_fill_ids]
        fees = sum((item.fee for item in [*entry, *exits]), Decimal(0))
        pnl = (
            sum((item.qty * item.price for item in exits), Decimal(0))
            - sum((item.qty * item.price for item in entry), Decimal(0))
            - fees
        )
        assert abs(
            sum((item.qty for item in entry), Decimal(0))
            - sum((item.qty for item in exits), Decimal(0))
        ) < Decimal("1e-16"), "Cycle quantity mismatch"
        assert cycle.fees_total == fees and cycle.realized_pnl == pnl, "Cycle fee/PnL mismatch"
        allocated.extend([*cycle.entry_fill_ids, *cycle.exit_fill_ids])
        realized += pnl
    assert Counter(allocated) == Counter(by_id.keys()), "Fills missing from or reused across cycles"
    assert abs(actual.get("USDT", Decimal(0)) - INITIAL_USDT - realized) < Decimal("1e-16")
    return {
        "fills": len(fills),
        "orders": len(orders),
        "closed_cycles": len(cycles),
        "fees_usdt": str(sum((fill.fee for fill in fills), Decimal(0))),
        "realized_pnl_usdt": str(realized),
        "balances": {key: str(value) for key, value in actual.items()},
        "duplicate_or_unaccounted_fills": 0,
        "duplicate_or_unaccounted_orders": 0,
    }


class Worker:
    def __init__(self, url: str) -> None:
        self.engine = create_async_engine(url)
        self.sessions = async_sessionmaker(self.engine, expire_on_commit=False)
        self.feed = RuntimeMarketFeed(SYMBOLS, stale_after=timedelta(seconds=STALE_SECONDS))
        self.http = httpx.AsyncClient(base_url="https://api.bybit.com", timeout=15)
        self.transport = BybitHttpClient(self.http)
        self.market = BybitRestClient(self.transport)
        self.ws: PublicStreamWorker | None = None
        self.tasks: list[asyncio.Task[None]] = []
        self.public_totals: Counter[str] = Counter()
        self.paper_events: Counter[str] = Counter()
        self.guard_events: list[JsonObject] = []

    async def start_feed(self) -> None:
        connected_after = datetime.now(UTC)
        self.ws = PublicStreamWorker(
            "wss://stream.bybit.com/v5/public/spot",
            SYMBOLS,
            backoff_initial_seconds=0.2,
            backoff_max_seconds=3,
        )
        self.pipeline = MarketStatePipeline(
            self.ws.events,
            MarketStateCache(SYMBOLS),
            Broadcaster(quotes_throttle_per_second=10),
            status_provider=lambda: cast(PublicStreamWorker, self.ws).status,
            status_interval_seconds=0.5,
            extra_sinks=(self.feed.observe,),
        )
        self.tasks = [asyncio.create_task(self.ws.run()), asyncio.create_task(self.pipeline.run())]
        await self.wait_fresh(not_before=connected_after)

    async def stop_feed(self) -> None:
        await cast(PublicStreamWorker, self.ws).stop()
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        self.public_totals.update(vars(cast(PublicStreamWorker, self.ws).metrics))
        self.tasks = []

    async def wait_fresh(self, *, not_before: datetime | None = None) -> None:
        deadline = time.monotonic() + 40
        while time.monotonic() < deadline:
            if all(not self.feed.cache.is_stale(symbol) for symbol in SYMBOLS) and (
                not_before is None
                or all(
                    cast("Ticker", self.feed.cache.ticker(symbol)).observed_at >= not_before
                    and cast(datetime, self.feed.cache.book_snapshot(symbol).exchange_time)
                    >= not_before
                    for symbol in SYMBOLS
                )
            ):
                return
            await asyncio.sleep(0.1)
        raise TimeoutError("Public WS did not produce fresh BTC/ETH ticker and book within 40s")

    async def initialize(self) -> None:
        instruments = await self.market.instruments(list(SYMBOLS))
        self.instruments = {item.symbol: item for item in instruments}
        self.instrument_service = InstrumentService(self.market, SYMBOLS, ttl_seconds=3600)
        await self.start_feed()

        async def gateways() -> tuple[DurablePaperExecutionGateway, DurablePaperExecutionGateway]:
            self.gateway = await DurablePaperExecutionGateway.create(
                self.sessions,
                self.feed.cache,
                instruments,
                {"USDT": INITIAL_USDT},
                config=PaperExecutionConfig(max_data_age=timedelta(seconds=STALE_SECONDS)),
            )
            return self.gateway, self.gateway

        self.projector = ManualExitProjector(self.sessions, ManualExitRepository)
        self.runtime = TradingRuntime(
            self.sessions,
            gateways,
            RuntimeLease(self.engine),
            self.feed.cache,
            self.instrument_service,
            TimeSyncGuard(self.market.server_time),
            self.feed,
            RiskManager(
                RiskLimits(
                    max_order_notional=Decimal("500"),
                    max_open_positions=100,
                    max_daily_loss=Decimal("1000"),
                )
            ),
            journal_factory=TradingJournalRepository,
            queued_journal_factory=ExitQueuedTradingJournal,
            repository_factory=TradingApiRepository,
            environment="paper",
            manual_enabled=True,
            interval_seconds=0.5,
            data_max_age=timedelta(seconds=STALE_SECONDS),
            private_stream_max_silence=timedelta(seconds=STALE_SECONDS),
            publish=lambda event: self.paper_events.update([str(event.type)]),
            exit_projector=self.projector,
        )
        await self.runtime.initialize()
        await self.runtime.start()
        self.queries = TradingQueryService(
            self.sessions,
            "paper",
            repository_factory=TradingApiRepository,
        )
        self.exit_service = ManualExitService(
            self.sessions,
            ManualExitRepository,
            lambda cycle_id, command_id: lambda session: ExitQueuedTradingJournal(
                session, cycle_id=cycle_id, command_id=command_id
            ),
            cast(TradingRuntime, _AdmissionRecovery(self)),
            command_limit=100,
            projector=self.projector,
        )
        await self.wait_reconciled()

    async def wait_reconciled(self) -> None:
        deadline = time.monotonic() + 45
        while not self.runtime.reconciliation_healthy:
            if time.monotonic() > deadline:
                raise TimeoutError("Runtime did not reconcile within 45s")
            await asyncio.sleep(0.1)

    def request(self, symbol: str) -> SpotOrderRequest:
        instrument = self.instruments[symbol]
        ticker = cast("Ticker", self.feed.cache.ticker(symbol))
        step = Decimal(1).scaleb(-instrument.base_precision)
        qty = (Decimal("100") / ticker.last_price).quantize(step, rounding=ROUND_DOWN)
        return SpotOrderRequest(
            symbol=symbol, side=OrderSide.BUY, order_type=OrderType.MARKET, qty=qty
        )

    async def wait_order(self, identifier: str, statuses: set[InternalOrderStatus]) -> OrderJournal:
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            entry = await self.queries.order(identifier)
            if entry.intent.status in statuses and entry.order is not None:
                return entry
            await asyncio.sleep(0.1)
        raise TimeoutError("Paper order did not reach the expected reconciled state")

    async def prepare(self, request: SpotOrderRequest, key: str) -> OrderIntent:
        intent = await self.prepare_with_recovery(
            request, actor="technical-paper-soak", key=key, correlation_id=None
        )
        replay = await self.prepare_with_recovery(
            request, actor="technical-paper-soak", key=key, correlation_id=None
        )
        assert replay.intent_id == intent.intent_id, "Idempotent prepare created a second intent"
        return intent

    async def prepare_with_recovery(
        self, request: SpotOrderRequest, **kwargs: Unpack[PrepareOptions]
    ) -> OrderIntent:
        """Retry only proven pre-admission guard failures, retaining the original key.

        This never retries submission/UNKNOWN outcomes. Durable QUEUED work remains
        owned by the ordinary TradingRuntime consumer and its claim protocol.
        """
        started = time.monotonic()
        failures = 0
        while True:
            try:
                intent = await self.runtime.prepare(request, **kwargs)
                if failures:
                    self.guard_events.append(
                        {
                            "event": "admission_recovered",
                            "key": kwargs["key"],
                            "attempts_rejected": failures,
                            "elapsed_seconds": time.monotonic() - started,
                        }
                    )
                return intent
            except RiskCheckRejected as error:
                if error.reason not in {"TIME_SYNC", "STALE_MARKET_DATA", "PRIVATE_STREAM_LOST"}:
                    raise
                link = order_link_id_for(kwargs["key"])
                async with self.sessions() as session:
                    entry = await TradingJournalRepository(session).get_order_journal(link)
                    record = cast(PaperStateRecord, await session.get(PaperStateRecord, "paper"))
                    snapshot = record.snapshot
                assert entry is None, "Retry refused: an admitted/unknown intent exists"
                assert all(
                    item["request"]["order_link_id"] != link for item in snapshot["orders"]
                ), "Retry refused: paper order exists"
                assert all(item["order_link_id"] != link for item in snapshot["fills"]), (
                    "Retry refused: paper execution exists"
                )
                failures += 1
                self.guard_events.append(
                    {
                        "event": "admission_guard_rejected",
                        "at": datetime.now(UTC).isoformat(),
                        "key": kwargs["key"],
                        "reason": error.reason,
                        "detail": error.detail,
                        "no_intent_order_or_fill": True,
                    }
                )
                logging.getLogger(__name__).warning(
                    "Paper admission guard rejected (%s); no intent/order/fill, same key retained",
                    error.reason,
                )
                if time.monotonic() - started >= 45:
                    raise TimeoutError("Admission guards did not recover within 45s") from error
                await asyncio.sleep(0.5)

    async def close_entries(self, key: str) -> None:
        async with self.sessions() as session:
            await OperationsRepository(session, "paper").set_paused(
                True, "paper-soak", datetime.now(UTC)
            )
        await self.wait_reconciled()
        result = await self.exit_service.close(key, actor="technical-paper-soak")
        assert not result.errors, (
            f"Explicit close rejected: {[item.reason for item in result.errors]}"
        )
        for item in result.items:
            await self.wait_order(item.intent_id, {InternalOrderStatus.FILLED})
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            cycles = await self.queries.trades(10000, 0)
            if all(str(cycle.status) == "CLOSED" for cycle in cycles):
                break
            await asyncio.sleep(0.1)
        async with self.sessions() as session:
            await OperationsRepository(session, "paper").set_paused(
                False, "paper-soak", datetime.now(UTC)
            )

    async def audit(self) -> JsonObject:
        await self.wait_reconciled()
        fills = await self.queries.executions(10000, 0)
        entries = await self.queries.orders(10000, 0)
        cycles = await self.queries.trades(10000, 0)
        async with self.sessions() as session:
            record = cast(PaperStateRecord, await session.get(PaperStateRecord, "paper"))
            snapshot = record.snapshot
        balances = await self.gateway.balances()
        result = ledger_checks(
            snapshot, fills, [entry[1] for entry in entries if entry[1]], cycles, balances
        )
        assert len(entries) == result["orders"], "Unconfirmed intent at an audit boundary"
        metrics = self.public_totals + Counter(vars(cast(PublicStreamWorker, self.ws).metrics))
        result.update(
            {
                "pid": os.getpid(),
                "public_metrics": dict(metrics),
                "paper_events": dict(self.paper_events),
                "guard_events": list(self.guard_events),
                "quotes": {
                    symbol: cast("Ticker", self.feed.cache.ticker(symbol)).model_dump(mode="json")
                    for symbol in SYMBOLS
                },
            }
        )
        return result

    async def cycle(self, command: JsonObject) -> JsonObject:
        await self.wait_fresh()
        request = self.request(command["symbol"])
        intent = await self.prepare(request, command["key"])
        entry = await self.wait_order(intent.intent_id, {InternalOrderStatus.FILLED})
        assert entry.fills and sum((fill.qty for fill in entry.fills), Decimal(0)) == request.qty
        await self.close_entries(command["key"] + "-close")
        return {
            "entry_id": intent.intent_id,
            "request": request.model_dump(mode="json"),
            "key": command["key"],
            "audit": await self.audit(),
        }

    async def partial(self, command: JsonObject) -> JsonObject:
        await self.wait_fresh()
        original = self.feed.cache.book_snapshot("BTCUSDT")
        ticker = cast("Ticker", self.feed.cache.ticker("BTCUSDT"))
        request = self.request("BTCUSDT")
        step = Decimal(1).scaleb(-self.instruments["BTCUSDT"].base_precision)
        half = (request.qty / 2).quantize(step, rounding=ROUND_DOWN)
        assert 0 < half < request.qty
        await self.stop_feed()
        now = datetime.now(UTC)
        replay = original.model_copy(
            update={
                "asks": [BookLevel(price=original.asks[0].price, qty=half)],
                "bids": original.bids[:1],
                "exchange_time": now,
                "received_at": now,
            }
        )
        # Explicit PAPER source: prices come from the captured real book; available
        # liquidity is deliberately capped, with a local replay observation time.
        for kind, payload in (
            (EventChannel.MARKET_ORDERBOOK, replay),
            (EventChannel.MARKET_TICKER, ticker.model_copy(update={"observed_at": now})),
        ):
            self.feed.observe(
                PlatformEvent(
                    type=kind,
                    event_id=uuid4().hex,
                    timestamp_utc=now,
                    source=EventSource.PAPER,
                    payload=payload,
                )
            )
        request = request.model_copy(
            update={"order_type": OrderType.LIMIT, "price": original.asks[0].price}
        )
        intent = await self.prepare(request, command["key"])
        entry = await self.wait_order(intent.intent_id, {InternalOrderStatus.PARTIALLY_FILLED})
        assert cast("ExchangeOrder", entry.order).filled_qty == half and half < request.qty
        await self.runtime.cancel(intent.intent_id, actor="technical-paper-soak")
        await self.wait_order(intent.intent_id, {InternalOrderStatus.CANCELED})
        await self.start_feed()
        await self.close_entries(command["key"] + "-close")
        return {
            "scenario": "limited-liquidity replay of a real Bybit book; PAPER source",
            "original_book": original.model_dump(mode="json"),
            "requested_qty": str(request.qty),
            "partial_qty": str(half),
            "audit": await self.audit(),
        }

    async def disconnect(self, command: JsonObject) -> JsonObject:
        await self.wait_fresh()
        reconnects = cast(PublicStreamWorker, self.ws).metrics.reconnects
        assert cast(PublicStreamWorker, self.ws)._connection is not None
        await cast("ClientConnection", cast(PublicStreamWorker, self.ws)._connection).close(
            code=1012, reason="technical paper soak injected disconnect"
        )
        deadline = time.monotonic() + 30
        while cast(PublicStreamWorker, self.ws).metrics.reconnects <= reconnects:
            if time.monotonic() > deadline:
                raise TimeoutError("PublicStreamWorker did not reconnect after socket close")
            await asyncio.sleep(0.1)
        await self.wait_fresh()
        # Then hold the public connection down longer than the real freshness limit.
        await self.stop_feed()
        await asyncio.sleep(STALE_SECONDS + 1)
        before = len(await self.queries.orders(10000, 0))
        reasons = None
        try:
            await self.runtime.prepare(
                self.request("BTCUSDT"),
                actor="technical-paper-soak",
                key=command["key"],
                correlation_id=None,
            )
        except RiskCheckRejected as error:
            reasons = {"reason": error.reason, "detail": error.detail}
        assert reasons is not None, "Stale public data admitted a new entry"
        assert len(await self.queries.orders(10000, 0)) == before, "Stale attempt created an intent"
        await self.start_feed()
        await self.wait_reconciled()
        return {
            "automatic_ws_reconnect": True,
            "stale_entry_blocked": True,
            "stale_rejection": reasons,
            "outage_seconds": STALE_SECONDS + 1,
            "audit": await self.audit(),
        }

    async def replay(self, command: JsonObject) -> JsonObject:
        before = await self.audit()
        request = SpotOrderRequest.model_validate(command["request"])
        intent = await self.prepare(request, command["key"])
        assert intent.intent_id == command["entry_id"]
        after = await self.audit()
        for field in ("fills", "orders", "closed_cycles", "balances", "fees_usdt"):
            assert before[field] == after[field], "Restart replay changed committed execution"
        return {"replay_after_restart": True, "audit": after}

    async def close(self) -> None:
        if hasattr(self, "runtime"):
            await self.runtime.stop()
        if self.tasks:
            await self.stop_feed()
        await self.http.aclose()
        await self.engine.dispose()


class _AdmissionRecovery:
    """Harness-only adapter: preserve one manual-exit command while guards recover."""

    def __init__(self, worker: Worker) -> None:
        self.worker = worker

    async def prepare(
        self, request: SpotOrderRequest, **kwargs: Unpack[PrepareOptions]
    ) -> OrderIntent:
        return await self.worker.prepare_with_recovery(request, **kwargs)

    async def require_manual_exit_ready(self) -> None:
        await self.worker.runtime.require_manual_exit_ready()


async def worker_main() -> None:
    worker = Worker(os.environ["PAPER_SOAK_DATABASE_URL"])
    try:
        await worker.initialize()
        print(
            json.dumps({"ready": True, "pid": os.getpid(), "audit": await worker.audit()}),
            flush=True,
        )
        while raw := await asyncio.to_thread(sys.stdin.readline):
            command = json.loads(raw)
            if command["action"] == "stop":
                break
            try:
                action = command["action"]
                result = (
                    await worker.audit()
                    if action == "audit"
                    else await getattr(worker, action)(command)
                )
                print(json.dumps({"ok": True, "result": result}, default=str), flush=True)
            except Exception as error:
                # This worker never receives private keys. Omit raw DB/transport exception
                # text; assertion/timeout text is the deliberately authored invariant.
                detail = str(error) if isinstance(error, AssertionError | TimeoutError) else None
                frames = [
                    {
                        "file": Path(frame.filename).name,
                        "line": frame.lineno,
                        "function": frame.name,
                    }
                    for frame in traceback.extract_tb(error.__traceback__)[-6:]
                ]
                print(
                    json.dumps(
                        {
                            "ok": False,
                            "error": type(error).__name__,
                            "detail": detail,
                            "frames": frames,
                        }
                    ),
                    flush=True,
                )
    finally:
        await worker.close()


class Supervisor:
    def __init__(self, artifacts: Path, url: str) -> None:
        self.artifacts, self.url = artifacts, url
        self.process: asyncio.subprocess.Process | None = None
        self.stderr: TextIO
        self.worker_number = 0

    def event(self, kind: str, **values: Any) -> None:
        record = {"at": datetime.now(UTC).isoformat(), "event": kind, **values}
        with (self.artifacts / "events.jsonl").open("a", encoding="utf-8") as output:
            output.write(json.dumps(record, default=str) + "\n")

    async def start(self) -> JsonObject:
        self.worker_number += 1
        env = {
            key: value
            for key, value in os.environ.items()
            if not any(
                token in key.upper()
                for token in ("BYBIT", "POSTGRES", "DATABASE_URL", "AUTH_", "LLM", "OPENAI")
            )
        }
        env["PAPER_SOAK_DATABASE_URL"] = self.url
        flags = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
        self.stderr = (self.artifacts / f"worker-{self.worker_number}.log").open(
            "w", encoding="utf-8"
        )
        self.process = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "scripts.paper_soak",
            "--worker",
            cwd=Path(__file__).resolve().parents[1],
            env=env,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=self.stderr,
            creationflags=flags,
        )
        ready = await self.read()
        assert ready.get("ready"), "Worker did not become ready"
        self.event("worker_started", worker_number=self.worker_number, **ready)
        return ready

    async def read(self) -> JsonObject:
        line = await asyncio.wait_for(
            cast(
                asyncio.StreamReader, cast(asyncio.subprocess.Process, self.process).stdout
            ).readline(),
            timeout=150,
        )
        if not line:
            raise RuntimeError("Worker exited; inspect its sanitized log")
        value = cast(JsonObject, json.loads(line))
        if value.get("ok") is False:
            self.event("worker_command_failed", **value)
            raise AssertionError(f"Worker command failed: {value}")
        return value

    async def request(self, action: str, **values: Any) -> JsonObject:
        cast(asyncio.StreamWriter, cast(asyncio.subprocess.Process, self.process).stdin).write(
            (json.dumps({"action": action, **values}) + "\n").encode()
        )
        await cast(
            asyncio.StreamWriter, cast(asyncio.subprocess.Process, self.process).stdin
        ).drain()
        response = await self.read()
        self.event(action, **response)
        return cast(JsonObject, response["result"])

    async def stop(self, *, crash: bool = False) -> None:
        if self.process is None:
            return
        if self.process.returncode is None:
            if crash:
                self.process.kill()
            else:
                cast(asyncio.StreamWriter, self.process.stdin).write(b'{"action":"stop"}\n')
                await cast(asyncio.StreamWriter, self.process.stdin).drain()
            await asyncio.wait_for(self.process.wait(), timeout=20)
        self.stderr.close()
        self.event("worker_stopped", crash=crash, exit_code=self.process.returncode)


async def create_schema(url: str) -> None:
    engine = create_async_engine(url)
    try:
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)
    finally:
        await engine.dispose()


async def supervise(args: argparse.Namespace, container: PostgresContainer) -> int:
    url = container.get_connection_url().replace("psycopg2", "asyncpg")
    await create_schema(url)
    supervisor = Supervisor(args.artifacts, url)
    started = None
    summary: JsonObject = {
        "state": "error",
        "requested_seconds": args.duration_seconds,
        "scope": "technical paper only; public Bybit WS/REST; no strategy/demo/live acceptance",
        "isolated_database": container.dbname,
        "symbols": list(SYMBOLS),
    }
    try:
        await supervisor.start()
        started = time.monotonic()
        summary["started_at"] = datetime.now(UTC).isoformat()
        supervisor.event("soak_started", **summary)
        completed: set[str] = set()
        if args.scenario_check:
            summary["scope"] = "targeted partial/disconnect preflight; not a duration soak"
            for scenario in ("partial", "disconnect"):
                await supervisor.request(scenario, key=f"{args.run_id}-{scenario}")
                completed.add(scenario)
        cycle_number = 0
        last: JsonObject | None = None
        next_cycle: float = 0
        while not args.scenario_check and time.monotonic() - started < args.duration_seconds:
            elapsed = time.monotonic() - started
            for when, kind in (
                (60, "partial"),
                (120, "disconnect"),
                (180, "restart"),
                (600, "disconnect2"),
                (720, "restart2"),
            ):
                if elapsed >= when and kind not in completed:
                    if kind.startswith("restart"):
                        before = await supervisor.request("audit")
                        await supervisor.stop(crash=True)
                        ready = await supervisor.start()
                        for field in ("fills", "orders", "balances", "fees_usdt", "closed_cycles"):
                            assert before[field] == ready["audit"][field], (
                                "Cold restore changed state"
                            )
                        if last:
                            await supervisor.request(
                                "replay",
                                **{key: last[key] for key in ("entry_id", "request", "key")},
                            )
                        supervisor.event(
                            "restart_recovered",
                            elapsed_seconds=time.monotonic() - started,
                            worker_number=supervisor.worker_number,
                        )
                    else:
                        await supervisor.request(
                            "partial" if kind == "partial" else "disconnect",
                            key=f"{args.run_id}-{kind}",
                        )
                    completed.add(kind)
            if elapsed >= next_cycle:
                cycle_number += 1
                last = await supervisor.request(
                    "cycle",
                    symbol=SYMBOLS[(cycle_number - 1) % 2],
                    key=f"{args.run_id}-cycle-{cycle_number}",
                )
                next_cycle = elapsed + 30
                write_json(
                    args.artifacts / "progress.json",
                    {
                        "state": "running",
                        "elapsed_seconds": time.monotonic() - started,
                        "requested_seconds": args.duration_seconds,
                        "cycles": cycle_number,
                        "completed_faults": sorted(completed),
                        "last_audit": last["audit"],
                    },
                )
            await asyncio.sleep(1)
        final = await supervisor.request("audit")
        summary.update(
            {
                "state": "passed",
                "completed_faults": sorted(completed),
                "cycles": cycle_number,
                "final_audit": final,
                "worker_processes": supervisor.worker_number,
            }
        )
        if args.duration_seconds >= 900 and not args.scenario_check:
            assert len(completed) == 5, "Not all fault scenarios ran"
    except Exception as error:
        summary.update(
            {
                "state": "failed",
                "error": type(error).__name__,
                "detail": str(error) if isinstance(error, AssertionError | TimeoutError) else None,
            }
        )
    finally:
        if started is not None:
            summary["elapsed_seconds"] = time.monotonic() - started
        summary["finished_at"] = datetime.now(UTC).isoformat()
        with suppress(Exception):
            await supervisor.stop()
        try:
            archive = args.artifacts / f"{args.run_id}-final.dump"
            backup(DatabaseTarget(container.get_wrapped_container().id, container.dbname), archive)
            summary["database_archive"] = str(archive)
        except Exception as error:
            summary["archive_error"] = type(error).__name__
        write_json(args.artifacts / "summary.json", summary)
        supervisor.event("soak_finished", **summary)
    print(json.dumps(summary, default=str), flush=True)
    return 0 if summary["state"] == "passed" else 1


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifacts", type=Path)
    parser.add_argument("--duration-seconds", type=int, default=1200)
    parser.add_argument(
        "--scenario-check",
        action="store_true",
        help="Run partial/disconnect preflight only; does not claim a duration soak",
    )
    parser.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    logging.basicConfig(
        level=logging.WARNING, format="%(asctime)s %(levelname)s %(name)s %(message)s"
    )
    if args.worker:
        try:
            asyncio.run(worker_main())
        except Exception as error:
            frames = [
                {"file": Path(frame.filename).name, "line": frame.lineno, "function": frame.name}
                for frame in traceback.extract_tb(error.__traceback__)[-6:]
            ]
            print(
                json.dumps(
                    {"ok": False, "error": type(error).__name__, "detail": None, "frames": frames}
                ),
                flush=True,
            )
            raise SystemExit(1) from None
        return
    if args.artifacts is None or not args.artifacts.is_absolute():
        parser.error("--artifacts must be an absolute directory outside the repository")
    if args.artifacts.resolve().is_relative_to(Path(__file__).resolve().parents[2]):
        parser.error("Artifacts must stay outside the repository")
    if not 1 <= args.duration_seconds <= 86400:
        parser.error("duration must be between 1 and 86400 seconds")
    args.artifacts.mkdir(parents=True, exist_ok=True)
    args.run_id = (
        "paper-soak-" + datetime.now(UTC).strftime("%Y%m%dT%H%M%S") + "-" + uuid4().hex[:6]
    )
    from testcontainers.postgres import PostgresContainer

    # A unique disposable DB/container; no service discovery or existing database credentials.
    with PostgresContainer(
        "postgres:16-alpine", dbname="paper_soak_" + uuid4().hex[:12]
    ) as container:
        raise SystemExit(asyncio.run(supervise(args, container)))


if __name__ == "__main__":
    main()
