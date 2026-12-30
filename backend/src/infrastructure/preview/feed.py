"""Local preview publisher; caller owns StreamHub observation and fan-out wiring."""

import asyncio
import contextlib
import logging
import math
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

from pydantic import BaseModel

from src.domain.events import EventChannel, EventSource, PlatformEvent
from src.domain.market.models import Candle, ConnectionState, ConnectionStatus
from src.infrastructure.preview.market import PreviewMarketGateway, instruments

logger = logging.getLogger(__name__)
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


class PreviewMarketFeed:
    """Bounded one-second synthetic updates, entirely within the API process."""

    def __init__(
        self,
        gateway: PreviewMarketGateway,
        publish: Callable[[PlatformEvent[Any]], None],
        *,
        interval_seconds: float = 1,
        store_closed_candles: Callable[[list[Candle]], Awaitable[None]] | None = None,
    ) -> None:
        if not math.isfinite(interval_seconds) or not 0.01 <= interval_seconds <= 60:
            raise ValueError("Preview interval must be finite and between 0.01 and 60 seconds.")
        self._gateway, self._publish, self._interval = gateway, publish, interval_seconds
        self._symbols = tuple(item.symbol for item in instruments())
        self._instance = uuid4().hex
        self._sequence = 0
        self._candle_opens: dict[str, datetime] = {}
        self._stored_opens: dict[str, datetime] = {}
        self._next_store_attempt: datetime | None = None
        self._store_closed_candles = store_closed_candles
        self._task: asyncio.Task[None] | None = None
        self._lifecycle = asyncio.Lock()

    def _event(
        self,
        channel: EventChannel,
        payload: BaseModel,
        at: datetime,
    ) -> None:
        self._sequence += 1
        self._publish(
            PlatformEvent(
                type=channel,
                event_id=f"preview-{self._instance}-{self._sequence}",
                timestamp_utc=at,
                source=EventSource.PREVIEW_SYNTHETIC,
                environment="paper",
                payload=payload,
                sequence=self._sequence,
                # Timestamp describes generated synthetic data; source never claims Bybit.
                exchange_timestamp=at,
            )
        )

    async def publish_once(self) -> None:
        """Warm up fresh ticker/book/trades/candles through the supplied public publisher."""
        now = await self._gateway.server_time()
        now_ms = int((now - _EPOCH) // timedelta(milliseconds=1))
        opening_ms = now_ms // 60_000 * 60_000
        closed = []
        for symbol in self._symbols:
            self._event(EventChannel.MARKET_TICKER, await self._gateway.ticker(symbol), now)
            self._event(
                EventChannel.MARKET_ORDERBOOK,
                await self._gateway.orderbook_snapshot(symbol, depth=20),
                now,
            )
            trades = await self._gateway.recent_trades(symbol, limit=1)
            self._event(EventChannel.MARKET_TRADE, trades[0], now)
            candles = await self._gateway.candles(symbol, "1", opening_ms - 60_000, now_ms + 1)
            current = candles[-1]
            if len(candles) > 1 and candles[-2].is_closed:
                closed.append(candles[-2])
            if self._candle_opens.get(symbol) != current.open_time and len(candles) > 1:
                self._event(EventChannel.MARKET_KLINE, candles[-2], now)
            self._event(EventChannel.MARKET_KLINE, current, now)
            self._candle_opens[symbol] = current.open_time
        self._event(
            EventChannel.SYSTEM_STATUS,
            ConnectionStatus(
                component="preview.synthetic",
                state=ConnectionState.CONNECTED,
                last_message_at=now,
                detail="Offline synthetic preview data; not a live exchange feed.",
            ),
            now,
        )
        await self._store_closed(closed, now)

    async def _store_closed(self, candles: list[Candle], now: datetime) -> None:
        if self._store_closed_candles is None or (
            self._next_store_attempt is not None and now < self._next_store_attempt
        ):
            return
        fresh = [
            candle
            for candle in candles
            if candle.symbol not in self._stored_opens
            or candle.open_time > self._stored_opens[candle.symbol]
        ]
        if not fresh:
            return
        try:
            async with asyncio.timeout(5):
                await self._store_closed_candles(fresh)
        except Exception as error:
            self._next_store_attempt = now + timedelta(seconds=30)
            logger.warning(
                "Preview candle persistence failed (error_type=%s)", type(error).__name__
            )
        else:
            self._stored_opens.update({candle.symbol: candle.open_time for candle in fresh})
            self._next_store_attempt = None

    async def start(self) -> None:
        """Publish a warm-up batch before starting the periodic task; safe to repeat."""
        async with self._lifecycle:
            if self._task is not None:
                return
            await self.publish_once()
            self._task = asyncio.create_task(self._run(), name="preview-synthetic-market")

    async def close(self) -> None:
        """Stop publication and release the task, including repeated shutdown."""
        async with self._lifecycle:
            if self._task is not None:
                self._task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await self._task
                self._task = None

    async def _run(self) -> None:
        while True:
            await asyncio.sleep(self._interval)
            try:
                await self.publish_once()
            except Exception as error:
                logger.warning("Preview publication failed (error_type=%s)", type(error).__name__)
