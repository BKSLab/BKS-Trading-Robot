"""Response-схемы рыночного API (T1.7): DTO совпадают с docs/contracts.

Полезная нагрузка — доменные модели (Ticker, Candle, OrderBook, PublicTrade,
Instrument): их сериализация совпадает с закоммиченными JSON-схемами
(docs/contracts, T0.7), Decimal уходит строкой.

Строковые литералы (description/examples) — на английском: RUF001 шумит
на смешении кириллицы и латиницы внутри одной строки.
"""

from datetime import datetime

from pydantic import BaseModel, Field

from src.domain.market.models import Candle, Instrument, OrderBook, PublicTrade, Ticker
from src.schemas.common import MarketDataEnvelope


class InstrumentsResponse(BaseModel):
    """Metadata of every tracked pair (time/freshness fields not applicable)."""

    environment: str = Field(
        description="Platform trading environment.",
        examples=["paper"],
    )
    received_at: datetime = Field(
        description="When the platform composed the response (UTC).",
        examples=["2026-11-06T12:00:00.150000+00:00"],
    )
    instruments: list[Instrument] = Field(
        description="Metadata of every tracked instrument.",
    )


class TickerResponse(MarketDataEnvelope):
    """Нормализованный тикер пары."""

    ticker: Ticker = Field(
        description="Latest known ticker of the pair.",
    )


class CandlesResponse(MarketDataEnvelope):
    """Свечи из БД (история без догрузки в T1.7 — backfill отдельной командой)."""

    interval: str = Field(
        description="Candle interval in Bybit notation.",
        examples=["1"],
    )
    candles: list[Candle] = Field(
        description="Candles ordered by open_time ascending.",
    )


class OrderBookResponse(MarketDataEnvelope):
    """Текущая валидная копия стакана."""

    orderbook: OrderBook = Field(
        description="Order book snapshot trimmed to at most `depth` levels.",
    )


class TradesResponse(MarketDataEnvelope):
    """Последние публичные сделки (не архив)."""

    trades: list[PublicTrade] = Field(
        description="Trades from newest to oldest.",
    )


class ExchangeStatusResponse(BaseModel):
    """Сводный статус платформы: окружение, зависимости, торговый режим."""

    environment: str = Field(
        description="Platform trading environment.",
        examples=["paper"],
    )
    trading_enabled: bool = Field(
        description="True in key-backed modes (demo/testnet/live); paper is read-only.",
        examples=[False],
    )
    database: str = Field(
        description="PostgreSQL availability.",
        examples=["ok"],
    )
    rest: str = Field(
        description="Public Bybit REST availability.",
        examples=["ok"],
    )
    rest_latency_ms: float | None = Field(
        default=None,
        description="Latency of a live REST call (first symbol ticker), ms.",
        examples=[120.5],
    )
    stream: str = Field(
        description="Market worker stream freshness from the latest candles in the DB.",
        examples=["live"],
    )
    source_time: datetime | None = Field(
        default=None,
        description="Time of the latest stream data (UTC); None when absent.",
        examples=["2026-11-06T12:00:00+00:00"],
    )
    received_at: datetime = Field(
        description="When the status was composed (UTC).",
        examples=["2026-11-06T12:00:00.150000+00:00"],
    )
    is_stale: bool = Field(
        description="True when the data stream is not live (stream != live).",
        examples=[False],
    )
