"""Роутер `/api/v1/market` — инструменты, тикер, свечи, стакан, сделки (T1.7).

Роутеры тонкие: вся логика (источники, свежесть, метаданные) — в
`MarketQueryService`/`InstrumentService`; доменные ошибки (например 404 для
неотслеживаемого символа) мапятся в HTTP в `main.py` через AppError handler.
"""

import logging
from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, Path, Query, status

from src.core.clock import system_utc_now
from src.core.settings import get_settings
from src.dependencies.auth import require_admin
from src.dependencies.services import (
    InstrumentServiceDep,
    MarketQueryServiceDep,
)
from src.schemas.market import (
    CandlesResponse,
    InstrumentsResponse,
    OrderBookResponse,
    TickerResponse,
    TradesResponse,
)

logger = logging.getLogger(__name__)

router = APIRouter(
    prefix="/api/v1/market",
    tags=["market"],
    dependencies=[Depends(require_admin)],
    responses={401: {"description": "Administrator session required."}},
)

SymbolPath = Annotated[str, Path(description="Торговая пара, напр. BTCUSDT.", examples=["BTCUSDT"])]


@router.get(
    "/instruments",
    response_model=InstrumentsResponse,
    summary="Метаданные торгуемых пар",
    description="Фильтры (tickSize, lotSize), точности и статус каждой отслеживаемой пары.",
    response_description="Список метаданных инструментов.",
    operation_id="listMarketInstruments",
    responses={
        status.HTTP_502_BAD_GATEWAY: {
            "description": "Биржевой API недоступен.",
            "content": {"application/json": {"example": {"detail": "Bybit transport error."}}},
        },
    },
)
async def list_instruments(
    service: InstrumentServiceDep,
) -> InstrumentsResponse:
    """Вернуть метаданные всех отслеживаемых инструментов."""
    logger.info("🚀 Запрос GET /api/v1/market/instruments")
    instruments = await service.get_all()
    logger.info("✅ GET /api/v1/market/instruments: %s инструментов", len(instruments))
    return InstrumentsResponse(
        environment=get_settings().bybit.trading_mode.value,
        received_at=system_utc_now(),
        instruments=instruments,
    )


@router.get(
    "/{symbol}/ticker",
    response_model=TickerResponse,
    summary="Нормализованный тикер пары",
    description=(
        "Нормализованный тикер пары: живой запрос к биржевому API, в ответе — метаданные свежести."
    ),
    response_description="Тикер и метаданные ответа.",
    operation_id="getMarketTicker",
    responses={
        status.HTTP_404_NOT_FOUND: {
            "description": "Символ не отслеживается платформой.",
            "content": {
                "application/json": {
                    "example": {"detail": "Symbol XXXUSDT is not tracked by the platform."}
                }
            },
        },
        status.HTTP_502_BAD_GATEWAY: {
            "description": "Биржевой API недоступен.",
            "content": {"application/json": {"example": {"detail": "Bybit transport error."}}},
        },
    },
)
async def get_ticker(
    symbol: SymbolPath,
    service: MarketQueryServiceDep,
) -> TickerResponse:
    """Вернуть последний тикер пары."""
    logger.info("🚀 Запрос GET /api/v1/market/%s/ticker", symbol)
    view = await service.get_ticker(symbol)
    logger.info("✅ GET /api/v1/market/%s/ticker", symbol)
    return TickerResponse(
        source_time=view.source_time,
        received_at=view.received_at,
        is_stale=view.is_stale,
        environment=view.environment,
        ticker=view.ticker,
    )


@router.get(
    "/{symbol}/candles",
    response_model=CandlesResponse,
    summary="Свечи пары из БД",
    description=(
        "Исторические свечи из PostgreSQL (T1.5). Без явного окна — последние "
        "`limit` свечей до now; догрузка истории — отдельной backfill-командой."
    ),
    response_description="Свечи по возрастанию open_time и метаданные ответа.",
    operation_id="getMarketCandles",
    responses={
        status.HTTP_404_NOT_FOUND: {
            "description": "Символ не отслеживается платформой.",
            "content": {
                "application/json": {
                    "example": {"detail": "Symbol XXXUSDT is not tracked by the platform."}
                }
            },
        },
        status.HTTP_422_UNPROCESSABLE_ENTITY: {
            "description": "Неизвестный интервал Bybit.",
            "content": {
                "application/json": {"example": {"detail": "Unknown Bybit kline interval: 'X'."}}
            },
        },
    },
)
async def get_candles(
    symbol: SymbolPath,
    service: MarketQueryServiceDep,
    interval: Annotated[
        str,
        Query(description="Интервал свечи в нотации биржи (1, 5, 60, D, ...).", examples=["1"]),
    ] = "1",
    limit: Annotated[
        int,
        Query(description="Максимум свечей в ответе.", ge=1, le=1000, examples=[200]),
    ] = 200,
    start: Annotated[
        datetime | None,
        Query(description="Начало окна (UTC); без него — last limit candles."),
    ] = None,
    end: Annotated[
        datetime | None,
        Query(description="Конец окна (UTC); по умолчанию — now."),
    ] = None,
) -> CandlesResponse:
    """Вернуть свечи пары за окно [start, end)."""
    logger.info(
        "🚀 Запрос GET /api/v1/market/%s/candles (interval=%s, limit=%s)",
        symbol,
        interval,
        limit,
    )
    view = await service.get_candles(symbol, interval, start=start, end=end, limit=limit)
    logger.info(
        "✅ GET /api/v1/market/%s/candles: %s свечей (stale=%s)",
        symbol,
        len(view.candles),
        view.is_stale,
    )
    return CandlesResponse(
        source_time=view.source_time,
        received_at=view.received_at,
        is_stale=view.is_stale,
        environment=view.environment,
        interval=view.interval,
        candles=view.candles,
    )


@router.get(
    "/{symbol}/orderbook",
    response_model=OrderBookResponse,
    summary="Текущая копия стакана",
    description="Живой снапшот стакана от биржи, глубина — до `depth` уровней.",
    response_description="Снимок стакана и метаданные ответа.",
    operation_id="getMarketOrderBook",
    responses={
        status.HTTP_404_NOT_FOUND: {
            "description": "Символ не отслеживается платформой.",
            "content": {
                "application/json": {
                    "example": {"detail": "Symbol XXXUSDT is not tracked by the platform."}
                }
            },
        },
        status.HTTP_502_BAD_GATEWAY: {
            "description": "Биржевой API недоступен.",
            "content": {"application/json": {"example": {"detail": "Bybit transport error."}}},
        },
    },
)
async def get_orderbook(
    symbol: SymbolPath,
    service: MarketQueryServiceDep,
    depth: Annotated[
        int,
        Query(description="Глубина стакана (уровней).", ge=1, le=50, examples=[50]),
    ] = 50,
) -> OrderBookResponse:
    """Вернуть текущий снимок стакана пары."""
    logger.info("🚀 Запрос GET /api/v1/market/%s/orderbook (depth=%s)", symbol, depth)
    view = await service.get_orderbook(symbol, depth=depth)
    logger.info("✅ GET /api/v1/market/%s/orderbook", symbol)
    return OrderBookResponse(
        source_time=view.source_time,
        received_at=view.received_at,
        is_stale=view.is_stale,
        environment=view.environment,
        orderbook=view.orderbook,
    )


@router.get(
    "/{symbol}/trades",
    response_model=TradesResponse,
    summary="Последние публичные сделки",
    description="Последние сделки от биржи; это не исторический архив.",
    response_description="Сделки от новых к старым и метаданные ответа.",
    operation_id="getMarketTrades",
    responses={
        status.HTTP_404_NOT_FOUND: {
            "description": "Символ не отслеживается платформой.",
            "content": {
                "application/json": {
                    "example": {"detail": "Symbol XXXUSDT is not tracked by the platform."}
                }
            },
        },
        status.HTTP_502_BAD_GATEWAY: {
            "description": "Биржевой API недоступен.",
            "content": {"application/json": {"example": {"detail": "Bybit transport error."}}},
        },
    },
)
async def get_trades(
    symbol: SymbolPath,
    service: MarketQueryServiceDep,
    limit: Annotated[
        int,
        Query(description="Максимум сделок в ответе.", ge=1, le=200, examples=[60]),
    ] = 60,
) -> TradesResponse:
    """Вернуть последние публичные сделки пары."""
    logger.info("🚀 Запрос GET /api/v1/market/%s/trades (limit=%s)", symbol, limit)
    view = await service.get_trades(symbol, limit=limit)
    logger.info("✅ GET /api/v1/market/%s/trades: %s сделок", symbol, len(view.trades))
    return TradesResponse(
        source_time=view.source_time,
        received_at=view.received_at,
        is_stale=view.is_stale,
        environment=view.environment,
        trades=view.trades,
    )
