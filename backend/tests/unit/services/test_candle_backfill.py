"""Unit tests for the candle backfill service (gateway/repository mocked)."""

from datetime import UTC, datetime
from decimal import Decimal
from unittest.mock import AsyncMock

import pytest
from src.domain.market.models import Candle
from src.exceptions import BackfillError
from src.services.candle_backfill import CandleBackfillService
from src.services.ports.bybit import BybitMarketGateway
from src.services.ports.market_data import CandleRepository

_START_MS = 1_700_000_000_000
_END_MS = 1_700_000_600_000


def _candle(open_ms: int) -> Candle:
    return Candle(
        symbol="BTCUSDT",
        interval="1",
        open_time=datetime.fromtimestamp(open_ms / 1000, tz=UTC),
        open=Decimal("1"),
        high=Decimal("2"),
        low=Decimal("1"),
        close=Decimal("2"),
        volume=Decimal("10"),
        turnover=Decimal("20"),
        is_closed=True,
    )


def _service() -> tuple[CandleBackfillService, AsyncMock, AsyncMock]:
    gateway = AsyncMock(spec=BybitMarketGateway)
    repository = AsyncMock(spec=CandleRepository)
    repository.get_latest_open_time.return_value = None
    service = CandleBackfillService(gateway, repository)
    return service, gateway, repository


async def test_backfill_symbol_saves_fetched_candles() -> None:
    service, gateway, repository = _service()
    candles = [_candle(_START_MS), _candle(_START_MS + 60_000)]
    gateway.candles.return_value = candles
    repository.save_candles.return_value = 2

    saved = await service.backfill_symbol("BTCUSDT", "1", _START_MS, _END_MS)

    assert saved == 2
    gateway.candles.assert_awaited_once_with("BTCUSDT", "1", _START_MS, _END_MS)
    repository.save_candles.assert_awaited_once_with(candles)


async def test_backfill_symbol_resumes_after_latest_saved_candle() -> None:
    service, gateway, repository = _service()
    latest = datetime.fromtimestamp((_START_MS + 60_000) / 1000, tz=UTC)
    repository.get_latest_open_time.return_value = latest
    gateway.candles.return_value = []

    await service.backfill_symbol("BTCUSDT", "1", _START_MS, _END_MS)

    # Старт сдвинут на один интервал после последней сохранённой свечи.
    gateway.candles.assert_awaited_once_with("BTCUSDT", "1", _START_MS + 120_000, _END_MS)


async def test_backfill_symbol_skips_when_history_already_covers_range() -> None:
    service, gateway, repository = _service()
    latest = datetime.fromtimestamp((_END_MS - 60_000) / 1000, tz=UTC)
    repository.get_latest_open_time.return_value = latest

    saved = await service.backfill_symbol("BTCUSDT", "1", _START_MS, _END_MS)

    assert saved == 0
    gateway.candles.assert_not_awaited()
    repository.save_candles.assert_not_awaited()


async def test_backfill_symbol_ignores_stored_history_when_resume_disabled() -> None:
    service, gateway, repository = _service()
    repository.get_latest_open_time.return_value = datetime.now(UTC)
    gateway.candles.return_value = []

    await service.backfill_symbol("BTCUSDT", "1", _START_MS, _END_MS, resume=False)

    gateway.candles.assert_awaited_once_with("BTCUSDT", "1", _START_MS, _END_MS)


async def test_backfill_symbol_rejects_empty_range() -> None:
    service, gateway, _ = _service()

    with pytest.raises(BackfillError):
        await service.backfill_symbol("BTCUSDT", "1", _END_MS, _START_MS)

    gateway.candles.assert_not_awaited()


async def test_backfill_symbols_continues_after_single_symbol_failure() -> None:
    service, gateway, repository = _service()
    gateway.candles.side_effect = [RuntimeError("bybit down"), [_candle(_START_MS)]]
    repository.save_candles.return_value = 1

    summary = await service.backfill_symbols(["BTCUSDT", "ETHUSDT"], "1", _START_MS, _END_MS)

    assert summary.saved == {"ETHUSDT": 1}
    assert "BTCUSDT" in summary.failures


async def test_backfill_symbols_raises_when_all_symbols_fail() -> None:
    service, gateway, _ = _service()
    gateway.candles.side_effect = RuntimeError("bybit down")

    with pytest.raises(BackfillError):
        await service.backfill_symbols(["BTCUSDT", "ETHUSDT"], "1", _START_MS, _END_MS)
