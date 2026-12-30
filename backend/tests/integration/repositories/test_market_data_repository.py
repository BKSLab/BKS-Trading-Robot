"""Integration tests for market data repositories on real PostgreSQL.

Схема создаётся conftest-фикстурой db_engine через Base.metadata.create_all;
дедупликация и retention проверяются на настоящем Postgres (ON CONFLICT,
rowcount) — SQLite тут был бы ложным зелёным.
"""

from datetime import UTC, datetime, timedelta
from decimal import Decimal

from src.domain.market.models import Candle, OrderBookMetrics
from src.infrastructure.persistence.repositories.market_data import (
    CandleRepository,
    OrderBookMetricsRepository,
)
from src.services.ports.market_data import (
    CandleRepository as CandleRepositoryPort,
)
from src.services.ports.market_data import (
    OrderBookMetricsRepository as MetricsRepositoryPort,
)

_T0 = datetime(2026, 11, 1, tzinfo=UTC)


def _candle(open_offset_ms: int, *, close: Decimal = Decimal("2")) -> Candle:
    return Candle(
        symbol="BTCUSDT",
        interval="1",
        open_time=_T0 + timedelta(milliseconds=open_offset_ms),
        open=Decimal("1"),
        high=Decimal("3"),
        low=Decimal("1"),
        close=close,
        volume=Decimal("10"),
        turnover=Decimal("20"),
        is_closed=True,
    )


async def test_repository_implements_market_data_ports(db_session) -> None:
    """Структурная проверка: реализации удовлетворяют портам из services/ports."""
    assert isinstance(CandleRepository(db_session), CandleRepositoryPort)
    assert isinstance(OrderBookMetricsRepository(db_session), MetricsRepositoryPort)


async def test_save_candles_twice_creates_no_duplicates(db_session) -> None:
    repository = CandleRepository(db_session)
    first = [_candle(0), _candle(60_000)]
    second = [_candle(60_000, close=Decimal("5")), _candle(120_000)]

    await repository.save_candles(first)
    await repository.save_candles(second)

    loaded = await repository.get_candles("BTCUSDT", "1", _T0, _T0 + timedelta(minutes=3))
    assert len(loaded) == 3
    # Повторно сохранённая свеча обновилась, а не продублировалась.
    updated = [c for c in loaded if c.open_time == _T0 + timedelta(minutes=1)]
    assert len(updated) == 1
    assert updated[0].close == Decimal("5")


async def test_get_latest_open_time_returns_none_when_empty(db_session) -> None:
    repository = CandleRepository(db_session)

    assert await repository.get_latest_open_time("BTCUSDT", "1") is None
    await repository.save_candles([_candle(0), _candle(60_000)])

    assert await repository.get_latest_open_time("BTCUSDT", "1") == _T0 + timedelta(minutes=1)


async def test_metrics_retention_delete_older_than(db_session) -> None:
    repository = OrderBookMetricsRepository(db_session)
    old = OrderBookMetrics(
        symbol="BTCUSDT",
        received_at=_T0,
        best_bid_price=Decimal("99"),
        best_ask_price=Decimal("101"),
        mid_price=Decimal("100"),
        spread_bps=Decimal("200"),
        imbalance=Decimal("0.5"),
        update_id=100,
    )
    fresh = OrderBookMetrics(
        symbol="BTCUSDT",
        received_at=_T0 + timedelta(days=10),
        best_bid_price=Decimal("98"),
        best_ask_price=Decimal("102"),
        mid_price=Decimal("100"),
        spread_bps=Decimal("400"),
        imbalance=None,
        update_id=200,
    )
    await repository.save_metrics([old, fresh])

    deleted = await repository.delete_older_than(_T0 + timedelta(days=7))

    assert deleted == 1
