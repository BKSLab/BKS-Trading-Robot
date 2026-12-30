"""Historical REST candles become usable only when their complete interval is in the past."""

from datetime import UTC, datetime, timedelta

from src.domain.market.models import Candle
from src.services.llm_context import closed_minute_history


def test_rest_without_confirm_keeps_only_completed_minute_periods():
    boundary = datetime(2026, 11, 8, 19, 15, tzinfo=UTC)
    previous = Candle(
        symbol="ETHUSDT", interval="1", open_time=boundary - timedelta(minutes=1),
        open="2200", high="2201", low="2199", close="2200.5", volume="10", is_closed=False,
    )
    current = previous.model_copy(update={"open_time": boundary})
    future = previous.model_copy(update={"open_time": boundary + timedelta(minutes=1)})
    other_interval = previous.model_copy(update={"interval": "5"})
    result = closed_minute_history([previous, current, future, other_interval], boundary)
    assert len(result) == 1 and result[0].is_closed
    assert result[0].open_time == previous.open_time and result[0].close == previous.close
    assert previous.is_closed is False
