"""Response-схемы streaming-эндпоинтов (T1.8/T1.9).

Строковые литералы (description/examples) — на английском: RUF001 шумит
на смешении кириллицы и латиницы внутри одной строки.
"""

from datetime import datetime

from pydantic import BaseModel, Field


class StreamMetricsResponse(BaseModel):
    """M1 stream metrics (spec §10): connection, message lag, book staleness.

    Observed in the backend process from the worker -> backend relay, so the
    message age includes bridge latency — the lag actually visible to UI.
    """

    received_at: datetime = Field(
        description="When the metrics snapshot was composed (UTC).",
        examples=["2026-11-06T12:00:00.150000+00:00"],
    )
    bybit_ws_connected: int | None = Field(
        default=None,
        description="1 while the public Bybit WS is connected, 0 otherwise; "
        "None when no system.status has been observed yet.",
        examples=[1],
    )
    bybit_ws_last_message_age_seconds: float | None = Field(
        default=None,
        description="Age of the latest observed market event (any channel), seconds; "
        "None before the first event.",
        examples=[0.42],
    )
    market_orderbook_stale: dict[str, int] = Field(
        default_factory=dict,
        description="Per tracked symbol: 1 while the order book must be treated "
        "as stale (WS down, no snapshot yet, or updates silent beyond the threshold).",
        examples=[{"BTCUSDT": 0, "ETHUSDT": 1}],
    )
