"""Transport-схемы ответов API (T1.7): обязательные метаданные ответов.

По spec §6 каждый ответ собственного API содержит `source_time`,
`received_at`, `is_stale`, `environment` — где применимо. Envelope-миксин
наследуется response-схемами рыночных эндпоинтов; данные, которых у
backend-процесса нет, остаются пустыми с is_stale=true (ADR-0004), а не
имитируются.

Строковые литералы (description/examples) — на английском: RUF001 шумит
на смешении кириллицы и латиницы внутри одной строки.
"""

from datetime import datetime

from pydantic import BaseModel, Field


class MarketDataEnvelope(BaseModel):
    """Обязательные метаданные рыночного ответа (spec §6)."""

    source_time: datetime | None = Field(
        default=None,
        description="Data time at the source (UTC); None when the source gave none.",
        examples=["2026-11-06T12:00:00+00:00"],
    )
    received_at: datetime = Field(
        description="When the platform received/read the data (UTC).",
        examples=["2026-11-06T12:00:00.150000+00:00"],
    )
    is_stale: bool = Field(
        description="True when data is older than the freshness threshold or absent.",
        examples=[False],
    )
    environment: str = Field(
        description="Platform trading environment (mode from settings).",
        examples=["paper"],
    )
