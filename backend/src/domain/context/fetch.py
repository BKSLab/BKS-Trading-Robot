"""Raw fetch results shared by adapters and ingestion; no normalization here."""

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any


@dataclass(frozen=True)
class FetchedDocument:
    """Полностью полученный bounded ответ; обрыв не считается успешным."""

    url: str
    body: bytes
    status_code: int
    fetched_at: datetime
    etag: str | None = None
    last_modified: str | None = None


@dataclass(frozen=True)
class RawSourceItem:
    """Непроверенные поля источника до нормализации T4.5."""

    source_url: str
    external_id: str | None = None
    title: str | None = None
    description: str | None = None
    data: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class FetchBatch:
    """Элементы и HTTP metadata, без записи в БД или запуска jobs."""

    document: FetchedDocument
    items: tuple[RawSourceItem, ...] = ()
    partial: bool = False

    @property
    def not_modified(self) -> bool:
        """304 сохраняет прежнее содержимое источника."""
        return self.document.status_code == 304
