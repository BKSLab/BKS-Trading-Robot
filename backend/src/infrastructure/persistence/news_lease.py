"""Отдельный session-level PostgreSQL lease процесса новостного scheduler."""

from src.infrastructure.persistence.runtime_lease import RuntimeLease


class NewsSchedulerLease(RuntimeLease):
    """Повторно использовать cleanup lease с независимым от trading ключом."""

    LOCK_ID = 0x424B534E45575331
