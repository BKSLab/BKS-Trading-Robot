"""Domain layer: entities, invariants and protocols.

Must not import FastAPI, SQLAlchemy, httpx or any infrastructure adapter —
this rule is enforced by tests/architecture/test_layers.py.
"""

from src.domain.common import UtcDatetime, ensure_utc

__all__ = ["UtcDatetime", "ensure_utc"]
