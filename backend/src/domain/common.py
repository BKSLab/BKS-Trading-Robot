"""Shared domain primitives: UTC-aware timestamps and wire-safe decimals.

All timestamps in the platform are timezone-aware UTC datetimes with
millisecond precision (Bybit works in UTC milliseconds; Python keeps
microseconds, which is a superset). Naive datetimes are rejected: a
timestamp without a zone is an ambiguity the platform does not allow.

All monetary values use `WireDecimal`: parsed as Decimal, serialized to a
JSON string (never a float) — the frontend contract requires string decimals.
"""

from datetime import UTC, datetime
from decimal import Decimal
from typing import Annotated, Literal

from pydantic import AfterValidator, PlainSerializer


def ensure_utc(value: datetime) -> datetime:
    """Reject naive datetimes and normalize aware ones to UTC."""
    if value.tzinfo is None:
        raise ValueError(
            "Naive datetime is not allowed: timestamps must carry an explicit timezone; "
            "use UTC (e.g. datetime.now(UTC))."
        )
    return value.astimezone(UTC)


UtcDatetime = Annotated[datetime, AfterValidator(ensure_utc)]

# Optional on existing contracts; execution adapters set their own environment.
TradingEnvironment = Literal["paper", "demo", "testnet", "live"]

WireDecimal = Annotated[
    Decimal,
    PlainSerializer(lambda value: str(value), return_type=str, when_used="json"),
]
