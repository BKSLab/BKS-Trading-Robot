"""Versioned, bounded paper-account snapshots; Decimal values stay JSON strings."""

import hashlib
import json
from decimal import Decimal
from typing import Annotated, Any, Literal

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, PlainSerializer

from src.domain.common import UtcDatetime
from src.domain.market.models import Instrument
from src.domain.trading.enums import InternalOrderStatus
from src.domain.trading.models import Fill, SpotOrderRequest, SubmissionAck
from src.exceptions import InfrastructureError

PAPER_STATE_VERSION: Literal[1] = 1
MAX_PAPER_SNAPSHOT_BYTES = 8 * 1024 * 1024


class PaperStateUnavailableError(InfrastructureError):
    """Account continuity is uncertain; commands and account reads are blocked."""

    status_code = 503


def _wire_decimal(value: Any) -> Decimal:
    if not isinstance(value, str | Decimal) or len(str(value)) > 128:
        raise ValueError("Paper snapshot decimals must be bounded strings.")
    amount = Decimal(value)
    if not amount.is_finite() or abs(amount.adjusted()) > 100:
        raise ValueError("Paper snapshot decimal is not finite or exceeds bounds.")
    return amount


StateDecimal = Annotated[
    Decimal,
    BeforeValidator(_wire_decimal),
    PlainSerializer(str, return_type=str, when_used="json"),
    Field(ge=0),
]


class _StateModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class PaperConfigState(_StateModel):
    maker_fee_rate: StateDecimal
    taker_fee_rate: StateDecimal
    max_data_age_microseconds: int = Field(gt=0)
    candle_participation: StateDecimal
    candle_interval: str = Field(max_length=8)


class PaperLevelState(_StateModel):
    price: StateDecimal = Field(gt=0)
    qty: StateDecimal
    remaining: StateDecimal


class PaperBookState(_StateModel):
    update_id: int | None
    sequence: int | None
    unversioned_received_at: UtcDatetime | None
    bids: list[PaperLevelState] = Field(max_length=1000)
    asks: list[PaperLevelState] = Field(max_length=1000)


class PaperCandleState(_StateModel):
    open_time: UtcDatetime
    remaining: StateDecimal


class PaperOrderState(_StateModel):
    ordinal: int = Field(gt=0)
    request: SpotOrderRequest
    original_request: SpotOrderRequest
    acknowledgment: SubmissionAck
    status: InternalOrderStatus
    filled_qty: StateDecimal
    avg_fill_price: StateDecimal | None
    created_at: UtcDatetime
    updated_at: UtcDatetime
    terms_active_at: UtcDatetime
    reserved_asset: str | None = Field(max_length=64)
    reserved: StateDecimal


class PaperSnapshot(_StateModel):
    schema_version: Literal[1]
    config: PaperConfigState
    instruments: list[Instrument] = Field(min_length=1, max_length=100)
    free: dict[str, StateDecimal] = Field(max_length=200)
    orders: list[PaperOrderState] = Field(max_length=100000)
    fills: list[Fill] = Field(max_length=100000)
    events: list[dict[str, Any]] = Field(max_length=100000)
    books: dict[str, PaperBookState] = Field(max_length=100)
    candles: dict[str, PaperCandleState] = Field(max_length=100)
    event_sequence: int = Field(ge=0)


def snapshot_digest(snapshot: dict[str, Any]) -> str:
    """Validate a bounded JSON tree and hash a canonical, order-independent form.

    Raises:
        PaperStateUnavailableError: State contains floats, oversized metadata or
            non-JSON values; no database write or restore may use that state.
    """
    nodes = 0

    def validate(value: Any, depth: int = 0) -> None:
        nonlocal nodes
        nodes += 1
        if depth > 24 or nodes > 500000:
            raise PaperStateUnavailableError("Paper snapshot exceeds structural limits.")
        if isinstance(value, dict):
            for key, item in value.items():
                if not isinstance(key, str) or len(key) > 256:
                    raise PaperStateUnavailableError("Invalid paper snapshot metadata.")
                validate(item, depth + 1)
        elif isinstance(value, list):
            for item in value:
                validate(item, depth + 1)
        elif isinstance(value, str):
            if len(value) > 4096:
                raise PaperStateUnavailableError("Paper snapshot string exceeds limits.")
        elif value is not None and type(value) not in (bool, int):
            raise PaperStateUnavailableError("Paper snapshot must use exact JSON values.")
        elif isinstance(value, int) and value.bit_length() > 64:
            raise PaperStateUnavailableError("Paper snapshot integer exceeds limits.")

    validate(snapshot)
    encoded = json.dumps(snapshot, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    if len(encoded) > MAX_PAPER_SNAPSHOT_BYTES:
        raise PaperStateUnavailableError("Paper snapshot storage limit reached.")
    return hashlib.sha256(encoded).hexdigest()
