"""DEMO native-stop outcomes; permission to close depends on confirmed facts."""

from dataclasses import dataclass
from decimal import Decimal


@dataclass(frozen=True)
class NativeStopExitDecision:
    can_place_exit: bool
    remaining_qty: Decimal
    entry_qty: Decimal
    stop_exited_qty: Decimal
    stop_order_link_id: str
    stop_order_id: str | None
    detail: str
