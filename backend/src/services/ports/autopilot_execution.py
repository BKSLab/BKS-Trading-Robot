"""Execution boundary of the DEMO scheduler; concrete clients stay in composition."""

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal, Protocol

from src.core.autopilot_settings import AutopilotSettings
from src.domain.autopilot import AutopilotIteration
from src.domain.llm import LlmRun
from src.domain.trading.models import OrderIntent, SpotOrderRequest


@dataclass(frozen=True)
class AutopilotObservation:
    status: Literal["waiting", "completed", "skipped", "intervention"]
    cycle_id: str | None = None
    reason: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)


class AutopilotExecution(Protocol):
    environment: str

    async def verify_owner(self) -> bool: ...

    async def prepare_start(self) -> None: ...

    async def pause_entries(self, paused: bool) -> None: ...

    async def entry_pause_reason(self) -> str | None: ...

    async def snapshot_id(self, symbol: str, now: datetime) -> int | None: ...

    async def entry_request(self, run: LlmRun) -> SpotOrderRequest: ...

    async def submit_entry(
        self, iteration: AutopilotIteration, *, allow_new: bool
    ) -> OrderIntent | None: ...

    async def observe(
        self, iteration: AutopilotIteration, policy: AutopilotSettings, *, stop_requested: bool
    ) -> AutopilotObservation: ...
