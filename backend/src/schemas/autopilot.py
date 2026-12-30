"""Private control and execution trace of a bounded DEMO pilot."""

from typing import Any

from pydantic import BaseModel, Field

from src.domain.autopilot import AutopilotControl, AutopilotIteration
from src.domain.common import UtcDatetime


class AutopilotStatusResponse(BaseModel):
    configured: bool
    environment: str
    runtime_ready: bool
    supervision_active: bool
    selector_ready: bool | None = None
    policy: dict[str, Any]
    control: AutopilotControl | None
    iterations: list[AutopilotIteration] = Field(max_length=100)
    received_at: UtcDatetime
