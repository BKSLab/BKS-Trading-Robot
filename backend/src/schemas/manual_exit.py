"""Explicit confirmed paper/demo close receipt, including per-cycle failures."""

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from src.schemas.common import MarketDataEnvelope


class ClosePositionsCommand(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    confirmed: Literal[True] = Field(
        description="Explicit confirmation for this paper/demo close command."
    )
    cycle_id: str | None = Field(
        default=None, min_length=1, max_length=128, description="Optional exact owned cycle."
    )


class ClosePositionItem(BaseModel):
    cycle_id: str
    intent_id: str
    status: str


class ClosePositionError(BaseModel):
    cycle_id: str
    intent_id: str | None = None
    reason: str


class ClosePositionsResponse(MarketDataEnvelope):
    mode: Literal["paper", "demo"] = "paper"
    items: list[ClosePositionItem]
    errors: list[ClosePositionError]
