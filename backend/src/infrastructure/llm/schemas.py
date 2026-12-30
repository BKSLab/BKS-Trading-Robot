"""Bounded, closed schemas for each independently versioned prompt."""

from typing import Annotated, Literal

from pydantic import Field

from src.domain.common import UtcDatetime
from src.domain.llm import EvidenceId, LlmModel, LlmSymbol

ShortText = Annotated[str, Field(min_length=1, max_length=160, strict=True)]
SummaryText = Annotated[str, Field(min_length=1, max_length=400, strict=True)]


class EvidenceResponse(LlmModel):
    as_of: UtcDatetime
    valid_until: UtcDatetime
    evidence_ids: list[EvidenceId] = Field(max_length=200)
    limitations: list[ShortText] = Field(max_length=3)


class ExtractedNewsItem(LlmModel):
    title: str = Field(min_length=1, max_length=100, strict=True)
    summary: ShortText
    evidence_ids: list[EvidenceId] = Field(min_length=1, max_length=5)
    assets: list[Literal["BTC", "ETH"]] = Field(max_length=2)
    sentiment: Literal["positive", "negative", "mixed", "neutral"]


class NewsExtractOutput(EvidenceResponse):
    items: list[ExtractedNewsItem] = Field(max_length=3)


class NewsMatch(LlmModel):
    evidence_ids: list[EvidenceId] = Field(min_length=1, max_length=5)
    symbol: LlmSymbol
    relevance: float = Field(ge=0, le=1, strict=True)
    reason: ShortText


class NewsMatchOutput(EvidenceResponse):
    matches: list[NewsMatch] = Field(max_length=3)


class NewsSummaryOutput(EvidenceResponse):
    summary: SummaryText


class SituationOutput(EvidenceResponse):
    summary: SummaryText
    market_bias: Literal["bullish", "bearish", "neutral", "uncertain"]
    confidence: float = Field(ge=0, le=1, strict=True)
    risks: list[ShortText] = Field(max_length=3)


class ExplanationOutput(EvidenceResponse):
    summary: SummaryText
