"""Authenticated account performance response."""

from src.domain.portfolio import PortfolioSummary
from src.domain.trade_details import TradeDetail
from src.schemas.common import MarketDataEnvelope


class PortfolioSummaryResponse(MarketDataEnvelope, PortfolioSummary):
    """USDT valuations and explicitly journal-based closed-cycle statistics."""


class TradeDetailResponse(MarketDataEnvelope, TradeDetail):
    """Complete per-cycle execution references and explicit confirmation completeness."""
