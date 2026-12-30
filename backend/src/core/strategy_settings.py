"""Opt-in DEMO observation of the additional deterministic strategies."""

from decimal import Decimal
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from src.core.scalping_settings import ScalpSettings
from src.domain.scalp_replay import canonical, digest
from src.domain.strategies.candles import CandleParameters
from src.domain.strategies.contracts import STRATEGY_IDS, StrategyId
from src.domain.strategies.orderbook_imbalance import OrderbookParameters


class StrategyMarketOverrides(BaseModel):
    """Optional strategy universe and liquidity limits for one configured pair."""

    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=False)

    active: tuple[StrategyId, ...] | None = None
    observe_legacy: bool | None = None
    max_spread_bps: Decimal | None = Field(default=None, gt=0, le=100)
    min_trade_notional_5s: Decimal | None = Field(default=None, gt=0)


class StrategyResearchSettings(BaseSettings):
    """Set parameters independently while keeping new strategies in observation mode."""

    model_config = SettingsConfigDict(
        env_prefix="STRATEGIES_", env_nested_delimiter="__", env_file=".env", extra="ignore"
    )

    enabled: bool = False
    observe_legacy: bool = True
    active: tuple[StrategyId, ...] = STRATEGY_IDS
    shadow_all_pairs: bool = True
    selector_enabled: bool = False
    selector_interval_seconds: int = Field(default=600, ge=300, le=900)
    selector_max_calls_per_day: int = Field(default=12, ge=1, le=288)
    max_book_age_ms: int = Field(default=3000, ge=100, le=10000)
    reference_max_age_seconds: int = Field(default=75, ge=60, le=300)
    max_spread_bps: Decimal = Field(default=Decimal(8), gt=0, le=100, allow_inf_nan=False)
    slippage_bps_per_side: Decimal = Field(default=Decimal(1), ge=0, le=100, allow_inf_nan=False)
    min_net_bps: Decimal = Field(default=Decimal(8), ge=0, le=100, allow_inf_nan=False)
    lookback_1m: int = Field(default=260, ge=243, le=500)
    lookback_5m: int = Field(default=110, ge=100, le=500)
    microstructure_interval_ms: int = Field(default=1000, ge=200, le=2000)
    replay_directory: Path | None = None
    markets: dict[str, StrategyMarketOverrides] = Field(default_factory=dict)
    candle: CandleParameters = Field(default_factory=CandleParameters)
    orderbook: OrderbookParameters = Field(default_factory=OrderbookParameters)

    @model_validator(mode="after")
    def check_active(self) -> "StrategyResearchSettings":
        if not self.active or len(self.active) != len(set(self.active)):
            raise ValueError("Research strategies must be unique and nonempty.")
        if any(
            row.active is not None
            and (
                not set(row.active).issubset(self.active) or len(row.active) != len(set(row.active))
            )
            for row in self.markets.values()
        ):
            raise ValueError(
                "Pair strategy overrides must be unique subsets of the active registry."
            )
        if self.enabled and not self.shadow_all_pairs and not self.selector_enabled:
            raise ValueError("Selective shadow requires the strategy selector.")
        if self.candle.trade_window_seconds > 300:
            raise ValueError("Strategy tape retention cannot exceed five minutes.")
        if "vwap_reversion" in self.active and self.lookback_1m < self.candle.rolling_vwap_bars + 2:
            raise ValueError("Minute history must cover VWAP and its two preceding values.")
        return self

    def for_symbol(self, symbol: str) -> "StrategyResearchSettings":
        """Project effective pair settings from the frozen global configuration."""
        override = self.markets.get(symbol)
        if override is None:
            return self
        book = self.orderbook
        if override.min_trade_notional_5s is not None:
            book = book.model_copy(update={"min_trade_notional_5s": override.min_trade_notional_5s})
        return self.model_copy(
            update={
                "active": self.active if override.active is None else override.active,
                "observe_legacy": self.observe_legacy
                if override.observe_legacy is None
                else override.observe_legacy,
                "max_spread_bps": override.max_spread_bps or self.max_spread_bps,
                "orderbook": book,
            }
        )


def strategy_configuration_hash(
    policy: StrategyResearchSettings, legacy: ScalpSettings, notional: Decimal
) -> str:
    """Version the effective rules independently of where replay is written."""
    return digest(
        canonical(
            {
                "policy": policy.model_dump(mode="json", exclude={"replay_directory"}),
                "legacy": legacy.model_dump(mode="json"),
                "legacy_notional": str(notional),
            }
        )
    )
