"""Explicit numerical hypotheses for the bounded DEMO scalp baseline."""

from decimal import Decimal

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class ScalpSettings(BaseSettings):
    """Signal thresholds only; exchange permissions remain in application policy."""

    model_config = SettingsConfigDict(
        env_prefix="SCALP_", env_file=".env", extra="ignore", hide_input_in_errors=True
    )

    ttl_seconds: int = Field(default=10, ge=1, le=60)
    max_book_age_seconds: int = Field(default=3, ge=1, le=30)
    max_candle_age_seconds: int = Field(default=75, ge=1, le=300)
    flow_window_seconds: int = Field(default=30, ge=1, le=300)
    min_flow_trades: int = Field(default=5, ge=5, le=10000)
    flow_buy_ratio: Decimal = Field(
        default=Decimal("0.55"), ge=Decimal("0.5"), le=1, allow_inf_nan=False
    )
    max_spread_bps: Decimal = Field(default=Decimal("3"), gt=0, le=100, allow_inf_nan=False)
    min_book_imbalance: Decimal = Field(default=Decimal("-0.2"), ge=-1, le=1, allow_inf_nan=False)
    min_depth_multiple: Decimal = Field(default=Decimal("10"), ge=1, allow_inf_nan=False)
    impulse_breakout_bars: int = Field(default=5, ge=2, le=5)
    impulse_volume_multiple: Decimal = Field(default=Decimal("1.5"), ge=1, allow_inf_nan=False)
    rebound_volume_multiple: Decimal = Field(default=Decimal("1.2"), ge=1, allow_inf_nan=False)
    rebound_decline_bps: Decimal = Field(default=Decimal("30"), gt=0, le=1000, allow_inf_nan=False)
    tp_min_bps: Decimal = Field(default=Decimal("35"), gt=0, le=1000, allow_inf_nan=False)
    tp_max_bps: Decimal = Field(default=Decimal("80"), gt=0, le=1000, allow_inf_nan=False)
    sl_min_bps: Decimal = Field(default=Decimal("15"), gt=0, le=1000, allow_inf_nan=False)
    sl_max_bps: Decimal = Field(default=Decimal("40"), gt=0, le=1000, allow_inf_nan=False)
    max_atr_bps: Decimal = Field(default=Decimal("40"), gt=0, le=1000, allow_inf_nan=False)
    entry_slippage_bps: Decimal = Field(default=Decimal("1"), ge=0, le=100, allow_inf_nan=False)
    exit_slippage_bps: Decimal = Field(default=Decimal("1"), ge=0, le=100, allow_inf_nan=False)
    min_net_target_bps: Decimal = Field(default=Decimal("8"), gt=0, le=1000, allow_inf_nan=False)

    @model_validator(mode="after")
    def validate_bounds(self) -> "ScalpSettings":
        if self.tp_min_bps > self.tp_max_bps or self.sl_min_bps > self.sl_max_bps:
            raise ValueError("Scalp minimum distances must not exceed their maximums.")
        if self.tp_max_bps <= self.sl_max_bps:
            raise ValueError("Scalp target maximum must exceed the stop maximum.")
        if self.max_atr_bps > self.sl_max_bps:
            raise ValueError("ATR admission must not exceed the uncapped stop maximum.")
        if self.ttl_seconds > self.max_candle_age_seconds:
            raise ValueError("Signal TTL must not exceed the permitted candle age.")
        return self
