"""Bounded, explicitly enabled DEMO autopilot policy; no provider budgets here."""

from decimal import Decimal
from typing import Literal

from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from src.core.scalping_settings import ScalpSettings
from src.domain.autopilot import LEGACY_TRADE_SYMBOLS, AutopilotSymbol, HourStrategyMode


class AutopilotSettings(BaseSettings):
    """First-pilot limits are independent from LLM proposal and market freshness."""

    model_config = SettingsConfigDict(
        env_prefix="AUTOPILOT_", env_file=".env", extra="ignore", hide_input_in_errors=True
    )

    enabled: bool = False
    environment: Literal["demo"] = "demo"
    symbol: AutopilotSymbol = "ETHUSDT"
    symbols: tuple[AutopilotSymbol, ...] = Field(default=(), max_length=2)
    watch_symbols: tuple[AutopilotSymbol, ...] = Field(default=(), max_length=6)
    selection_mode: Literal["fixed", "llm"] = "fixed"
    rank_fallback_on_abstain: bool = False
    rank_by_recent_signals: bool = False
    hour_strategy_mode: HourStrategyMode = "selected"
    selection_review_seconds: int = Field(default=0, ge=0, le=1800)
    all_strategy_demo: bool = False
    eth_demo_15_enabled: bool = False
    strategy_config_hash: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    signal_mode: Literal["llm", "scalp_shadow", "scalp_demo"] = "llm"
    scalp: ScalpSettings = Field(default_factory=ScalpSettings)
    interval_seconds: int = Field(default=300, ge=1, le=86400)
    poll_seconds: float = Field(default=2, gt=0, le=60, allow_inf_nan=False)
    cooldown_seconds: int = Field(default=300, ge=0, le=86400)
    target_notional: Decimal = Field(default=Decimal("8"), gt=0, le=15, allow_inf_nan=False)
    max_entry_notional: Decimal = Field(default=Decimal("10"), gt=0, le=15, allow_inf_nan=False)
    max_positions: int = Field(default=1, ge=1, le=2)
    entry_timeout_seconds: int = Field(default=120, ge=1, le=300)
    max_hold_seconds: int = Field(default=1800, ge=1, le=3600)
    max_price_deviation_percent: Decimal = Field(
        default=Decimal("0.5"), gt=0, le=1, allow_inf_nan=False
    )
    max_completed_cycles: int = Field(default=1, ge=1, le=100)
    max_run_seconds: int = Field(default=3600, ge=1, le=86400)
    max_cycle_dust_quote: Decimal = Field(default=Decimal("0.10"), ge=0, le=1, allow_inf_nan=False)
    max_total_dust_quote: Decimal = Field(default=Decimal("0.50"), ge=0, le=5, allow_inf_nan=False)

    @field_validator("environment", mode="before")
    @classmethod
    def normalize_environment(cls, value: object) -> object:
        return value.strip().lower() if isinstance(value, str) else value

    @field_validator("symbol", mode="before")
    @classmethod
    def normalize_symbol(cls, value: object) -> object:
        return value.strip().upper() if isinstance(value, str) else value

    @field_validator("symbols", "watch_symbols", mode="before")
    @classmethod
    def normalize_symbols(cls, value: object) -> object:
        if isinstance(value, list | tuple):
            return tuple(item.strip().upper() if isinstance(item, str) else item for item in value)
        return value

    @property
    def trading_symbols(self) -> tuple[AutopilotSymbol, ...]:
        """An empty portfolio preserves the historical single-symbol policy."""
        return self.symbols or (self.symbol,)

    @property
    def cycles_per_symbol(self) -> int:
        return self.max_completed_cycles // len(self.trading_symbols)

    def for_symbol(self, symbol: str) -> "AutopilotSettings":
        if symbol not in self.trading_symbols and symbol not in self.watch_symbols:
            raise ValueError("Symbol is outside the frozen autopilot portfolio")
        return self.model_copy(update={"symbol": symbol})

    @model_validator(mode="after")
    def validate_policy(self) -> "AutopilotSettings":
        if len(set(self.symbols)) != len(self.symbols):
            raise ValueError("Autopilot symbols must be unique")
        if len(set(self.watch_symbols)) != len(self.watch_symbols):
            raise ValueError("Autopilot watch symbols must be unique")
        if self.selection_mode == "fixed" and any(
            symbol not in LEGACY_TRADE_SYMBOLS for symbol in self.trading_symbols
        ):
            raise ValueError("New pairs require hourly selection for trading")
        if self.selection_mode == "llm" and not self.watch_symbols:
            raise ValueError("Hourly LLM selection requires an explicit watch list")
        if self.rank_fallback_on_abstain and self.selection_mode != "llm":
            raise ValueError("Ranking fallback requires hourly LLM selection")
        if self.rank_by_recent_signals and self.selection_mode != "llm":
            raise ValueError("Recent signal ranking requires hourly LLM selection")
        if self.hour_strategy_mode == "both" and self.selection_mode != "llm":
            raise ValueError("Hourly strategy mode requires hourly LLM selection")
        if self.all_strategy_demo and (
            self.signal_mode != "scalp_demo" or self.selection_review_seconds != 1800
        ):
            raise ValueError("All strategies require scalp DEMO with half-hour reviews")
        if self.selection_review_seconds and (
            self.selection_review_seconds != 1800
            or self.selection_mode != "llm"
            or self.hour_strategy_mode != "selected"
            or (self.rank_fallback_on_abstain and not self.all_strategy_demo)
            or self.max_run_seconds not in ((3600, 7200) if self.all_strategy_demo else (3600,))
        ):
            raise ValueError("Half-hour reviews require the bounded model-selected strategy pilot")
        if (
            self.watch_symbols
            and self.selection_mode == "fixed"
            and not set(self.trading_symbols).issubset(self.watch_symbols)
        ):
            raise ValueError("The fixed trading portfolio must be in the watch list")
        if self.signal_mode == "llm" and (
            self.watch_symbols
            or self.selection_mode != "fixed"
            or any(symbol not in ("BTCUSDT", "ETHUSDT") for symbol in self.trading_symbols)
        ):
            raise ValueError("Legacy LLM analysis only supports BTCUSDT and ETHUSDT")
        symbol_capacity = (
            min(2, len(self.watch_symbols))
            if self.selection_mode == "llm"
            else len(self.trading_symbols)
        )
        if self.max_positions > symbol_capacity:
            raise ValueError("At most one position per configured symbol is permitted")
        if len(self.trading_symbols) > 1 and (
            self.signal_mode == "llm"
            or self.max_completed_cycles % len(self.trading_symbols)
            or self.max_completed_cycles < len(self.trading_symbols)
        ):
            raise ValueError("A scalp portfolio requires an equal positive cycle quota per symbol")
        if self.signal_mode == "llm" and self.interval_seconds < 30:
            raise ValueError("LLM analysis interval must be at least 30 seconds")
        if self.signal_mode != "llm" and (
            self.interval_seconds > 30
            or self.poll_seconds > 2
            or self.entry_timeout_seconds > 10
            or self.max_hold_seconds > 300
            or self.max_price_deviation_percent > Decimal("0.1")
        ):
            raise ValueError(
                "Scalp profiles require interval<=30s, poll<=2s, entry<=10s, "
                "hold<=300s and price deviation<=0.1%"
            )
        if self.target_notional > self.max_entry_notional:
            raise ValueError("target_notional must not exceed max_entry_notional")
        if self.eth_demo_15_enabled:
            if (
                not self.enabled
                or not self.all_strategy_demo
                or self.symbol != "ETHUSDT"
                or self.trading_symbols != ("ETHUSDT",)
                or self.watch_symbols != ("ETHUSDT",)
                or self.max_run_seconds != 3600
                or self.max_positions != 1
                or self.cooldown_seconds < 30
                or self.target_notional != 15
                or self.max_entry_notional != 15
            ):
                raise ValueError(
                    "The 15 USDT experiment requires enabled hourly ETHUSDT strategy DEMO, "
                    "one position, at least 30s cooldown and target and cap both at 15 USDT"
                )
        elif self.max_entry_notional > 10:
            raise ValueError("Autopilot entry cap above 10 USDT requires the ETH DEMO experiment")
        if self.max_cycle_dust_quote > self.max_total_dust_quote:
            raise ValueError("max_cycle_dust_quote must not exceed max_total_dust_quote")
        return self
