"""Durable DEMO policy state; LLM decisions retain their observation-only contract."""

import hashlib
import json
from datetime import datetime, timedelta
from typing import Any, Literal, cast

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from src.domain.common import UtcDatetime
from src.domain.strategies.contracts import LEGACY_STRATEGY_IDS, STRATEGY_IDS, TradingStrategyId

AutopilotEnvironment = Literal["demo"]
AutopilotSymbol = Literal["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "ADAUSDT", "LINKUSDT"]
SCALP_SYMBOLS: tuple[AutopilotSymbol, ...] = (
    "BTCUSDT",
    "ETHUSDT",
    "SOLUSDT",
    "XRPUSDT",
    "ADAUSDT",
    "LINKUSDT",
)
LEGACY_TRADE_SYMBOLS = frozenset({"BTCUSDT", "ETHUSDT"})
HourStrategy = Literal["impulse", "rebound"]
HourStrategyMode = Literal["selected", "both"]
HourTradeSource = Literal["model", "ranking", "none"]
AutopilotControlStatus = Literal["stopped", "running", "paused", "completed", "failed"]
AutopilotIterationStatus = Literal[
    "scheduled",
    "analyzing",
    "awaiting_llm",
    "validating",
    "submitting",
    "monitoring",
    "completed",
    "skipped",
    "failed",
]
TERMINAL_ITERATION_STATUSES = frozenset({"completed", "skipped", "failed"})
_SELECTION_RECORDS = frozenset({"hour_selection", "selection_windows"})


def autopilot_configuration_hash(policy: dict[str, Any], analysis_configuration_hash: str) -> str:
    """Shared by the coordinator and the journal admission fence before startup."""
    settings = {key: value for key, value in policy.items() if key not in _SELECTION_RECORDS}
    # Defaulted fields preserve the fingerprint of durable runs created before hourly selection.
    if not settings.get("watch_symbols"):
        settings.pop("watch_symbols", None)
    if settings.get("selection_mode") == "fixed":
        settings.pop("selection_mode")
    if settings.get("rank_fallback_on_abstain") is False:
        settings.pop("rank_fallback_on_abstain")
    if settings.get("rank_by_recent_signals") is False:
        settings.pop("rank_by_recent_signals")
    if settings.get("hour_strategy_mode") == "selected":
        settings.pop("hour_strategy_mode")
    if settings.get("selection_review_seconds") == 0:
        settings.pop("selection_review_seconds")
    if settings.get("all_strategy_demo") is False:
        settings.pop("all_strategy_demo")
    if settings.get("eth_demo_15_enabled") is False:
        settings.pop("eth_demo_15_enabled")
    if settings.get("strategy_config_hash") is None:
        settings.pop("strategy_config_hash", None)
    scalp = settings.get("scalp")
    if isinstance(scalp, dict) and scalp.get("impulse_breakout_bars") == 5:
        settings["scalp"] = {
            key: value for key, value in scalp.items() if key != "impulse_breakout_bars"
        }
    return hashlib.sha256(
        json.dumps(
            {
                "policy": settings,
                "analysis": analysis_configuration_hash
                if policy.get("signal_mode", "llm") == "llm"
                else "scalp_v1",
            },
            sort_keys=True,
        ).encode()
    ).hexdigest()


def selection_window_index(
    started_at: datetime, now: datetime, max_run_seconds: int = 3600
) -> int | None:
    """The review boundary and deadline are measured from this run's start."""
    elapsed = now - started_at
    if max_run_seconds not in (3600, 7200) or not timedelta(0) <= elapsed < timedelta(
        seconds=max_run_seconds
    ):
        return None
    return elapsed // timedelta(minutes=30)


def selection_window_tradable(
    configuration: dict[str, Any], started_at: datetime | None, now: datetime
) -> bool:
    if not configuration.get("selection_review_seconds"):
        return True
    if started_at is None:
        return False
    duration = configuration.get("max_run_seconds", 3600)
    if duration not in (
        (3600, 7200) if configuration.get("all_strategy_demo") is True else (3600,)
    ):
        return False
    index = selection_window_index(started_at, now, duration)
    history = configuration.get("selection_windows")
    active = configuration.get("hour_selection")
    return (
        index is not None
        and isinstance(history, list)
        and len(history) == index + 1
        and isinstance(active, dict)
        and history[-1] == active
        and active.get("window_index") == index
        and active.get("window_status") == "resolved"
        and (
            not configuration.get("all_strategy_demo")
            or active.get("boundary_at") == (started_at + timedelta(minutes=30 * index)).isoformat()
        )
    )


def selection_window_deadline(configuration: dict[str, Any]) -> datetime:
    """Return the exclusive end of the recorded 30-minute admission window."""
    return datetime.fromisoformat(configuration["hour_selection"]["boundary_at"]) + timedelta(
        minutes=30
    )


def is_selection_review_update(previous: dict[str, Any], updated: dict[str, Any]) -> bool:
    """Append one reservation or resolve only the most recent pending record."""
    if (
        previous.get("selection_review_seconds") != 1800
        or previous.keys() != updated.keys()
        or any(previous[key] != updated[key] for key in previous.keys() - _SELECTION_RECORDS)
    ):
        return False
    old, new = previous.get("selection_windows"), updated.get("selection_windows")
    if (
        not isinstance(old, list)
        or not isinstance(new, list)
        or not old
        or not 2 <= len(new) <= (4 if previous.get("max_run_seconds") == 7200 else 2)
        or not isinstance(old[-1], dict)
        or not isinstance(new[-1], dict)
        or old[-1].get("window_index") != len(old) - 1
        or new[-1].get("window_index") != len(new) - 1
        or previous.get("hour_selection") != old[-1]
        or updated.get("hour_selection") != new[-1]
        or not new[-1].get("boundary_at")
    ):
        return False
    if new[:-1] == old:
        return (
            old[-1].get("window_status") == "resolved"
            and new[-1].get("window_status") == "pending"
            and not configured_trade_symbols(updated)
        )
    return (
        old[:-1] == new[:-1]
        and old[-1].get("window_status") == "pending"
        and old[-1].get("boundary_at") == new[-1].get("boundary_at")
        and new[-1].get("window_status") == "resolved"
    )


def configured_hour_trade_plan(
    configuration: dict[str, Any],
) -> tuple[HourTradeSource, dict[AutopilotSymbol, TradingStrategyId]]:
    choice = configuration.get("hour_selection")
    watch = configuration.get("watch_symbols")
    if (
        configuration.get("selection_mode") != "llm"
        or not isinstance(choice, dict)
        or not isinstance(watch, list | tuple)
    ):
        return "none", {}
    status = choice.get("model_status")
    source: HourTradeSource = "model"
    if (
        configuration.get("all_strategy_demo") is True
        and configuration.get("rank_fallback_on_abstain") is True
        and (
            status in {"invalid_response", "provider_error"}
            or (
                status == "success"
                and choice.get("reason") == "abstain"
                and not choice.get("picks")
            )
        )
    ):
        source, picks = "ranking", choice.get("fallback_picks")
    elif status == "success":
        picks = choice.get("picks")
    else:
        return "none", {}
    if not isinstance(picks, list) or len(picks) > 2:
        return "none", {}
    if (
        source == "model"
        and not picks
        and (
            configuration.get("rank_fallback_on_abstain") is True
            and choice.get("reason") == "abstain"
        )
    ):
        ranking = choice.get("ranking")
        if not isinstance(ranking, list) or not 1 <= len(ranking) <= len(SCALP_SYMBOLS):
            return "none", {}
        source, picks = "ranking", ranking[:2]
    approved: dict[AutopilotSymbol, TradingStrategyId] = {}
    for pick in picks:
        if not isinstance(pick, dict):
            return "none", {}
        symbol, strategy = pick.get("symbol"), pick.get("strategy")
        if (
            symbol not in SCALP_SYMBOLS
            or symbol not in watch
            or symbol in approved
            or (
                strategy not in LEGACY_STRATEGY_IDS
                and (
                    configuration.get("all_strategy_demo") is not True
                    or strategy not in STRATEGY_IDS
                )
            )
        ):
            return "none", {}
        approved[cast(AutopilotSymbol, symbol)] = cast(TradingStrategyId, strategy)
    return (source, approved) if approved else ("none", {})


def configured_trade_symbols(configuration: dict[str, Any]) -> tuple[AutopilotSymbol, ...]:
    """Resolve the admitted portfolio from a frozen run, failing closed on an invalid choice."""
    mode = configuration.get("selection_mode", "fixed")
    if mode == "llm":
        return tuple(configured_hour_trade_plan(configuration)[1])
    symbols = configuration.get("symbols") or [configuration.get("symbol", "ETHUSDT")]
    if (
        mode != "fixed"
        or not isinstance(symbols, list | tuple)
        or not 1 <= len(symbols) <= 2
        or any(
            not isinstance(symbol, str) or symbol not in LEGACY_TRADE_SYMBOLS for symbol in symbols
        )
        or len(set(symbols)) != len(symbols)
    ):
        return ()
    return cast(tuple[AutopilotSymbol, ...], tuple(symbols))


def configured_trade_strategy(
    configuration: dict[str, Any], symbol: str
) -> TradingStrategyId | None:
    """Return the original recommendation for an admitted pair."""
    if configuration.get("selection_mode") != "llm" or symbol not in SCALP_SYMBOLS:
        return None
    return configured_hour_trade_plan(configuration)[1].get(cast(AutopilotSymbol, symbol))


def configured_trade_strategies(
    configuration: dict[str, Any], symbol: str
) -> tuple[TradingStrategyId, ...]:
    preferred = configured_trade_strategy(configuration, symbol)
    if preferred is None:
        return ()
    mode = configuration.get("hour_strategy_mode", "selected")
    if mode == "both":
        return "impulse", "rebound"
    return (preferred,) if mode == "selected" else ()


class AutopilotModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)

    @field_validator("environment", mode="before", check_fields=False)
    @classmethod
    def normalize_environment(cls, value: object) -> object:
        return value.strip().lower() if isinstance(value, str) else value

    @field_validator("symbol", mode="before", check_fields=False)
    @classmethod
    def normalize_symbol(cls, value: object) -> object:
        return value.strip().upper() if isinstance(value, str) else value


class AutopilotControl(AutopilotModel):
    """One current control per environment; pause/stop never erase active work."""

    environment: AutopilotEnvironment = "demo"
    enabled: bool = False
    status: AutopilotControlStatus = "stopped"
    run_id: str | None = Field(default=None, min_length=1, max_length=64)
    started_at: UtcDatetime | None = None
    stopped_at: UtcDatetime | None = None
    next_analysis_at: UtcDatetime | None = None
    max_completed_cycles: int = Field(default=1, ge=1, le=100)
    configuration_hash: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    configuration: dict[str, Any] = Field(default_factory=dict, max_length=100)
    last_error: str | None = Field(default=None, max_length=2000)
    version: int = Field(default=0, ge=0, strict=True)

    @model_validator(mode="after")
    def validate_control(self) -> "AutopilotControl":
        if self.status == "running" and (
            not self.enabled or self.run_id is None or self.started_at is None
        ):
            raise ValueError("running control requires enabled, run_id and started_at")
        if self.enabled and self.status != "running":
            raise ValueError("only running control may enable new entries")
        if self.started_at and self.stopped_at and self.stopped_at < self.started_at:
            raise ValueError("stopped_at cannot precede started_at")
        return self


class AutopilotIteration(AutopilotModel):
    """One immutable scheduled identity with append-only links and CAS version."""

    iteration_id: str = Field(min_length=1, max_length=64)
    idempotency_key: str = Field(min_length=1, max_length=128)
    run_id: str = Field(min_length=1, max_length=64)
    environment: AutopilotEnvironment = "demo"
    symbol: AutopilotSymbol = "ETHUSDT"
    scheduled_at: UtcDatetime
    status: AutopilotIterationStatus = "scheduled"
    snapshot_id: int | None = Field(default=None, gt=0, strict=True)
    llm_run_id: str | None = Field(default=None, min_length=1, max_length=64)
    decision: dict[str, Any] | None = None
    action: Literal["buy", "sell", "hold", "no_trade"] | None = None
    reason_codes: list[str] = Field(default_factory=list, max_length=100)
    order_intent_id: str | None = Field(default=None, min_length=1, max_length=64)
    trade_cycle_id: str | None = Field(default=None, min_length=1, max_length=64)
    proposal: dict[str, Any] | None = None
    metadata: dict[str, Any] = Field(default_factory=dict, max_length=100)
    error_code: str | None = Field(default=None, max_length=100)
    created_at: UtcDatetime
    updated_at: UtcDatetime
    finished_at: UtcDatetime | None = None
    version: int = Field(default=0, ge=0, strict=True)

    @model_validator(mode="after")
    def validate_timestamps(self) -> "AutopilotIteration":
        if self.updated_at < self.created_at:
            raise ValueError("updated_at cannot precede created_at")
        if self.finished_at is not None and self.finished_at < self.created_at:
            raise ValueError("finished_at cannot precede created_at")
        return self
