"""Observe real automatic DEMO trading through the authenticated application only.

Opt-in is required before reading credentials or accessing the network. This runner
never sends an exchange order and never substitutes a synthetic BUY for a model decision.
"""

import argparse
import asyncio
import json
import os
import time
from collections import Counter
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from decimal import Decimal, localcontext
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any
from uuid import NAMESPACE_URL, uuid5

import httpx
from src.domain.autopilot import (
    LEGACY_TRADE_SYMBOLS,
    SCALP_SYMBOLS,
    TERMINAL_ITERATION_STATUSES,
    configured_trade_strategies,
    configured_trade_symbols,
)
from src.domain.risk.risk_manager import RiskRejectionReason
from src.domain.strategies.contracts import StrategyEvaluation, StrategyStatus, TradingStrategyId
from src.domain.strategies.orderbook_imbalance import WINDOW, OrderbookParameters
from src.services.demo_strategy_execution import trade_geometry
from src.services.trading import order_link_id_for
from src.services.trading.ioc_trace import IOC_SUBMISSION_AUDIT
from src.services.trading.spot_exit import DemoNativeStopProtection

BASE_ASSETS: dict[str, str] = {symbol: symbol.removesuffix("USDT") for symbol in SCALP_SYMBOLS}
_START_READBACK_SECONDS = 45
_ENTRY_TERMINAL = frozenset({"FILLED", "CANCELED", "REJECTED"})
_IOC_AUDIT_LIMIT = 100
_IOC_UNKNOWN_OUTCOMES = frozenset({"post_outcome_unknown", "submission_outcome_unknown"})
type JsonObject = dict[str, Any]


class AcceptanceError(ValueError):
    """A fixed local code; never include an upstream error or response body."""


class WatchExpired(Exception):
    """The persisted observation deadline has elapsed."""


def now() -> datetime:
    return datetime.now(UTC)


def retry_after_seconds(response: httpx.Response, fallback: int) -> float:
    value = response.headers.get("Retry-After", "").strip()
    if value.isascii() and value.isdigit() and len(value) <= 10:
        return max(1, int(value))
    try:
        deadline: datetime = parsedate_to_datetime(value)
        if deadline.tzinfo is not None:
            return max(1, (deadline - now()).total_seconds())
    except (TypeError, ValueError, OverflowError):
        pass
    return fallback


def expected_wallet_delta(
    fills: list[dict], symbols: tuple[str, ...] | None = None
) -> dict[str, Decimal]:
    if symbols is None:
        symbols = tuple(dict.fromkeys(fill["symbol"] for fill in fills)) or ("ETHUSDT",)
    delta = {asset: Decimal(0) for asset in wallet_assets(symbols)}
    seen = set()
    for fill in fills:
        if fill["exec_id"] in seen:
            raise ValueError("Duplicate execution in automatic acceptance evidence.")
        seen.add(fill["exec_id"])
        if fill["environment"] != "demo" or fill["symbol"] not in symbols:
            raise ValueError("Execution evidence is outside the configured DEMO pilot.")
        quantity, price, fee = (Decimal(fill[key]) for key in ("qty", "price", "fee"))
        sign = Decimal(1) if fill["side"] == "Buy" else Decimal(-1)
        delta[BASE_ASSETS[fill["symbol"]]] += sign * quantity
        delta["USDT"] -= sign * quantity * price
        if fill["fee_asset"] not in delta:
            raise ValueError("Execution fee uses an unevaluated asset.")
        delta[fill["fee_asset"]] -= fee
    return delta


def save(path: Path, payload: dict, *, create: bool = False) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path if create else path.with_suffix(path.suffix + ".tmp")
    # Exclusive creation also prevents a repeated invocation from issuing a second start.
    with temporary.open("x" if create else "w", encoding="utf-8") as stream:
        json.dump(payload, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    if not create:
        for attempt in range(4):
            try:
                os.replace(temporary, path)
            except PermissionError:
                if attempt == 3:
                    raise
                time.sleep((0.05, 0.1, 0.15)[attempt])
            else:
                break


def timestamp(value: object) -> datetime:
    if not isinstance(value, str):
        raise ValueError("A recorded UTC timestamp is required.")
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise ValueError("A recorded UTC timestamp is required.")
    return parsed


def configured_status(payload: object) -> dict:
    if (
        not isinstance(payload, dict)
        or payload.get("environment") != "demo"
        or payload.get("configured") is not True
        or not isinstance(payload.get("iterations"), list)
    ):
        raise AcceptanceError("autopilot_demo_status_invalid")
    control = payload.get("control")
    if control is not None and (
        not isinstance(control, dict) or control.get("environment") != "demo"
    ):
        raise AcceptanceError("autopilot_demo_control_invalid")
    return payload


def run_id(payload: dict) -> str | None:
    value = (payload.get("control") or {}).get("run_id")
    if value is not None and (not isinstance(value, str) or not 1 <= len(value) <= 64):
        raise AcceptanceError("autopilot_run_id_invalid")
    return value


def signal_mode(payload: dict, *, starting: bool = False) -> str:
    """Classify the frozen run; older evidence without a mode remains LLM evidence."""
    policy = payload.get("policy") or {}
    control = payload.get("control") or {}
    if not isinstance(policy, dict) or not isinstance(control, dict):
        raise AcceptanceError("autopilot_signal_mode_invalid")
    frozen = control.get("configuration") or {}
    if not isinstance(frozen, dict):
        raise AcceptanceError("autopilot_signal_mode_invalid")
    mode = (policy if starting else frozen).get("signal_mode", "llm")
    if mode == "scalp_shadow":
        raise AcceptanceError("shadow_trading_acceptance_unsupported")
    if not isinstance(mode, str) or mode not in {"llm", "scalp_demo"}:
        raise AcceptanceError("autopilot_signal_mode_invalid")
    if mode == "scalp_demo" and not starting and policy.get("signal_mode", "llm") != mode:
        raise AcceptanceError("autopilot_signal_mode_mismatch")
    return mode


def _configuration(payload: dict[str, Any], *, starting: bool = False) -> dict[str, Any]:
    configuration = (
        payload.get("policy") or {}
        if starting
        else (payload.get("control") or {}).get("configuration") or {}
    )
    if not isinstance(configuration, dict):
        raise AcceptanceError("autopilot_symbol_scope_invalid")
    return configuration


def configured_symbols(payload: dict, *, starting: bool = False) -> tuple[str, ...]:
    """Use frozen watch scope for an hourly selection and legacy trade scope otherwise."""
    mode = signal_mode(payload, starting=starting)
    configuration = _configuration(payload, starting=starting)
    selection_mode = configuration.get("selection_mode", "fixed")
    if selection_mode == "llm":
        watch = configuration.get("watch_symbols")
        if (
            mode != "scalp_demo"
            or not isinstance(watch, list | tuple)
            or not 1 <= len(watch) <= len(SCALP_SYMBOLS)
            or any(not isinstance(symbol, str) or symbol not in BASE_ASSETS for symbol in watch)
            or len(set(watch)) != len(watch)
        ):
            raise AcceptanceError("autopilot_symbol_scope_invalid")
        return tuple(watch)
    if selection_mode != "fixed":
        raise AcceptanceError("autopilot_symbol_scope_invalid")
    multiple = configuration.get("symbols", [])
    if not isinstance(multiple, list | tuple):
        raise AcceptanceError("autopilot_symbol_scope_invalid")
    symbols = tuple(multiple) or (configuration.get("symbol", "ETHUSDT"),)
    if (
        not 1 <= len(symbols) <= 2
        or any(
            not isinstance(symbol, str) or symbol not in LEGACY_TRADE_SYMBOLS for symbol in symbols
        )
        or len(set(symbols)) != len(symbols)
        or (len(symbols) > 1 and mode == "llm")
    ):
        raise AcceptanceError("autopilot_symbol_scope_invalid")
    return symbols


def _review_windows(payload: JsonObject) -> list[JsonObject]:
    configuration = _configuration(payload)
    review = configuration.get("selection_review_seconds", 0)
    if not review:
        return []
    try:
        duration = configuration["max_run_seconds"]
        windows = configuration["selection_windows"]
        started = timestamp(payload["control"]["started_at"])
        if (
            review != 1800
            or duration not in (3600, 7200)
            or not isinstance(windows, list)
            or not 1 <= len(windows) <= duration // review
            or configuration["hour_selection"] != windows[-1]
        ):
            raise ValueError
        for index, window in enumerate(windows):
            boundary = started + timedelta(seconds=index * review)
            if window["window_index"] != index or timestamp(window["boundary_at"]) != boundary:
                raise ValueError
            if window["window_status"] == "resolved" and (
                boundary <= timestamp(window["activated_at"]) < boundary + timedelta(seconds=review)
            ):
                continue
            if index != len(windows) - 1 or index == 0 or window["window_status"] != "pending":
                raise ValueError
    except (KeyError, TypeError, ValueError, OverflowError) as error:
        raise AcceptanceError("autopilot_hour_selection_invalid") from error
    return list(windows)


def _trade_scope(
    payload: JsonObject, item: JsonObject | None = None
) -> dict[str, tuple[TradingStrategyId, ...] | None]:
    watch = configured_symbols(payload)
    configuration = _configuration(payload)
    if configuration.get("selection_mode", "fixed") == "fixed":
        return dict.fromkeys(watch)
    windows = _review_windows(payload)
    if windows:
        if item is not None:
            index = (item.get("metadata") or {}).get("selection_window_index")
            if type(index) is not int or not 0 <= index < len(windows):
                raise AcceptanceError("completed_iteration_evidence_invalid")
            windows = [windows[index]]
        scope: dict[str, tuple[TradingStrategyId, ...] | None] = {}
        for window in windows:
            if window["window_status"] == "resolved":
                frozen = {**configuration, "hour_selection": window}
                for symbol in configured_trade_symbols(frozen):
                    scope[symbol] = tuple(
                        dict.fromkeys(
                            (
                                *(scope.get(symbol) or ()),
                                *configured_trade_strategies(frozen, symbol),
                            )
                        )
                    )
        return scope
    choice = configuration.get("hour_selection")
    picks = choice.get("picks") if isinstance(choice, dict) else None
    symbols = configured_trade_symbols(configuration)
    if not isinstance(picks, list) or (picks and len(symbols) != len(picks)):
        raise AcceptanceError("autopilot_hour_selection_invalid")
    return {symbol: configured_trade_strategies(configuration, symbol) for symbol in symbols}


def wallet_assets(symbols: tuple[str, ...]) -> tuple[str, ...]:
    if not symbols or any(symbol not in BASE_ASSETS for symbol in symbols):
        raise AcceptanceError("autopilot_symbol_scope_invalid")
    return (*(BASE_ASSETS[symbol] for symbol in symbols), "USDT")


def wallet_symbols(payload: JsonObject, *, starting: bool = False) -> tuple[str, ...]:
    symbols = configured_symbols(payload, starting=starting)
    configuration = _configuration(payload, starting=starting)
    return SCALP_SYMBOLS if configuration.get("all_strategy_demo") is True else symbols


def completed_iterations(payload: dict, recorded: list[dict]) -> list[dict]:
    """Retain at most100 immutable completed snapshots when API history rolls past them."""
    if not isinstance(recorded, list) or len(recorded) > 100:
        raise AcceptanceError("completed_iteration_evidence_invalid")
    scope = _trade_scope(payload)
    symbols, target = tuple(scope), run_id(payload)
    by_id = {}
    for index, item in enumerate([*recorded, *payload["iterations"]]):
        if not isinstance(item, dict):
            raise AcceptanceError("completed_iteration_evidence_invalid")
        if item.get("run_id") != target:
            if index < len(recorded):
                raise AcceptanceError("completed_iteration_evidence_invalid")
            continue
        if (
            item.get("status") != "completed"
            or not item.get("order_intent_id")
            or not item.get("trade_cycle_id")
        ):
            if index < len(recorded):
                raise AcceptanceError("completed_iteration_evidence_invalid")
            continue
        identity = item.get("iteration_id")
        symbol = item.get("symbol", symbols[0] if len(symbols) == 1 else None)
        if (
            not isinstance(identity, str)
            or not identity
            or not isinstance(symbol, str)
            or symbol not in scope
        ):
            raise AcceptanceError("completed_iteration_evidence_invalid")
        admitted = _trade_scope(payload, item)
        allowed, decision = admitted.get(symbol), item.get("decision")
        if symbol not in admitted:
            raise AcceptanceError("completed_iteration_evidence_invalid")
        if allowed is not None and (
            not isinstance(decision, dict) or decision.get("strategy") not in allowed
        ):
            raise AcceptanceError("completed_iteration_evidence_invalid")
        if identity in by_id:
            if by_id[identity] != item:
                raise AcceptanceError("completed_iteration_evidence_changed")
        else:
            by_id[identity] = deepcopy(item)
        if len(by_id) > 100:
            raise AcceptanceError("completed_iteration_evidence_invalid")
    return list(by_id.values())


def completed_pair_counts(payload: dict, items: list[dict]) -> dict[str, int]:
    symbols = tuple(_trade_scope(payload))
    return {
        symbol: sum(
            item.get("symbol", symbols[0] if len(symbols) == 1 else None) == symbol
            for item in items
        )
        for symbol in symbols
    }


def _observed_iterations(report: JsonObject) -> dict[str, JsonObject]:
    return {
        item["iteration_id"]: item
        for observation in report["observations"]
        for item in observation.get("iterations", ())
    }


def evidence_number(value: object, *, positive: bool = False, signed: bool = False) -> Decimal:
    if isinstance(value, bool) or not isinstance(value, str | int | float | Decimal):
        raise ValueError("A finite evidence number is required.")
    number = Decimal(str(value))
    if not number.is_finite() or (number <= 0 if positive else not signed and number < 0):
        raise ValueError("A finite evidence number is required.")
    return number


def _orderbook_source_evidence(payload: JsonObject, item: JsonObject) -> JsonObject:
    metadata, decision, proposal = item["metadata"], item["decision"], item["proposal"]
    guard, original = proposal["admission_guard"], decision["proposed_trade"]
    symbol, signal_id = item["symbol"], item["iteration_id"]
    evaluation = StrategyEvaluation.model_validate(metadata["strategy_evaluation"])
    window = _review_windows(payload)[metadata["selection_window_index"]]
    boundary, activated = timestamp(window["boundary_at"]), timestamp(window["activated_at"])
    policy = _configuration(payload)
    signal_at = timestamp(metadata["strategy_signal_at"])
    published_at = timestamp(metadata["strategy_published_at"])
    as_of = timestamp(decision["as_of"])
    valid_until = timestamp(decision["valid_until"])
    expires = evaluation.expires_at
    book = OrderbookParameters()
    receive_age_ms = evidence_number(evaluation.features["book_receive_age_ms"])
    max_book_age = evidence_number(guard["max_market_age_seconds"], positive=True)
    exchange_as_of, book_exchange_at = as_of, signal_at
    if metadata.get("strategy_book_exchange_as_of") is not None:
        exchange_as_of = timestamp(metadata["strategy_book_exchange_as_of"])
        book_exchange_at = timestamp(metadata["strategy_book_exchange_at"])
        if timestamp(metadata["strategy_book_received_at"]) != signal_at:
            raise ValueError
    setup_prefix = f"orderbook_imbalance:{symbol}:{book_exchange_at.isoformat()}:"
    setup_key = uuid5(NAMESPACE_URL, f"{symbol}:{evaluation.setup_id}").hex
    key = f"autopilot:l2:{item['run_id']}:{setup_key}"
    if (
        item["environment"] != "demo"
        or item["run_id"] != run_id(payload)
        or item["status"] != "completed"
        or item["action"] != "buy"
        or item.get("llm_run_id") is not None
        or item["idempotency_key"] != key
        or signal_id != str(uuid5(NAMESPACE_URL, key))
        or policy.get("all_strategy_demo") is not True
        or "orderbook_imbalance" not in (_trade_scope(payload, item).get(symbol) or ())
        or metadata["source"] != "scalp_v1"
        or metadata["market_source"] != "bybit_public"
        or metadata["strategy"] != "orderbook_imbalance"
        or metadata["signal_id"] != signal_id
        or metadata["executions_complete"] is not True
        or metadata.get("observation_only") is True
        or metadata["protection_mode"] != "native_sl_app_tp"
        or evaluation.status is not StrategyStatus.READY
        or evaluation.strategy_id != "orderbook_imbalance"
        or evaluation.symbol != symbol
        or evaluation.direction != "LONG"
        or evaluation.reason_codes != ("BOOK_PRESSURE_CONFIRMED",)
        or not evaluation.setup_id
        or evaluation.setup_id != metadata["strategy_setup_id"]
        or evaluation.setup_id != metadata["expected_strategy_setup"]
        or not evaluation.setup_id.startswith(setup_prefix)
        or evaluation.features["book_age_basis"] != "exchange"
        or not 0
        <= (exchange_as_of - book_exchange_at) / timedelta(milliseconds=1)
        <= book.max_book_age_ms
        or not 0 <= receive_age_ms <= book.max_book_age_ms
        or expires is None
        or as_of != timestamp(metadata["observed_at"])
        or as_of != evaluation.evaluated_at
        or not boundary <= activated <= signal_at <= as_of <= published_at < valid_until
        or expires > as_of + timedelta(milliseconds=book.signal_ttl_ms - float(receive_age_ms))
        or valid_until != min(expires, boundary + timedelta(seconds=1800))
        or decision["action"] != "buy"
        or guard["source"] != "scalp_v1"
        or guard["signal_id"] != signal_id
        or guard.get("llm_run_id") is not None
        or timestamp(guard["flow_window_start"]) != as_of - WINDOW
        or timestamp(guard["valid_until"]) != valid_until
        or not max_book_age
        <= min(
            evidence_number(policy["scalp"]["max_book_age_seconds"], positive=True),
            Decimal(book.max_book_age_ms) / 1000,
        )
        or proposal["symbol"] != symbol
        or proposal["side"] != "Buy"
        or proposal["order_type"] != "Limit"
        or proposal["time_in_force"] != "IOC"
        or proposal["order_filter"] != "Order"
        or any(
            proposal.get(key) is not None for key in ("trigger_price", "stop_loss", "take_profit")
        )
    ):
        raise ValueError
    entry, stop, target = (
        evidence_number(original[key], positive=True)
        for key in ("entry_price", "stop_loss", "take_profit")
    )
    quantity = evidence_number(original["base_quantity"], positive=True)
    notional = evidence_number(original["quote_notional"], positive=True)
    with localcontext() as arithmetic:
        arithmetic.prec = 48
        if (
            trade_geometry(
                evaluation, evidence_number(metadata["strategy_tick_size"], positive=True)
            )
            != (entry, stop, target)
            or tuple(
                evidence_number(guard[key], positive=True)
                for key in ("entry_price", "stop_loss", "take_profit")
            )
            != (entry, stop, target)
            or evidence_number(proposal["price"], positive=True) != entry
            or evidence_number(proposal["qty"], positive=True) != quantity
            or notional != quantity * entry
            or notional
            > min(
                evidence_number(policy[key], positive=True)
                for key in ("target_notional", "max_entry_notional")
            )
        ):
            raise ValueError
    configured = policy["scalp"]
    if (
        evidence_number(guard["max_price_deviation_percent"], positive=True)
        != evidence_number(policy["max_price_deviation_percent"], positive=True)
        or not evidence_number(guard["max_spread_bps"], positive=True)
        <= evidence_number(configured["max_spread_bps"], positive=True)
        or evidence_number(guard["min_net_target_bps"], positive=True)
        < evidence_number(configured["min_net_target_bps"], positive=True)
        or evidence_number(guard["exit_slippage_bps"])
        < evidence_number(configured["exit_slippage_bps"])
    ):
        raise ValueError
    return {
        "source": "scalp_v1",
        "market_source": "bybit_public",
        "signal_id": signal_id,
        "setup_id": evaluation.setup_id,
        "window_index": metadata["selection_window_index"],
        "run_id": item["run_id"],
        "strategy": evaluation.strategy_id,
        "decision": decision,
        "proposal": proposal,
        "metadata": metadata,
    }


def completed_source_evidence(
    payload: dict, item: dict, model_run: dict | None = None
) -> dict | None:
    """Validate durable source evidence without fetching data or changing the input."""
    mode = signal_mode(payload)
    if mode == "llm":
        if (
            not model_run
            or not item.get("llm_run_id")
            or model_run.get("run_id") != item["llm_run_id"]
            or model_run.get("environment") != "demo"
            or model_run.get("status") != "completed"
            or model_run.get("input_payload", {}).get("market_source") != "bybit_public"
            or len(model_run.get("stages", [])) != 6
            or any(
                stage.get("status") not in {"completed", "cached"} for stage in model_run["stages"]
            )
            or item.get("metadata", {}).get("source") != "real_llm"
            or not item.get("metadata", {}).get("executions_complete")
        ):
            raise AcceptanceError("real_llm_evidence_incomplete")
        return None
    if (item.get("decision") or {}).get("strategy") == "orderbook_imbalance":
        try:
            return _orderbook_source_evidence(payload, item)
        except (
            IndexError,
            KeyError,
            TypeError,
            ValueError,
            ArithmeticError,
            OverflowError,
        ) as error:
            raise AcceptanceError("real_orderbook_evidence_incomplete") from error
    try:
        metadata, decision, proposal = item["metadata"], item["decision"], item["proposal"]
        features, original = decision["features"], decision["proposed_trade"]
        guard = proposal["admission_guard"]
        policy = payload["control"]["configuration"]
        configured = payload["policy"]
        scalp = policy["scalp"]
        strategy = decision["strategy"]
        selected = _trade_scope(payload, item)
        allowed = selected.get(item["symbol"])
        if (
            item["environment"] != "demo"
            or item["symbol"] not in selected
            or (allowed is not None and strategy not in allowed)
            or item["status"] != "completed"
            or item["action"] != "buy"
            or item.get("llm_run_id") is not None
            or not isinstance(item["iteration_id"], str)
            or not item["iteration_id"]
            or metadata["source"] != "scalp_v1"
            or metadata["market_source"] != "bybit_public"
            or metadata["executions_complete"] is not True
            or metadata.get("observation_only") is True
            or metadata["protection_mode"] != "native_sl_app_tp"
            or metadata["signal_id"] != item["iteration_id"]
            or set(configured_symbols(payload)) != set(configured_symbols(payload, starting=True))
            or decision["action"] != "buy"
            or decision["reason_codes"] != []
            or strategy not in {"impulse", "rebound"}
            or metadata["strategy"] != strategy
            or not isinstance(features, dict)
            or not features
            or metadata["features"] != features
            or features["symbol"] != item["symbol"]
            or features[strategy] is not True
            or guard["source"] != "scalp_v1"
            or guard["signal_id"] != item["iteration_id"]
            or guard.get("llm_run_id") is not None
            or proposal["symbol"] != item["symbol"]
            or proposal["side"] != "Buy"
            or proposal["order_type"] != "Limit"
            or proposal["time_in_force"] != "IOC"
            or proposal["order_filter"] != "Order"
            or any(
                proposal.get(key) is not None
                for key in ("trigger_price", "stop_loss", "take_profit")
            )
        ):
            raise ValueError
        as_of, valid_until = timestamp(decision["as_of"]), timestamp(decision["valid_until"])
        opened, closed = (
            timestamp(features["signal_bar_open_time"]),
            timestamp(features["signal_bar_closed_at"]),
        )
        if (
            not as_of < valid_until
            or timestamp(guard["valid_until"]) != valid_until
            or timestamp(metadata["observed_at"]) != as_of
            or timestamp(metadata["signal_bar_open_time"]) != opened
            or opened.second
            or opened.microsecond
            or closed != opened + timedelta(minutes=1)
            or not closed
            <= as_of
            < closed
            + timedelta(
                seconds=float(evidence_number(scalp["max_candle_age_seconds"], positive=True))
            )
            or valid_until
            > as_of + timedelta(seconds=float(evidence_number(scalp["ttl_seconds"], positive=True)))
            or valid_until
            > closed
            + timedelta(
                seconds=float(evidence_number(scalp["max_candle_age_seconds"], positive=True))
            )
        ):
            raise ValueError
        bounds = {
            "max_price_deviation_percent": (policy, configured, "max_price_deviation_percent"),
            "max_market_age_seconds": (scalp, configured["scalp"], "max_book_age_seconds"),
            "max_spread_bps": (scalp, configured["scalp"], "max_spread_bps"),
            "min_net_target_bps": (scalp, configured["scalp"], "min_net_target_bps"),
            "exit_slippage_bps": (scalp, configured["scalp"], "exit_slippage_bps"),
        }
        for key, (frozen_values, current_values, setting) in bounds.items():
            positive = key != "exit_slippage_bps"
            if (
                not evidence_number(guard[key], positive=positive)
                == evidence_number(frozen_values[setting], positive=positive)
                == evidence_number(current_values[setting], positive=positive)
            ):
                raise ValueError
        breakout_bars = scalp.get("impulse_breakout_bars", 5)
        configured_breakout_bars = configured["scalp"].get("impulse_breakout_bars", 5)
        if (
            type(breakout_bars) is not int
            or type(configured_breakout_bars) is not int
            or not 2 <= breakout_bars <= 5
            or breakout_bars != configured_breakout_bars
        ):
            raise ValueError
        if (
            breakout_bars == 5
            and {"impulse_breakout_bars", "impulse_breakout_high"} & features.keys()
        ):
            raise ValueError
        if breakout_bars != 5:
            close = evidence_number(features["signal_bar_close"], positive=True)
            breakout_high = evidence_number(features["impulse_breakout_high"], positive=True)
            previous5_high = evidence_number(features["previous5_high"], positive=True)
            predicates = features["candle_predicates"]
            if (
                features["impulse_breakout_bars"] != breakout_bars
                or breakout_high > previous5_high
                or predicates["impulse_breakout_previous_window_high"]
                is not (close > breakout_high)
                or predicates["impulse_breakout_previous5_high"] is not (close > previous5_high)
                or (strategy == "impulse" and close <= breakout_high)
            ):
                raise ValueError
        for key in ("entry_price", "stop_loss", "take_profit"):
            if (
                not evidence_number(guard[key], positive=True)
                == evidence_number(original[key], positive=True)
                == evidence_number(features[key], positive=True)
            ):
                raise ValueError
        quantity = evidence_number(original["base_quantity"], positive=True)
        entry = evidence_number(original["entry_price"], positive=True)
        notional = evidence_number(original["quote_notional"], positive=True)
        if (
            evidence_number(proposal["qty"], positive=True) != quantity
            or evidence_number(features["base_quantity"], positive=True) != quantity
            or evidence_number(proposal["price"], positive=True) != entry
            or notional != entry * quantity
            or evidence_number(features["entry_cost_quote"], positive=True) != notional
            or notional
            > min(
                evidence_number(policy[key], positive=True)
                for key in ("target_notional", "max_entry_notional")
            )
            or not evidence_number(original["stop_loss"], positive=True)
            < entry
            < evidence_number(original["take_profit"], positive=True)
        ):
            raise ValueError
        for key in ("atr14", "atr_bps", "ema20", "volume_multiple", "best_bid", "best_ask"):
            evidence_number(features[key], positive=True)
        if (
            evidence_number(features["volume_multiple"], positive=True)
            < evidence_number(scalp[f"{strategy}_volume_multiple"], positive=True)
            or evidence_number(features["spread_bps"]) > evidence_number(guard["max_spread_bps"])
            or evidence_number(features["net_target_bps"])
            < evidence_number(guard["min_net_target_bps"])
            or (
                strategy == "rebound"
                and evidence_number(features["prior5_change_bps"], signed=True)
                > -evidence_number(scalp["rebound_decline_bps"], positive=True)
            )
        ):
            raise ValueError
        for key in ("book_source_at", "book_received_at"):
            age = (as_of - timestamp(features[key])).total_seconds()
            if (
                not 0
                <= age
                <= float(evidence_number(guard["max_market_age_seconds"], positive=True))
            ):
                raise ValueError
    except (KeyError, TypeError, ValueError, ArithmeticError, OverflowError) as error:
        raise AcceptanceError("real_scalp_evidence_incomplete") from error
    return {
        "source": "scalp_v1",
        "market_source": "bybit_public",
        "signal_id": item["iteration_id"],
        "run_id": item["run_id"],
        "strategy": strategy,
        "decision": decision,
        "proposal": proposal,
        "metadata": metadata,
    }


def _orderbook_execution_evidence(
    item: JsonObject, detail: JsonObject, intent: JsonObject, native_stop_order: JsonObject | None
) -> JsonObject:
    link = order_link_id_for(item["idempotency_key"])
    stop_link = DemoNativeStopProtection.link(link)
    entry = next(order for order in detail["exchange_orders"] if order["order_link_id"] == link)
    stop = native_stop_order or next(
        order for order in detail["exchange_orders"] if order["order_link_id"] == stop_link
    )
    protection = next(value for value in detail["protection"] if value["entry_id"] == link)
    entry_qty = sum(
        (evidence_number(fill["qty"], positive=True) for fill in detail["entry_fills"]), Decimal(0)
    )
    requested = evidence_number(item["proposal"]["qty"], positive=True)
    guard = item["proposal"]["admission_guard"]
    if (
        item["metadata"]["order_link_id"] != link
        or intent["order_link_id"] != link
        or detail["cycle"]["trade_cycle_id"] != f"tc-{link}"
        or entry["side"] != "Buy"
        or not entry["order_id"]
        or entry["status"] not in _ENTRY_TERMINAL
        or evidence_number(entry["filled_qty"], positive=True) != entry_qty
        or entry_qty > requested
        or any(fill["order_id"] != entry["order_id"] for fill in detail["entry_fills"])
        or any(
            order["environment"] != "demo" or order["symbol"] != item["symbol"]
            for order in (entry, stop)
        )
        or stop["side"] != "Sell"
        or stop["order_link_id"] != stop_link
        or stop["order_filter"] != "tpslOrder"
        or stop["status"] not in {"CANCELED", "FILLED"}
        or not stop["order_id"]
        or evidence_number(stop["trigger_price"], positive=True)
        != evidence_number(guard["stop_loss"], positive=True)
        or protection["environment"] != "demo"
        or protection["association_verified"] is not True
        or protection["evidence_reference"] != DemoNativeStopProtection.provenance(link)
        or stop["order_id"] not in protection["protection_order_ids"]
    ):
        raise ValueError
    return {
        "order_link_id": link,
        "exchange_order_id": entry["order_id"],
        "native_stop_order_id": stop["order_id"],
        "ioc_outcome": "filled" if entry_qty == requested else "partial_fill",
    }


def _ioc_order_identity(item: JsonObject, payload: JsonObject) -> JsonObject:
    order = payload["item"]
    exchange = order["order"]
    link = order_link_id_for(item["idempotency_key"])
    if (
        payload["environment"] != "demo"
        or order["intent_id"] != item["order_intent_id"]
        or order["order_link_id"] != link
        or item["metadata"]["order_link_id"] != link
        or order["request"]["time_in_force"] != "IOC"
        or order["request"]["side"] != "Buy"
        or order["request"]["admission_guard"] != item["proposal"]["admission_guard"]
        or order["request"]["symbol"] != item["symbol"]
    ):
        raise ValueError
    if exchange is not None and (
        exchange["environment"] != "demo"
        or exchange["order_link_id"] != link
        or exchange["symbol"] != item["symbol"]
        or exchange["side"] != "Buy"
    ):
        raise ValueError
    return {
        "signal_id": item["iteration_id"],
        "setup_id": item["metadata"].get("strategy_setup_id"),
        "intent_id": order["intent_id"],
        "order_link_id": link,
        "exchange_order_id": exchange.get("order_id") if exchange else None,
    }


def _ioc_no_fill_evidence(item: JsonObject, payload: JsonObject) -> JsonObject:
    try:
        evidence = _ioc_order_identity(item, payload)
        order = payload["item"]
        exchange = order["order"]
        if (
            payload["fills"] != []
            or payload["trade_cycle"] is not None
            or order["status"] not in {"CANCELED", "REJECTED"}
            or evidence_number(order["confirmed_filled_qty"]) != 0
            or order["executions_complete"] is not True
            or (
                exchange is not None
                and (
                    exchange["status"] not in {"CANCELED", "REJECTED"}
                    or evidence_number(exchange["filled_qty"]) != 0
                )
            )
        ):
            raise ValueError
    except (KeyError, TypeError, ValueError, ArithmeticError) as error:
        raise AcceptanceError("ioc_no_fill_evidence_incomplete") from error
    evidence["ioc_outcome"] = (
        "no_fill" if evidence["exchange_order_id"] else "terminal_no_exchange_proof"
    )
    return evidence


def _ioc_local_evidence(
    item: JsonObject, order: JsonObject, events: list[JsonObject]
) -> JsonObject:
    """Only a matching, positive journal record can prove a rejection before POST."""
    preflight = {}
    for event in events:
        facts = event.get("payload") or {}
        if facts.get("environment") != "demo" or facts.get("intent_id") != order["intent_id"]:
            continue
        action = event.get("action")
        if action == "submission.preflight_rejected" and facts.get("retryable") is False:
            reason = facts.get("reason")
            if isinstance(reason, str) and reason in RiskRejectionReason.__members__:
                preflight = {
                    "ioc_outcome": "pre_post_rejected",
                    "stage": "outbox_preflight",
                    "reason": reason,
                    "post_started_at": None,
                    "outcome_at": timestamp(event.get("created_at")).isoformat(),
                }
        if action != IOC_SUBMISSION_AUDIT or (
            facts.get("order_link_id") != order["order_link_id"]
            or facts.get("signal_id") != order["signal_id"]
            or facts.get("iteration_id") != order["signal_id"]
            or facts.get("symbol") != item["symbol"]
        ):
            continue
        if facts.get("outcome") == "unknown":
            post = facts.get("post_started_at")
            return {
                "ioc_outcome": "post_outcome_unknown" if post else "submission_outcome_unknown",
                "post_started_at": timestamp(post).isoformat() if post else None,
            }
        reason = facts.get("code")
        if (
            facts.get("outcome") == "guard_rejected"
            and "post_started_at" in facts
            and facts["post_started_at"] is None
            and isinstance(reason, str)
            and reason in RiskRejectionReason.__members__
        ):
            recorded: JsonObject = {
                key: timestamp(facts[key]).isoformat()
                for key in (
                    "prepared_at",
                    "outbox_claimed_at",
                    "dispatch_at",
                    "journal_revision_checked_at",
                    "guard_at",
                    "outcome_at",
                )
                if facts.get(key) is not None
            }
            for key in (
                "risk_journal_version",
                "claim_journal_version",
                "transport_journal_version",
            ):
                if type(facts.get(key)) is int:
                    recorded[key] = facts[key]
            elapsed_ms = (facts.get("admission_ms") or {}).get("transport_journal_check")
            if elapsed_ms is not None:
                recorded["journal_revision_check_ms"] = float(evidence_number(elapsed_ms))
            return {
                "ioc_outcome": "pre_post_rejected",
                "stage": "final_guard",
                "reason": reason,
                "post_started_at": None,
                "evidence": recorded,
            }
    return preflight


def scalp_execution_evidence(
    item: dict, detail: dict, *, native_stop_order: dict | None = None
) -> dict:
    """Tie real executions to the original guarded request; retain clock-domain latency."""
    try:
        proposal = item["proposal"]
        intent = next(
            order for order in detail["orders"] if order["intent_id"] == item["order_intent_id"]
        )
        request = intent["request"]
        if (
            detail["cycle"]["trade_cycle_id"] != item["trade_cycle_id"]
            or detail["cycle"]["environment"] != "demo"
            or detail["cycle"]["symbol"] != item["symbol"]
            or intent["environment"] != "demo"
            or request["admission_guard"] != proposal["admission_guard"]
            or any(
                request[key] != proposal[key]
                for key in ("symbol", "side", "order_type", "time_in_force", "order_filter")
            )
            or any(
                evidence_number(request[key], positive=True)
                != evidence_number(proposal[key], positive=True)
                for key in ("price", "qty")
            )
        ):
            raise ValueError
        entries, exits = detail["entry_fills"], detail["exit_fills"]
        for side, fills in (("Buy", entries), ("Sell", exits)):
            for fill in fills:
                if (
                    fill["side"] != side
                    or not fill["exec_id"]
                    or fill["environment"] != "demo"
                    or fill["symbol"] != item["symbol"]
                ):
                    raise ValueError
                evidence_number(fill["price"], positive=True)
                evidence_number(fill["qty"], positive=True)
                evidence_number(fill["fee"])
        entry_times = [timestamp(fill["exchange_time"]) for fill in entries]
        exit_times = [timestamp(fill["exchange_time"]) for fill in exits]
        if not entries or not exits or min(exit_times) < min(entry_times):
            raise ValueError
        as_of, valid_until = (
            timestamp(item["decision"]["as_of"]),
            timestamp(item["decision"]["valid_until"]),
        )
        orderbook = (
            _orderbook_execution_evidence(item, detail, intent, native_stop_order)
            if item["decision"]["strategy"] == "orderbook_imbalance"
            else {}
        )
    except (KeyError, StopIteration, TypeError, ValueError, ArithmeticError) as error:
        raise AcceptanceError("scalp_execution_evidence_incomplete") from error
    return {
        **orderbook,
        "signal_id": item["iteration_id"],
        "as_of": as_of.isoformat(),
        "valid_until": valid_until.isoformat(),
        "first_entry_at": min(entry_times).isoformat(),
        "last_entry_at": max(entry_times).isoformat(),
        "first_exit_at": min(exit_times).isoformat(),
        "signal_to_first_entry_seconds": (min(entry_times) - as_of).total_seconds(),
        "late_entry": max(entry_times) > valid_until,
        "entry_before_as_of": min(entry_times) < as_of,
    }


def load_resume(path: Path, base: str) -> dict:
    """Reject incomplete/legacy/terminal evidence before credentials or any write."""
    try:
        report = json.loads(path.read_text(encoding="utf-8"))
        if (
            not isinstance(report, dict)
            or report.get("evidence_version") != 1
            or report.get("status") != "running"
            or report.get("environment") != "demo"
            or report.get("source") != "real_application_autopilot"
            or report.get("base_url") != base
            or report.get("error_code")
            or not isinstance(report.get("start_requested"), bool)
            or not isinstance(report.get("observations"), list)
        ):
            raise ValueError
        started = timestamp(report["started_at"])
        deadline = timestamp(report["watch_deadline_at"])
        duration = report["watch_seconds"]
        if (
            type(duration) is not int
            or not 1 <= duration <= 90000
            or deadline != started + timedelta(seconds=duration)
            or started > now()
        ):
            raise ValueError
        current = configured_status(report["current"])
        before = report["balances_before"]
        if not isinstance(before, dict) or set(before) != set(
            wallet_assets(wallet_symbols(current))
        ):
            raise ValueError
        for value in before.values():
            if not isinstance(value, str):
                raise ValueError
            amount = Decimal(value)
            if not amount.is_finite() or amount < 0:
                raise ValueError
        baseline_at = timestamp(report["balances_before_at"])
        if not started <= baseline_at <= min(now(), deadline):
            raise ValueError
        target = report["run_id"]
        initial = configured_status(report["initial"])
        if not target or target != run_id(current):
            raise ValueError
        completed_iterations(current, report.get("completed_iterations", []))
        if report["start_requested"]:
            attempted_at = timestamp(report["start_attempt_recorded_at"])
            if run_id(initial) == target or not baseline_at <= attempted_at <= min(now(), deadline):
                raise ValueError
        elif run_id(initial) != target:
            raise ValueError
        for observation in report["observations"]:
            if observation["run_id"] != target or not started <= timestamp(
                observation["at"]
            ) <= min(now(), deadline):
                raise ValueError
    except (KeyError, TypeError, ValueError, ArithmeticError) as error:
        raise ValueError(
            "Evidence is not safe to resume; the original file was preserved."
        ) from error
    return report


async def run(args) -> int:
    if not args.allow_demo_orders:
        raise ValueError("Explicit --allow-demo-orders is required before credentials or network.")
    resume = getattr(args, "resume", False)
    if resume and args.start:
        raise ValueError("--resume and --start are mutually exclusive.")
    if not 1 <= args.watch_seconds <= 90000 or not 1 <= args.poll_seconds <= 60:
        raise ValueError("Bounded observation and polling durations are required.")
    url = httpx.URL(args.base_url)
    if (
        url.scheme != "http"
        or url.host not in {"localhost", "127.0.0.1"}
        or url.username
        or url.password
        or url.query
        or url.fragment
        or url.path not in {"", "/"}
    ):
        raise ValueError("An exact local HTTP application origin is required.")
    base = str(url).rstrip("/")
    if resume:
        report = load_resume(args.output, base)
    else:
        started_at = now()
        report = {
            "evidence_version": 1,
            "status": "running",
            "environment": "demo",
            "source": "real_application_autopilot",
            "base_url": base,
            "started_at": started_at.isoformat(),
            "watch_seconds": args.watch_seconds,
            "watch_deadline_at": (started_at + timedelta(seconds=args.watch_seconds)).isoformat(),
            "start_requested": args.start,
            "observations": [],
            "limitations": [
                "Functional DEMO acceptance does not establish strategy profitability."
            ],
        }
        save(args.output, report, create=True)
    deadline = timestamp(report["watch_deadline_at"])
    monotonic_deadline = time.monotonic() + max(0, (deadline - now()).total_seconds())

    def remaining() -> float:
        return min(monotonic_deadline - time.monotonic(), (deadline - now()).total_seconds())

    def persist() -> None:
        report["elapsed_seconds"] = round(
            (now() - timestamp(report["started_at"])).total_seconds(), 3
        )
        save(args.output, report)

    def transient(code: str, operation: str) -> None:
        errors = report.setdefault("transient_errors", [])
        if errors and errors[-1]["error_code"] == code and errors[-1]["operation"] == operation:
            errors[-1].update(last_at=now().isoformat(), count=errors[-1]["count"] + 1)
        else:
            errors.append(
                {"at": now().isoformat(), "error_code": code, "operation": operation, "count": 1}
            )
        persist()
        print(f"DEMO automatic acceptance: {code}", flush=True)

    def time_budget(until: float | None = None) -> float:
        available = remaining()
        if available <= 0:
            raise WatchExpired
        if until is not None:
            available = min(available, until - time.monotonic())
            if available <= 0:
                raise AcceptanceError("new_autopilot_run_not_observed")
        return available

    async def pause(seconds: float, until: float | None = None) -> None:
        if until is not None:
            seconds = min(seconds, 2)
        await asyncio.sleep(min(seconds, time_budget(until)))

    def timeout(until: float | None = None) -> float:
        return min(15, time_budget(until))

    if remaining() <= 0:
        report.update(status="incomplete", finished_at=now().isoformat())
        persist()
        return 3
    credentials = json.loads(args.credentials_file.read_text(encoding="utf-8-sig"))
    async with httpx.AsyncClient(
        base_url=base,
        timeout=15,
        follow_redirects=False,
        trust_env=False,
        headers={"Origin": base},
    ) as client:

        async def login(until: float | None = None) -> None:
            while True:
                try:
                    response = await client.post(
                        "/api/v1/auth/login",
                        json={
                            "username": credentials["username"],
                            "password": credentials["password"],
                        },
                        timeout=timeout(until),
                    )
                except httpx.TransportError:
                    transient("auth_transport_error", "login")
                else:
                    if response.status_code == 429:
                        transient("auth_rate_limited", "login")
                        retry = retry_after_seconds(response, args.poll_seconds)
                        await asyncio.sleep(min(retry, time_budget(until)))
                        continue
                    if response.status_code not in {502, 503, 504}:
                        if response.status_code != 200:
                            raise AcceptanceError("application_login_failed")
                        csrf = response.json().get("csrf_token")
                        if not isinstance(csrf, str) or not csrf:
                            raise AcceptanceError("application_csrf_unavailable")
                        client.headers["X-CSRF-Token"] = csrf
                        return
                    transient("auth_http_unavailable", "login")
                await pause(args.poll_seconds, until)

        async def read(path: str, operation: str, until: float | None = None) -> httpx.Response:
            reauthenticated = False
            while True:
                try:
                    result = await client.get(path, timeout=timeout(until))
                    timeout(until)
                except httpx.TransportError:
                    transient("read_transport_error", operation)
                else:
                    if result.status_code == 401:
                        if reauthenticated:
                            raise AcceptanceError("application_session_unavailable")
                        transient("application_session_expired", operation)
                        await login(until)
                        reauthenticated = True
                        continue
                    if result.status_code == 429:
                        transient("read_rate_limited", operation)
                        retry = retry_after_seconds(result, args.poll_seconds)
                        await asyncio.sleep(min(retry, time_budget(until)))
                        continue
                    if result.status_code not in {502, 503, 504}:
                        return result
                    transient("read_http_unavailable", operation)
                await pause(args.poll_seconds, until)

        async def status(until: float | None = None) -> dict[str, Any]:
            result = await read("/api/v1/autopilot", "status", until)
            if result.status_code != 200:
                raise AcceptanceError("autopilot_status_unavailable")
            return configured_status(result.json())

        async def started_run(previous_id: str | None) -> dict[str, Any]:
            # A slow selector can still commit the start after the HTTP client times out.
            until = time.monotonic() + _START_READBACK_SECONDS
            while True:
                current = await status(until)
                time_budget(until)
                target = run_id(current)
                if target and target != previous_id:
                    return current
                transient("start_readback_pending", "status")
                await pause(args.poll_seconds, until)

        async def balances(assets: tuple[str, ...]):
            result = await read("/api/v1/account/balances", "balances")
            if result.status_code != 200:
                raise AcceptanceError("application_balances_unavailable")
            payload = result.json()
            if payload.get("environment") != "demo" or payload.get("is_stale"):
                raise AcceptanceError("fresh_demo_balances_required")
            return {
                asset: sum(
                    (
                        Decimal(item["free"]) + Decimal(item["locked"])
                        for item in payload["items"]
                        if item["asset"] == asset
                    ),
                    Decimal(0),
                )
                for asset in assets
            }

        def require_run(current: dict) -> None:
            if run_id(current) != report["run_id"]:
                raise AcceptanceError("autopilot_run_changed")
            if signal_mode(current) != signal_mode(report["current"]):
                raise AcceptanceError("autopilot_signal_mode_changed")
            watch = configured_symbols(current)
            if set(watch) != set(configured_symbols(report["current"])) or set(
                wallet_assets(wallet_symbols(current))
            ) != set(before):
                raise AcceptanceError("autopilot_symbol_scope_changed")
            previous = report["current"]
            previous_windows, windows = _review_windows(previous), _review_windows(current)
            if previous_windows or windows:
                previous_control, control = previous["control"], current["control"]
                fixed = {"hour_selection", "selection_windows"}
                old_config = _configuration(previous)
                new_config = _configuration(current)
                if (
                    control.get("configuration_hash") != previous_control.get("configuration_hash")
                    or control["started_at"] != previous_control["started_at"]
                    or any(
                        old_config.get(key) != new_config.get(key)
                        for key in old_config.keys() | new_config.keys()
                        if key not in fixed
                    )
                    or len(windows) < len(previous_windows)
                    or any(
                        before_window != after_window
                        and not (
                            before_window["window_status"] == "pending"
                            and after_window["window_status"] == "resolved"
                        )
                        for before_window, after_window in zip(
                            previous_windows, windows, strict=False
                        )
                    )
                ):
                    raise AcceptanceError("autopilot_hour_selection_changed")
            elif _trade_scope(current) != _trade_scope(previous):
                raise AcceptanceError("autopilot_hour_selection_changed")

        async def observe():
            previous = None
            while True:
                timeout()
                result = await observe_once(previous)
                if isinstance(result, int):
                    return result
                previous = result
                await pause(args.poll_seconds)

        async def observe_ioc(iterations: list[JsonObject], state: str) -> None:
            ioc_outcomes = report.setdefault("ioc_outcomes", {})
            local_audit = None

            async def local_evidence(item: JsonObject, evidence: JsonObject) -> JsonObject:
                nonlocal local_audit
                if local_audit is None:
                    audit = await read(f"/api/v1/events?limit={_IOC_AUDIT_LIMIT}", "ioc_audit")
                    body = audit.json() if audit.status_code == 200 else {}
                    local_audit = body.get("items", []) if body.get("environment") == "demo" else []
                return _ioc_local_evidence(item, evidence, local_audit)

            def count_outcomes() -> None:
                report["ioc_outcome_counts"] = Counter(
                    row["ioc_outcome"] for row in ioc_outcomes.values()
                )

            count_outcomes()
            for item in iterations:
                if (item.get("decision") or {}).get("strategy") != "orderbook_imbalance":
                    continue
                iteration_id = item["iteration_id"]
                existing = ioc_outcomes.get(iteration_id, {}).get("ioc_outcome")
                if item.get("trade_cycle_id") and existing in _IOC_UNKNOWN_OUTCOMES:
                    del ioc_outcomes[iteration_id]
                    count_outcomes()
                    persist()
                proposal = item.get("proposal") or {}
                guard = proposal.get("admission_guard") or {}
                monitoring = (
                    item.get("status") == "monitoring"
                    and item.get("action") == "buy"
                    and item.get("order_intent_id")
                    and not item.get("trade_cycle_id")
                    and proposal.get("time_in_force") == "IOC"
                    and guard.get("source") == "scalp_v1"
                    and guard.get("signal_id") == iteration_id
                )
                terminal = item.get("status") == "skipped" and (
                    "entry_terminal_without_fills" in item.get("reason_codes", ())
                )
                pending_evidence = existing in _IOC_UNKNOWN_OUTCOMES or (
                    existing == "terminal_no_exchange_proof" and state in {"stopped", "completed"}
                )
                if not monitoring and not (terminal and (existing is None or pending_evidence)):
                    continue
                link = order_link_id_for(item["idempotency_key"])
                result = await read(f"/api/v1/orders/{link}", "ioc_order")
                if result.status_code != 200:
                    if terminal:
                        raise AcceptanceError("ioc_no_fill_evidence_incomplete")
                    continue
                order_payload = result.json()
                if monitoring:
                    evidence = _ioc_order_identity(item, order_payload)
                    if evidence["exchange_order_id"] or order_payload["fills"]:
                        if existing in _IOC_UNKNOWN_OUTCOMES:
                            del ioc_outcomes[iteration_id]
                            count_outcomes()
                            persist()
                        continue
                    if (
                        order_payload["item"]["status"] != "UNKNOWN_SUBMISSION"
                        or existing in _IOC_UNKNOWN_OUTCOMES
                    ):
                        continue
                    local = await local_evidence(item, evidence)
                    if local.get("ioc_outcome") not in _IOC_UNKNOWN_OUTCOMES:
                        continue
                    evidence.update(local)
                else:
                    evidence = _ioc_no_fill_evidence(item, order_payload)
                    if evidence["ioc_outcome"] == "terminal_no_exchange_proof":
                        local = await local_evidence(item, evidence)
                        if (
                            order_payload["item"]["status"] == "REJECTED"
                            or local.get("ioc_outcome") in _IOC_UNKNOWN_OUTCOMES
                        ):
                            evidence.update(local)
                ioc_outcomes[iteration_id] = evidence
                count_outcomes()
                persist()

        async def observe_once(previous):
            current = await status()
            require_run(current)
            control = current.get("control") or {}
            state = control.get("status")
            review = bool(_review_windows(current))
            iterations = [
                item for item in current["iterations"] if item["run_id"] == control.get("run_id")
            ]
            completed = completed_iterations(current, report.get("completed_iterations", []))
            pair_counts = completed_pair_counts(current, completed)
            summary = {
                "at": now().isoformat(),
                "run_id": control.get("run_id"),
                "state": state,
                "last_error": control.get("last_error"),
                "selection_windows": _review_windows(current),
                "iterations": [
                    {
                        key: item.get(key)
                        for key in (
                            "iteration_id",
                            "symbol",
                            "status",
                            "action",
                            "reason_codes",
                            "order_intent_id",
                            "trade_cycle_id",
                            "error_code",
                        )
                    }
                    for item in iterations
                ],
            }
            identity = json.dumps(
                {key: value for key, value in summary.items() if key != "at"}, sort_keys=True
            )
            if identity != previous:
                report["observations"].append(summary)
                # The application may attach upstream text to error fields. Do not print it.
                print("DEMO automatic acceptance: observation_saved", flush=True)
                previous = identity
            report.update(
                current=current,
                completed_iterations=completed,
                completed_cycles_by_symbol=pair_counts,
            )
            persist()
            if review:
                await observe_ioc(iterations, state)
            if review and state == "stopped":
                # The status history is bounded. An observed pending order does not
                # become terminal merely because it rolled off the latest page.
                seen = _observed_iterations(report)
                if any(
                    item.get("status") not in TERMINAL_ITERATION_STATUSES
                    and (item.get("order_intent_id") or item.get("action") == "buy")
                    for item in seen.values()
                ) or any(item["status"] not in TERMINAL_ITERATION_STATUSES for item in iterations):
                    return previous
            if review and state in {"stopped", "completed"}:
                report["stop_reason"] = (
                    "pilot_time_limit"
                    if control.get("last_error") == "pilot_time_limit"
                    else "cycle_quota"
                    if state == "completed"
                    else "operator_stop"
                )
            if (state == "completed" or (review and state == "stopped")) and completed:
                if not review and any(count == 0 for count in pair_counts.values()):
                    report["missing_symbols"] = [
                        symbol for symbol, count in pair_counts.items() if count == 0
                    ]
                    raise AcceptanceError("completed_pair_evidence_incomplete")
                runs = []
                signals = []
                latencies = []
                details = []
                for item in completed:
                    model_run = None
                    if signal_mode(current) == "llm":
                        if not isinstance(item.get("llm_run_id"), str) or not item["llm_run_id"]:
                            raise AcceptanceError("real_llm_evidence_incomplete")
                        result = await read(f"/api/v1/llm/runs/{item['llm_run_id']}", "llm_run")
                        if result.status_code != 200:
                            raise AcceptanceError("recorded_llm_run_unavailable")
                        payload = result.json()
                        model_run = payload.get("run", payload)
                    signal = completed_source_evidence(current, item, model_run)
                    if signal is None:
                        runs.append(model_run)
                    else:
                        signals.append(signal)
                    result = await read(f"/api/v1/trades/{item['trade_cycle_id']}", "trade_detail")
                    if result.status_code != 200 or not result.json().get("fills_complete"):
                        raise AcceptanceError("allocated_executions_unavailable")
                    detail = result.json()
                    if not detail.get("entry_fills") or not detail.get("exit_fills"):
                        raise AcceptanceError("automatic_entry_exit_fills_unavailable")
                    if signal is not None:
                        stop = None
                        if signal["strategy"] == "orderbook_imbalance":
                            entry_link = order_link_id_for(item["idempotency_key"])
                            link = DemoNativeStopProtection.link(entry_link)
                            if not any(
                                observed["order_link_id"] == link
                                for observed in detail.get("exchange_orders", ())
                            ):
                                # The trade detail includes exchange orders linked by fills.
                                # A cancelled stop can have no executions of its own.
                                result = await read(f"/api/v1/orders/{link}", "native_stop_order")
                                if result.status_code != 200:
                                    raise AcceptanceError("scalp_execution_evidence_incomplete")
                                stop = result.json()["item"]["order"]
                        latencies.append(
                            scalp_execution_evidence(item, detail, native_stop_order=stop)
                        )
                    details.append(detail)
                report.update(llm_runs=runs, market_signals=signals, trade_details=details)
                if signals:
                    report["latency_review"] = {
                        "status": "needs_attention"
                        if any(
                            item["late_entry"] or item["entry_before_as_of"] for item in latencies
                        )
                        else "recorded",
                        "signals": latencies,
                        "limitation": (
                            "Signal times use the application clock; fill times use exchange time. "
                            "The signal TTL gates the local POST, not the exchange fill; network "
                            "delay and bounded clock offset can produce a late entry timestamp."
                        ),
                    }
                persist()
                expected = expected_wallet_delta(
                    [
                        fill
                        for detail in details
                        for fill in [*detail["entry_fills"], *detail["exit_fills"]]
                    ],
                    wallet_symbols(current),
                )
                matched = False
                for attempt in range(12):
                    after = await balances(tuple(before))
                    actual = {asset: after[asset] - before[asset] for asset in before}
                    matched = all(
                        abs(actual[asset] - expected[asset]) <= Decimal("0.00000001")
                        for asset in expected
                    )
                    if matched:
                        break
                    if attempt < 11:
                        await pause(5)
                report["wallet_reconciliation"] = {
                    "passed": matched,
                    "expected_delta": {key: str(value) for key, value in expected.items()},
                    "actual_delta": {key: str(value) for key, value in actual.items()},
                    "balances_after": {key: str(value) for key, value in after.items()},
                }
                if not matched:
                    report.update(status="failed", error_code="wallet_reconciliation_mismatch")
                    save(args.output, report)
                    return 1
                verified = await status()
                require_run(verified)
                if (verified.get("control") or {}).get("status") != state or (
                    review
                    and any(
                        item.get("run_id") == report["run_id"]
                        and item.get("status") not in TERMINAL_ITERATION_STATUSES
                        for item in verified["iterations"]
                    )
                ):
                    raise AcceptanceError("autopilot_completion_changed")
                timeout()
                report.update(
                    status="passed",
                    completed_cycles=len(completed),
                    symbols=list(pair_counts),
                    completed_cycles_by_symbol=pair_counts,
                    llm_runs=runs,
                    finished_at=now().isoformat(),
                )
                save(args.output, report)
                return 0
            if state in {"paused", "failed", "stopped"} or (
                state == "completed" and (review or not pair_counts)
            ):
                if review and state in {"stopped", "completed"}:
                    seen = _observed_iterations(report).values()
                    outcomes = report["ioc_outcome_counts"].keys()
                    if "no_fill" in outcomes:
                        outcome = "ioc_no_fill"
                    elif outcomes & _IOC_UNKNOWN_OUTCOMES:
                        outcome = "ioc_submission_outcome_unknown"
                    elif "terminal_no_exchange_proof" in outcomes:
                        outcome = "terminal_no_exchange_proof"
                    elif "pre_post_rejected" in outcomes:
                        outcome = "entry_pre_post_rejected"
                    elif any("PROPOSAL_EXPIRED" in (item["reason_codes"] or ()) for item in seen):
                        outcome = "admission_expired"
                    elif any(item["action"] == "buy" for item in seen):
                        outcome = "entry_without_confirmed_cycle"
                    else:
                        outcome = "no_trade_signal_observed"
                    report["observation_outcome"] = outcome
                report.update(status="needs_attention", finished_at=now().isoformat())
                save(args.output, report)
                return 2
            return previous

        try:
            await login()
            if resume:
                before = {key: Decimal(value) for key, value in report["balances_before"].items()}
                report["resume_count"] = report.get("resume_count", 0) + 1
                persist()
            else:
                initial = await status()
                signal_mode(initial, starting=args.start)
                report["initial"] = initial
                before = await balances(wallet_assets(wallet_symbols(initial, starting=args.start)))
                report["balances_before"] = {key: str(value) for key, value in before.items()}
                report["balances_before_at"] = now().isoformat()
                persist()
                if args.start:
                    # Persist before POST. An unknown outcome is resolved only by readback.
                    report["start_attempt_recorded_at"] = now().isoformat()
                    persist()
                    try:
                        response = await client.post(
                            "/api/v1/autopilot/start", json={}, timeout=timeout()
                        )
                    except httpx.TransportError:
                        response = None
                        transient("start_outcome_unknown", "start")
                    if response is not None and response.status_code != 200:
                        if 500 <= response.status_code <= 599:
                            # The command can commit before the route's status read fails.
                            transient("start_outcome_unknown", "start")
                        else:
                            raise AcceptanceError("autopilot_admission_refused")
                current = await started_run(run_id(initial)) if args.start else await status()
                target = run_id(current)
                if not target:
                    raise AcceptanceError("new_autopilot_run_not_observed")
                if not args.start and target != run_id(initial):
                    raise AcceptanceError("autopilot_run_changed")
                report.update(run_id=target, current=current)
                persist()
            return await observe()
        except WatchExpired:
            report.update(
                status="incomplete",
                observation_outcome="observation_deadline",
                finished_at=now().isoformat(),
            )
            persist()
            return 3
        except (ValueError, KeyError, TypeError, ArithmeticError) as error:
            code = (
                str(error) if isinstance(error, AcceptanceError) else "acceptance_evidence_invalid"
            )
            report.update(status="failed", error_code=code, finished_at=now().isoformat())
            persist()
            raise AcceptanceError(code) from None


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--allow-demo-orders", action="store_true")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--start", action="store_true")
    mode.add_argument(
        "--resume", action="store_true", help="Resume the existing --output evidence."
    )
    parser.add_argument("--base-url", default="http://127.0.0.1:5175")
    parser.add_argument("--credentials-file", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--watch-seconds", type=int, default=3600)
    parser.add_argument("--poll-seconds", type=int, default=10)
    args = parser.parse_args()
    if not 1 <= args.watch_seconds <= 90000 or not 1 <= args.poll_seconds <= 60:
        parser.error("Bounded observation and polling durations are required.")
    try:
        raise SystemExit(asyncio.run(run(args)))
    except (ValueError, OSError, httpx.HTTPError) as error:
        # No auth headers, response body, credentials or upstream raw payload are printed.
        print(f"DEMO automatic acceptance error: {type(error).__name__}", flush=True)
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
