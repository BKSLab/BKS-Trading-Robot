"""Explicitly configure the existing isolated DEMO for bounded automatic runs.

This command copies only validated LLM settings, never mainnet keys, and sends no orders.
The separate authenticated start command is still required after deployment.
"""

import argparse
import json
import os
from decimal import Decimal
from pathlib import Path
from typing import Literal

from dotenv import dotenv_values
from src.core.autopilot_settings import AutopilotSettings
from src.core.llm_settings import LlmSettings
from src.core.scalping_settings import ScalpSettings

ROOT = Path(__file__).resolve().parents[2]


def configure(
    destination: Path,
    source: Path,
    *,
    enabled: bool,
    max_cycles: int | None = None,
    max_hold_seconds: int | None = None,
    max_run_seconds: int = 3600,
    interval_seconds: int | None = None,
    signal_mode: Literal["llm", "scalp_shadow", "scalp_demo"] = "llm",
    symbol: Literal["ETHUSDT", "BTCUSDT"] = "ETHUSDT",
    symbols: tuple[Literal["ETHUSDT", "BTCUSDT"], ...] = (),
    target_notional: Decimal = Decimal("8"),
) -> None:
    if destination.resolve() != (ROOT / ".local/demo/backend.env").resolve():
        raise ValueError("Only the existing isolated .local/demo/backend.env may be configured.")
    existing = dotenv_values(destination, interpolate=False)
    if (
        existing.get("POSTGRES_DB") != "bks_trading_demo"
        or not existing.get("BYBIT_DEMO_API_KEY")
        or not existing.get("BYBIT_DEMO_API_SECRET")
        or not existing.get("AUTH_ADMIN_PASSWORD_HASH")
    ):
        raise ValueError("Prepare a complete isolated DEMO profile first.")
    values = dotenv_values(source if signal_mode == "llm" else destination, interpolate=False)
    llm_values = {
        key.removeprefix("LLM_").lower(): value
        for key, value in values.items()
        if key.startswith("LLM_") and value is not None
    }
    # An omitted key must never fall back to another profile's .env or process key.
    llm = LlmSettings(_env_file=None, api_key=llm_values.pop("api_key", None), **llm_values)
    if (
        enabled
        and signal_mode == "llm"
        and (not llm.api_key or not llm.api_key.get_secret_value().strip())
    ):
        raise ValueError("A configured LLM key is required; no credential was copied.")
    policy = AutopilotSettings(
        _env_file=None,
        enabled=enabled,
        signal_mode=signal_mode,
        symbol=symbol,
        symbols=symbols,
        target_notional=target_notional,
        max_positions=len(symbols or (symbol,)),
        scalp=ScalpSettings(
            _env_file=None,
            **{
                key.removeprefix("SCALP_").lower(): value
                for key, value in existing.items()
                if key.startswith("SCALP_") and value is not None
            },
        ),
        max_completed_cycles=max_cycles if max_cycles is not None else len(symbols or (symbol,)),
        max_hold_seconds=max_hold_seconds
        if max_hold_seconds is not None
        else (1800 if signal_mode == "llm" else 300),
        max_run_seconds=max_run_seconds,
        interval_seconds=interval_seconds
        if interval_seconds is not None
        else (300 if signal_mode == "llm" else 5),
        poll_seconds=2 if signal_mode == "llm" else 0.5,
        cooldown_seconds=300 if signal_mode == "llm" else 30,
        entry_timeout_seconds=120 if signal_mode == "llm" else 10,
        max_price_deviation_percent="0.5" if signal_mode == "llm" else "0.05",
    )
    selected: dict[str, str] = {
        "LLM_" + key.upper(): str(value).lower() if isinstance(value, bool) else str(value)
        for key, value in llm.model_dump(mode="json", exclude={"api_key"}).items()
    }
    selected["LLM_ENABLED"] = (
        "true" if (enabled and (signal_mode == "llm" or llm.enabled)) else "false"
    )
    if llm.api_key:
        selected["LLM_API_KEY"] = llm.api_key.get_secret_value()
    selected.update(
        {
            "AUTOPILOT_" + key.upper(): str(value).lower()
            if isinstance(value, bool)
            else json.dumps(value, separators=(",", ":"))
            if isinstance(value, list)
            else str(value)
            for key, value in policy.model_dump(
                mode="json", exclude={"scalp", "strategy_config_hash"}
            ).items()
        }
    )
    selected.update(
        {
            "SCALP_" + key.upper(): str(value)
            for key, value in policy.scalp.model_dump(mode="json").items()
        }
    )
    if signal_mode != "llm":
        selected["TRADING_RUNTIME_INTERVAL_SECONDS"] = "1"
        selected["RISK_MAX_OPEN_POSITIONS"] = str(policy.max_positions)
    if any("\n" in value or "\r" in value or "'" in value for value in selected.values()):
        raise ValueError("Unsupported configuration characters; existing file was preserved.")
    original = destination.read_text(encoding="utf-8")
    prefixes = ("LLM_", "AUTOPILOT_", "SCALP_") + (
        ("TRADING_RUNTIME_INTERVAL_SECONDS=", "RISK_MAX_OPEN_POSITIONS=")
        if signal_mode != "llm"
        else ()
    )
    keep = [line for line in original.splitlines() if not line.startswith(prefixes)]
    output = (
        "\n".join(keep)
        + "\n"
        + "".join(f"{key}='{value}'\n" for key, value in sorted(selected.items()))
    )
    backup = destination.with_suffix(".env.before-autopilot")
    if not backup.exists():
        descriptor = os.open(backup, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as stream:
            stream.write(original)
    temporary = destination.with_suffix(".env.autopilot-tmp")
    descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as stream:
            stream.write(output)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, destination)
    finally:
        temporary.unlink(missing_ok=True)
    print("Configured isolated DEMO; automatic trading requires an authenticated start.")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--enable", action="store_true")
    parser.add_argument("--max-cycles", type=int)
    parser.add_argument("--max-hold-seconds", type=int)
    parser.add_argument("--max-run-seconds", type=int, default=3600)
    parser.add_argument("--interval-seconds", type=int)
    instruments = parser.add_mutually_exclusive_group()
    instruments.add_argument("--symbol", choices=("BTCUSDT", "ETHUSDT"), default="ETHUSDT")
    instruments.add_argument("--symbols", nargs="+", choices=("BTCUSDT", "ETHUSDT"))
    parser.add_argument("--target-notional", type=Decimal, default=Decimal("8"))
    parser.add_argument(
        "--signal-mode", choices=("llm", "scalp_shadow", "scalp_demo"), default="llm"
    )
    args = parser.parse_args()
    configure(
        ROOT / ".local/demo/backend.env",
        ROOT / "backend/.env",
        enabled=args.enable,
        max_cycles=args.max_cycles,
        max_hold_seconds=args.max_hold_seconds,
        max_run_seconds=args.max_run_seconds,
        interval_seconds=args.interval_seconds,
        signal_mode=args.signal_mode,
        symbol=args.symbol,
        symbols=tuple(args.symbols or ()),
        target_notional=args.target_notional,
    )


if __name__ == "__main__":
    main()
