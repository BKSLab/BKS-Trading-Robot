"""The DEMO preparation cannot import mainnet credentials or overwrite other profiles."""

import json
from decimal import Decimal
from pathlib import Path
from unittest.mock import Mock

import pytest
from dotenv import dotenv_values
from scripts import prepare_demo_autopilot
from src.core.autopilot_settings import AutopilotSettings
from src.core.settings import RiskSettings


def _profile(tmp_path: Path, monkeypatch):
    monkeypatch.setattr(prepare_demo_autopilot, "ROOT", tmp_path)
    destination = tmp_path / ".local/demo/backend.env"
    destination.parent.mkdir(parents=True)
    destination.write_text(
        "POSTGRES_DB=bks_trading_demo\nBYBIT_DEMO_API_KEY=demo-test\n"
        "BYBIT_DEMO_API_SECRET=demo-secret\nAUTH_ADMIN_PASSWORD_HASH=existing-hash\n",
        encoding="utf-8",
    )
    source = tmp_path / "source.env"
    source.write_text(
        "LLM_ENABLED=true\nLLM_API_KEY=llm-test\nLLM_DAILY_BUDGET=500\n"
        "BYBIT_LIVE_API_KEY=never-copy\nBYBIT_LIVE_API_SECRET=never-copy-secret\n",
        encoding="utf-8",
    )
    return destination, source


def test_configure_selects_only_llm_settings_and_preserves_original(tmp_path, monkeypatch):
    destination, source = _profile(tmp_path, monkeypatch)
    original = destination.read_text(encoding="utf-8")
    prepare_demo_autopilot.configure(destination, source, enabled=True)
    values = dotenv_values(destination)
    assert values["AUTOPILOT_ENABLED"] == values["LLM_ENABLED"] == "true"
    assert values["LLM_API_KEY"] == "llm-test"
    assert values["LLM_DAILY_BUDGET"] == "500"
    assert values["BYBIT_DEMO_API_KEY"] == "demo-test"
    assert "BYBIT_LIVE_API_KEY" not in values and "BYBIT_LIVE_API_SECRET" not in values
    assert destination.with_suffix(".env.before-autopilot").read_text(encoding="utf-8") == original
    prepare_demo_autopilot.configure(destination, source, enabled=True, max_cycles=3)
    assert dotenv_values(destination)["AUTOPILOT_MAX_COMPLETED_CYCLES"] == "3"
    assert destination.with_suffix(".env.before-autopilot").read_text(encoding="utf-8") == original


def test_configure_rejects_other_destinations_before_writing(tmp_path, monkeypatch):
    destination, source = _profile(tmp_path, monkeypatch)
    with pytest.raises(ValueError, match="isolated"):
        prepare_demo_autopilot.configure(destination.parent / "other.env", source, enabled=True)
    assert not (destination.parent / "other.env").exists()


def test_invalid_size_preserves_existing_configuration(tmp_path, monkeypatch):
    destination, source = _profile(tmp_path, monkeypatch)
    original = destination.read_bytes()
    with pytest.raises(ValueError):
        prepare_demo_autopilot.configure(destination, source, enabled=True, max_cycles=0)
    assert destination.read_bytes() == original


def test_shadow_profile_does_not_import_provider_key_and_flattens_signal_settings(
    tmp_path, monkeypatch
):
    destination, source = _profile(tmp_path, monkeypatch)
    prepare_demo_autopilot.configure(
        destination,
        source,
        enabled=True,
        signal_mode="scalp_shadow",
        max_run_seconds=300,
    )
    values = dotenv_values(destination)
    assert values["AUTOPILOT_SIGNAL_MODE"] == "scalp_shadow"
    assert values["AUTOPILOT_INTERVAL_SECONDS"] == "5"
    assert values["AUTOPILOT_ENTRY_TIMEOUT_SECONDS"] == "10"
    assert values["AUTOPILOT_MAX_HOLD_SECONDS"] == "300"
    assert values["TRADING_RUNTIME_INTERVAL_SECONDS"] == "1"
    assert values["SCALP_TTL_SECONDS"] == "10"
    assert "AUTOPILOT_SCALP" not in values and "LLM_API_KEY" not in values
    assert values["LLM_ENABLED"] == "false"


def test_dual_scalp_profile_roundtrips_symbols_and_keeps_other_limits_and_credentials(
    tmp_path, monkeypatch
):
    destination, source = _profile(tmp_path, monkeypatch)
    with destination.open("a", encoding="utf-8") as stream:
        stream.write(
            "LLM_ENABLED=true\nLLM_API_KEY=existing-provider-key\nLLM_DAILY_BUDGET=7.5\n"
            "RISK_MAX_DAILY_LOSS=1\nRISK_MAX_ORDER_NOTIONAL=10\n"
            "RISK_MAX_OPEN_POSITIONS=1\nTRADING_RUNTIME_INTERVAL_SECONDS=5\n"
            "UNRELATED_KEY=keep-this\n"
        )
    original = destination.read_text(encoding="utf-8")
    prepare_demo_autopilot.configure(
        destination,
        source,
        enabled=True,
        signal_mode="scalp_demo",
        symbols=("BTCUSDT", "ETHUSDT"),
        target_notional=Decimal("10"),
    )
    values = dotenv_values(destination)
    assert json.loads(values["AUTOPILOT_SYMBOLS"]) == ["BTCUSDT", "ETHUSDT"]
    assert values["AUTOPILOT_MAX_POSITIONS"] == values["RISK_MAX_OPEN_POSITIONS"] == "2"
    assert values["AUTOPILOT_TARGET_NOTIONAL"] == values["AUTOPILOT_MAX_ENTRY_NOTIONAL"] == "10"
    assert values["AUTOPILOT_MAX_COMPLETED_CYCLES"] == "2"
    assert values["RISK_MAX_DAILY_LOSS"] == "1"
    assert values["RISK_MAX_ORDER_NOTIONAL"] == "10"
    assert values["LLM_API_KEY"] == "existing-provider-key"
    assert values["LLM_DAILY_BUDGET"] == "7.5" and values["UNRELATED_KEY"] == "keep-this"
    assert values["BYBIT_DEMO_API_KEY"] == "demo-test"
    assert values["BYBIT_DEMO_API_SECRET"] == "demo-secret"
    assert values["AUTH_ADMIN_PASSWORD_HASH"] == "existing-hash"
    assert destination.with_suffix(".env.before-autopilot").read_text(encoding="utf-8") == original
    restored = AutopilotSettings(_env_file=destination)
    assert restored.trading_symbols == ("BTCUSDT", "ETHUSDT") and restored.cycles_per_symbol == 1
    risk = RiskSettings(_env_file=destination)
    assert risk.risk_max_open_positions == 2
    assert risk.risk_max_daily_loss == Decimal("1")
    assert risk.risk_max_order_notional == Decimal("10")
    assert destination.read_text(encoding="utf-8").count("RISK_MAX_OPEN_POSITIONS=") == 1


def test_single_symbol_defaults_and_return_from_dual_reset_only_position_scope(
    tmp_path, monkeypatch
):
    destination, source = _profile(tmp_path, monkeypatch)
    prepare_demo_autopilot.configure(
        destination,
        source,
        enabled=True,
        signal_mode="scalp_demo",
        symbols=("BTCUSDT", "ETHUSDT"),
    )
    prepare_demo_autopilot.configure(
        destination,
        source,
        enabled=True,
        signal_mode="scalp_demo",
        symbol="BTCUSDT",
    )
    values = dotenv_values(destination)
    assert values["AUTOPILOT_SYMBOL"] == "BTCUSDT" and values["AUTOPILOT_SYMBOLS"] == "[]"
    assert values["AUTOPILOT_TARGET_NOTIONAL"] == "8"
    assert values["AUTOPILOT_MAX_POSITIONS"] == values["RISK_MAX_OPEN_POSITIONS"] == "1"
    assert values["AUTOPILOT_MAX_COMPLETED_CYCLES"] == "1"


@pytest.mark.parametrize(
    "overrides",
    [
        {"signal_mode": "llm"},
        {"symbols": ("ETHUSDT", "ETHUSDT")},
        {"max_cycles": 1},
        {"max_cycles": 3},
        {"target_notional": Decimal("10.01")},
    ],
)
def test_invalid_dual_profile_cannot_modify_the_existing_file(tmp_path, monkeypatch, overrides):
    destination, source = _profile(tmp_path, monkeypatch)
    original = destination.read_bytes()
    options = {"signal_mode": "scalp_demo", "symbols": ("BTCUSDT", "ETHUSDT"), **overrides}
    with pytest.raises(ValueError):
        prepare_demo_autopilot.configure(destination, source, enabled=True, **options)
    assert destination.read_bytes() == original
    assert not destination.with_suffix(".env.before-autopilot").exists()
    assert not destination.with_suffix(".env.autopilot-tmp").exists()


@pytest.mark.parametrize("dual", [False, True])
def test_cli_passes_single_or_dual_scope_without_running_configuration(monkeypatch, dual):
    configure = Mock()
    monkeypatch.setattr(prepare_demo_autopilot, "configure", configure)
    scope = (
        ["--symbols", "BTCUSDT", "ETHUSDT", "--target-notional", "10"]
        if dual
        else ["--symbol", "BTCUSDT"]
    )
    monkeypatch.setattr(
        "sys.argv", ["prepare_demo_autopilot.py", "--signal-mode", "scalp_demo", *scope]
    )
    prepare_demo_autopilot.main()
    arguments = configure.call_args.kwargs
    assert arguments["symbols"] == (("BTCUSDT", "ETHUSDT") if dual else ())
    assert arguments["target_notional"] == (Decimal("10") if dual else Decimal("8"))
    assert arguments["max_cycles"] is None
    assert arguments["symbol"] == ("ETHUSDT" if dual else "BTCUSDT")


def test_cli_rejects_ambiguous_symbol_flags_without_configuring(monkeypatch):
    configure = Mock()
    monkeypatch.setattr(prepare_demo_autopilot, "configure", configure)
    monkeypatch.setattr(
        "sys.argv",
        ["prepare_demo_autopilot.py", "--symbol", "ETHUSDT", "--symbols", "BTCUSDT", "ETHUSDT"],
    )
    with pytest.raises(SystemExit) as error:
        prepare_demo_autopilot.main()
    assert error.value.code == 2
    configure.assert_not_called()
