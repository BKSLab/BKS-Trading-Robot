"""Fast history requires its own injected verified clock; LLM composition stays compatible."""

from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from src.core.autopilot_settings import AutopilotSettings
from src.dependencies import autopilot
from tests.unit.dependencies.test_llm_runtime import settings as fingerprint_settings


def configuration(*, mode="scalp_demo", enabled=True):
    settings = fingerprint_settings()
    fast = (
        {}
        if mode == "llm"
        else {
            "interval_seconds": 5,
            "poll_seconds": 1,
            "entry_timeout_seconds": 10,
            "max_hold_seconds": 180,
            "max_price_deviation_percent": ".05",
        }
    )
    settings.autopilot = AutopilotSettings(
        _env_file=None, enabled=enabled, signal_mode=mode, **fast
    )
    settings.trading = SimpleNamespace(bulk_command_limit=1)
    return settings


def build(settings, *, history=None, history_now=None, exchange_clock=None):
    return autopilot.build_autopilot(
        settings,
        sessions=Mock(),
        runtime=Mock(environment="demo"),
        analysis=Mock(),
        market=Mock(),
        instruments=Mock(),
        context=Mock(),
        history_market=history,
        history_utc_now=history_now,
        history_clock=exchange_clock,
    )


@pytest.mark.parametrize("mode", ["scalp_demo", "scalp_shadow"])
def test_fast_composition_passes_verified_history_clock_without_replacing_host_time(
    monkeypatch, mode
):
    history_clock = Mock(return_value=datetime(2030, 1, 20, 12, 0, 57, tzinfo=UTC))
    constructor = Mock(wraps=autopilot.ScalpSignalService)
    monkeypatch.setattr(autopilot, "ScalpSignalService", constructor)
    service = build(configuration(mode=mode), history=Mock(), history_now=history_clock)
    assert service._signals is not None
    assert constructor.call_args.kwargs["history_utc_now"] is history_clock
    assert constructor.call_args.kwargs["refresh_history_clock"] is None
    history_clock.assert_not_called()  # Freshness is checked when collecting facts, not at startup.


@pytest.mark.parametrize("mode", ["scalp_demo", "scalp_shadow"])
@pytest.mark.parametrize("missing", ["clock", "gateway"])
def test_enabled_fast_composition_never_substitutes_a_host_clock(mode, missing):
    with pytest.raises(ValueError, match="verified exchange clock"):
        build(
            configuration(mode=mode),
            history=None if missing == "gateway" else Mock(),
            history_now=None if missing == "clock" else Mock(),
        )


def test_disabled_fast_profile_without_verified_history_is_unavailable(monkeypatch):
    constructor = Mock()
    monkeypatch.setattr(autopilot, "ScalpSignalService", constructor)
    service = build(configuration(enabled=False), history=Mock())
    assert service._signals is None
    constructor.assert_not_called()


def test_legacy_llm_composition_requires_no_new_history_clock(monkeypatch):
    constructor = Mock()
    monkeypatch.setattr(autopilot, "ScalpSignalService", constructor)
    settings = configuration(mode="llm")
    service = autopilot.build_autopilot(
        settings, Mock(), Mock(environment="demo"), Mock(), Mock(), Mock(), Mock()
    )
    assert service._signals is None
    constructor.assert_not_called()


def test_execution_uses_verified_exchange_now_for_book_time(monkeypatch):
    execution = Mock(wraps=autopilot.AutopilotExecutionAdapter)
    monkeypatch.setattr(autopilot, "AutopilotExecutionAdapter", execution)
    clock = Mock()
    build(configuration(), history=Mock(), exchange_clock=clock)
    assert execution.call_args.kwargs["exchange_utc_now"] is clock.now
    clock.now.assert_not_called()
