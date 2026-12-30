"""Scalp settings expose bounded hypotheses, without exchange permissions."""

from decimal import Decimal

import pytest
from pydantic import ValidationError
from src.core.scalping_settings import ScalpSettings


def test_default_scalp_hypotheses_are_explicit():
    policy = ScalpSettings(_env_file=None)
    assert policy.ttl_seconds == 10
    assert policy.max_book_age_seconds == 3
    assert policy.max_candle_age_seconds == 75
    assert policy.flow_window_seconds == 30
    assert policy.min_flow_trades == 5
    assert policy.flow_buy_ratio == Decimal("0.55")
    assert (policy.tp_min_bps, policy.tp_max_bps) == (Decimal(35), Decimal(80))
    assert (policy.sl_min_bps, policy.sl_max_bps) == (Decimal(15), Decimal(40))
    assert policy.min_net_target_bps == 8
    assert policy.entry_slippage_bps == policy.exit_slippage_bps == 1
    assert policy.model_config["hide_input_in_errors"] is True


def test_scalp_environment_values_keep_decimal_precision(monkeypatch):
    monkeypatch.setenv("SCALP_FLOW_BUY_RATIO", "0.61")
    monkeypatch.setenv("SCALP_ENTRY_SLIPPAGE_BPS", "0.75")
    policy = ScalpSettings(_env_file=None)
    assert policy.flow_buy_ratio == Decimal("0.61")
    assert policy.entry_slippage_bps == Decimal("0.75")


@pytest.mark.parametrize(
    "values",
    [
        {"tp_min_bps": 81},
        {"sl_min_bps": 41},
        {"tp_max_bps": 40},
        {"max_atr_bps": 41},
        {"flow_buy_ratio": "NaN"},
        {"flow_buy_ratio": "0.49"},
        {"min_flow_trades": 4},
        {"max_book_age_seconds": 0},
        {"ttl_seconds": 0},
        {"ttl_seconds": 60, "max_candle_age_seconds": 30},
        {"min_depth_multiple": "Infinity"},
        {"sl_min_bps": -1},
    ],
)
def test_incoherent_or_nonfinite_scalp_policy_is_rejected(values):
    with pytest.raises(ValidationError):
        ScalpSettings(_env_file=None, **values)
