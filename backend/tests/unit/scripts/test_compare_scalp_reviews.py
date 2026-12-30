from datetime import timedelta
from decimal import Decimal

from scripts.compare_scalp_reviews import Setup, _half
from scripts.compare_scalp_windows import BuyObservation
from tests.unit.domain import test_scalping as facts


def test_control_prices_matching_horizons_and_counts_one_buy_per_pair_minute():
    close = facts.NOW.replace(second=0, microsecond=0)
    at = close + timedelta(seconds=30)
    entry_at = at + timedelta(seconds=5)
    observation = BuyObservation(
        at=at,
        best_ask=Decimal("100"),
        instrument=facts.instrument(),
        exit_slippage_bps=Decimal("1"),
        taker_fee=Decimal("0.001"),
        sellable_quantity=Decimal("0.0999"),
        dust_quantity=Decimal("0"),
        entry_cost_quote=Decimal("10"),
    )
    setup = Setup(
        facts.SYMBOL,
        ("impulse", "rebound"),
        (close - timedelta(minutes=1)).isoformat(),
        observation,
        Decimal("100"),
        Decimal("0.1"),
        at + timedelta(seconds=10),
    )
    snapshots = []
    for offset, ask, qty in (
        (0, "100", "1"),
        (60, "101", "1"),
        (180, "100", "0.01"),
        (300, "99", "1"),
    ):
        time = entry_at + timedelta(seconds=offset)
        snapshots.append((time, facts.book(time, ask=Decimal(ask), quantity=Decimal(qty))))
    books = {facts.SYMBOL: snapshots}
    times = {facts.SYMBOL: [time for time, _ in snapshots]}

    report, _ = _half(
        {},
        close,
        close,
        close + timedelta(minutes=10),
        [setup, setup],
        books,
        times,
        set(),
        all_pairs=True,
    )

    assert report["buy_minutes"] == report["potential_full_entry"] == 1
    assert report["entry_delay_seconds"] == {"mean": 5.0, "max": 5.0}
    assert report["signal_age"]["at_most_30_seconds"]["buy_minutes"] == 1
    assert report["signal_age"]["over_30_seconds"]["buy_minutes"] == 0
    assert report["hold_seconds"]["60"]["modeled_positive_exits"] == 1
    assert report["hold_seconds"]["60"]["paired"]["modeled_exits"] == 0
    assert report["hold_seconds"]["180"]["no_exit_mark"] == 1
    assert report["hold_seconds"]["300"]["modeled_exits"] == 1
    assert report["best_observed_net_180"]["nonnegative"] == 1

    selected, _ = _half(
        {facts.SYMBOL: "rebound"},
        close,
        close,
        close + timedelta(minutes=10),
        [setup],
        books,
        times,
        set(),
    )
    assert selected["buy_minutes"] == 1


def test_selection_exclusions_separate_pair_strategy_and_activation():
    close = facts.NOW.replace(second=0, microsecond=0)
    setups = []
    for index, (symbol, strategy) in enumerate(
        ((facts.SYMBOL, "rebound"), ("BTCUSDT", "impulse"), (facts.SYMBOL, "impulse"))
    ):
        at = close + timedelta(minutes=index, seconds=31)
        observation = BuyObservation(
            at,
            Decimal("100"),
            facts.instrument(symbol=symbol),
            Decimal("1"),
            Decimal("0.001"),
            Decimal("0.0999"),
            Decimal(0),
            Decimal("10"),
        )
        setups.append(
            Setup(
                symbol,
                (strategy,),
                (at.replace(second=0) - timedelta(minutes=1)).isoformat(),
                observation,
                Decimal("100"),
                Decimal("0.1"),
                at + timedelta(seconds=10),
            )
        )
    end = close + timedelta(minutes=5)
    report, _ = _half({facts.SYMBOL: "impulse"}, close, close, end, setups, {}, {}, set())
    assert report["selection_exclusions"] == {"pair_not_selected": 1, "strategy_not_selected": 1}
    assert report["signal_age"]["over_30_seconds"]["no_entry_snapshot"] == 1

    pending, _ = _half(
        {facts.SYMBOL: "impulse"}, close + timedelta(minutes=3), close, end, setups, {}, {}, set()
    )
    assert pending["selection_exclusions"] == {"before_activation": 3}
