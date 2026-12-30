from copy import deepcopy
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from scripts.paper_soak import Worker, ledger_checks
from src.exceptions import RiskCheckRejected
from src.services.trading import order_link_id_for


@pytest.fixture
def ledger():
    buy = SimpleNamespace(
        exec_id="buy",
        order_id="order-buy",
        environment="paper",
        fee_asset="USDT",
        symbol="BTCUSDT",
        side="Buy",
        price=Decimal("82000.123"),
        qty=Decimal("0.00122"),
        fee=Decimal("0.100040"),
    )
    sell = SimpleNamespace(
        exec_id="sell",
        order_id="order-sell",
        environment="paper",
        fee_asset="USDT",
        symbol="BTCUSDT",
        side="Sell",
        price=Decimal("82100.12"),
        qty=Decimal("0.00122"),
        fee=Decimal("0.100162"),
    )
    snapshot = {
        "instruments": [{"symbol": "BTCUSDT", "quote_precision": 6}],
        "fills": [{"exec_id": "buy"}, {"exec_id": "sell"}],
        "orders": [
            {"acknowledgment": {"order_id": "order-buy"}},
            {"acknowledgment": {"order_id": "order-sell"}},
        ],
    }
    orders = [SimpleNamespace(order_id="order-buy"), SimpleNamespace(order_id="order-sell")]
    cycle = SimpleNamespace(
        status="CLOSED",
        entry_fill_ids=["buy"],
        exit_fill_ids=["sell"],
        fees_total=Decimal("0.200202"),
        realized_pnl=Decimal("-0.07820566"),
    )
    balances = [
        SimpleNamespace(asset="BTC", free=Decimal(0), locked=Decimal(0)),
        SimpleNamespace(asset="USDT", free=Decimal("9999.92179434"), locked=Decimal(0)),
    ]
    return snapshot, [buy, sell], orders, [cycle], balances


def test_ledger_checks_independently_reconcile_rounded_fees_pnl_and_balances(ledger):
    result = ledger_checks(*ledger)
    assert result["fees_usdt"] == "0.200202"
    assert result["realized_pnl_usdt"] == "-0.07820566"
    assert result["closed_cycles"] == 1
    assert result["duplicate_or_unaccounted_orders"] == 0
    assert result["duplicate_or_unaccounted_fills"] == 0


@pytest.mark.parametrize(
    ("fault", "message"),
    [
        ("duplicate_fill", "Duplicate execution"),
        ("unaccounted_fill", "Unaccounted fills"),
        ("unaccounted_order", "Unaccounted orders"),
        ("wrong_fee", "Fee mismatch"),
        ("wrong_balance", "Balance mismatch"),
        ("wrong_pnl", "Cycle fee/PnL mismatch"),
        ("reused_fill", "reused across cycles"),
        ("negative_reservation", "Negative balance"),
    ],
)
def test_ledger_checks_detect_accounting_failures(ledger, fault, message):
    snapshot, fills, orders, cycles, balances = deepcopy(ledger)
    if fault == "duplicate_fill":
        fills.append(fills[0])
    elif fault == "unaccounted_fill":
        fills.pop()
    elif fault == "unaccounted_order":
        orders.pop()
    elif fault == "wrong_fee":
        fills[0].fee = Decimal("0.2")
    elif fault == "wrong_balance":
        balances[1].free += Decimal(1)
    elif fault == "wrong_pnl":
        cycles[0].realized_pnl += Decimal(1)
    elif fault == "reused_fill":
        cycles.append(cycles[0])
    else:
        balances[1].locked = Decimal("-1")
    with pytest.raises(AssertionError, match=message):
        ledger_checks(snapshot, fills, orders, cycles, balances)


async def test_new_connection_waits_for_new_source_data_even_if_cached_replay_is_fresh(monkeypatch):
    connected_at = datetime.now(UTC)
    source_time = [connected_at - timedelta(seconds=1)]
    waits = []
    cache = SimpleNamespace(
        is_stale=lambda _: False,
        ticker=lambda _: SimpleNamespace(observed_at=source_time[0]),
        book_snapshot=lambda _: SimpleNamespace(exchange_time=source_time[0]),
    )
    worker = SimpleNamespace(feed=SimpleNamespace(cache=cache))

    async def receive_new_public_data(_):
        waits.append(True)
        source_time[0] = connected_at

    monkeypatch.setattr("scripts.paper_soak.asyncio.sleep", receive_new_public_data)
    await Worker.wait_fresh(worker, not_before=connected_at)
    assert waits == [True]


@pytest.mark.parametrize("prior", ["absent", "intent", "order", "fill"])
async def test_guard_retry_requires_proven_absence_and_retains_same_key(monkeypatch, prior):
    key = "one-stable-admission-key"
    link = order_link_id_for(key)
    snapshot = {"orders": [], "fills": []}
    if prior == "order":
        snapshot["orders"] = [{"request": {"order_link_id": link}}]
    elif prior == "fill":
        snapshot["fills"] = [{"order_link_id": link}]
    previous = None if prior != "intent" else SimpleNamespace(status="UNKNOWN_SUBMISSION")
    journal = SimpleNamespace(get_order_journal=AsyncMock(return_value=previous))

    class Session:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            pass

        async def get(self, *_):
            return SimpleNamespace(snapshot=snapshot)

    prepare = AsyncMock(
        side_effect=[RiskCheckRejected("TIME_SYNC"), SimpleNamespace(intent_id="one")]
    )
    worker = SimpleNamespace(
        runtime=SimpleNamespace(prepare=prepare), sessions=Session, guard_events=[]
    )
    monkeypatch.setattr("scripts.paper_soak.TradingJournalRepository", lambda _: journal)
    monkeypatch.setattr("scripts.paper_soak.asyncio.sleep", AsyncMock())
    if prior == "absent":
        result = await Worker.prepare_with_recovery(worker, "request", key=key)
        assert result.intent_id == "one"
        assert prepare.await_count == 2
        assert [call.kwargs["key"] for call in prepare.await_args_list] == [key, key]
        assert worker.guard_events[0]["no_intent_order_or_fill"] is True
        assert worker.guard_events[1]["event"] == "admission_recovered"
    else:
        with pytest.raises(AssertionError, match="Retry refused"):
            await Worker.prepare_with_recovery(worker, "request", key=key)
        assert prepare.await_count == 1


async def test_unknown_submission_guard_is_never_retried():
    prepare = AsyncMock(side_effect=RiskCheckRejected("UNKNOWN_SUBMISSION_PENDING"))
    worker = SimpleNamespace(runtime=SimpleNamespace(prepare=prepare), guard_events=[])
    with pytest.raises(RiskCheckRejected):
        await Worker.prepare_with_recovery(worker, "request", key="key")
    assert prepare.await_count == 1
