"""Exact paper snapshots restore safely and reject incompatible/corrupt data."""

from copy import deepcopy
from decimal import Decimal

import pytest
from src.domain.trading.models import Fill
from src.infrastructure.paper import PaperExecutionConfig, PaperExecutionSimulator
from src.infrastructure.paper.state import PaperStateUnavailableError, snapshot_digest
from tests.unit.infrastructure.test_paper_execution_simulator import (
    instrument,
    request,
)
from tests.unit.infrastructure.test_paper_execution_simulator import (
    market as market_fixture,
)

market = market_fixture


def _restore(cache, clock, payload) -> PaperExecutionSimulator:
    restored = PaperExecutionSimulator(
        cache,
        [instrument()],
        {},
        config=PaperExecutionConfig(taker_fee_rate=Decimal("0.002")),
        utc_now=clock,
    )
    restored.restore_snapshot(payload)
    return restored


async def test_snapshot_roundtrip_keeps_exact_money_ids_events_and_shared_liquidity(market) -> None:
    simulator, cache, clock = market
    original = request(qty="2", price="100")
    ack = await simulator.submit(original)
    await simulator.amend(order_link_id="link-1", symbol="BTCUSDT", qty=Decimal("3"))
    snapshot = simulator.snapshot()

    restored = _restore(cache, clock, snapshot)

    assert restored.snapshot() == snapshot
    assert await restored.balances() == await simulator.balances()
    assert await restored.open_orders("BTCUSDT") == await simulator.open_orders("BTCUSDT")
    assert await restored.executions("BTCUSDT") == await simulator.executions("BTCUSDT")
    assert await restored.submit(original) == ack
    assert restored.snapshot() == snapshot
    events = restored.drain_events()
    assert [event.event_id for event in events] == [
        event["event_id"] for event in snapshot["events"]
    ]
    assert any(isinstance(event.payload, Fill) for event in events)
    assert snapshot["free"]["USDT"] == str((await simulator.balances())[1].free)

    await restored.submit(request("second", qty="4", price=None))
    fills = [
        fill for fill in await restored.executions("BTCUSDT") if fill.order_link_id == "second"
    ]
    assert len(fills) == 1 and fills[0].qty == 2 and fills[0].price == 101


@pytest.mark.parametrize(
    ("path", "value"),
    [
        (("schema_version",), 2),
        (("free", "USDT"), "-1"),
        (("free", "USDT"), 1000.0),
        (("orders", 0, "created_at"), "2026-10-15T08:00:00"),
        (("orders", 0, "filled_qty"), "9"),
        (("orders", 0, "reserved"), "-1"),
        (("orders", 0, "acknowledgment", "order_id"), "wrong-order"),
        (("books", "BTCUSDT", "asks", 0, "remaining"), "2"),
    ],
)
async def test_corrupt_snapshot_is_rejected_without_replacing_current_state(
    market, path, value
) -> None:
    simulator, _, _ = market
    await simulator.submit(request(qty="2", price="100"))
    before = simulator.snapshot()
    corrupt = deepcopy(before)
    node = corrupt
    for key in path[:-1]:
        node = node[key]
    node[path[-1]] = value

    with pytest.raises(PaperStateUnavailableError):
        simulator.restore_snapshot(corrupt)

    assert simulator.snapshot() == before


async def test_changed_execution_configuration_or_filters_block_restore(market) -> None:
    simulator, cache, clock = market
    await simulator.submit(request())
    for config, metadata in [
        (PaperExecutionConfig(taker_fee_rate=Decimal("0.003")), instrument()),
        (
            PaperExecutionConfig(taker_fee_rate=Decimal("0.002")),
            instrument().model_copy(update={"tick_size": Decimal("0.1")}),
        ),
    ]:
        restored = PaperExecutionSimulator(cache, [metadata], {}, config=config, utc_now=clock)
        with pytest.raises(PaperStateUnavailableError):
            restored.restore_snapshot(simulator.snapshot())


def test_snapshot_metadata_and_float_limits_are_fail_closed() -> None:
    with pytest.raises(PaperStateUnavailableError):
        snapshot_digest({"secret_free_metadata": "a" * 4097})
    with pytest.raises(PaperStateUnavailableError):
        snapshot_digest({"money": 0.1})
    assert snapshot_digest({"a": "1", "b": 2}) == snapshot_digest({"b": 2, "a": "1"})


async def test_rejected_unknown_symbol_and_unsupported_protection_remain_restorable(market) -> None:
    simulator, cache, clock = market
    unknown = request("unknown").model_copy(update={"symbol": "UNKNOWN"})
    protection = request("protection").model_copy(update={"take_profit": Decimal("110")})
    assert not (await simulator.submit(unknown)).accepted
    assert not (await simulator.submit(protection)).accepted
    restored = _restore(cache, clock, simulator.snapshot())
    assert not (await restored.submit(unknown)).accepted
    assert not (await restored.submit(protection)).accepted
    assert restored.snapshot() == simulator.snapshot()
