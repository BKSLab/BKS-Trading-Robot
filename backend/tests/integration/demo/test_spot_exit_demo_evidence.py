"""Read-only приёмка заранее выполненных demo-сценариев T2.8.

Включение: BYBIT_SPOT_EXIT_DEMO_READS=1 и
BYBIT_SPOT_EXIT_DEMO_EVIDENCE_PATH=<sanitized JSON manifest>.
Ключи читаются только из BYBIT_DEMO_API_KEY/BYBIT_DEMO_API_SECRET.
Хост жёстко ограничен api-demo.bybit.com; create/amend/cancel не вызываются.

Manifest содержит full_fill, partial_fill, take_profit, stop_loss,
entry_cancel, no_double_sell. Каждая запись: symbol, entry_order_link_id,
protection_order_ids, evidence_reference. Для TP/SL нужна фактическая
история родного attached child; цены или время сами по себе не доказывают
связь. Evidence_reference ссылается на независимо проверенную запись
проведения сценария, а не генерируется этим тестом.

Этот read-only harness не заменяет внешнюю demo-приёмку cancel races и
доказательство ассоциации: без исходного demo evidence T2.8 не завершена.
"""

import json
import os
from collections.abc import AsyncIterator
from decimal import Decimal
from pathlib import Path

import httpx
import pytest
import pytest_asyncio
from pydantic import BaseModel, Field
from src.core.settings import DEMO_ENVIRONMENT
from src.domain.trading.enums import InternalOrderStatus, OrderSide
from src.domain.trading.models import ExchangeOrder, Fill
from src.infrastructure.bybit.auth import BybitRequestSigner
from src.infrastructure.bybit.client import BybitHttpClient
from src.infrastructure.bybit.orders import BybitOrderClient

pytestmark = pytest.mark.skipif(
    os.environ.get("BYBIT_SPOT_EXIT_DEMO_READS") != "1",
    reason="T2.8 external demo evidence; set BYBIT_SPOT_EXIT_DEMO_READS=1 explicitly",
)


class DemoCase(BaseModel):
    symbol: str
    entry_order_link_id: str
    protection_order_ids: list[str] = Field(default_factory=list)
    evidence_reference: str = Field(min_length=1)


@pytest_asyncio.fixture
async def demo_orders() -> AsyncIterator[BybitOrderClient]:
    api_key = os.environ.get("BYBIT_DEMO_API_KEY")
    api_secret = os.environ.get("BYBIT_DEMO_API_SECRET")
    if not api_key or not api_secret:
        pytest.fail("Demo evidence reads require explicit demo API credentials.")
    async with httpx.AsyncClient(base_url=DEMO_ENVIRONMENT.rest_base_url, timeout=10.0) as http:
        yield BybitOrderClient(BybitHttpClient(http), BybitRequestSigner(api_key, api_secret))


async def observations(
    orders: BybitOrderClient,
    case: DemoCase,
) -> tuple[ExchangeOrder, list[ExchangeOrder], list[Fill]]:
    snapshots = await orders.open_orders(case.symbol)
    cursor: str | None = None
    cursors: set[str] = set()
    for _ in range(20):
        page, cursor = await orders.order_history(case.symbol, cursor=cursor)
        snapshots.extend(page)
        if cursor is None:
            break
        assert cursor not in cursors, "Demo history cursor repeated."
        cursors.add(cursor)
    else:
        pytest.fail("Demo history exceeds bounded evidence query.")
    by_id: dict[str, ExchangeOrder] = {}
    for order in snapshots:
        if order.order_id and (
            order.order_id not in by_id or order.updated_at >= by_id[order.order_id].updated_at
        ):
            by_id[order.order_id] = order
    entries = [order for order in by_id.values() if order.order_link_id == case.entry_order_link_id]
    assert len(entries) == 1, "Evidence entry must exist unambiguously in demo API."
    assert set(case.protection_order_ids) <= by_id.keys(), "A referenced native child is absent."
    children = [by_id[order_id] for order_id in case.protection_order_ids]
    assert all(child.side == OrderSide.SELL and child.symbol == case.symbol for child in children)
    assert all(
        child.stop_order_type in ("OcoOrder", "BidirectionalTpslOrder") for child in children
    ), "Evidence must use native linked exits, not independent TP/SL sells."
    executions = {fill.exec_id: fill for fill in await orders.executions(case.symbol)}
    return entries[0], children, list(executions.values())


@pytest.mark.parametrize(
    "scenario",
    [
        "full_fill",
        "partial_fill",
        "take_profit",
        "stop_loss",
        "entry_cancel",
        "no_double_sell",
    ],
)
async def test_actual_demo_native_protection_evidence(
    demo_orders: BybitOrderClient,
    scenario: str,
) -> None:
    evidence_path = os.environ.get("BYBIT_SPOT_EXIT_DEMO_EVIDENCE_PATH")
    if not evidence_path:
        pytest.fail("Explicit demo reads require BYBIT_SPOT_EXIT_DEMO_EVIDENCE_PATH.")
    manifest = json.loads(Path(evidence_path).read_text(encoding="utf-8"))
    if scenario not in manifest:
        pytest.fail(f"Missing independently recorded demo scenario: {scenario}.")
    case = DemoCase.model_validate(manifest[scenario])
    if scenario != "entry_cancel":
        assert case.protection_order_ids, "Filled scenarios require concrete native child ids."
    assert len(set(case.protection_order_ids)) == len(case.protection_order_ids)
    entry, children, executions = await observations(demo_orders, case)
    buys = [
        fill
        for fill in executions
        if fill.order_id == entry.order_id and fill.side == OrderSide.BUY
    ]
    sells = [
        fill
        for fill in executions
        if fill.order_id in case.protection_order_ids and fill.side == OrderSide.SELL
    ]
    gross_entry = sum((fill.qty for fill in buys), Decimal(0))
    base = case.symbol.removesuffix("USDT")
    net_entry = gross_entry - sum((fill.fee for fill in buys if fill.fee_asset == base), Decimal(0))
    exited = sum(
        (fill.qty + (fill.fee if fill.fee_asset == base else 0) for fill in sells), Decimal(0)
    )
    assert gross_entry == entry.filled_qty, "All entry execution facts are required."
    assert exited <= net_entry, "The same Spot inventory must never be sold twice."
    if scenario == "full_fill":
        assert gross_entry == entry.qty > 0
    elif scenario == "partial_fill":
        assert 0 < gross_entry < entry.qty
    elif scenario in ("take_profit", "stop_loss"):
        expected = (
            {"OcoTriggerByTp"}
            if scenario == "take_profit"
            else {
                "OcoTriggerBySl",
                "OcoTriggerByBySl",
            }
        )
        assert any(child.oco_trigger_by in expected for child in children)
        assert exited == net_entry > 0
    elif scenario == "entry_cancel":
        assert entry.status == InternalOrderStatus.CANCELED
        assert gross_entry == exited == 0
    elif scenario == "no_double_sell":
        assert exited == net_entry > 0
    if scenario in ("full_fill", "partial_fill"):
        assert all(child.exchange_status == "Untriggered" for child in children)
        assert all(child.stop_loss and child.take_profit for child in children)
        assert sum((child.qty for child in children), Decimal(0)) == net_entry
    if scenario in ("take_profit", "stop_loss", "entry_cancel", "no_double_sell"):
        assert all(
            child.status
            not in (
                InternalOrderStatus.ACKNOWLEDGED,
                InternalOrderStatus.PARTIALLY_FILLED,
            )
            for child in children
        ), "No conflicting exit may remain after terminal completion."
