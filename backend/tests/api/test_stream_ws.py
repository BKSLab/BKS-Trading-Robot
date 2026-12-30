"""WS /api/v1/stream integration tests (T1.8): TestClient + fake StreamHub.

Приёмка: snapshot -> дельты; после переподключения — новый snapshot без дублей
(event_id дедупликация); подписки фильтруют поток; heartbeat; ошибки протокола.

Дельты публикуются в app-loop через client.portal.call (asyncio.Queue нельзя
наполнять из чужого потока). Lifespan не запускается (без `with`), hub
подменяется через dependency_overrides.
"""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest
from fastapi import FastAPI
from src.api.v1.stream import router as stream_router
from src.core.settings import TradingMode
from src.dependencies.auth import get_auth_service
from src.dependencies.services import StreamHubDep, get_stream_hub
from src.domain.events import EventChannel, EventSource, PlatformEvent
from src.domain.market.models import Ticker
from src.infrastructure.streaming.broadcaster import Broadcaster
from src.infrastructure.streaming.hub import StreamHub
from src.main import app
from src.services.stream_snapshot import SnapshotBundle, SnapshotSymbolState
from starlette.testclient import TestClient
from tests.api.auth_helpers import WS_AUTH_HEADERS, authenticated_service

_NOW = datetime(2026, 11, 6, 12, 0, 0, tzinfo=UTC)


class _AutoClock:
    """Строго возрастающие часы: throttle broadcaster'а не мешает тестам."""

    def __init__(self) -> None:
        self._now = 0.0

    def __call__(self) -> float:
        self._now += 1.0
        return self._now


class _FakeSnapshotProvider:
    """Snapshot с тикером BTCUSDT; event_id свежий на каждую сборку (как в проде)."""

    def __init__(self) -> None:
        self._builds = 0

    async def build(self, symbols: list[str]) -> SnapshotBundle:
        self._builds += 1
        events = (
            [
                PlatformEvent(
                    type=EventChannel.MARKET_TICKER,
                    event_id=f"snap-ticker-{self._builds}",
                    timestamp_utc=_NOW,
                    source=EventSource.BYBIT,
                    payload=_ticker("BTCUSDT", "65000.10"),
                )
            ]
            if "BTCUSDT" in symbols
            else []
        )
        states = [
            SnapshotSymbolState(
                symbol=symbol,
                is_stale=False,
                source_time=_NOW - timedelta(seconds=1),
            )
            for symbol in symbols
        ]
        return SnapshotBundle(environment=TradingMode.PAPER.value, states=states, events=events)


def _ticker(symbol: str, price: str) -> Ticker:
    return Ticker(
        symbol=symbol,
        last_price=Decimal(price),
        bid1_price=Decimal("65000.00"),
        ask1_price=Decimal("65000.20"),
        high_price_24h=Decimal("66000"),
        low_price_24h=Decimal("64000"),
        volume_24h=Decimal("100"),
        turnover_24h=Decimal("6500000"),
        price_change_24h=Decimal("0.01"),
        observed_at=_NOW,
    )


def _event(symbol: str, price: str, event_id: str) -> PlatformEvent[Any]:
    return PlatformEvent(
        type=EventChannel.MARKET_TICKER,
        event_id=event_id,
        timestamp_utc=_NOW,
        source=EventSource.BYBIT,
        payload=_ticker(symbol, price),
    )


def _make_hub() -> StreamHub:
    return StreamHub(
        broadcaster=Broadcaster(
            quotes_throttle_per_second=3.0,
            subscriber_queue_maxsize=100,
            clock=_AutoClock(),
        ),
        snapshot_provider=_FakeSnapshotProvider(),  # type: ignore[arg-type]
    )


def test_websocket_uses_real_stream_hub_dependency_from_application_state() -> None:
    """Exercise FastAPI injection without dependency overrides or production lifespan."""
    state_app = FastAPI()
    state_app.include_router(stream_router)
    instance = _make_hub()
    state_app.state.stream_hub = instance
    state_app.state.admin_auth = authenticated_service()
    assert get_stream_hub not in state_app.dependency_overrides
    with (
        TestClient(state_app) as client,
        client.websocket_connect("/api/v1/stream", headers=WS_AUTH_HEADERS) as ws,
    ):
        messages = _collect_until(ws, lambda rows: rows[-1].get("msg") == "snapshot_end")
        assert messages[0]["msg"] == "subscribed"
        assert any(row.get("event_id") == "snap-ticker-1" for row in messages)
        client.portal.call(instance.broadcaster.publish, _event("BTCUSDT", "65001", "state-delta"))
        assert ws.receive_json()["event_id"] == "state-delta"
    assert instance.broadcaster.subscriber_count == 0


def test_http_uses_the_same_stream_hub_dependency_from_application_state() -> None:
    state_app = FastAPI()
    instance = _make_hub()
    state_app.state.stream_hub = instance

    @state_app.get("/probe-hub")
    async def probe(hub: StreamHubDep) -> dict[str, bool]:
        return {"same_instance": hub is instance}

    with TestClient(state_app) as client:
        assert client.get("/probe-hub").json() == {"same_instance": True}


@pytest.fixture
def hub() -> Any:
    instance = _make_hub()
    auth = authenticated_service()
    app.dependency_overrides[get_auth_service] = lambda: auth
    app.dependency_overrides[get_stream_hub] = lambda: instance
    yield instance
    app.dependency_overrides.clear()


def _collect_until(ws: Any, predicate: Any, limit: int = 50) -> list[dict]:
    """Читать сообщения, пока predicate не соберёт нужное (или лимит)."""
    collected: list[dict] = []
    for _ in range(limit):
        message = ws.receive_json()
        collected.append(message)
        if predicate(collected):
            return collected
    raise AssertionError(f"predicate not satisfied in {limit} messages: {collected}")


def test_snapshot_then_deltas_then_reconnect_without_duplicate_event_ids(hub: Any) -> None:
    first_ids: list[str] = []
    with (
        TestClient(app) as client,
        client.websocket_connect("/api/v1/stream", headers=WS_AUTH_HEADERS) as ws,
    ):
        messages = _collect_until(ws, lambda m: m[-1].get("msg") == "snapshot_end")
        assert messages[0]["msg"] == "subscribed"
        begin = next(m for m in messages if m["msg"] == "snapshot_begin")
        assert begin["environment"] == "paper"
        assert begin["symbols"][0]["symbol"] == "BTCUSDT"
        snapshot_events = [
            m for m in messages if isinstance(m, dict) and "type" in m and "event_id" in m
        ]
        assert [e["event_id"] for e in snapshot_events] == ["snap-ticker-1"]
        first_ids.extend(e["event_id"] for e in snapshot_events)

        # Дельта из broadcaster'а hub'а — через portal в loop приложения.
        client.portal.call(hub.broadcaster.publish, _event("BTCUSDT", "65001.00", "delta-1"))
        delta = ws.receive_json()
        assert delta["event_id"] == "delta-1"
        assert delta["payload"]["last_price"] == "65001.00"
        assert delta["sequence"] is not None  # монотонный счётчик соединения
        first_ids.append(delta["event_id"])

    # Переподключение: новый snapshot, event_id не пересекаются с первым потоком.
    with (
        TestClient(app) as client,
        client.websocket_connect("/api/v1/stream", headers=WS_AUTH_HEADERS) as ws,
    ):
        replayed = _collect_until(ws, lambda m: m[-1].get("msg") == "snapshot_end")
        replay_ids = [
            m["event_id"]
            for m in replayed
            if isinstance(m, dict) and "event_id" in m and "msg" not in m
        ]
        assert replay_ids, "переподключение должно выдать новый snapshot"
        assert set(replay_ids).isdisjoint(first_ids), "дубли event_id после reconnect"

        client.portal.call(hub.broadcaster.publish, _event("BTCUSDT", "65002.00", "delta-2"))
        delta2 = ws.receive_json()
        assert delta2["event_id"] == "delta-2"


def test_live_delivery_sequence_is_independent_of_exchange_sequence(hub: Any) -> None:
    with (
        TestClient(app) as client,
        client.websocket_connect("/api/v1/stream", headers=WS_AUTH_HEADERS) as ws,
    ):
        _collect_until(ws, lambda messages: messages[-1].get("msg") == "snapshot_end")
        for expected, source_sequence in enumerate((12000, None, 7), start=1):
            source = _event("BTCUSDT", str(65000 + expected), f"seq-{expected}").model_copy(
                update={"sequence": source_sequence}
            )
            client.portal.call(hub.broadcaster.publish, source)
            delivered = ws.receive_json()
            assert delivered["event_id"] == f"seq-{expected}"
            assert delivered["sequence"] == expected
            assert source.sequence == source_sequence


def test_subscribe_filters_symbols(hub: Any) -> None:
    with (
        TestClient(app) as client,
        client.websocket_connect("/api/v1/stream", headers=WS_AUTH_HEADERS) as ws,
    ):
        first = ws.receive_json()
        assert first["msg"] == "subscribed"
        while True:  # пропустить snapshot первого соединения
            if ws.receive_json().get("msg") == "snapshot_end":
                break

        ws.send_json({"op": "subscribe", "symbols": ["ETHUSDT"]})
        ack = ws.receive_json()
        assert ack["msg"] == "subscribed"
        assert ack["symbols"] == ["ETHUSDT"]

        client.portal.call(hub.broadcaster.publish, _event("BTCUSDT", "1", "d-btc"))
        client.portal.call(hub.broadcaster.publish, _event("ETHUSDT", "2", "d-eth"))
        received = ws.receive_json()
        assert received["event_id"] == "d-eth"  # BTC отфильтрован подпиской


def test_subscribe_unknown_symbol_returns_error(hub: Any) -> None:
    with (
        TestClient(app) as client,
        client.websocket_connect("/api/v1/stream", headers=WS_AUTH_HEADERS) as ws,
    ):
        ws.receive_json()  # subscribed
        while ws.receive_json().get("msg") != "snapshot_end":
            pass
        ws.send_json({"op": "subscribe", "symbols": ["PEPEUSDT"]})
        error = ws.receive_json()
        assert error["msg"] == "error"
        assert "PEPEUSDT" in error["detail"]


@pytest.mark.parametrize(
    "channel",
    [
        EventChannel.ORDER_UPDATED,
        EventChannel.EXECUTION_CREATED,
        EventChannel.ACCOUNT_BALANCE,
    ],
)
def test_public_stream_cannot_subscribe_or_wildcard_private_channels(
    hub: Any,
    channel: EventChannel,
) -> None:
    with (
        TestClient(app) as client,
        client.websocket_connect("/api/v1/stream", headers=WS_AUTH_HEADERS) as ws,
    ):
        _collect_until(ws, lambda messages: messages[-1].get("msg") == "snapshot_end")
        ws.send_json({"op": "subscribe", "channels": [channel.value]})
        assert ws.receive_json()["msg"] == "error"
        # Wildcard после отказа тоже не снимает серверную границу каналов.
        ws.send_json({"op": "subscribe"})
        assert ws.receive_json()["msg"] == "subscribed"
        private_event = PlatformEvent(
            type=channel,
            event_id="private-marker",
            timestamp_utc=_NOW,
            source=EventSource.BYBIT,
            payload={"private": "must-not-be-public"},
        )
        client.portal.call(hub.broadcaster.publish, private_event)
        client.portal.call(hub.broadcaster.publish, _event("BTCUSDT", "65000", "public-after"))
        assert ws.receive_json()["event_id"] == "public-after"


def test_heartbeat_and_ping(hub: Any) -> None:
    client = TestClient(app)
    with client.websocket_connect("/api/v1/stream", headers=WS_AUTH_HEADERS) as ws:
        ws.receive_json()  # subscribed
        while ws.receive_json().get("msg") != "snapshot_end":
            pass
        ws.send_json({"op": "ping"})
        pong = ws.receive_json()
        assert pong["msg"] == "heartbeat"
        # Серверный heartbeat при тишине (интервал 0.3 с через env conftest).
        heartbeat = ws.receive_json()
        assert heartbeat["msg"] == "heartbeat"


def test_unknown_op_returns_error(hub: Any) -> None:
    with (
        TestClient(app) as client,
        client.websocket_connect("/api/v1/stream", headers=WS_AUTH_HEADERS) as ws,
    ):
        ws.receive_json()
        while ws.receive_json().get("msg") != "snapshot_end":
            pass
        ws.send_json({"op": "trade", "symbol": "BTCUSDT"})  # торговых действий нет
        error = ws.receive_json()
        assert error["msg"] == "error"
