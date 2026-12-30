"""Cookie auth, durable 202 and real PostgreSQL/paper lifecycle without Bybit I/O."""

from datetime import timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from pydantic import SecretStr
from sqlalchemy import func, select, text
from src.core.settings import AuthSettings
from src.db.models import (
    AdminSessionRecord,
    OrderIntentRecord,
    SubmissionOutboxRecord,
    TradingAuditRecord,
)
from src.dependencies.auth import SESSION_COOKIE, get_auth_service
from src.dependencies.trading import get_trading_queries, get_trading_runtime
from src.domain.risk.risk_manager import RiskLimits, RiskManager
from src.domain.trading.enums import InternalOrderStatus
from src.domain.trading.models import ExchangeOrder, Fill, OrderIntent, SpotOrderRequest
from src.exceptions import SubmissionOutcomeUnknownError
from src.infrastructure.bybit.errors import TransportError
from src.infrastructure.persistence.repositories.admin_sessions import AdminSessionRepository
from src.infrastructure.persistence.repositories.trading import TradingJournalRepository
from src.infrastructure.persistence.repositories.trading_api import (
    QueuedTradingJournal,
    TradingApiRepository,
)
from src.infrastructure.persistence.runtime_lease import RuntimeLease
from src.main import app
from src.services.auth import AdminAuthService, NotAuthenticatedError, hash_password
from src.services.instrument_service import InstrumentService
from src.services.ports.bybit import BybitMarketGateway
from src.services.runtime import RuntimeUnavailableError, TradingQueryService, TradingRuntime
from src.services.time_sync import TimeSyncGuard
from tests.integration.test_paper_trading import _NOW, _request
from tests.integration.test_paper_trading import paper as paper_factory

PASSWORD = "test administrator password"
PASSWORD_HASH = hash_password(PASSWORD)
ORIGIN = {"Origin": "https://test"}


class _Gateway:
    def __init__(self, simulator):
        self.simulator = simulator
        self.submissions = 0
        self.lose_ack = False

    async def submit(self, request):
        self.submissions += 1
        ack = await self.simulator.submit(request)
        if self.lose_ack:
            raise TransportError("Simulated lost ACK after paper accepted the order.")
        return ack

    def __getattr__(self, name):
        return getattr(self.simulator, name)


@pytest_asyncio.fixture
async def trading_api(session_factory, db_session):
    simulator, cache, instrument = paper_factory.__wrapped__()
    clock = [_NOW]

    def now():
        return clock[0]

    gateway = _Gateway(simulator)
    market = AsyncMock(spec=BybitMarketGateway)
    market.instruments.return_value = [instrument]
    market.server_time.side_effect = lambda: clock[0]
    instruments = InstrumentService(market, (instrument.symbol,), ttl_seconds=3600, utc_now=now)

    class _Health:
        def last_heartbeat_at(self):
            return clock[0]

    async def gateways():
        return gateway, simulator

    def make_runtime():
        return TradingRuntime(
            session_factory,
            gateways,
            RuntimeLease(session_factory.kw["bind"]),
            cache,
            instruments,
            TimeSyncGuard(market.server_time, utc_now=now),
            _Health(),
            RiskManager(RiskLimits(max_order_notional="1000", max_open_positions=2)),
            journal_factory=TradingJournalRepository,
            queued_journal_factory=QueuedTradingJournal,
            repository_factory=TradingApiRepository,
            environment="paper",
            manual_enabled=True,
            interval_seconds=1,
            data_max_age=timedelta(seconds=30),
            private_stream_max_silence=timedelta(seconds=30),
            publish=lambda event: None,
            utc_now=now,
        )

    runtime = make_runtime()
    await runtime.initialize()
    auth = AdminAuthService(
        session_factory,
        AuthSettings(
            _env_file=None,
            admin_password_hash=SecretStr(PASSWORD_HASH),
            session_seconds=60,
        ),
        repository_factory=AdminSessionRepository,
        utc_now=now,
    )
    app.dependency_overrides[get_auth_service] = lambda: auth
    app.dependency_overrides[get_trading_runtime] = lambda: runtime
    app.dependency_overrides[get_trading_queries] = lambda: TradingQueryService(
        session_factory,
        "paper",
        repository_factory=TradingApiRepository,
    )
    async with AsyncClient(transport=ASGITransport(app=app), base_url="https://test") as client:
        yield SimpleNamespace(
            client=client,
            runtime=runtime,
            auth=auth,
            gateway=gateway,
            simulator=simulator,
            clock=clock,
            sessions=session_factory,
            db=db_session,
            make_runtime=make_runtime,
        )
    await runtime.stop()
    app.dependency_overrides.clear()


async def _login(env):
    response = await env.client.post(
        "/api/v1/auth/login",
        json={"username": "admin", "password": PASSWORD},
        headers=ORIGIN,
    )
    assert response.status_code == 200, response.text
    return {**ORIGIN, "X-CSRF-Token": response.json()["csrf_token"]}


async def _post(env, *, key="key", headers=None, limit=False):
    headers = headers if headers is not None else await _login(env)
    return await env.client.post(
        "/api/v1/orders",
        json=_request(limit=limit).model_dump(mode="json"),
        headers={**headers, "Idempotency-Key": key},
    )


@pytest.mark.parametrize(
    "path",
    [
        "/orders",
        "/orders/missing",
        "/executions",
        "/trades",
        "/account/balances",
    ],
)
async def test_private_trading_reads_require_session(trading_api, path):
    response = await trading_api.client.get(f"/api/v1{path}")
    assert response.status_code == 401


async def test_login_cookie_is_opaque_secure_and_server_session_is_hashed(trading_api):
    env = trading_api
    response = await env.client.post(
        "/api/v1/auth/login",
        json={"username": "admin", "password": PASSWORD},
        headers=ORIGIN,
    )
    assert response.status_code == 200
    cookie = response.headers["set-cookie"]
    assert "HttpOnly" in cookie and "Secure" in cookie and "SameSite=strict" in cookie
    token = env.client.cookies.get(SESSION_COOKIE)
    stored = (await env.db.scalars(select(AdminSessionRecord))).one()
    assert stored.token_hash != token and len(stored.token_hash) == 64
    assert "token" not in response.json()
    assert (await env.client.get("/api/v1/auth/session")).json()["username"] == "admin"


async def test_bad_credentials_and_missing_origin_are_rejected(trading_api):
    env = trading_api
    denied = await env.client.post(
        "/api/v1/auth/login",
        json={"username": "admin", "password": "wrong"},
        headers=ORIGIN,
    )
    assert denied.status_code == 401
    no_origin = await env.client.post(
        "/api/v1/auth/login",
        json={"username": "admin", "password": PASSWORD},
    )
    assert no_origin.status_code == 403


@pytest.mark.parametrize(
    "headers",
    [
        ORIGIN,
        {**ORIGIN, "X-CSRF-Token": "wrong"},
        {
            "Origin": "https://evil.invalid",
            "X-CSRF-Token": "wrong",
        },
    ],
)
async def test_cookie_mutation_requires_csrf_and_trusted_origin(trading_api, headers):
    env = trading_api
    await _login(env)
    response = await _post(env, headers=headers)
    assert response.status_code == 403
    assert await env.db.scalar(select(func.count()).select_from(OrderIntentRecord)) == 0
    assert env.gateway.submissions == 0


async def test_logout_revokes_replayed_cookie_and_session_expiry(trading_api):
    env = trading_api
    headers = await _login(env)
    token = env.client.cookies.get(SESSION_COOKIE)
    assert (await env.client.post("/api/v1/auth/logout", headers=headers)).status_code == 204
    with pytest.raises(NotAuthenticatedError):
        await env.auth.authenticate(token)
    await _login(env)
    env.clock[0] += timedelta(seconds=61)
    assert (await env.client.get("/api/v1/auth/session")).status_code == 401


async def test_order_202_is_durable_pending_and_replay_creates_one_queue_item(trading_api):
    env = trading_api
    headers = await _login(env)
    first = await _post(env, headers=headers)
    replay = await _post(env, headers=headers)
    assert first.status_code == replay.status_code == 202
    assert first.json()["status"] == "PENDING_SUBMISSION"
    assert first.json()["intent_id"] == replay.json()["intent_id"]
    assert env.gateway.submissions == 0
    assert await env.simulator.executions("BTCUSDT") == []
    assert await env.db.scalar(select(func.count()).select_from(OrderIntentRecord)) == 1
    queued = (await env.db.scalars(select(SubmissionOutboxRecord))).one()
    assert queued.state == "QUEUED" and queued.started_at is None


async def test_order_requires_idempotency_key(trading_api):
    env = trading_api
    headers = await _login(env)
    response = await env.client.post(
        "/api/v1/orders",
        json=_request().model_dump(mode="json"),
        headers=headers,
    )
    assert response.status_code == 422
    assert env.gateway.submissions == 0


async def test_filled_is_visible_only_after_confirmed_paper_executions(trading_api):
    env = trading_api
    receipt = (await _post(env)).json()
    assert await env.runtime.process_queue_once() == 1
    before = await env.client.get(f"/api/v1/orders/{receipt['intent_id']}")
    assert before.json()["item"]["status"] == "ACKNOWLEDGED"
    assert before.json()["fills"] == []
    await env.runtime.reconcile()
    await env.runtime.refresh_balances()
    after = await env.client.get(f"/api/v1/orders/{receipt['intent_id']}")
    assert after.json()["item"]["status"] == "FILLED"
    assert after.json()["fills"]
    assert isinstance(after.json()["fills"][0]["price"], str)
    assert (await env.client.get("/api/v1/executions")).json()["items"]
    assert (await env.client.get("/api/v1/trades")).json()["items"]
    assert (await env.client.get("/api/v1/orders")).json()["items"][0]["intent_id"] == receipt[
        "intent_id"
    ]
    balance = (await env.client.get("/api/v1/account/balances")).json()
    assert balance["environment"] == "paper" and balance["last_sync"] is not None


async def test_queued_cancel_is_durable_and_does_not_post(trading_api):
    env = trading_api
    headers = await _login(env)
    receipt = (await _post(env, headers=headers)).json()
    response = await env.client.post(
        f"/api/v1/orders/{receipt['intent_id']}/cancel",
        headers=headers,
    )
    assert response.status_code == 202 and response.json()["status"] == "CANCELED"
    assert await env.runtime.process_queue_once() == 0
    assert env.gateway.submissions == 0
    order = await env.client.get(f"/api/v1/orders/{receipt['intent_id']}")
    assert order.json()["item"]["status"] == "CANCELED"
    audit = (
        await env.db.scalars(
            select(TradingAuditRecord).where(TradingAuditRecord.action == "cancel_queued_order")
        )
    ).one()
    assert audit.actor == "admin"


async def test_exchange_cancel_response_waits_for_confirmed_status(trading_api):
    env = trading_api
    headers = await _login(env)
    receipt = (await _post(env, headers=headers, limit=True)).json()
    await env.runtime.process_queue_once()
    response = await env.client.post(
        f"/api/v1/orders/{receipt['intent_id']}/cancel",
        headers=headers,
    )
    assert response.status_code == 202 and response.json()["status"] == "CANCEL_REQUESTED"
    before = (await env.client.get(f"/api/v1/orders/{receipt['intent_id']}")).json()
    assert before["item"]["status"] == "ACKNOWLEDGED"
    await env.runtime.reconcile()
    after = (await env.client.get(f"/api/v1/orders/{receipt['intent_id']}")).json()
    assert after["item"]["status"] == "CANCELED"


async def test_lost_ack_never_reposts_started_command_and_reconciles_facts(trading_api):
    env = trading_api
    receipt = (await _post(env)).json()
    env.gateway.lose_ack = True
    with pytest.raises(SubmissionOutcomeUnknownError):
        await env.runtime.process_queue_once()
    assert await env.runtime.process_queue_once() == 0
    assert env.gateway.submissions == 1
    await env.runtime.reconcile()
    response = (await env.client.get(f"/api/v1/orders/{receipt['intent_id']}")).json()
    assert response["item"]["status"] == "FILLED" and response["fills"]


async def test_claim_before_crash_does_not_retry_post(trading_api):
    env = trading_api
    receipt = (await _post(env)).json()
    async with env.sessions() as session:
        assert await TradingApiRepository(session, "paper").claim(
            receipt["intent_id"], env.clock[0]
        )
    assert await env.runtime.process_queue_once() == 0
    assert env.gateway.submissions == 0
    response = (await env.client.get(f"/api/v1/orders/{receipt['intent_id']}")).json()
    assert response["item"]["status"] == "UNKNOWN_SUBMISSION"


async def test_second_runtime_cannot_create_another_authoritative_account(trading_api):
    other = trading_api.make_runtime()
    with pytest.raises(RuntimeUnavailableError, match="Another process"):
        await other.initialize()
    await other.stop()


async def test_paper_restart_does_not_silently_reset_existing_account(trading_api):
    env = trading_api
    await _post(env)
    await env.runtime.process_queue_once()
    await env.runtime.stop()
    other = env.make_runtime()
    with pytest.raises(RuntimeUnavailableError, match="cannot be restored safely"):
        await other.initialize()
    await other.stop()


async def test_legacy_unknown_environment_blocks_runtime_before_reseed(trading_api):
    env = trading_api
    await env.runtime.stop()
    async with env.sessions() as session:
        await TradingJournalRepository(session).save_intent(
            OrderIntent(
                intent_id="legacy-unknown-mode",
                order_link_id="legacy-unknown-mode",
                environment=None,
                request=SpotOrderRequest(
                    symbol="BTCUSDT", side="Buy", order_type="Market", qty=Decimal("1")
                ),
                status=InternalOrderStatus.ACKNOWLEDGED,
                created_at=env.clock[0],
            )
        )
    other = env.make_runtime()
    try:
        with pytest.raises(RuntimeUnavailableError, match="cannot be restored safely"):
            await other.initialize()
        assert not other.is_ready
        assert env.gateway.submissions == 0
    finally:
        await other.stop()


async def test_login_rotates_session_and_old_cookie_is_revoked(trading_api):
    env = trading_api
    await _login(env)
    original = env.client.cookies.get(SESSION_COOKIE)
    await _login(env)
    assert original != env.client.cookies.get(SESSION_COOKIE)
    with pytest.raises(NotAuthenticatedError):
        await env.auth.authenticate(original)


async def test_unknown_order_returns_404_and_pagination_is_bounded(trading_api):
    env = trading_api
    await _login(env)
    assert (await env.client.get("/api/v1/orders/no-such-intent")).status_code == 404
    assert (await env.client.get("/api/v1/orders?limit=101")).status_code == 422
    assert (await env.client.get("/api/v1/executions?offset=10001")).status_code == 422


async def test_previous_unattempted_queue_survives_runtime_restart(trading_api):
    env = trading_api
    receipt = (await _post(env)).json()
    await env.runtime.stop()
    other = env.make_runtime()
    try:
        await other.initialize()
        assert await other.process_queue_once() == 1
        assert env.gateway.submissions == 1
        async with env.sessions() as session:
            assert await TradingApiRepository(session, "paper").queued() == []
            assert (
                await TradingApiRepository(session, "paper").order(receipt["intent_id"]) is not None
            )
    finally:
        await other.stop()


async def test_queue_marker_survives_conservative_reconciler_unknown_status(trading_api):
    env = trading_api
    receipt = (await _post(env)).json()
    async with env.sessions() as session:
        entry = await TradingApiRepository(session, "paper").order(receipt["intent_id"])
        await TradingJournalRepository(session).update_intent_status(
            entry.intent.order_link_id,
            InternalOrderStatus.UNKNOWN_SUBMISSION,
        )
    assert await env.runtime.process_queue_once() == 1
    assert env.gateway.submissions == 1


async def test_outbox_failure_rolls_back_intent_and_never_posts(trading_api):
    env = trading_api
    headers = await _login(env)
    async with env.sessions() as session:
        await session.execute(
            text(
                "ALTER TABLE submission_outbox ADD CONSTRAINT reject_test_queue "
                "CHECK (state <> 'QUEUED')"
            )
        )
        await session.commit()
    try:
        response = await _post(env, headers=headers)
        assert response.status_code == 500
        assert await env.db.scalar(select(func.count()).select_from(OrderIntentRecord)) == 0
        assert env.gateway.submissions == 0
    finally:
        await env.db.rollback()
        async with env.sessions() as session:
            await session.execute(
                text("ALTER TABLE submission_outbox DROP CONSTRAINT reject_test_queue")
            )
            await session.commit()


async def test_credentials_rotation_revokes_existing_sessions(trading_api):
    env = trading_api
    await _login(env)
    token = env.client.cookies.get(SESSION_COOKIE)
    replacement = AdminAuthService(
        env.sessions,
        AuthSettings(_env_file=None, admin_password_hash=SecretStr(hash_password("new password"))),
        repository_factory=AdminSessionRepository,
        utc_now=lambda: env.clock[0],
    )
    with pytest.raises(NotAuthenticatedError):
        await replacement.authenticate(token)


async def test_login_attempts_are_rate_limited(trading_api):
    env = trading_api
    for _ in range(8):
        response = await env.client.post(
            "/api/v1/auth/login",
            json={"username": "admin", "password": "wrong"},
            headers=ORIGIN,
        )
        assert response.status_code == 401
    response = await env.client.post(
        "/api/v1/auth/login",
        json={"username": "admin", "password": PASSWORD},
        headers=ORIGIN,
    )
    assert response.status_code == 429


async def test_create_order_without_authentication_is_rejected(trading_api):
    response = await _post(trading_api, headers=ORIGIN)
    assert response.status_code == 401
    assert trading_api.gateway.submissions == 0


async def test_non_ascii_csrf_header_is_rejected_without_server_error(trading_api):
    env = trading_api
    await _login(env)
    response = await _post(env, headers={**ORIGIN, "X-CSRF-Token": b"\xff"})
    assert response.status_code == 403


async def test_private_validation_has_standard_error_envelope(trading_api):
    env = trading_api
    headers = await _login(env)
    response = await env.client.post("/api/v1/orders", json={}, headers=headers)
    error = response.json()
    assert response.status_code == 422
    assert {"code", "message", "details", "trace_id"} <= error.keys()
    assert error["trace_id"] == response.headers["X-Correlation-ID"]
    assert response.headers["Cache-Control"] == "no-store"


async def test_other_environment_intent_is_not_exposed_or_canceled(trading_api):
    env = trading_api
    async with env.sessions() as session:
        await TradingJournalRepository(session).save_intent(
            OrderIntent(
                intent_id="demo-private",
                order_link_id="demo-private",
                environment="demo",
                request=_request(),
                created_at=env.clock[0],
            )
        )
    headers = await _login(env)
    assert (await env.client.get("/api/v1/orders/demo-private")).status_code == 404
    assert (await env.client.get("/api/v1/orders")).json()["items"] == []
    response = await env.client.post("/api/v1/orders/demo-private/cancel", headers=headers)
    assert response.status_code == 404


async def test_concurrent_claim_allows_only_one_attempt(trading_api):
    import asyncio

    env = trading_api
    receipt = (await _post(env)).json()

    async def claim():
        async with env.sessions() as session:
            return await TradingApiRepository(session, "paper").claim(
                receipt["intent_id"], env.clock[0]
            )

    assert sorted(await asyncio.gather(claim(), claim())) == [False, True]
    assert await env.runtime.process_queue_once() == 0
    assert env.gateway.submissions == 0


@pytest.mark.parametrize("reported_qty,confirmed_qty", [("2", "0"), ("2", "1"), ("0", "0")])
async def test_incomplete_fills_keep_list_detail_and_replay_pending_reconciliation(
    trading_api,
    reported_qty,
    confirmed_qty,
):
    env = trading_api
    headers = await _login(env)
    receipt = (await _post(env, headers=headers)).json()

    def fill(exec_id, quantity):
        return Fill(
            exec_id=exec_id,
            environment="paper",
            order_id="guard-order",
            order_link_id=receipt["order_link_id"],
            symbol="BTCUSDT",
            side="Buy",
            price="100",
            qty=quantity,
            fee="0",
            fee_asset="USDT",
            exchange_time=env.clock[0],
            observed_at=env.clock[0],
        )

    async with env.sessions() as session:
        journal = TradingJournalRepository(session)
        await journal.save_exchange_order(
            ExchangeOrder(
                environment="paper",
                order_id="guard-order",
                order_link_id=receipt["order_link_id"],
                symbol="BTCUSDT",
                side="Buy",
                order_type="Market",
                qty="2",
                filled_qty=reported_qty,
                status=InternalOrderStatus.FILLED,
                created_at=env.clock[0],
                updated_at=env.clock[0],
            )
        )
        if Decimal(confirmed_qty) > 0:
            await journal.append_fills([fill("guard-partial", confirmed_qty)])
        await journal.update_intent_status(receipt["order_link_id"], InternalOrderStatus.FILLED)

    listing = (await env.client.get("/api/v1/orders")).json()["items"][0]
    detail = (await env.client.get(f"/api/v1/orders/{receipt['intent_id']}")).json()["item"]
    replay = await _post(env, headers=headers)
    assert (
        listing["status"] == detail["status"] == replay.json()["status"] == "PENDING_RECONCILIATION"
    )
    assert not listing["executions_complete"] and not detail["executions_complete"]
    assert Decimal(detail["confirmed_filled_qty"]) == Decimal(confirmed_qty)
    assert detail["order"]["status"] == "FILLED"

    async with env.sessions() as session:
        await TradingJournalRepository(session).append_fills(
            [
                fill("guard-rest", Decimal("2") - Decimal(confirmed_qty)),
            ]
        )
    complete = (await env.client.get(f"/api/v1/orders/{receipt['intent_id']}")).json()["item"]
    assert complete["status"] == "FILLED" and complete["executions_complete"]
    assert (await _post(env, headers=headers)).json()["status"] == "FILLED"


async def test_runtime_lease_serializes_concurrent_verify_and_close(db_engine):
    import asyncio

    lease = RuntimeLease(db_engine)
    assert await lease.acquire()
    try:
        results = await asyncio.gather(*(lease.verify() for _ in range(20)), return_exceptions=True)
        assert results == [True] * 20
        closing = await asyncio.gather(
            lease.verify(), lease.close(), lease.verify(), return_exceptions=True
        )
        assert all(result is None or isinstance(result, bool) for result in closing)
    finally:
        await lease.close()
    replacement = RuntimeLease(db_engine)
    try:
        assert await replacement.acquire()
    finally:
        await replacement.close()


@pytest.mark.parametrize("cancel", [True, False])
async def test_runtime_lease_acquire_failure_after_server_lock_releases_connection(
    db_engine, cancel
):
    import asyncio

    class _InterruptedConnection:
        def __init__(self, connection):
            self.connection = connection

        async def scalar(self, statement):
            await self.connection.scalar(statement)
            raise asyncio.CancelledError if cancel else RuntimeError("simulated failure after lock")

        async def invalidate(self):
            await self.connection.invalidate()

        async def close(self):
            await self.connection.close()

    class _InterruptedEngine:
        async def connect(self):
            return _InterruptedConnection(await db_engine.connect())

    lease = RuntimeLease(_InterruptedEngine())
    with pytest.raises(asyncio.CancelledError if cancel else RuntimeError):
        await lease.acquire()
    replacement = RuntimeLease(db_engine)
    try:
        assert await replacement.acquire()
    finally:
        await replacement.close()
