"""HTTP/SSRF regressions through real httpcore with in-memory TCP streams.

No real DNS or sockets are used. Unlike an HTTP-level mock, this observes
the numeric TCP destination and TLS hostname chosen by the production backend.
"""

import asyncio
import gzip
import ssl
from collections import deque
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import httpcore
import pytest
import pytest_asyncio
from pydantic import SecretStr
from src.domain.context import ContextSource
from src.domain.context.fetch import RawSourceItem
from src.infrastructure.news import (
    FetchPolicy,
    HTMLAdapter,
    ICSAdapter,
    JSONAPIAdapter,
    NewsFetcher,
    RSSAdapter,
)
from src.infrastructure.news.credentials import MappingCredentialProvider, OriginCredential
from src.infrastructure.news.errors import NewsFetchError, UnsafeSourceURL
from src.infrastructure.news.source_registry import SourceAdapterRegistry
from src.infrastructure.news.sources import source_catalog

_T0 = datetime(2026, 11, 1, tzinfo=UTC)
_PUBLIC = "93.184.216.34"


def _source(kind: str = "json_api", **updates) -> ContextSource:
    return ContextSource.model_validate(
        {
            "name": "test-source",
            "kind": kind,
            "url": "https://source.example/feed",
            "poll_interval_seconds": 60,
            **updates,
        }
    )


def _response(
    body: bytes = b"[]", *, status: int = 200, headers: dict[str, str] | None = None
) -> bytes:
    fields = {"Connection": "close", **(headers or {})}
    if "Transfer-Encoding" not in fields:
        fields.setdefault("Content-Length", str(len(body)))
    return (
        f"HTTP/1.1 {status} Test\r\n".encode()
        + b"".join(f"{key}: {value}\r\n".encode() for key, value in fields.items())
        + b"\r\n"
        + body
    )


class _Resolver:
    def __init__(self) -> None:
        self.answers: deque[tuple[str, ...]] = deque()
        self.calls: list[tuple[str, int]] = []

    async def resolve(self, host: str, port: int) -> tuple[str, ...]:
        self.calls.append((host, port))
        return self.answers.popleft() if self.answers else (_PUBLIC,)


class _Stream(httpcore.AsyncMockStream):
    def __init__(self, response: bytes, owner: "_Backend") -> None:
        headers, _, body = response.partition(b"\r\n\r\n")
        super().__init__([headers + b"\r\n\r\n", *([body] if body else [])])
        self.owner = owner
        self.index = len(owner.streams)
        self.reads = 0
        self.written = bytearray()
        self.closed = False

    async def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
        self.reads += 1
        await self.owner.pause("headers" if self.reads == 1 else "body", self.index)
        if self.owner.read_gate is not None:
            await self.owner.read_gate.wait()
        return await super().read(max_bytes, timeout)

    async def write(self, buffer: bytes, timeout: float | None = None) -> None:
        self.written.extend(buffer)
        await super().write(buffer, timeout)

    async def start_tls(self, ssl_context, server_hostname=None, timeout=None):
        await self.owner.pause("tls", self.index)
        assert ssl_context.verify_mode == ssl.CERT_REQUIRED
        assert ssl_context.check_hostname is True
        self.owner.tls_names.append(server_hostname)
        return self

    async def aclose(self) -> None:
        if not self.closed:
            self.closed = True
            self.owner.active -= 1
        await super().aclose()


class _Backend(httpcore.AsyncNetworkBackend):
    def __init__(self, responses: list[bytes]) -> None:
        self.responses = deque(responses)
        self.connections: list[tuple[str, int]] = []
        self.streams: list[_Stream] = []
        self.tls_names: list[str | None] = []
        self.read_gate: asyncio.Event | None = None
        self.active = 0
        self.peak_active = 0
        self.blockers: dict[tuple[str, int], tuple[asyncio.Event, asyncio.Event]] = {}

    def block(self, phase: str, index: int) -> tuple[asyncio.Event, asyncio.Event]:
        release, entered = asyncio.Event(), asyncio.Event()
        self.blockers[phase, index] = release, entered
        return release, entered

    async def pause(self, phase: str, index: int) -> None:
        blocker = self.blockers.get((phase, index))
        if blocker is not None:
            release, entered = blocker
            entered.set()
            await release.wait()

    async def connect_tcp(self, host, port, timeout=None, local_address=None, socket_options=None):
        self.connections.append((host, port))
        assert self.responses, "Unexpected network request."
        self.active += 1
        self.peak_active = max(self.peak_active, self.active)
        stream = _Stream(self.responses.popleft(), self)
        self.streams.append(stream)
        return stream


class _Harness:
    def __init__(self, responses: list[bytes], **policy) -> None:
        self.backend = _Backend(responses)
        self.resolver = _Resolver()
        self.sleeps: list[float] = []
        self.now = 0.0
        self.fetcher = NewsFetcher(
            FetchPolicy(**policy),
            resolver=self.resolver,
            network_backend=self.backend,
            utc_now=lambda: _T0 + timedelta(seconds=self.now),
            monotonic=lambda: self.now,
            sleep=self.sleep,
            random_value=lambda: 0.5,
        )

    async def sleep(self, delay: float) -> None:
        self.sleeps.append(delay)
        self.now += delay


@pytest_asyncio.fixture
async def harness():
    instances: list[_Harness] = []

    def make(responses: list[bytes], **policy) -> _Harness:
        instance = _Harness(responses, **policy)
        instances.append(instance)
        return instance

    yield make
    for instance in instances:
        await instance.fetcher.aclose()


async def test_tcp_is_pinned_and_original_host_tls_and_conditionals_survive(harness) -> None:
    instance = harness([_response(headers={"ETag": "new-tag", "Last-Modified": "new-date"})])
    instance.resolver.answers.extend([(_PUBLIC,), ("93.184.216.35",)])

    document = await instance.fetcher.fetch(_source(etag="old-tag", last_modified="old-date"))

    assert instance.backend.connections == [("93.184.216.35", 443)]
    assert instance.backend.tls_names == ["source.example"]
    request = bytes(instance.backend.streams[0].written)
    assert b"Host: source.example\r\n" in request
    assert b"If-None-Match: old-tag\r\n" in request
    assert b"If-Modified-Since: old-date\r\n" in request
    assert document.etag == "new-tag" and document.last_modified == "new-date"


async def test_304_returns_no_items_and_retains_conditional_metadata(harness) -> None:
    instance = harness([_response(b"", status=304)])
    batch = await JSONAPIAdapter(instance.fetcher).fetch(_source(etag="old"))
    assert batch.not_modified and batch.items == ()
    assert batch.document.etag == "old"


@pytest.mark.parametrize(
    "url",
    [
        "file:///etc/passwd",
        "gopher://source.example/",
        "http://localhost/",
        "http://a.localhost/",
        "http://127.0.0.1/",
        "http://10.1.2.3/",
        "http://169.254.169.254/",
        "http://100.64.0.1/",
        "http://[::1]/",
        "http://[fc00::1]/",
        "http://[fe80::1]/",
        "http://[::ffff:127.0.0.1]/",
        "http://[2002:7f00:1::]/",
        "http://[64:ff9b::7f00:1]/",
        "http://user:secret@source.example/",
    ],
)
async def test_ssrf_rejects_local_private_and_non_http_before_connect(harness, url) -> None:
    instance = harness([])
    with pytest.raises(UnsafeSourceURL):
        await instance.fetcher.fetch(_source(url=url))
    assert instance.backend.connections == []


@pytest.mark.parametrize("addresses", [("127.0.0.1",), (_PUBLIC, "::1"), ("172.16.0.1",)])
async def test_dns_rejects_any_private_answer_including_mixed_a_aaaa(harness, addresses) -> None:
    instance = harness([])
    instance.resolver.answers.append(addresses)
    with pytest.raises(UnsafeSourceURL):
        await instance.fetcher.fetch(_source())
    assert instance.backend.connections == []


async def test_dns_rebinding_between_validation_and_tcp_never_connects(harness) -> None:
    instance = harness([])
    instance.resolver.answers.extend([(_PUBLIC,), ("127.0.0.1",)])
    with pytest.raises(UnsafeSourceURL):
        await instance.fetcher.fetch(_source())
    assert len(instance.resolver.calls) == 2
    assert instance.backend.connections == []


async def test_redirect_to_private_address_is_checked_before_second_connect(harness) -> None:
    instance = harness(
        [_response(b"", status=302, headers={"Location": "https://127.0.0.1/admin"})]
    )
    with pytest.raises(UnsafeSourceURL):
        await instance.fetcher.fetch(_source())
    assert len(instance.backend.connections) == 1
    assert instance.backend.streams[0].closed


async def test_cross_host_redirect_drops_source_conditionals(harness) -> None:
    instance = harness(
        [
            _response(b"", status=302, headers={"Location": "https://other.example/feed"}),
            _response(),
        ]
    )
    document = await instance.fetcher.fetch(_source(etag="private-validator"))
    assert document.url == "https://other.example/feed"
    assert b"If-None-Match" not in bytes(instance.backend.streams[1].written)


@pytest.mark.parametrize("header, expected_delay", [("2", 2), ("Sun, 01 Nov 2026 00:00:05 GMT", 5)])
async def test_retry_after_seconds_and_http_date(harness, header, expected_delay) -> None:
    instance = harness([_response(status=429, headers={"Retry-After": header}), _response()])
    assert (await instance.fetcher.fetch(_source())).status_code == 200
    assert instance.sleeps == [expected_delay]


async def test_retry_after_over_budget_does_not_retry_early(harness) -> None:
    instance = harness([_response(status=429, headers={"Retry-After": "3600"})])
    with pytest.raises(NewsFetchError) as error:
        await instance.fetcher.fetch(_source())
    assert error.value.code == "retry_after_exceeds_budget"
    assert error.value.retry_after == 3600
    assert instance.sleeps == []
    assert len(instance.backend.connections) == 1


async def test_500_backoff_has_jitter_and_is_bounded(harness) -> None:
    instance = harness(
        [_response(status=500), _response(status=503), _response()],
        backoff_seconds=1,
        jitter_fraction=0.2,
        max_retry_delay_seconds=2,
    )
    assert (await instance.fetcher.fetch(_source())).status_code == 200
    assert instance.sleeps == [1.1, 2]


async def test_404_is_not_retried(harness) -> None:
    instance = harness([_response(status=404)])
    with pytest.raises(NewsFetchError) as error:
        await instance.fetcher.fetch(_source())
    assert error.value.code == "http_404"
    assert instance.sleeps == []


async def test_interrupted_body_is_not_returned_and_is_retried(harness) -> None:
    instance = harness(
        [_response(b"broken", headers={"Content-Length": "100"}), _response(b"complete")]
    )
    result = await instance.fetcher.fetch(_source())
    assert result.body == b"complete"
    assert len(instance.backend.connections) == 2
    assert instance.backend.active == 0


@pytest.mark.parametrize(
    "payload",
    [
        _response(b"123456789", headers={"Content-Length": "9"}),
        _response(b"9\r\n123456789\r\n0\r\n\r\n", headers={"Transfer-Encoding": "chunked"}),
        _response(gzip.compress(b"x" * 10000), headers={"Content-Encoding": "gzip"}),
    ],
)
async def test_oversize_content_length_chunked_and_compressed_are_bounded(harness, payload) -> None:
    instance = harness([payload], max_response_bytes=8)
    with pytest.raises(NewsFetchError) as error:
        await instance.fetcher.fetch(_source())
    assert error.value.code == "response_too_large"
    assert len(instance.backend.connections) == 1
    assert instance.backend.active == 0


async def test_compressed_decoded_limit_even_when_encoded_body_fits(harness) -> None:
    instance = harness(
        [_response(gzip.compress(b"x" * 10000), headers={"Content-Encoding": "gzip"})],
        max_response_bytes=100,
    )
    with pytest.raises(NewsFetchError) as error:
        await instance.fetcher.fetch(_source())
    assert error.value.code == "response_too_large"


async def test_negotiated_gzip_completes_when_identity_feed_body_stalls(
    harness, monkeypatch
) -> None:
    """A server may stall its identity representation while serving complete gzip promptly."""

    class NegotiatedStream(_Stream):
        async def read(self, max_bytes, timeout=None):
            if b"accept-encoding: gzip\r\n" not in bytes(self.written).lower():
                if self.reads == 0:
                    self.reads += 1
                    return (
                        b"HTTP/1.1 200 OK\r\nContent-Length: 30000\r\n"
                        b"Connection: keep-alive\r\n\r\n<rss>"
                    )
                await asyncio.Event().wait()
            return await super().read(max_bytes, timeout)

    monkeypatch.setattr(f"{__name__}._Stream", NegotiatedStream)
    body = b"<rss><channel>" + b"<item>synthetic excerpt</item>" * 1000 + b"</channel></rss>"
    instance = harness(
        [_response(gzip.compress(body), headers={"Content-Encoding": "gzip"})],
        max_attempts=1,
        max_timeout_seconds=0.2,
        max_response_bytes=65536,
    )
    document = await instance.fetcher.fetch(_source())
    assert document.body == body
    assert len(instance.backend.connections) == 1
    assert instance.backend.connections[0] == (_PUBLIC, 443)
    assert instance.backend.tls_names == ["source.example"]
    assert instance.backend.active == 0


@pytest.mark.parametrize("corruption", ["truncated", "trailing"])
async def test_negotiated_gzip_rejects_incomplete_or_extra_encoded_data(
    harness, corruption
) -> None:
    body = gzip.compress(b"<rss><channel/></rss>")
    body = body[:-4] if corruption == "truncated" else body + b"unexpected trailing data"
    instance = harness([_response(body, headers={"Content-Encoding": "gzip"})], max_attempts=1)
    with pytest.raises(NewsFetchError) as error:
        await instance.fetcher.fetch(_source())
    assert error.value.code == (
        "response_interrupted" if corruption == "truncated" else "invalid_compression"
    )
    assert instance.backend.active == 0


async def test_deadline_includes_body_and_releases_connection(harness) -> None:
    instance = harness([_response()], max_timeout_seconds=0.01, max_attempts=1)
    instance.backend.read_gate = asyncio.Event()
    with pytest.raises(NewsFetchError) as error:
        await instance.fetcher.fetch(_source())
    assert error.value.code == "deadline_exceeded"
    assert instance.backend.active == 0


@pytest.mark.parametrize("phase", ["tls", "headers", "body"])
async def test_deadline_closes_tcp_during_tls_headers_and_body(harness, phase) -> None:
    instance = harness([_response()], max_timeout_seconds=0.01, max_attempts=1)
    instance.backend.block(phase, 0)
    with pytest.raises(NewsFetchError) as error:
        await instance.fetcher.fetch(_source())
    assert error.value.code == "deadline_exceeded"
    assert instance.backend.active == 0


@pytest.mark.parametrize("phase", ["tls", "headers", "body"])
async def test_cancel_closes_only_its_request_and_keeps_neighbor_alive(harness, phase) -> None:
    instance = harness([_response(b"canceled"), _response(b"neighbor")], max_attempts=1)
    _, first_entered = instance.backend.block(phase, 0)
    release_neighbor, neighbor_entered = instance.backend.block("body", 1)
    first = asyncio.create_task(instance.fetcher.fetch(_source(name="canceled")))
    await asyncio.wait_for(first_entered.wait(), 1)
    neighbor = asyncio.create_task(
        instance.fetcher.fetch(
            _source(
                name="neighbor",
                url="https://neighbor.example/feed",
            )
        )
    )
    await asyncio.wait_for(neighbor_entered.wait(), 1)

    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    assert instance.backend.active == 1
    assert not instance.backend.streams[1].closed

    release_neighbor.set()
    assert (await asyncio.wait_for(neighbor, 1)).body == b"neighbor"
    assert instance.backend.active == 0


async def test_close_rejects_waiting_request_without_opening_another_connection(harness) -> None:
    instance = harness(
        [_response(b"active"), _response(b"unexpected")],
        max_connections=1,
        max_attempts=1,
    )
    _, first_entered = instance.backend.block("headers", 0)
    first = asyncio.create_task(instance.fetcher.fetch(_source(name="active")))
    waiting = None
    try:
        await asyncio.wait_for(first_entered.wait(), 1)
        waiting = asyncio.create_task(
            instance.fetcher.fetch(_source(name="waiting", url="https://waiting.example/feed"))
        )
        await asyncio.sleep(0)
        assert len(instance.resolver.calls) == 3
        assert not waiting.done()
        assert len(instance.backend.connections) == 1

        await instance.fetcher.aclose()

        with pytest.raises(NewsFetchError) as error:
            await asyncio.wait_for(waiting, 1)
        assert error.value.code == "fetcher_closed"
        assert len(instance.backend.connections) == 1
        assert instance.backend.active == 0
        assert not instance.fetcher._transport._pools

        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        assert instance.backend.active == 0
    finally:
        tasks = [first, *([waiting] if waiting is not None else [])]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


async def test_circuit_opens_then_allows_single_recovery_probe(harness) -> None:
    instance = harness(
        [_response(status=500), _response(status=500), _response()],
        max_attempts=1,
        circuit_failure_threshold=2,
        circuit_cooldown_seconds=10,
    )
    for _ in range(2):
        with pytest.raises(NewsFetchError):
            await instance.fetcher.fetch(_source())
    with pytest.raises(NewsFetchError) as error:
        await instance.fetcher.fetch(_source())
    assert error.value.code == "circuit_open"
    assert len(instance.backend.connections) == 2
    instance.now += 11
    instance.backend.read_gate = asyncio.Event()
    probe = asyncio.create_task(instance.fetcher.fetch(_source()))
    while len(instance.backend.connections) < 3:
        await asyncio.sleep(0)
    with pytest.raises(NewsFetchError) as error:
        await instance.fetcher.fetch(_source())
    assert error.value.code == "circuit_open"
    instance.backend.read_gate.set()
    assert (await asyncio.wait_for(probe, 1)).status_code == 200


@pytest.mark.parametrize("global_limit", [False, True])
async def test_connection_limits_apply_through_stream_close(harness, global_limit) -> None:
    instance = harness(
        [_response(), _response()],
        per_host_concurrency=1,
        max_connections=1 if global_limit else 16,
    )
    instance.backend.read_gate = asyncio.Event()
    first = asyncio.create_task(instance.fetcher.fetch(_source(name="first")))
    while len(instance.backend.connections) < 1:
        await asyncio.sleep(0)
    second = asyncio.create_task(
        instance.fetcher.fetch(
            _source(
                name="second",
                url="https://other.example/" if global_limit else "https://source.example/second",
            )
        )
    )
    await asyncio.sleep(0.01)
    assert len(instance.backend.connections) == 1
    instance.backend.read_gate.set()
    await asyncio.wait_for(asyncio.gather(first, second), 1)
    assert instance.backend.peak_active == 1


async def test_json_bounded_batch_and_partial_invalid_records(harness) -> None:
    instance = harness([_response(b'{"items":[{"id":1,"value":0.1},"bad",{"id":2}]}')])
    batch = await JSONAPIAdapter(instance.fetcher).fetch(
        _source(parser_config={"items_path": ["items"]}, max_items_per_poll=1)
    )
    assert len(batch.items) == 1 and batch.partial
    assert batch.items[0].external_id == "1"
    assert batch.items[0].data["value"] == Decimal("0.1")


async def test_deeply_nested_json_is_a_safe_adapter_error(harness) -> None:
    instance = harness([_response(b"[" * 20000 + b"0" + b"]" * 20000)])
    with pytest.raises(NewsFetchError) as error:
        await JSONAPIAdapter(instance.fetcher).fetch(_source())
    assert error.value.code == "invalid_json"
    assert instance.backend.active == 0


async def test_collection_clears_200_validators_and_preserves_confirmed_304_cache(
    harness, db_session, session_factory
) -> None:
    from contextlib import asynccontextmanager

    from src.core.settings import NewsSettings
    from src.db.models import ContextSourceRecord
    from src.infrastructure.persistence.repositories.context import ContextRepository
    from src.services.context_ingestion import NewsIngestionService

    instance = harness(
        [
            _response(headers={"ETag": "A", "Last-Modified": "date-A"}),
            _response(status=304),
            _response(),
            _response(),
        ],
        max_attempts=1,
    )
    async with session_factory() as session:
        row = ContextSourceRecord(
            name="validator-regression",
            kind="json_api",
            url="https://source.example/feed",
            enabled=True,
            poll_interval_seconds=60,
            health_status="unavailable",
        )
        session.add(row)
        await session.commit()
        source_id = row.id

    @asynccontextmanager
    async def repositories():
        async with session_factory() as session:
            yield ContextRepository(session, notify_channel="test_news_events")

    async def lease_valid():
        return True

    service = NewsIngestionService(
        repositories,
        {"json_api": JSONAPIAdapter(instance.fetcher)},
        NewsSettings(_env_file=None),
        lease_valid=lease_valid,
        utc_now=lambda: _T0 + timedelta(seconds=instance.now),
        monotonic=lambda: instance.now,
    )
    assert (await service.collect_source(source_id)).status == "success"
    instance.now += 60
    assert (await service.collect_source(source_id)).status == "success"
    async with session_factory() as session:
        source = await session.get(ContextSourceRecord, source_id)
        assert source.etag == "A" and source.last_modified == "date-A"
    instance.now += 60
    assert (await service.collect_source(source_id)).status == "success"
    async with session_factory() as session:
        source = await session.get(ContextSourceRecord, source_id)
        assert source.etag is None and source.last_modified is None
    instance.now += 60
    assert (await service.collect_source(source_id)).status == "success"
    third_request = bytes(instance.backend.streams[2].written)
    assert b"If-None-Match: A" in third_request
    final_request = bytes(instance.backend.streams[3].written)
    assert b"If-None-Match:" not in final_request and b"If-Modified-Since:" not in final_request


@pytest.mark.parametrize("intermediate_failure", [False, True])
async def test_collection_partial_cache_requires_full_200_before_healthy(
    harness, db_session, session_factory, intermediate_failure
) -> None:
    from contextlib import asynccontextmanager

    from sqlalchemy import func, select
    from src.core.settings import NewsSettings
    from src.db.models import ContextRawItemRecord, ContextSourceRecord
    from src.infrastructure.persistence.repositories.context import ContextRepository
    from src.services.context_ingestion import NewsIngestionService

    responses = [
        _response(
            b'[{"id":"partial"},"invalid"]',
            headers={"ETag": "partial-version", "Last-Modified": "partial-date"},
        )
    ]
    if intermediate_failure:
        responses.append(_response(status=500))
    responses.extend(
        [
            _response(status=304),
            _response(b'[{"id":"complete"}]', headers={"ETag": "complete-version"}),
        ]
    )
    instance = harness(responses, max_attempts=1)
    async with session_factory() as session:
        row = ContextSourceRecord(
            name="partial-cache-regression",
            kind="json_api",
            url="https://source.example/feed",
            enabled=True,
            poll_interval_seconds=60,
            etag="earlier-full-version",
            last_success_at=_T0 - timedelta(seconds=60),
        )
        session.add(row)
        await session.commit()
        source_id = row.id

    @asynccontextmanager
    async def repositories():
        async with session_factory() as session:
            yield ContextRepository(session, notify_channel="test_news_events")

    async def lease_valid():
        return True

    async def stored_source():
        async with session_factory() as session:
            return await session.get(ContextSourceRecord, source_id)

    service = NewsIngestionService(
        repositories,
        {"json_api": JSONAPIAdapter(instance.fetcher)},
        NewsSettings(_env_file=None, max_attempts=1),
        lease_valid=lease_valid,
        utc_now=lambda: _T0 + timedelta(seconds=instance.now),
        monotonic=lambda: instance.now,
    )
    assert (await service.collect_source(source_id)).status == "partial"
    source = await stored_source()
    assert source.health_status == "degraded" and source.last_error == "partial_response"
    assert source.etag is None and source.last_modified is None
    async with session_factory() as session:
        assert await session.scalar(select(func.count()).select_from(ContextRawItemRecord)) == 1
    if intermediate_failure:
        instance.now += 60
        assert (await service.collect_source(source_id)).error == "http_500"
        assert (await stored_source()).health_status != "healthy"
    instance.now += 60
    not_modified = await service.collect_source(source_id)
    assert not_modified.status == "failed" and not_modified.error == "unverified_not_modified"
    source = await stored_source()
    assert source.health_status != "healthy" and source.last_success_at == _T0
    assert source.etag is None and source.last_modified is None
    instance.now += 60
    assert (await service.collect_source(source_id)).status == "success"
    source = await stored_source()
    assert source.health_status == "healthy" and source.last_error is None
    assert source.etag == "complete-version"
    for stream in instance.backend.streams[1:]:
        request = bytes(stream.written)
        assert b"If-None-Match:" not in request and b"If-Modified-Since:" not in request


async def test_rss_and_atom_keep_source_fields(harness) -> None:
    rss = b"<rss><channel><item><guid>x</guid><title>Headline</title><link>https://source.example/item</link></item></channel></rss>"
    atom = b'<feed xmlns="http://www.w3.org/2005/Atom"><entry><id>y</id><title>Update</title><link href="https://source.example/y"/></entry></feed>'
    instance = harness([_response(rss), _response(atom)])
    adapter = RSSAdapter(instance.fetcher)
    first = await adapter.fetch(_source("rss"))
    second = await adapter.fetch(_source("rss"))
    assert first.items[0].external_id == "x" and first.items[0].title == "Headline"
    assert second.items[0].source_url == "https://source.example/y"


async def test_xml_entity_and_external_dtd_are_rejected(harness) -> None:
    xml = b'<!DOCTYPE rss [<!ENTITY x SYSTEM "file:///etc/passwd">]><rss><channel><item><title>&x;</title></item></channel></rss>'
    instance = harness([_response(xml)])
    with pytest.raises(NewsFetchError) as error:
        await RSSAdapter(instance.fetcher).fetch(_source("rss"))
    assert error.value.code == "invalid_xml"


async def test_ics_unfolds_raw_vevent_without_interpreting_dates(harness) -> None:
    body = (
        b"BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:meeting-1\r\nSUMMARY:Long\r\n title\r\n"
        b"DTSTART;TZID=America/New_York:20261101T120000\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"
    )
    instance = harness([_response(body)])
    batch = await ICSAdapter(instance.fetcher).fetch(_source("ics"))
    assert batch.items[0].external_id == "meeting-1"
    assert batch.items[0].title == "Longtitle"
    assert "TZID=America/New_York" in batch.items[0].data["ical"]


async def test_html_requires_approved_parser_host_and_checks_redirect_target(harness) -> None:
    class Extractor:
        def extract(self, body: bytes, url: str):
            return [RawSourceItem(url, title="plugin result")]

    instance = harness(
        [
            _response(b"<html></html>"),
            _response(status=302, headers={"Location": "https://unapproved.example/"}),
        ]
    )
    adapter = HTMLAdapter(
        instance.fetcher, Extractor(), allowed_hosts=frozenset({"source.example"})
    )
    assert (await adapter.fetch(_source("html"))).items[0].title == "plugin result"
    with pytest.raises(NewsFetchError) as error:
        await adapter.fetch(_source("html"))
    assert error.value.code == "html_host_not_approved"
    assert len(instance.backend.connections) == 2


@pytest.mark.parametrize(
    ("selector", "filename", "count"),
    [
        ("bybit_announcements", "bybit_announcements.json", 1),
        ("fomc_calendar", "fomc_calendar.html", 3),
        ("alternative_fng", "alternative_fng.json", 2),
    ],
)
async def test_verified_catalog_contract_through_pinned_http(
    harness,
    selector,
    filename,
    count,
) -> None:
    body = (Path(__file__).parents[1] / "fixtures" / "news" / filename).read_bytes()
    instance = harness([_response(body)])
    source = next(
        item
        for item in source_catalog(include_optional=True)
        if item.parser_config["adapter"] == selector
    )
    batch = await SourceAdapterRegistry(instance.fetcher).fetch(source)
    assert len(batch.items) == count and not batch.partial
    assert instance.backend.connections == [(_PUBLIC, 443)]
    assert instance.backend.tls_names == [source.url.split("/", 3)[2]]


@pytest.mark.parametrize("status", [302, 303, 307])
@pytest.mark.parametrize(
    "target",
    [
        "https://unapproved.example/collect",
        "https://api.coingecko.com:8443/collect",
        "http://api.coingecko.com/collect",
    ],
)
async def test_coingecko_header_never_crosses_original_origin(harness, status, target) -> None:
    instance = harness([_response(status=status, headers={"Location": target})])
    provider = MappingCredentialProvider({"known": SecretStr("synthetic-demo-key")})
    source = next(
        item
        for item in source_catalog(include_optional=True)
        if item.parser_config["adapter"] == "coingecko_markets"
    )
    source = source.model_copy(update={"credential_ref": "known"})
    with pytest.raises(NewsFetchError) as error:
        await SourceAdapterRegistry(instance.fetcher, credential_provider=provider).fetch(source)
    assert error.value.code in ("credential_origin_not_approved", "https_downgrade")
    assert len(instance.backend.connections) == 1
    request = bytes(instance.backend.streams[0].written)
    assert b"x-cg-demo-api-key: synthetic-demo-key" in request
    assert b"synthetic-demo-key" not in request.split(b"\r\n", 1)[0]
    assert "synthetic-demo-key" not in str(error.value)


async def test_coingecko_header_survives_same_origin_redirect_without_query_secret(harness) -> None:
    instance = harness(
        [
            _response(status=307, headers={"Location": "/api/v3/coins/markets?vs_currency=usd"}),
            _response(b'[{"id":"bitcoin","name":"Bitcoin","current_price":123.45}]'),
        ]
    )
    source = _source(url="https://api.coingecko.com/api/v3/coins/markets?vs_currency=usd")
    document = await instance.fetcher.fetch(
        source, credential=OriginCredential(SecretStr("test-key"))
    )
    assert document.status_code == 200 and "test-key" not in repr(document)
    for stream in instance.backend.streams:
        request = bytes(stream.written)
        assert b"x-cg-demo-api-key: test-key" in request
        assert b"test-key" not in request.split(b"\r\n", 1)[0]


async def test_bls_ics_preserves_explicit_timezone_fields_for_normalization(harness) -> None:
    source = next(
        item
        for item in source_catalog(include_optional=True)
        if item.parser_config["adapter"] == "bls_ics"
    )
    body = (
        b"BEGIN:VCALENDAR\r\nVERSION:2.0\r\nBEGIN:VEVENT\r\nUID:bls-cpi-synthetic\r\n"
        b"SUMMARY:Consumer Price Index\r\nDTSTART;TZID=US-Eastern:20261110T083000\r\n"
        b"END:VEVENT\r\nEND:VCALENDAR\r\n"
    )
    instance = harness([_response(body)])
    batch = await SourceAdapterRegistry(instance.fetcher).fetch(source)
    assert batch.items[0].external_id == "bls-cpi-synthetic"
    assert "DTSTART;TZID=US-Eastern:20261110T083000" in batch.items[0].data["ical"]


@pytest.mark.parametrize("query", ["x_cg_demo_api_key=synthetic-key", "echo=synthetic-key"])
async def test_coingecko_redirect_cannot_turn_header_secret_into_url(harness, query) -> None:
    instance = harness(
        [
            _response(status=307, headers={"Location": f"/api/v3/coins/markets?{query}"}),
        ]
    )
    source = _source(url="https://api.coingecko.com/api/v3/coins/markets")
    with pytest.raises(NewsFetchError) as error:
        await instance.fetcher.fetch(
            source,
            credential=OriginCredential(SecretStr("synthetic-key")),
        )
    assert error.value.code == "credential_in_url_forbidden"
    assert len(instance.backend.connections) == 1
    assert "synthetic-key" not in str(error.value)
