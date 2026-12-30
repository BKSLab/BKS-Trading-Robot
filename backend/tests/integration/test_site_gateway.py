"""Run the production Nginx access rules against an isolated fake backend.

The fixture uses only nginx:alpine and synthetic cookies. It never starts the
application, contacts an exchange/model, or reads administrator credentials.
"""

from __future__ import annotations

import base64
import hashlib
import http.client
import json
import sys
import threading
import time
from collections.abc import Iterator
from contextlib import closing
from dataclasses import dataclass, field
from http.cookies import CookieError, SimpleCookie
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

import docker
import httpx
import pytest
from testcontainers.core.container import DockerContainer
from testcontainers.core.network import Network

_COOKIE = "bks_admin_session=test-valid"
_PRIVATE_PAGE = "PRIVATE_APPLICATION_SENTINEL"
_PRIVATE_ASSET = "PRIVATE_JAVASCRIPT_SENTINEL"
_PRIVATE_API = "PRIVATE_BACKEND_SENTINEL"
_PUBLIC_LOGIN = "PUBLIC_LOGIN_SENTINEL"
_WS_KEY = "dGhlIHNhbXBsZSBub25jZQ=="
_WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


@dataclass
class _StubState:
    revoked: bool = False
    auth_status: int | None = None
    requests: list[dict[str, str]] = field(default_factory=list)
    lock: threading.Lock = field(default_factory=threading.Lock)

    def reset(self) -> None:
        with self.lock:
            self.revoked = False
            self.auth_status = None
            self.requests.clear()


class _AuthStubServer(ThreadingHTTPServer):
    def __init__(self, state: _StubState) -> None:
        super().__init__(("0.0.0.0", 0), _AuthStubHandler)
        self.state = state


class _AuthStubHandler(BaseHTTPRequestHandler):
    server: _AuthStubServer
    protocol_version = "HTTP/1.1"

    def log_message(self, _format: str, *args: object) -> None:
        pass

    def _record_request(self) -> str:
        path = urlsplit(self.path).path
        with self.server.state.lock:
            self.server.state.requests.append(
                {
                    "method": self.command,
                    "path": path,
                    "host": self.headers.get("Host", ""),
                    "cookie": self.headers.get("Cookie", ""),
                    "upgrade": self.headers.get("Upgrade", ""),
                    "connection": self.headers.get("Connection", ""),
                }
            )
        return path

    def _authenticated(self) -> bool:
        cookie: SimpleCookie = SimpleCookie()
        try:
            cookie.load(self.headers.get("Cookie", ""))
        except CookieError:
            return False
        token = cookie.get("bks_admin_session")
        with self.server.state.lock:
            return bool(token and token.value == "test-valid" and not self.server.state.revoked)

    def _send(self, status: int, body: str = "", **headers: str) -> None:
        encoded = body.encode()
        self.send_response(status)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(encoded)))
        for key, value in headers.items():
            self.send_header(key.replace("_", "-"), value)
        self.end_headers()
        if encoded:
            self.wfile.write(encoded)

    def do_GET(self) -> None:
        path = self._record_request()
        if path == "/api/v1/auth/session":
            with self.server.state.lock:
                forced_status = self.server.state.auth_status
            if forced_status:
                self._send(forced_status, "synthetic session storage failure")
            elif self._authenticated():
                self._send(200, '{"username":"gateway-test","csrf_token":"test-csrf"}')
            else:
                self._send(401, "synthetic invalid session")
            return
        if path == "/api/v1/stream" and self.headers.get("Upgrade", "").lower() == "websocket":
            key = self.headers.get("Sec-WebSocket-Key", "")
            accept = base64.b64encode(
                hashlib.sha1((key + _WS_GUID).encode(), usedforsecurity=False).digest()
            ).decode()
            self.send_response(101)
            self.send_header("Upgrade", "websocket")
            self.send_header("Connection", "Upgrade")
            self.send_header("Sec-WebSocket-Accept", accept)
            self.end_headers()
            self.close_connection = True
            return
        self._send(200, _PRIVATE_API)

    def do_POST(self) -> None:
        path = self._record_request()
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length)
        if path == "/api/v1/auth/login":
            if body == b'{"username":"gateway-test","password":"test-only-password"}':
                with self.server.state.lock:
                    self.server.state.revoked = False
                self._send(
                    200,
                    '{"username":"gateway-test","csrf_token":"test-csrf"}',
                    Set_Cookie=f"{_COOKIE}; Path=/; HttpOnly; SameSite=Strict",
                )
            else:
                self._send(401, "synthetic invalid credentials")
            return
        if path == "/api/v1/auth/logout":
            if not self._authenticated() or self.headers.get("X-CSRF-Token") != "test-csrf":
                self._send(403)
                return
            with self.server.state.lock:
                self.server.state.revoked = True
            self._send(204, Set_Cookie="bks_admin_session=; Path=/; Max-Age=0; HttpOnly")
            return
        self._send(200, _PRIVATE_API)


@dataclass
class _Gateway:
    client: httpx.Client
    state: _StubState

    def websocket(self, cookie: str | None = None) -> tuple[int, bytes]:
        address = urlsplit(str(self.client.base_url))
        connection = http.client.HTTPConnection(address.hostname, address.port, timeout=3)
        headers = {
            "Connection": "Upgrade",
            "Upgrade": "websocket",
            "Sec-WebSocket-Version": "13",
            "Sec-WebSocket-Key": _WS_KEY,
        }
        if cookie is not None:
            headers["Cookie"] = cookie
        try:
            connection.request("GET", "/api/v1/stream", headers=headers)
            response = connection.getresponse()
            return response.status, b"" if response.status == 101 else response.read()
        finally:
            connection.close()


@pytest.fixture(scope="module")
def site_gateway(tmp_path_factory: pytest.TempPathFactory) -> Iterator[_Gateway]:
    """Use the actual config; replace only the backend's network address."""
    root = Path(__file__).resolve().parents[3]
    state = _StubState()
    server = _AuthStubServer(state)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    container: DockerContainer | None = None
    network: Network | None = None
    client: httpx.Client | None = None
    thread.start()
    try:
        directory = tmp_path_factory.mktemp("site-gateway")
        public = directory / "html"
        (public / "assets").mkdir(parents=True)
        (public / "index.html").write_text(_PRIVATE_PAGE, encoding="utf-8")
        (public / "login.html").write_text(_PUBLIC_LOGIN, encoding="utf-8")
        (public / "assets" / "app.js").write_text(_PRIVATE_ASSET, encoding="utf-8")
        config = (root / "frontend" / "nginx.conf").read_text(encoding="utf-8")
        assert "backend:8000" in config, "Gateway must proxy the internal backend service"
        # Production's resolver 127.0.0.11 exists only on a user-defined network.
        network = Network().create()
        upstream_host = "host.docker.internal"
        if sys.platform == "linux":
            with closing(docker.from_env()) as docker_client:
                details = docker_client.networks.get(network.id).attrs
            # Native Linux has no Desktop DNS alias; the host owns this gateway.
            upstream_host = details["IPAM"]["Config"][0]["Gateway"]
        config = config.replace("backend:8000", f"{upstream_host}:{server.server_port}")
        mounted_config = directory / "default.conf"
        mounted_config.write_text(config, encoding="utf-8")
        container = (
            DockerContainer("nginx:alpine")
            .with_network(network)
            .with_exposed_ports(80)
            .with_volume_mapping(str(mounted_config), "/etc/nginx/conf.d/default.conf", "ro")
            .with_volume_mapping(str(public), "/usr/share/nginx/html", "ro")
        )
        container.start()
        host = container.get_container_host_ip()
        port = container.get_exposed_port(80)
        client = httpx.Client(
            base_url=f"http://{host}:{port}", timeout=3, follow_redirects=False, trust_env=False
        )
        deadline = time.monotonic() + 10
        while True:
            try:
                if client.get("/login").status_code == 200:
                    break
            except httpx.TransportError:
                pass
            if time.monotonic() >= deadline:
                logs = container.get_wrapped_container().logs(tail=20).decode(errors="replace")
                pytest.fail(f"Nginx did not serve the public login within 10 seconds:\n{logs}")
            time.sleep(0.05)
        # Fail once during setup if host routing/DNS is unavailable instead of
        # waiting for the same upstream timeout in every protected-route test.
        probe = client.get("/api/v1/auth/session")
        assert probe.status_code == 401, "Gateway auth probe must reach the synthetic backend"
        yield _Gateway(client, state)
    finally:
        if client is not None:
            client.close()
        try:
            if container is not None:
                container.stop()
        finally:
            try:
                if network is not None:
                    network.remove()
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=3)


@pytest.fixture
def gateway(site_gateway: _Gateway) -> _Gateway:
    site_gateway.state.reset()
    site_gateway.client.cookies.clear()
    return site_gateway


def _assert_private_content_absent(response: httpx.Response) -> None:
    for sentinel in (_PRIVATE_PAGE, _PRIVATE_ASSET, _PRIVATE_API):
        assert sentinel not in response.text


def _assert_no_store(response: httpx.Response) -> None:
    assert "no-store" in response.headers.get("Cache-Control", "").lower()


def _assert_generic_unauthorized(gateway: _Gateway, response: httpx.Response) -> None:
    baseline = gateway.client.get(
        "/api/v1/auth/session", headers={"Cookie": "bks_admin_session=invalid-baseline"}
    )
    assert response.status_code == baseline.status_code == 401
    # An empty response and Nginx's standard HTML error are both generic. Neither
    # may relay fake session storage details or vary with the protected resource.
    assert response.content == baseline.content
    assert b"synthetic" not in response.content
    _assert_private_content_absent(response)
    _assert_no_store(response)


def _login(gateway: _Gateway) -> httpx.Response:
    response = gateway.client.post(
        "/api/v1/auth/login",
        content=json.dumps(
            {"username": "gateway-test", "password": "test-only-password"}, separators=(",", ":")
        ),
        headers={"Content-Type": "application/json", "Origin": str(gateway.client.base_url)},
    )
    assert response.status_code == 200
    assert "Path=/;" in response.headers["Set-Cookie"]
    _assert_no_store(response)
    return response


def test_only_login_document_is_public(gateway: _Gateway) -> None:
    response = gateway.client.get("/login")
    assert response.status_code == 200
    assert response.text == _PUBLIC_LOGIN
    _assert_no_store(response)
    assert gateway.state.requests == []


@pytest.mark.parametrize(
    "path",
    ["/", "/llm", "/index.html", "/assets/app.js", "/login.html", "/login/", "/unknown/link"],
)
def test_anonymous_html_assets_and_routes_redirect_to_login(gateway: _Gateway, path: str) -> None:
    response = gateway.client.get(path)
    assert response.status_code == 302
    assert response.headers["Location"] == "/login"
    _assert_private_content_absent(response)
    _assert_no_store(response)


@pytest.mark.parametrize(
    "path",
    [
        "/api/v1/market/BTCUSDT/ticker",
        "/api/v1/llm/settings",
        "/api/v1/auth/session",
        "/api/v1/auth/logout",
        "/api/v1/auth/login/",
        "/health",
        "/health/live",
        "/health/ready",
    ],
)
def test_anonymous_api_and_health_return_generic_unauthorized(gateway: _Gateway, path: str) -> None:
    response = gateway.client.get(path)
    _assert_generic_unauthorized(gateway, response)


@pytest.mark.parametrize("method", ["POST", "PATCH", "DELETE"])
def test_mutating_private_api_is_rejected_without_session(gateway: _Gateway, method: str) -> None:
    response = gateway.client.request(method, "/api/v1/llm/settings", json={"enabled": True})
    _assert_generic_unauthorized(gateway, response)
    assert not any(request["path"] == "/api/v1/llm/settings" for request in gateway.state.requests)


@pytest.mark.parametrize("method", ["GET", "HEAD", "OPTIONS", "PUT", "DELETE"])
def test_login_api_is_public_only_for_post(gateway: _Gateway, method: str) -> None:
    response = gateway.client.request(method, "/api/v1/auth/login")
    assert response.status_code in (401, 403, 404, 405)
    _assert_private_content_absent(response)
    assert not any(request["path"] == "/api/v1/auth/login" for request in gateway.state.requests)


@pytest.mark.parametrize(
    "path",
    [
        "/docs",
        "/docs/",
        "/docs/oauth2-redirect",
        "/redoc",
        "/redoc/",
        "/openapi.json",
        "/%64ocs",
        "/_session_check",
        "/%5fsession_check",
    ],
)
@pytest.mark.parametrize("cookie", [None, _COOKIE])
def test_documentation_and_internal_auth_check_are_never_public(
    gateway: _Gateway, path: str, cookie: str | None
) -> None:
    response = gateway.client.get(path, headers={"Cookie": cookie} if cookie else {})
    assert response.status_code == 404
    _assert_private_content_absent(response)


@pytest.mark.parametrize(
    "cookie", ["bks_admin_session=expired", "bks_admin_session=malformed", "irrelevant=test-valid"]
)
def test_invalid_or_expired_cookies_do_not_bypass_gateway(gateway: _Gateway, cookie: str) -> None:
    response = gateway.client.get("/api/v1/llm/settings", headers={"Cookie": cookie})
    _assert_generic_unauthorized(gateway, response)
    page = gateway.client.get("/llm", headers={"Cookie": cookie})
    assert page.status_code == 302
    _assert_private_content_absent(page)


def test_forwarded_and_host_headers_cannot_replace_session(gateway: _Gateway) -> None:
    response = gateway.client.get(
        "/api/v1/market/BTCUSDT/ticker",
        headers={
            "Host": "localhost",
            "X-Forwarded-Host": "localhost",
            "X-Forwarded-For": "127.0.0.1",
            "X-Forwarded-Proto": "https",
            "X-Authenticated-User": "administrator",
            "X-Original-URI": "/login",
        },
    )
    _assert_generic_unauthorized(gateway, response)


@pytest.mark.parametrize(
    ("path", "body"),
    [
        ("/", _PRIVATE_PAGE),
        ("/llm", _PRIVATE_PAGE),
        ("/assets/app.js", _PRIVATE_ASSET),
        ("/api/v1/market/BTCUSDT/ticker", _PRIVATE_API),
        ("/health/ready", _PRIVATE_API),
    ],
)
def test_valid_session_serves_private_resources_without_cache(
    gateway: _Gateway, path: str, body: str
) -> None:
    response = gateway.client.get(path, headers={"Cookie": _COOKIE, "Host": "gateway.test"})
    assert response.status_code == 200
    assert response.text == body
    _assert_no_store(response)
    checks = [request for request in gateway.state.requests if request["path"].endswith("/session")]
    assert checks
    assert all(request["method"] == "GET" for request in checks)
    assert all(request["cookie"] == _COOKIE for request in checks)
    assert all(request["host"] == "gateway.test" for request in checks)


def test_login_sets_site_cookie_and_logout_revokes_old_cookie(gateway: _Gateway) -> None:
    _login(gateway)
    private = gateway.client.get("/assets/app.js")
    assert private.status_code == 200
    assert private.text == _PRIVATE_ASSET
    _assert_no_store(private)
    response = gateway.client.post("/api/v1/auth/logout", headers={"X-CSRF-Token": "test-csrf"})
    assert response.status_code == 204
    _assert_no_store(response)
    assert gateway.client.cookies.get("bks_admin_session") is None
    cached_page = gateway.client.get(
        "/",
        headers={
            "Cookie": _COOKIE,
            "If-None-Match": private.headers.get("ETag", '"old-tag"'),
            "If-Modified-Since": "Wed, 21 Oct 2099 07:28:00 GMT",
        },
    )
    assert cached_page.status_code == 302
    _assert_private_content_absent(cached_page)
    _assert_no_store(cached_page)
    session = gateway.client.get("/api/v1/auth/session", headers={"Cookie": _COOKIE})
    assert session.status_code == 401


def test_websocket_upgrade_requires_and_forwards_session(gateway: _Gateway) -> None:
    status, body = gateway.websocket()
    assert status == 401
    assert body == gateway.client.get("/api/v1/auth/session").content
    assert b"synthetic" not in body
    assert not any(request["upgrade"] for request in gateway.state.requests)
    status, _ = gateway.websocket(_COOKIE)
    assert status == 101
    upstream = [request for request in gateway.state.requests if request["upgrade"]]
    assert len(upstream) == 1
    assert upstream[0]["path"] == "/api/v1/stream"
    assert upstream[0]["cookie"] == _COOKIE
    assert upstream[0]["upgrade"].lower() == "websocket"
    assert "upgrade" in upstream[0]["connection"].lower()


def test_session_storage_outage_never_serves_previously_authorized_content(
    gateway: _Gateway,
) -> None:
    assert gateway.client.get("/", headers={"Cookie": _COOKIE}).status_code == 200
    with gateway.state.lock:
        gateway.state.auth_status = 503
    for path in ("/", "/assets/app.js", "/api/v1/llm/settings"):
        response = gateway.client.get(path, headers={"Cookie": _COOKIE})
        assert response.status_code == 503
        _assert_private_content_absent(response)
        _assert_no_store(response)
    status, _ = gateway.websocket(_COOKIE)
    assert status == 503
    assert gateway.client.get("/login").status_code == 200


def test_login_throttle_cannot_be_bypassed_by_changing_forwarded_ip(gateway: _Gateway) -> None:
    # Run last: this deliberately fills the isolated Nginx instance's login budget.
    statuses = []
    for index in range(32):
        response = gateway.client.post(
            "/api/v1/auth/login",
            json={"username": "gateway-test", "password": "wrong-test-password"},
            headers={"X-Forwarded-For": f"192.0.2.{index + 1}"},
        )
        statuses.append(response.status_code)
        _assert_no_store(response)
    assert set(statuses) <= {401, 429}
    assert 429 in statuses, "Gateway must throttle login attempts independently of spoofed headers"
