"""Unit tests for the standalone Flask Vertebra extension."""

import asyncio
import base64
import collections
import concurrent.futures
import fnmatch
import hashlib
import hmac
import io
import json
import os
import queue
import subprocess
import sys
import threading
import time
import types
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import click
import msgspec
import pydantic
import pytest
from advanced_alchemy.config import EngineConfig, RoutingConfig
from advanced_alchemy.extensions.flask import (
    SQLAlchemyAsyncConfig as FlaskSQLAlchemyAsyncConfig,
)
from advanced_alchemy.extensions.flask import (
    SQLAlchemySyncConfig as FlaskSQLAlchemySyncConfig,
)
from click.testing import CliRunner
from flask import Blueprint, Flask, current_app, has_app_context, jsonify, make_response, request, session
from flask import Response as FlaskResponse
from flask.json.provider import JSONProvider as FlaskJSONProvider
from flask.sessions import SessionInterface
from flask_caching import Cache as FlaskCache
from flask_caching.backends.base import BaseCache
from sqlalchemy import create_engine
from sqlalchemy.pool import NullPool

import vertebra.extensions.flask.cache as flask_cache_mod
import vertebra.extensions.flask.fastpath as flask_fastpath_mod
from vertebra._vertebra import AsgiProtocol, AsgiScope, Request, WsgiEnviron, WsgiInput, run_wsgi_callable
from vertebra.agent.mcp.client import mcp_request_headers
from vertebra.agent.mcp.models import MCP_PROTOCOL_VERSION
from vertebra.agent.mcp.models import MCPConfig as CanonicalMCPConfig
from vertebra.agent.mcp.protocol import stateless_request_meta
from vertebra.agent.mcp.routes import WsgiMCPApp
from vertebra.cache import SyncCacheStore
from vertebra.cli import VertebraEnv, cli
from vertebra.cli import run as run_mod
from vertebra.cli.errors import EXIT_CONFIG_ERROR
from vertebra.db.driver import NotificationEvent, SyncNotificationSource
from vertebra.extensions.alchemy import (
    create_async_alchemy_config,
    create_flask_alchemy,
    create_sync_alchemy_config,
)
from vertebra.extensions.flask import (
    AssetManifest,
    AsyncAPIDocsConfig,
    AsyncObjectStore,
    AsyncStorageRegistry,
    AuthenticatedPrincipal,
    CacheBackend,
    CacheSessionInterface,
    ChannelsBackend,
    DirectRouteDispatcher,
    FlaskCachingBackend,
    FlaskPluginState,
    JSONProvider,
    JWTAuthGuard,
    MailBackend,
    MailConfig,
    MailMessage,
    MCPConfig,
    MemoryConfig,
    OpenAPIConfig,
    QueueBackend,
    RateLimitGuard,
    RouteCompiler,
    SwaggerDocsConfig,
    SyncObjectStore,
    SyncStorageRegistry,
    VertebraConfig,
    VertebraPlugin,
    ViteAssetBridge,
    ViteConfig,
    attach_channels,
    attach_storage,
    attach_vite,
    clear_vite_bridges,
    convert_werkzeug_rule,
    get_vertebra_client_path,
    get_vertebra_client_vite_aliases,
    mcp_tool,
    offload_middlewares,
    send_storage_file,
    vertebra_route,
    vite_asset,
    vite_hmr_client,
)
from vertebra.framework.queues import (
    CronLease,
    DeadLetterEntry,
    QueueService,
    TaskLane,
)
from vertebra.framework.queues import (
    QueueBackend as QueueBackendProtocol,
)
from vertebra.framework.queues import TaskEnvelope as CoreTaskEnvelope
from vertebra.server.channels import ChannelEnvelope
from vertebra.server.routing.compiled import get_attached_fastpath
from vertebra.utils.serializers import decode_json, encode_json_bytes, encode_msgpack_bytes

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator, Sequence


class CreateOrderPayload(msgspec.Struct, frozen=True, gc=False):
    """Order creation payload."""

    sku: str
    qty: int


class PydanticOrderPayload(pydantic.BaseModel):
    """Pydantic order payload."""

    sku: str
    qty: int


class _MockRule:
    """Minimal Werkzeug Rule double."""

    def __init__(self, rule: str, endpoint: str, methods: tuple[str, ...]) -> None:
        self.rule = rule
        self.endpoint = endpoint
        self.methods = methods


class _MockUrlMap:
    """Minimal Werkzeug Map double."""

    def __init__(self, rules: list[_MockRule]) -> None:
        self._rules = rules

    def iter_rules(self) -> list[_MockRule]:
        return list(self._rules)


class _MockFlaskApp:
    """Minimal Flask application double supporting URL rules, context processors, and WSGI."""

    def __init__(self, static_folder: str | None = None) -> None:
        self._rules: list[_MockRule] = []
        self.url_map = _MockUrlMap(self._rules)
        self.view_functions: dict[str, Callable[..., Any]] = {}
        self.extensions: dict[str, Any] = {}
        self.config: dict[str, Any] = {
            "COMPRESS_REGISTER": True,
            "COMPRESS_MIN_SIZE": 256,
            "CORS_ORIGINS": ["https://app.example.com"],
            "CORS_SUPPORTS_CREDENTIALS": True,
        }
        self.static_folder = static_folder
        self.static_url_path = "/static"
        self.context_processors: list[Callable[[], dict[str, Any]]] = []

        def _base_wsgi(environ: Any, start_response: "Callable[..., Any]") -> list[bytes]:
            start_response("404 Not Found", [("content-type", "text/plain")])
            return [b"fallback-404"]

        self.wsgi_app: Callable[..., Any] = _base_wsgi

    def add_url_rule(
        self,
        rule: str,
        endpoint: str | None = None,
        view_func: "Callable[..., Any] | None" = None,
        methods: list[str] | None = None,
    ) -> None:
        ep = endpoint or (view_func.__name__ if view_func is not None else "index")
        self._rules.append(_MockRule(rule, ep, tuple(methods or ["GET"])))
        if view_func is not None:
            self.view_functions[ep] = view_func

    def context_processor(self, fn: "Callable[[], dict[str, Any]]") -> "Callable[[], dict[str, Any]]":
        self.context_processors.append(fn)
        return fn


def test_convert_werkzeug_rule_and_flask_fastpath(tmp_path: Any) -> None:
    """Verify Werkzeug rule conversion, zero-copy msgspec/pydantic fastpath, OpenAPI, and MCP."""
    matchit_path, converters = convert_werkzeug_rule("/orders/<int:order_id>/<path:rest>")
    assert matchit_path == "/orders/{order_id}/{*rest}"
    assert converters == (("order_id", "int"), ("rest", "path"))

    static_dir = tmp_path / "static"
    static_dir.mkdir()
    app = _MockFlaskApp(static_folder=str(static_dir))

    @mcp_tool(name="create_order", description="Create a new order")
    def create_order(order_id: int, body: CreateOrderPayload) -> dict[str, Any]:
        return {"order_id": order_id, "sku": body.sku, "qty": body.qty}

    vertebra_route(create_order, status_code=201)

    @vertebra_route
    def create_pydantic_order(body: PydanticOrderPayload) -> PydanticOrderPayload:
        return PydanticOrderPayload(sku=body.sku.upper(), qty=body.qty + 1)

    app.add_url_rule("/orders/<int:order_id>", endpoint="create_order", view_func=create_order, methods=["POST"])
    app.add_url_rule(
        "/pydantic-orders",
        endpoint="create_pydantic_order",
        view_func=create_pydantic_order,
        methods=["POST"],
    )

    plugin = VertebraPlugin(
        app,
        config=VertebraConfig(
            openapi=OpenAPIConfig(
                title="Orders Flask API",
                version="1.2.0",
                swagger=SwaggerDocsConfig(path="/swagger"),
                asyncapi=AsyncAPIDocsConfig(path="/asyncapi"),
                enabled_docs=("scalar", "swagger", "asyncapi"),
            ),
            mcp=MCPConfig(server_name="flask-orders-mcp"),
            vite=ViteConfig(asset_url="/static/build/"),
        ),
    )

    req = Request.from_parts(
        method="POST",
        path="/orders/42",
        headers=[(b"content-type", b"application/json")],
        body=b'{"sku":"BOOK-1","qty":3}',
    )
    resp = plugin.handle_request(req)
    assert resp.status == 201
    assert decode_json(bytes(resp.body)) == {"order_id": 42, "sku": "BOOK-1", "qty": 3}

    wsgi_env = WsgiEnviron.from_parts(
        method="POST",
        path="/pydantic-orders",
        headers=[(b"content-type", b"application/json")],
        body=b'{"sku":"pen","qty":9}',
    )
    wsgi_resp = run_wsgi_callable(app.wsgi_app, wsgi_env)
    assert wsgi_resp.status == 200
    assert decode_json(bytes(wsgi_resp.body)) == {"sku": "PEN", "qty": 10}

    assert plugin.openapi_schema is not None
    assert "/orders/{order_id}" in plugin.openapi_schema["paths"]
    assert plugin.offload_bundle is not None
    assert plugin.offload_bundle.compression is not None
    assert plugin.offload_bundle.cors is not None
    assert len(plugin.offload_bundle.static_mounts) == 1
    assert len(app.context_processors) == 1
    ctx_vars = app.context_processors[0]()
    assert "vite_hmr_client" in ctx_vars
    assert "vite_asset" in ctx_vars

    assert plugin.mcp_registry is not None
    mcp_headers, mcp_body = _stateless_mcp_request("tools/list")
    mcp_req = Request.from_parts(method="POST", path="/mcp", headers=mcp_headers, body=mcp_body)
    mcp_resp = plugin.handle_request(mcp_req)
    assert mcp_resp.status == 200
    mcp_payload = decode_json(bytes(mcp_resp.body))
    assert any(t["name"] == "create_order" for t in mcp_payload["result"]["tools"])


async def test_flask_ecosystem_bridges() -> None:
    """Verify Flask CacheBackend (sync + async), Storage, Mail, Queue, and Security bridges."""
    app = _MockFlaskApp()
    cache = FlaskCachingBackend.factory(app, {"CACHE_DEFAULT_TIMEOUT": 60, "CACHE_KEY_PREFIX": "test:"}, [], {})
    assert cache.set("k1", {"v": 1}) is True
    assert cache.get("k1") == {"v": 1}
    await cache.aset("k2", {"v": 2})
    assert await cache.aget("k2") == {"v": 2}
    assert cache.get_many("k1", "k2") == [{"v": 1}, {"v": 2}]
    assert await cache.aget_many("k1", "k2") == [{"v": 1}, {"v": 2}]

    calls = 0

    @cache.cached(timeout=30)
    def compute(x: int) -> int:
        nonlocal calls
        calls += 1
        return x * 2

    assert compute(5) == 10
    assert compute(5) == 10
    assert calls == 1

    store = SyncObjectStore.from_config(MemoryConfig())
    store.put("reports/q1.txt", b"quarter-1")
    reg = attach_storage(app, store)
    assert isinstance(reg, SyncStorageRegistry)
    file_resp = send_storage_file(reg.get("default"), "reports/q1.txt", as_attachment=True, download_name="q1.txt")
    assert isinstance(file_resp, FlaskResponse)
    assert file_resp.status_code == 200
    assert file_resp.get_data() == b"quarter-1"
    assert 'filename="q1.txt"' in (file_resp.headers.get("Content-Disposition") or "")

    async_store = AsyncObjectStore.from_config(MemoryConfig())
    await async_store.put("reports/q2.txt", b"quarter-2")
    async_reg = attach_storage(app, async_store, attribute="async_storage")
    assert isinstance(async_reg, AsyncStorageRegistry)
    assert bytes(await async_reg.get("default").get("reports/q2.txt")) == b"quarter-2"

    mail = MailBackend(MailConfig(suppress_send=True))
    mail.init_app(app)
    mail.send(MailMessage(subject="Hello", recipients=("user@example.com",), body="Welcome"))
    await mail.asend(MailMessage(subject="Async Hello", recipients=("user@example.com",), body="Async Welcome"))
    assert len(mail.outbox) == 2

    queue = QueueBackend()

    @queue.task("multiply")
    def multiply(a: int, b: int) -> int:
        return a * b

    await queue.aenqueue("multiply", 6, 7)
    assert queue.run_next() == 42

    limiter = RateLimitGuard(capacity=2, refill_rate=1.0)
    assert limiter.allow("ip-1") is True
    assert limiter.allow("ip-1") is True

    jwt = JWTAuthGuard(b"super-secret-key-at-least-32-bytes-long")
    assert jwt.verify_header(None) is None
    assert jwt.verify_header("Basic abc") is None

    channels = attach_channels(app)
    channels.subscribe(["flask-alerts"])
    channels.publish("flask-alerts", {"alert": "critical"})
    listener = channels.listen(["flask-alerts"])
    msg = next(listener)
    assert msg.channel == "flask-alerts"
    assert b"critical" in msg.data
    channels.close()


async def test_flask_fastpath_async_views_wrap_asgi_and_wsgi_send_raw_response() -> None:
    """Verify Flask DirectRouteDispatcher skips async views on WSGI without double-execution, runs sync via send_raw_response, and runs async via wrap_asgi."""
    app = _MockFlaskApp()
    async_calls = {"count": 0}

    def create_sync_order(order_id: int, body: CreateOrderPayload) -> dict[str, Any]:
        return {"order_id": order_id, "sku": body.sku, "qty": body.qty, "mode": "sync"}

    vertebra_route(create_sync_order, status_code=201)

    async def suspended_async_order(order_id: int, body: CreateOrderPayload) -> dict[str, Any]:
        async_calls["count"] += 1
        await asyncio.sleep(0)
        return {"order_id": order_id, "sku": body.sku, "qty": body.qty, "mode": "suspended"}

    vertebra_route(suspended_async_order, status_code=200)

    app.add_url_rule(
        "/sync-orders/<int:order_id>",
        endpoint="create_sync_order",
        view_func=create_sync_order,
        methods=["POST"],
    )
    app.add_url_rule(
        "/suspended-orders/<int:order_id>",
        endpoint="suspended_async_order",
        view_func=suspended_async_order,
        methods=["POST"],
    )

    compiler = RouteCompiler(app)
    fastpath = DirectRouteDispatcher.from_app(app)
    wrapped_wsgi = fastpath.wrap_wsgi()
    assert getattr(wrapped_wsgi, "__vertebra_fastpath__", None) is fastpath
    assert len(compiler.entries) == len(fastpath.routes)

    req_async = Request.from_parts(
        method="POST",
        path="/suspended-orders/11",
        headers=[(b"content-type", b"application/json")],
        body=b'{"sku":"A-11","qty":2}',
    )
    assert fastpath.dispatch(req_async) is None
    assert async_calls["count"] == 0

    wsgi_async_env = WsgiEnviron.from_parts(
        method="POST",
        path="/suspended-orders/11",
        headers=[(b"content-type", b"application/json")],
        body=b'{"sku":"A-11","qty":2}',
    )
    assert fastpath.dispatch_wsgi(wsgi_async_env, lambda _s, _h: None) is None
    assert async_calls["count"] == 0

    raw_wsgi_calls: list[tuple[int, Any, bytes]] = []

    class _RawWsgiStartResponse:
        def __call__(self, _status_line: str, _headers: Any) -> None:
            raise AssertionError("Standard start_response must not be called when send_raw_response is present")

        def send_raw_response(self, status: int, headers: Any, body: bytes) -> list[bytes]:
            raw_wsgi_calls.append((status, headers, body))
            return [body]

    wsgi_env = WsgiEnviron.from_parts(
        method="POST",
        path="/sync-orders/12",
        headers=[(b"content-type", b"application/json")],
        body=b'{"sku":"A-12","qty":5}',
    )
    wsgi_chunks = fastpath.dispatch_wsgi(wsgi_env, _RawWsgiStartResponse())
    assert wsgi_chunks is not None
    assert len(raw_wsgi_calls) == 1
    assert raw_wsgi_calls[0][0] == 201
    assert decode_json(raw_wsgi_calls[0][2]) == {
        "order_id": 12,
        "sku": "A-12",
        "qty": 5,
        "mode": "sync",
    }

    asgi_app = fastpath.wrap_asgi()
    proto = AsgiProtocol(b'{"sku":"S-99","qty":7}')
    scope = AsgiScope.from_parts(
        method="POST",
        path="/flask/suspended-orders/99",
        headers=[(b"content-type", b"application/json")],
        body=b'{"sku":"S-99","qty":7}',
    )
    scope["root_path"] = "/flask"
    await asgi_app(scope, proto.receive, proto.send)
    assert proto.complete is True
    assert proto.status == 200
    assert async_calls["count"] == 1
    assert decode_json(proto.take_response().body) == {
        "order_id": 99,
        "sku": "S-99",
        "qty": 7,
        "mode": "suspended",
    }


def test_flask_fastpath_wsgi_uses_standard_http_status_lines() -> None:
    """Flask WSGI fastpath formats standard HTTP reason phrases instead of generic OK/ERROR lines."""
    app = _MockFlaskApp()

    @vertebra_route
    def missing_item() -> tuple[dict[str, str], int]:
        return {"error": "missing"}, 404

    def created_item() -> dict[str, str]:
        return {"created": "yes"}

    vertebra_route(created_item, status_code=201)

    app.add_url_rule("/missing", endpoint="missing_item", view_func=missing_item, methods=["GET"])
    app.add_url_rule("/created", endpoint="created_item", view_func=created_item, methods=["POST"])

    fastpath = DirectRouteDispatcher.from_app(app)
    recorded_statuses: list[str] = []

    def _start_response(status_line: str, _headers: list[tuple[str, str]]) -> None:
        recorded_statuses.append(status_line)

    chunks_404 = fastpath.dispatch_wsgi({"REQUEST_METHOD": "GET", "PATH_INFO": "/missing"}, _start_response)
    assert chunks_404 is not None
    assert decode_json(chunks_404[0]) == {"error": "missing"}

    chunks_201 = fastpath.dispatch_wsgi({"REQUEST_METHOD": "POST", "PATH_INFO": "/created"}, _start_response)
    assert chunks_201 is not None
    assert decode_json(chunks_201[0]) == {"created": "yes"}

    assert recorded_statuses == ["404 Not Found", "201 Created"]


async def test_flask_fastpath_dispatch_async_preserves_query_and_headers() -> None:
    """Flask ASGI fastpath forwards query string, headers, TLS scheme, and path params onto Request."""
    app = _MockFlaskApp()
    captured: list[dict[str, Any]] = []

    @vertebra_route
    async def inspect_async(request: Request, item_id: int) -> dict[str, Any]:
        captured.append(
            {
                "item_id": item_id,
                "path": request.path,
                "query": request.query,
                "headers": request.headers_dict(),
                "trace": request.headers.get("x-trace-id"),
            }
        )
        return {"ok": True, "item_id": item_id}

    app.add_url_rule("/items/<int:item_id>", endpoint="inspect_async", view_func=inspect_async, methods=["GET"])
    fastpath = DirectRouteDispatcher.from_app(app)

    scope = {
        "type": "http",
        "method": "GET",
        "scheme": "https",
        "path": "/items/42",
        "query_string": b"page=2&sort=asc",
        "headers": [(b"x-trace-id", b"flask-trace-1"), (b"x-tenant", b"acme")],
    }
    outcome = await fastpath.dispatch_async(scope, None, None, body=b"")
    assert outcome is not None
    status, _headers, body = outcome
    assert status == 200
    assert decode_json(body) == {"ok": True, "item_id": 42}
    assert captured[0] == {
        "item_id": 42,
        "path": "/items/42",
        "query": "page=2&sort=asc",
        "headers": {"x-trace-id": "flask-trace-1", "x-tenant": "acme"},
        "trace": "flask-trace-1",
    }

    asgi_app = fastpath.wrap_asgi()
    proto = AsgiProtocol(b"")
    asgi_scope = AsgiScope.from_parts(
        method="GET",
        path="/items/77",
        query_string="filter=active",
        headers=[(b"x-trace-id", b"flask-trace-2")],
    )
    await asgi_app(asgi_scope, proto.receive, proto.send)
    assert proto.complete is True
    assert proto.status == 200
    assert captured[1]["item_id"] == 77
    assert captured[1]["query"] == "filter=active"
    assert captured[1]["trace"] == "flask-trace-2"


def _stateless_mcp_request(
    method: str,
    *,
    request_id: int | None = 1,
    params: dict[str, Any] | None = None,
    extra_headers: dict[str, str] | None = None,
) -> tuple[list[tuple[bytes, bytes]], bytes]:
    frame: dict[str, Any] = {
        "jsonrpc": "2.0",
        "method": method,
        "params": {**(params or {}), "_meta": stateless_request_meta()},
    }
    if request_id is not None:
        frame["id"] = request_id
    headers = {**mcp_request_headers(frame), **(extra_headers or {})}
    return [(key.lower().encode(), value.encode()) for key, value in headers.items()], encode_json_bytes(frame)


@pytest.mark.parametrize(
    ("method", "packet", "expected_status", "check_kind", "expected_value"),
    [
        ("POST", _stateless_mcp_request("server/discover"), 200, "supportedVersions", MCP_PROTOCOL_VERSION),
        ("POST", _stateless_mcp_request("initialize", request_id=2), 404, "error_code", -32601),
        ("GET", ([], b""), 405, None, None),
        (
            "POST",
            _stateless_mcp_request(
                "tools/list",
                request_id=3,
                extra_headers={"host": "api.example.com", "origin": "https://evil.example.com"},
            ),
            403,
            None,
            None,
        ),
        (
            "POST",
            _stateless_mcp_request("notifications/cancelled", request_id=None, params={"requestId": 1}),
            202,
            "empty_body",
            b"",
        ),
    ],
    ids=["discover", "initialize-404", "get-405", "forbidden-origin", "notification-202"],
)
def test_flask_mcp_protocol_request_cases(
    method: str,
    packet: tuple[list[tuple[bytes, bytes]], bytes],
    expected_status: int,
    check_kind: str | None,
    expected_value: Any,
) -> None:
    """Flask MCP endpoint handles discovery, method validation, origin checks, and notifications."""
    plugin = VertebraPlugin(_MockFlaskApp(), config=VertebraConfig(mcp=MCPConfig(server_name="flask-mcp")))
    headers, body = packet
    resp = plugin.handle_request(Request.from_parts(method=method, path="/mcp", headers=headers, body=body))
    assert resp.status == expected_status
    if check_kind == "supportedVersions":
        assert expected_value in decode_json(bytes(resp.body))["result"]["supportedVersions"]
    elif check_kind == "error_code":
        assert decode_json(bytes(resp.body))["error"]["code"] == expected_value
    elif check_kind == "empty_body":
        assert bytes(resp.body) == expected_value


def test_flask_mcp_shares_wsgi_mcp_app_and_reuses_persistent_portal() -> None:
    """Flask MCP uses canonical MCPConfig, WsgiMCPApp over MCPCore, and reuses the persistent Portal loop."""
    assert MCPConfig is CanonicalMCPConfig

    observed_loops: list[tuple[int, int]] = []
    app = _MockFlaskApp()

    @mcp_tool(name="probe_loop", description="Probe active event loop and thread")
    async def probe_loop(seq: int) -> dict[str, int]:
        loop = asyncio.get_running_loop()
        observed_loops.append((id(loop), threading.get_ident()))
        return {"seq": seq}

    vertebra_route(probe_loop, status_code=200)

    app.add_url_rule("/probe/<int:seq>", endpoint="probe_loop", view_func=probe_loop, methods=["POST"])
    plugin = VertebraPlugin(app, config=VertebraConfig(mcp=MCPConfig(server_name="flask-mcp")))
    assert isinstance(getattr(plugin, "_mcp_app", None), WsgiMCPApp)

    def _call_tool(seq: int) -> None:
        headers, body = _stateless_mcp_request(
            "tools/call", request_id=seq, params={"name": "probe_loop", "arguments": {"seq": seq}}
        )
        call_resp = plugin.handle_request(
            Request.from_parts(
                method="POST",
                path="/mcp",
                headers=headers,
                body=body,
            )
        )
        assert call_resp.status == 200

    _call_tool(1)
    _call_tool(2)

    assert len(observed_loops) == 2
    assert observed_loops[0] == observed_loops[1]


def test_flask_compiled_route_attaches_fastpath() -> None:
    """VertebraPlugin attaches __vertebra_fastpath__."""

    class _Rule:
        def __init__(self, rule: str, endpoint: str, methods: set[str]) -> None:
            self.rule = rule
            self.endpoint = endpoint
            self.methods = methods

    class _UrlMap:
        def __init__(self, rules: list[_Rule]) -> None:
            self._rules = rules

        def iter_rules(self) -> list[_Rule]:
            return self._rules

    class _MiniFlaskApp:
        def __init__(self) -> None:
            self.name = "flask_fastpath_attach"
            self.extensions: dict[str, Any] = {}
            self.view_functions: dict[str, Any] = {"ping": lambda: {"ok": True}}
            self.url_map = _UrlMap([_Rule("/ping", "ping", {"GET", "HEAD"})])

        def wsgi_app(self, _environ: Any, start_response: Any) -> list[bytes]:
            start_response("200 OK", [("content-type", "text/plain")])
            return [b"ok"]

    app = _MiniFlaskApp()
    plugin = VertebraPlugin(app, config=VertebraConfig(offload_middlewares=False))
    assert plugin.fastpath is not None
    assert get_attached_fastpath(app) is plugin.fastpath


async def test_flask_channels_sync_notification_source_local_and_remote_fanin() -> None:
    """Flask ChannelsBackend pumps SyncNotificationSource into ChannelBus without dropping local messages."""

    class _EchoSyncNotificationSource(SyncNotificationSource):
        def __init__(self) -> None:
            self.subscribed: set[str] = set()
            self.events: queue.Queue[NotificationEvent | None] = queue.Queue()
            self.closed = False

        def publish(self, channel: str, payload: bytes | str) -> None:
            raw = payload.encode("utf-8") if isinstance(payload, str) else bytes(payload)
            self.events.put(NotificationEvent(channel=channel, payload=raw, sender_id=None, metadata={}))

        def subscribe(self, channels: "Sequence[str]") -> None:
            self.subscribed.update(channels)

        def unsubscribe(self, channels: "Sequence[str]" = ()) -> None:
            for ch in channels:
                self.subscribed.discard(ch)

        def listen(self) -> "Iterator[NotificationEvent]":
            while not self.closed:
                item = self.events.get()
                if item is None:
                    break
                yield item

        def close(self) -> None:
            self.closed = True
            self.events.put(None)

    source = _EchoSyncNotificationSource()
    channels = ChannelsBackend(
        history=8,
        sync_notification_source=source,
        node_id="node-a",
    )
    try:
        stream = channels.listen(["orders"])
        channels.publish("orders", b"local-order-1")
        remote_envelope = b"vtb:env:" + encode_msgpack_bytes(
            ChannelEnvelope(origin_node_id="node-b", channel="orders", payload=b"remote-order-2")
        )
        source.events.put(NotificationEvent(channel="orders", payload=remote_envelope, sender_id="node-b", metadata={}))

        first = next(stream)
        second = next(stream)
        assert (first.channel, first.data) == ("orders", b"local-order-1")
        assert (second.channel, second.data) == ("orders", b"remote-order-2")
        history = await channels.bus.get_history("orders")
        assert history == [b"local-order-1", b"remote-order-2"]
    finally:
        channels.close()
        assert source.closed is True


async def test_flask_cache_backend_remote_client_sync_and_clear_prefix() -> None:
    """Flask CacheBackend routes sync get/set/delete/clear and aclear through remote_client."""

    class _RemoteCacheClient:
        def __init__(self) -> None:
            self.data: dict[str, bytes] = {"other_ns:keep": b'"untouched"'}
            self.ttls: dict[str, int | None] = {}

        def get(self, key: str) -> bytes | None:
            return self.data.get(key)

        def set(self, key: str, value: bytes, *, ex: int | None = None) -> None:
            self.data[key] = bytes(value)
            self.ttls[key] = ex

        def delete(self, key: str) -> int:
            return 1 if self.data.pop(key, None) is not None else 0

        def scan(self, cursor: int = 0, *, match: str | None = None) -> tuple[int, list[str]]:
            _ = cursor
            keys = [k for k in self.data if match is None or fnmatch.fnmatch(k, match)]
            return 0, keys

        def unlink(self, *keys: str) -> int:
            removed = 0
            for key in keys:
                if self.data.pop(key, None) is not None:
                    removed += 1
            return removed

    remote = _RemoteCacheClient()
    writer = CacheBackend(default_timeout=45, key_prefix="flask_test:", remote_client=remote)
    reader = CacheBackend(default_timeout=45, key_prefix="flask_test:", remote_client=remote)

    assert writer.set("alpha", {"v": 10}) is True
    assert remote.ttls["flask_test:alpha"] == 45
    assert reader.get("alpha") == {"v": 10}
    assert reader.delete("alpha") is True
    assert reader.get("alpha") is None

    writer.set("beta", [1, 2, 3])
    writer.set("gamma", "ok")
    assert writer.clear() is True
    assert reader.get("beta") is None
    assert reader.get("gamma") is None
    assert remote.data == {"other_ns:keep": b'"untouched"'}

    await writer.aset("delta", {"async": True})
    assert await reader.aget("delta") == {"async": True}
    assert await writer.aclear() is True
    assert await reader.aget("delta") is None
    assert remote.data == {"other_ns:keep": b'"untouched"'}


async def test_flask_queue_backend_delegates_to_durable_backend_without_lanes_attr() -> None:
    """Flask QueueBackend dequeue, adequeue, and run_next delegate to durable QueueService backends."""

    class _DurableQueueBackend(QueueBackendProtocol):
        def __init__(self) -> None:
            self.ready: collections.deque[CoreTaskEnvelope] = collections.deque()
            self.acked: list[str] = []
            self.promoted: int = 0

        def enqueue_sync(self, envelope: CoreTaskEnvelope) -> CoreTaskEnvelope:
            self.ready.append(envelope)
            return envelope

        async def enqueue(self, envelope: CoreTaskEnvelope) -> CoreTaskEnvelope:
            self.ready.append(envelope)
            return envelope

        async def dequeue(
            self,
            lanes: "Sequence[TaskLane]",
            *,
            batch_size: int = 1,
            timeout_seconds: float = 0.0,
        ) -> list[CoreTaskEnvelope]:
            _ = timeout_seconds
            claimed: list[CoreTaskEnvelope] = []
            remaining: collections.deque[CoreTaskEnvelope] = collections.deque()
            while self.ready:
                item = self.ready.popleft()
                if item.lane in lanes and len(claimed) < batch_size:
                    claimed.append(item)
                else:
                    remaining.append(item)
            self.ready = remaining
            return claimed

        async def ack(self, envelope: CoreTaskEnvelope) -> None:
            self.acked.append(envelope.task_id)

        async def nack(
            self,
            envelope: CoreTaskEnvelope,
            *,
            error: Exception | str,
            delay_seconds: float | None = None,
            send_to_dlq: bool = False,
        ) -> DeadLetterEntry | None:
            _ = (envelope, error, delay_seconds, send_to_dlq)
            return None

        async def promote_scheduled(self, *, now: float | None = None, batch_size: int = 100) -> int:
            _ = (now, batch_size)
            self.promoted += 1
            return 0

        async def list_dlq(self, *, limit: int = 100) -> list[DeadLetterEntry]:
            _ = limit
            return []

        async def replay_dlq(self, dlq_id: str) -> CoreTaskEnvelope | None:
            _ = dlq_id
            return None

        async def acquire_lease(
            self,
            lease_key: str,
            owner_id: str,
            ttl_seconds: float,
            *,
            slot: str | None = None,
        ) -> CronLease | None:
            _ = (lease_key, owner_id, ttl_seconds, slot)
            return None

        async def renew_lease(
            self,
            lease_key: str,
            owner_id: str,
            ttl_seconds: float,
            *,
            slot: str | None = None,
        ) -> CronLease | None:
            _ = (lease_key, owner_id, ttl_seconds, slot)
            return None

        async def close(self) -> None:
            return None

    durable = _DurableQueueBackend()
    assert not hasattr(durable, "_lanes")
    svc = QueueService(backend=durable)
    flask_queue = QueueBackend(queue_service=svc)

    @flask_queue.task("sum_pair")
    def sum_pair(x: int, y: int) -> int:
        return x + y

    env1 = flask_queue.enqueue("sum_pair", 3, 4)
    popped_sync = flask_queue.dequeue()
    assert popped_sync is not None
    assert popped_sync.id == env1.id
    assert popped_sync.args == (3, 4)

    env2 = await flask_queue.aenqueue("sum_pair", 10, 20)
    popped_async = await flask_queue.adequeue()
    assert popped_async is not None
    assert popped_async.id == env2.id

    env3 = flask_queue.enqueue("sum_pair", 8, 9)
    assert flask_queue.run_next() == 17
    assert durable.acked == [env1.id, env2.id, env3.id]
    assert durable.promoted >= 3


def test_flask_alchemy_factory_and_app_binding() -> None:
    """Verify Flask Alchemy config factories, routing/engine forwarding, and app extension binding."""
    with pytest.raises(ValueError, match="at least one configuration"):
        create_flask_alchemy()

    async_cfg = create_async_alchemy_config("sqlite+vtb_async:///:memory:", framework="flask")
    sync_cfg = create_sync_alchemy_config("sqlite+vtb:///:memory:", framework="flask")
    assert isinstance(async_cfg, FlaskSQLAlchemyAsyncConfig)
    assert isinstance(sync_cfg, FlaskSQLAlchemySyncConfig)

    app = Flask(__name__)
    ext = create_flask_alchemy(sync_cfg, app=app)
    assert ext.config == [sync_cfg]
    assert "advanced_alchemy" in app.extensions

    routing_cfg = RoutingConfig(engines={"default": ["sqlite+vtb:///:memory:"]})
    routed_cfg = create_sync_alchemy_config(framework="flask", routing_config=routing_cfg)
    assert isinstance(routed_cfg, FlaskSQLAlchemySyncConfig)
    assert routed_cfg.routing_config is routing_cfg

    sync_engine = create_engine("sqlite+vtb:///:memory:")
    explicit_ec = EngineConfig(pool_pre_ping=False, pool_recycle=cast("Any", None), poolclass=NullPool)
    try:
        prebuilt_cfg = create_sync_alchemy_config(
            framework="flask",
            engine_instance=sync_engine,
            engine_config=explicit_ec,
        )
        assert prebuilt_cfg.engine_instance is sync_engine
        assert prebuilt_cfg.engine_config is explicit_ec
    finally:
        sync_engine.dispose()


def _build_hs256_jwt(claims: dict[str, Any], secret: bytes) -> str:
    """Create a deterministic HS256 JWT token for unit assertions."""
    header_b64 = (
        base64.urlsafe_b64encode(encode_json_bytes({"alg": "HS256", "typ": "JWT"})).rstrip(b"=").decode("ascii")
    )
    payload_b64 = base64.urlsafe_b64encode(encode_json_bytes(claims)).rstrip(b"=").decode("ascii")
    signing_input = f"{header_b64}.{payload_b64}".encode("ascii")
    signature = hmac.new(secret, signing_input, hashlib.sha256).digest()
    sig_b64 = base64.urlsafe_b64encode(signature).rstrip(b"=").decode("ascii")
    return f"{header_b64}.{payload_b64}.{sig_b64}"


def test_flask_caching_backend_live_cache_sentinel_none_and_prefix_clear() -> None:
    """FlaskCachingBackend integrates with flask_caching.Cache, preserves None hits, and clears by prefix."""
    app = Flask(__name__)
    ext_cache = FlaskCache(
        app,
        config={
            "CACHE_TYPE": "vertebra.extensions.flask.cache.FlaskCachingBackend",
            "CACHE_DEFAULT_TIMEOUT": 60,
            "CACHE_KEY_PREFIX": "fc:app1:",
        },
    )
    backend = ext_cache.cache
    assert isinstance(backend, BaseCache)

    hits = 0

    @app.route("/items")
    @ext_cache.cached(timeout=30)
    def list_items() -> dict[str, Any]:
        nonlocal hits
        hits += 1
        return {"hits": hits}

    client = app.test_client()
    first_resp = client.get("/items")
    second_resp = client.get("/items")
    assert first_resp.status_code == 200
    assert second_resp.status_code == 200
    assert decode_json(first_resp.data) == {"hits": 1}
    assert decode_json(second_resp.data) == {"hits": 1}
    assert hits == 1

    assert backend.set("nullable", None) is True
    assert backend.has("nullable") is True
    assert backend.get("nullable") is None
    assert backend.has("missing") is False
    assert backend.get("missing") is None
    assert backend.get_many("nullable", "missing") == [None, None]
    assert backend.get_dict("nullable", "missing") == {"nullable": None, "missing": None}
    assert backend.add("nullable", "overwrite-blocked") is False
    assert backend.get("nullable") is None
    assert backend.add("fresh", "created") is True
    assert backend.get("fresh") == "created"

    assert backend.inc("counter", 2) == 2
    assert backend.inc("counter", 3) == 5
    assert backend.dec("counter", 1) == 4
    assert backend.set_many({"m1": "v1", "m2": "v2"}) == ["m1", "m2"]
    assert backend.delete_many("m1", "m2") == ["m1", "m2"]
    assert backend.has("m1") is False

    clock_now = [100.0]

    def _clock() -> float:
        return clock_now[0]

    shared_store = SyncCacheStore("memory://", key_prefix="shared:", _clock=_clock)

    class _NoFlushStore:
        def __init__(self, inner: SyncCacheStore) -> None:
            self._inner = inner

        def __getattr__(self, name: str) -> Any:
            if name == "flushdb":
                raise AssertionError("flushdb() must never be called by FlaskCachingBackend.clear()")
            return getattr(self._inner, name)

    guarded_store = cast("SyncCacheStore", _NoFlushStore(shared_store))
    ns_one = FlaskCachingBackend(default_timeout=10, key_prefix="ns1:", store=guarded_store)
    ns_two = FlaskCachingBackend(default_timeout=10, key_prefix="ns2:", store=guarded_store)

    assert ns_one.set("forever", "kept", timeout=0) is True
    assert ns_one.set("ephemeral", "gone", timeout=5) is True
    assert ns_two.set("untouched", "safe", timeout=0) is True

    clock_now[0] = 106.0
    assert ns_one.has("forever") is True
    assert ns_one.get("forever") == "kept"
    assert ns_one.has("ephemeral") is False

    assert ns_one.clear() is True
    assert ns_one.has("forever") is False
    assert ns_two.has("untouched") is True
    assert ns_two.get("untouched") == "safe"


@pytest.mark.parametrize(
    "blocked_modules",
    [
        ("litestar", "litestar_queues", "vertebra.extensions.litestar"),
        ("flask", "flask.json", "flask.json.provider", "flask.sessions", "werkzeug"),
        ("flask_caching", "flask_caching.backends", "flask_caching.backends.base"),
    ],
)
def test_flask_subprocess_import_isolation_and_missing_dependencies(blocked_modules: tuple[str, ...]) -> None:
    """Subprocess import isolation verifies zero litestar cross-imports and MissingDependencyError when optional deps are absent."""
    script = (
        "import importlib, sys\n"
        "from types import SimpleNamespace\n"
        "from vertebra.typing import MissingDependencyError\n"
        f"blocked = {list(blocked_modules)!r}\n"
        "for mod in blocked:\n"
        "    sys.modules[mod] = None\n"
        "pkg = importlib.import_module('vertebra.extensions.flask')\n"
        "for sub in (\n"
        "    'cache', 'channels', 'config', 'fastpath', 'json_provider', 'mail', 'mcp',\n"
        "    'offload', 'openapi', 'plugin', 'queues', 'router', 'security', 'sessions', 'storage', 'vite'\n"
        "):\n"
        "    importlib.import_module(f'vertebra.extensions.flask.{sub}')\n"
        "cross = [m for m in sys.modules if m.startswith('vertebra.extensions.litestar') and sys.modules[m] is not None]\n"
        "assert not cross, f'Unexpected litestar imports: {cross}'\n"
        "assert hasattr(pkg, 'VertebraPlugin')\n"
        "if 'flask_caching' in blocked:\n"
        "    cache_mod = sys.modules['vertebra.extensions.flask.cache']\n"
        "    try:\n"
        "        cache_mod.FlaskCachingBackend()\n"
        "    except MissingDependencyError as exc:\n"
        "        assert 'flask-caching' in str(exc), str(exc)\n"
        "    else:\n"
        "        raise AssertionError('Expected MissingDependencyError when flask_caching is blocked')\n"
        "if 'flask' in blocked:\n"
        "    fake_app = SimpleNamespace(extensions={}, view_functions={})\n"
        "    for hook in (\n"
        "        lambda: pkg.VertebraPlugin(fake_app),\n"
        "        lambda: pkg.attach_mcp_routes(fake_app),\n"
        "        lambda: pkg.attach_openapi_docs(fake_app),\n"
        "        lambda: pkg.attach_channels(fake_app),\n"
        "        lambda: pkg.attach_vite(fake_app),\n"
        "        lambda: pkg.MailBackend().init_app(fake_app),\n"
        "        lambda: pkg.QueueBackend().init_app(fake_app),\n"
        "        lambda: getattr(pkg, 'JSONProvider'),\n"
        "        lambda: getattr(pkg, 'CacheSession'),\n"
        "        lambda: getattr(pkg, 'CacheSessionInterface'),\n"
        "    ):\n"
        "        try:\n"
        "            hook()\n"
        "        except MissingDependencyError as exc:\n"
        "            assert 'flask' in str(exc), str(exc)\n"
        "        else:\n"
        "            raise AssertionError('Expected MissingDependencyError when flask is blocked')\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"stdout={proc.stdout}\nstderr={proc.stderr}"


def test_flask_feature_adapters_neutral_roundtrips(tmp_path: "Path") -> None:
    """Verify Flask Vite, security, storage, and channels adapters delegate cleanly to neutral modules."""
    clear_vite_bridges()
    app = Flask(__name__)

    manifest_file = tmp_path / "manifest.json"
    manifest_file.write_text(
        '{"src/main.ts":{"file":"assets/main-abc123.js","isEntry":true,"css":["assets/main-def456.css"]}}',
        encoding="utf-8",
    )
    manifest = AssetManifest.from_file(manifest_file)
    standalone_bridge = ViteAssetBridge(ViteConfig(asset_url="/static/"), manifest=manifest)
    tags = standalone_bridge.asset_tags("src/main.ts")
    assert "/static/assets/main-abc123.js" in tags
    assert "/static/assets/main-def456.css" in tags
    assert standalone_bridge.hmr_client_tag() == ""

    attached_vite = attach_vite(app, ViteConfig(dev_mode=True, dev_server_url="http://localhost:5173"))
    assert attached_vite is cast("Any", app).vite
    assert "@vite/client" in vite_hmr_client()
    assert "http://localhost:5173/src/main.ts" in vite_asset("src/main.ts")
    assert get_vertebra_client_path().name == "vertebra-client"
    assert "@vertebra/client" in get_vertebra_client_vite_aliases()

    secret = b"test-token-placeholder-secret-32"
    token = _build_hs256_jwt({"sub": "user-flask-1", "scope": "read write", "exp": 4_102_444_800}, secret)
    guard = JWTAuthGuard(secret)
    principal = guard.verify_header(f"Bearer {token}")
    assert isinstance(principal, AuthenticatedPrincipal)
    assert principal.sub == "user-flask-1"
    assert principal.scopes == ("read", "write")
    with pytest.raises(ValueError):
        guard.verify_header("Bearer test-token-placeholder")

    limiter = RateLimitGuard(capacity=1, refill_rate=0.0)
    assert limiter.allow("client-flask-1") is True
    assert limiter.allow("client-flask-1") is False

    sync_reg = SyncStorageRegistry(default_store=MemoryConfig())
    sync_reg.get().put("docs/readme.txt", b"flask-storage-body")
    attach_storage(app, sync_reg)
    resp = send_storage_file(sync_reg.get(), "docs/readme.txt", as_attachment=True, download_name="readme.txt")
    assert isinstance(resp, FlaskResponse)
    assert resp.status_code == 200
    assert resp.get_data() == b"flask-storage-body"

    channels = attach_channels(app)
    channels.subscribe(["flask-neutral"])
    channels.publish("flask-neutral", {"event": "ready"})
    item = next(channels.listen(["flask-neutral"]))
    assert item.channel == "flask-neutral"
    assert b"ready" in item.data
    channels.close()


def test_flask_fastpath_opt_in_default_and_multi_app_isolation() -> None:
    """Standard Flask views stay on Flask WSGI by default, init_app is idempotent, and multi-app state is isolated."""
    hooks: list[str] = []
    app_one = Flask("app_one")

    @app_one.before_request
    def _before() -> None:
        hooks.append("before")

    @app_one.route("/standard")
    def standard_view() -> dict[str, str]:
        return {"path": request.path}

    @app_one.route("/fast")
    @vertebra_route
    def fast_one() -> dict[str, str]:
        return {"app": "one"}

    app_two = Flask("app_two")

    @app_two.route("/fast")
    @vertebra_route
    def fast_two() -> dict[str, str]:
        return {"app": "two"}

    plugin = VertebraPlugin()
    plugin.init_app(app_one)
    wrapped_once = app_one.wsgi_app
    plugin.init_app(app_one)
    assert app_one.wsgi_app is wrapped_once
    assert getattr(app_one.wsgi_app, "__vertebra_fastpath_attached__", False) is True
    assert plugin.openapi_schema is None

    plugin.init_app(app_two)
    assert isinstance(app_one.extensions["vertebra"], FlaskPluginState)
    assert isinstance(app_two.extensions["vertebra"], FlaskPluginState)
    assert app_one.extensions["vertebra"] is not app_two.extensions["vertebra"]

    resp_std = app_one.test_client().get("/standard")
    assert resp_std.status_code == 200
    assert resp_std.get_json() == {"path": "/standard"}
    assert hooks == ["before"]

    assert app_one.test_client().get("/fast").get_json() == {"app": "one"}
    assert app_two.test_client().get("/fast").get_json() == {"app": "two"}


def test_flask_json_provider_and_session_interface() -> None:
    """JSONProvider uses msgspec for Flask JSON and CacheSessionInterface manages signed cache sessions."""
    store = SyncCacheStore("memory://", key_prefix="sess:")
    app = Flask("json_sess_app")
    app.secret_key = "top-secret-signing-key"
    VertebraPlugin(app, config=VertebraConfig(session_store=store))

    assert isinstance(app.json, JSONProvider)
    assert isinstance(app.json, FlaskJSONProvider)
    assert isinstance(app.session_interface, CacheSessionInterface)
    assert isinstance(app.session_interface, SessionInterface)

    @app.post("/echo")
    def echo() -> Any:
        data = request.get_json()
        return jsonify({"received": data, "order": CreateOrderPayload(sku="X1", qty=2)})

    @app.post("/login")
    def login() -> dict[str, str]:
        session["user"] = "alice"
        return {"status": "ok"}

    @app.get("/me")
    def me() -> dict[str, str | None]:
        return {"user": session.get("user")}

    @app.post("/logout")
    def logout() -> dict[str, str]:
        session.clear()
        return {"status": "bye"}

    client = app.test_client()
    echo_resp = client.post("/echo", json={"hello": "world"})
    assert echo_resp.status_code == 200
    assert echo_resp.get_json() == {"received": {"hello": "world"}, "order": {"sku": "X1", "qty": 2}}
    assert app.json.dumps({"b": 1, "a": 2}, sort_keys=True) == '{"a":2,"b":1}'

    login_resp = client.post("/login")
    set_cookie = login_resp.headers.get("Set-Cookie") or ""
    assert "HttpOnly" in set_cookie
    assert "SameSite=Lax" in set_cookie
    assert client.get("/me").get_json() == {"user": "alice"}

    tampered = app.test_client()
    tampered.set_cookie("session", "forged-sid.deadbeef")
    assert tampered.get("/me").get_json() == {"user": None}

    logout_resp = client.post("/logout")
    assert "Max-Age=0" in (logout_resp.headers.get("Set-Cookie") or "") or "Expires=" in (
        logout_resp.headers.get("Set-Cookie") or ""
    )
    assert client.get("/me").get_json() == {"user": None}

    mem_backend = CacheBackend(key_prefix="cb_sess:")
    app_cb = Flask("cb_sess_app")
    app_cb.secret_key = "another-secret"
    app_cb.session_interface = CacheSessionInterface(store=mem_backend)

    @app_cb.post("/set")
    def cb_set() -> dict[str, bool]:
        session["k"] = "v"
        return {"ok": True}

    @app_cb.get("/get")
    def cb_get() -> dict[str, str | None]:
        return {"k": session.get("k")}

    cb_client = app_cb.test_client()
    cb_client.post("/set")
    assert cb_client.get("/get").get_json() == {"k": "v"}


def test_flask_offload_static_root_blueprints_config_and_hook_stripping(
    tmp_path: "Path",
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Offload preserves static_url_path='', extracts Blueprint statics, reads Compress/CORS config, and strips hooks only under Rust."""
    root_static = tmp_path / "root_static"
    root_static.mkdir()
    bp_static = tmp_path / "bp_static"
    bp_static.mkdir()

    app = Flask("offload_app", static_folder=str(root_static), static_url_path="")
    bp = Blueprint("admin", __name__, static_folder=str(bp_static), static_url_path="/assets", url_prefix="/admin")
    app.register_blueprint(bp)
    app.config.update(
        {
            "COMPRESS_REGISTER": True,
            "COMPRESS_ALGORITHM": ["zstd", "gzip"],
            "COMPRESS_MIN_SIZE": 1024,
            "COMPRESS_LEVEL": 5,
            "COMPRESS_BR_LEVEL": 7,
            "COMPRESS_ZSTD_LEVEL": 9,
            "CORS_ORIGINS": ["https://a.example.com", "https://b.example.com"],
            "CORS_METHODS": ["get", "post"],
            "CORS_ALLOW_HEADERS": ["Authorization"],
            "CORS_EXPOSE_HEADERS": ["X-Request-Id"],
            "CORS_MAX_AGE": 120,
            "CORS_SUPPORTS_CREDENTIALS": True,
        }
    )

    def fake_compress_hook(resp: Any) -> Any:
        return resp

    fake_compress_hook.__module__ = "flask_compress.flask_compress"

    def fake_cors_hook(resp: Any) -> Any:
        return resp

    fake_cors_hook.__module__ = "flask_cors.extension"

    def user_hook(resp: Any) -> Any:
        return resp

    app.after_request_funcs.setdefault(None, []).extend([fake_compress_hook, fake_cors_hook, user_hook])

    monkeypatch.setattr("vertebra.extensions.flask.offload.is_rust_offload_active", lambda: False)
    plan = offload_middlewares(app)
    prefixes = {m.path_prefix: m.directories for m in plan.static_mounts}
    assert "/" in prefixes
    assert "/admin/assets" in prefixes
    assert plan.compression is not None
    assert plan.compression.backend == "zstd"
    assert plan.compression.minimum_size == 1024
    assert plan.compression.gzip_compress_level == 5
    assert plan.compression.brotli_quality == 7
    assert plan.compression.zstd_level == 9
    assert plan.cors is not None
    assert plan.cors.allow_methods == ("GET", "POST")
    assert plan.cors.allow_headers == ("Authorization",)
    assert plan.cors.expose_headers == ("X-Request-Id",)
    assert plan.cors.max_age == 120
    assert len(app.after_request_funcs[None]) == 3

    monkeypatch.setattr("vertebra.extensions.flask.offload.is_rust_offload_active", lambda: True)
    offload_middlewares(app)
    assert app.after_request_funcs[None] == [user_hook]


def test_flask_router_converter_args_specificity_and_blueprint_static_skip(tmp_path: "Path") -> None:
    """Flask RouteCompiler parses converter arguments, orders typed rules before generic, and skips blueprint static."""
    bp_static = tmp_path / "bp_static"
    bp_static.mkdir()
    app = Flask("router_app")
    bp = Blueprint("portal", __name__, static_folder=str(bp_static), url_prefix="/portal")

    @bp.route("/items/<int(min=10):item_id>")
    @vertebra_route
    def item_by_id(item_id: int) -> dict[str, Any]:
        return {"kind": "int", "item_id": item_id}

    @bp.route("/items/<string:slug>")
    @vertebra_route
    def item_by_slug(slug: str) -> dict[str, Any]:
        return {"kind": "slug", "slug": slug}

    @bp.route("/env/<any(dev,prod):env_name>")
    @vertebra_route
    def by_env(env_name: str) -> dict[str, str]:
        return {"env": env_name}

    @bp.route("/code/<string(length=2):code>")
    @vertebra_route
    def by_code(code: str) -> dict[str, str]:
        return {"code": code}

    app.register_blueprint(bp)
    compiler = RouteCompiler(app)
    assert all(not e.endpoint.endswith(".static") for e in compiler.entries.values())

    VertebraPlugin(app)
    client = app.test_client()
    assert client.get("/portal/items/42").get_json() == {"kind": "int", "item_id": 42}
    assert client.get("/portal/items/5").get_json() == {"kind": "slug", "slug": "5"}
    assert client.get("/portal/items/alice").get_json() == {"kind": "slug", "slug": "alice"}
    assert client.get("/portal/env/prod").get_json() == {"env": "prod"}
    assert client.get("/portal/env/staging").status_code == 404
    assert client.get("/portal/code/US").get_json() == {"code": "US"}
    assert client.get("/portal/code/USA").status_code == 404


def test_flask_mail_cache_storage_and_channels_behavior(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify Mail outbox/bcc, CacheBackend remote memory/batch/serializer, Storage filename sanitization, and Channels fan-out."""
    sent_records: list[tuple[Any, Any]] = []

    class _FakeSMTP:
        def __init__(self, _host: str, _port: int) -> None:
            pass

        def __enter__(self) -> "_FakeSMTP":
            return self

        def __exit__(self, *_args: Any) -> None:
            pass

        def send_message(self, mime: Any, *, to_addrs: Any = None) -> None:
            sent_records.append((mime, to_addrs))

    monkeypatch.setattr("vertebra.extensions.flask.mail.smtplib.SMTP", _FakeSMTP)
    live_mail = MailBackend(MailConfig(suppress_send=False))
    live_mail.send(
        MailMessage(
            subject="Alert",
            recipients=("a@example.com",),
            cc=("b@example.com",),
            bcc=("secret@example.com",),
            body="hi",
        )
    )
    assert live_mail.outbox == []
    assert len(sent_records) == 1
    assert "Bcc" not in sent_records[0][0]
    assert sent_records[0][1] == ["a@example.com", "b@example.com", "secret@example.com"]

    batch_calls: list[str] = []

    class _BatchRemote:
        def __init__(self) -> None:
            self.data: dict[str, bytes] = {}

        def get(self, key: str) -> bytes | None:
            return self.data.get(key)

        def set(self, key: str, value: bytes, *, ex: int | None = None) -> None:
            _ = ex
            self.data[key] = bytes(value)

        def mget(self, keys: list[str]) -> list[bytes | None]:
            batch_calls.append("mget")
            return [self.data.get(k) for k in keys]

        def mset(self, mapping: dict[str, bytes]) -> None:
            batch_calls.append("mset")
            self.data.update(mapping)

        def unlink(self, *keys: str) -> int:
            batch_calls.append("unlink")
            return sum(1 for k in keys if self.data.pop(k, None) is not None)

    remote = _BatchRemote()
    cb = CacheBackend(default_timeout=0, key_prefix="ns:", remote_client=remote, serializer="msgpack")
    cb.set("k1", {"v": 1})
    assert cb._local is None
    cb.set_many({"k2": {"v": 2}, "k3": {"v": 3}})
    assert cb.get_many("k1", "k2", "k3") == [{"v": 1}, {"v": 2}, {"v": 3}]
    cb.delete_many("k1", "k2")
    assert batch_calls == ["mset", "mget", "unlink"]

    app = Flask("cache_resp_app")
    fc_msgpack = FlaskCachingBackend(key_prefix="resp:", serializer="msgpack")
    with app.app_context():
        flask_resp = make_response("hello", 201)
        flask_resp.headers["X-Cached"] = "yes"
        fc_msgpack.set("r1", flask_resp)
        loaded_resp = fc_msgpack.get("r1")
        assert loaded_resp.status_code == 201
        assert loaded_resp.get_data() == b"hello"
        assert loaded_resp.headers.get("X-Cached") == "yes"

    fc_pickle = FlaskCachingBackend(key_prefix="pkl:", serializer="pickle")
    fc_pickle.set("obj", {"nums": {1, 2, 3}})
    assert fc_pickle.get("obj") == {"nums": {1, 2, 3}}

    store = SyncObjectStore.from_config(MemoryConfig())
    store.put("f.txt", b"payload")
    safe_resp = send_storage_file(
        store,
        "f.txt",
        as_attachment=True,
        download_name='../../evil\r\nX-Injected: 1"résumé.txt',
    )
    assert isinstance(safe_resp, FlaskResponse)
    cd = safe_resp.headers.get("Content-Disposition") or ""
    assert "\r" not in cd and "\n" not in cd
    assert ".." not in cd
    assert "filename*=UTF-8''" in cd
    assert "X-Injected" not in safe_resp.headers

    channels = ChannelsBackend()
    try:
        sub_a = channels.listen(["news"])
        sub_b = channels.listen(["news"])
        sub_other = channels.listen(["other"])
        channels.publish("news", b"headline-1")
        channels.publish("other", b"side-1")
        assert next(sub_a).data == b"headline-1"
        assert next(sub_b).data == b"headline-1"
        assert next(sub_other).data == b"side-1"
    finally:
        channels.close()


def _build_cli_flask_app(name: str = "cli_demo_app") -> Flask:
    """Create a Flask application with routes, custom ``app.cli``, and blueprint CLI commands."""
    app = Flask(name)

    @app.get("/users")
    def list_users() -> dict[str, list[str]]:
        return {"users": []}

    @app.post("/users")
    def create_user() -> dict[str, str]:
        return {"status": "created"}

    api_bp = Blueprint("api", __name__, url_prefix="/api")

    @api_bp.get("/ping")
    def api_ping() -> dict[str, str]:
        return {"pong": "ok"}

    app.register_blueprint(api_bp)

    @app.cli.command("seed")
    @click.option("--count", default=1, type=int)
    def seed_command(count: int) -> None:
        assert has_app_context()
        click.echo(f"seeded:{current_app.import_name}:{count}")

    admin_bp = Blueprint("admin", __name__)

    @admin_bp.cli.command("sync")
    def admin_sync() -> None:
        assert has_app_context()
        click.echo(f"synced:{current_app.import_name}")

    app.register_blueprint(admin_bp)

    @app.shell_context_processor
    def _extra_shell_ctx() -> dict[str, str]:
        return {"custom_flag": "test-token-placeholder"}

    return app


def test_vtb_cli_imports_lazily_without_flask_or_extension(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify ``vertebra.cli`` imports without ``flask``, omits ``vtb flask``, and fails cleanly on bad apps."""
    code_snippet = (
        "import click, importlib, sys\n"
        "for mod in ('flask', 'flask.cli', 'vertebra.extensions.flask', 'vertebra.extensions.flask.plugin'):\n"
        "    sys.modules[mod] = None\n"
        "cli_mod = importlib.import_module('vertebra.cli')\n"
        "assert cli_mod.cli is not None\n"
        "listed = cli_mod.cli.list_commands(click.Context(cli_mod.cli))\n"
        "assert 'flask' not in listed\n"
        "assert 'shell' in listed\n"
        "assert sys.modules.get('flask') is None\n"
        "assert sys.modules.get('vertebra.extensions.flask') is None\n"
    )
    res = subprocess.run([sys.executable, "-c", code_snippet], capture_output=True, text=True, check=False)
    assert res.returncode == 0, res.stderr

    monkeypatch.setitem(sys.modules, "flask", None)
    monkeypatch.setitem(sys.modules, "flask.cli", None)

    runner = CliRunner()
    removed_res = runner.invoke(cli, ["flask", "--help"])
    assert removed_res.exit_code != 0

    err_res = runner.invoke(cli, ["routes", "--app", "nonexistent:app"])
    assert err_res.exit_code == EXIT_CONFIG_ERROR


@pytest.mark.parametrize(
    ("discovery_mode", "cli_target"),
    [
        ("flag-instance", ["--app", "cli_flask_inst_mod:app"]),
        ("flag-factory", ["--app", "cli_flask_factory_mod:create_app"]),
        ("flag-defaulted-factory", ["--app", "cli_flask_default_factory_mod:make_app"]),
        ("env-instance", []),
        ("env-factory", []),
    ],
    ids=["flag-instance", "flag-factory", "flag-defaulted-factory", "env-instance", "env-factory"],
)
def test_vtb_discovers_flask_app_and_runs_custom_cli_in_context(
    monkeypatch: pytest.MonkeyPatch,
    discovery_mode: str,
    cli_target: list[str],
) -> None:
    """Verify root ``vtb`` resolves Flask instances/factories via ``--app`` and ``FLASK_APP`` and runs ``app.cli``."""
    monkeypatch.delenv("FLASK_APP", raising=False)
    monkeypatch.delenv("VERTEBRA_APP", raising=False)

    if discovery_mode == "flag-instance":
        mod = types.ModuleType("cli_flask_inst_mod")
        mod.__dict__["app"] = _build_cli_flask_app("inst_app")
        monkeypatch.setitem(sys.modules, "cli_flask_inst_mod", mod)
        expected_name = "inst_app"
    elif discovery_mode == "flag-factory":
        mod = types.ModuleType("cli_flask_factory_mod")
        mod.__dict__["create_app"] = lambda: _build_cli_flask_app("factory_app")
        monkeypatch.setitem(sys.modules, "cli_flask_factory_mod", mod)
        expected_name = "factory_app"
    elif discovery_mode == "flag-defaulted-factory":
        mod = types.ModuleType("cli_flask_default_factory_mod")

        def make_app(env_name: str = "dev") -> Flask:
            return _build_cli_flask_app(f"default_{env_name}")

        mod.__dict__["make_app"] = make_app
        monkeypatch.setitem(sys.modules, "cli_flask_default_factory_mod", mod)
        expected_name = "default_dev"
    elif discovery_mode == "env-instance":
        mod = types.ModuleType("cli_flask_env_inst_mod")
        mod.__dict__["app"] = _build_cli_flask_app("env_inst_app")
        monkeypatch.setitem(sys.modules, "cli_flask_env_inst_mod", mod)
        monkeypatch.setenv("FLASK_APP", "cli_flask_env_inst_mod:app")
        expected_name = "env_inst_app"
    else:
        mod = types.ModuleType("cli_flask_env_factory_mod")
        mod.__dict__["create_app"] = lambda: _build_cli_flask_app("env_factory_app")
        monkeypatch.setitem(sys.modules, "cli_flask_env_factory_mod", mod)
        monkeypatch.setenv("FLASK_APP", "cli_flask_env_factory_mod:create_app")
        expected_name = "env_factory_app"

    runner = CliRunner()
    seed_res = runner.invoke(cli, [*cli_target, "seed", "--count", "3"])
    assert seed_res.exit_code == 0, seed_res.output
    assert f"seeded:{expected_name}:3" in seed_res.output

    bp_res = runner.invoke(cli, [*cli_target, "admin", "sync"])
    assert bp_res.exit_code == 0, bp_res.output
    assert f"synced:{expected_name}" in bp_res.output


def test_vertebra_env_flask_autodiscovery_pyproject_and_auto_plugin(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Verify ``VertebraEnv.from_env`` handles ``[tool.flask].app``, ``app.py``, and auto-attaches ``VertebraPlugin``."""
    monkeypatch.delenv("FLASK_APP", raising=False)
    monkeypatch.delenv("VERTEBRA_APP", raising=False)
    orig_sys_path = list(sys.path)
    had_app = "app" in sys.modules
    prev_app = sys.modules.get("app")
    had_custom = "custom_mod" in sys.modules
    prev_custom = sys.modules.get("custom_mod")

    try:
        app_py = tmp_path / "app.py"
        app_py.write_text(
            "from flask import Flask\n\ndef create_app():\n    app = Flask('auto_app')\n    @app.get('/ping')\n    def ping():\n        return 'ok'\n    return app\n",
            encoding="utf-8",
        )
        env_auto = VertebraEnv.from_env(app_dir=tmp_path)
        assert env_auto.app.import_name == "auto_app"
        assert env_auto.app_path.startswith("app:")
        assert isinstance(env_auto.app.extensions.get("vertebra"), FlaskPluginState)
        assert isinstance(env_auto.app.extensions["vertebra"].plugin, VertebraPlugin)

        proj_dir = tmp_path / "proj"
        proj_dir.mkdir()
        (proj_dir / "custom_mod.py").write_text(
            "from flask import Flask\napp = Flask('pyproject_app')\n",
            encoding="utf-8",
        )
        (proj_dir / "pyproject.toml").write_text(
            '[tool.flask]\napp = "custom_mod:app"\n',
            encoding="utf-8",
        )
        env_proj = VertebraEnv.from_env(app_dir=proj_dir)
        assert env_proj.app.import_name == "pyproject_app"
        assert env_proj.app_path == "custom_mod:app"
        assert isinstance(env_proj.app.extensions.get("vertebra"), FlaskPluginState)
    finally:
        sys.path[:] = orig_sys_path
        if had_app:
            sys.modules["app"] = cast("Any", prev_app)
        else:
            sys.modules.pop("app", None)
        if had_custom:
            sys.modules["custom_mod"] = cast("Any", prev_custom)
        else:
            sys.modules.pop("custom_mod", None)


@pytest.mark.parametrize("use_factory", [False, True], ids=["instance", "factory"])
def test_vtb_routes_info_shell_and_run_on_flask_apps(
    monkeypatch: pytest.MonkeyPatch,
    use_factory: bool,
) -> None:
    """Verify ``vtb routes``, ``vtb info``, ``vtb shell``, and ``vtb run`` on Flask apps."""
    monkeypatch.delenv("FLASK_APP", raising=False)
    monkeypatch.delenv("VERTEBRA_APP", raising=False)

    mod_name = f"cli_flask_inspect_{'factory' if use_factory else 'instance'}"
    mod = types.ModuleType(mod_name)
    if use_factory:
        mod.__dict__["create_app"] = lambda: _build_cli_flask_app("inspect_factory_app")
        target = f"{mod_name}:create_app"
    else:
        mod.__dict__["app"] = _build_cli_flask_app("inspect_instance_app")
        target = f"{mod_name}:app"
    monkeypatch.setitem(sys.modules, mod_name, mod)

    runner = CliRunner()

    vtb_routes_res = runner.invoke(cli, ["routes", "--app", target, "--format", "json"])
    assert vtb_routes_res.exit_code == 0, vtb_routes_res.output
    vtb_routes_data = json.loads(vtb_routes_res.output)
    assert ("GET", "/users", "list_users") in [(row["method"], row["path"], row["name"]) for row in vtb_routes_data]
    assert ("POST", "/users", "create_user") in [(row["method"], row["path"], row["name"]) for row in vtb_routes_data]
    assert ("GET", "/api/ping", "api.api_ping") in [
        (row["method"], row["path"], row["name"]) for row in vtb_routes_data
    ]

    post_only_res = runner.invoke(cli, ["routes", "--app", target, "--method", "post", "--json"])
    assert post_only_res.exit_code == 0, post_only_res.output
    post_rows = json.loads(post_only_res.output)
    assert [(row["method"], row["path"]) for row in post_rows] == [("POST", "/users")]

    info_res = runner.invoke(cli, ["info", "--app", target, "--json"])
    assert info_res.exit_code == 0, info_res.output
    info_payload = json.loads(info_res.output)
    assert info_payload["app_type"] == "flask.app.Flask"
    assert info_payload["route_count"] == len(vtb_routes_data)
    plugin_names = [entry["name"] for entry in info_payload["plugins"]]
    assert "VertebraPlugin" in plugin_names

    captured_shell: dict[str, Any] = {}

    def fake_interact(*, banner: str = "", local: dict[str, Any] | None = None) -> None:
        captured_shell["banner"] = banner
        captured_shell["local"] = local or {}
        captured_shell["in_context"] = has_app_context()

    monkeypatch.setattr("code.interact", fake_interact)
    shell_res = runner.invoke(cli, ["shell", "--app", target])
    assert shell_res.exit_code == 0, shell_res.output
    assert captured_shell["in_context"] is True
    assert captured_shell["local"]["custom_flag"] == "test-token-placeholder"
    assert isinstance(captured_shell["local"]["app"], Flask)

    captured_run: dict[str, Any] = {}
    monkeypatch.setattr(run_mod, "build_server_command", lambda: ["/bin/true"])

    def _fake_run_supervisor(*, server_cmd: list[str], env: dict[str, str], **_kwargs: Any) -> int:
        captured_run.update({"cmd": server_cmd, "env": dict(env)})
        return 0

    monkeypatch.setattr(run_mod, "run_supervisor", _fake_run_supervisor)
    run_res = runner.invoke(cli, ["run", "--app", target, "--port", "9001", "--no-banner"])
    assert run_res.exit_code == 0, run_res.output
    assert captured_run["env"]["VERTEBRA_APP"] == target
    assert captured_run["env"]["VERTEBRA_PORT"] == "9001"


@pytest.mark.parametrize(
    "flag_placement",
    ["group", "subcommand"],
    ids=["group-app-dir", "subcommand-app-dir"],
)
def test_vtb_run_forwards_app_dir_via_pythonpath_and_sys_path_for_flask(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    flag_placement: str,
) -> None:
    """Verify ``vtb --app-dir <dir> run`` and ``vtb run --app-dir <dir>`` propagate ``app_dir`` via ``PYTHONPATH``."""
    monkeypatch.delenv("FLASK_APP", raising=False)
    monkeypatch.delenv("VERTEBRA_APP", raising=False)
    monkeypatch.delenv("PYTHONPATH", raising=False)

    app_dir = tmp_path / f"flask_dir_{flag_placement}"
    app_dir.mkdir()
    mod_name = f"flask_app_dir_probe_{flag_placement}"
    (app_dir / f"{mod_name}.py").write_text(
        "from flask import Flask\napp = Flask('app_dir_flask')\n",
        encoding="utf-8",
    )
    (app_dir / "pyproject.toml").write_text(
        f'[tool.flask]\napp = "{mod_name}:app"\n',
        encoding="utf-8",
    )

    captured: dict[str, Any] = {}
    monkeypatch.setattr(run_mod, "build_server_command", lambda: ["/bin/true"])

    def _fake_supervisor(*, server_cmd: list[str], env: dict[str, str], **_kwargs: Any) -> int:
        captured["cmd"] = server_cmd
        captured["env"] = dict(env)
        return 0

    monkeypatch.setattr(run_mod, "run_supervisor", _fake_supervisor)

    orig_sys_path = list(sys.path)
    runner = CliRunner()
    try:
        cli_args = (
            ["--app-dir", str(app_dir), "run", "--no-banner"]
            if flag_placement == "group"
            else ["run", "--app-dir", str(app_dir), "--no-banner"]
        )
        res = runner.invoke(cli, cli_args)
        assert res.exit_code == 0, res.output
        resolved_dir = str(app_dir.resolve())
        assert captured["env"]["VERTEBRA_APP"] == f"{mod_name}:app"
        assert resolved_dir in captured["env"]["PYTHONPATH"].split(os.pathsep)
        assert resolved_dir in sys.path
        assert os.environ.get("PYTHONPATH") is None
    finally:
        sys.path[:] = orig_sys_path
        sys.modules.pop(mod_name, None)


def test_vertebra_env_restores_sys_modules_on_exec_module_failure(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Verify a failing ``.py`` module target does not leave a broken module in ``sys.modules``."""
    monkeypatch.delenv("FLASK_APP", raising=False)
    monkeypatch.delenv("VERTEBRA_APP", raising=False)

    mod_name = "flask_broken_exec_probe"
    sentinel_mod = types.ModuleType(mod_name)
    sentinel_mod.__file__ = str((tmp_path / "original.py").resolve())
    monkeypatch.setitem(sys.modules, mod_name, sentinel_mod)

    broken_file = tmp_path / f"{mod_name}.py"
    broken_file.write_text(
        "partial_attr = 'leaked'\nraise RuntimeError('boom during import')\n",
        encoding="utf-8",
    )

    orig_sys_path = list(sys.path)
    try:
        with pytest.raises(RuntimeError, match="boom during import"):
            VertebraEnv.from_env(f"{broken_file}:app", app_dir=tmp_path)
        assert sys.modules.get(mod_name) is sentinel_mod
        assert not hasattr(sys.modules[mod_name], "partial_attr")
    finally:
        sys.path[:] = orig_sys_path


def test_flask_fastpath_accepts_request_with_plain_wsgi_dict() -> None:
    """Flask ``@vertebra_route`` accepting ``request: Request`` dispatches cleanly from a plain WSGI dict."""
    app = Flask("plain_wsgi_req_app")

    @app.route("/inspect/<int:item_id>", methods=["POST"])
    @vertebra_route
    def _inspect_view(item_id: int, request: Request) -> dict[str, Any]:
        return {
            "item_id": item_id,
            "method": request.method,
            "body": (request.body or b"").decode("utf-8"),
        }

    dispatcher = DirectRouteDispatcher.from_app(app)
    compiled = next(iter(dispatcher.routes.values()))
    assert compiled.param_converters_map == {"item_id": "int"}

    captured_status: list[str] = []

    def _start_response(status: str, _headers: list[tuple[str, str]]) -> None:
        captured_status.append(status)

    plain_environ: dict[str, Any] = {
        "REQUEST_METHOD": "POST",
        "PATH_INFO": "/inspect/7",
        "QUERY_STRING": "a=1",
        "wsgi.url_scheme": "http",
        "wsgi.input": io.BytesIO(b"hello-plain"),
        "CONTENT_LENGTH": "11",
    }
    chunks = dispatcher.dispatch_wsgi(plain_environ, _start_response)
    assert chunks is not None
    assert captured_status == ["200 OK"]
    assert decode_json(b"".join(chunks)) == {
        "item_id": 7,
        "method": "POST",
        "body": "hello-plain",
    }


def test_flask_channels_listen_wakes_immediately_on_close_even_when_full() -> None:
    """``ChannelsBackend.close()`` wakes a blocked ``listen()`` iterator immediately even if its queue is full."""
    backend = ChannelsBackend(maxsize=1)
    iterator = backend.listen(["alerts"])
    backend.publish("alerts", b"first-fills-queue")

    done = threading.Event()
    received: list[bytes] = []

    def _consumer() -> None:
        received.extend(msg.data for msg in iterator)
        done.set()

    backend.publish("alerts", b"second-overflow")
    t0 = time.monotonic()
    backend.close()
    worker = threading.Thread(target=_consumer, daemon=True)
    worker.start()
    assert done.wait(timeout=1.0)
    elapsed = time.monotonic() - t0
    assert elapsed < 0.5
    worker.join(timeout=1.0)


def test_flask_caching_backend_atomic_add_and_single_rtt_none_caching() -> None:
    """``FlaskCachingBackend.add()`` is atomic under concurrency and ``cached()`` preserves ``None`` in one RTT."""
    fc = FlaskCachingBackend(key_prefix="toctou:")

    def _try_add(worker_id: int) -> bool:
        return fc.add("race-key", worker_id)

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(_try_add, range(8)))

    assert results.count(True) == 1
    assert fc.get("race-key") in range(8)

    calls = 0

    @fc.cached(timeout=60)
    def _returns_none(tag: str) -> None:
        nonlocal calls
        _ = tag
        calls += 1

    assert _returns_none("x") is None
    assert _returns_none("x") is None
    assert calls == 1


def test_flask_fastpath_wsgi_input_and_preserves_stream_on_from_parts_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Flask fastpath decodes WsgiInput alongside request.body/headers and preserves wsgi.input on fallback."""

    class _Item(msgspec.Struct, frozen=True):
        name: str

    app = Flask("flask_wsgi_input_app")

    @app.route("/items", methods=["POST"])
    @vertebra_route
    def _create(request: Request, payload: _Item) -> dict[str, Any]:
        return {
            "raw": bytes(request.body or b"").decode("utf-8"),
            "name": payload.name,
            "content_type": request.headers.get("content-type"),
            "x_id": request.headers.get("x-id"),
        }

    dispatcher = DirectRouteDispatcher.from_app(app)
    raw = b'{"name":"gadget"}'
    statuses: list[str] = []

    def _start_response(status: str, _headers: list[tuple[str, str]]) -> None:
        statuses.append(status)

    chunks = dispatcher.dispatch_wsgi(
        {
            "REQUEST_METHOD": "POST",
            "PATH_INFO": "/items",
            "CONTENT_TYPE": "application/json",
            "CONTENT_LENGTH": str(len(raw)),
            "HTTP_X_ID": "9",
            "wsgi.url_scheme": "http",
            "wsgi.input": WsgiInput(raw),
        },
        _start_response,
    )
    assert chunks is not None
    assert statuses == ["200 OK"]
    assert decode_json(b"".join(chunks)) == {
        "raw": raw.decode("utf-8"),
        "name": "gadget",
        "content_type": "application/json",
        "x_id": "9",
    }

    class _FailingRequest:
        @staticmethod
        def from_parts(**_kwargs: Any) -> Any:
            raise ValueError("invalid request")

    monkeypatch.setattr(flask_fastpath_mod, "Request", _FailingRequest)

    bytes_env: dict[str, Any] = {
        "REQUEST_METHOD": "POST",
        "PATH_INFO": "/items",
        "CONTENT_LENGTH": str(len(raw)),
        "wsgi.input": io.BytesIO(raw),
    }
    assert dispatcher.dispatch_wsgi(bytes_env, _start_response) is None
    assert bytes_env["wsgi.input"].read() == raw

    native_input = WsgiInput(raw)
    native_env: dict[str, Any] = {
        "REQUEST_METHOD": "POST",
        "PATH_INFO": "/items",
        "CONTENT_LENGTH": str(len(raw)),
        "wsgi.input": native_input,
    }
    assert dispatcher.dispatch_wsgi(native_env, _start_response) is None
    assert native_env["wsgi.input"] is native_input
    assert native_input.read() == raw


def test_flask_offload_middlewares_resolves_compression_algorithm_and_timedelta_max_age() -> None:
    """offload_middlewares resolves comma-separated compression algorithms and timedelta CORS max-age."""
    app = Flask("flask_offload_cfg")
    app.config.update(
        COMPRESS_REGISTER=True,
        COMPRESS_ALGORITHM="br, gzip",
        CORS_ORIGINS="https://app.example.com",
        CORS_MAX_AGE=timedelta(minutes=5),
    )
    plan = offload_middlewares(app)
    assert plan.compression is not None
    assert plan.compression.backend == "brotli"
    assert plan.cors is not None
    assert plan.cors.allow_origins == ("https://app.example.com",)
    assert plan.cors.max_age == 300


async def test_flask_cache_backend_atomic_delete_readonly_remote_and_sync_clear(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """CacheBackend deletes atomically, returns False without remote .set, and clears without sync_bridge."""
    backend = CacheBackend(key_prefix="atomic:")
    assert backend.set("once", {"v": 1}) is True

    barrier = threading.Barrier(8, timeout=5.0)

    def _delete_once(_idx: int) -> bool:
        barrier.wait(timeout=5.0)
        return backend.delete("once")

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(_delete_once, range(8), timeout=5.0))
    assert results.count(True) == 1
    assert results.count(False) == 7

    readonly_backend = CacheBackend(remote_client=object())
    assert readonly_backend.set("k", "v") is False
    assert await readonly_backend.aset("k", "v") is False
    assert readonly_backend.set_many({"k": "v"}) is False
    assert readonly_backend.delete("k") is False

    def _forbid_bridge(_coro: Any) -> Any:
        raise AssertionError("sync_bridge must not be invoked for local clear()")

    monkeypatch.setattr(flask_cache_mod, "run_coro_sync", _forbid_bridge)
    assert backend.set("keep", "gone") is True
    assert backend.clear() is True
    assert backend.get("keep") is None
