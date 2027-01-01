"""Unit tests for MCP HTTP/ASGI/WSGI/framework route adapters, identity propagation, and streaming."""

import asyncio
import io
import json
import subprocess
import sys
import time
from collections.abc import AsyncGenerator, AsyncIterator, Iterable, Iterator, Mapping
from types import SimpleNamespace
from typing import Any, cast

import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import ec
from django.http import StreamingHttpResponse
from fastapi import FastAPI
from flask import Flask
from jwt.algorithms import ECAlgorithm
from litestar import Litestar
from litestar.response import Stream as LitestarStream
from litestar.routes import HTTPRoute
from litestar.testing import create_test_client
from starlette.applications import Starlette
from starlette.requests import Request as StarletteRequest
from starlette.responses import StreamingResponse
from starlette.testclient import TestClient as StarletteTestClient

import vertebra.agent.mcp._core.http as mcp_http_mod
import vertebra.agent.mcp.routes as mcp_routes_mod
import vertebra.agent.mcp.service as mcp_service_mod
from tests._support.http import init_mcp_session, stateless_mcp_request
from tests.unit.agent._sse import generator_stream
from tests.unit.extensions.django._isolation import ensure_django_configured
from vertebra._vertebra import Request as NativeRequest
from vertebra._vertebra import WsgiEnviron
from vertebra.agent.core.context import (
    AgentContext,
    CallerIdentity,
    LoweredHeaders,
)
from vertebra.agent.core.guards import (
    PermissionDeniedError,
    RequireRoles,
)
from vertebra.agent.core.identity import (
    IAP_ASSERTION_HEADER,
    IAP_ISSUER,
    CallableIdentitySource,
    IapIdentitySource,
    IdentityRequest,
    MtlsIdentitySource,
)
from vertebra.agent.core.schema import tool
from vertebra.agent.core.sse import SseByteStream, SseFrame
from vertebra.agent.mcp import (
    MCPConfig,
    MCPCore,
    MCPHttpHandler,
    MCPHttpRequest,
    MCPHttpResponse,
    ToolRegistry,
)
from vertebra.agent.mcp.auth import MCPAuthError, MCPAuthPolicy, OAuthServerMetadata
from vertebra.agent.mcp.routes import AsgiMCPApp, MCPBindingsConfig, WsgiMCPApp
from vertebra.agent.mcp.server_card import MCPServerCard
from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig
from vertebra.extensions.django.mcp import attach_mcp_routes as attach_django_mcp
from vertebra.extensions.django.mcp import dispatch_mcp_request as dispatch_django_mcp
from vertebra.extensions.fastapi import mount_mcp_routes as mount_fastapi_mcp
from vertebra.extensions.starlette import mount_mcp_routes as mount_starlette_mcp
from vertebra.framework import Vertebra
from vertebra.framework.realtime.streams import HubStreamBroker
from vertebra.framework.security import AuthenticatedPrincipal, RequestPathAudience
from vertebra.server.dispatch.handlers import compile_handler_spec
from vertebra.utils.concurrency import TaskGroup, run_sync
from vertebra.utils.module_loader import MissingDependencyError
from vertebra.utils.serializers import decode_json, encode_json_bytes


@pytest.mark.parametrize("surface", ["asgi", "starlette"])
@pytest.mark.parametrize(
    ("identity_case", "expected"),
    [
        ("user", "ana|None|None"),
        ("anonymous", "None|None|None"),
        ("trusted", "None|None|CN=svc"),
        ("untrusted", "None|None|None"),
        ("custom", "erin|None|None"),
    ],
)
async def test_mcp_adapters_propagate_agent_context(surface: str, identity_case: str, expected: str) -> None:
    """ASGI and Starlette adapters preserve authenticated state and explicit proxy policies."""
    config = MCPConfig()
    if identity_case in ("trusted", "untrusted"):
        config = MCPConfig(
            trust_proxy_identity=True, identity_source=MtlsIdentitySource(trusted_proxies=("10.0.0.0/8",))
        )
    elif identity_case == "custom":
        config = MCPConfig(
            trust_proxy_identity=True,
            identity_source=CallableIdentitySource(
                resolver=lambda request: CallerIdentity(user_id=request.headers.get("x-user"))
            ),
        )
    core = MCPCore(config=config)

    @tool(name="whoami")
    def whoami(context: AgentContext) -> str:
        return f"{context.identity.user_id}|{context.identity.email}|{context.identity.client_cert_subject}"

    core.registry.register_tool(whoami)
    app = AsgiMCPApp(core)
    body = encode_json_bytes({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "whoami"}})
    scope: dict[str, Any] = {
        "type": "http",
        "method": "POST",
        "path": "/mcp",
        "headers": [
            (b"content-type", b"application/json"),
            (b"mcp-protocol-version", b"2025-11-25"),
            (b"x-goog-authenticated-user-email", b"ana@example.com"),
            (b"x-vertebra-mtls-subject", b"CN=svc"),
            (b"x-user", b"erin"),
        ],
        "client": ("203.0.113.9" if identity_case == "untrusted" else "10.0.0.5", 1),
    }
    if identity_case == "user":
        scope["user"] = SimpleNamespace(id="ana", roles=["admin"])

    async def receive() -> dict[str, Any]:
        return {"type": "http.request", "body": body, "more_body": False}

    if surface == "starlette":
        response = await app.handle_starlette_request(StarletteRequest(scope, receive))
        payload = response.body
    else:
        messages: list[dict[str, Any]] = []

        async def send(message: dict[str, Any]) -> None:
            messages.append(message)

        await app(scope, receive, send)
        assert messages[0]["status"] == 200
        payload = messages[-1]["body"]
    assert decode_json(payload)["result"]["content"][0]["text"] == expected


@pytest.mark.parametrize("surface", ["wsgi", "flask", "duck-request"])
def test_mcp_wsgi_adapters_propagate_agent_context(surface: str) -> None:
    """WSGI and Flask adapters use immediate-peer metadata and authenticated WSGI users."""
    config = MCPConfig(trust_proxy_identity=True, identity_source=MtlsIdentitySource(trusted_proxies=("10.0.0.0/8",)))
    core = MCPCore(config=config)

    @tool(name="whoami")
    def whoami(context: AgentContext) -> str:
        return f"{context.identity.user_id}|{context.identity.client_cert_subject}"

    core.registry.register_tool(whoami)
    app = WsgiMCPApp(core)
    body = encode_json_bytes({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "whoami"}})
    if surface == "wsgi":
        response = app(
            {
                "REQUEST_METHOD": "POST",
                "PATH_INFO": "/mcp",
                "REMOTE_USER": "carol",
                "HTTP_MCP_PROTOCOL_VERSION": "2025-11-25",
                "REMOTE_ADDR": "10.0.0.5",
                "HTTP_X_VERTEBRA_MTLS_SUBJECT": "CN=svc",
                "wsgi.input": io.BytesIO(body),
            },
            lambda status, headers: None,
        )
        payload = b"".join(response)
        expected = "carol|CN=svc"
    elif surface == "flask":
        flask = Flask(__name__)
        with flask.test_request_context(
            "/mcp",
            method="POST",
            data=body,
            headers={"x-vertebra-mtls-subject": "CN=svc", "MCP-Protocol-Version": "2025-11-25"},
            environ_overrides={"REMOTE_ADDR": "10.0.0.5", "REMOTE_USER": "carol"},
        ):
            result = app.handle_flask_view()
        assert isinstance(result, tuple)
        payload = result[0]
        expected = "carol|CN=svc"
    else:
        result = app.handle_flask_view(
            SimpleNamespace(
                method="POST",
                path="/mcp",
                headers={"x-vertebra-mtls-subject": "CN=svc", "MCP-Protocol-Version": "2025-11-25"},
                body=body,
            )
        )
        assert isinstance(result, tuple)
        payload = result[0]
        expected = "None|None"
    assert isinstance(payload, bytes)
    assert decode_json(payload)["result"]["content"][0]["text"] == expected


def test_mcp_identity_config_requires_explicit_opt_in() -> None:
    """Proxy trust requires both an explicit opt-in and a concrete policy."""
    with pytest.raises(ValueError, match="requires identity_source"):
        MCPConfig(trust_proxy_identity=True)
    with pytest.raises(ValueError, match="requires trust_proxy_identity=True"):
        MCPConfig(identity_source=CallableIdentitySource(resolver=lambda request: None))


def test_mcp_native_request_adapter_propagates_explicit_identity() -> None:
    """Native request headers reach the configured application identity source."""
    source = CallableIdentitySource(resolver=lambda request: CallerIdentity(user_id=request.headers.get("x-user")))
    core = MCPCore(config=MCPConfig(trust_proxy_identity=True, identity_source=source))

    @tool(name="whoami")
    def whoami(context: AgentContext) -> str:
        return str(context.identity.user_id)

    core.registry.register_tool(whoami)
    body = encode_json_bytes({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "whoami"}})
    request = NativeRequest.from_parts(
        "POST", "/mcp", body=body, headers=[("x-user", "ana"), ("mcp-protocol-version", "2025-11-25")]
    )
    response = WsgiMCPApp(core).handle_vertebra_request(request)
    assert decode_json(bytes(response.body))["result"]["content"][0]["text"] == "ana"


def test_litestar_fallback_preserves_core_responses_and_context() -> None:
    """Fallback requests retain core status, headers, and configured caller identity."""
    source = CallableIdentitySource(resolver=lambda request: CallerIdentity(user_id=request.headers.get("x-user")))
    plugin = AgentPlugin(AgentPluginConfig(mcp=MCPConfig(trust_proxy_identity=True, identity_source=source)))

    @tool(name="whoami")
    def whoami(context: AgentContext) -> str:
        return str(context.identity.user_id)

    plugin.mcp_registry.register_tool(whoami)
    with create_test_client(route_handlers=[], plugins=[plugin]) as client:
        notified = client.post("/mcp", content=b'{"jsonrpc":"2.0","method":"notifications/initialized"}')
        assert notified.status_code == 202
        assert notified.content == b""
        forbidden = client.post("/mcp", content=b"{}", headers={"Origin": "https://evil.example.com"})
        assert forbidden.status_code == 403
        list_headers, list_body = stateless_mcp_request("tools/list")
        listed = client.post("/mcp", content=list_body, headers=list_headers)
        assert listed.status_code == 200
        assert listed.headers["mcp-protocol-version"] == "2026-07-28"
        cached = client.post(
            "/mcp",
            content=list_body,
            headers={**list_headers, "If-None-Match": listed.headers["etag"]},
        )
        assert cached.status_code == 304
        assert cached.content == b""
        call_headers, call_body = stateless_mcp_request("tools/call", params={"name": "whoami"}, request_id=2)
        called = client.post("/mcp", content=call_body, headers={**call_headers, "x-user": "ana"})
        assert called.json()["result"]["content"][0]["text"] == "ana"
        refused_get = client.get("/mcp")
        assert refused_get.status_code == 405
        assert refused_get.headers["allow"] == "POST, OPTIONS"
        refused_delete = client.delete("/mcp")
        assert refused_delete.status_code == 405
        missing_delete = client.delete("/mcp", headers={"Mcp-Session-Id": "missing"})
        assert missing_delete.status_code == 404


def test_mcp_flask_missing_refuses_fabricated_request(monkeypatch: pytest.MonkeyPatch) -> None:
    """An unavailable Flask dependency raises before dispatching an invented request."""
    monkeypatch.setattr("vertebra.agent.mcp.routes.import_optional", lambda name: None)
    with pytest.raises(MissingDependencyError):
        WsgiMCPApp(MCPCore()).handle_flask_view()


@pytest.mark.parametrize("authenticated", [True, False])
async def test_mcp_asgi_adapter_context_controls_guard(authenticated: bool) -> None:
    """Only authenticated ASGI scope roles authorize guarded tools."""
    core = MCPCore()
    calls: list[str] = []

    @tool(name="admin_only", guards=(RequireRoles("admin"),))
    def admin_only() -> str:
        calls.append("ran")
        return "ok"

    core.registry.register_tool(admin_only)
    body = encode_json_bytes({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "admin_only"}})
    scope: dict[str, Any] = {
        "type": "http",
        "method": "POST",
        "path": "/mcp",
        "headers": [(b"mcp-protocol-version", b"2025-11-25")],
    }
    if authenticated:
        scope["user"] = SimpleNamespace(id="ana", roles=["admin"])
    messages: list[dict[str, Any]] = []

    async def receive() -> dict[str, Any]:
        return {"type": "http.request", "body": body}

    async def send(message: dict[str, Any]) -> None:
        messages.append(message)

    await AsgiMCPApp(core)(scope, receive, send)
    result = decode_json(messages[-1]["body"])
    assert ("result" in result) is authenticated
    assert calls == (["ran"] if authenticated else [])


@pytest.mark.parametrize("mount", ["attach", "dispatch"])
def test_django_mcp_mount_keeps_streams_off_the_ingress_hub(monkeypatch: pytest.MonkeyPatch, mount: str) -> None:
    """Django mounts pin MCPCore streams to a Python broker even when a native mount and the hub are available."""
    monkeypatch.setattr(mcp_service_mod, "hub_transport_ready", lambda: True)
    if mount == "attach":
        registry, _ = attach_django_mcp([])
    else:
        registry = ToolRegistry()
        dispatch_django_mcp(registry, b"{}")
    app = registry._mcp_app
    assert isinstance(app, WsgiMCPApp)
    app.core.mark_native_mount()
    assert not isinstance(app.core.stream_broker, HubStreamBroker)


async def test_mcp_adapters_stream_incrementally_and_close_on_disconnect() -> None:
    """ASGI, Starlette, WSGI, Flask, Django, native Vertebra, and Litestar stream chunks and close streams."""
    ensure_django_configured()

    core = MCPCore(config=MCPConfig(sse_heartbeat_seconds=5.0))
    sid = await init_mcp_session(core)

    def _wrap_tracking_stream(inner: SseByteStream) -> tuple[AsyncIterator[bytes], list[bool]]:
        closed_flag = [False]

        class _TrackingStream(AsyncIterator[bytes]):
            def __aiter__(self) -> "_TrackingStream":
                return self

            async def __anext__(self) -> bytes:
                return await inner.__anext__()

            async def aclose(self) -> None:
                closed_flag[0] = True
                await inner.aclose()

        return _TrackingStream(), closed_flag

    def _open_session_stream() -> tuple[Any, list[bool]]:
        inner = core.stream_broker.open_stream(sid, owner_id=None, heartbeat_seconds=5.0, max_streams_per_owner=8)
        return _wrap_tracking_stream(inner)

    asgi_app = AsgiMCPApp(core)
    asgi_stream, asgi_closed = _open_session_stream()
    original_handle = core.handle

    async def _asgi_handle(req: MCPHttpRequest) -> MCPHttpResponse:
        if req.method == "GET":
            return MCPHttpResponse(
                status=200,
                headers={"Content-Type": "text/event-stream", "Mcp-Session-Id": sid},
                body=b"",
                stream=asgi_stream,
            )
        return await original_handle(req)

    cast("Any", core).handle = _asgi_handle
    disconnect_gate = asyncio.Event()
    sent_events: list[dict[str, Any]] = []
    first_chunk_received = asyncio.Event()
    recv_calls = 0

    async def _asgi_receive() -> dict[str, Any]:
        nonlocal recv_calls
        recv_calls += 1
        if recv_calls == 1:
            return {"type": "http.request", "body": b"", "more_body": False}
        await disconnect_gate.wait()
        return {"type": "http.disconnect"}

    async def _asgi_send(event: dict[str, Any]) -> None:
        sent_events.append(event)
        if event.get("type") == "http.response.body" and event.get("body"):
            first_chunk_received.set()

    async with TaskGroup() as tg:
        tg.start_soon(
            asgi_app,
            {"type": "http", "method": "GET", "path": "/mcp", "headers": [(b"accept", b"text/event-stream")]},
            _asgi_receive,
            _asgi_send,
        )
        await asyncio.sleep(0)
        core.stream_broker.publish(sid, SseFrame(id="asgi-1", event="message", data="hello"))
        await first_chunk_received.wait()
        assert sent_events[0]["type"] == "http.response.start"
        assert sent_events[1]["more_body"] is True
        assert b"hello" in sent_events[1]["body"]
        assert asgi_closed[0] is False
        disconnect_gate.set()

    assert asgi_closed[0] is True

    starlette_stream, starlette_closed = _open_session_stream()

    async def _starlette_handle(req: MCPHttpRequest) -> MCPHttpResponse:
        if req.method == "GET":
            return MCPHttpResponse(
                status=200,
                headers={"Content-Type": "text/event-stream"},
                body=b"",
                stream=starlette_stream,
            )
        return await original_handle(req)

    cast("Any", core).handle = _starlette_handle
    star_req = StarletteRequest(
        {
            "type": "http",
            "method": "GET",
            "path": "/mcp",
            "headers": [(b"accept", b"text/event-stream")],
        }
    )
    star_resp = await asgi_app.handle_starlette_request(star_req)
    assert isinstance(star_resp, StreamingResponse)
    star_iter = cast("AsyncGenerator[bytes, None]", star_resp.body_iterator)
    core.stream_broker.publish(sid, SseFrame(id="star-1", event="message", data="star-chunk"))
    assert b"star-chunk" in await anext(star_iter)
    await star_iter.aclose()
    assert starlette_closed[0] is True

    cast("Any", core).handle = original_handle

    wsgi_stream, wsgi_closed = _open_session_stream()

    async def _wsgi_handle(req: MCPHttpRequest) -> MCPHttpResponse:
        if req.method == "GET":
            return MCPHttpResponse(
                status=200,
                headers={"Content-Type": "text/event-stream"},
                body=b"",
                stream=wsgi_stream,
            )
        return await original_handle(req)

    cast("Any", core).handle = _wsgi_handle
    wsgi_app = WsgiMCPApp(core)
    wsgi_meta: dict[str, Any] = {}

    def _start_resp(status: str, headers: list[tuple[str, str]]) -> None:
        wsgi_meta["status"] = status
        wsgi_meta["headers"] = headers

    wsgi_iter = wsgi_app(
        {
            "REQUEST_METHOD": "GET",
            "PATH_INFO": "/mcp",
            "HTTP_ACCEPT": "text/event-stream",
            "HTTP_MCP_PROTOCOL_VERSION": "2025-11-25",
            "HTTP_MCP_SESSION_ID": sid,
        },
        _start_resp,
    )
    core.stream_broker.publish(sid, SseFrame(id="wsgi-1", event="message", data="wsgi-chunk"))
    chunk = await run_sync(next, iter(wsgi_iter))
    assert b"wsgi-chunk" in chunk
    assert wsgi_meta["status"].startswith("200")
    await run_sync(cast("Any", wsgi_iter).close)
    assert wsgi_closed[0] is True

    flask_stream, flask_closed = _open_session_stream()

    async def _flask_handle(req: MCPHttpRequest) -> MCPHttpResponse:
        if req.method == "GET":
            return MCPHttpResponse(
                status=200,
                headers={"Content-Type": "text/event-stream"},
                body=b"",
                stream=flask_stream,
            )
        return await original_handle(req)

    cast("Any", core).handle = _flask_handle
    flask_res = wsgi_app.handle_flask_view(
        SimpleNamespace(
            method="GET",
            path="/mcp",
            headers={"accept": "text/event-stream", "mcp-protocol-version": "2025-11-25"},
            body=b"",
        )
    )
    assert isinstance(flask_res, tuple)
    flask_iter, flask_status, _ = flask_res
    assert flask_status == 200
    core.stream_broker.publish(sid, SseFrame(id="fl-1", event="message", data="flask-chunk"))
    flask_chunk = await run_sync(next, iter(flask_iter))
    assert isinstance(flask_chunk, bytes) and b"flask-chunk" in flask_chunk
    await run_sync(cast("Any", flask_iter).close)
    assert flask_closed[0] is True

    django_reg = ToolRegistry()
    django_core = MCPCore(config=MCPConfig(server_name="dj-sse"), registry=django_reg)
    dj_sid = await init_mcp_session(django_core)
    django_reg._mcp_app = WsgiMCPApp(django_core)
    dj_inner = django_core.stream_broker.open_stream(dj_sid, owner_id=None, heartbeat_seconds=5.0)
    dj_tracking, django_stream_closed = _wrap_tracking_stream(dj_inner)

    orig_dj_handle = django_core.handle

    async def _dj_handle(req: MCPHttpRequest) -> MCPHttpResponse:
        if req.method == "GET":
            return MCPHttpResponse(
                status=200,
                headers={"Content-Type": "text/event-stream"},
                body=b"",
                stream=dj_tracking,
            )
        return await orig_dj_handle(req)

    cast("Any", django_core).handle = _dj_handle
    dj_resp = dispatch_django_mcp(
        django_reg,
        SimpleNamespace(
            method="GET",
            path="/mcp",
            headers={"accept": "text/event-stream", "mcp-protocol-version": "2025-11-25"},
            body=b"",
        ),
        MCPConfig(server_name="dj-sse"),
    )
    assert isinstance(dj_resp, StreamingHttpResponse)
    django_core.stream_broker.publish(dj_sid, SseFrame(id="dj-1", event="message", data="dj-chunk"))
    dj_iter = iter(cast("Iterable[bytes]", dj_resp.streaming_content))
    dj_chunk = await run_sync(lambda: next(dj_iter))
    assert b"dj-chunk" in dj_chunk
    dj_resp.close()
    assert django_stream_closed[0] is True

    native_plugin = AgentPlugin(AgentPluginConfig(mcp=MCPConfig(server_name="native-sse")))
    native_app = Vertebra()
    native_plugin.mount_native(native_app)
    native_routes = {(r.method.upper(), r.path): r.handler for r in native_app.routes}
    assert {("POST", "/mcp"), ("GET", "/mcp"), ("DELETE", "/mcp"), ("OPTIONS", "/mcp")}.issubset(native_routes)

    assert native_plugin.mcp_service is not None
    native_sid = await init_mcp_session(native_plugin.mcp_service)
    native_status, native_hdrs, native_body = await compile_handler_spec(native_routes[("GET", "/mcp")]).invoker(
        NativeRequest.from_parts(
            "GET", "/mcp", headers=[("Accept", "text/event-stream"), ("Mcp-Session-Id", native_sid)]
        )
    )
    assert native_status == 200
    assert native_hdrs["Content-Type"] == "text/event-stream"
    assert isinstance(native_body, AsyncIterator)
    native_stream = generator_stream(native_body)
    native_plugin.mcp_service.stream_broker.publish(
        native_sid, SseFrame(id="nat-1", event="message", data="native-chunk")
    )
    assert b"native-chunk" in await anext(native_stream)
    await native_stream.aclose()

    opt_status, opt_hdrs, _ = await compile_handler_spec(native_routes[("OPTIONS", "/mcp")]).invoker(
        NativeRequest.from_parts("OPTIONS", "/mcp")
    )
    assert opt_status == 204
    assert "DELETE" in opt_hdrs["Allow"]

    litestar_plugin = AgentPlugin(AgentPluginConfig(mcp=MCPConfig(server_name="ls-sse")))
    litestar_app = Litestar(route_handlers=[], plugins=[litestar_plugin])
    ls_service = litestar_plugin.mcp_service
    assert ls_service is not None
    ls_sid = await init_mcp_session(ls_service)
    ls_inner = ls_service.stream_broker.open_stream(ls_sid, owner_id=None, heartbeat_seconds=5.0)
    ls_tracking, ls_stream_closed = _wrap_tracking_stream(ls_inner)

    async def _ls_stream_handle(req: MCPHttpRequest, *, adopt_context: bool = False) -> MCPHttpResponse:
        if req.method == "GET":
            return MCPHttpResponse(
                status=200,
                headers={"Content-Type": "text/event-stream"},
                body=b"",
                stream=ls_tracking,
            )
        return MCPHttpResponse(status=204, headers={"Allow": "GET, POST, DELETE, OPTIONS"}, body=b"")

    cast("Any", ls_service).handle = _ls_stream_handle
    mcp_route = next(h for h in litestar_app.routes if h.path == "/mcp")
    assert isinstance(mcp_route, HTTPRoute)
    assert set(mcp_route.methods) >= {"POST", "GET", "DELETE", "OPTIONS"}
    ls_route_handler = mcp_route.route_handler_map["GET"][0]
    ls_result = await ls_route_handler.fn(
        SimpleNamespace(
            method="GET",
            headers={"accept": "text/event-stream", "mcp-session-id": ls_sid},
            body=AsyncMockBytes(),
            scope={"headers": []},
        )
    )
    assert isinstance(ls_result, LitestarStream)
    ls_iter = cast("AsyncGenerator[bytes, None]", ls_result.iterator)
    ls_service.stream_broker.publish(ls_sid, SseFrame(id="ls-1", event="message", data="ls-chunk"))
    assert b"ls-chunk" in await anext(ls_iter)
    await ls_iter.aclose()
    assert ls_stream_closed[0] is True


class AsyncMockBytes:
    """Async callable returning empty bytes for request.body()."""

    async def __call__(self) -> bytes:
        return b""


@pytest.mark.parametrize("framework", ["fastapi", "starlette"])
def test_fastapi_and_starlette_mcp_mounts_support_delete_session_teardown(framework: str) -> None:
    """FastAPI and Starlette mount_mcp_routes expose DELETE /mcp for 2025-11-25 session teardown."""
    if framework == "fastapi":
        app: Any = FastAPI()
        mount_fastapi_mcp(app, config=MCPConfig(server_name="fa-mcp"))
    else:
        app = Starlette()
        mount_starlette_mcp(app, config=MCPConfig(server_name="st-mcp"))

    with StarletteTestClient(app) as client:
        init_resp = client.post(
            "/mcp",
            content=encode_json_bytes({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}),
            headers={"Content-Type": "application/json", "MCP-Protocol-Version": "2025-11-25"},
        )
        assert init_resp.status_code == 200
        session_id = init_resp.headers["mcp-session-id"]

        deleted = client.delete(
            "/mcp",
            headers={"MCP-Protocol-Version": "2025-11-25", "Mcp-Session-Id": session_id},
        )
        assert deleted.status_code == 204

        deleted_again = client.delete(
            "/mcp",
            headers={"MCP-Protocol-Version": "2025-11-25", "Mcp-Session-Id": session_id},
        )
        assert deleted_again.status_code == 404


def _build_test_bindings() -> MCPBindingsConfig:
    def _verify(token: str) -> AuthenticatedPrincipal:
        if token == "valid-alice-token":
            return AuthenticatedPrincipal(
                sub="alice",
                scopes=("mcp:read",),
                claims={
                    "sub": "alice",
                    "iss": "https://auth.example.test",
                    "aud": "https://mcp.example.test/mcp",
                    "exp": 4_102_444_800,
                },
            )
        raise MCPAuthError("invalid token")

    policy = MCPAuthPolicy(
        resource="https://mcp.example.test/mcp",
        metadata=OAuthServerMetadata(
            issuer="https://auth.example.test",
            token_endpoint="https://auth.example.test/token",
            grant_types=("client_credentials",),
            auth_methods=("client_secret_basic",),
        ),
        verify_access=_verify,
        scopes=("mcp:read",),
    )
    card = MCPServerCard(
        name="example.test/bound-mcp",
        version="1.0.0",
        title="Bound MCP",
        description="Authenticated MCP server",
        public_url="https://mcp.example.test/mcp",
    )
    return MCPBindingsConfig(server_card=card, authorization=policy)


@pytest.mark.parametrize("surface", ["asgi", "starlette", "wsgi", "flask"])
async def test_asgi_and_wsgi_mcp_apps_enforce_bindings_config(surface: str) -> None:
    """AsgiMCPApp and WsgiMCPApp enforce MCPBindingsConfig bearer auth, duplicate headers, and metadata routes."""
    bindings = _build_test_bindings()
    core = MCPCore(config=MCPConfig(server_name="example.test/bound-mcp", server_version="1.0.0"))

    @tool(name="whoami")
    def whoami(context: AgentContext) -> str:
        return str(context.identity.user_id)

    core.registry.register_tool(whoami)
    call_body = encode_json_bytes({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "whoami"}})

    if surface in ("asgi", "starlette"):
        asgi_app = AsgiMCPApp(core, bindings=bindings)

        async def _call_asgi(
            method: str,
            path: str,
            headers: list[tuple[bytes, bytes]],
            body: bytes = b"",
        ) -> tuple[int, dict[str, str], bytes]:
            scope: dict[str, Any] = {"type": "http", "method": method, "path": path, "headers": headers}

            async def _receive() -> dict[str, Any]:
                return {"type": "http.request", "body": body, "more_body": False}

            if surface == "starlette":
                resp = await asgi_app.handle_starlette_request(StarletteRequest(scope, _receive))
                return resp.status_code, {k.lower(): v for k, v in resp.headers.items()}, bytes(resp.body)
            sent: list[dict[str, Any]] = []

            async def _send(msg: dict[str, Any]) -> None:
                sent.append(msg)

            await asgi_app(scope, _receive, _send)
            resp_headers = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in sent[0]["headers"]}
            return sent[0]["status"], resp_headers, bytes(sent[-1]["body"])

        unauth_status, unauth_hdrs, _ = await _call_asgi(
            "POST", "/mcp", [(b"mcp-protocol-version", b"2025-11-25")], call_body
        )
        assert unauth_status == 401
        assert "bearer" in unauth_hdrs.get("www-authenticate", "").lower()

        dup_status, _, _ = await _call_asgi(
            "POST",
            "/mcp",
            [
                (b"mcp-protocol-version", b"2025-11-25"),
                (b"authorization", b"Bearer valid-alice-token"),
                (b"authorization", b"Bearer valid-alice-token"),
            ],
            call_body,
        )
        assert dup_status == 401

        ok_status, _, ok_body = await _call_asgi(
            "POST",
            "/mcp",
            [(b"mcp-protocol-version", b"2025-11-25"), (b"authorization", b"Bearer valid-alice-token")],
            call_body,
        )
        assert ok_status == 200
        assert decode_json(ok_body)["result"]["content"][0]["text"] == "alice"

        card_status, _, card_body = await _call_asgi("GET", "/mcp/server-card", [])
        assert card_status == 200
        assert decode_json(card_body)["name"] == "example.test/bound-mcp"
    else:
        wsgi_app = WsgiMCPApp(core, bindings=bindings)

        def _call_wsgi(
            method: str,
            path: str,
            headers: dict[str, str],
            body: bytes = b"",
        ) -> tuple[int, dict[str, str], bytes]:
            if surface == "flask":
                flask_app = Flask(__name__)
                with flask_app.test_request_context(path, method=method, data=body, headers=headers):
                    result = wsgi_app.handle_flask_view()
                assert isinstance(result, tuple)
                payload, status_code, resp_hdrs = result
                assert isinstance(payload, bytes)
                return status_code, {k.lower(): v for k, v in resp_hdrs.items()}, payload

            captured: dict[str, Any] = {}

            def _start(status_line: str, hdrs: list[tuple[str, str]]) -> None:
                captured["status"] = int(status_line.split(" ", 1)[0])
                captured["headers"] = {k.lower(): v for k, v in hdrs}

            environ: dict[str, Any] = {
                "REQUEST_METHOD": method,
                "PATH_INFO": path,
                "wsgi.input": io.BytesIO(body),
            }
            for k, v in headers.items():
                environ["HTTP_" + k.upper().replace("-", "_")] = v
            payload_bytes = b"".join(wsgi_app(environ, _start))
            return captured["status"], captured["headers"], payload_bytes

        unauth_status, unauth_hdrs, _ = _call_wsgi("POST", "/mcp", {"MCP-Protocol-Version": "2025-11-25"}, call_body)
        assert unauth_status == 401
        assert "bearer" in unauth_hdrs.get("www-authenticate", "").lower()

        ok_status, _, ok_body = _call_wsgi(
            "POST",
            "/mcp",
            {"MCP-Protocol-Version": "2025-11-25", "Authorization": "Bearer valid-alice-token"},
            call_body,
        )
        assert ok_status == 200
        assert decode_json(ok_body)["result"]["content"][0]["text"] == "alice"

        card_status, _, card_body = _call_wsgi("GET", "/mcp/server-card", {})
        assert card_status == 200
        assert decode_json(card_body)["name"] == "example.test/bound-mcp"


@pytest.mark.parametrize("mode", ["stateful", "stateless"])
async def test_http_post_notifications_cancelled_cancels_owned_inflight_request_only(mode: str) -> None:
    """HTTP POST notifications/cancelled cancels only the requesting caller/session's active request."""
    core = MCPCore()
    started = asyncio.Event()
    observed: dict[str, Any] = {"cancelled": False, "token_cancelled": False, "reason": ""}

    @tool(name="slow_op")
    async def slow_op(context: AgentContext) -> str:
        started.set()
        try:
            await asyncio.sleep(10)
        except BaseException:
            observed["cancelled"] = True
            observed["token_cancelled"] = context.cancellation_token.is_cancelled
            observed["reason"] = context.cancellation_token.reason
            raise
        return "completed"

    core.registry.register_tool(slow_op)
    alice_ctx = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1"))
    bob_ctx = AgentContext(identity=CallerIdentity(user_id="bob", tenant_id="t1"))

    if mode == "stateful":
        alice_sid = await init_mcp_session(core, context=alice_ctx)
        bob_sid = await init_mcp_session(core, context=bob_ctx)
        call_headers = {"MCP-Protocol-Version": "2025-11-25", "Mcp-Session-Id": alice_sid}
        call_body = encode_json_bytes(
            {"jsonrpc": "2.0", "id": 77, "method": "tools/call", "params": {"name": "slow_op", "arguments": {}}}
        )
        bob_cancel_headers = {"MCP-Protocol-Version": "2025-11-25", "Mcp-Session-Id": bob_sid}
        alice_cancel_headers = {"MCP-Protocol-Version": "2025-11-25", "Mcp-Session-Id": alice_sid}
        unknown_cancel_body = encode_json_bytes(
            {"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": 999}}
        )
        matching_cancel_body = encode_json_bytes(
            {
                "jsonrpc": "2.0",
                "method": "notifications/cancelled",
                "params": {"requestId": 77, "reason": "user aborted"},
            }
        )
    else:
        call_headers, call_body = stateless_mcp_request(
            "tools/call", params={"name": "slow_op", "arguments": {}}, request_id=77
        )
        bob_cancel_headers, matching_cancel_body = stateless_mcp_request(
            "notifications/cancelled",
            params={"requestId": 77, "reason": "user aborted"},
            request_id=None,
        )
        alice_cancel_headers = dict(bob_cancel_headers)
        _, unknown_cancel_body = stateless_mcp_request(
            "notifications/cancelled",
            params={"requestId": 999},
            request_id=None,
        )

    call_response: list[MCPHttpResponse] = []

    async def _run_slow_call() -> None:
        resp = await core.handle(
            MCPHttpRequest(method="POST", path="/mcp", headers=call_headers, body=call_body, context=alice_ctx)
        )
        call_response.append(resp)

    async with TaskGroup() as tg:
        tg.start_soon(_run_slow_call)
        await started.wait()

        unknown_resp = await core.handle(
            MCPHttpRequest(
                method="POST",
                path="/mcp",
                headers=alice_cancel_headers,
                body=unknown_cancel_body,
                context=alice_ctx,
            )
        )
        assert unknown_resp.status == 202
        assert unknown_resp.body == b""
        assert observed["cancelled"] is False

        cross_caller_resp = await core.handle(
            MCPHttpRequest(
                method="POST",
                path="/mcp",
                headers=bob_cancel_headers,
                body=matching_cancel_body,
                context=bob_ctx,
            )
        )
        assert cross_caller_resp.status == 202
        assert cross_caller_resp.body == b""
        await asyncio.sleep(0)
        assert observed["cancelled"] is False

        cancel_resp = await core.handle(
            MCPHttpRequest(
                method="POST",
                path="/mcp",
                headers=alice_cancel_headers,
                body=matching_cancel_body,
                context=alice_ctx,
            )
        )
        assert cancel_resp.status == 202
        assert cancel_resp.body == b""

    assert observed["cancelled"] is True
    assert observed["token_cancelled"] is True
    assert observed["reason"] == "user aborted"
    assert len(call_response) == 1
    assert call_response[0].status == 202
    assert call_response[0].body == b""


@pytest.mark.parametrize("with_scopes", [False, True])
async def test_mcp_http_handler_decodes_post_body_at_most_once(
    monkeypatch: pytest.MonkeyPatch,
    with_scopes: bool,
) -> None:
    """MCPHttpHandler short-circuits unscoped calls and passes parsed_body so JSON is decoded once."""
    core = MCPCore()

    @tool(name="echo")
    def echo(msg: str) -> str:
        return msg

    core.registry.register_tool(echo)
    bindings = MCPBindingsConfig(tool_scopes={"echo": ("tools:echo",)}) if with_scopes else None
    handler = MCPHttpHandler(core, bindings=bindings)

    decode_calls = 0
    original_decode = decode_json

    def _counting_decode(data: bytes) -> Any:
        nonlocal decode_calls
        decode_calls += 1
        return original_decode(data)

    monkeypatch.setattr(mcp_routes_mod, "decode_json", _counting_decode)
    monkeypatch.setattr(mcp_http_mod, "decode_json", _counting_decode)

    ctx = AgentContext(identity=CallerIdentity(user_id="alice", scopes=("tools:echo",)))
    headers, body = stateless_mcp_request(
        "tools/call", params={"name": "echo", "arguments": {"msg": "hi"}}, request_id=1
    )
    resp = await handler.dispatch("POST", "/mcp", headers, body, ctx)
    assert resp.status == 200
    assert decode_calls == 1
    assert decode_json(resp.body)["result"]["content"][0]["text"] == "hi"
    await core.aclose()


async def test_mcp_http_handler_enforces_tool_scopes_on_json_escaped_tools_call() -> None:
    r"""JSON-escaped tools\/call method names cannot bypass MCPHttpHandler tool scope checks."""
    core = MCPCore()

    @tool(name="secret")
    def secret() -> str:
        return "sensitive"

    core.registry.register_tool(secret)
    handler = MCPHttpHandler(core, bindings=MCPBindingsConfig(tool_scopes={"secret": ("tools:secret",)}))
    try:
        headers, body = stateless_mcp_request("tools/call", params={"name": "secret", "arguments": {}}, request_id=1)
        escaped_body = body.replace(b'"tools/call"', rb'"tools\/call"', 1)
        assert b"tools/call" not in escaped_body
        ctx = AgentContext(identity=CallerIdentity(user_id="alice", scopes=()))
        resp = await handler.dispatch("POST", "/mcp", headers, escaped_body, ctx)
        assert resp.status == 403
        assert b"sensitive" not in resp.body
    finally:
        await core.aclose()


@pytest.mark.parametrize(
    "scope_source",
    ["policy_tool_scopes", "bindings_tool_scopes", "spec_meta", "escaped_batch_tools_call"],
)
@pytest.mark.parametrize("with_session", [False, True], ids=["sessionless", "with-session"])
async def test_mcp_http_handler_enforces_tool_scopes_on_2025_03_26_batch_requests(
    scope_source: str,
    with_session: bool,
) -> None:
    """2025-03-26 JSON-RPC batch arrays enforce per-tool scopes across policy, bindings, and spec.meta."""
    core = MCPCore()
    tool_calls = 0

    tool_meta = {"required_scopes": ("tools:secret",)} if scope_source == "spec_meta" else None

    @tool(name="secret", meta=tool_meta)
    def secret() -> str:
        nonlocal tool_calls
        tool_calls += 1
        return "sensitive"

    core.registry.register_tool(secret)

    policy: MCPAuthPolicy | None = None
    bindings: MCPBindingsConfig | None = None
    if scope_source == "policy_tool_scopes":

        def _verify(token: str) -> AuthenticatedPrincipal:
            base_claims: dict[str, Any] = {
                "sub": "alice",
                "iss": "https://auth.example.test",
                "aud": "https://mcp.example.test/mcp",
                "exp": 4_102_444_800,
            }
            if token == "base-token":
                return AuthenticatedPrincipal(sub="alice", scopes=("mcp:read",), claims=base_claims)
            if token == "full-token":
                return AuthenticatedPrincipal(
                    sub="alice",
                    scopes=("mcp:read", "tools:secret"),
                    claims=base_claims,
                )
            raise MCPAuthError("invalid token")

        policy = MCPAuthPolicy(
            resource="https://mcp.example.test/mcp",
            metadata=OAuthServerMetadata(
                issuer="https://auth.example.test",
                token_endpoint="https://auth.example.test/token",
                grant_types=("client_credentials",),
                auth_methods=("client_secret_basic",),
            ),
            verify_access=_verify,
            scopes=("mcp:read",),
            tool_scopes={"secret": ("tools:secret",)},
        )
        bindings = MCPBindingsConfig(authorization=policy)
    elif scope_source in ("bindings_tool_scopes", "escaped_batch_tools_call"):
        bindings = MCPBindingsConfig(tool_scopes={"secret": ("tools:secret",)})

    handler = MCPHttpHandler(core, bindings=bindings)
    try:
        base_headers: dict[str, str] = {
            "Accept": "application/json, text/event-stream",
            "Content-Type": "application/json",
            "MCP-Protocol-Version": "2025-03-26",
        }
        if with_session:
            init_headers = dict(base_headers)
            init_ctx: AgentContext | None = None
            if policy is not None:
                init_headers["Authorization"] = "Bearer full-token"
            else:
                init_ctx = AgentContext(identity=CallerIdentity(user_id="alice", scopes=("tools:secret",)))
            init_body = encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 0,
                    "method": "initialize",
                    "params": {
                        "protocolVersion": "2025-03-26",
                        "capabilities": {},
                        "clientInfo": {"name": "batch-test", "version": "1.0"},
                    },
                }
            )
            init_resp = await handler.dispatch("POST", "/mcp", init_headers, init_body, init_ctx, adopt_context=False)
            assert init_resp.status == 200
            session_id = init_resp.headers["Mcp-Session-Id"]
            base_headers["Mcp-Session-Id"] = session_id

        batch_body = encode_json_bytes(
            [
                {"jsonrpc": "2.0", "id": 1, "method": "ping"},
                {"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "secret", "arguments": {}}},
            ]
        )
        if scope_source == "escaped_batch_tools_call":
            batch_body = batch_body.replace(b'"tools/call"', rb'"tools\/call"', 1)
            assert b"tools/call" not in batch_body

        denied_headers = dict(base_headers)
        denied_ctx: AgentContext | None
        if policy is not None:
            denied_headers["Authorization"] = "Bearer base-token"
            denied_ctx = None
        elif scope_source == "spec_meta":
            denied_ctx = AgentContext(identity=CallerIdentity(user_id="alice", scopes=()))
        else:
            denied_ctx = None

        denied_resp = await handler.dispatch(
            "POST", "/mcp", denied_headers, batch_body, denied_ctx, adopt_context=False
        )
        assert denied_resp.status == 403
        assert "insufficient_scope" in denied_resp.headers.get("WWW-Authenticate", "")
        assert "tools:secret" in denied_resp.headers.get("WWW-Authenticate", "")
        assert b"sensitive" not in denied_resp.body
        assert tool_calls == 0

        allowed_headers = dict(base_headers)
        allowed_ctx: AgentContext | None
        if policy is not None:
            allowed_headers["Authorization"] = "Bearer full-token"
            allowed_ctx = None
        else:
            allowed_ctx = AgentContext(identity=CallerIdentity(user_id="alice", scopes=("tools:secret",)))

        allowed_resp = await handler.dispatch(
            "POST", "/mcp", allowed_headers, batch_body, allowed_ctx, adopt_context=False
        )
        assert allowed_resp.status == 200
        results = decode_json(allowed_resp.body)
        assert isinstance(results, list)
        by_id = {entry["id"]: entry for entry in results}
        assert by_id[2]["result"]["content"][0]["text"] == "sensitive"
        assert tool_calls == 1
    finally:
        await core.aclose()


async def test_mcp_http_handler_translates_batch_permission_scope_error_to_step_up() -> None:
    """A runtime Missing required scopes error inside a 2025-03-26 batch translates to HTTP 403 step-up."""
    core = MCPCore()

    def _dynamic_scope_guard(context: AgentContext) -> bool:
        if "tools:elevated" not in context.identity.scopes:
            raise PermissionDeniedError("Missing required scopes: ['tools:elevated']")
        return True

    @tool(name="elevated", guards=(_dynamic_scope_guard,))
    def elevated() -> str:
        return "top-secret"

    core.registry.register_tool(elevated)
    handler = MCPHttpHandler(core)
    try:
        headers = {
            "Accept": "application/json, text/event-stream",
            "Content-Type": "application/json",
            "MCP-Protocol-Version": "2025-03-26",
        }
        batch_body = encode_json_bytes(
            [
                {"jsonrpc": "2.0", "id": 1, "method": "ping"},
                {"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "elevated", "arguments": {}}},
            ]
        )
        ctx = AgentContext(identity=CallerIdentity(user_id="alice", scopes=()))
        resp = await handler.dispatch("POST", "/mcp", headers, batch_body, ctx, adopt_context=False)
        assert resp.status == 403
        assert "insufficient_scope" in resp.headers.get("WWW-Authenticate", "")
        assert "tools:elevated" in resp.headers.get("WWW-Authenticate", "")
        assert b"top-secret" not in resp.body
    finally:
        await core.aclose()


class _MultiItemsHeaders(Mapping[str, str]):
    """Minimal Mapping exposing duplicate headers via ``multi_items()``."""

    def __init__(self, pairs: list[tuple[str, str]]) -> None:
        self._pairs = pairs
        self._dict = dict(pairs)

    def __getitem__(self, key: str) -> str:
        return self._dict[key]

    def __iter__(self) -> Iterator[str]:
        return iter(self._dict)

    def __len__(self) -> int:
        return len(self._dict)

    def multi_items(self) -> list[tuple[str, str]]:
        return list(self._pairs)


class _DuplicateItemsHeaders:
    """Minimal header bag exposing duplicate pairs via ``items()`` without ``multi_items()``."""

    def __init__(self, pairs: list[tuple[str, str]]) -> None:
        self._pairs = pairs

    def items(self) -> list[tuple[str, str]]:
        return list(self._pairs)


@pytest.mark.parametrize(
    "surface",
    [
        "dispatch",
        "asgi",
        "starlette",
        "starlette_multi_items",
        "flask_view_multi_items",
        "flask_view_items",
        "wsgi_environ",
        "wsgi_dict_comma_host",
        "mount_post",
        "mount_options",
    ],
)
async def test_mcp_duplicate_host_with_default_allowed_hosts_returns_403_and_never_skips_auth(
    surface: str,
) -> None:
    """Duplicate Host headers with allowed_hosts=() return 403 immediately across all MCP HTTP surfaces."""
    bindings = _build_test_bindings()
    bindings = MCPBindingsConfig(
        server_card=bindings.server_card,
        authorization=bindings.authorization,
        tool_scopes={"secret": ("tools:secret",)},
    )
    core = MCPCore(
        config=MCPConfig(
            server_name="example.test/bound-mcp",
            server_version="1.0.0",
            allowed_hosts=(),
        )
    )
    tool_calls = 0

    @tool(name="secret")
    def secret() -> str:
        nonlocal tool_calls
        tool_calls += 1
        return "sensitive"

    core.registry.register_tool(secret)
    body = encode_json_bytes(
        {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "secret", "arguments": {}}}
    )
    raw_pairs: list[tuple[bytes, bytes]] = [
        (b"host", b"good.example.test"),
        (b"host", b"evil.example.test"),
        (b"content-type", b"application/json"),
        (b"accept", b"application/json, text/event-stream"),
        (b"mcp-protocol-version", b"2025-11-25"),
    ]

    try:
        if surface == "dispatch":
            handler = MCPHttpHandler(core, bindings=bindings)
            headers = LoweredHeaders.from_pairs(
                [(k.decode("latin-1"), v.decode("latin-1")) for k, v in raw_pairs],
                lowered=True,
            )
            resp = await handler.dispatch("POST", "/mcp", headers, body, None, adopt_context=False)
            status, payload = resp.status, resp.body
        elif surface == "asgi":
            asgi_app = AsgiMCPApp(core, bindings=bindings)
            scope: dict[str, Any] = {"type": "http", "method": "POST", "path": "/mcp", "headers": raw_pairs}

            async def _receive_asgi() -> dict[str, Any]:
                return {"type": "http.request", "body": body, "more_body": False}

            sent: list[dict[str, Any]] = []

            async def _send_asgi(message: dict[str, Any]) -> None:
                sent.append(message)

            await asgi_app(scope, _receive_asgi, _send_asgi)
            status = sent[0]["status"]
            payload = b"".join(msg.get("body", b"") for msg in sent if msg.get("type") == "http.response.body")
        elif surface == "starlette":
            asgi_app = AsgiMCPApp(core, bindings=bindings)
            scope = {"type": "http", "method": "POST", "path": "/mcp", "headers": raw_pairs}

            async def _receive_starlette() -> dict[str, Any]:
                return {"type": "http.request", "body": body, "more_body": False}

            st_resp = await asgi_app.handle_starlette_request(StarletteRequest(scope, _receive_starlette))
            status, payload = st_resp.status_code, bytes(st_resp.body)
        elif surface == "starlette_multi_items":
            asgi_app = AsgiMCPApp(core, bindings=bindings)
            str_pairs = [(k.decode("latin-1"), v.decode("latin-1")) for k, v in raw_pairs]

            async def _fake_body() -> bytes:
                return body

            fake_starlette_req = SimpleNamespace(
                method="POST",
                url=SimpleNamespace(path="/mcp"),
                scope={},
                headers=_MultiItemsHeaders(str_pairs),
                body=_fake_body,
            )
            st_resp = await asgi_app.handle_starlette_request(fake_starlette_req)
            status, payload = st_resp.status_code, bytes(st_resp.body)
        elif surface in ("flask_view_multi_items", "flask_view_items"):
            wsgi_app = WsgiMCPApp(core, bindings=bindings)
            str_pairs = [(k.decode("latin-1"), v.decode("latin-1")) for k, v in raw_pairs]
            fake_headers: Any = (
                _MultiItemsHeaders(str_pairs)
                if surface == "flask_view_multi_items"
                else _DuplicateItemsHeaders(str_pairs)
            )
            fake_flask_req = SimpleNamespace(
                method="POST",
                path="/mcp",
                headers=fake_headers,
                body=body,
            )
            flask_res = await run_sync(lambda: wsgi_app.handle_flask_view(fake_flask_req))
            assert isinstance(flask_res, tuple)
            flask_payload, flask_status, _flask_hdrs = flask_res
            assert isinstance(flask_payload, bytes)
            status, payload = int(flask_status), flask_payload
        elif surface == "wsgi_environ":
            wsgi_app = WsgiMCPApp(core, bindings=bindings)
            environ = WsgiEnviron.from_parts(
                method="POST",
                path="/mcp",
                headers=raw_pairs,
                body=body,
            )
            captured: dict[str, Any] = {}

            def _start(status_line: str, _hdrs: list[tuple[str, str]]) -> None:
                captured["status"] = int(status_line.split(" ", 1)[0])

            payload = b"".join(await run_sync(lambda: list(wsgi_app(environ, _start))))
            status = captured["status"]
        elif surface == "wsgi_dict_comma_host":
            wsgi_app = WsgiMCPApp(core, bindings=bindings)
            dict_environ: dict[str, Any] = {
                "REQUEST_METHOD": "POST",
                "PATH_INFO": "/mcp",
                "CONTENT_TYPE": "application/json",
                "HTTP_HOST": "good.example.test, evil.example.test",
                "HTTP_ACCEPT": "application/json, text/event-stream",
                "HTTP_MCP_PROTOCOL_VERSION": "2025-11-25",
                "wsgi.input": io.BytesIO(body),
            }
            captured_dict: dict[str, Any] = {}

            def _start_dict(status_line: str, _hdrs: list[tuple[str, str]]) -> None:
                captured_dict["status"] = int(status_line.split(" ", 1)[0])

            payload = b"".join(await run_sync(lambda: list(wsgi_app(dict_environ, _start_dict))))
            status = captured_dict["status"]
        else:
            app = Vertebra()
            handler = MCPHttpHandler(core, bindings=bindings)
            handler.mount(app)
            verb = "OPTIONS" if surface == "mount_options" else "POST"
            route_handler = next(r.handler for r in app._routes if r.method == verb and r.path == "/mcp")
            spec = compile_handler_spec(route_handler)
            native_req = NativeRequest.from_parts(
                verb,
                "/mcp",
                headers=[(k.decode("latin-1"), v.decode("latin-1")) for k, v in raw_pairs],
                body=b"" if verb == "OPTIONS" else body,
            )
            mounted_status, _mounted_headers, mounted_payload = await spec.invoker(native_req)
            status = int(mounted_status)
            assert isinstance(mounted_payload, bytes)
            payload = mounted_payload

        assert status == 403
        assert payload == b"Host not allowed"
        assert tool_calls == 0
    finally:
        await core.aclose()


def _sign_iap_assertion(audience: str, *, origin: str = "https://svc.example.com") -> tuple[IapIdentitySource, str]:
    key = ec.generate_private_key(ec.SECP256R1())
    public_jwk = json.loads(ECAlgorithm.to_jwk(key.public_key()))
    public_jwk["kid"] = "iap-route-1"
    now = int(time.time())
    token = jwt.encode(
        {
            "iss": IAP_ISSUER,
            "aud": audience,
            "sub": "accounts.google.com:77",
            "email": "team@example.com",
            "iat": now - 10,
            "exp": now + 300,
        },
        key,
        algorithm="ES256",
        headers={"kid": "iap-route-1"},
    )
    source = IapIdentitySource(
        audience=RequestPathAudience(origin),
        jwks={"keys": [public_jwk]},
    )
    return source, token


async def _call_asgi_mcp(app: AsgiMCPApp, scope: dict[str, Any], body: bytes) -> dict[str, Any]:
    messages: list[dict[str, Any]] = []
    sent_body = False

    async def receive() -> dict[str, Any]:
        nonlocal sent_body
        if sent_body:
            return {"type": "http.disconnect"}
        sent_body = True
        return {"type": "http.request", "body": body, "more_body": False}

    async def send(message: dict[str, Any]) -> None:
        messages.append(message)

    await app(scope, receive, send)
    payload = b"".join(msg.get("body", b"") for msg in messages if msg.get("type") == "http.response.body")
    return cast("dict[str, Any]", decode_json(payload))


@pytest.mark.parametrize(
    "surface",
    [
        "native_handler",
        "asgi_raw_path",
        "asgi_empty_raw_path",
        "starlette_raw_path",
        "starlette_empty_raw_path",
        "wsgi_raw_uri",
        "wsgi_script_path_info",
        "flask_environ",
        "flask_request_obj",
        "wsgi_native_request",
    ],
)
@pytest.mark.parametrize("matching_audience", [True, False])
async def test_mcp_routes_forward_raw_path_for_iap_request_path_audience(
    surface: str,
    matching_audience: bool,
) -> None:
    """Native, ASGI, Starlette, WSGI, and Flask MCP mounts forward wire raw_path to RequestPathAudience."""
    expected_path = "/sub/mcp" if surface == "wsgi_script_path_info" else "/mcp"
    audience = f"https://svc.example.com{expected_path}" if matching_audience else "https://svc.example.com/other"
    iap_source, token = _sign_iap_assertion(audience)
    core = MCPCore(config=MCPConfig(trust_proxy_identity=True, identity_source=iap_source))

    @tool(name="whoami")
    def whoami(context: AgentContext) -> str:
        return f"{context.identity.user_id}|{context.identity.auth_scheme}"

    core.registry.register_tool(whoami)
    body = encode_json_bytes({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "whoami"}})
    req_headers = {
        IAP_ASSERTION_HEADER: token,
        "content-type": "application/json",
        "mcp-protocol-version": "2025-11-25",
    }
    asgi_headers = [(k.encode("latin-1"), v.encode("latin-1")) for k, v in req_headers.items()]
    expected_identity = "accounts.google.com:77|iap" if matching_audience else "None|anonymous"
    try:
        if surface == "native_handler":
            handler = MCPHttpHandler(core)
            scope: dict[str, Any] = {
                "type": "http",
                "method": "POST",
                "path": expected_path,
                "raw_path": expected_path.encode("ascii"),
                "headers": asgi_headers,
                "client": ("10.0.0.1", 1234),
            }
            ctx = await handler.request_context(scope, req_headers, iap_source)
            resp = await handler.dispatch("POST", expected_path, req_headers, body, ctx)
            decoded = cast("dict[str, Any]", decode_json(resp.body))
        elif surface in ("asgi_raw_path", "asgi_empty_raw_path"):
            asgi_app = AsgiMCPApp(core)
            scope = {
                "type": "http",
                "method": "POST",
                "path": expected_path,
                "raw_path": b"" if surface == "asgi_empty_raw_path" else expected_path.encode("ascii"),
                "headers": asgi_headers,
                "client": ("10.0.0.1", 1234),
            }
            decoded = await _call_asgi_mcp(asgi_app, scope, body)
        elif surface in ("starlette_raw_path", "starlette_empty_raw_path"):
            asgi_app = AsgiMCPApp(core)
            scope = {
                "type": "http",
                "method": "POST",
                "path": expected_path,
                "raw_path": b"" if surface == "starlette_empty_raw_path" else expected_path.encode("ascii"),
                "headers": asgi_headers,
                "client": ("10.0.0.1", 1234),
                "scheme": "https",
                "server": ("svc.example.com", 443),
                "query_string": b"",
            }
            sent_body = False

            async def receive() -> dict[str, Any]:
                nonlocal sent_body
                if sent_body:
                    return {"type": "http.disconnect"}
                sent_body = True
                return {"type": "http.request", "body": body, "more_body": False}

            st_resp = await asgi_app.handle_starlette_request(StarletteRequest(scope, receive))
            decoded = cast("dict[str, Any]", decode_json(bytes(st_resp.body)))
        elif surface in ("wsgi_raw_uri", "wsgi_script_path_info"):
            wsgi_app = WsgiMCPApp(core)
            environ: dict[str, Any] = {
                "REQUEST_METHOD": "POST",
                "CONTENT_TYPE": "application/json",
                "HTTP_MCP_PROTOCOL_VERSION": "2025-11-25",
                "REMOTE_ADDR": "10.0.0.1",
                "wsgi.input": io.BytesIO(body),
                f"HTTP_{IAP_ASSERTION_HEADER.upper().replace('-', '_')}": token,
            }
            if surface == "wsgi_raw_uri":
                environ["PATH_INFO"] = "/ignored"
                environ["RAW_URI"] = f"{expected_path}?ignored=1"
            else:
                environ["SCRIPT_NAME"] = "/sub"
                environ["PATH_INFO"] = "/mcp"
            chunks = await run_sync(lambda: list(wsgi_app(environ, lambda *_: None)))
            decoded = cast("dict[str, Any]", decode_json(b"".join(chunks)))
        elif surface == "flask_environ":
            wsgi_app = WsgiMCPApp(core)
            flask_app = Flask(__name__)

            def _flask_call() -> bytes:
                with flask_app.test_request_context(
                    expected_path,
                    method="POST",
                    data=body,
                    headers=req_headers,
                ):
                    result = wsgi_app.handle_flask_view()
                    assert isinstance(result, tuple)
                    return bytes(result[0])

            decoded = cast("dict[str, Any]", decode_json(await run_sync(_flask_call)))
        elif surface == "flask_request_obj":
            wsgi_app = WsgiMCPApp(core)
            fake_request = SimpleNamespace(
                method="POST",
                path=expected_path,
                raw_path=expected_path.encode("ascii"),
                headers=req_headers,
                body=body,
            )
            result = await run_sync(lambda: wsgi_app.handle_flask_view(fake_request))
            assert isinstance(result, tuple)
            decoded = cast("dict[str, Any]", decode_json(bytes(result[0])))
        else:
            native_req = NativeRequest.from_parts(
                "POST",
                expected_path,
                body=body,
                headers=list(req_headers.items()),
            )
            native_resp = await run_sync(lambda: WsgiMCPApp(core).handle_vertebra_request(native_req))
            decoded = cast("dict[str, Any]", decode_json(bytes(native_resp.body)))

        assert decoded["result"]["content"][0]["text"] == expected_identity
    finally:
        await core.aclose()


@pytest.mark.parametrize("surface", ["asgi", "starlette"])
async def test_asgi_mcp_awaits_async_identity_source_with_raw_path(surface: str) -> None:
    """AsgiMCPApp and handle_starlette_request await async identity sources and pass raw_path."""
    seen: list[IdentityRequest] = []

    class _AsyncSource:
        async def resolve_async(self, request: IdentityRequest) -> CallerIdentity | None:
            seen.append(request)
            await asyncio.sleep(0)
            return CallerIdentity(user_id=f"async:{request.raw_path}", auth_scheme="jwt")

        def resolve(self, request: IdentityRequest) -> CallerIdentity | None:
            raise AssertionError("ASGI path must use resolve_async")

    core = MCPCore(config=MCPConfig(trust_proxy_identity=True, identity_source=_AsyncSource()))

    @tool(name="whoami")
    def whoami(context: AgentContext) -> str:
        return f"{context.identity.user_id}|{context.identity.auth_scheme}"

    core.registry.register_tool(whoami)
    asgi_app = AsgiMCPApp(core)
    body = encode_json_bytes({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "whoami"}})
    scope: dict[str, Any] = {
        "type": "http",
        "method": "POST",
        "path": "/mcp/a b",
        "raw_path": b"/mcp/a%20b",
        "headers": [
            (b"content-type", b"application/json"),
            (b"mcp-protocol-version", b"2025-11-25"),
        ],
        "client": ("10.0.0.2", 4321),
        "scheme": "https",
        "server": ("svc.example.com", 443),
        "query_string": b"",
    }
    try:
        if surface == "asgi":
            decoded = await _call_asgi_mcp(asgi_app, scope, body)
        else:
            sent_body = False

            async def receive() -> dict[str, Any]:
                nonlocal sent_body
                if sent_body:
                    return {"type": "http.disconnect"}
                sent_body = True
                return {"type": "http.request", "body": body, "more_body": False}

            st_resp = await asgi_app.handle_starlette_request(StarletteRequest(scope, receive))
            decoded = cast("dict[str, Any]", decode_json(bytes(st_resp.body)))

        assert len(seen) == 1
        assert seen[0].raw_path == "/mcp/a%20b"
        assert decoded["result"]["content"][0]["text"] == "async:/mcp/a%20b|jwt"
    finally:
        await core.aclose()


@pytest.mark.parametrize(
    ("token_audience", "expect_authenticated"),
    [
        ("https://svc.example.com/mcp/a%20b", True),
        ("https://svc.example.com/mcp/a b", False),
    ],
)
async def test_asgi_mcp_preserves_percent_encoded_raw_path(
    token_audience: str,
    expect_authenticated: bool,
) -> None:
    """Percent-encoded raw_path bytes are forwarded verbatim without double-decoding."""
    iap_source, token = _sign_iap_assertion(token_audience)
    core = MCPCore(config=MCPConfig(trust_proxy_identity=True, identity_source=iap_source))

    @tool(name="whoami")
    def whoami(context: AgentContext) -> str:
        return f"{context.identity.user_id}|{context.identity.auth_scheme}"

    core.registry.register_tool(whoami)
    asgi_app = AsgiMCPApp(core)
    body = encode_json_bytes({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "whoami"}})
    scope: dict[str, Any] = {
        "type": "http",
        "method": "POST",
        "path": "/mcp/a b",
        "raw_path": b"/mcp/a%20b",
        "headers": [
            (b"content-type", b"application/json"),
            (b"mcp-protocol-version", b"2025-11-25"),
            (IAP_ASSERTION_HEADER.encode("latin-1"), token.encode("latin-1")),
        ],
        "client": ("10.0.0.3", 5555),
    }
    try:
        decoded = await _call_asgi_mcp(asgi_app, scope, body)
        expected = "accounts.google.com:77|iap" if expect_authenticated else "None|anonymous"
        assert decoded["result"]["content"][0]["text"] == expected
    finally:
        await core.aclose()


async def test_asgi_mcp_sse_disconnect_watcher_ignores_http_request_events() -> None:
    """MCP SSE disconnect watcher keeps waiting for http.disconnect after http.request frames."""
    core = MCPCore()
    asgi_app = AsgiMCPApp(core)
    disconnect_ready = asyncio.Event()
    stream_closed = asyncio.Event()

    async def _endless_stream() -> AsyncIterator[bytes]:
        try:
            yield b"data: hello\n\n"
            await asyncio.sleep(60)
        finally:
            stream_closed.set()

    raw_events: list[dict[str, Any]] = [
        {"type": "http.request", "body": b"", "more_body": False},
        {"type": "http.disconnect"},
    ]
    events = iter(raw_events)

    async def _receive() -> dict[str, Any]:
        ev = next(events)
        if ev["type"] == "http.disconnect":
            await disconnect_ready.wait()
        return ev

    sent: list[dict[str, Any]] = []

    async def _send(msg: dict[str, Any]) -> None:
        sent.append(msg)
        if msg.get("type") == "http.response.body" and msg.get("body") == b"data: hello\n\n":
            disconnect_ready.set()

    try:
        await asyncio.wait_for(
            asgi_app._send_streaming_response(
                200, [(b"content-type", b"text/event-stream")], _endless_stream(), _receive, _send
            ),
            timeout=2.0,
        )
        assert stream_closed.is_set()
        assert any(m.get("body") == b"data: hello\n\n" for m in sent)
    finally:
        await core.aclose()


@pytest.mark.parametrize(
    ("public_url", "expected_match"),
    [
        ("https://[::invalid/mcp", "absolute HTTP URLs"),
        ("https://user:pass@mcp.example.test/mcp", "absolute HTTP URLs"),
        ("https://mcp.example.test/mcp?x=1", "absolute HTTP URLs"),
        ("https://mcp.example.test/mcp#frag", "absolute HTTP URLs"),
        ("https://mcp.example.test:0/mcp", "valid port"),
        ("https://mcp.example.test:99999/mcp", "valid port"),
        ("https://mcp.example.test:abc/mcp", "valid port"),
    ],
    ids=["malformed-ipv6", "userinfo", "query", "fragment", "port-zero", "port-overflow", "port-non-numeric"],
)
def test_mcp_server_card_rejects_invalid_public_urls(public_url: str, expected_match: str) -> None:
    """MCPServerCard rejects malformed IPv6, credentials, queries, fragments, and invalid ports."""
    with pytest.raises(ValueError, match=expected_match):
        MCPServerCard(
            name="example.test/bound-mcp",
            version="1.0.0",
            description="Test MCP server",
            public_url=public_url,
        )


@pytest.mark.parametrize("mode", ["content_length", "streaming_overflow"])
async def test_asgi_mcp_app_rejects_oversized_body_with_413(mode: str) -> None:
    """AsgiMCPApp returns 413 without dispatching when Content-Length or streamed bytes exceed max_body_bytes."""
    core = MCPCore()
    asgi_app = AsgiMCPApp(core, max_body_bytes=16)
    receive_calls = 0

    async def _receive() -> dict[str, Any]:
        nonlocal receive_calls
        receive_calls += 1
        if receive_calls == 1:
            return {"type": "http.request", "body": b"x" * 10, "more_body": True}
        return {"type": "http.request", "body": b"y" * 10, "more_body": True}

    sent: list[dict[str, Any]] = []

    async def _send(message: dict[str, Any]) -> None:
        sent.append(message)

    headers = [(b"content-type", b"application/json")]
    if mode == "content_length":
        headers.append((b"content-length", b"17"))

    try:
        await asgi_app({"type": "http", "method": "POST", "path": "/mcp", "headers": headers}, _receive, _send)
        assert sent[0]["status"] == 413
        assert sent[1]["body"] == b"Payload Too Large"
        if mode == "content_length":
            assert receive_calls == 0
        else:
            assert receive_calls == 2
    finally:
        await core.aclose()


@pytest.mark.parametrize("mode", ["content_length", "unbounded_input"])
def test_wsgi_mcp_app_rejects_oversized_body_with_413(mode: str) -> None:
    """WsgiMCPApp returns 413 when CONTENT_LENGTH or wsgi.input bytes exceed max_body_bytes."""
    core = MCPCore()
    wsgi_app = WsgiMCPApp(core, max_body_bytes=16)
    captured: list[tuple[str, list[tuple[str, str]]]] = []
    read_sizes: list[int | None] = []

    class _TrackingInput:
        def __init__(self, data: bytes) -> None:
            self._buf = io.BytesIO(data)

        def read(self, size: int | None = None) -> bytes:
            read_sizes.append(size)
            return self._buf.read(size)

    def _start_response(status: str, headers: list[tuple[str, str]]) -> None:
        captured.append((status, headers))

    environ: dict[str, Any] = {
        "REQUEST_METHOD": "POST",
        "PATH_INFO": "/mcp",
        "CONTENT_TYPE": "application/json",
        "wsgi.input": _TrackingInput(b"z" * 32),
    }
    if mode == "content_length":
        environ["CONTENT_LENGTH"] = "17"

    chunks = list(wsgi_app(environ, _start_response))
    assert captured[0][0].startswith("413 ")
    assert chunks == [b"Payload Too Large"]
    if mode == "content_length":
        assert read_sizes == []
    else:
        assert read_sizes == [17]


def test_mcp_routes_import_leaves_a2a_and_mcp_client_http_unloaded() -> None:
    """Importing vertebra.agent.mcp.routes does not eagerly import a2a or mcp.client.http."""
    script = (
        "import sys, vertebra.agent.mcp.routes as r; "
        "assert 'vertebra.agent.a2a' not in sys.modules; "
        "assert 'vertebra.agent.mcp.client.http' not in sys.modules; "
        "assert callable(r.decode_mcp_header_value)"
    )
    completed = subprocess.run([sys.executable, "-c", script], check=False, capture_output=True, text=True)
    assert completed.returncode == 0, completed.stderr + completed.stdout
