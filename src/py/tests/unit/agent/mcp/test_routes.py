"""Unit tests for MCP HTTP/ASGI/WSGI/framework route adapters, identity propagation, and streaming."""

import io
from collections.abc import AsyncGenerator, AsyncIterator, Iterable
from types import SimpleNamespace
from typing import Any, cast

import anyio
import pytest
from django.conf import settings as django_settings
from django.http import StreamingHttpResponse
from flask import Flask
from litestar import Litestar
from litestar.response import Stream as LitestarStream
from litestar.routes import HTTPRoute
from litestar.testing import create_test_client
from starlette.requests import Request as StarletteRequest
from starlette.responses import StreamingResponse

import vertebra.agent.mcp.service as mcp_service_mod
from tests.unit.agent._sse import generator_stream
from tests.unit.agent.mcp._doubles import (
    _init_session,
    _stateless_request,
)
from vertebra._vertebra import Request as NativeRequest
from vertebra.agent.core.context import (
    AgentContext,
    CallerIdentity,
)
from vertebra.agent.core.guards import (
    RequireRoles,
)
from vertebra.agent.core.identity import CallableIdentitySource, MtlsIdentitySource
from vertebra.agent.core.schema import tool
from vertebra.agent.core.sse import SseByteStream, SseFrame
from vertebra.agent.core.sse_hub import HubStreamBroker
from vertebra.agent.mcp import (
    MCPConfig,
    MCPCore,
    MCPHttpRequest,
    MCPHttpResponse,
    ToolRegistry,
)
from vertebra.agent.mcp.routes import AsgiMCPApp, WsgiMCPApp
from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig
from vertebra.extensions.django.mcp import attach_mcp_routes as attach_django_mcp
from vertebra.extensions.django.mcp import dispatch_mcp_request as dispatch_django_mcp
from vertebra.framework import Vertebra
from vertebra.server._handler_spec import compile_handler_spec
from vertebra.utils.module_loader import MissingDependencyError
from vertebra.utils.serializers import decode_json, encode_json_bytes


@pytest.mark.anyio
@pytest.mark.parametrize("surface", ["asgi", "starlette"])
@pytest.mark.parametrize(
    "identity_case,expected",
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
        list_headers, list_body = _stateless_request("tools/list")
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
        call_headers, call_body = _stateless_request("tools/call", params={"name": "whoami"}, request_id=2)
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


@pytest.mark.anyio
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
    app = getattr(registry, "_mcp_app", None)
    assert isinstance(app, WsgiMCPApp)
    app.core.mark_native_mount()
    assert not isinstance(app.core.stream_broker, HubStreamBroker)


@pytest.mark.anyio
async def test_mcp_adapters_stream_incrementally_and_close_on_disconnect() -> None:
    """ASGI, Starlette, WSGI, Flask, Django, native Vertebra, and Litestar stream chunks and close streams."""
    if not django_settings.configured:
        django_settings.configure()

    core = MCPCore(config=MCPConfig(sse_heartbeat_seconds=5.0))
    sid = await _init_session(core)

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
    disconnect_gate = anyio.Event()
    sent_events: list[dict[str, Any]] = []
    first_chunk_received = anyio.Event()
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

    async with anyio.create_task_group() as tg:
        tg.start_soon(
            asgi_app,
            {"type": "http", "method": "GET", "path": "/mcp", "headers": [(b"accept", b"text/event-stream")]},
            _asgi_receive,
            _asgi_send,
        )
        await anyio.sleep(0)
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
    chunk = await anyio.to_thread.run_sync(next, iter(wsgi_iter))
    assert b"wsgi-chunk" in chunk
    assert wsgi_meta["status"].startswith("200")
    await anyio.to_thread.run_sync(cast("Any", wsgi_iter).close)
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
    flask_chunk = await anyio.to_thread.run_sync(next, iter(flask_iter))
    assert isinstance(flask_chunk, bytes) and b"flask-chunk" in flask_chunk
    await anyio.to_thread.run_sync(cast("Any", flask_iter).close)
    assert flask_closed[0] is True

    django_reg = ToolRegistry()
    django_core = MCPCore(config=MCPConfig(server_name="dj-sse"), registry=django_reg)
    dj_sid = await _init_session(django_core)
    cast("Any", django_reg)._mcp_app = WsgiMCPApp(django_core)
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
    dj_chunk = await anyio.to_thread.run_sync(lambda: next(dj_iter))
    assert b"dj-chunk" in dj_chunk
    dj_resp.close()
    assert django_stream_closed[0] is True

    native_plugin = AgentPlugin(AgentPluginConfig(mcp=MCPConfig(server_name="native-sse")))
    native_app = Vertebra()
    native_plugin.mount_native(native_app)
    native_routes = {(r.method.upper(), r.path): r.handler for r in native_app.routes}
    assert {("POST", "/mcp"), ("GET", "/mcp"), ("DELETE", "/mcp"), ("OPTIONS", "/mcp")}.issubset(native_routes)

    assert native_plugin.mcp_service is not None
    native_sid = await _init_session(native_plugin.mcp_service)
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
    ls_sid = await _init_session(ls_service)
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
