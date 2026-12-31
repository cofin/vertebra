"""Shared HTTP, server, agent, MCP, A2A, SSE, and security test doubles."""

import asyncio
import contextlib
import inspect
import ssl
import threading
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, HTTPServer, ThreadingHTTPServer
from typing import Any, cast

import jwt as pyjwt
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa
from jwt.algorithms import RSAAlgorithm

from vertebra._vertebra import Request, Response
from vertebra._vertebra._testing import TestResponseSink as NativeSink
from vertebra.agent import AgentContext, AgentMessage, ModelDelta, Tool
from vertebra.agent.a2a.models import AgentCard, AgentInterface, AgentSkill, Message, TextPart
from vertebra.agent.core.context import CallerIdentity
from vertebra.agent.core.schema import tool
from vertebra.agent.mcp import MCPCore, MCPHttpRequest, MCPHttpResponse
from vertebra.agent.mcp.client import MCP_NAME_FIELDS
from vertebra.agent.mcp.models import MCP_PROTOCOL_VERSION
from vertebra.agent.mcp.protocol import MCP_HTTP_ACCEPT, stateless_request_meta
from vertebra.agent.plugin import AgentPlugin
from vertebra.agent.runtime import ModelProvider
from vertebra.cache import AsyncCacheStore
from vertebra.framework import Vertebra
from vertebra.server.dispatch.batch import BatchDispatchPlan, dispatch_batch
from vertebra.server.dispatch.exceptions import ExceptionDispatchContext
from vertebra.server.dispatch.handlers import compile_handler_spec
from vertebra.server.loops import EventLoopPool
from vertebra.server.routing.paths import RouterTable
from vertebra.utils.concurrency import checkpoint
from vertebra.utils.serializers import decode_json, encode_json_bytes

__all__ = (
    "CSRF_SECRET",
    "JWT_CLAIMS",
    "JWT_FORGING_SECRET",
    "JWT_ISSUER",
    "JWT_SECRET",
    "AsgiWebSocketPeer",
    "CountingCacheStore",
    "DummyMockModel",
    "NativeRoutes",
    "YieldingCacheStore",
    "a2a_caller",
    "a2a_message",
    "await_tls_peer_close",
    "clear_ambient_cloud_env",
    "cleared_cookie_names",
    "dispatch_collect",
    "drain_stream",
    "forbid_signature_calls",
    "hs256_token",
    "init_mcp_session",
    "make_request",
    "post_mcp",
    "registry_tool",
    "rpc_payload",
    "rsa_key_pair",
    "run_threads",
    "sample_a2a_card",
    "serve_http_loopback",
    "stateless_mcp_json",
    "stateless_mcp_request",
    "status_route",
    "take_stream",
)

JWT_SECRET = "super-secret-hmac-key-32-bytes-minimum"
JWT_FORGING_SECRET = "wrong-secret-hmac-key-32-bytes-minimum"
JWT_ISSUER = "https://auth.example.test"
JWT_CLAIMS: dict[str, Any] = {"sub": "alice", "iss": JWT_ISSUER, "aud": "orders-api"}
CSRF_SECRET = "csrf-secret-hmac-key-32-bytes-minimum"


def make_request(
    handler_id: int = 1,
    request_id: int = 1,
    method: str = "GET",
    path: str = "/test",
    body: bytes | None = None,
    headers: dict[str, str] | None = None,
    query: str | None = None,
) -> Request:
    """Build a native ``Request`` via ``Request.from_parts`` for dispatch and worker tests."""
    full_path = f"{path}?{query}" if query else path
    header_pairs = list(headers.items()) if headers else None
    return Request.from_parts(
        method,
        full_path,
        body=body,
        request_id=request_id,
        handler_id=handler_id,
        headers=header_pairs,
    )


def dispatch_collect(
    plan: BatchDispatchPlan,
    mounts: list[tuple[str, Any, str]] | None = None,
    *,
    pool: EventLoopPool | None = None,
    executor: ThreadPoolExecutor | None = None,
    exception_context: ExceptionDispatchContext | None = None,
) -> list[Response]:
    """Dispatch a plan asynchronously and wait for every expected response through the native submitter."""
    expected = (
        len(plan.sync_native)
        + len(plan.sync_thread)
        + len(plan.async_native)
        + sum(len(entries) for entries in plan.mounts.values())
        + len(plan.discovery)
        + len(plan.unmatched)
    )
    needs_pool = bool(plan.async_native) or any(
        proto == "rsgi" for prefix, _adapter, proto in (mounts or ()) if prefix in plan.mounts
    )
    owned_pool = EventLoopPool(size=1) if (pool is None and needs_pool) else None
    active_pool = pool if pool is not None else owned_pool
    try:
        with NativeSink() as collector:
            dispatch_batch(plan, mounts or [], active_pool, executor=executor, exception_context=exception_context)
            return collector.wait_for(expected) if expected else []
    finally:
        if owned_pool is not None:
            owned_pool.stop()


class AsgiWebSocketPeer:
    """Queue-backed client side of one ASGI WebSocket session, positioned before ``websocket.connect``."""

    def __init__(
        self,
        path: str = "/",
        *,
        root_path: str = "",
        query: bytes = b"",
        headers: Sequence[tuple[str, str]] = (),
        subprotocols: Sequence[str] = (),
        http_response: bool = True,
        scheme: str = "ws",
        client: tuple[str, int] = ("127.0.0.1", 50000),
    ) -> None:
        self.inbound: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self.sent: list[dict[str, Any]] = []
        self._sent_event = asyncio.Event()
        self.scope: dict[str, Any] = {
            "type": "websocket",
            "asgi": {"version": "3.0", "spec_version": "2.4"},
            "http_version": "1.1",
            "scheme": scheme,
            "path": path,
            "raw_path": path.encode("latin-1"),
            "root_path": root_path,
            "query_string": query,
            "headers": [(name.lower().encode("latin-1"), value.encode("latin-1")) for name, value in headers],
            "client": client,
            "server": ("app.test", 80),
            "subprotocols": list(subprotocols),
            "state": {},
            "extensions": {"websocket.http.response": {}} if http_response else {},
        }
        self.inbound.put_nowait({"type": "websocket.connect"})

    async def receive(self) -> dict[str, Any]:
        """Return the next client event."""
        return await self.inbound.get()

    async def send(self, message: dict[str, Any]) -> None:
        """Record one server event."""
        self.sent.append(message)
        self._sent_event.set()

    def push_text(self, text: str) -> None:
        """Queue one client text message."""
        self.inbound.put_nowait({"type": "websocket.receive", "text": text})

    def disconnect(self, code: int = 1000) -> None:
        """Queue a client disconnect."""
        self.inbound.put_nowait({"type": "websocket.disconnect", "code": code, "reason": ""})

    async def run(self, app: Callable[..., Awaitable[None]]) -> None:
        """Run ``app`` until it returns."""
        await asyncio.wait_for(app(self.scope, self.receive, self.send), timeout=5)

    async def wait_for(self, event_type: str) -> dict[str, Any]:
        """Wait until the server sends an event of ``event_type`` and return it."""
        while True:
            for message in self.sent:
                if message["type"] == event_type:
                    return message
            self._sent_event.clear()
            await asyncio.wait_for(self._sent_event.wait(), timeout=5)

    def types(self) -> list[str]:
        """Return the types of the recorded server events."""
        return [message["type"] for message in self.sent]


class DummyMockModel(ModelProvider):
    """Deterministic scriptable model provider for testing turns and streaming."""

    def __init__(self, responses: Sequence[ModelDelta | list[ModelDelta]]) -> None:
        self.responses: list[ModelDelta | list[ModelDelta]] = list(responses)
        self.call_count: int = 0

    async def stream_chat(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        system_instruction: str = "",
        *,
        context: AgentContext | None = None,
    ) -> AsyncIterator[ModelDelta]:
        """Yield scripted delta responses sequentially, clamping to the last item once exhausted."""
        if not self.responses:
            yield ModelDelta(event_type="delta", text="Default response")
            return

        idx = min(self.call_count, len(self.responses) - 1)
        self.call_count += 1
        item = self.responses[idx]

        if isinstance(item, list):
            for delta in item:
                yield delta
        else:
            yield item


class YieldingCacheStore(AsyncCacheStore):
    """Memory cache store that yields to the event loop before each call, as a remote backend does."""

    async def get(self, key: str) -> bytes | None:
        """Yield to the event loop and read ``key``."""
        await checkpoint()
        return await super().get(key)

    async def set(self, key: str, value: bytes, *, ttl: float | None = None) -> None:
        """Yield to the event loop and write ``key``."""
        await checkpoint()
        await super().set(key, value, ttl=ttl)

    async def add(self, key: str, value: bytes, *, ttl: float | None = None) -> bool:
        """Yield to the event loop and conditionally add ``key``."""
        await checkpoint()
        return await super().add(key, value, ttl=ttl)

    async def delete(self, key: str) -> bool:
        """Yield to the event loop and delete ``key``."""
        await checkpoint()
        return await super().delete(key)

    async def touch(self, key: str, *, ttl: float | None = None) -> bool:
        """Yield to the event loop and refresh the TTL of ``key``."""
        await checkpoint()
        return await super().touch(key, ttl=ttl)

    async def incr(self, key: str, delta: int = 1) -> int:
        """Yield to the event loop and increment ``key``."""
        await checkpoint()
        return await super().incr(key, delta)


class CountingCacheStore(AsyncCacheStore):
    """Memory cache store that records the name of each ``get``/``set``/``add``/``touch``/``incr`` call."""

    def __init__(self, url: str = "memory://", **kwargs: Any) -> None:
        super().__init__(url, **kwargs)
        self.calls: list[str] = []

    async def get(self, key: str) -> bytes | None:
        """Record a ``get`` call and delegate to the memory store."""
        self.calls.append("get")
        return await super().get(key)

    async def set(self, key: str, value: bytes, *, ttl: float | None = None) -> None:
        """Record a ``set`` call and delegate to the memory store."""
        self.calls.append("set")
        await super().set(key, value, ttl=ttl)

    async def add(self, key: str, value: bytes, *, ttl: float | None = None) -> bool:
        """Record an ``add`` call and delegate to the memory store."""
        self.calls.append("add")
        return await super().add(key, value, ttl=ttl)

    async def touch(self, key: str, *, ttl: float | None = None) -> bool:
        """Record a ``touch`` call and delegate to the memory store."""
        self.calls.append("touch")
        return await super().touch(key, ttl=ttl)

    async def incr(self, key: str, delta: int = 1) -> int:
        """Record an ``incr`` call and delegate to the memory store."""
        self.calls.append("incr")
        return await super().incr(key, delta)


def a2a_caller(name: str, tenant: str = "team") -> AgentContext:
    """Build a test caller with a verified tenant and principal."""
    return AgentContext(identity=CallerIdentity(user_id=name, tenant_id=tenant))


def a2a_message(
    message_id: str,
    text: str = "start",
    *,
    task_id: str | None = None,
    context_id: str | None = None,
) -> Message:
    """Build an incoming A2A message with optional task or context references."""
    return Message(
        message_id=message_id,
        role="user",
        parts=(TextPart(text=text),),
        task_id=task_id,
        context_id=context_id,
    )


def sample_a2a_card(route_path: str = "/a2a") -> AgentCard:
    """Build a sample A2A ``AgentCard`` bound to ``route_path``."""
    interface = AgentInterface(
        url=f"http://localhost:8000{route_path}",
        protocol_binding="JSONRPC",
        protocol_version="1.0",
    )
    skill = AgentSkill(
        id="summarize",
        name="Summarizer",
        description="Summarizes text into bullet points",
        tags=("nlp", "text"),
        examples=("Summarize the latest quarterly report",),
    )
    return AgentCard(
        name="test-agent",
        description="A2A test agent",
        version="1.0",
        supported_interfaces=(interface,),
        skills=(skill,),
    )


async def take_stream[T](stream: AsyncIterator[T], count: int) -> list[T]:
    """Read ``count`` items from a broker stream, failing instead of hanging."""
    async with asyncio.timeout(5):
        return [await anext(stream) for _ in range(count)]


def run_threads(target: Callable[[int], None], count: int) -> None:
    """Start ``count`` threads that call ``target(index)`` together and wait for all of them."""
    barrier = threading.Barrier(count)

    def run(index: int) -> None:
        barrier.wait(5)
        target(index)

    threads = [threading.Thread(target=run, args=(index,)) for index in range(count)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(30)


async def drain_stream(stream: AsyncIterator[bytes]) -> list[bytes]:
    """Read a broker byte stream until it ends, failing instead of hanging."""
    async with asyncio.timeout(5):
        return [chunk async for chunk in stream]


def stateless_mcp_request(
    method: str,
    *,
    params: dict[str, Any] | None = None,
    request_id: int | None = 1,
) -> tuple[dict[str, str], bytes]:
    """Build stateless MCP HTTP headers and encoded JSON-RPC request body."""
    fields = dict(params or {})
    fields["_meta"] = {**stateless_request_meta(), **fields.get("_meta", {})}
    headers = {"Accept": MCP_HTTP_ACCEPT, "MCP-Protocol-Version": MCP_PROTOCOL_VERSION, "Mcp-Method": method}
    name_field = MCP_NAME_FIELDS.get(method)
    if name_field is not None and isinstance(fields.get(name_field), str):
        headers["Mcp-Name"] = fields[name_field]
    frame: dict[str, Any] = {"jsonrpc": "2.0", "method": method, "params": fields}
    if request_id is not None:
        frame["id"] = request_id
    return headers, encode_json_bytes(frame)


async def post_mcp(
    core: MCPCore,
    body: bytes | dict[str, Any],
    *,
    headers: dict[str, str] | None = None,
    context: AgentContext | None = None,
) -> MCPHttpResponse:
    """Send a JSON-RPC POST request through ``MCPCore.handle`` with stateless header defaults."""
    supplied = headers or {}
    raw = body if isinstance(body, bytes) else encode_json_bytes(body)
    decoded = decode_json(raw)
    version = supplied.get("MCP-Protocol-Version", MCP_PROTOCOL_VERSION)
    if (
        version == MCP_PROTOCOL_VERSION
        and isinstance(decoded, dict)
        and decoded.get("method") != "notifications/initialized"
    ):
        defaults, raw = stateless_mcp_request(
            decoded["method"], params=decoded.get("params"), request_id=decoded.get("id")
        )
        supplied = {**defaults, **supplied}
    return await core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=supplied, body=raw, context=context))


async def rpc_payload(
    core: MCPCore,
    method: str,
    params: dict[str, Any] | None = None,
    *,
    context: AgentContext | None = None,
    request_id: int = 1,
) -> dict[str, Any]:
    """Encode a JSON-RPC frame, dispatch it through ``MCPCore.handle_payload``, and decode the reply."""
    frame: dict[str, Any] = {"jsonrpc": "2.0", "id": request_id, "method": method}
    if params is not None:
        frame["params"] = params
    raw = await core.handle_payload(encode_json_bytes(frame), context=context)
    assert raw is not None
    return cast("dict[str, Any]", decode_json(raw))


def registry_tool(name: str, description: str = "Tool") -> Any:
    """Create a minimal echo tool decorated with ``@tool`` for MCP registry tests."""

    def run(value: str = "") -> str:
        return value

    run.__name__ = name
    return tool(name=name, description=description)(run)


def forbid_signature_calls(monkeypatch: pytest.MonkeyPatch) -> None:
    """Patch ``inspect.signature`` to fail if called during request dispatch."""

    def refuse(*_: Any, **__: Any) -> Any:
        raise AssertionError("inspect.signature called on the request path")

    monkeypatch.setattr(inspect, "signature", refuse)


async def init_mcp_session(
    core: MCPCore,
    *,
    context: AgentContext | None = None,
    version: str = "2025-11-25",
    capabilities: dict[str, Any] | None = None,
) -> str:
    """Initialize an MCP session through ``MCPCore.handle`` and return its session identifier."""
    params: dict[str, Any] = {"protocolVersion": version}
    if capabilities is not None:
        params["capabilities"] = capabilities
    resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            context=context,
            body=encode_json_bytes({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": params}),
        )
    )
    assert resp.status == 200
    return resp.headers["Mcp-Session-Id"]


class NativeRoutes:
    """Dispatch the registered native handler with a real native ``Request``."""

    def __init__(self, plugin: AgentPlugin, *, app: Vertebra | None = None) -> None:
        if app is None:
            app = Vertebra()
            plugin.mount_native(app)
        self.app = app
        self.table = RouterTable()
        for entry in app.handler_index.values():
            self.table.add_route(entry.method, entry.path, app._handlers[entry.handler_id], handler_id=entry.handler_id)

    async def request(
        self,
        method: str,
        path: str,
        headers: dict[str, str] | list[tuple[str, str]] | None = None,
        body: bytes = b"",
    ) -> tuple[int, dict[str, str], bytes]:
        """Dispatch ``method`` and ``path`` against the native router table."""
        entry = self.table.match(method, path)
        if entry is None:
            return 404, {}, b""
        pairs = headers if isinstance(headers, list) else list((headers or {}).items())
        request = Request.from_parts(method, path, body, handler_id=entry.handler_id, headers=pairs)
        result = compile_handler_spec(entry.handler).invoker(request)
        if inspect.isawaitable(result):
            result = await result
        if isinstance(result, dict):
            return 200, {"content-type": "application/json"}, encode_json_bytes(result)
        status, response_headers, content = result
        assert isinstance(content, bytes)
        return status, {key.lower(): value for key, value in response_headers.items()}, content


def stateless_mcp_json(
    method: str,
    params: dict[str, Any] | None = None,
    /,
    **headers: str,
) -> tuple[dict[str, str], bytes]:
    """Build a stateless JSON-RPC request with JSON content type and optional header overrides."""
    base_headers, body = stateless_mcp_request(method, params=params)
    return {**base_headers, "Content-Type": "application/json", **headers}, body


def hs256_token(claims: dict[str, Any], secret: str = JWT_SECRET, *, exp_delta: int = 300) -> str:
    """Return an HS256 token carrying ``claims`` and an expiry ``exp_delta`` seconds from now."""
    return pyjwt.encode({**claims, "exp": int(time.time()) + exp_delta}, secret, algorithm="HS256")


def cleared_cookie_names(set_cookie_headers: list[str]) -> set[str]:
    """Return the cookie names that ``Set-Cookie`` headers expire with an empty value and ``Max-Age=0``."""
    return {
        name
        for name, _sep, rest in (header.partition("=") for header in set_cookie_headers)
        if rest.startswith(";") and "Max-Age=0" in rest
    }


def status_route(app: Vertebra, method: str, path: str) -> Any:
    """Register a route answering ``{"status": "ok"}`` and return its compiled handler spec."""

    def respond() -> dict[str, str]:
        return {"status": "ok"}

    register = app.post if method == "POST" else app.get
    register(path)(respond)
    for entry in app.handler_index.values():
        if entry.method == method and entry.path == path:
            return compile_handler_spec(app._handlers[entry.handler_id])
    msg = f"Registered handler not found for {method} {path}"
    raise LookupError(msg)


def rsa_key_pair(kid: str = "rsa-1") -> tuple[Any, dict[str, Any]]:
    """Generate a 2048-bit RSA private key and corresponding RS256 JWK dictionary."""
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    jwk = cast("dict[str, Any]", decode_json(RSAAlgorithm.to_jwk(private_key.public_key())))
    jwk.update(kid=kid, alg="RS256", use="sig")
    return private_key, jwk


_AMBIENT_CLOUD_ENV_KEYS: tuple[str, ...] = (
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "AWS_REGION",
    "AWS_DEFAULT_REGION",
    "AWS_PROFILE",
    "AWS_DEFAULT_PROFILE",
    "AWS_SHARED_CREDENTIALS_FILE",
    "AWS_CONFIG_FILE",
    "AWS_WEB_IDENTITY_TOKEN_FILE",
    "AWS_ROLE_ARN",
    "AWS_ROLE_SESSION_NAME",
    "AWS_ENDPOINT_URL_STS",
    "AWS_ENDPOINT_URL_SSO",
    "AWS_ENDPOINT_URL",
    "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
    "AWS_CONTAINER_CREDENTIALS_FULL_URI",
    "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
    "AWS_CONTAINER_AUTHORIZATION_TOKEN",
    "AWS_EC2_METADATA_DISABLED",
    "AWS_EC2_METADATA_SERVICE_ENDPOINT",
    "AWS_EC2_METADATA_SERVICE_ENDPOINT_MODE",
    "AZURE_TENANT_ID",
    "AZURE_CLIENT_ID",
    "AZURE_CLIENT_SECRET",
    "AZURE_FEDERATED_TOKEN_FILE",
    "AZURE_AUTHORITY_HOST",
    "IDENTITY_ENDPOINT",
    "IDENTITY_HEADER",
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "http_proxy",
    "https_proxy",
)


def clear_ambient_cloud_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Clear ambient AWS, Azure, and HTTP proxy variables for isolated credential-chain tests."""
    for env_key in _AMBIENT_CLOUD_ENV_KEYS:
        monkeypatch.delenv(env_key, raising=False)


def await_tls_peer_close(tls_conn: ssl.SSLSocket) -> None:
    """Read until the client closes its side of a TLS connection.

    Closing the server socket while the client is still sending its ``close_notify`` makes macOS
    answer with a TCP reset, which surfaces as ``ConnectionResetError`` from the client's
    ``StreamWriter.wait_closed()``. Draining to EOF keeps the shutdown orderly on every platform.

    Args:
        tls_conn: Server-side TLS socket that has finished writing its response.
    """
    tls_conn.settimeout(2.0)
    with contextlib.suppress(OSError):
        while tls_conn.recv(1024):
            pass


@contextlib.contextmanager
def serve_http_loopback(
    handler_cls: type[BaseHTTPRequestHandler],
    *,
    threaded: bool = True,
    poll_interval: float = 0.01,
) -> Iterator[tuple[HTTPServer, int, str]]:
    """Serve ``handler_cls`` on an ephemeral ``127.0.0.1`` port and yield ``(server, port, base_url)``."""
    server_cls: type[HTTPServer] = ThreadingHTTPServer if threaded else HTTPServer
    server = server_cls(("127.0.0.1", 0), handler_cls)
    port = server.server_port
    thread = threading.Thread(
        target=server.serve_forever,
        kwargs={"poll_interval": poll_interval},
        daemon=True,
    )
    thread.start()
    try:
        yield server, port, f"http://127.0.0.1:{port}"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2.0)
