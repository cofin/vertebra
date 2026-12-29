"""Unit tests for vertebra.extensions.starlette and 24-slot AsgiScope C-API fastpath."""

import asyncio
import concurrent.futures
import contextlib
import subprocess
import sys
import threading
import time
from collections.abc import AsyncGenerator, Awaitable
from datetime import timedelta
from types import SimpleNamespace
from typing import Any, cast

import anyio.from_thread
import jwt
import msgspec
import pytest
import starlette.concurrency
from advanced_alchemy.config import EngineConfig, RoutingConfig
from advanced_alchemy.extensions.starlette import (
    SQLAlchemyAsyncConfig as StarletteSQLAlchemyAsyncConfig,
)
from advanced_alchemy.extensions.starlette import (
    SQLAlchemySyncConfig as StarletteSQLAlchemySyncConfig,
)
from sqlalchemy import create_engine
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool
from starlette.applications import Starlette
from starlette.authentication import AuthCredentials, AuthenticationBackend, AuthenticationError
from starlette.background import BackgroundTask
from starlette.middleware import Middleware
from starlette.middleware.cors import CORSMiddleware
from starlette.responses import JSONResponse as StarletteJSONResponse
from starlette.responses import Response
from starlette.routing import Mount, Route
from starlette.testclient import TestClient

import vertebra.extensions.starlette.plugin as starlette_plugin_mod
from tests._support.resp_server import Resp3FakeServer
from tests._support.resp_server import resp3_server as resp3_server
from vertebra._vertebra import AsgiProtocol, AsgiScope
from vertebra._vertebra import Response as NativeResponse
from vertebra.agent.mcp.client import mcp_request_headers
from vertebra.agent.mcp.controllers import mcp_tool
from vertebra.agent.mcp.models import MCP_PROTOCOL_VERSION
from vertebra.agent.mcp.protocol import stateless_request_meta
from vertebra.agent.mcp.routes import AsgiMCPApp
from vertebra.db.adapters.redis import AsyncRedisDriver, RedisConfig
from vertebra.extensions.alchemy import (
    create_async_alchemy_config,
    create_starlette_alchemy,
    create_sync_alchemy_config,
)
from vertebra.extensions.starlette import (
    AsyncStorageRegistry,
    CacheStore,
    ChannelsBackend,
    DirectRouteDispatcher,
    JWTAuthBackend,
    OpenAPIConfig,
    RateLimitGuard,
    RouteCompiler,
    StarletteOffloadMiddleware,
    SwaggerDocsConfig,
    SyncStorageRegistry,
    VertebraConfig,
    VertebraPlugin,
    ViteConfig,
    ViteExtension,
    WebMCPConfig,
    attach_cache_store,
    attach_channels,
    attach_storage,
    mount_docs_routes,
    mount_mcp_routes,
    offload_middlewares,
    preseed_request_body,
)
from vertebra.extensions.starlette.fastpath import (
    BUFFERED_RESPONSE_TYPES,
    serialize_buffered_response,
)
from vertebra.extensions.starlette.queues import (
    QueueService as StarletteQueueService,
)
from vertebra.extensions.starlette.queues import (
    attach_queue_service as attach_starlette_queue_service,
)
from vertebra.extensions.starlette.queues import (
    get_queue_service as get_starlette_queue_service,
)
from vertebra.extensions.starlette.queues import (
    queue_lifespan as starlette_queue_lifespan,
)
from vertebra.extensions.starlette.vite import clear_vite_bridges
from vertebra.extensions.web import threadpool as _web_threadpool
from vertebra.framework.queues import MemoryQueueBackend, task
from vertebra.framework.security import JWKSConfig, JWKSVerifier
from vertebra.server.channels import ChannelBus
from vertebra.server.routing.compiled import get_attached_fastpath
from vertebra.server.routing.direct import attach_framework_fastpath
from vertebra.utils.serializers import decode_json, encode_json_bytes


class _ItemPayload(msgspec.Struct, frozen=True, gc=False):
    name: str
    qty: int


def _make_mock_starlette_app() -> Any:
    async def get_item(request: Any) -> dict[str, Any]:
        return {
            "item_id": request.path_params["item_id"],
            "method": request.method,
        }

    @mcp_tool(name="create_item", description="Create a new item")
    async def create_item(request: Any) -> dict[str, Any]:
        raw = await request.body()
        vtb_req = request.scope.get("vertebra_request")
        decoded = vtb_req.decode_msgspec(_ItemPayload) if vtb_req is not None else decode_json(raw, type=_ItemPayload)
        return {"created": decoded.name, "qty": decoded.qty, "body_len": len(raw)}

    def sync_ping(request: Any) -> dict[str, str]:
        return {"pong": request.query_params.get("echo", "ok")}

    routes = [
        SimpleNamespace(
            path="/items/{item_id:int}",
            endpoint=get_item,
            methods=["GET"],
            name="get_item",
        ),
        SimpleNamespace(
            path="/items",
            endpoint=create_item,
            methods=["POST"],
            name="create_item",
        ),
        SimpleNamespace(
            path="/ping",
            endpoint=sync_ping,
            methods=["GET"],
            name="sync_ping",
        ),
    ]
    user_middleware = [
        SimpleNamespace(
            cls=type("GZipMiddleware", (), {}),
            args=(),
            kwargs={"minimum_size": 1024, "compresslevel": 6},
        ),
        SimpleNamespace(
            cls=type("CORSMiddleware", (), {}),
            args=(),
            kwargs={
                "allow_origins": ["https://example.com"],
                "allow_methods": ["GET", "POST"],
                "allow_credentials": True,
            },
        ),
    ]
    return SimpleNamespace(
        routes=routes,
        user_middleware=user_middleware,
        exception_handlers={},
        state=SimpleNamespace(),
        router=SimpleNamespace(routes=routes),
    )


def test_asgi_scope_24_slots_and_preseed_request_body() -> None:
    """Verify 24-slot AsgiScope inline keys, zero-copy request(), and C-API preseed_request_body."""
    scope = AsgiScope.from_parts(
        method="POST",
        path="/items",
        body=b'{"name":"widget","qty":5}',
    )
    assert len(scope.known_keys()) == 24
    assert scope.body_bytes() == b'{"name":"widget","qty":5}'

    vtb_req = scope.request()
    decoded = vtb_req.decode_msgspec(_ItemPayload)
    assert decoded == _ItemPayload(name="widget", qty=5)

    dummy_req = SimpleNamespace()
    preseed_request_body(scope, dummy_req)
    assert dummy_req._body == b'{"name":"widget","qty":5}'


async def test_starlette_plugin_route_compiler_and_fastpath(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify VertebraPlugin compiles routes, offloads middleware, and dispatches fastpath."""
    monkeypatch.setenv("VERTEBRA_SERVER_ACTIVE", "1")
    app = _make_mock_starlette_app()
    plugin = VertebraPlugin(
        app,
        config=VertebraConfig(
            enable_health_endpoint=True,
            openapi_config=OpenAPIConfig(swagger=SwaggerDocsConfig(path="/swagger")),
            webmcp_config=WebMCPConfig(enabled=True),
        ),
    )

    assert plugin.offload_plan is not None
    assert plugin.offload_plan.compression is not None
    assert plugin.offload_plan.compression.minimum_size == 1024
    assert plugin.offload_plan.cors is not None
    assert plugin.offload_plan.cors.allow_origins == ("https://example.com",)

    compiler = RouteCompiler()
    table = compiler.compile(app)
    assert table.match("GET", "/items/42") is not None
    assert table.match("GET", "/healthz") is not None
    assert table.match("GET", "/swagger") is not None
    assert table.match("GET", "/.well-known/webmcp.json") is not None

    fastpath: DirectRouteDispatcher = app.__vertebra_fastpath__
    unattached_app = _make_mock_starlette_app()
    attach_framework_fastpath(unattached_app, mount_prefix="/st")
    assert isinstance(unattached_app.__vertebra_fastpath__, DirectRouteDispatcher)
    scope_get = AsgiScope.from_parts(method="GET", path="/items/42")

    async def noop_receive() -> dict[str, Any]:
        raise AssertionError("receive() should not be called for GET or pre-seeded POST")

    async def noop_send(_msg: dict[str, Any]) -> None:
        return None

    res_get = await fastpath.dispatch(scope_get, noop_receive, noop_send)
    assert res_get is not None
    status, _headers, body = res_get
    assert status == 200
    assert decode_json(bytes(body)) == {"item_id": 42, "method": "GET"}
    assert scope_get["path_params"] == {"item_id": 42}
    assert scope_get["app"] is app

    scope_post = AsgiScope.from_parts(
        method="POST",
        path="/items",
        body=b'{"name":"bolt","qty":9}',
    )
    res_post = await fastpath.dispatch(scope_post, noop_receive, noop_send)
    assert res_post is not None
    status_post, _headers_post, body_post = res_post
    assert status_post == 200
    assert decode_json(bytes(body_post)) == {"created": "bolt", "qty": 9, "body_len": 23}

    scope_sync = AsgiScope.from_parts(method="GET", path="/ping", query_string="echo=fast")
    res_sync = await fastpath.dispatch(scope_sync, noop_receive, noop_send)
    assert res_sync is not None
    assert decode_json(bytes(res_sync[2])) == {"pong": "fast"}


async def test_starlette_ecosystem_bridges() -> None:
    """Verify Starlette CacheStore (sync + async), StorageRegistry, ChannelsBackend, and Security."""
    app = _make_mock_starlette_app()
    cache = attach_cache_store(app)
    assert isinstance(cache, CacheStore)
    cache.set_sync("k1", "v1", expires_in=30)
    assert cache.get_sync("k1") == b"v1"
    await cache.set("k2", b"v2", expires_in=30)
    assert await cache.get("k2") == b"v2"
    cache.delete_sync("k1")
    assert cache.get_sync("k1") is None

    storage = attach_storage(app)
    assert isinstance(storage, SyncStorageRegistry)
    store = storage.get()
    store.put("hello.txt", b"world")
    assert store.get("hello.txt") == b"world"

    async_storage = attach_storage(app, async_mode=True)
    assert isinstance(async_storage, AsyncStorageRegistry)
    async_store = async_storage.get()
    await async_store.put("async_hello.txt", b"async_world")
    assert bytes(await async_store.get("async_hello.txt")) == b"async_world"

    channels = attach_channels(app)
    assert isinstance(channels, ChannelsBackend)

    limiter = RateLimitGuard(capacity=2, refill_rate=0.0)
    assert limiter.allow("ip1", 1) is True
    assert limiter.allow("ip1", 1) is True
    assert limiter.allow("ip1", 1) is False

    auth = JWTAuthBackend("super-secret-key-that-is-32-bytes")
    assert await auth.authenticate(SimpleNamespace(headers={})) is None

    docs = mount_docs_routes(app, OpenAPIConfig())
    assert "/docs" in docs
    mcp_reg = mount_mcp_routes(app, webmcp_config=WebMCPConfig(enabled=True))
    assert mcp_reg.get_tool("create_item") is not None
    plan = offload_middlewares(app)
    assert plan.compression is not None


async def test_starlette_fastpath_inline_sync_and_send_raw_response() -> None:
    """Verify Starlette DirectRouteDispatcher runs sync endpoints inline by default and wrap_asgi uses send_raw_response."""
    caller_tid = threading.get_ident()
    observed_tids: list[int] = []

    def sync_ping(request: Any) -> dict[str, str]:
        observed_tids.append(threading.get_ident())
        return {"pong": str(request.query_params.get("echo", "ok"))}

    app = SimpleNamespace(
        routes=[SimpleNamespace(path="/ping", endpoint=sync_ping, methods=["GET"], name="sync_ping")],
        user_middleware=[],
        exception_handlers={},
        state=SimpleNamespace(),
    )
    VertebraPlugin(app)
    fastpath: DirectRouteDispatcher = app.__vertebra_fastpath__

    async def fallback_app(_scope: Any, _receive: Any, _send: Any) -> None:
        raise AssertionError("fallback_app must not be called")

    wrapped = fastpath.wrap_asgi(fallback_app)
    proto = AsgiProtocol(b"")
    raw_calls: list[int] = []

    class _RawSender:
        async def __call__(self, message: dict[str, Any]) -> None:
            await proto.send(message)

        async def send_raw_response(
            self,
            status: int,
            headers: list[tuple[bytes, bytes]],
            body: bytes,
        ) -> None:
            raw_calls.append(status)
            await cast("Awaitable[None]", proto.send_raw_response(status, headers, body))

    scope = AsgiScope.from_parts(method="GET", path="/sub/ping", query_string="echo=inline")
    scope["root_path"] = "/sub"
    await wrapped(scope, proto.receive, _RawSender())
    assert raw_calls == [200]
    assert observed_tids == [caller_tid]
    assert decode_json(proto.take_response().body) == {"pong": "inline"}


async def test_cache_store_delete_all_removes_only_its_prefix(resp3_server: "Resp3FakeServer") -> None:
    """Starlette CacheStore.delete_all removes its prefixed keys and leaves other keys in place."""
    driver = AsyncRedisDriver(RedisConfig(url=resp3_server.redis_url))
    await driver.set("other:keep", b"x")
    cache = CacheStore(async_driver=driver)
    await cache.set("a", "1", expires_in=timedelta(milliseconds=250))
    assert 0 < await driver.pttl("vertebra:a") <= 250
    await cache.delete_all()
    assert await driver.get("other:keep") == b"x"
    assert await driver.get("vertebra:a") is None
    await driver.close()


@pytest.mark.parametrize("driver_kind", ["valkey", "redis"])
async def test_starlette_cache_store_driver_isolation_and_invalidation(
    resp3_server: "Resp3FakeServer",
    driver_kind: str,
) -> None:
    """Verify Starlette CacheStore works across Valkey and Redis with prefix isolation and invalidation."""
    url = resp3_server.valkey_url if driver_kind == "valkey" else resp3_server.redis_url
    if driver_kind == "valkey":
        store1 = CacheStore.from_valkey(url, key_prefix="tenant1")
        store2 = CacheStore.from_valkey(url, key_prefix="tenant2")
    else:
        store1 = CacheStore.from_redis(url, key_prefix="tenant1")
        store2 = CacheStore.from_redis(url, key_prefix="tenant2")

    try:
        await store1.set("session", b"token-123", expires_in=30)
        await store2.set("session", b"token-456", expires_in=30)

        assert await store1.get("session") == b"token-123"
        assert await store2.get("session") == b"token-456"

        assert store1.get_sync("session") == b"token-123"
        assert store2.get_sync("session") == b"token-456"

        await store1.set_many({"k1": b"v1", "k2": b"v2"})
        many_res = await store1.get_many(["k1", "k2", "absent"])
        assert many_res == {"k1": b"v1", "k2": b"v2", "absent": None}

        await store1.delete("k1")
        assert await store1.get("k1") is None
        assert await store1.get("k2") == b"v2"

        await store1.delete_all()
        assert await store1.get("session") is None
        assert await store1.get("k2") is None
        assert await store2.get("session") == b"token-456"

        await store2.set("user:1", b"alice", expires_in=60)
        assert "tenant2:user:1" in store2._entries
        assert store2._async_driver is not None
        store2._async_driver.handle_invalidation_push(["tenant2:user:1"])
        assert "tenant2:user:1" not in store2._entries
    finally:
        await store1.close()
        await store2.close()


def test_channels_backend_accepts_engine_neutral_bus() -> None:
    """Starlette attachments accept both the adapter and the shared channel bus."""
    assert issubclass(ChannelsBackend, ChannelBus)
    app = SimpleNamespace(state=SimpleNamespace())
    bus = ChannelBus(history=2)
    assert attach_channels(app, bus) is bus
    assert app.state.channels is bus


async def test_starlette_mount_mcp_routes_uses_shared_asgi_mcp_app() -> None:
    """Starlette mount_mcp_routes delegates /mcp to shared AsgiMCPApp over MCPCore."""
    app = _make_mock_starlette_app()
    mcp_reg = mount_mcp_routes(app, webmcp_config=WebMCPConfig(enabled=True))
    assert mcp_reg.get_spec("create_item") is not None
    mcp_app = getattr(app.state, "mcp_app", None)
    assert isinstance(mcp_app, AsgiMCPApp)

    async def post(
        method: str, *, request_id: int | None = 1, extra_headers: dict[str, str] | None = None
    ) -> NativeResponse:
        params: dict[str, Any] = {"_meta": stateless_request_meta()}
        if request_id is None:
            params["requestId"] = 1
        frame: dict[str, Any] = {"jsonrpc": "2.0", "method": method, "params": params}
        if request_id is not None:
            frame["id"] = request_id
        headers = {**mcp_request_headers(frame), **(extra_headers or {})}
        body = encode_json_bytes(frame)
        protocol = AsgiProtocol(body)
        scope = AsgiScope.from_parts(
            method="POST",
            path="/mcp",
            headers=[(key.lower().encode(), value.encode()) for key, value in headers.items()],
            body=body,
        )
        await mcp_app(scope, protocol.receive, protocol.send)
        return protocol.take_response()

    resp_discover = await post("server/discover")
    assert resp_discover.status == 200
    result = decode_json(resp_discover.body)["result"]
    assert MCP_PROTOCOL_VERSION in result["supportedVersions"]
    assert result["resultType"] == "complete"

    proto_get = AsgiProtocol(b"")
    await mcp_app(AsgiScope.from_parts(method="GET", path="/mcp"), proto_get.receive, proto_get.send)
    assert proto_get.take_response().status == 405

    resp_origin = await post(
        "tools/list", request_id=2, extra_headers={"host": "api.example.com", "origin": "https://evil.example.com"}
    )
    assert resp_origin.status == 403

    resp_notify = await post("notifications/cancelled", request_id=None)
    assert resp_notify.status == 202
    assert bytes(resp_notify.body) == b""


async def test_starlette_compiled_route_base_attachment_and_buffered_responses() -> None:
    """Starlette plugin attaches __vertebra_fastpath__ and copies zero buffered bytes."""

    async def ping(_request: Any) -> StarletteJSONResponse:
        return StarletteJSONResponse({"ok": True})

    app = Starlette(routes=[Route("/ping", ping)])
    VertebraPlugin(app)
    assert get_attached_fastpath(app) is not None

    raw_view = memoryview(b"zero-copy-payload")
    direct_resp = Response(content=raw_view)
    serialized = serialize_buffered_response(direct_resp)
    assert serialized is not None
    assert serialized[0] == 200
    assert isinstance(serialized[2], memoryview)
    assert serialized[2] is direct_resp.body

    bg_called = False

    def _bg() -> None:
        nonlocal bg_called
        bg_called = True

    bg_resp = Response(content=b"with-bg", background=BackgroundTask(_bg))
    assert serialize_buffered_response(bg_resp) is None

    subclass_asgi_called = False

    class _CustomJSONResponse(StarletteJSONResponse):
        async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
            nonlocal subclass_asgi_called
            subclass_asgi_called = True
            await super().__call__(scope, receive, send)

    assert _CustomJSONResponse not in BUFFERED_RESPONSE_TYPES
    custom_resp = _CustomJSONResponse({"custom": True})
    assert serialize_buffered_response(custom_resp) is None

    async def custom_endpoint(_request: Any) -> _CustomJSONResponse:
        return custom_resp

    custom_app = Starlette(routes=[Route("/custom", custom_endpoint)])
    VertebraPlugin(custom_app)
    fp = get_attached_fastpath(custom_app)
    assert fp is not None
    wrapped = fp.wrap_asgi(custom_app)
    proto = AsgiProtocol(b"")
    await wrapped(AsgiScope.from_parts(method="GET", path="/custom"), proto.receive, proto.send)
    assert subclass_asgi_called is True
    assert decode_json(proto.take_response().body) == {"custom": True}
    assert bg_called is False


async def test_starlette_queue_service_and_lifespan() -> None:
    """Verify Starlette attach_queue_service, get_queue_service, and queue_lifespan."""
    app = _make_mock_starlette_app()
    qsvc = attach_starlette_queue_service(app, StarletteQueueService(backend=MemoryQueueBackend()))
    assert get_starlette_queue_service(app) is qsvc

    executed: list[int] = []

    def job(val: int) -> int:
        executed.append(val)
        return val * 2

    qsvc.register(task(lane="io")(job))
    await qsvc.enqueue("job", 21)

    async with starlette_queue_lifespan(app, run_worker=False) as svc:
        assert svc is qsvc
        results = await svc.drain_once(("io",))
        assert results == [42]
        assert executed == [21]


async def test_starlette_alchemy_factory_routing_and_engine_instance() -> None:
    """Verify Starlette Alchemy config factories, routing_config, engine_instance, and app binding."""
    with pytest.raises(ValueError, match="at least one configuration"):
        create_starlette_alchemy()

    async_cfg = create_async_alchemy_config("sqlite+vtb_async:///:memory:", framework="starlette")
    sync_cfg = create_sync_alchemy_config("sqlite+vtb:///:memory:", framework="starlette")
    assert isinstance(async_cfg, StarletteSQLAlchemyAsyncConfig)
    assert isinstance(sync_cfg, StarletteSQLAlchemySyncConfig)

    app = Starlette()
    ext = create_starlette_alchemy(async_cfg, app=app)
    assert ext.config == [async_cfg]
    assert async_cfg.app is app

    routing_cfg = RoutingConfig(engines={"default": ["sqlite+vtb:///:memory:"]})
    routed_sync = create_sync_alchemy_config(framework="starlette", routing_config=routing_cfg)
    assert isinstance(routed_sync, StarletteSQLAlchemySyncConfig)
    assert routed_sync.routing_config is routing_cfg

    sync_engine = create_engine("sqlite+vtb:///:memory:")
    async_engine = create_async_engine("sqlite+vtb_async:///:memory:")
    explicit_ec = EngineConfig(pool_pre_ping=False, pool_recycle=cast("Any", None), poolclass=NullPool)
    try:
        prebuilt_sync = create_sync_alchemy_config(
            framework="starlette",
            engine_instance=sync_engine,
            engine_config=explicit_ec,
        )
        prebuilt_async = create_async_alchemy_config(
            framework="starlette",
            engine_instance=async_engine,
            engine_config=explicit_ec,
        )
        assert prebuilt_sync.engine_instance is sync_engine
        assert prebuilt_sync.engine_config is explicit_ec
        assert prebuilt_async.engine_instance is async_engine
        assert prebuilt_async.engine_config is explicit_ec
    finally:
        sync_engine.dispose()
        await async_engine.dispose()


def test_starlette_plugin_testclient_lifespan_cors_openapi_and_idempotency() -> None:
    """Verify TestClient executes wrapped lifespan, CORS offload, OpenAPI 304 ETag, exception handlers, and idempotency."""
    lifespan_counts = {"startup": 0, "shutdown": 0}
    openapi_hits = {"count": 0}

    class _BoomError(RuntimeError):
        pass

    @contextlib.asynccontextmanager
    async def custom_lifespan(target_app: Starlette) -> AsyncGenerator[dict[str, str]]:
        lifespan_counts["startup"] += 1
        target_app.state.custom_started = True
        try:
            yield {"lifespan_marker": "ok"}
        finally:
            lifespan_counts["shutdown"] += 1
            target_app.state.custom_stopped = True

    async def ping(_request: Any) -> StarletteJSONResponse:
        return StarletteJSONResponse({"ok": True})

    async def openapi_json(_request: Any) -> StarletteJSONResponse:
        openapi_hits["count"] += 1
        return StarletteJSONResponse({"openapi": "3.1.0", "info": {"title": "Test", "version": "1.0.0"}})

    async def boom(_request: Any) -> StarletteJSONResponse:
        raise _BoomError("handled")

    async def handle_boom(_request: Any, exc: Exception) -> StarletteJSONResponse:
        return StarletteJSONResponse({"error": str(exc)}, status_code=418)

    app = Starlette(
        routes=[
            Route("/ping", ping, methods=["GET"]),
            Route("/openapi.json", openapi_json, methods=["GET"]),
            Route("/boom", boom, methods=["GET"]),
        ],
        middleware=[
            Middleware(
                CORSMiddleware,
                allow_origins=["https://app.example.com"],
                allow_methods=["GET", "POST"],
                allow_headers=["Authorization", "Content-Type"],
                allow_credentials=True,
                max_age=300,
            ),
        ],
        exception_handlers={_BoomError: handle_boom},
        lifespan=custom_lifespan,
    )

    plugin = VertebraPlugin()
    assert plugin.init_app(app) is app
    mw_count_after_first = len(app.user_middleware)
    lifespan_after_first = app.router.lifespan_context

    assert plugin.init_app(app) is app
    assert len(app.user_middleware) == mw_count_after_first
    assert app.router.lifespan_context is lifespan_after_first

    with TestClient(app) as client:
        assert lifespan_counts == {"startup": 1, "shutdown": 0}
        assert app.state.custom_started is True
        assert app.state.vertebra_lifespan_active is True

        preflight = client.options(
            "/ping",
            headers={
                "Origin": "https://app.example.com",
                "Access-Control-Request-Method": "GET",
                "Access-Control-Request-Headers": "Authorization",
            },
        )
        assert preflight.status_code == 200
        assert preflight.headers["access-control-allow-origin"] == "https://app.example.com"
        assert preflight.headers["access-control-allow-credentials"] == "true"
        assert "GET" in preflight.headers["access-control-allow-methods"]

        ping_resp = client.get("/ping", headers={"Origin": "https://app.example.com"})
        assert ping_resp.status_code == 200
        assert ping_resp.json() == {"ok": True}
        assert ping_resp.headers["access-control-allow-origin"] == "https://app.example.com"

        schema_resp = client.get("/openapi.json")
        assert schema_resp.status_code == 200
        assert schema_resp.json()["openapi"] == "3.1.0"
        etag = schema_resp.headers["etag"]
        assert etag
        assert openapi_hits["count"] == 1

        cached_resp = client.get("/openapi.json", headers={"If-None-Match": etag})
        assert cached_resp.status_code == 304
        assert cached_resp.content == b""
        assert openapi_hits["count"] == 1

        exc_resp = client.get("/boom")
        assert exc_resp.status_code == 418
        assert exc_resp.json() == {"error": "handled"}

    assert lifespan_counts == {"startup": 1, "shutdown": 1}
    assert app.state.custom_stopped is True
    assert app.state.vertebra_lifespan_active is False


@pytest.mark.parametrize(
    "blocked_modules",
    [
        ("litestar", "litestar_queues"),
        ("starlette", "starlette.routing", "starlette.responses", "starlette.requests", "starlette.middleware"),
    ],
)
def test_starlette_extension_imports_isolated_in_subprocess(blocked_modules: tuple[str, ...]) -> None:
    """Importing vertebra.extensions.starlette and its submodules succeeds without litestar or starlette."""
    script = f"""
import importlib
import sys

for mod in {list(blocked_modules)!r}:
    sys.modules[mod] = None

pkg = importlib.import_module("vertebra.extensions.starlette")
for sub in (
    "channels",
    "config",
    "fastpath",
    "mcp",
    "offload",
    "openapi",
    "plugin",
    "queues",
    "responses",
    "router",
    "security",
    "storage",
    "store",
    "vite",
):
    importlib.import_module(f"vertebra.extensions.starlette.{{sub}}")

for loaded_name in list(sys.modules):
    if loaded_name.startswith("vertebra.extensions.litestar"):
        raise AssertionError(f"Unexpected litestar import: {{loaded_name}}")

assert hasattr(pkg, "VertebraPlugin")
"""
    proc = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"stdout={proc.stdout}\nstderr={proc.stderr}"


def test_starlette_missing_dependency_error_only_when_helpers_run() -> None:
    """Blocking starlette allows imports but raises MissingDependencyError when Starlette helpers execute."""
    script = """
import importlib
import sys
from types import SimpleNamespace

for mod in (
    "starlette",
    "starlette.routing",
    "starlette.responses",
    "starlette.requests",
    "starlette.middleware",
):
    sys.modules[mod] = None

from vertebra.extensions.web import fastpath_base
from vertebra.extensions.web.docs import mount_starlette_docs_routes
from vertebra.extensions.starlette import (
    OpenAPIConfig,
    VertebraPlugin,
    ViteExtension,
    mount_docs_routes,
    mount_mcp_routes,
)
from vertebra.extensions.starlette import responses as starlette_responses
from vertebra.extensions.starlette.queues import (
    QueueService,
    attach_queue_service,
    get_queue_service,
)
from vertebra.extensions.starlette.vite import clear_vite_bridges, vite_asset, vite_hmr_client
from vertebra.framework.queues import MemoryQueueBackend
from vertebra.typing import MissingDependencyError

clear_vite_bridges()
vite_ext = ViteExtension()
app = SimpleNamespace(routes=[], state=SimpleNamespace())
vite_ext.init_app(app)
assert "<script" in vite_asset("src/main.ts")
assert vite_hmr_client() == ""

qsvc = attach_queue_service(app, QueueService(backend=MemoryQueueBackend()))
assert get_queue_service(app) is qsvc

for fn in (
    lambda: VertebraPlugin(app),
    lambda: mount_docs_routes(app, OpenAPIConfig()),
    lambda: mount_starlette_docs_routes(app, OpenAPIConfig()),
    lambda: mount_mcp_routes(app),
    lambda: fastpath_base.get_starlette_request_cls(),
    lambda: getattr(starlette_responses, "JSONResponse"),
):
    try:
        fn()
    except MissingDependencyError:
        pass
    else:
        raise AssertionError("Expected MissingDependencyError when starlette is missing")
"""
    proc = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"stdout={proc.stdout}\nstderr={proc.stderr}"


async def test_starlette_jwt_auth_backend_and_vite_extension_delegation() -> None:
    """Verify Starlette JWTAuthBackend validates Bearer tokens and ViteExtension delegates to ViteBridge."""
    secret = "test-token-placeholder-secret-32b"
    token = jwt.encode(
        {"sub": "user-42", "scope": "read:items write:items", "exp": int(time.time()) + 300},
        secret,
        algorithm="HS256",
    )
    backend = JWTAuthBackend(secret)
    assert isinstance(backend, AuthenticationBackend)
    auth_res = await backend.authenticate(SimpleNamespace(headers={"authorization": f"Bearer {token}"}))
    assert auth_res is not None
    creds, principal = auth_res
    assert isinstance(creds, AuthCredentials)
    assert creds.scopes == ["read:items", "write:items"]
    assert principal.sub == "user-42"
    assert principal.is_authenticated is True
    with pytest.raises(AuthenticationError):
        await backend.authenticate(SimpleNamespace(headers={"authorization": "Bearer invalid-token"}))

    from vertebra.extensions.starlette.vite import (
        ViteConfig,
        ViteExtension,
        clear_vite_bridges,
        vite_asset,
        vite_hmr_client,
    )

    clear_vite_bridges()
    vite = ViteExtension(config=ViteConfig(dev_mode=True, dev_server_url="http://localhost:5173"))
    app = SimpleNamespace(state=SimpleNamespace())
    vite.init_app(app)
    assert app.state.vite is vite
    assert app.state.vite_bridge is vite.bridge
    assert "http://localhost:5173/@vite/client" in vite_hmr_client()
    assert "http://localhost:5173/src/app.ts" in vite_asset("src/app.ts")
    clear_vite_bridges()


@pytest.mark.parametrize(
    ("backend_kwargs", "claims", "expected_subject"),
    [
        pytest.param(
            {"issuer": "https://auth.example.test", "audience": "orders-api"},
            {"iss": "https://auth.example.test", "aud": "orders-api"},
            "user-42",
            id="expected-issuer-and-audience",
        ),
        pytest.param({"audience": "orders-api"}, {"aud": "billing-api"}, None, id="another-audience"),
        pytest.param(
            {"issuer": "https://auth.example.test"},
            {"iss": "https://evil.example.test"},
            None,
            id="another-issuer",
        ),
        pytest.param({}, {"aud": "billing-api"}, None, id="audience-carried-but-none-expected"),
    ],
)
async def test_starlette_jwt_auth_backend_checks_issuer_and_audience(
    backend_kwargs: dict[str, Any], claims: dict[str, Any], expected_subject: str | None
) -> None:
    """JWTAuthBackend passes issuer and audience to JWTAuthGuard and refuses tokens for another issuer or audience."""
    secret = "test-token-placeholder-secret-32b"
    token = jwt.encode({"sub": "user-42", "exp": int(time.time()) + 300, **claims}, secret, algorithm="HS256")
    backend = JWTAuthBackend(secret, **backend_kwargs)
    if expected_subject is None:
        with pytest.raises(AuthenticationError):
            await backend.authenticate(SimpleNamespace(headers={"authorization": f"Bearer {token}"}))
    else:
        result = await backend.authenticate(SimpleNamespace(headers={"authorization": f"Bearer {token}"}))
        assert result is not None
        assert result[1].sub == expected_subject


@pytest.mark.parametrize("backend_kwargs", [{"issuer": "https://auth.example.test"}, {"audience": "orders-api"}])
def test_starlette_jwt_auth_backend_rejects_issuer_or_audience_with_jwks_verifier(
    backend_kwargs: dict[str, Any],
) -> None:
    """JWTAuthBackend refuses issuer or audience beside a JWKS verifier, which checks its own JWKSConfig values."""
    verifier = JWKSVerifier(JWKSConfig(jwks_url="https://idp.example.test/.well-known/jwks.json"))
    with pytest.raises(ValueError, match="set them on JWKSConfig"):
        JWTAuthBackend(jwks_verifier=verifier, **backend_kwargs)


async def test_starlette_msgspec_response_static_mount_guards_and_cache_lru(
    tmp_path: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify JSONResponse, static offload middleware guards, nested mounts, and CacheStore LRU/TTL."""
    from starlette.endpoints import HTTPEndpoint
    from starlette.exceptions import HTTPException
    from starlette.middleware.gzip import GZipMiddleware
    from starlette.middleware.trustedhost import TrustedHostMiddleware
    from starlette.routing import Mount
    from starlette.staticfiles import StaticFiles

    from vertebra.extensions.starlette import JSONResponse, StarletteOffloadMiddleware
    from vertebra.extensions.starlette.offload import has_non_offloadable_middleware
    from vertebra.extensions.starlette.plugin import _maybe_compress_body
    from vertebra.extensions.starlette.router import extract_routes
    from vertebra.extensions.web.offload import extract_asgi_static_mounts

    resp = JSONResponse({"msg": "fast"})
    assert isinstance(resp, StarletteJSONResponse)
    assert serialize_buffered_response(resp) is not None

    static_dir = tmp_path / "pub"
    static_dir.mkdir()
    (static_dir / "index.html").write_text("<h1>ok</h1>", encoding="utf-8")

    nested_app = Starlette(
        routes=[Mount("/v1", routes=[Mount("/assets", app=StaticFiles(directory=static_dir, html=True))])]
    )
    mounts = extract_asgi_static_mounts(nested_app)
    assert len(mounts) == 1
    assert mounts[0].path_prefix == "/v1/assets"
    assert mounts[0].directories == (str(static_dir.resolve()),)
    assert mounts[0].follow_symlinks is False

    guarded_app = Starlette(
        routes=[Mount("/assets", app=StaticFiles(directory=static_dir))],
        middleware=[Middleware(TrustedHostMiddleware, allowed_hosts=["example.com"])],
    )
    assert extract_asgi_static_mounts(guarded_app) == ()

    monkeypatch.setenv("VERTEBRA_SERVER_ACTIVE", "1")
    gzip_app = Starlette(middleware=[Middleware(GZipMiddleware, minimum_size=100)])
    assert has_non_offloadable_middleware(gzip_app, config=VertebraConfig(offload_compression=False)) is True
    assert has_non_offloadable_middleware(gzip_app, config=VertebraConfig(offload_compression=True)) is False

    class _ItemEndpoint(HTTPEndpoint):
        async def get(self, _request: Any) -> StarletteJSONResponse:
            return StarletteJSONResponse({"kind": "class"})

    async def head_ok(_request: Any) -> Response:
        return Response(b"abcdef", media_type="text/plain")

    async def debug_err(_request: Any) -> Response:
        raise HTTPException(status_code=400, detail="boom")

    class _DummyMW:
        def __init__(self, app: Any) -> None:
            self.app = app

        async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
            await self.app(scope, receive, send)

    mw_mount = Mount("/admin", routes=[Route("/panel", head_ok)], middleware=[Middleware(_DummyMW)])
    mw_route = Route("/guarded", head_ok, middleware=[Middleware(_DummyMW)])
    ep_app = Starlette(
        debug=True,
        routes=[
            Route("/ep", _ItemEndpoint),
            Route("/head", head_ok, methods=["GET", "HEAD"]),
            Route("/err", debug_err),
            mw_mount,
            mw_route,
        ],
    )
    table = extract_routes(ep_app)
    assert table.match("GET", "/admin/panel") is None
    assert table.match("GET", "/guarded") is None
    assert table.match("GET", "/ep") is not None

    fp = DirectRouteDispatcher.from_app(ep_app)
    sent_ep: list[dict[str, Any]] = []

    async def cap_send(msg: dict[str, Any]) -> None:
        sent_ep.append(msg)

    async def empty_recv() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    ep_res = await fp.dispatch(AsgiScope.from_parts(method="GET", path="/ep"), empty_recv, cap_send)
    assert ep_res is None
    assert sent_ep[0]["status"] == 200

    head_res = await fp.dispatch(AsgiScope.from_parts(method="HEAD", path="/head"), empty_recv, cap_send)
    assert head_res is not None and head_res[2] == b""
    assert {k.lower(): v for k, v in head_res[1]}[b"content-length"] == b"6"

    with pytest.raises(HTTPException):
        await fp.dispatch(AsgiScope.from_parts(method="GET", path="/err"), empty_recv, cap_send)

    monkeypatch.delenv("VERTEBRA_SERVER_ACTIVE", raising=False)
    inner_calls = 0

    async def inner_sse(scope: Any, receive: Any, send: Any) -> None:
        nonlocal inner_calls
        del scope, receive
        inner_calls += 1
        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": [(b"content-type", b"text/event-stream")],
            }
        )
        await send({"type": "http.response.body", "body": b"data: 1\n\n", "more_body": True})
        await send({"type": "http.response.body", "body": b"", "more_body": False})

    plugin_stub = VertebraPlugin()
    plugin_stub._python_middleware_stripped = True
    plugin_stub._offload_plan = offload_middlewares(gzip_app)
    mw = StarletteOffloadMiddleware(inner_sse, plugin=plugin_stub)
    sse_events: list[dict[str, Any]] = []

    async def capture_sse(msg: dict[str, Any]) -> None:
        sse_events.append(msg)

    await mw(
        {"type": "http", "method": "GET", "path": "/sse", "headers": [(b"accept-encoding", b"gzip")]},
        empty_recv,
        capture_sse,
    )
    assert len(sse_events) == 3
    assert sse_events[1]["body"] == b"data: 1\n\n"

    _, merged_hdrs = _maybe_compress_body(
        b"a" * 512,
        [(b"vary", b"Origin"), (b"content-type", b"text/plain")],
        plan=plugin_stub._offload_plan,
        req_headers=[(b"accept-encoding", b"gzip")],
        path="/big",
        status=200,
    )
    assert {k.lower(): v for k, v in merged_hdrs}[b"vary"] == b"Origin, Accept-Encoding"

    lru = CacheStore(max_entries=2)
    await lru.set("a", b"1")
    await lru.set("b", b"2")
    await lru.set("c", b"3")
    assert not lru._entries
    assert lru._sync_cache is not None and lru._sync_cache.stats().size == 2
    assert await lru.get("a") is None
    assert await lru.get("b") == b"2"
    assert await lru.get("c") == b"3"

    set_calls: list[tuple[str, bytes, int | None]] = []

    class _FakeAsyncDriver:
        async def get(self, _key: str) -> bytes:
            return b"val"

        async def set(self, key: str, value: bytes, *, px: int | None = None) -> None:
            set_calls.append((key, value, px))

    driver_store = CacheStore(async_driver=cast("Any", _FakeAsyncDriver()))
    assert await driver_store.get("k", renew_for=5) == b"val"
    assert set_calls == [("vertebra:k", b"val", 5000)]

    redis_store = CacheStore.from_redis("redis://127.0.0.1:6379/0")
    assert redis_store._sync_driver is None


def test_alchemy_plugin_imports_without_litestar() -> None:
    """vertebra.extensions.alchemy.plugin imports cleanly when litestar is absent."""
    script = (
        "import sys; sys.modules['litestar'] = None; "
        "sys.modules['advanced_alchemy.extensions.litestar'] = None; "
        "import vertebra.extensions.alchemy.plugin as p; "
        "assert hasattr(p, 'create_starlette_alchemy')"
    )
    proc = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=False)
    assert proc.returncode == 0, proc.stderr or proc.stdout


@pytest.mark.parametrize(
    ("route_kind", "request_path", "expected_payload"),
    [
        pytest.param("route", "/added/99", {"added": 99}, id="added-route"),
        pytest.param("mount", "/sub/ping", {"sub": "ok"}, id="added-mount"),
    ],
)
async def test_starlette_plugin_reinit_app_compiles_new_routes_without_duplicate_mounts(
    monkeypatch: pytest.MonkeyPatch,
    route_kind: str,
    request_path: str,
    expected_payload: dict[str, Any],
) -> None:
    """Re-calling VertebraPlugin.init_app compiles newly added routes and mounts without duplicating wrappers or built-in routes."""
    monkeypatch.setenv("VERTEBRA_SERVER_ACTIVE", "1")
    lifespan_calls = 0

    @contextlib.asynccontextmanager
    async def custom_lifespan(_app: Any) -> AsyncGenerator[None]:
        nonlocal lifespan_calls
        lifespan_calls += 1
        yield

    async def initial(_request: Any) -> dict[str, str]:
        return {"initial": "yes"}

    async def added_route(request: Any) -> dict[str, int]:
        return {"added": int(request.path_params["item_id"])}

    async def sub_ping(_request: Any) -> dict[str, str]:
        return {"sub": "ok"}

    app = Starlette(routes=[Route("/initial", initial)], lifespan=custom_lifespan)
    plugin = VertebraPlugin(
        app,
        config=VertebraConfig(
            enable_health_endpoint=True,
            openapi_config=OpenAPIConfig(swagger=SwaggerDocsConfig(path="/swagger")),
            webmcp_config=WebMCPConfig(enabled=True),
        ),
    )
    lifespan_after_first = app.router.lifespan_context
    offload_mw_after_first = sum(1 for mw in app.user_middleware if cast("Any", mw.cls) is StarletteOffloadMiddleware)
    assert offload_mw_after_first == 1
    assert plugin.router_table is not None
    assert plugin.router_table.match("GET", request_path) is None

    if route_kind == "route":
        app.add_route("/added/{item_id:int}", cast("Any", added_route), methods=["GET"])
    else:
        app.routes.append(Mount("/sub", routes=[Route("/ping", sub_ping, methods=["GET"])]))

    plugin.ensure_finalized(app)
    assert cast("Any", plugin)._finalized_app is app

    assert plugin.init_app(app) is app
    assert cast("Any", plugin)._finalized_app is None
    assert app.router.lifespan_context is lifespan_after_first
    assert sum(1 for mw in app.user_middleware if cast("Any", mw.cls) is StarletteOffloadMiddleware) == 1
    assert app.state.vertebra_plugin is plugin
    assert app.state.vertebra_config == plugin.config

    route_paths = [getattr(route, "path", None) for route in app.routes]
    assert route_paths.count("/healthz") == 1
    assert route_paths.count("/swagger") == 1
    assert route_paths.count("/mcp") == 1
    assert route_paths.count("/.well-known/webmcp.json") == 1

    assert plugin.router_table is not None
    assert plugin.router_table.match("GET", request_path) is not None
    assert plugin.fastpath is not None

    async def noop_receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def noop_send(_msg: dict[str, Any]) -> None:
        return None

    direct_res = await plugin.fastpath.dispatch(
        AsgiScope.from_parts(method="GET", path=request_path),
        noop_receive,
        noop_send,
    )
    assert direct_res is not None
    assert direct_res[0] == 200
    assert decode_json(bytes(direct_res[2])) == expected_payload

    with TestClient(app) as client:
        assert plugin._finalized_app is app
        assert plugin.python_middleware_stripped is True
        assert lifespan_calls == 1
        resp = client.get(request_path)
        assert resp.status_code == 200
        assert resp.json() == expected_payload
        assert client.get("/healthz").status_code == 200


@pytest.mark.parametrize(
    "middleware_kind",
    [
        pytest.param("cors", id="added-offloaded-cors-middleware"),
        pytest.param("custom", id="added-custom-middleware"),
    ],
)
def test_starlette_plugin_reinit_app_recompiles_added_middleware(
    middleware_kind: str,
) -> None:
    """Re-calling VertebraPlugin.init_app updates offload_plan and compiled_routes for middleware added after initial init."""

    class _HeaderMiddleware:
        def __init__(self, app: Any) -> None:
            self.app = app

        async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
            async def send_with_header(message: dict[str, Any]) -> None:
                if message["type"] == "http.response.start":
                    headers = list(message.get("headers", []))
                    headers.append((b"x-added-mw", b"active"))
                    message = {**message, "headers": headers}
                await send(message)

            await self.app(scope, receive, send_with_header)

    async def item_ok(_request: Any) -> StarletteJSONResponse:
        return StarletteJSONResponse({"ok": True})

    app = Starlette(routes=[Route("/initial", item_ok, methods=["GET"])])
    plugin = VertebraPlugin(app)
    assert plugin.offload_plan is not None
    assert plugin.offload_plan.cors is None
    assert all(compiled.is_bypass_eligible for compiled in plugin.compiled_routes.values())

    app.add_route("/later", item_ok, methods=["GET"])
    if middleware_kind == "cors":
        app.add_middleware(
            CORSMiddleware,
            allow_origins=["https://added.example.com"],
            allow_methods=["GET"],
        )
    else:
        app.add_middleware(_HeaderMiddleware)

    assert plugin.init_app(app) is app
    assert sum(1 for mw in app.user_middleware if cast("Any", mw.cls) is StarletteOffloadMiddleware) == 1
    assert plugin.router_table is not None
    assert plugin.router_table.match("GET", "/later") is not None

    with TestClient(app) as client:
        if middleware_kind == "cors":
            offload_plan = cast("Any", plugin).offload_plan
            assert offload_plan is not None
            assert offload_plan.cors is not None
            assert offload_plan.cors.allow_origins == ("https://added.example.com",)
            resp = client.get("/later", headers={"Origin": "https://added.example.com"})
            assert resp.status_code == 200
            assert resp.json() == {"ok": True}
            assert resp.headers["access-control-allow-origin"] == "https://added.example.com"
        else:
            assert plugin.compiled_routes
            assert all(not compiled.is_bypass_eligible for compiled in plugin.compiled_routes.values())
            resp = client.get("/later")
            assert resp.status_code == 200
            assert resp.json() == {"ok": True}
            assert resp.headers["x-added-mw"] == "active"


async def test_starlette_fastpath_sync_route_auto_binds_anyio_from_thread(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Starlette sync fastpath auto-binds anyio.from_thread on cold start via the native bridge."""

    async def _async_label(name: str) -> str:
        await asyncio.sleep(0)
        return f"hello:{name}"

    def _sync_endpoint(_request: Any) -> StarletteJSONResponse:
        anyio.from_thread.check_cancelled()
        msg = anyio.from_thread.run(_async_label, "starlette")
        sync_val = anyio.from_thread.run_sync(lambda n: n + 1, 41)
        return StarletteJSONResponse({"msg": msg, "count": sync_val})

    app = Starlette(routes=[Route("/sync-bridge", _sync_endpoint, methods=["GET"])])
    fp = DirectRouteDispatcher.from_app(app, sync_to_thread=True)

    async def noop_receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def noop_send(_msg: dict[str, Any]) -> None:
        return None

    async def _forbid_starlette_fallback(*_args: Any, **_kwargs: Any) -> Any:
        pytest.fail("Expected native claim_worker_thread bridge instead of starlette.concurrency.run_in_threadpool")

    monkeypatch.setattr(_web_threadpool, "_cached_bridge", _web_threadpool._BRIDGE_UNRESOLVED)
    monkeypatch.delitem(sys.modules, "anyio._backends._asyncio", raising=False)
    monkeypatch.setattr(starlette.concurrency, "run_in_threadpool", _forbid_starlette_fallback)

    res = await fp.dispatch(AsgiScope.from_parts(method="GET", path="/sync-bridge"), noop_receive, noop_send)
    assert res is not None
    assert res[0] == 200
    assert decode_json(bytes(res[2])) == {"msg": "hello:starlette", "count": 42}


@pytest.mark.parametrize("rust_active", [False, True])
async def test_starlette_cors_single_injection_and_gated_when_rust_offload_active(
    monkeypatch: pytest.MonkeyPatch,
    rust_active: bool,
) -> None:
    """StarletteOffloadMiddleware injects CORS once when Python handles it and skips Python CORS when Rust offload is active."""

    async def _ping(_request: Any) -> StarletteJSONResponse:
        return StarletteJSONResponse({"ok": True})

    app = Starlette(routes=[Route("/ping", _ping, methods=["GET"])])
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["https://ui.example.com"],
        allow_methods=["GET"],
    )
    plugin = VertebraPlugin(app)
    plugin._python_middleware_stripped = True
    monkeypatch.setattr(starlette_plugin_mod, "is_rust_offload_active", lambda: rust_active)

    eval_calls = 0
    orig_eval = cast("Any", starlette_plugin_mod).evaluate_cors_response_headers

    def _counting_eval(*args: Any, **kwargs: Any) -> Any:
        nonlocal eval_calls
        eval_calls += 1
        return orig_eval(*args, **kwargs)

    monkeypatch.setattr(starlette_plugin_mod, "evaluate_cors_response_headers", _counting_eval)

    async def _downstream(_scope: Any, _receive_fn: Any, send_fn: Any) -> None:
        await send_fn(
            {"type": "http.response.start", "status": 200, "headers": [(b"content-type", b"application/json")]}
        )
        await send_fn({"type": "http.response.body", "body": b'{"ok":true}', "more_body": False})

    middleware = StarletteOffloadMiddleware(_downstream, plugin=plugin)
    sent: list[dict[str, Any]] = []

    async def _receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def _send(message: dict[str, Any]) -> None:
        sent.append(message)

    scope: dict[str, Any] = {
        "type": "http",
        "method": "GET",
        "path": "/ping",
        "query_string": b"",
        "headers": [(b"origin", b"https://ui.example.com")],
    }
    await middleware(scope, _receive, _send)

    start_msg = next(m for m in sent if m["type"] == "http.response.start")
    acao_headers = [v for k, v in start_msg["headers"] if k.lower() == b"access-control-allow-origin"]
    if rust_active:
        assert eval_calls == 0
        assert acao_headers == []
    else:
        assert eval_calls == 1
        assert acao_headers == [b"https://ui.example.com"]


def test_starlette_cache_store_multithreaded_eviction_and_invalidation() -> None:
    """Starlette ``CacheStore`` handles concurrent get/set/delete/eviction/invalidation without races."""
    store = CacheStore(key_prefix="mt-test", max_entries=32)

    def _worker(worker_id: int) -> None:
        for idx in range(120):
            key = f"k-{worker_id}-{idx % 40}"
            store.set_sync(key, f"val-{worker_id}-{idx}", expires_in=30)
            _ = store.get_sync(key, renew_for=30)
            if idx % 5 == 0:
                store._on_driver_invalidate([f"mt-test:{key}".encode()])
            if idx % 7 == 0:
                store.delete_sync(key)

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        futures = [pool.submit(_worker, wid) for wid in range(8)]
        for fut in futures:
            fut.result(timeout=5.0)

    assert not store._entries
    assert store._sync_cache is not None and store._sync_cache.stats().size <= 32


def test_starlette_plugin_initializes_vite_config() -> None:
    """VertebraPlugin.init_app attaches ViteExtension when vite_config is set on VertebraConfig."""
    clear_vite_bridges()
    try:
        app = Starlette()
        plugin = VertebraPlugin(
            config=VertebraConfig(
                vite_config=ViteConfig(dev_mode=True, dev_server_url="http://localhost:5173"),
            )
        )
        plugin.init_app(app)
        assert isinstance(app.state.vite, ViteExtension)
        assert app.state.vite_bridge is app.state.vite.bridge
    finally:
        clear_vite_bridges()
