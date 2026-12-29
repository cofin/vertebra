"""Unit tests for vertebra.extensions.fastapi, CompiledDependantPlan, and zero-copy DTO fastpath."""

import asyncio
import base64
import contextlib
import functools
import hashlib
import hmac
import re
import subprocess
import sys
import threading
from collections.abc import Sequence
from pathlib import Path
from types import SimpleNamespace
from typing import Annotated, Any, cast

import anyio.from_thread
import msgspec
import pydantic
import pytest
import starlette.concurrency
import starlette.requests
from advanced_alchemy.config import EngineConfig, RoutingConfig
from advanced_alchemy.extensions.fastapi import (
    SQLAlchemyAsyncConfig as FastAPISQLAlchemyAsyncConfig,
)
from advanced_alchemy.extensions.fastapi import (
    SQLAlchemySyncConfig as FastAPISQLAlchemySyncConfig,
)
from fastapi import Body, Cookie, Depends, FastAPI, File, Form, Header, HTTPException, Query, Security, UploadFile
from fastapi.middleware.cors import CORSMiddleware
from fastapi.routing import APIRoute
from fastapi.security import APIKeyHeader, HTTPBearer, OAuth2PasswordBearer, SecurityScopes
from pydantic import BaseModel, ConfigDict, Field, field_serializer, field_validator
from pydantic_core import core_schema
from sqlalchemy import create_engine
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool
from starlette.authentication import AuthCredentials, AuthenticationBackend, requires
from starlette.background import BackgroundTask
from starlette.middleware import Middleware
from starlette.middleware.authentication import AuthenticationMiddleware
from starlette.responses import JSONResponse as StarletteJSONResponse
from starlette.responses import Response, StreamingResponse
from starlette.routing import Mount, Route, Router
from starlette.testclient import TestClient

from tests.unit.extensions._asgi_extension_contract import (
    AsgiExtensionContractSpec,
    assert_asgi_extension_contract,
    dispatch_asgi_http,
)
from vertebra._vertebra import AsgiProtocol, AsgiScope, Request
from vertebra._vertebra import Response as NativeResponse
from vertebra.agent.mcp.client import mcp_request_headers
from vertebra.agent.mcp.protocol import stateless_request_meta
from vertebra.agent.mcp.routes import AsgiMCPApp
from vertebra.extensions.alchemy import (
    create_async_alchemy_config,
    create_fastapi_alchemy,
    create_sync_alchemy_config,
)
from vertebra.extensions.broker import (
    AsyncBrokerTransport,
    BrokerConfig,
    SyncBrokerTransport,
)
from vertebra.extensions.django import (
    StructuredView as DjangoStructuredView,
)
from vertebra.extensions.django import (
    VertebraPlugin as DjangoVertebraPlugin,
)
from vertebra.extensions.fastapi import (
    AssetManifest,
    AuthenticatedPrincipal,
    CacheStore,
    ChannelsBackend,
    DirectRouteDispatcher,
    FastAPIOffloadMiddleware,
    JSONResponse,
    JWTAuthBackend,
    JWTAuthGuard,
    MemoryConfig,
    OpenAPIConfig,
    RateLimitGuard,
    RouteCompiler,
    SharedQueueBackend,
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
    compile_dependant_plan,
    execute_dependant_plan,
    get_vertebra_client_path,
    get_vertebra_client_vite_aliases,
    mcp_tool,
    mount_mcp_routes,
    offload_middlewares,
    vite_asset,
    vite_hmr_client,
)
from vertebra.extensions.fastapi.fastpath import (
    BUFFERED_RESPONSE_TYPES,
    CompiledRoute,
    dispatch_handler_direct,
)
from vertebra.extensions.flask import VertebraPlugin as FlaskVertebraPlugin
from vertebra.extensions.flask import vertebra_route
from vertebra.extensions.litestar.fastpath import (
    DirectRouteDispatcher as LitestarDirectRouteDispatcher,
)
from vertebra.extensions.litestar.router import ExtractedRoute as LitestarExtractedRoute
from vertebra.extensions.litestar.router import RouterTable as LitestarRouterTable
from vertebra.extensions.starlette import VertebraPlugin as StarletteVertebraPlugin
from vertebra.extensions.starlette.fastpath import serialize_buffered_response
from vertebra.extensions.web import threadpool as _web_threadpool
from vertebra.extensions.web.asgi_plugin import extract_fastapi_routes as extract_routes
from vertebra.framework.app import Vertebra
from vertebra.framework.frontend.vite import clear_vite_bridges
from vertebra.framework.queues import MemoryQueueBackend, task
from vertebra.framework.queues import (
    QueueService as FastAPIQueueService,
)
from vertebra.framework.queues import (
    attach_queue_service as attach_fastapi_queue_service,
)
from vertebra.framework.queues import (
    get_queue_service as get_fastapi_queue_service,
)
from vertebra.framework.queues import (
    queue_lifespan as fastapi_queue_lifespan,
)
from vertebra.server.mounts.spec import _instantiate_mount_runners
from vertebra.server.routing.compiled import get_attached_fastpath, resolve_fastpath_provider
from vertebra.server.routing.direct import attach_framework_fastpath
from vertebra.utils.serializers import decode_json, encode_json_bytes
from vertebra.utils.serializers import pydantic as _pydantic_mod
from vertebra.utils.serializers.pydantic import get_pydantic_type_adapter


class _OrderInput(msgspec.Struct, frozen=True, gc=False):
    sku: str
    quantity: int


class _OrderOutput(msgspec.Struct, frozen=True, gc=False):
    order_id: int
    sku: str
    quantity: int
    tenant: str


class _MockDepends:
    def __init__(self, dependency: Any, *, use_cache: bool = True) -> None:
        self.dependency = dependency
        self.use_cache = use_cache


def _make_mock_fastapi_app() -> tuple[Any, Any]:
    call_counter = {"tenant": 0}

    async def get_tenant(request: Any) -> str:
        call_counter["tenant"] += 1
        return str(request.query_params.get("tenant", "acme"))

    tenant_dep: Any = _MockDepends(get_tenant)

    async def get_auth_context(tenant: str = tenant_dep) -> dict[str, str]:
        return {"tenant": tenant, "role": "admin"}

    auth_dep: Any = _MockDepends(get_auth_context)

    @mcp_tool(name="create_order", description="Create an order")
    async def create_order(
        order_id: int,
        payload: _OrderInput,
        tenant: str = tenant_dep,
        ctx: dict[str, str] = auth_dep,
    ) -> _OrderOutput:
        return _OrderOutput(
            order_id=order_id,
            sku=payload.sku,
            quantity=payload.quantity,
            tenant=f"{tenant}:{ctx['role']}",
        )

    routes = [
        SimpleNamespace(
            path="/orders/{order_id:int}",
            endpoint=create_order,
            methods=["POST"],
            status_code=201,
            name="create_order",
            dependant=None,
            body_field=SimpleNamespace(name="payload", type_=_OrderInput),
            response_field=None,
        )
    ]
    app = SimpleNamespace(
        routes=routes,
        user_middleware=[],
        exception_handlers={},
        dependency_overrides={},
        openapi_url="/openapi.json",
        openapi=lambda: {"openapi": "3.1.0", "info": {"title": "Orders API", "version": "1.0.0"}, "paths": {}},
        state=SimpleNamespace(),
        router=SimpleNamespace(routes=routes, default_response_class=None),
    )
    return app, call_counter


async def test_fastapi_plugin_compiled_dependant_and_zero_copy_fastpath() -> None:
    """Verify VertebraPlugin flattens Depends() DAG, caches sub-dependencies, and decodes msgspec zero-copy."""
    app, call_counter = _make_mock_fastapi_app()
    plugin = VertebraPlugin(
        app,
        config=VertebraConfig(
            enable_health_endpoint=True,
            openapi_config=OpenAPIConfig(swagger=SwaggerDocsConfig(path="/swagger")),
            webmcp_config=WebMCPConfig(enabled=True),
        ),
    )

    assert app.router.default_response_class is JSONResponse
    assert plugin.offload_plan is not None
    initial_openapi = plugin.offload_plan.openapi
    assert initial_openapi is None
    plugin.ensure_finalized(app)
    assert plugin.offload_plan is not None
    assert plugin.offload_plan.openapi is not None
    assert plugin.offload_plan.openapi.schema_path == "/openapi.json"

    compiler = RouteCompiler()
    table = compiler.compile(app)
    matched = table.match("POST", "/orders/77")
    assert matched is not None

    compiled_route = plugin.compiled_routes[matched.handler_id]
    assert compiled_route.dependant_plan is not None
    assert compiled_route.dependant_plan.has_generator_dependencies is False
    assert len(compiled_route.dependant_plan.nodes) == 2

    fastpath: DirectRouteDispatcher = app.__vertebra_fastpath__
    scope = AsgiScope.from_parts(
        method="POST",
        path="/orders/77",
        query_string="tenant=globex",
        body=b'{"sku":"GPU-H200","quantity":4}',
    )

    async def noop_receive() -> dict[str, Any]:
        raise AssertionError("receive() must not be called when AsgiScope has body bytes")

    async def noop_send(_msg: dict[str, Any]) -> None:
        return None

    res = await fastpath.dispatch(scope, noop_receive, noop_send)
    assert res is not None
    status, _headers, body = res
    assert status == 201
    decoded = decode_json(bytes(body), type=_OrderOutput)
    assert decoded == _OrderOutput(order_id=77, sku="GPU-H200", quantity=4, tenant="globex:admin")
    assert call_counter["tenant"] == 1


async def test_compiled_dependant_generator_and_overrides() -> None:
    """Verify CompiledDependantPlan handles generator dependencies and dependency_overrides."""
    events: list[str] = []

    async def db_session() -> Any:
        events.append("open")
        try:
            yield "session_live"
        finally:
            events.append("close")

    dep_tree = SimpleNamespace(
        dependencies=(
            SimpleNamespace(
                name="db",
                call=db_session,
                cache_key=(db_session, ()),
                use_cache=True,
                dependencies=(),
                security_requirements=(),
            ),
        ),
        security_requirements=(),
    )
    plan = compile_dependant_plan(dep_tree)
    assert plan is not None
    assert plan.has_generator_dependencies is True

    async with contextlib.AsyncExitStack() as stack:
        resolved = await execute_dependant_plan(
            plan,
            request=SimpleNamespace(),
            path_params={},
            query_params={},
            exit_stack=stack,
        )
        assert resolved == {"db": "session_live"}
        assert events == ["open"]
    assert events == ["open", "close"]

    resp = JSONResponse({"hello": "world"}, status_code=202)
    assert resp.status_code == 202
    assert resp.body == b'{"hello":"world"}'
    offloaded = offload_middlewares(_make_mock_fastapi_app()[0])
    assert offloaded.openapi is not None


async def test_fastapi_fastpath_lazy_request_inline_sync_and_send_raw_response(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify FastAPI DirectRouteDispatcher skips Request instantiation when unneeded, runs sync in threadpool by default, supports inline opt-out, and uses send_raw_response."""
    caller_tid = threading.get_ident()
    observed_tids: dict[str, int] = {}

    def sync_inline_item(item_id: int) -> dict[str, int]:
        observed_tids["inline"] = threading.get_ident()
        return {"item_id": item_id}

    cast("Any", sync_inline_item).__vertebra_sync_to_thread__ = False

    def sync_default_threaded_item(item_id: int) -> dict[str, int]:
        observed_tids["threaded"] = threading.get_ident()
        return {"item_id": item_id}

    routes = [
        SimpleNamespace(
            path="/inline/{item_id:int}",
            endpoint=sync_inline_item,
            methods=["GET"],
            status_code=200,
            name="sync_inline_item",
            dependant=None,
            body_field=None,
            response_field=None,
        ),
        SimpleNamespace(
            path="/threaded/{item_id:int}",
            endpoint=sync_default_threaded_item,
            methods=["GET"],
            status_code=200,
            name="sync_default_threaded_item",
            dependant=None,
            body_field=None,
            response_field=None,
        ),
    ]
    app = SimpleNamespace(
        routes=routes,
        user_middleware=[],
        exception_handlers={},
        dependency_overrides={},
        openapi_url="/openapi.json",
        openapi=lambda: {"openapi": "3.1.0", "info": {"title": "Sync API", "version": "1.0.0"}, "paths": {}},
        state=SimpleNamespace(),
        router=SimpleNamespace(routes=routes, default_response_class=None),
    )
    plugin = VertebraPlugin(app)
    fastpath: DirectRouteDispatcher = app.__vertebra_fastpath__

    inline_route = next(r for r in plugin.compiled_routes.values() if r.path_template == "/inline/{item_id:int}")
    assert inline_route.needs_request is False

    def _forbid_request(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("starlette.requests.Request must not be instantiated when needs_request is False")

    monkeypatch.setattr(starlette.requests, "Request", _forbid_request)

    async def fallback_app(_scope: Any, _receive: Any, _send: Any) -> None:
        raise AssertionError("fallback_app must not be called")

    wrapped = fastpath.wrap_asgi(fallback_app)
    inline_result = await dispatch_asgi_http(
        wrapped, method="GET", path="/api/inline/12", root_path="/api", use_raw_sender=True
    )
    assert [call[0] for call in inline_result.raw_calls] == [200]
    assert observed_tids["inline"] == caller_tid
    assert inline_result.json() == {"item_id": 12}

    threaded_result = await dispatch_asgi_http(wrapped, method="GET", path="/threaded/15")
    assert observed_tids["threaded"] != caller_tid
    assert threaded_result.json() == {"item_id": 15}


async def test_multi_framework_stacked_app_mount_auto_attaches_fastpath() -> None:
    """Verify Vertebra.mount() and _instantiate_mount_runners auto-attach stacked FastPaths across Litestar, FastAPI, Starlette, Flask, and Django."""

    async def ls_handler(item_id: int) -> dict[str, Any]:
        return {"fw": "litestar", "id": item_id}

    ls_handler_obj = SimpleNamespace(
        fn=ls_handler,
        status_code=200,
        media_type="application/json",
        sync_to_thread=False,
        guards=(),
        middleware=(),
        exception_handlers={},
        opt={},
    )
    ls_table = LitestarRouterTable(
        {
            901: LitestarExtractedRoute(
                handler_id=901,
                method="GET",
                path_template="/items/{item_id}",
                matchit_path="/items/{item_id}",
                route=SimpleNamespace(),
                route_handler=ls_handler_obj,
                kwargs_model=None,
                param_types={"item_id": "int"},
                regex_pattern=re.compile(r"^/items/(?P<item_id>[^/]+)$"),
            )
        }
    )

    async def litestar_app(_scope: Any, _receive: Any, _send: Any) -> None:
        raise AssertionError("Litestar fallback must not be called")

    cast("Any", litestar_app).__vertebra_fastpath__ = LitestarDirectRouteDispatcher(ls_table)

    fastapi_app, _ = _make_mock_fastapi_app()
    VertebraPlugin(fastapi_app)

    async def st_item(request: Any) -> dict[str, Any]:
        return {"fw": "starlette", "id": int(request.path_params["item_id"])}

    st_routes = [
        SimpleNamespace(
            path="/items/{item_id:int}",
            endpoint=st_item,
            methods=["GET"],
            name="st_item",
        )
    ]

    class _StarletteApp:
        def __init__(self) -> None:
            self.routes = st_routes
            self.user_middleware: list[Any] = []
            self.exception_handlers: dict[Any, Any] = {}
            self.state = SimpleNamespace()
            self.router = SimpleNamespace(routes=st_routes)

        async def __call__(self, _scope: Any, _receive: Any, _send: Any) -> None:
            raise AssertionError("Starlette fallback must not be called")

    starlette_app = _StarletteApp()
    StarletteVertebraPlugin(starlette_app)

    def fl_item(item_id: int) -> dict[str, Any]:
        return {"fw": "flask", "id": item_id}

    vertebra_route(fl_item, status_code=200)

    class _FlaskRule:
        def __init__(self) -> None:
            self.rule = "/items/<int:item_id>"
            self.endpoint = "fl_item"
            self.methods = {"GET"}

    class _FlaskURLMap:
        def iter_rules(self) -> list[_FlaskRule]:
            return [_FlaskRule()]

    class _FlaskApp:
        def __init__(self) -> None:
            self.name = "stacked_flask"
            self.url_map = _FlaskURLMap()
            self.view_functions = {"fl_item": fl_item}
            self.config: dict[str, Any] = {}
            self.extensions: dict[str, Any] = {}

        def wsgi_app(self, _environ: Any, start_response: Any) -> list[bytes]:
            start_response("404 Not Found", [("content-type", "text/plain")])
            return [b"not-found"]

        def __call__(self, environ: Any, start_response: Any) -> Any:
            return self.wsgi_app(environ, start_response)

    flask_app = _FlaskApp()
    FlaskVertebraPlugin(flask_app)

    class _DjangoItemView(DjangoStructuredView):
        def get(self, request: Request, item_id: int) -> dict[str, Any]:
            assert request.method == "GET"
            return {"fw": "django", "id": item_id}

    class _DjangoPattern:
        def __init__(self) -> None:
            self.pattern = SimpleNamespace(_route="items/<int:item_id>/", _regex=None)
            self.callback = _DjangoItemView.as_view()
            self.name = "dj_item"

    dj_plugin = DjangoVertebraPlugin(urlpatterns=[_DjangoPattern()])

    root_app = Vertebra()
    root_app.mount("/litestar", litestar_app)
    root_app.mount("/fastapi", fastapi_app)
    root_app.mount("/starlette", starlette_app)
    root_app.mount("/flask", flask_app, protocol="wsgi")
    root_app.mount("/django", dj_plugin, protocol="wsgi")

    fastapi_provider = resolve_fastpath_provider(fastapi_app)
    assert fastapi_provider is not None and fastapi_provider.name == "fastapi"
    starlette_provider = resolve_fastpath_provider(starlette_app)
    assert starlette_provider is not None and starlette_provider.name == "starlette"

    mount_runners = {prefix: (runner, proto) for prefix, runner, proto in _instantiate_mount_runners(root_app.mounts)}
    assert all(
        getattr(mount_runners[p][0], "__vertebra_fastpath_attached__", False) is True
        for p in ("/litestar", "/fastapi", "/starlette", "/flask", "/django")
    )

    wrapped_once = attach_framework_fastpath(litestar_app, mount_prefix="/litestar", protocol="asgi")
    assert attach_framework_fastpath(wrapped_once, mount_prefix="/litestar", protocol="asgi") is wrapped_once

    ls_runner = mount_runners["/litestar"][0]
    ls_resp = await ls_runner.handle_path("/litestar/items/42")
    assert ls_resp.status == 200
    assert decode_json(ls_resp.body) == {"fw": "litestar", "id": 42}

    fa_runner = mount_runners["/fastapi"][0]
    fa_resp = await fa_runner.handle_path(
        "/fastapi/orders/77",
        method="POST",
        query="tenant=acme",
        body=b'{"sku":"GPU","quantity":2}',
    )
    assert fa_resp.status == 201
    assert decode_json(fa_resp.body)["order_id"] == 77

    st_runner = mount_runners["/starlette"][0]
    st_resp = await st_runner.handle_path("/starlette/items/42")
    assert st_resp.status == 200
    assert decode_json(st_resp.body) == {"fw": "starlette", "id": 42}

    fl_runner = mount_runners["/flask"][0]
    fl_resp = fl_runner.handle_request(Request.from_parts("GET", "/flask/items/42"))
    assert fl_resp.status == 200
    assert decode_json(bytes(fl_resp.body)) == {"fw": "flask", "id": 42}

    dj_runner = mount_runners["/django"][0]
    dj_resp = dj_runner.handle_request(Request.from_parts("GET", "/django/items/42/"))
    assert dj_resp.status == 200
    assert decode_json(bytes(dj_resp.body)) == {"fw": "django", "id": 42}


async def test_fastapi_mount_mcp_routes_uses_shared_asgi_mcp_app() -> None:
    """FastAPI mount_mcp_routes shares AsgiMCPApp over MCPCore with 2026-07-28 HTTP semantics."""
    app, _ = _make_mock_fastapi_app()
    reg = mount_mcp_routes(app)
    assert reg.get_spec("create_order") is not None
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

    resp_list = await post("tools/list")
    assert resp_list.status == 200
    tools_payload = decode_json(resp_list.body)
    assert any(t["name"] == "create_order" for t in tools_payload["result"]["tools"])

    proto_get = AsgiProtocol(b"")
    await mcp_app(AsgiScope.from_parts(method="GET", path="/mcp"), proto_get.receive, proto_get.send)
    assert proto_get.take_response().status == 405

    resp_origin = await post(
        "tools/list", request_id=2, extra_headers={"host": "api.example.com", "origin": "https://attacker.example.com"}
    )
    assert resp_origin.status == 403

    resp_notify = await post("notifications/cancelled", request_id=None)
    assert resp_notify.status == 202
    assert bytes(resp_notify.body) == b""


def test_fastapi_compiled_route_base_attachment_and_buffered_response_types() -> None:
    """FastAPI plugin attaches __vertebra_fastpath__ and supports exact BUFFERED_RESPONSE_TYPES."""
    app, _ = _make_mock_fastapi_app()
    VertebraPlugin(app)
    assert get_attached_fastpath(app) is not None

    assert JSONResponse in BUFFERED_RESPONSE_TYPES
    assert StarletteJSONResponse in BUFFERED_RESPONSE_TYPES
    assert Response in BUFFERED_RESPONSE_TYPES

    json_resp = JSONResponse({"fast": True}, status_code=201)
    serialized = serialize_buffered_response(json_resp)
    assert serialized is not None
    assert serialized[0] == 201
    assert serialized[2] is json_resp.body

    class _CustomJSONResponse(JSONResponse):
        pass

    assert _CustomJSONResponse not in BUFFERED_RESPONSE_TYPES
    assert serialize_buffered_response(_CustomJSONResponse({"fast": False})) is None


async def test_fastapi_queue_extension() -> None:
    """Verify FastAPI attach_queue_service, get_queue_service, and queue_lifespan."""
    app, _ = _make_mock_fastapi_app()
    qsvc = attach_fastapi_queue_service(app, FastAPIQueueService(backend=MemoryQueueBackend()))
    assert get_fastapi_queue_service(app) is qsvc

    ran: list[int] = []

    def compute(x: int) -> int:
        ran.append(x)
        return x + 10

    qsvc.register(task(lane="io")(compute))
    await qsvc.enqueue("compute", 5)

    async with fastapi_queue_lifespan(app, run_worker=False) as svc:
        assert svc is qsvc
        assert await svc.drain_once(("io",)) == [15]
        assert ran == [5]


@pytest.mark.parametrize("is_async", [False, True])
@pytest.mark.parametrize(
    ("connection_string", "use_routing", "use_engine"),
    [
        (None, False, False),
        ("", False, False),
        ("   ", False, False),
        ("sqlite:///:memory:", True, False),
        ("sqlite:///:memory:", False, True),
        (None, True, True),
        ("sqlite:///:memory:", True, True),
    ],
)
def test_alchemy_config_rejects_missing_or_conflicting_sources(
    is_async: bool,
    connection_string: str | None,
    use_routing: bool,
    use_engine: bool,
) -> None:
    """Verify Alchemy config factories require exactly one source among URL, routing_config, or engine_instance."""
    routing_cfg = RoutingConfig(engines={"default": ["sqlite+vtb:///:memory:"]}) if use_routing else None
    engine = (
        (create_async_engine("sqlite+vtb_async:///:memory:") if is_async else create_engine("sqlite+vtb:///:memory:"))
        if use_engine
        else None
    )
    try:
        with pytest.raises(ValueError):
            if is_async:
                create_async_alchemy_config(
                    connection_string,
                    routing_config=routing_cfg,
                    engine_instance=cast("Any", engine),
                )
            else:
                create_sync_alchemy_config(
                    connection_string,
                    routing_config=routing_cfg,
                    engine_instance=cast("Any", engine),
                )
    finally:
        if engine is not None:
            if is_async:
                asyncio.run(cast("Any", engine).dispose())
            else:
                cast("Any", engine).dispose()


@pytest.mark.parametrize("is_async", [False, True])
def test_alchemy_config_rejects_unknown_framework(is_async: bool) -> None:
    """Verify Alchemy config factories reject unsupported framework hosts with ValueError."""
    with pytest.raises(ValueError, match="Unsupported framework host"):
        if is_async:
            create_async_alchemy_config("sqlite+vtb_async:///:memory:", framework=cast("Any", "django"))
        else:
            create_sync_alchemy_config("sqlite+vtb:///:memory:", framework=cast("Any", "django"))


@pytest.mark.parametrize("is_async", [False, True])
def test_alchemy_config_preserves_explicit_pool_settings_with_broker(is_async: bool) -> None:
    """Verify explicit pool_pre_ping, pool_recycle=None, and poolclass survive even when a broker is provided."""
    broker = (
        AsyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0))
        if is_async
        else SyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0))
    )
    explicit_engine_cfg = EngineConfig(pool_pre_ping=False, pool_recycle=cast("Any", None), poolclass=NullPool)
    try:
        cfg = (
            create_async_alchemy_config(
                "postgresql+vtb_async://user:pass@localhost/appdb",
                framework="fastapi",
                broker=broker,
                engine_config=explicit_engine_cfg,
            )
            if is_async
            else create_sync_alchemy_config(
                "postgresql+vtb://user:pass@localhost/appdb",
                framework="fastapi",
                broker=broker,
                engine_config=explicit_engine_cfg,
            )
        )
        assert cfg.engine_config.pool_pre_ping is False
        pool_recycle: object = cfg.engine_config.pool_recycle
        assert pool_recycle is None
        assert cfg.engine_config.poolclass is NullPool
    finally:
        if isinstance(broker, AsyncBrokerTransport):
            asyncio.run(broker.close())
        else:
            broker.close()


def test_fastapi_alchemy_factory_and_app_binding() -> None:
    """Verify FastAPI Alchemy config factories build FastAPI configs and attach AdvancedAlchemy to FastAPI."""
    with pytest.raises(ValueError, match="at least one configuration"):
        create_fastapi_alchemy()

    async_cfg = create_async_alchemy_config("sqlite+vtb_async:///:memory:", framework="fastapi")
    sync_cfg = create_sync_alchemy_config("sqlite+vtb:///:memory:", framework="fastapi")
    assert isinstance(async_cfg, FastAPISQLAlchemyAsyncConfig)
    assert isinstance(sync_cfg, FastAPISQLAlchemySyncConfig)

    app = FastAPI()
    ext = create_fastapi_alchemy(async_cfg, app=app)
    assert ext.config == [async_cfg]
    assert async_cfg.app is app

    routed_cfg = create_sync_alchemy_config(
        framework="fastapi",
        routing_config=RoutingConfig(engines={"default": ["sqlite+vtb:///:memory:"]}),
    )
    assert isinstance(routed_cfg, FastAPISQLAlchemySyncConfig)
    assert routed_cfg.routing_config is not None


class _PydanticItem(BaseModel):
    name: str
    qty: int = 1


class _AltPydanticItem(BaseModel):
    code: str
    active: bool = True


@pydantic.dataclasses.dataclass
class _PydanticDataclassItem:
    sku: str
    qty: int

    @field_validator("sku")
    @classmethod
    def _validate_sku(cls, value: str) -> str:
        stripped = value.strip()
        if not stripped:
            raise ValueError("sku must not be empty")
        return stripped

    @field_serializer("sku")
    def _serialize_sku(self, value: str) -> str:
        return value.upper()


class _CustomCoreSchemaBody:
    """Custom non-BaseModel type exposing Pydantic v2 __get_pydantic_core_schema__."""

    def __init__(self, label: str) -> None:
        self.label = label

    @classmethod
    def __get_pydantic_core_schema__(cls, _source_type: Any, _handler: Any) -> core_schema.CoreSchema:
        dict_schema = core_schema.no_info_after_validator_function(
            cls._from_dict,
            core_schema.typed_dict_schema(
                {
                    "label": core_schema.typed_dict_field(core_schema.str_schema(min_length=2)),
                }
            ),
        )
        return core_schema.json_or_python_schema(
            json_schema=dict_schema,
            python_schema=core_schema.union_schema([core_schema.is_instance_schema(cls), dict_schema]),
            serialization=core_schema.plain_serializer_function_ser_schema(
                lambda inst: {"label": inst.label},
            ),
        )

    @classmethod
    def _from_dict(cls, value: Any) -> "_CustomCoreSchemaBody":
        if isinstance(value, cls):
            return value
        if isinstance(value, dict):
            return cls(label=str(value["label"]))
        raise TypeError("expected mapping payload")


def _build_hs256_jwt(claims: dict[str, Any], secret: bytes) -> str:
    header_b64 = base64.urlsafe_b64encode(b'{"alg":"HS256","typ":"JWT"}').rstrip(b"=")
    payload_bytes = msgspec.json.encode(claims)
    payload_b64 = base64.urlsafe_b64encode(payload_bytes).rstrip(b"=")
    signing_input = header_b64 + b"." + payload_b64
    sig_b64 = base64.urlsafe_b64encode(hmac.new(secret, signing_input, hashlib.sha256).digest()).rstrip(b"=")
    return (signing_input + b"." + sig_b64).decode("ascii")


def test_fastapi_plugin_real_app_testclient_lifespan_cors_openapi_and_idempotency() -> None:
    """Verify VertebraPlugin.init_app wraps lifespan, installs ASGI offload middleware once, and preserves handlers."""
    lifecycle_events: list[str] = []

    @contextlib.asynccontextmanager
    async def custom_lifespan(_app: FastAPI) -> Any:
        lifecycle_events.append("startup")
        try:
            yield {"lifespan_marker": "active"}
        finally:
            lifecycle_events.append("shutdown")

    app = FastAPI(title="Vertebra FastAPI Test", lifespan=custom_lifespan)
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["https://app.example.com"],
        allow_methods=["GET", "POST"],
        allow_headers=["Authorization", "Content-Type"],
        allow_credentials=True,
    )

    def get_tenant(tenant: str = "default") -> str:
        return tenant

    @app.post("/items/{item_id}")
    async def create_item(
        item_id: int,
        payload: _PydanticItem,
        tenant: str = Depends(get_tenant),
    ) -> dict[str, Any]:
        return {"item_id": item_id, "name": payload.name, "qty": payload.qty, "tenant": tenant}

    @app.get("/boom")
    async def raise_boom() -> dict[str, str]:
        raise ValueError("custom failure")

    @app.exception_handler(ValueError)
    async def handle_value_error(_request: Any, exc: ValueError) -> StarletteJSONResponse:
        return StarletteJSONResponse({"error": str(exc)}, status_code=418)

    plugin = VertebraPlugin()
    plugin.init_app(app)
    plugin.init_app(app)

    vertebra_middlewares = [mw for mw in app.user_middleware if mw.cls is cast("Any", FastAPIOffloadMiddleware)]
    assert len(vertebra_middlewares) == 1
    assert lifecycle_events == []

    with TestClient(app) as client:
        assert lifecycle_events == ["startup"]
        assert plugin.offload_plan is not None
        assert plugin.offload_plan.cors is not None
        assert plugin.offload_plan.openapi is not None

        preflight = client.options(
            "/items/10",
            headers={
                "Origin": "https://app.example.com",
                "Access-Control-Request-Method": "POST",
                "Access-Control-Request-Headers": "Content-Type",
            },
        )
        assert preflight.status_code == 204
        assert preflight.headers["access-control-allow-origin"] == "https://app.example.com"
        assert preflight.headers["access-control-allow-credentials"] == "true"

        schema_resp = client.get("/openapi.json", headers={"Origin": "https://app.example.com"})
        assert schema_resp.status_code == 200
        etag = schema_resp.headers["etag"]
        assert "/items/{item_id}" in schema_resp.json()["paths"]
        assert schema_resp.headers["access-control-allow-origin"] == "https://app.example.com"

        cached_resp = client.get("/openapi.json", headers={"If-None-Match": etag})
        assert cached_resp.status_code == 304
        assert cached_resp.content == b""

        created = client.post("/items/42?tenant=globex", json={"name": "widget", "qty": 3})
        assert created.status_code == 200
        assert created.json() == {"item_id": 42, "name": "widget", "qty": 3, "tenant": "globex"}

        boom = client.get("/boom")
        assert boom.status_code == 418
        assert boom.json() == {"error": "custom failure"}

    assert lifecycle_events == ["startup", "shutdown"]


def test_fastapi_plugin_testclient_fastpath_direct_dispatch() -> None:
    """Verify TestClient dispatches middleware-free FastAPI routes through DirectRouteDispatcher and OpenAPI ETag cache."""
    app = FastAPI(title="DirectRouteDispatcher Direct App")
    plugin = VertebraPlugin()
    plugin.init_app(app)

    def resolve_scope(tag: str = "base") -> str:
        return tag

    @app.post("/orders/{order_id}")
    async def submit_order(
        order_id: int,
        payload: _PydanticItem,
        tag: str = Depends(resolve_scope),
    ) -> dict[str, Any]:
        return {"order_id": order_id, "name": payload.name, "tag": tag}

    with TestClient(app) as client:
        assert plugin.fastpath is not None
        assert plugin.router_table is not None
        matched = plugin.router_table.match("POST", "/orders/99")
        assert matched is not None
        compiled = plugin.compiled_routes[matched.handler_id]
        assert compiled.is_bypass_eligible is True

        resp = client.post("/orders/99?tag=turbo", json={"name": "ssd", "qty": 2})
        assert resp.status_code == 200
        assert resp.json() == {"order_id": 99, "name": "ssd", "tag": "turbo"}

        schema_resp = client.get("/openapi.json")
        assert schema_resp.status_code == 200
        assert "/orders/{order_id}" in schema_resp.json()["paths"]
        not_modified = client.get("/openapi.json", headers={"If-None-Match": schema_resp.headers["etag"]})
        assert not_modified.status_code == 304


@pytest.mark.parametrize(
    "submodule",
    [
        "plugin",
        "fastpath",
        "dependencies",
    ],
)
def test_fastapi_subprocess_import_isolation_and_missing_dependency(submodule: str) -> None:
    """Verify vertebra.extensions.fastapi imports cleanly without Starlette/Litestar extensions or FastAPI installed."""
    script = (
        "import importlib, sys\n"
        "from types import SimpleNamespace\n"
        "from vertebra.typing import MissingDependencyError\n"
        "for mod in (\n"
        "    'fastapi', 'fastapi.responses', 'starlette', 'starlette.routing', 'starlette.responses',\n"
        "    'starlette.requests', 'litestar', 'litestar_queues',\n"
        "    'vertebra.extensions.starlette', 'vertebra.extensions.litestar'\n"
        "):\n"
        "    sys.modules[mod] = None\n"
        "pkg = importlib.import_module('vertebra.extensions.fastapi')\n"
        f"sub = importlib.import_module('vertebra.extensions.fastapi.{submodule}')\n"
        "assert sub is not None\n"
        "fastpath_base = importlib.import_module('vertebra.extensions.web.fastpath_base')\n"
        "assert isinstance(fastpath_base.BUFFERED_RESPONSE_TYPES, frozenset)\n"
        "assert hasattr(pkg, 'SharedQueueBackend')\n"
        "cross = [m for m in sys.modules if m.startswith(('vertebra.extensions.starlette', 'vertebra.extensions.litestar')) and sys.modules[m] is not None]\n"
        "assert not cross, f'Unexpected cross-imports: {cross}'\n"
        "docs_mod = importlib.import_module('vertebra.extensions.web.docs')\n"
        "for fn in (\n"
        "    lambda: pkg.mount_mcp_routes(SimpleNamespace()),\n"
        "    lambda: getattr(pkg, 'JSONResponse'),\n"
        "    lambda: pkg.mount_docs_routes(SimpleNamespace(routes=[])),\n"
        "    lambda: docs_mod.mount_starlette_health_endpoint(SimpleNamespace(routes=[]), '/health'),\n"
        "):\n"
        "    try:\n"
        "        fn()\n"
        "    except MissingDependencyError:\n"
        "        pass\n"
        "    else:\n"
        "        raise AssertionError('Expected MissingDependencyError when fastapi is blocked')\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"stdout={proc.stdout}\nstderr={proc.stderr}"


async def test_fastapi_feature_adapters_neutral_roundtrips(tmp_path: Path) -> None:
    """Verify FastAPI Vite, storage, security, cache store, and channels adapters via neutral modules."""
    clear_vite_bridges()
    app = FastAPI()

    manifest_file = tmp_path / "manifest.json"
    manifest_file.write_text(
        '{"src/main.ts":{"file":"assets/main-abc123.js","isEntry":true,"css":["assets/main-def456.css"]}}',
        encoding="utf-8",
    )
    manifest = AssetManifest.from_file(manifest_file)
    vite_ext = ViteExtension(
        config=ViteConfig(asset_url="/static/"),
        manifest=manifest,
    )
    vite_ext.init_app(app)
    assert app.state.vite is vite_ext
    tags = vite_ext.asset_tags("src/main.ts")
    assert "/static/assets/main-abc123.js" in tags
    assert "/static/assets/main-def456.css" in tags
    assert vite_ext.hmr_client_tag() == ""
    assert vite_asset("src/main.ts")
    assert vite_hmr_client() == ""
    assert get_vertebra_client_path().name == "vertebra-client"
    assert "@vertebra/client" in get_vertebra_client_vite_aliases()

    storage = attach_storage(app, SyncStorageRegistry(default_store=MemoryConfig()))
    assert isinstance(storage, SyncStorageRegistry)
    store_backend = storage.get()
    store_backend.put("hello.txt", b"fastapi-storage")
    assert store_backend.get("hello.txt") == b"fastapi-storage"

    secret = b"test-token-placeholder-secret-32"
    token = _build_hs256_jwt({"sub": "user-1", "scope": "read write", "exp": 4_102_444_800}, secret)
    auth_backend = JWTAuthBackend(secret)
    assert isinstance(auth_backend, AuthenticationBackend)
    auth_result = await auth_backend.authenticate(SimpleNamespace(headers={"authorization": f"Bearer {token}"}))
    assert auth_result is not None
    creds, principal = auth_result
    assert isinstance(creds, AuthCredentials)
    assert tuple(creds.scopes) == ("read", "write")
    assert isinstance(principal, AuthenticatedPrincipal)
    assert principal.sub == "user-1"
    assert JWTAuthGuard(secret).verify_token(token).sub == "user-1"

    limiter = RateLimitGuard(capacity=1, refill_rate=0.0)
    assert limiter.allow("client-a") is True
    assert limiter.allow("client-a") is False

    cache = attach_cache_store(app, CacheStore(key_prefix="fastapi-test"))
    cache.set_sync("sync-key", "sync-val", expires_in=30)
    assert cache.get_sync("sync-key") == b"sync-val"
    await cache.set("async-key", b"async-val", expires_in=30)
    assert await cache.get("async-key") == b"async-val"
    await cache.delete_all()
    assert await cache.get("async-key") is None

    channels = attach_channels(app)
    assert isinstance(channels, ChannelsBackend)
    await channels.on_startup()
    try:
        received: list[bytes] = []

        async def _consume() -> None:
            async with channels.subscription(["events"]) as stream:
                async for msg in stream:
                    received.append(msg.data)
                    break

        consumer = asyncio.create_task(_consume())
        await asyncio.sleep(0)
        await channels.publish(b"ping", ["events"])
        await asyncio.wait_for(consumer, timeout=2.0)
        assert received == [b"ping"]
    finally:
        await channels.on_shutdown()
    assert SharedQueueBackend is not None


@pytest.mark.parametrize(
    ("backend_kwargs", "claims", "expected_subject"),
    [
        pytest.param(
            {"issuer": "https://auth.example.test", "audience": "orders-api"},
            {"iss": "https://auth.example.test", "aud": "orders-api"},
            "user-1",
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
async def test_fastapi_jwt_auth_backend_checks_issuer_and_audience(
    backend_kwargs: dict[str, Any], claims: dict[str, Any], expected_subject: str | None
) -> None:
    """JWTAuthBackend passes issuer and audience to JWTAuthGuard and refuses tokens for another issuer or audience."""
    secret = b"test-token-placeholder-secret-32"
    token = _build_hs256_jwt({"sub": "user-1", "exp": 4_102_444_800, **claims}, secret)
    backend = JWTAuthBackend(secret, **backend_kwargs)
    result = await backend.authenticate(SimpleNamespace(headers={"authorization": f"Bearer {token}"}))
    assert (result[1].sub if result is not None else None) == expected_subject


class _UserPublic(BaseModel):
    model_config = ConfigDict(from_attributes=True, populate_by_name=True)

    user_name: str = Field(alias="userName")
    email: str | None = None
    role: str = "member"


class _UserInDB(_UserPublic):
    hashed_password: str


def test_fastapi_fastpath_response_model_filtering_strips_private_fields() -> None:
    """DirectRouteDispatcher enforces response_model validation and include/exclude/alias/none/unset/defaults filters."""
    app = FastAPI()

    @app.get("/dict-user", response_model=_UserPublic, response_model_exclude={"role"})
    async def get_dict_user() -> Any:
        return {"userName": "alice", "email": "a@example.com", "role": "admin", "hashed_password": "secret"}

    @app.get(
        "/sub-user",
        response_model=_UserPublic,
        response_model_by_alias=False,
        response_model_exclude_none=True,
    )
    async def get_sub_user() -> Any:
        return _UserInDB(userName="bob", email=None, hashed_password="secret")

    @app.get("/unset-user", response_model=_UserPublic, response_model_exclude_unset=True)
    async def get_unset_user() -> Any:
        return _UserPublic(userName="carol")

    @app.get("/include-user", response_model=_UserPublic, response_model_include={"user_name"})
    async def get_include_user() -> Any:
        return {"userName": "dave", "email": "d@example.com", "hashed_password": "secret"}

    @app.get("/defaults-user", response_model=_UserPublic, response_model_exclude_defaults=True)
    async def get_defaults_user() -> Any:
        return _UserPublic(userName="erin", role="member")

    plugin = VertebraPlugin(app)
    with TestClient(app) as client:
        assert plugin.fastpath is not None
        assert client.get("/dict-user").json() == {"userName": "alice", "email": "a@example.com"}
        assert client.get("/sub-user").json() == {"user_name": "bob", "role": "member"}
        assert client.get("/unset-user").json() == {"userName": "carol"}
        assert client.get("/include-user").json() == {"userName": "dave"}
        assert client.get("/defaults-user").json() == {"userName": "erin"}


async def test_fastapi_offload_middleware_streaming_single_execution_and_cors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FastAPIOffloadMiddleware executes StreamingResponse once, injects CORS headers, and avoids double dispatch."""
    app = FastAPI()
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["https://ui.example.com"],
        allow_methods=["GET"],
        allow_headers=["*"],
    )
    hits = {"stream": 0, "bg": 0}

    @app.get("/stream")
    async def stream_items() -> StreamingResponse:
        hits["stream"] += 1

        async def _gen() -> Any:
            yield b"chunk-1-"
            yield b"chunk-2"

        return StreamingResponse(_gen(), media_type="text/plain")

    async def _on_bg() -> None:
        hits["bg"] += 1

    @app.get("/with-bg")
    async def with_bg() -> Response:
        hits["stream"] += 1
        return Response(content=b"done", media_type="text/plain", background=BackgroundTask(_on_bg))

    plugin = VertebraPlugin(app)
    plugin.ensure_finalized(app)
    assert attach_framework_fastpath(app, protocol="asgi") is app

    next_calls = 0

    async def _next_app(_scope: Any, _receive: Any, _send: Any) -> None:
        nonlocal next_calls
        next_calls += 1

    mw = FastAPIOffloadMiddleware(_next_app, plugin=plugin, app_ref=app)
    fp = plugin.fastpath
    assert fp is not None

    for route in list(fp.compiled_routes.values()):
        fp.compiled_routes[route.handler_id] = msgspec.structs.replace(route, has_middleware=False)

    proto_stream = AsgiProtocol(b"")
    scope_stream = AsgiScope.from_parts(
        method="GET",
        path="/stream",
        headers=[(b"origin", b"https://ui.example.com")],
    )
    await mw(scope_stream, proto_stream.receive, proto_stream.send)
    stream_resp = proto_stream.take_response()
    assert stream_resp.status == 200
    assert bytes(stream_resp.body) == b"chunk-1-chunk-2"
    assert (b"access-control-allow-origin", b"https://ui.example.com") in stream_resp.headers
    assert hits["stream"] == 1
    assert next_calls == 0

    proto_bg = AsgiProtocol(b"")
    await mw(AsgiScope.from_parts(method="GET", path="/with-bg"), proto_bg.receive, proto_bg.send)
    assert bytes(proto_bg.take_response().body) == b"done"
    assert hits["stream"] == 2
    assert hits["bg"] == 1
    assert next_calls == 0

    dispatch_calls = 0
    orig_dispatch = DirectRouteDispatcher.dispatch

    async def _counting_dispatch(self_fp: DirectRouteDispatcher, *args: Any, **kwargs: Any) -> Any:
        nonlocal dispatch_calls
        dispatch_calls += 1
        return await orig_dispatch(self_fp, *args, **kwargs)

    monkeypatch.setattr(DirectRouteDispatcher, "dispatch", _counting_dispatch)
    outer = fp.wrap_asgi(mw)
    proto_miss = AsgiProtocol(b"")
    await outer(AsgiScope.from_parts(method="GET", path="/does-not-exist"), proto_miss.receive, proto_miss.send)
    assert dispatch_calls == 1
    assert next_calls == 1


@pytest.mark.parametrize(
    "case_name",
    [
        "multi_body",
        "embed_body",
        "form_field",
        "file_field",
        "upload_file",
        "constrained_query",
        "aliased_query",
    ],
)
def test_fastapi_fastpath_rejects_unsupported_parameter_shapes(case_name: str) -> None:
    """Routes using multi-body, embedded body, multipart, constraints, or aliased query are ineligible."""
    app = FastAPI()
    if case_name == "multi_body":

        @app.post("/t")
        async def _h_multi_body(a: _PydanticItem, b: _PydanticItem) -> dict[str, Any]:
            return {"a": a.name, "b": b.name}

    elif case_name == "embed_body":
        embed_body: Any = Body(embed=True)

        @app.post("/t")
        async def _h_embed_body(a: _PydanticItem = embed_body) -> dict[str, Any]:
            return {"a": a.name}

    elif case_name == "form_field":

        @app.post("/t")
        async def _h_form_field(field: str = Form(...)) -> dict[str, str]:
            return {"field": field}

    elif case_name == "file_field":

        @app.post("/t")
        async def _h_file_field(data: bytes = File(...)) -> dict[str, int]:
            return {"len": len(data)}

    elif case_name == "upload_file":

        @app.post("/t")
        async def _h_upload_file(upload: UploadFile) -> dict[str, str]:
            return {"name": upload.filename or ""}

    elif case_name == "constrained_query":

        @app.get("/t")
        async def _h_constrained_query(q: str = Query("ok", min_length=2)) -> dict[str, str]:
            return {"q": q}

    else:

        @app.get("/t")
        async def _h_aliased_query(q: str = Query("ok", alias="query_text")) -> dict[str, str]:
            return {"q": q}

    fp = DirectRouteDispatcher.from_app(app)
    method = "POST" if case_name in {"multi_body", "embed_body", "form_field", "file_field", "upload_file"} else "GET"
    assert fp.router_table is not None
    entry = fp.router_table.match(method, "/t")
    assert entry is not None
    assert fp.compiled_routes[entry.handler_id].is_bypass_eligible is False


@pytest.mark.parametrize(
    ("raw_headers", "expected_status", "expected_payload", "expected_loc"),
    [
        pytest.param(
            [
                (b"X-Token", b"test-token-placeholder"),
                (b"x_raw", b"raw-ok"),
                (b"X-Custom", b"7"),
                (b"X-Nums", b"10"),
                (b"x-nums", b"20"),
                (b"Cookie", b"session_id=s-42; count=3"),
            ],
            200,
            {
                "x_token": "test-token-placeholder",
                "x_raw": "raw-ok",
                "x_alias": 7,
                "x_nums": [10, 20],
                "opt_hdr": "fallback-hdr",
                "dep_hdr": "test-token-placeholder",
                "sid": "s-42",
                "count": 3,
                "opt_cookie": "guest",
            },
            None,
            id="valid-all",
        ),
        pytest.param(
            [
                (b"x_raw", b"raw-ok"),
                (b"X-Custom", b"7"),
                (b"X-Nums", b"10"),
                (b"Cookie", b"session_id=s-42; count=3"),
            ],
            422,
            None,
            ["header", "x-token"],
            id="missing-converted-header",
        ),
        pytest.param(
            [
                (b"X-Token", b"test-token-placeholder"),
                (b"x-raw", b"wrong-underscore"),
                (b"X-Custom", b"7"),
                (b"X-Nums", b"10"),
                (b"Cookie", b"session_id=s-42; count=3"),
            ],
            422,
            None,
            ["header", "x_raw"],
            id="missing-nonconverted-header",
        ),
        pytest.param(
            [
                (b"X-Token", b"test-token-placeholder"),
                (b"x_raw", b"raw-ok"),
                (b"X-Custom", b"not-an-int"),
                (b"X-Nums", b"10"),
                (b"Cookie", b"session_id=s-42; count=3"),
            ],
            422,
            None,
            ["header", "X-Custom"],
            id="invalid-aliased-header",
        ),
        pytest.param(
            [
                (b"X-Token", b"test-token-placeholder"),
                (b"x_raw", b"raw-ok"),
                (b"X-Custom", b"7"),
                (b"X-Nums", b"10"),
                (b"X-Nums", b"bad"),
                (b"Cookie", b"session_id=s-42; count=3"),
            ],
            422,
            None,
            ["header", "x-nums", 1],
            id="invalid-list-header-element",
        ),
        pytest.param(
            [
                (b"X-Token", b"test-token-placeholder"),
                (b"x_raw", b"raw-ok"),
                (b"X-Custom", b"7"),
                (b"X-Nums", b"10"),
                (b"Cookie", b"count=3"),
            ],
            422,
            None,
            ["cookie", "session_id"],
            id="missing-aliased-cookie",
        ),
        pytest.param(
            [
                (b"X-Token", b"test-token-placeholder"),
                (b"x_raw", b"raw-ok"),
                (b"X-Custom", b"7"),
                (b"X-Nums", b"10"),
                (b"Cookie", b"session_id=s-42; count=bad"),
            ],
            422,
            None,
            ["cookie", "count"],
            id="invalid-int-cookie",
        ),
    ],
)
async def test_fastapi_fastpath_header_and_cookie_params(
    raw_headers: list[tuple[bytes, bytes]],
    expected_status: int,
    expected_payload: dict[str, Any] | None,
    expected_loc: list[Any] | None,
) -> None:
    """DirectRouteDispatcher compiles and extracts Header and Cookie parameters on endpoints and dependencies."""
    app = FastAPI()

    dep_hdr_param: Any = Header(...)
    x_token_hdr: Any = Header(...)
    x_raw_hdr: Any = Header(..., convert_underscores=False)
    x_alias_hdr: Any = Header(..., alias="X-Custom")
    x_nums_hdr: Any = Header(...)
    opt_hdr_param: Any = Header("fallback-hdr")
    sid_cookie: Any = Cookie(..., alias="session_id")
    count_cookie: Any = Cookie(...)

    def read_dep_header(x_token: str = dep_hdr_param) -> str:
        return x_token

    dep_hdr_dep: Any = Depends(read_dep_header)

    @app.get("/hdr-cookie")
    async def endpoint(
        x_token: str = x_token_hdr,
        x_raw: str = x_raw_hdr,
        x_alias: int = x_alias_hdr,
        x_nums: list[int] = x_nums_hdr,
        opt_hdr: str = opt_hdr_param,
        sid: str = sid_cookie,
        count: int = count_cookie,
        opt_cookie: Annotated[str, Cookie()] = "guest",
        dep_hdr: str = dep_hdr_dep,
    ) -> dict[str, Any]:
        return {
            "x_token": x_token,
            "x_raw": x_raw,
            "x_alias": x_alias,
            "x_nums": x_nums,
            "opt_hdr": opt_hdr,
            "dep_hdr": dep_hdr,
            "sid": sid,
            "count": count,
            "opt_cookie": opt_cookie,
        }

    fp = DirectRouteDispatcher.from_app(app)
    assert fp.router_table is not None
    entry = fp.router_table.match("GET", "/hdr-cookie")
    assert entry is not None
    compiled = fp.compiled_routes[entry.handler_id]
    assert compiled.is_bypass_eligible is True
    assert compiled.needs_request is False

    scope = {"type": "http", "method": "GET", "path": "/hdr-cookie", "query_string": b"", "headers": raw_headers}

    async def noop_receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def noop_send(_msg: dict[str, Any]) -> None:
        return None

    res = await fp.dispatch(scope, noop_receive, noop_send)
    assert res is not None
    status, _headers, body = res
    assert status == expected_status
    decoded = decode_json(bytes(body))
    if expected_payload is not None:
        assert decoded == expected_payload
    else:
        assert expected_loc is not None
        assert decoded["detail"][0]["loc"] == expected_loc


@pytest.mark.parametrize(
    ("query_string", "expected_status", "expected_payload", "expected_loc"),
    [
        pytest.param(
            "tags=a&tags=b&seq=1&seq=2",
            200,
            {"tags": ["a", "b"], "ids": None, "seq": [1, 2], "dep_tags": ["a", "b"]},
            None,
            id="required-and-optional-none",
        ),
        pytest.param(
            "tags=one&ids=10&ids=20&seq=5",
            200,
            {"tags": ["one"], "ids": [10, 20], "seq": [5], "dep_tags": ["one"]},
            None,
            id="all-present",
        ),
        pytest.param(
            "seq=1",
            422,
            None,
            ["query", "tags"],
            id="missing-required-list-query",
        ),
        pytest.param(
            "tags=ok&ids=1&ids=bad&seq=1",
            422,
            None,
            ["query", "ids", 1],
            id="invalid-element-list-query",
        ),
    ],
)
async def test_fastapi_fastpath_list_and_sequence_query_params(
    query_string: str,
    expected_status: int,
    expected_payload: dict[str, Any] | None,
    expected_loc: list[Any] | None,
) -> None:
    """DirectRouteDispatcher supports list[T], Sequence[T], and list[T] | None query parameters."""
    app = FastAPI()

    dep_tags_q: Any = Query(...)
    tags_q: Any = Query(...)
    ids_q: Any = Query(None)
    seq_q: Any = Query(...)

    def dep_tags_fn(tags: list[str] = dep_tags_q) -> list[str]:
        return tags

    dep_tags_dep: Any = Depends(dep_tags_fn)

    @app.get("/list-q")
    async def endpoint(
        tags: list[str] = tags_q,
        ids: list[int] | None = ids_q,
        seq: Sequence[int] = seq_q,
        dep_tags: list[str] = dep_tags_dep,
    ) -> dict[str, Any]:
        return {"tags": tags, "ids": ids, "seq": list(seq), "dep_tags": dep_tags}

    fp = DirectRouteDispatcher.from_app(app)
    assert fp.router_table is not None
    entry = fp.router_table.match("GET", "/list-q")
    assert entry is not None
    compiled = fp.compiled_routes[entry.handler_id]
    assert compiled.is_bypass_eligible is True
    assert compiled.needs_multi_query is True

    scope = AsgiScope.from_parts(method="GET", path="/list-q", query_string=query_string)

    async def noop_receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def noop_send(_msg: dict[str, Any]) -> None:
        return None

    res = await fp.dispatch(scope, noop_receive, noop_send)
    assert res is not None
    status, _headers, body = res
    assert status == expected_status
    decoded = decode_json(bytes(body))
    if expected_payload is not None:
        assert decoded == expected_payload
    else:
        assert expected_loc is not None
        assert decoded["detail"][0]["loc"] == expected_loc


@pytest.mark.parametrize(
    ("headers", "expected_status", "expected_scopes", "expected_www_auth"),
    [
        pytest.param(
            {
                "Authorization": "Bearer test-token-placeholder",
                "X-API-Key": "test-token-placeholder",
            },
            200,
            ["items:read", "items:write"],
            None,
            id="valid-security-credentials-and-scopes",
        ),
        pytest.param(
            {"X-API-Key": "test-token-placeholder"},
            401,
            None,
            "Bearer",
            id="missing-oauth2-bearer-returns-401-www-authenticate",
        ),
        pytest.param(
            {
                "Authorization": "Bearer test-token-placeholder",
                "X-API-Key": "wrong-key",
            },
            403,
            None,
            None,
            id="invalid-key-returns-403",
        ),
    ],
)
def test_fastapi_fastpath_security_dependencies_and_scopes(
    monkeypatch: pytest.MonkeyPatch,
    headers: dict[str, str],
    expected_status: int,
    expected_scopes: list[str] | None,
    expected_www_auth: str | None,
) -> None:
    """DirectRouteDispatcher executes Security() callables, injects SecurityScopes, and serializes 401/403 headers."""
    app = FastAPI()
    oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/token", scopes={"items:read": "Read", "items:write": "Write"})
    api_key_header = APIKeyHeader(name="X-API-Key")
    bearer_scheme = HTTPBearer(auto_error=True)

    oauth2_sec: Any = Security(oauth2_scheme)
    bearer_sec: Any = Security(bearer_scheme)
    api_key_sec: Any = Security(api_key_header)

    def resolve_user(
        scopes: SecurityScopes,
        token: str = oauth2_sec,
        bearer: Any = bearer_sec,
        api_key: str = api_key_sec,
    ) -> dict[str, Any]:
        if api_key != "test-token-placeholder":
            raise HTTPException(status_code=403, detail="Forbidden key", headers={"X-Auth-Reason": "bad-key"})
        return {"token": token, "scheme": bearer.scheme, "scopes": list(scopes.scopes)}

    def read_audit_scopes(scopes: SecurityScopes) -> list[str]:
        return list(scopes.scopes)

    user_sec: Any = Security(resolve_user, scopes=["items:read", "items:write"])
    audit_sec: Any = Security(read_audit_scopes, scopes=["audit:read"])

    @app.get("/secure")
    async def secure_endpoint(
        user: dict[str, Any] = user_sec,
        audit_scopes: list[str] = audit_sec,
    ) -> dict[str, Any]:
        return {"user": user, "audit_scopes": audit_scopes}

    plugin = VertebraPlugin(app)
    dispatch_results: list[Any] = []
    orig_dispatch = DirectRouteDispatcher.dispatch

    async def _recording_dispatch(self_fp: DirectRouteDispatcher, *args: Any, **kwargs: Any) -> Any:
        out = await orig_dispatch(self_fp, *args, **kwargs)
        dispatch_results.append(out)
        return out

    monkeypatch.setattr(DirectRouteDispatcher, "dispatch", _recording_dispatch)
    with TestClient(app) as client:
        assert plugin.fastpath is not None
        assert plugin.router_table is not None
        entry = plugin.router_table.match("GET", "/secure")
        assert entry is not None
        compiled = plugin.compiled_routes[entry.handler_id]
        assert compiled.is_bypass_eligible is True
        assert compiled.dependant_plan is not None
        assert compiled.dependant_plan.has_security_requirements is True

        resp = client.get("/secure", headers=headers)
        assert len(dispatch_results) == 1
        assert dispatch_results[0] is not None
        assert resp.status_code == expected_status
        if expected_scopes is not None:
            assert resp.json() == {
                "user": {
                    "token": "test-token-placeholder",
                    "scheme": "Bearer",
                    "scopes": expected_scopes,
                },
                "audit_scopes": ["audit:read"],
            }
        if expected_www_auth is not None:
            assert resp.headers.get("www-authenticate") == expected_www_auth


@pytest.mark.parametrize("mode", ["custom-apiroute", "subclass-no-override", "callable-object", "wrapped-handler"])
def test_fastapi_fastpath_custom_apiroute_and_callable_wrappers(
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
) -> None:
    """DirectRouteDispatcher supports custom APIRoute.get_route_handler, callable objects, and __wrapped__ handlers."""

    class _HeaderInjectRoute(APIRoute):
        def get_route_handler(self) -> Any:
            original_route_handler = super().get_route_handler()

            async def custom_route_handler(request: starlette.requests.Request) -> Response:
                response = await original_route_handler(request)
                response.headers["X-Custom-Route"] = "applied"
                return response

            return custom_route_handler

    class _PlainSubRoute(APIRoute):
        pass

    class _CallableHandler:
        async def __call__(self, item_id: int, x_tok: Annotated[str, Header()]) -> dict[str, Any]:
            return {"kind": "callable", "item_id": item_id, "x_tok": x_tok}

    def _wrap_handler(fn: Any) -> Any:
        @functools.wraps(fn)
        async def _wrapper(*args: Any, **kwargs: Any) -> dict[str, Any]:
            out = await fn(*args, **kwargs)
            return {**out, "wrapped": True}

        return _wrapper

    @_wrap_handler
    async def _wrapped_endpoint(item_id: int, x_tok: Annotated[str, Header()]) -> dict[str, Any]:
        return {"kind": "wrapped", "item_id": item_id, "x_tok": x_tok}

    if mode == "custom-apiroute":
        app = FastAPI()
        app.router.route_class = _HeaderInjectRoute

        @app.get("/items/{item_id}")
        async def _ep_custom(item_id: int, x_tok: str = Header(...)) -> dict[str, Any]:
            return {"kind": "custom-route", "item_id": item_id, "x_tok": x_tok}

    elif mode == "subclass-no-override":
        app = FastAPI()
        app.router.route_class = _PlainSubRoute

        @app.get("/items/{item_id}")
        async def _ep_plain(item_id: int, x_tok: str = Header(...)) -> dict[str, Any]:
            return {"kind": "plain-sub", "item_id": item_id, "x_tok": x_tok}

    elif mode == "callable-object":
        app = FastAPI()
        app.get("/items/{item_id}")(_CallableHandler())
    else:
        app = FastAPI()
        app.get("/items/{item_id}")(_wrapped_endpoint)

    plugin = VertebraPlugin(app)
    dispatch_results: list[Any] = []
    orig_dispatch = DirectRouteDispatcher.dispatch

    async def _recording_dispatch(self_fp: DirectRouteDispatcher, *args: Any, **kwargs: Any) -> Any:
        out = await orig_dispatch(self_fp, *args, **kwargs)
        dispatch_results.append(out)
        return out

    monkeypatch.setattr(DirectRouteDispatcher, "dispatch", _recording_dispatch)
    with TestClient(app) as client:
        assert plugin.fastpath is not None
        assert plugin.router_table is not None
        entry = plugin.router_table.match("GET", "/items/42")
        assert entry is not None
        compiled = plugin.compiled_routes[entry.handler_id]
        assert compiled.is_bypass_eligible is True
        if mode == "custom-apiroute":
            assert entry.has_custom_handler is True
            assert compiled.custom_route_handler is not None
        else:
            assert entry.has_custom_handler is False
            assert compiled.custom_route_handler is None

        resp = client.get("/items/42", headers={"X-Tok": "test-token-placeholder"})
        assert len(dispatch_results) == 1
        assert dispatch_results[0] is not None
        assert resp.status_code == 200
        if mode == "custom-apiroute":
            assert resp.headers.get("x-custom-route") == "applied"
            assert resp.json() == {"kind": "custom-route", "item_id": 42, "x_tok": "test-token-placeholder"}
        elif mode == "subclass-no-override":
            assert resp.json() == {"kind": "plain-sub", "item_id": 42, "x_tok": "test-token-placeholder"}
        elif mode == "callable-object":
            assert resp.json() == {"kind": "callable", "item_id": 42, "x_tok": "test-token-placeholder"}
        else:
            assert resp.json() == {
                "kind": "wrapped",
                "item_id": 42,
                "x_tok": "test-token-placeholder",
                "wrapped": True,
            }


def test_fastapi_fastpath_validation_422_http_exception_json_and_none_return() -> None:
    """DirectRouteDispatcher returns 422 JSON on bad params/body, JSON HTTPException, 204 empty, and 200 null."""
    app = FastAPI()

    @app.get("/search")
    async def search(limit: int, flag: bool = False, tag: str = Query("default-tag")) -> dict[str, Any]:
        return {"limit": limit, "flag": flag, "tag": tag}

    @app.post("/items")
    async def create_item(item: _PydanticItem) -> dict[str, Any]:
        return {"name": item.name, "qty": item.qty}

    @app.get("/err")
    async def raise_err() -> None:
        raise HTTPException(status_code=403, detail="forbidden", headers={"X-Reason": "policy"})

    @app.get("/err-204")
    async def raise_204() -> None:
        raise HTTPException(status_code=204, detail="no content", headers={"X-Note": "empty"})

    @app.get("/null-ok")
    async def return_null() -> None:
        return None

    @app.get("/empty-204", status_code=204)
    async def return_204() -> None:
        return None

    VertebraPlugin(app)
    with TestClient(app) as client:
        ok = client.get("/search?limit=5")
        assert ok.status_code == 200
        assert ok.json() == {"limit": 5, "flag": False, "tag": "default-tag"}

        assert client.get("/search").status_code == 422
        assert client.get("/search?limit=notanint").status_code == 422
        assert client.get("/search?limit=5&flag=maybe").status_code == 422

        bad_json = client.post("/items", content=b"{bad", headers={"content-type": "application/json"})
        assert bad_json.status_code == 422
        bad_model = client.post("/items", json={"qty": "nope"})
        assert bad_model.status_code == 422

        err = client.get("/err")
        assert err.status_code == 403
        assert err.headers["content-type"].startswith("application/json")
        assert err.headers["x-reason"] == "policy"
        assert err.json() == {"detail": "forbidden"}

        err_204 = client.get("/err-204")
        assert err_204.status_code == 204
        assert err_204.content == b""
        assert "content-type" not in err_204.headers
        assert err_204.headers["x-note"] == "empty"

        null_resp = client.get("/null-ok")
        assert null_resp.status_code == 200
        assert null_resp.headers["content-type"] == "application/json"
        assert null_resp.content == b"null"

        empty_resp = client.get("/empty-204")
        assert empty_resp.status_code == 204
        assert empty_resp.content == b""


def test_fastapi_msgspec_json_response_starlette_compat_and_cookies() -> None:
    """JSONResponse subclasses Starlette JSONResponse, preserves multiple Set-Cookie headers, and deduplicates CT."""
    resp = JSONResponse({"ok": True}, headers={"Content-Type": "application/problem+json"})
    assert isinstance(resp, Response)
    assert isinstance(resp, StarletteJSONResponse)
    ct_headers = [v for k, v in resp.raw_headers if k.lower() == b"content-type"]
    assert ct_headers == [b"application/problem+json"]

    resp.set_cookie("a", "1", httponly=True)
    resp.set_cookie("b", "2", secure=True)
    resp.delete_cookie("c")
    cookies = [v.decode("latin-1") for k, v in resp.raw_headers if k.lower() == b"set-cookie"]
    assert len(cookies) == 3
    assert any(c.startswith("a=1") for c in cookies)
    assert any(c.startswith("b=2") for c in cookies)
    assert any(c.startswith("c=") and "Max-Age=0" in c for c in cookies)


async def test_fastapi_dependencies_uncached_slots_and_generator_overrides() -> None:
    """Uncached dependencies keep separate cache slots, and overrides determine generator execution mode."""
    caller_tid = threading.get_ident()
    counter = {"n": 0}
    events: list[str] = []
    dep_tids: list[int] = []

    def next_token() -> int:
        dep_tids.append(threading.get_ident())
        counter["n"] += 1
        return counter["n"]

    def sync_gen_dep() -> Any:
        dep_tids.append(threading.get_ident())
        events.append("enter-sync-gen")
        try:
            yield "from-sync-gen"
        finally:
            events.append("exit-sync-gen")

    app = FastAPI()

    @app.get("/uncached")
    async def uncached_route(
        first: int = Depends(next_token, use_cache=False),
        second: int = Depends(next_token, use_cache=False),
        cached: int = Depends(next_token, use_cache=True),
    ) -> dict[str, int]:
        return {"first": first, "second": second, "cached": cached}

    overridable_dep: Any = Depends(next_token)
    gen_dep: Any = Depends(sync_gen_dep)

    @app.get("/overridable")
    async def overridable_route(val: Any = overridable_dep) -> dict[str, Any]:
        return {"val": val}

    @app.get("/gen-to-plain")
    async def gen_to_plain_route(val: Any = gen_dep) -> dict[str, Any]:
        return {"val": val}

    fp = DirectRouteDispatcher.from_app(app)
    res = await fp.dispatch(AsgiScope.from_parts(method="GET", path="/uncached"), lambda: None, lambda _m: None)
    assert res is not None
    assert decode_json(bytes(res[2])) == {"first": 1, "second": 2, "cached": 3}
    assert all(tid != caller_tid for tid in dep_tids)

    app.dependency_overrides[next_token] = sync_gen_dep
    res_gen = await fp.dispatch(AsgiScope.from_parts(method="GET", path="/overridable"), lambda: None, lambda _m: None)
    assert res_gen is not None
    assert decode_json(bytes(res_gen[2])) == {"val": "from-sync-gen"}
    assert events == ["enter-sync-gen", "exit-sync-gen"]

    app.dependency_overrides[sync_gen_dep] = lambda: "plain-override"
    res_plain = await fp.dispatch(
        AsgiScope.from_parts(method="GET", path="/gen-to-plain"), lambda: None, lambda _m: None
    )
    assert res_plain is not None
    assert decode_json(bytes(res_plain[2])) == {"val": "plain-override"}


def test_fastapi_router_typed_fallback_and_isolated_mount() -> None:
    """RouterTable backtracks from /items/{id:int} to /items/{slug:str} and skips flattening middleware Mount sub-apps."""
    app = FastAPI()

    @app.get("/items/{item_id:int}")
    async def item_by_id(item_id: int) -> dict[str, Any]:
        return {"kind": "int", "value": item_id}

    @app.get("/items/{slug:str}")
    async def item_by_slug(slug: str) -> dict[str, Any]:
        return {"kind": "str", "value": slug}

    sub_app = FastAPI()
    sub_app.add_middleware(CORSMiddleware, allow_origins=["https://sub.example.com"])

    @sub_app.get("/ping")
    async def sub_ping() -> dict[str, str]:
        return {"sub": "ok"}

    app.mount("/sub", sub_app)

    table = RouteCompiler().compile(app)
    matched_int = table.match_with_params("GET", "/items/42")
    assert matched_int is not None and matched_int[1] == {"item_id": 42}
    matched_str = table.match_with_params("GET", "/items/abc")
    assert matched_str is not None and matched_str[1] == {"slug": "abc"}
    assert table.match("GET", "/sub/ping") is None


def test_fastapi_plugin_refinalizes_on_lifespan_routes_jwt_middleware_and_webmcp_bytes() -> None:
    """Plugin defers openapi(), refinalizes routes added during lifespan, integrates JWTAuthBackend, and caches WebMCP bytes."""
    openapi_calls = 0

    @contextlib.asynccontextmanager
    async def _lifespan(lifespan_app: FastAPI) -> Any:
        @lifespan_app.get("/late")
        async def late_route() -> dict[str, bool]:
            return {"late": True}

        yield

    app = FastAPI(lifespan=_lifespan)
    orig_openapi = app.openapi

    def _tracked_openapi() -> dict[str, Any]:
        nonlocal openapi_calls
        openapi_calls += 1
        return orig_openapi()

    cast("Any", app).openapi = _tracked_openapi
    VertebraPlugin(app, config=VertebraConfig(webmcp_config=WebMCPConfig(enabled=True)))
    assert openapi_calls == 0
    assert app.openapi_schema is None

    with TestClient(app) as client:
        late_resp = client.get("/late")
        assert late_resp.status_code == 200
        assert late_resp.json() == {"late": True}
        schema = client.get("/openapi.json").json()
        assert "/late" in schema["paths"]

    webmcp_route = next(r for r in app.routes if getattr(r, "path", None) == "/.well-known/webmcp.json")
    assert isinstance(webmcp_route, Route)
    manifest_resp = asyncio.run(webmcp_route.endpoint(None))
    assert isinstance(manifest_resp.body, bytes)

    secret = b"test-token-placeholder-secret-32"
    auth_app = FastAPI()
    auth_app.add_middleware(AuthenticationMiddleware, backend=JWTAuthBackend(secret))

    @auth_app.get("/protected")
    @requires("read")
    async def protected(request: starlette.requests.Request) -> dict[str, str]:
        return {"sub": request.user.sub}

    token = _build_hs256_jwt({"sub": "u-42", "scope": "read", "exp": 4_102_444_800}, secret)
    with TestClient(auth_app) as client:
        assert client.get("/protected").status_code == 403
        ok = client.get("/protected", headers={"Authorization": f"Bearer {token}"})
        assert ok.status_code == 200
        assert ok.json() == {"sub": "u-42"}


@pytest.mark.parametrize(
    ("template", "request_path", "expected_params"),
    [
        pytest.param("/items/{item_id}.json", "/items/widget-42.json", {"item_id": "widget-42"}, id="suffix-str"),
        pytest.param("/items/{item_id:int}.json", "/items/42.json", {"item_id": 42}, id="suffix-int"),
        pytest.param("/items/{item_id:int}.json", "/items/not-an-int.json", None, id="suffix-int-mismatch"),
        pytest.param(
            "/files/report-{name}-v{version:int}.csv",
            "/files/report-q4-v3.csv",
            {"name": "q4", "version": 3},
            id="multi-inline",
        ),
        pytest.param("/items/{item_id}.json", "/items/widget-42.xml", None, id="wrong-suffix"),
    ],
)
def test_fastapi_router_inline_partial_segment_parameters(
    template: str,
    request_path: str,
    expected_params: dict[str, Any] | None,
) -> None:
    """FastAPI RouterTable delegates fallback regex compilation to shared routing for inline partial-segment params."""

    async def _endpoint() -> dict[str, bool]:
        return {"ok": True}

    route_stub = SimpleNamespace(
        path=template,
        endpoint=_endpoint,
        methods=["GET"],
        status_code=200,
        name="inline_route",
        dependant=None,
        body_field=None,
        response_field=None,
    )
    table = RouteCompiler().compile(SimpleNamespace(routes=[route_stub]))
    matched = table.match_with_params("GET", request_path)
    if expected_params is None:
        assert matched is None
    else:
        assert matched is not None
        assert matched[0].path_template == template
        assert matched[1] == expected_params


def test_fastapi_fastpath_import_does_not_load_starlette_extension_and_registers_msgspec_response() -> None:
    """Verify importing fastapi.fastpath with Starlette installed never imports vertebra.extensions.starlette."""
    script = (
        "import importlib, sys\n"
        "fastpath_mod = importlib.import_module('vertebra.extensions.fastapi.fastpath')\n"
        "assert 'vertebra.extensions.starlette' not in sys.modules\n"
        "assert 'vertebra.extensions.starlette.responses' not in sys.modules\n"
        "initial_types = fastpath_mod.BUFFERED_RESPONSE_TYPES\n"
        "assert isinstance(initial_types, frozenset)\n"
        "assert 'vertebra.extensions.starlette' not in sys.modules\n"
        "assert 'vertebra.extensions.starlette.responses' not in sys.modules\n"
        "fastapi_mod = importlib.import_module('vertebra.extensions.fastapi')\n"
        "json_cls = fastapi_mod.JSONResponse\n"
        "resp = json_cls({'fast': True}, status_code=201)\n"
        "assert json_cls in fastpath_mod.BUFFERED_RESPONSE_TYPES\n"
        "fastpath_base = importlib.import_module('vertebra.extensions.web.fastpath_base')\n"
        "serialized = fastpath_base.serialize_buffered_response(resp, default_status=200)\n"
        "assert serialized is not None\n"
        "assert serialized[0] == 201\n"
        "assert serialized[2] is resp.body\n"
        "assert 'vertebra.extensions.starlette' not in sys.modules\n"
        "assert 'vertebra.extensions.starlette.responses' not in sys.modules\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"stdout={proc.stdout}\nstderr={proc.stderr}"


def test_fastapi_compiled_route_gc_enabled() -> None:
    """Verify CompiledRoute enables cyclic GC tracking because it references endpoints and callables."""
    assert CompiledRoute.__struct_config__.gc is True


@pytest.mark.parametrize(
    ("raw_body", "expected_status", "expected_error_type"),
    [
        pytest.param(b'{"sku":"GPU-H200","quantity":4}', 201, None, id="valid-struct"),
        pytest.param(b'{"sku":"GPU-H200"', 422, "json_invalid", id="invalid-json"),
        pytest.param(b'{"sku":"GPU-H200","quantity":"bad"}', 422, "value_error", id="schema-mismatch"),
    ],
)
async def test_fastapi_compiled_route_msgspec_body_decoder_and_no_double_decode(
    monkeypatch: pytest.MonkeyPatch,
    raw_body: bytes,
    expected_status: int,
    expected_error_type: str | None,
) -> None:
    """Verify CompiledRoute caches msgspec body_decoder, uses Request.decode_with, and never double-decodes on 422."""
    app, _ = _make_mock_fastapi_app()
    plugin = VertebraPlugin(app)
    table = RouteCompiler().compile(app)
    matched = table.match("POST", "/orders/77")
    assert matched is not None

    compiled_route = plugin.compiled_routes[matched.handler_id]
    assert compiled_route.body_is_msgspec is True
    assert compiled_route.body_decoder is not None

    def _forbid_decoder(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("msgspec.json.Decoder must not be constructed per request")

    monkeypatch.setattr(msgspec.json, "Decoder", _forbid_decoder)

    async def noop_receive() -> dict[str, Any]:
        raise AssertionError("receive() must not be called when AsgiScope has body bytes")

    async def noop_send(_msg: dict[str, Any]) -> None:
        return None

    fastpath: DirectRouteDispatcher = app.__vertebra_fastpath__
    scope = AsgiScope.from_parts(
        method="POST",
        path="/orders/77",
        query_string="tenant=globex",
        body=raw_body,
    )
    res = await fastpath.dispatch(scope, noop_receive, noop_send)
    assert res is not None
    status, _headers, resp_body = res
    assert status == expected_status
    if expected_error_type is None:
        assert decode_json(bytes(resp_body), type=_OrderOutput) == _OrderOutput(
            order_id=77,
            sku="GPU-H200",
            quantity=4,
            tenant="globex:admin",
        )
    else:
        err_payload = decode_json(bytes(resp_body))
        assert err_payload["detail"][0]["type"] == expected_error_type

    cached_decoder = compiled_route.body_decoder
    seen_types: list[type[Any]] = []

    def _counting_decoder(buf: Any) -> Any:
        seen_types.append(type(buf))
        return cached_decoder(buf)

    tracked_route = msgspec.structs.replace(compiled_route, body_decoder=_counting_decoder)
    direct_scope = AsgiScope.from_parts(
        method="POST",
        path="/orders/77",
        query_string="tenant=globex",
        body=raw_body,
    )
    direct_res = await dispatch_handler_direct(
        tracked_route,
        scope=direct_scope,
        path_params={"order_id": 77},
        body=raw_body,
        receive=noop_receive,
        send=noop_send,
    )
    assert direct_res is not None
    assert direct_res[0] == expected_status
    assert seen_types == [memoryview]


@pytest.mark.parametrize(
    ("use_native_scope", "raw_body", "expected_status"),
    [
        pytest.param(True, b'{"name":"ssd","qty":3}', 200, id="native-valid"),
        pytest.param(True, b'{"name":"ssd","qty":"bad"}', 422, id="native-validation-error"),
        pytest.param(True, b'{"name":', 422, id="native-invalid-json"),
        pytest.param(False, b'{"name":"ssd","qty":3}', 200, id="dict-scope-valid"),
        pytest.param(False, b'{"name":"ssd","qty":"bad"}', 422, id="dict-scope-validation-error"),
    ],
)
async def test_fastapi_compiled_route_pydantic_body_decoder_and_422(
    use_native_scope: bool,
    raw_body: bytes,
    expected_status: int,
) -> None:
    """Verify CompiledRoute caches Pydantic validate_json and propagates native ValidationError directly to 422."""
    app = FastAPI(title="Pydantic Body Decoder Test")
    plugin = VertebraPlugin(app)

    @app.post("/items")
    async def create_item(payload: _PydanticItem) -> dict[str, Any]:
        return {"name": payload.name, "qty": payload.qty}

    plugin.ensure_finalized(app)
    assert plugin.router_table is not None
    matched = plugin.router_table.match("POST", "/items")
    assert matched is not None
    compiled = plugin.compiled_routes[matched.handler_id]
    assert compiled.body_is_pydantic is True
    assert compiled.body_decoder == _PydanticItem.__pydantic_validator__.validate_json

    cached_decoder = compiled.body_decoder
    assert cached_decoder is not None
    fallback_calls = 0

    def _tracked_decoder(buf: Any) -> Any:
        nonlocal fallback_calls
        fallback_calls += 1
        return cached_decoder(buf)

    tracked = msgspec.structs.replace(compiled, body_decoder=_tracked_decoder)

    async def noop_receive() -> dict[str, Any]:
        return {"type": "http.request", "body": raw_body, "more_body": False}

    async def noop_send(_msg: dict[str, Any]) -> None:
        return None

    scope: Any = (
        AsgiScope.from_parts(method="POST", path="/items", body=raw_body)
        if use_native_scope
        else {"type": "http", "method": "POST", "path": "/items", "query_string": b"", "headers": []}
    )
    res = await dispatch_handler_direct(
        tracked,
        scope=scope,
        path_params={},
        body=raw_body,
        receive=noop_receive,
        send=noop_send,
    )
    assert res is not None
    status, _headers, resp_body = res
    assert status == expected_status
    if expected_status == 200:
        assert decode_json(bytes(resp_body)) == {"name": "ssd", "qty": 3}
    else:
        assert "detail" in decode_json(bytes(resp_body))
    assert fallback_calls == (0 if use_native_scope else 1)


@pytest.mark.parametrize(
    ("body_type", "raw_body", "expected_status", "expected_payload"),
    [
        pytest.param(
            list[_OrderInput],
            b'[{"sku":"A1","quantity":2}]',
            200,
            {"count": 1, "first_sku": "A1"},
            id="list-of-structs-valid",
        ),
        pytest.param(
            list[_OrderInput],
            b'[{"sku":"A1","quantity":"bad"}]',
            422,
            None,
            id="list-of-structs-invalid",
        ),
        pytest.param(
            dict[str, int],
            b'{"apples":3,"pears":5}',
            200,
            {"sum": 8},
            id="dict-str-int-valid",
        ),
        pytest.param(
            dict[str, int],
            b'{"apples":"three"}',
            422,
            None,
            id="dict-str-int-invalid",
        ),
    ],
)
async def test_fastapi_compiled_route_typed_generic_body_decoder(
    body_type: Any,
    raw_body: bytes,
    expected_status: int,
    expected_payload: dict[str, Any] | None,
) -> None:
    """Verify non-Struct typed bodies pre-compile a msgspec body_decoder and decode via Request.decode_with."""

    async def handle_batch(payload: Any) -> dict[str, Any]:
        if isinstance(payload, list):
            return {"count": len(payload), "first_sku": payload[0].sku}
        return {"sum": sum(payload.values())}

    handle_batch.__annotations__ = {"payload": body_type, "return": dict[str, Any]}
    routes = [
        SimpleNamespace(
            path="/batch",
            endpoint=handle_batch,
            methods=["POST"],
            status_code=200,
            name="handle_batch",
            dependant=None,
            body_field=SimpleNamespace(name="payload", type_=body_type),
            response_field=None,
        )
    ]
    app = SimpleNamespace(
        routes=routes,
        user_middleware=[],
        exception_handlers={},
        dependency_overrides={},
        openapi_url="/openapi.json",
        openapi=lambda: {"openapi": "3.1.0", "info": {"title": "Batch API", "version": "1.0.0"}, "paths": {}},
        state=SimpleNamespace(),
        router=SimpleNamespace(routes=routes, default_response_class=None),
    )
    plugin = VertebraPlugin(app)
    table = RouteCompiler().compile(app)
    matched = table.match("POST", "/batch")
    assert matched is not None
    compiled = plugin.compiled_routes[matched.handler_id]
    assert compiled.body_is_msgspec is False
    assert compiled.body_is_pydantic is False
    assert compiled.body_decoder is not None

    async def noop_receive() -> dict[str, Any]:
        raise AssertionError("receive() must not be called")

    async def noop_send(_msg: dict[str, Any]) -> None:
        return None

    fastpath: DirectRouteDispatcher = app.__vertebra_fastpath__
    scope = AsgiScope.from_parts(method="POST", path="/batch", body=raw_body)
    res = await fastpath.dispatch(scope, noop_receive, noop_send)
    assert res is not None
    status, _headers, resp_body = res
    assert status == expected_status
    if expected_payload is not None:
        assert decode_json(bytes(resp_body)) == expected_payload
    else:
        assert "detail" in decode_json(bytes(resp_body))


@pytest.mark.parametrize(
    ("body_type", "use_native_scope", "raw_body", "expected_status", "expected_payload"),
    [
        pytest.param(
            _PydanticDataclassItem,
            True,
            b'{"sku":"  gpu-1  ","qty":2}',
            200,
            {"sku": "GPU-1", "qty": 2},
            id="dataclass-native-valid",
        ),
        pytest.param(
            _PydanticDataclassItem,
            False,
            b'{"sku":"  gpu-1  ","qty":2}',
            200,
            {"sku": "GPU-1", "qty": 2},
            id="dataclass-dict-valid",
        ),
        pytest.param(
            _PydanticDataclassItem,
            True,
            b'{"sku":"   ","qty":2}',
            422,
            None,
            id="dataclass-native-validator-422",
        ),
        pytest.param(
            _PydanticDataclassItem,
            False,
            b'{"sku":"   ","qty":2}',
            422,
            None,
            id="dataclass-dict-validator-422",
        ),
        pytest.param(
            list[_PydanticItem],
            True,
            b'[{"name":"ssd","qty":3}]',
            200,
            [{"name": "ssd", "qty": 3}],
            id="list-model-native-valid",
        ),
        pytest.param(
            list[_PydanticItem],
            False,
            b'[{"name":"ssd","qty":"bad"}]',
            422,
            None,
            id="list-model-dict-422",
        ),
        pytest.param(
            dict[str, _PydanticItem],
            True,
            b'{"primary":{"name":"nic","qty":4}}',
            200,
            {"primary": {"name": "nic", "qty": 4}},
            id="dict-model-native-valid",
        ),
        pytest.param(
            dict[str, _PydanticItem],
            False,
            b'{"primary":{"name":"nic","qty":"bad"}}',
            422,
            None,
            id="dict-model-dict-422",
        ),
        pytest.param(
            _PydanticItem | _AltPydanticItem,
            True,
            b'{"code":"X9","active":false}',
            200,
            {"code": "X9", "active": False},
            id="union-model-native-valid",
        ),
        pytest.param(
            _PydanticItem | _AltPydanticItem,
            False,
            b'{"unexpected":1}',
            422,
            None,
            id="union-model-dict-422",
        ),
        pytest.param(
            _CustomCoreSchemaBody,
            True,
            b'{"label":"alpha"}',
            200,
            {"label": "alpha"},
            id="custom-schema-native-valid",
        ),
        pytest.param(
            _CustomCoreSchemaBody,
            False,
            b'{"label":"x"}',
            422,
            None,
            id="custom-schema-dict-422",
        ),
    ],
)
async def test_fastapi_compiled_route_pydantic_typeadapter_compound_and_dataclass_dispatch(
    body_type: Any,
    use_native_scope: bool,
    raw_body: bytes,
    expected_status: int,
    expected_payload: Any,
) -> None:
    """Verify FastAPI compiled direct dispatch supports Pydantic dataclasses, compound types, and custom schemas."""
    app = FastAPI(title="Compound Pydantic Fastpath")
    plugin = VertebraPlugin(app)

    async def echo_payload(payload: Any) -> Any:
        return payload

    echo_payload.__annotations__ = {"payload": body_type, "return": body_type}
    app.post("/echo")(echo_payload)

    plugin.ensure_finalized(app)
    assert plugin.router_table is not None
    matched = plugin.router_table.match("POST", "/echo")
    assert matched is not None
    compiled = plugin.compiled_routes[matched.handler_id]
    assert compiled.body_is_pydantic is True
    assert compiled.body_decoder is not None
    assert compiled.response_serializer is not None

    if body_type is _PydanticDataclassItem:
        assert compiled.body_decoder == cast("Any", _PydanticDataclassItem).__pydantic_validator__.validate_json
    else:
        assert body_type in _pydantic_mod._TYPE_ADAPTER_CACHE
        assert compiled.body_decoder == get_pydantic_type_adapter(body_type).validate_json

    async def noop_receive() -> dict[str, Any]:
        return {"type": "http.request", "body": raw_body, "more_body": False}

    async def noop_send(_msg: dict[str, Any]) -> None:
        return None

    scope: Any = (
        AsgiScope.from_parts(method="POST", path="/echo", body=raw_body)
        if use_native_scope
        else {"type": "http", "method": "POST", "path": "/echo", "query_string": b"", "headers": []}
    )
    res = await dispatch_handler_direct(
        compiled,
        scope=scope,
        path_params={},
        body=raw_body,
        receive=noop_receive,
        send=noop_send,
    )
    assert res is not None
    status, _headers, resp_body = res
    assert status == expected_status
    decoded = decode_json(bytes(resp_body))
    if expected_payload is not None:
        assert decoded == expected_payload
    else:
        assert "detail" in decoded


class _ReturnProbeModel(BaseModel):
    tag: str
    count: int


class _ReturnProbeAltModel(BaseModel):
    flag: bool


@pytest.mark.parametrize(
    ("return_type", "handler_result", "expected_json", "uses_type_adapter_cache"),
    [
        pytest.param(
            _PydanticDataclassItem,
            _PydanticDataclassItem(sku="nvme-1", qty=5),
            {"sku": "NVME-1", "qty": 5},
            False,
            id="dataclass-field-serializer",
        ),
        pytest.param(
            list[_ReturnProbeModel],
            [{"tag": "ram", "count": 2}],
            [{"tag": "ram", "count": 2}],
            True,
            id="list-model-return",
        ),
        pytest.param(
            dict[str, _ReturnProbeModel],
            {"slot0": _ReturnProbeModel(tag="cpu", count=1)},
            {"slot0": {"tag": "cpu", "count": 1}},
            True,
            id="dict-model-return",
        ),
        pytest.param(
            _ReturnProbeModel | _ReturnProbeAltModel,
            _ReturnProbeAltModel(flag=True),
            {"flag": True},
            True,
            id="union-model-return",
        ),
        pytest.param(
            _CustomCoreSchemaBody,
            _CustomCoreSchemaBody(label="beta"),
            {"label": "beta"},
            True,
            id="custom-schema-return",
        ),
    ],
)
async def test_fastapi_compiled_route_compound_pydantic_response_serializer_and_cache(
    return_type: Any,
    handler_result: Any,
    expected_json: Any,
    uses_type_adapter_cache: bool,
) -> None:
    """Verify _build_response_serializer handles compound Pydantic returns via shared TypeAdapter cache."""

    async def get_value() -> Any:
        return handler_result

    get_value.__annotations__ = {"return": return_type}
    routes = [
        SimpleNamespace(
            path="/value",
            endpoint=get_value,
            methods=["GET"],
            status_code=200,
            name="get_value",
            dependant=None,
            body_field=None,
            response_field=None,
        )
    ]
    app = SimpleNamespace(
        routes=routes,
        user_middleware=[],
        exception_handlers={},
        dependency_overrides={},
        openapi_url="/openapi.json",
        openapi=lambda: {"openapi": "3.1.0", "info": {"title": "Return API", "version": "1.0.0"}, "paths": {}},
        state=SimpleNamespace(),
        router=SimpleNamespace(routes=routes, default_response_class=None),
    )
    plugin = VertebraPlugin(app)
    table = RouteCompiler().compile(app)
    matched = table.match("GET", "/value")
    assert matched is not None
    compiled = plugin.compiled_routes[matched.handler_id]
    assert compiled.has_unsupported_response_model is False
    assert compiled.response_serializer is not None

    if uses_type_adapter_cache:
        assert return_type in _pydantic_mod._TYPE_ADAPTER_CACHE
        assert get_pydantic_type_adapter(return_type) is _pydantic_mod._TYPE_ADAPTER_CACHE[return_type]

    async def noop_receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def noop_send(_msg: dict[str, Any]) -> None:
        return None

    scope = AsgiScope.from_parts(method="GET", path="/value")
    res = await dispatch_handler_direct(
        compiled,
        scope=scope,
        path_params={},
        body=b"",
        receive=noop_receive,
        send=noop_send,
    )
    assert res is not None
    status, _headers, resp_body = res
    assert status == 200
    assert decode_json(bytes(resp_body)) == expected_json


@pytest.mark.parametrize("case", ["business-value-error", "request-validation-error"])
def test_fastapi_custom_apiroute_value_error_propagates_and_validation_error_returns_422(case: str) -> None:
    """Verify custom APIRoute handlers propagate endpoint ValueError while RequestValidationError returns 422."""

    class _CustomRoute(APIRoute):
        def get_route_handler(self) -> Any:
            original_route_handler = super().get_route_handler()

            async def custom_route_handler(request: starlette.requests.Request) -> Response:
                response = await original_route_handler(request)
                response.headers["X-Custom-Route"] = "checked"
                return response

            return custom_route_handler

    app = FastAPI()
    app.router.route_class = _CustomRoute

    @app.get("/check")
    async def check_endpoint(count: int = Query(...)) -> dict[str, int]:
        if count < 0:
            msg = "business logic rejected negative count"
            raise ValueError(msg)
        return {"count": count}

    VertebraPlugin(app)

    if case == "request-validation-error":
        with TestClient(app) as client:
            resp = client.get("/check?count=not-an-int")
            assert resp.status_code == 422
            payload = resp.json()
            assert "detail" in payload
    else:
        with (
            TestClient(app, raise_server_exceptions=True) as client,
            pytest.raises(ValueError, match="business logic rejected negative count"),
        ):
            client.get("/check?count=-1")
        with TestClient(app, raise_server_exceptions=False) as client:
            resp = client.get("/check?count=-1")
            assert resp.status_code == 500


async def test_fastapi_fastpath_auto_binds_anyio_from_thread_and_shields_sync_generator_exit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FastAPI sync fastpath auto-binds anyio.from_thread on cold start and shields sync generator exit under re-cancel."""
    exit_events: list[str] = []
    entered = asyncio.Event()
    exit_started = threading.Event()
    allow_exit_finish = threading.Event()

    async def _async_double(value: int) -> int:
        await asyncio.sleep(0)
        return value * 2

    def _sync_resource() -> Any:
        exit_events.append("enter")
        try:
            yield "res"
        finally:
            exit_started.set()
            allow_exit_finish.wait(timeout=2.0)
            exit_events.append("exit")

    app = FastAPI()

    @app.get("/bridge")
    def _bridge_route() -> dict[str, Any]:
        anyio.from_thread.check_cancelled()
        doubled = anyio.from_thread.run(_async_double, 21)
        synced = anyio.from_thread.run_sync(lambda label: f"sync:{label}", "ok")
        return {"value": doubled, "sync": synced}

    @app.get("/cancel-dep")
    async def _cancel_dep_route(res: str = Depends(_sync_resource)) -> dict[str, str]:
        entered.set()
        await asyncio.sleep(10)
        return {"res": res}

    fp = DirectRouteDispatcher.from_app(app)

    async def noop_receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def noop_send(_msg: dict[str, Any]) -> None:
        return None

    async def _forbid_starlette_fallback(*_args: Any, **_kwargs: Any) -> Any:
        pytest.fail("Expected native claim_worker_thread bridge instead of starlette.concurrency.run_in_threadpool")

    monkeypatch.setattr(_web_threadpool, "_cached_bridge", _web_threadpool._BRIDGE_UNRESOLVED)
    monkeypatch.delitem(sys.modules, "anyio._backends._asyncio", raising=False)
    monkeypatch.setattr(starlette.concurrency, "run_in_threadpool", _forbid_starlette_fallback)

    res = await fp.dispatch(AsgiScope.from_parts(method="GET", path="/bridge"), noop_receive, noop_send)
    assert res is not None
    assert res[0] == 200
    assert decode_json(bytes(res[2])) == {"value": 42, "sync": "sync:ok"}

    task = asyncio.create_task(
        fp.dispatch(AsgiScope.from_parts(method="GET", path="/cancel-dep"), noop_receive, noop_send)
    )
    await entered.wait()
    task.cancel("first")
    assert await asyncio.to_thread(exit_started.wait, 2.0)
    task.cancel("second")
    await asyncio.sleep(0)
    assert not task.done()
    allow_exit_finish.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert exit_events == ["enter", "exit"]


async def test_fastapi_asgi_extension_contract() -> None:
    """Verify FastAPI satisfies the shared ASGI lifespan, DI session, error, JSON, and streaming contract."""
    lifespan_events: list[str] = []
    closed_sessions = 0

    @contextlib.asynccontextmanager
    async def _lifespan(_app: FastAPI) -> Any:
        lifespan_events.append("startup")
        try:
            yield
        finally:
            lifespan_events.append("shutdown")

    app = FastAPI(lifespan=_lifespan)

    async def _get_session() -> Any:
        nonlocal closed_sessions
        try:
            yield "session-token"
        finally:
            closed_sessions += 1

    @app.get("/json")
    async def _json_route() -> dict[str, str]:
        return {"framework": "fastapi", "status": "ok"}

    @app.get("/error")
    async def _error_route() -> dict[str, str]:
        raise HTTPException(status_code=403, detail="forbidden")

    @app.get("/stream")
    async def _stream_route() -> StreamingResponse:
        async def _chunks() -> Any:
            yield b"alpha-"
            yield b"beta"

        return StreamingResponse(_chunks(), media_type="text/plain")

    @app.get("/session")
    async def _session_route(token: str = Depends(_get_session)) -> dict[str, str]:
        return {"token": token}

    wrapped = DirectRouteDispatcher.from_app(app).wrap_asgi(app)
    await assert_asgi_extension_contract(
        AsgiExtensionContractSpec(
            framework="fastapi",
            app=wrapped,
            json_path="/json",
            expected_json={"framework": "fastapi", "status": "ok"},
            error_path="/error",
            expected_error_status=403,
            stream_path="/stream",
            expected_stream_chunks=(b"alpha-", b"beta"),
            lifespan_events=lifespan_events,
            session_path="/session",
            session_close_counter=lambda: closed_sessions,
        )
    )


def test_fastapi_plugin_ensure_finalized_refinalizes_on_route_change() -> None:
    """VertebraPlugin.ensure_finalized stays idempotent until the app route table changes."""
    app = FastAPI()

    @app.get("/first")
    async def _first() -> dict[str, int]:
        return {"n": 1}

    plugin = VertebraPlugin(app)
    plugin.ensure_finalized(app)
    initial_fastpath = plugin.fastpath
    assert initial_fastpath is not None

    plugin.ensure_finalized(app)
    assert plugin.fastpath is initial_fastpath

    @app.get("/second")
    async def _second() -> dict[str, int]:
        return {"n": 2}

    plugin.ensure_finalized(app)
    assert plugin.fastpath is not None
    assert plugin.fastpath is not initial_fastpath
    templates = {route.path_template for route in plugin.fastpath.compiled_routes.values()}
    assert {"/first", "/second"}.issubset(templates)


def _build_fastapi_middleware_and_body_limit_app() -> tuple[FastAPI, list[str]]:
    endpoint_calls: list[str] = []

    class _DenyAllMiddleware:
        def __init__(self, app: Any) -> None:
            self.app = app

        async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
            await StarletteJSONResponse({"detail": "forbidden"}, status_code=403)(scope, receive, send)

    async def _guarded(request: Any) -> StarletteJSONResponse:
        del request
        endpoint_calls.append("guarded")
        return StarletteJSONResponse({"ok": True})

    async def _nested_guarded(request: Any) -> StarletteJSONResponse:
        del request
        endpoint_calls.append("nested_guarded")
        return StarletteJSONResponse({"ok": True})

    async def _nested_open(request: Any) -> StarletteJSONResponse:
        del request
        endpoint_calls.append("nested_open")
        return StarletteJSONResponse({"nested_open": True})

    async def _mount_guarded(request: Any) -> StarletteJSONResponse:
        del request
        endpoint_calls.append("mount_guarded")
        return StarletteJSONResponse({"ok": True})

    async def _mount_upload(request: Any) -> StarletteJSONResponse:
        await request.body()
        endpoint_calls.append("mount_upload")
        return StarletteJSONResponse({"ok": True})

    sub_app = FastAPI()

    @sub_app.get("/secret")
    async def _sub_secret() -> dict[str, bool]:
        endpoint_calls.append("sub_secret")
        return {"secret": True}

    sub_limited_app = FastAPI(
        routes=[Route("/upload", _mount_upload, methods=["POST"])],
        max_body_size=8,
    )

    app = FastAPI(
        routes=[
            Route("/guarded", _guarded, middleware=[Middleware(_DenyAllMiddleware)]),
            Mount(
                "/unwrapped",
                routes=[
                    Route("/guarded", _nested_guarded, middleware=[Middleware(_DenyAllMiddleware)]),
                    Route("/open", _nested_open),
                ],
            ),
            Mount(
                "/wrapped-routes",
                routes=[Route("/item", _mount_guarded)],
                middleware=[Middleware(_DenyAllMiddleware)],
            ),
            Mount(
                "/wrapped-app",
                app=sub_app,
                middleware=[Middleware(_DenyAllMiddleware)],
            ),
            Mount(
                "/router-guarded",
                app=Router(
                    routes=[Route("/secret", _mount_guarded)],
                    middleware=[Middleware(_DenyAllMiddleware)],
                ),
            ),
            Mount(
                "/router-limited",
                app=Router(
                    routes=[Route("/upload", _mount_upload, methods=["POST"])],
                    max_body_size=8,
                ),
            ),
            Mount(
                "/sub-limited-app",
                app=sub_limited_app,
            ),
            Mount(
                "/limited-mount",
                routes=[Route("/upload", _mount_upload, methods=["POST"])],
                max_body_size=8,
            ),
        ]
    )

    @app.get("/standard")
    async def _standard() -> dict[str, bool]:
        endpoint_calls.append("standard")
        return {"standard": True}

    @app.post("/limited-api", max_body_size=8)
    async def _limited_api(payload: dict[str, Any]) -> dict[str, Any]:
        endpoint_calls.append("limited_api")
        return payload

    return app, endpoint_calls


@pytest.mark.parametrize(
    "blocked_path",
    [
        "/guarded",
        "/unwrapped/guarded",
        "/wrapped-routes/item",
        "/wrapped-app/secret",
        "/router-guarded/secret",
    ],
)
async def test_fastapi_fastpath_skips_route_and_mount_middleware(blocked_path: str) -> None:
    """FastAPI route extraction skips wrapped routes and mounts so VertebraPlugin enforces middleware."""
    app, endpoint_calls = _build_fastapi_middleware_and_body_limit_app()
    table = extract_routes(app)
    assert table.match("GET", blocked_path) is None
    standard_route = table.match("GET", "/standard")
    nested_open_route = table.match("GET", "/unwrapped/open")
    assert standard_route is not None
    assert nested_open_route is not None

    plugin = VertebraPlugin(app)
    plugin.ensure_finalized(app)
    assert plugin.fastpath is not None
    assert plugin.compiled_routes[standard_route.handler_id].is_bypass_eligible is True
    assert plugin.compiled_routes[nested_open_route.handler_id].is_bypass_eligible is True

    blocked = await dispatch_asgi_http(cast("Any", app), method="GET", path=blocked_path)
    assert blocked.status == 403
    assert blocked.json() == {"detail": "forbidden"}
    assert endpoint_calls == []

    ok_resp = await dispatch_asgi_http(cast("Any", app), method="GET", path="/standard")
    assert ok_resp.status == 200
    assert ok_resp.json() == {"standard": True}

    open_resp = await dispatch_asgi_http(cast("Any", app), method="GET", path="/unwrapped/open")
    assert open_resp.status == 200
    assert open_resp.json() == {"nested_open": True}
    assert endpoint_calls == ["standard", "nested_open"]


@pytest.mark.parametrize(
    "limited_path",
    ["/limited-api", "/limited-mount/upload", "/router-limited/upload", "/sub-limited-app/upload"],
)
async def test_fastapi_fastpath_skips_body_limit_wrappers(limited_path: str) -> None:
    """FastAPI route extraction skips APIRoute, Mount, Router, and sub-app max_body_size wrappers so 413 limits run."""
    app, endpoint_calls = _build_fastapi_middleware_and_body_limit_app()
    assert extract_routes(app).match("POST", limited_path) is None

    plugin = VertebraPlugin(app)
    plugin.ensure_finalized(app)

    limited = await dispatch_asgi_http(
        cast("Any", app),
        method="POST",
        path=limited_path,
        headers=[(b"content-type", b"application/json")],
        body=b'{"data":"0123456789abcdef"}',
    )
    assert limited.status == 413
    assert endpoint_calls == []


async def test_fastapi_top_level_max_body_size_disables_plain_route_bypass() -> None:
    """Top-level FastAPI max_body_size disables fastpath bypass so plain Route endpoints enforce 413 limits."""
    endpoint_calls: list[str] = []

    async def _plain_upload(request: Any) -> StarletteJSONResponse:
        await request.body()
        endpoint_calls.append("plain_upload")
        return StarletteJSONResponse({"ok": True})

    app = FastAPI(routes=[Route("/plain-upload", _plain_upload, methods=["POST"])], max_body_size=8)
    plugin = VertebraPlugin(app)
    plugin.ensure_finalized(app)
    assert all(not compiled.is_bypass_eligible for compiled in plugin.compiled_routes.values())

    limited = await dispatch_asgi_http(
        cast("Any", app),
        method="POST",
        path="/plain-upload",
        headers=[(b"content-type", b"application/json")],
        body=b'{"data":"0123456789abcdef"}',
    )
    assert limited.status == 413
    assert endpoint_calls == []


def test_fastapi_vite_extension_skips_global_bridge_registration_by_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FastAPI ViteExtension skips global bridge registration unless register_bridge=True."""
    registered: list[str] = []
    monkeypatch.setattr(
        "vertebra.extensions.web.vite.register_vite_bridge",
        lambda _bridge, *, name="default": registered.append(name),
    )
    app = FastAPI()
    ext = ViteExtension(config=ViteConfig(asset_url="/static/"))
    assert ext.init_app(app) is app
    assert registered == []
    assert ext.init_app(app, bridge_name="custom", register_bridge=True) is app
    assert registered == ["custom"]
