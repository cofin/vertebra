"""Unit tests for the standalone Django Vertebra plugin, fastpath, MCP, mail, channels, and middleware."""

import asyncio
import contextlib
import io
import subprocess
import sys
import threading
import time
import warnings
from concurrent.futures import ThreadPoolExecutor
from email.message import MIMEPart
from types import MappingProxyType, ModuleType, SimpleNamespace
from typing import TYPE_CHECKING, Any, ClassVar, cast

import jwt
import msgspec
import pydantic
import pytest
from django.apps import AppConfig, apps
from django.conf import settings
from django.core.mail import EmailMessage as DjangoEmailMessage
from django.core.mail import EmailMultiAlternatives
from django.core.mail.backends.base import BaseEmailBackend
from django.http import HttpResponse, StreamingHttpResponse
from django.template import Context, Engine
from django.utils import deprecation as django_deprecation

import vertebra.extensions.django.channels as django_channels_mod
import vertebra.extensions.django.db.backends as django_backends
import vertebra.extensions.django.fastpath as django_fp_mod
import vertebra.extensions.django.router as django_router_mod
from tests.unit.extensions.django._isolation import ensure_django_configured
from vertebra._vertebra import AsgiProtocol, AsgiScope, Request, WsgiEnviron, WsgiInput, run_wsgi_callable
from vertebra.agent.mcp.client import mcp_request_headers
from vertebra.agent.mcp.models import MCP_PROTOCOL_VERSION
from vertebra.agent.mcp.models import MCPConfig as CanonicalMCPConfig
from vertebra.agent.mcp.protocol import stateless_request_meta
from vertebra.agent.mcp.routes import WsgiMCPApp
from vertebra.extensions.django import (
    AsyncAPIDocsConfig,
    AsyncStorageRegistry,
    CacheBackend,
    ChannelFull,
    ChannelLayer,
    DirectRouteDispatcher,
    DjangoStorage,
    EmailBackend,
    JSONParser,
    JSONRenderer,
    JWKSVerifier,
    MCPConfig,
    NinjaJSONParser,
    NinjaJSONRenderer,
    OpenAPIConfig,
    RouteCompiler,
    SecurityBridge,
    StructuredView,
    SwaggerDocsConfig,
    SyncStorageRegistry,
    TaskBackend,
    TemplateBridge,
    VertebraAppConfig,
    VertebraConfig,
    VertebraPlugin,
    ViteBridge,
    ViteConfig,
    apply_drf_acceleration,
    apply_ninja_acceleration,
    attach_vite,
    check_vertebra_settings,
    convert_django_pattern,
    mcp_tool,
    offload_middlewares,
    vertebra_view,
)
from vertebra.extensions.django.fastpath import (
    CompiledRoute,
    dispatch_django_direct,
    http_status_line,
)
from vertebra.extensions.django.mail import EmailConfig
from vertebra.extensions.django.mcp import ToolRegistry, dispatch_mcp_request
from vertebra.extensions.django.templatetags.vertebra_vite import vite_asset, vite_hmr_client
from vertebra.framework.frontend.vite import ViteBridge as NeutralViteBridge
from vertebra.framework.frontend.vite import ViteConfig as NeutralViteConfig
from vertebra.framework.frontend.vite import clear_vite_bridges, get_active_vite_bridge, register_vite_bridge
from vertebra.framework.security import AuthenticatedPrincipal, JWKSUnavailableError
from vertebra.framework.security import JWKSVerifier as NeutralJWKSVerifier
from vertebra.framework.storage import AsyncStorageRegistry as NeutralAsyncStorageRegistry
from vertebra.framework.storage import SyncStorageRegistry as NeutralSyncStorageRegistry
from vertebra.server.channels import ChannelBus
from vertebra.server.routing.compiled import coerce_path_param as real_coerce_path_param
from vertebra.storage import AsyncObjectStore, MemoryConfig, SyncObjectStore
from vertebra.utils.concurrency import run_async
from vertebra.utils.serializers import decode_json, encode_json_bytes

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

ensure_django_configured()


class OrderInput(msgspec.Struct, frozen=True, gc=False):
    """Order creation input."""

    sku: str
    qty: int


class OrderRecord(msgspec.Struct, frozen=True, gc=False):
    """Hydrated order DTO."""

    id: int
    sku: str
    qty: int


class PydanticOrderInput(pydantic.BaseModel):
    """Pydantic order creation input."""

    sku: str
    qty: int


class _MockPatternObj:
    """Minimal Django RoutePattern / RegexPattern double."""

    def __init__(self, route: str, *, regex: str | None = None) -> None:
        self._route = route
        self._regex = regex


class _MockURLPattern:
    """Minimal Django URLPattern double."""

    def __init__(
        self,
        route: str,
        callback: "Callable[..., Any]",
        *,
        name: str | None = None,
        regex: str | None = None,
    ) -> None:
        self.pattern = _MockPatternObj(route, regex=regex)
        self.callback = callback
        self.name = name


class _MockURLResolver:
    """Minimal Django URLResolver double."""

    def __init__(self, prefix: str, url_patterns: list[Any], *, namespace: str | None = None) -> None:
        self.pattern = _MockPatternObj(prefix)
        self.url_patterns = url_patterns
        self.namespace = namespace


class _MockDjangoSettings:
    """Minimal Django settings object double."""

    def __init__(self, static_root: str) -> None:
        self.MIDDLEWARE = [
            "django.middleware.security.SecurityMiddleware",
            "whitenoise.middleware.WhiteNoiseMiddleware",
            "corsheaders.middleware.CorsMiddleware",
            "django.middleware.gzip.GZipMiddleware",
        ]
        self.CORS_ALLOWED_ORIGINS = ["https://portal.example.com"]
        self.CORS_ALLOW_CREDENTIALS = True
        self.STATIC_URL = "/static/"
        self.STATIC_ROOT = static_root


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


def test_django_route_compiler_fastpath_openapi_and_mcp(tmp_path: Any) -> None:
    """Verify Django pattern conversion, nested URLResolver compilation, fastpath, OpenAPI, and MCP."""
    matchit_route, converters = convert_django_pattern("orders/<int:order_id>/<path:rest>/")
    assert matchit_route == "/orders/{order_id}/{*rest}/"
    assert converters == (("order_id", "int"), ("rest", "path"))

    re_route, re_converters = convert_django_pattern(
        r"^items/(?P<item_id>[0-9]+)/$",
        is_regex=True,
    )
    assert re_route == "/items/{item_id}/"
    assert re_converters == (("item_id", "int"),)

    @mcp_tool(name="create_django_order", description="Create an order in Django")
    def create_order_view(request: Request, order_id: int, body: OrderInput) -> dict[str, Any]:
        assert request.method == "POST"
        return {"id": order_id, "sku": body.sku, "qty": body.qty}

    vertebra_view(create_order_view, methods=("POST",), status_code=201)

    def create_pydantic_view(body: PydanticOrderInput) -> PydanticOrderInput:
        return PydanticOrderInput(sku=body.sku.upper(), qty=body.qty + 2)

    vertebra_view(create_pydantic_view, methods=("POST",))

    class DetailView(StructuredView):
        def get(self, request: Request, item_id: int) -> OrderRecord:
            return OrderRecord(id=item_id, sku="CBV-SKU", qty=5)

    urlpatterns: list[Any] = [
        _MockURLResolver(
            "api/",
            [
                _MockURLPattern(
                    "orders/<int:order_id>/",
                    create_order_view,
                    name="create_order",
                ),
                _MockURLPattern(
                    "pydantic/",
                    create_pydantic_view,
                    name="create_pydantic",
                ),
                _MockURLPattern(
                    r"^items/(?P<item_id>[0-9]+)/$",
                    DetailView.as_view(),
                    name="item_detail",
                    regex=r"^items/(?P<item_id>[0-9]+)/$",
                ),
            ],
            namespace="api",
        )
    ]

    static_dir = tmp_path / "staticfiles"
    static_dir.mkdir()
    settings = _MockDjangoSettings(str(static_dir))

    clear_vite_bridges()
    try:
        plugin = VertebraPlugin(
            urlpatterns=urlpatterns,
            settings=settings,
            config=VertebraConfig(
                openapi=OpenAPIConfig(
                    title="Django Orders API",
                    version="2.0.0",
                    swagger=SwaggerDocsConfig(path="/swagger"),
                    asyncapi=AsyncAPIDocsConfig(path="/asyncapi"),
                    enabled_docs=("scalar", "swagger", "asyncapi"),
                ),
                mcp=MCPConfig(server_name="django-orders-mcp"),
                vite=ViteConfig(dev_mode=True, dev_server_url="http://localhost:5173"),
            ),
        )

        app_cfg = VertebraAppConfig()
        app_cfg.ready()

        post_req = Request.from_parts(
            method="POST",
            path="/api/orders/77/",
            headers=[(b"content-type", b"application/json")],
            body=b'{"sku":"WIDGET","qty":4}',
        )
        post_resp = plugin.handle_request(post_req)
        assert post_resp.status == 201
        assert decode_json(bytes(post_resp.body)) == {"id": 77, "sku": "WIDGET", "qty": 4}

        cbv_req = Request.from_parts(method="GET", path="/api/items/99/")
        cbv_resp = plugin.handle_request(cbv_req)
        assert cbv_resp.status == 200
        assert decode_json(bytes(cbv_resp.body)) == {"id": 99, "sku": "CBV-SKU", "qty": 5}

        def _fallback_wsgi(environ: Any, start_response: "Callable[..., Any]") -> list[bytes]:
            start_response("404 Not Found", [("content-type", "text/plain")])
            return [b"not-found"]

        wrapped_wsgi = plugin.wrap_wsgi_application(_fallback_wsgi)
        wsgi_env = WsgiEnviron.from_parts(
            method="POST",
            path="/api/pydantic/",
            headers=[(b"content-type", b"application/json")],
            body=b'{"sku":"bolt","qty":8}',
        )
        wsgi_resp = run_wsgi_callable(wrapped_wsgi, wsgi_env)
        assert wsgi_resp.status == 200
        assert decode_json(bytes(wsgi_resp.body)) == {"sku": "BOLT", "qty": 10}

        openapi_resp = plugin.handle_request(Request.from_parts(method="GET", path="/openapi.json"))
        assert openapi_resp.status == 200
        schema_doc = decode_json(bytes(openapi_resp.body))
        assert "/api/orders/{order_id}/" in schema_doc["paths"]

        scalar_resp = plugin.handle_request(Request.from_parts(method="GET", path="/docs"))
        assert scalar_resp.status == 200
        assert b"@scalar/api-reference" in bytes(scalar_resp.body)

        swagger_resp = plugin.handle_request(Request.from_parts(method="GET", path="/swagger"))
        assert swagger_resp.status == 200
        assert b"SwaggerUIBundle" in bytes(swagger_resp.body)

        asyncapi_resp = plugin.handle_request(Request.from_parts(method="GET", path="/asyncapi"))
        assert asyncapi_resp.status == 200

        mcp_headers, mcp_body = _stateless_mcp_request("tools/list")
        mcp_req = Request.from_parts(method="POST", path="/mcp", headers=mcp_headers, body=mcp_body)
        mcp_resp = plugin.handle_request(mcp_req)
        assert mcp_resp.status == 200
        mcp_data = decode_json(bytes(mcp_resp.body))
        assert any(t["name"] == "create_django_order" for t in mcp_data["result"]["tools"])

        assert plugin.offload_bundle is not None
        assert plugin.offload_bundle.compression is not None
        assert plugin.offload_bundle.cors is not None
        assert len(plugin.offload_bundle.static_mounts) == 1
        assert "django.middleware.gzip.GZipMiddleware" in settings.MIDDLEWARE
        assert isinstance(getattr(settings, "_vertebra_offload_config_json", None), str)
    finally:
        clear_vite_bridges()


@pytest.mark.parametrize("backend", ["bigquery", "duckdb", "mssql", "spanner"])
def test_vertebra_django_backends_accepted_by_plugin(backend: str) -> None:
    """All supported Vertebra Django database backends pass plugin settings validation."""
    engine = f"vertebra.extensions.django.db.backends.{backend}"
    plugin_settings = {"DATABASES": {"default": {"ENGINE": engine}}}
    plugin = VertebraPlugin(settings=plugin_settings)
    assert plugin.config is not None
    assert plugin._settings == plugin_settings
    plugin._validate_settings(plugin_settings)


async def test_django_cache_storage_mail_channels_queues_security_and_templates() -> None:
    """Verify Django CacheBackend, Storage, EmailBackend, ChannelLayer, QueuesBackend, Security, and Templates."""
    cache = CacheBackend("vertebra://default", {"TIMEOUT": 120, "KEY_PREFIX": "dj"})
    cache.set("user:1", {"name": "Alice"})
    assert cache.get("user:1") == {"name": "Alice"}
    await cache.aset("user:2", {"name": "Bob"})
    assert await cache.aget("user:2") == {"name": "Bob"}
    assert await cache.aget_many(["user:1", "user:2"]) == {
        "user:1": {"name": "Alice"},
        "user:2": {"name": "Bob"},
    }
    with pytest.raises(ValueError, match="Key 'counter' not found"):
        await cache.aincr("counter", delta=5)
    await cache.aset("counter", 0)
    assert await cache.aincr("counter", delta=5) == 5
    assert await cache.adecr("counter", delta=2) == 3

    storage = DjangoStorage(MemoryConfig(), base_url="/media/")
    assert isinstance(storage.store, SyncObjectStore)
    assert isinstance(storage.async_store, AsyncObjectStore)
    saved_name = storage.save("avatars/a.txt", b"avatar-bytes")
    assert storage.exists(saved_name) is True
    with storage.open(saved_name) as handle:
        assert handle.read() == b"avatar-bytes"
    assert storage.size(saved_name) == 12
    assert storage.url(saved_name) == "/media/avatars/a.txt"
    await storage.asave("avatars/b.txt", b"async-avatar")
    with await storage.aopen("avatars/b.txt") as handle:
        assert handle.read() == b"async-avatar"
    assert await storage.aexists("avatars/b.txt") is True
    assert await storage.asize("avatars/b.txt") == 12
    assert await storage.aurl("avatars/b.txt") == "/media/avatars/b.txt"
    await storage.adelete("avatars/b.txt")
    assert await storage.aexists("avatars/b.txt") is False

    sync_reg = SyncStorageRegistry({"default": storage.store})
    assert sync_reg.get("default") is storage.store
    async_reg = AsyncStorageRegistry({"default": storage.async_store})
    assert async_reg.get("default") is storage.async_store

    email_backend = EmailBackend(suppress_send=True)
    assert email_backend.send_messages([{"subject": "S1"}]) == 1
    assert await email_backend.asend_messages([{"subject": "S2"}]) == 1
    assert len(email_backend.outbox) == 2

    layer = ChannelLayer()
    ch = await layer.new_channel("specific")
    await layer.group_add("updates", ch)
    await layer.group_send("updates", {"type": "order.updated", "id": 10})
    msg = await layer.receive(ch)
    assert msg == {"type": "order.updated", "id": 10}

    queues = TaskBackend()

    @queues.task("sum_pair")
    def sum_pair(x: int, y: int) -> int:
        return x + y

    await queues.aenqueue("sum_pair", 19, 23)
    assert queues.run_next() == 42

    sec = SecurityBridge(jwt_secret=b"super-secret-key-at-least-32-bytes-long", rate_limit_capacity=5)
    assert sec.rate_limiter is not None
    assert sec.rate_limiter.allow("client-1") is True
    assert sec.jwt_guard is not None
    assert sec.jwt_guard.verify_header(None) is None

    clear_vite_bridges()
    try:
        attach_vite(config=ViteConfig(dev_mode=True, dev_server_url="http://localhost:5173"))
        assert "@vite/client" in str(vite_hmr_client())
        assert "http://localhost:5173/src/main.ts" in str(vite_asset("src/main.ts"))

        class _MockJinjaTemplate:
            def render(self, **kwargs: Any) -> str:
                return f"<h1>{kwargs.get('title', '')}</h1>{kwargs['vite_asset']('src/app.ts')}"

        class _MockJinjaEnv:
            def get_template(self, name: str) -> _MockJinjaTemplate:
                assert name == "index.html"
                return _MockJinjaTemplate()

        tpl_bridge = TemplateBridge(jinja_env=_MockJinjaEnv(), default_context={"title": "Dashboard"})
        rendered_resp = tpl_bridge.render_to_response("index.html")
        assert rendered_resp.status == 200
        assert b"<h1>Dashboard</h1>" in bytes(rendered_resp.body)
        assert b"http://localhost:5173/src/app.ts" in bytes(rendered_resp.body)
    finally:
        clear_vite_bridges()


async def test_django_fastpath_async_views_cached_msgspec_view_wrap_asgi_and_send_raw_response() -> None:
    """Verify Django DirectRouteDispatcher supports async def views, caches stateless StructuredView, and uses send_raw_response."""

    async def create_async_order_view(
        request: Request,
        order_id: int,
        body: OrderInput,
    ) -> OrderRecord:
        assert request.method == "POST"
        await asyncio.sleep(0)
        return OrderRecord(id=order_id, sku=body.sku, qty=body.qty)

    vertebra_view(create_async_order_view, methods=("POST",), status_code=201)

    class CachedAsyncItemView(StructuredView):
        stateless: ClassVar[bool] = True
        init_count: ClassVar[int] = 0

        def __init__(self, **kwargs: Any) -> None:
            type(self).init_count += 1
            for k, v in kwargs.items():
                setattr(self, k, v)

        def get(self, request: Request, item_id: int) -> OrderRecord:
            return OrderRecord(id=item_id, sku="SYNC-CBV", qty=1)

        async def post(self, request: Request, item_id: int, body: OrderInput) -> OrderRecord:
            return OrderRecord(id=item_id, sku=body.sku, qty=body.qty)

    cbv_fn = CachedAsyncItemView.as_view()
    assert CachedAsyncItemView.init_count == 1

    urlpatterns: list[Any] = [
        _MockURLPattern(
            "orders/<int:order_id>/",
            create_async_order_view,
            name="create_async_order",
        ),
        _MockURLPattern(
            "items/<int:item_id>/",
            cbv_fn,
            name="cached_item_view",
        ),
    ]
    compiler = RouteCompiler(urlpatterns=urlpatterns)
    fastpath = DirectRouteDispatcher.from_app(SimpleNamespace(urlpatterns=urlpatterns))
    assert fastpath is not None
    wrapped_wsgi = fastpath.wrap_wsgi()
    attached_fastpath: Any = getattr(wrapped_wsgi, "__vertebra_fastpath__", None)
    assert attached_fastpath is fastpath
    assert len(compiler.entries) == len(fastpath.routes)

    get_req_1 = Request.from_parts(method="GET", path="/items/10/")
    get_req_2 = Request.from_parts(method="GET", path="/items/20/")
    resp_1 = fastpath.dispatch(get_req_1)
    resp_2 = fastpath.dispatch(get_req_2)
    assert resp_1 is not None and resp_2 is not None
    assert CachedAsyncItemView.init_count == 1

    post_cbv_req = Request.from_parts(
        method="POST",
        path="/items/30/",
        headers=[(b"content-type", b"application/json")],
        body=b'{"sku":"ASYNC-CBV","qty":4}',
    )
    assert fastpath.dispatch(post_cbv_req) is None
    assert CachedAsyncItemView.init_count == 1

    raw_wsgi_calls: list[tuple[int, Any, bytes]] = []

    class _RawWsgiStartResponse:
        def __call__(self, _status_line: str, _headers: Any) -> None:
            raise AssertionError("Standard start_response must not be called when send_raw_response is present")

        def send_raw_response(self, status: int, headers: Any, body: bytes) -> list[bytes]:
            raw_wsgi_calls.append((status, headers, body))
            return [body]

    async_wsgi_env = WsgiEnviron.from_parts(
        method="POST",
        path="/items/40/",
        headers=[(b"content-type", b"application/json")],
        body=b'{"sku":"WSGI-RAW","qty":6}',
    )
    assert fastpath.dispatch_wsgi(async_wsgi_env, _RawWsgiStartResponse()) is None
    assert raw_wsgi_calls == []

    sync_wsgi_env = WsgiEnviron.from_parts(method="GET", path="/items/40/")
    wsgi_chunks = fastpath.dispatch_wsgi(sync_wsgi_env, _RawWsgiStartResponse())
    assert wsgi_chunks is not None
    assert len(raw_wsgi_calls) == 1
    assert raw_wsgi_calls[0][0] == 200
    assert decode_json(raw_wsgi_calls[0][2]) == {"id": 40, "sku": "SYNC-CBV", "qty": 1}

    asgi_app = fastpath.wrap_asgi()
    proto = AsgiProtocol(b'{"sku":"ASGI-DJ","qty":9}')
    scope = AsgiScope.from_parts(
        method="POST",
        path="/django/orders/55/",
        headers=[(b"content-type", b"application/json")],
        body=b'{"sku":"ASGI-DJ","qty":9}',
    )
    scope["root_path"] = "/django"
    await asgi_app(scope, proto.receive, proto.send)
    assert proto.complete is True
    assert proto.status == 201
    assert decode_json(proto.take_response().body) == {"id": 55, "sku": "ASGI-DJ", "qty": 9}


@pytest.mark.parametrize(
    ("method", "packet", "expected_status", "check_kind", "expected_value"),
    [
        ("POST", _stateless_mcp_request("server/discover"), 200, "supportedVersions", MCP_PROTOCOL_VERSION),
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
    ids=["discover", "get-405", "forbidden-origin", "notification-202"],
)
def test_django_mcp_protocol_request_cases(
    method: str,
    packet: tuple[list[tuple[bytes, bytes]], bytes],
    expected_status: int,
    check_kind: str | None,
    expected_value: Any,
) -> None:
    """Django MCP endpoint handles discovery, method checks, origin validation, and notifications."""
    plugin = VertebraPlugin(
        urlpatterns=[],
        config=VertebraConfig(mcp=MCPConfig(server_name="django-mcp")),
    )
    headers, body = packet
    resp = plugin.handle_request(Request.from_parts(method=method, path="/mcp", headers=headers, body=body))
    assert resp.status == expected_status
    if check_kind == "supportedVersions":
        assert expected_value in decode_json(bytes(resp.body))["result"]["supportedVersions"]
    elif check_kind == "empty_body":
        assert bytes(resp.body) == expected_value


def test_django_mcp_shares_wsgi_mcp_app_and_reuses_persistent_portal() -> None:
    """Django MCP uses canonical MCPConfig, WsgiMCPApp over MCPCore, and reuses the persistent Portal loop."""
    assert MCPConfig is CanonicalMCPConfig

    observed_loops: list[tuple[int, int]] = []

    @mcp_tool(name="django_probe_loop", description="Probe active event loop in Django")
    async def django_probe_loop(seq: int) -> dict[str, int]:
        loop = asyncio.get_running_loop()
        observed_loops.append((id(loop), threading.get_ident()))
        return {"seq": seq}

    vertebra_view(django_probe_loop, methods=("POST",), status_code=200)

    urlpatterns: list[Any] = [
        _MockURLPattern(
            "probe/<int:seq>/",
            django_probe_loop,
            name="django_probe_loop",
        )
    ]
    plugin = VertebraPlugin(
        urlpatterns=urlpatterns,
        config=VertebraConfig(mcp=MCPConfig(server_name="django-mcp")),
    )
    assert isinstance(getattr(plugin, "_mcp_app", None), WsgiMCPApp)

    wrapped_wsgi = plugin.wrap_wsgi_application(lambda _e, sr: (sr("404 Not Found", []), [b""])[1])
    wsgi_get = run_wsgi_callable(wrapped_wsgi, WsgiEnviron.from_parts(method="GET", path="/mcp"))
    assert wsgi_get.status == 405

    def _call_tool(seq: int) -> None:
        headers, body = _stateless_mcp_request(
            "tools/call", request_id=seq, params={"name": "django_probe_loop", "arguments": {"seq": seq}}
        )
        wsgi_call = run_wsgi_callable(
            wrapped_wsgi,
            WsgiEnviron.from_parts(
                method="POST",
                path="/mcp",
                headers=headers,
                body=body,
            ),
        )
        assert wsgi_call.status == 200

    _call_tool(1)
    _call_tool(2)

    assert len(observed_loops) == 2
    assert observed_loops[0] == observed_loops[1]


def test_django_app_config_create_setup_and_root_urlconf_dispatch(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify AppConfig.create, django.setup registry entry, zero-arg init, and ROOT_URLCONF plugin dispatch."""
    live_cfg = cast("VertebraAppConfig", apps.get_app_config("vertebra_django"))
    assert isinstance(live_cfg, AppConfig)
    assert live_cfg.label == "vertebra_django"
    assert isinstance(live_cfg.plugin, VertebraPlugin)

    direct_cfg = VertebraAppConfig()
    assert isinstance(direct_cfg, AppConfig)
    assert direct_cfg.name == "vertebra.extensions.django"
    assert direct_cfg.label == "vertebra_django"

    def ping_view(request: Request) -> dict[str, str]:
        _ = request
        return {"status": "ok"}

    vertebra_view(ping_view, methods=("GET",))

    urlconf_mod = ModuleType("test_vertebra_root_urlconf")
    cast("Any", urlconf_mod).urlpatterns = [_MockURLPattern("health/", ping_view, name="health")]
    monkeypatch.setitem(sys.modules, "test_vertebra_root_urlconf", urlconf_mod)
    monkeypatch.setattr(settings, "ROOT_URLCONF", "test_vertebra_root_urlconf", raising=False)
    monkeypatch.setattr(settings, "VERTEBRA", {"compile_routes": True, "enable_fastpath": True}, raising=False)

    created_cfg = cast("VertebraAppConfig", AppConfig.create("vertebra.extensions.django.apps.VertebraAppConfig"))
    assert isinstance(created_cfg, AppConfig)
    assert created_cfg.label == "vertebra_django"
    created_cfg.ready()
    assert created_cfg.plugin is not None
    resp = created_cfg.plugin.handle_request(Request.from_parts(method="GET", path="/health/"))
    assert resp.status == 200
    assert decode_json(bytes(resp.body)) == {"status": "ok"}


def test_django_email_backend_base_class_open_close_and_zero_deprecation_warnings() -> None:
    """Verify EmailBackend subclasses BaseEmailBackend with suppress_send=False default and zero 2028 warnings."""
    default_backend = EmailBackend()
    assert isinstance(default_backend, BaseEmailBackend)
    assert default_backend.suppress_send is False

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        backend = EmailBackend(
            host="localhost",
            port=25,
            username="test-user",
            password="test-token-placeholder",
            use_tls=False,
            fail_silently=False,
            suppress_send=True,
            alias="default",
        )
        assert backend.open() is False
        django_msg = DjangoEmailMessage(
            subject="Order Ready",
            body="Dispatched",
            from_email="noreply@example.com",
            to=["customer@example.com"],
        )
        assert backend.send_messages([django_msg]) == 1
        assert len(backend.outbox) == 1
        assert backend.outbox[0].subject == "Order Ready"
        assert backend.outbox[0].to == ("customer@example.com",)
        backend.close()

    warning_cls = cast("type[Warning]", getattr(django_deprecation, "RemovedInDjango2028Warning", DeprecationWarning))
    deprecations = [w for w in caught if issubclass(w.category, warning_cls)]
    assert deprecations == []

    live_backend = EmailBackend(
        suppress_send=False,
        config=EmailConfig(backend="resend", api_key="test-token-placeholder"),
    )
    assert live_backend.open() is True
    assert live_backend.open() is False
    live_backend.close()
    assert live_backend.open() is True
    live_backend.close()


async def test_django_adapters_delegate_to_neutral_framework_modules_and_security_middleware() -> None:
    """Verify Django adapters re-export neutral modules and enforce SecurityBridge middleware."""
    assert JWKSVerifier is NeutralJWKSVerifier
    assert SyncStorageRegistry is NeutralSyncStorageRegistry
    assert AsyncStorageRegistry is NeutralAsyncStorageRegistry
    assert ViteBridge is NeutralViteBridge
    assert ViteConfig is NeutralViteConfig

    secret = "test-token-placeholder-32-bytes-minimum"
    token = jwt.encode(
        {"sub": "django-user", "exp": int(time.time()) + 300},
        secret,
        algorithm="HS256",
    )
    sec = SecurityBridge(jwt_secret=secret, rate_limit_capacity=2, rate_limit_refill=0.0)
    middleware = sec.create_middleware(lambda req: SimpleNamespace(status_code=200, principal=req.vertebra_principal))

    authed_req = SimpleNamespace(META={"REMOTE_ADDR": "10.0.0.1", "HTTP_AUTHORIZATION": f"Bearer {token}"})
    ok_resp = middleware(authed_req)
    assert ok_resp.status_code == 200
    assert ok_resp.principal.sub == "django-user"

    unauth_req = SimpleNamespace(META={"REMOTE_ADDR": "10.0.0.1"})
    unauth_resp = middleware(unauth_req)
    assert unauth_resp.status_code == 401

    limited_resp = middleware(authed_req)
    assert limited_resp.status_code == 429

    layer = ChannelLayer()
    await layer.send("orders.events", {"type": "created", "id": 1})
    assert await layer.receive("orders.events") == {"type": "created", "id": 1}
    await layer.aclose()

    clear_vite_bridges()
    try:
        bridge = attach_vite(config=ViteConfig(dev_mode=True, dev_server_url="http://localhost:5173"))
        assert "@vite/client" in bridge.hmr_client_tag()
        assert "http://localhost:5173/src/main.ts" in bridge.asset_tags("src/main.ts")
    finally:
        clear_vite_bridges()


def test_django_extension_subprocess_isolation_without_cross_imports() -> None:
    """All non-DB Django modules import cleanly when django, litestar, flask, and alchemy are blocked."""
    script = """
import importlib
import sys

for blocked in (
    "django",
    "litestar",
    "flask",
    "alchemy",
    "vertebra.extensions.litestar",
    "vertebra.extensions.flask",
    "vertebra.extensions.alchemy",
):
    sys.modules[blocked] = None

modules = (
    "vertebra.extensions.django",
    "vertebra.extensions.django.apps",
    "vertebra.extensions.django.cache",
    "vertebra.extensions.django.channels",
    "vertebra.extensions.django.checks",
    "vertebra.extensions.django.drf",
    "vertebra.extensions.django.fastpath",
    "vertebra.extensions.django.mail",
    "vertebra.extensions.django.mcp",
    "vertebra.extensions.django.ninja",
    "vertebra.extensions.django.offload",
    "vertebra.extensions.django.openapi",
    "vertebra.extensions.django.orm",
    "vertebra.extensions.django.plugin",
    "vertebra.extensions.django.router",
    "vertebra.extensions.django.security",
    "vertebra.extensions.django.storage",
    "vertebra.extensions.django.tasks",
    "vertebra.extensions.django.templatetags.vertebra_vite",
    "vertebra.extensions.django.management.commands.vertebra_worker",
)
for mod_name in modules:
    importlib.import_module(mod_name)

from vertebra.extensions.django.management.commands.vertebra_worker import Command
from vertebra.typing import MissingDependencyError

try:
    Command()
except MissingDependencyError as exc:
    assert "django" in str(exc)
else:
    raise AssertionError("Expected MissingDependencyError when invoking Command without django")
"""
    result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize(
    ("bridge_kwargs", "claims", "expected_status"),
    [
        pytest.param(
            {"issuer": "https://auth.example.test", "audience": "orders-api"},
            {"iss": "https://auth.example.test", "aud": "orders-api"},
            200,
            id="expected-issuer-and-audience",
        ),
        pytest.param({"audience": "orders-api"}, {"aud": "billing-api"}, 401, id="another-audience"),
        pytest.param(
            {"issuer": "https://auth.example.test"},
            {"iss": "https://evil.example.test"},
            401,
            id="another-issuer",
        ),
        pytest.param({}, {"aud": "billing-api"}, 401, id="audience-carried-but-none-expected"),
    ],
)
def test_django_security_bridge_checks_jwt_issuer_and_audience(
    bridge_kwargs: dict[str, Any], claims: dict[str, Any], expected_status: int
) -> None:
    """SecurityBridge passes issuer and audience to JWTAuthGuard and answers 401 for another issuer or audience."""
    secret = "test-token-placeholder-32-bytes-minimum"
    token = jwt.encode({"sub": "django-user", "exp": int(time.time()) + 300, **claims}, secret, algorithm="HS256")
    bridge = SecurityBridge(jwt_secret=secret, **bridge_kwargs)
    middleware = bridge.create_middleware(lambda _request: SimpleNamespace(status_code=200))
    request = SimpleNamespace(META={"REMOTE_ADDR": "10.0.0.1", "HTTP_AUTHORIZATION": f"Bearer {token}"})
    assert middleware(request).status_code == expected_status


@pytest.mark.parametrize("bridge_kwargs", [{"issuer": "https://auth.example.test"}, {"audience": "orders-api"}])
def test_django_security_bridge_rejects_issuer_or_audience_without_jwt_secret(bridge_kwargs: dict[str, Any]) -> None:
    """SecurityBridge refuses issuer or audience when no jwt_secret builds the guard that would check them."""
    with pytest.raises(ValueError, match="require jwt_secret"):
        SecurityBridge(**bridge_kwargs)


async def test_django_fastpath_is_strictly_opt_in_and_returns_none_without_opt_in_routes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Regular Django views never bypass middleware and DirectRouteDispatcher.from_app returns None when none opt in."""

    def regular_view(request: Request) -> dict[str, str]:
        _ = request
        return {"bypassed": "should-not-run"}

    plain_patterns = [_MockURLPattern("secret/", regular_view, name="secret")]
    assert DirectRouteDispatcher.from_app(SimpleNamespace(urlpatterns=plain_patterns)) is None

    compiler = RouteCompiler(urlpatterns=plain_patterns)
    fp = DirectRouteDispatcher(compiler)
    assert fp.dispatch(Request.from_parts(method="GET", path="/secret/")) is None
    assert fp.dispatch_wsgi({"REQUEST_METHOD": "GET", "PATH_INFO": "/secret/"}, lambda _s, _h: None) is None
    assert await fp.dispatch_async({"type": "http", "method": "GET", "path": "/secret/"}, None, None) is None

    @vertebra_view(methods=("GET",))
    def opted_in(request: Request) -> dict[str, str]:
        _ = request
        return {"ok": "yes"}

    urlconf_mod = ModuleType("test_fp_root_urlconf")
    cast("Any", urlconf_mod).urlpatterns = [_MockURLPattern("ping/", opted_in, name="ping")]
    monkeypatch.setitem(sys.modules, "test_fp_root_urlconf", urlconf_mod)
    monkeypatch.setattr(settings, "ROOT_URLCONF", "test_fp_root_urlconf", raising=False)
    from_settings = DirectRouteDispatcher.from_app(SimpleNamespace(urlconf=None))
    assert from_settings is not None
    resp = from_settings.dispatch(Request.from_parts(method="GET", path="/ping/"))
    assert resp is not None
    assert decode_json(bytes(resp.body)) == {"ok": "yes"}


async def test_django_fastpath_dispatch_async_preserves_headers_query_and_scheme() -> None:
    """ASGI fastpath populates headers, query string, TLS scheme, and path params on Request."""
    captured: dict[str, Any] = {}

    @vertebra_view(methods=("GET",))
    async def inspect_view(request: Request, item_id: int) -> dict[str, Any]:
        captured["headers"] = request.headers_dict()
        captured["query"] = request.query
        captured["item_id"] = item_id
        captured["path"] = request.path
        captured["raw_path"] = request.raw_path
        return {"ok": True}

    fp = DirectRouteDispatcher.from_app(
        SimpleNamespace(urlpatterns=[_MockURLPattern("items/<int:item_id>/", inspect_view)])
    )
    assert fp is not None
    scope = {
        "type": "http",
        "method": "GET",
        "scheme": "https",
        "path": "/items/42/",
        "query_string": b"page=2&sort=asc",
        "headers": [(b"x-trace-id", b"abc-123"), (b"host", b"api.example.test")],
    }
    outcome = await fp.dispatch_async(scope, None, None, body=b"")
    assert outcome is not None
    status, _headers, _body = outcome
    assert status == 200
    assert captured["item_id"] == 42
    assert captured["path"] == "/items/42"
    assert captured["raw_path"] == b"/items/42/"
    assert captured["query"] == "page=2&sort=asc"
    assert captured["headers"]["x-trace-id"] == "abc-123"


def test_msgspec_view_instantiates_per_request_by_default() -> None:
    """StructuredView creates a fresh instance per request unless stateless=True is set."""

    class StatefulView(StructuredView):
        instances: ClassVar[list["StatefulView"]] = []

        def get(self, request: Request) -> dict[str, int]:
            _ = request
            type(self).instances.append(self)
            return {"count": len(type(self).instances)}

    fp = DirectRouteDispatcher.from_app(
        SimpleNamespace(urlpatterns=[_MockURLPattern("stateful/", StatefulView.as_view())])
    )
    assert fp is not None
    assert fp.dispatch(Request.from_parts(method="GET", path="/stateful/")) is not None
    assert fp.dispatch(Request.from_parts(method="GET", path="/stateful/")) is not None
    assert len(StatefulView.instances) == 2
    assert StatefulView.instances[0] is not StatefulView.instances[1]


def test_django_fastpath_preserves_set_cookie_skips_streaming_and_maps_decode_errors() -> None:
    """DirectRouteDispatcher emits all Set-Cookie headers, falls back on StreamingHttpResponse, and maps bad JSON to 400."""

    @vertebra_view(methods=("GET",))
    def cookie_view(request: Request) -> HttpResponse:
        _ = request
        response = HttpResponse("ok", status=201)
        response.set_cookie("sessionid", "abc")
        response.set_cookie("csrftoken", "xyz")
        return response

    @vertebra_view(methods=("GET",))
    def stream_view(request: Request) -> StreamingHttpResponse:
        _ = request
        return StreamingHttpResponse(iter([b"chunk-1", b"chunk-2"]))

    @vertebra_view(methods=("POST",))
    def create_view(body: OrderInput) -> dict[str, Any]:
        return {"sku": body.sku}

    patterns = [
        _MockURLPattern("cookies/", cookie_view),
        _MockURLPattern("stream/", stream_view),
        _MockURLPattern("create/", create_view),
    ]
    fp = DirectRouteDispatcher.from_app(SimpleNamespace(urlpatterns=patterns))
    assert fp is not None

    recorded_status: list[str] = []
    recorded_headers: list[list[tuple[str, str]]] = []

    def _sr(status: str, headers: list[tuple[str, str]]) -> None:
        recorded_status.append(status)
        recorded_headers.append(headers)

    chunks = fp.dispatch_wsgi({"REQUEST_METHOD": "GET", "PATH_INFO": "/cookies/"}, _sr)
    assert chunks == [b"ok"]
    assert recorded_status[0] == "201 Created"
    cookie_vals = [v for k, v in recorded_headers[0] if k == "set-cookie"]
    assert len(cookie_vals) == 2
    assert any("sessionid=abc" in c for c in cookie_vals)
    assert any("csrftoken=xyz" in c for c in cookie_vals)

    assert fp.dispatch(Request.from_parts(method="GET", path="/stream/")) is None

    bad_req = Request.from_parts(method="POST", path="/create/", body=b"{not-json")
    bad_resp = fp.dispatch(bad_req)
    assert bad_resp is not None
    assert bad_resp.status == 400

    oversized_env = {
        "REQUEST_METHOD": "POST",
        "PATH_INFO": "/create/",
        "CONTENT_LENGTH": str(20 * 1024 * 1024),
        "wsgi.input": io.BytesIO(b"{}"),
    }
    status_lines: list[str] = []
    fp.dispatch_wsgi(oversized_env, lambda s, _h: status_lines.append(s))
    assert status_lines == [http_status_line(413)]
    assert status_lines[0].startswith("413 ")
    assert not status_lines[0].endswith("ERROR")
    assert http_status_line(404) == "404 Not Found"
    assert http_status_line(599) == "599 ERROR"


@pytest.mark.parametrize(
    ("path", "expected_name", "expected_params"),
    [
        ("/items/123/", "by_int", {"id": "123"}),
        ("/items/my-slug/", "by_slug", {"slug": "my-slug"}),
        ("/items/550e8400-e29b-41d4-a716-446655440000/", "by_uuid", {"uid": "550e8400-e29b-41d4-a716-446655440000"}),
        ("/files/report-77.json", "inline", {"num": "77"}),
    ],
    ids=["int", "slug", "uuid", "inline-param"],
)
def test_django_route_compiler_typed_and_inline_patterns(
    path: str,
    expected_name: str,
    expected_params: dict[str, str],
) -> None:
    """RouteCompiler enforces typed converters so int does not shadow uuid or slug and supports inline params."""

    def _noop() -> None:
        return None

    patterns = [
        _MockURLPattern("items/<int:id>/", _noop, name="by_int"),
        _MockURLPattern("items/<uuid:uid>/", _noop, name="by_uuid"),
        _MockURLPattern("items/<slug:slug>/", _noop, name="by_slug"),
        _MockURLPattern("files/report-<int:num>.json", _noop, name="inline"),
    ]
    compiler = RouteCompiler(urlpatterns=patterns)
    matched = compiler.router.match_route("GET", path)
    assert matched is not None
    handler_id, params = matched
    assert compiler.entries_by_id[handler_id].name == expected_name
    assert params == expected_params
    assert compiler.router.match_route("HEAD", path) is not None
    assert compiler.router.match_route("OPTIONS", path) is not None


def test_django_offload_middlewares_safety_cors_static_and_compression(
    tmp_path: "Path",
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """offload_middlewares supports tuple STATICFILES_DIRS, CDN URLs, full CORS, WhiteNoise, and gated stripping."""
    static_root = tmp_path / "static_root"
    extra_dir = tmp_path / "extra"
    prefixed_dir = tmp_path / "vendor"
    wn_root = tmp_path / "wn_root"
    static_root.mkdir()
    extra_dir.mkdir()
    prefixed_dir.mkdir()
    wn_root.mkdir()

    cfg = SimpleNamespace(
        MIDDLEWARE=[
            "django.middleware.security.SecurityMiddleware",
            "django_compression_middleware.middleware.CompressionMiddleware",
            "corsheaders.middleware.CorsMiddleware",
            "whitenoise.middleware.WhiteNoiseMiddleware",
        ],
        STATIC_URL="/static/",
        STATIC_ROOT=str(static_root),
        STATICFILES_DIRS=[str(extra_dir), ("vendor", str(prefixed_dir))],
        WHITENOISE_MAX_AGE=31536000,
        WHITENOISE_ROOT=str(wn_root),
        WHITENOISE_INDEX_FILE=True,
        CORS_ALLOWED_ORIGINS=["https://app.example.test"],
        CORS_ALLOWED_ORIGIN_REGEXES=[r"^https://.*\.example\.test$", r"^https://partner\.test$"],
        CORS_ALLOW_METHODS=["GET", "POST"],
        CORS_ALLOW_HEADERS=["Authorization", "Content-Type"],
        CORS_EXPOSE_HEADERS=["X-Request-Id"],
        CORS_ALLOW_CREDENTIALS=True,
    )
    monkeypatch.delenv("VERTEBRA_SERVER_ACTIVE", raising=False)
    monkeypatch.delenv("VERTEBRA_RUST_OFFLOAD", raising=False)
    plan_inactive = offload_middlewares(cfg)
    assert plan_inactive.compression is not None
    assert plan_inactive.compression.backend == "zstd"
    assert plan_inactive.cors is not None
    assert plan_inactive.cors.allow_methods == ("GET", "POST")
    assert plan_inactive.cors.allow_headers == ("Authorization", "Content-Type")
    assert plan_inactive.cors.expose_headers == ("X-Request-Id",)
    assert plan_inactive.cors.allow_origin_regex == r"(?:^https://.*\.example\.test$)|(?:^https://partner\.test$)"
    prefixes = {m.path_prefix: m for m in plan_inactive.static_mounts}
    assert set(prefixes) == {"/static", "/static/vendor", "/"}
    assert prefixes["/"].html_mode is True
    assert prefixes["/static"].headers == {"cache-control": "public, max-age=31536000"}
    assert len(cfg.MIDDLEWARE) == 4

    monkeypatch.setenv("VERTEBRA_SERVER_ACTIVE", "1")
    offload_middlewares(cfg)
    assert cfg.MIDDLEWARE == ["django.middleware.security.SecurityMiddleware"]

    unsafe_cors = SimpleNamespace(
        MIDDLEWARE=["corsheaders.middleware.CorsMiddleware"],
        CORS_ALLOW_ALL_ORIGINS=True,
        CORS_ALLOW_CREDENTIALS=True,
        STATIC_URL="https://cdn.example.test/static/",
        STATIC_ROOT=str(static_root),
    )
    unsafe_plan = offload_middlewares(unsafe_cors, rust_offload_active=True)
    assert unsafe_plan.cors is None
    assert unsafe_plan.static_mounts == ()
    assert unsafe_cors.MIDDLEWARE == ["corsheaders.middleware.CorsMiddleware"]


@pytest.mark.parametrize(
    "engine",
    ["mssql", "django_duckdb.backend", "django_bigquery.backend"],
)
def test_django_plugin_allows_third_party_non_vertebra_db_backends(engine: str) -> None:
    """Non-Vertebra third-party DB backends are not rejected when Vertebra acts as the HTTP server."""
    plugin = VertebraPlugin(settings={"DATABASES": {"default": {"ENGINE": engine}}})
    assert plugin.config is not None


def test_django_system_checks_warn_on_threads_and_unsafe_cors(monkeypatch: pytest.MonkeyPatch) -> None:
    """check_vertebra_settings emits W001 for high WSGI threads with persistent CONN_MAX_AGE and W002 for CORS."""
    monkeypatch.setattr(settings, "VERTEBRA_WSGI_THREADS", 32, raising=False)
    monkeypatch.setattr(
        settings, "DATABASES", {"default": {"ENGINE": "django.db.backends.sqlite3", "CONN_MAX_AGE": 60}}, raising=False
    )
    monkeypatch.setattr(settings, "CORS_ALLOW_ALL_ORIGINS", True, raising=False)
    monkeypatch.setattr(settings, "CORS_ALLOW_CREDENTIALS", True, raising=False)
    ids = {w.id for w in check_vertebra_settings()}
    assert {"vertebra.W001", "vertebra.W002"} <= ids


async def test_django_security_bridge_enforces_jwks_verifier() -> None:
    """SecurityBridge middleware enforces jwks_verifier when configured for both sync and async views."""

    class _FakeJWKS:
        def __init__(self, *, mode: str = "ok") -> None:
            self.mode = mode

        def verify_token_sync(self, token: str) -> AuthenticatedPrincipal:
            if self.mode == "unavailable":
                raise JWKSUnavailableError("jwks offline")
            if token != "good-token":
                raise ValueError("bad signature")
            return AuthenticatedPrincipal(sub="jwks-user", scopes=("read",))

        async def verify_header(self, header: str | None) -> AuthenticatedPrincipal | None:
            if not header or not header.startswith("Bearer "):
                return None
            return self.verify_token_sync(header.split(" ", 1)[1])

    bridge = SecurityBridge(jwks_verifier=cast("Any", _FakeJWKS()), rate_limit_capacity=20)
    sync_mw = bridge.create_middleware(lambda req: SimpleNamespace(status_code=200, sub=req.vertebra_principal.sub))
    assert sync_mw(SimpleNamespace(META={"REMOTE_ADDR": "1.1.1.1"})).status_code == 401
    assert (
        sync_mw(SimpleNamespace(META={"REMOTE_ADDR": "1.1.1.1", "HTTP_AUTHORIZATION": "Bearer bad"})).status_code == 401
    )
    ok = sync_mw(SimpleNamespace(META={"REMOTE_ADDR": "1.1.1.1", "HTTP_AUTHORIZATION": "Bearer good-token"}))
    assert ok.status_code == 200
    assert ok.sub == "jwks-user"

    down_bridge = SecurityBridge(jwks_verifier=cast("Any", _FakeJWKS(mode="unavailable")), rate_limit_capacity=10)
    down_mw = down_bridge.create_middleware(lambda _req: SimpleNamespace(status_code=200))
    assert (
        down_mw(SimpleNamespace(META={"REMOTE_ADDR": "1.1.1.2", "HTTP_AUTHORIZATION": "Bearer good-token"})).status_code
        == 503
    )

    async def _async_view(req: Any) -> Any:
        return SimpleNamespace(status_code=200, sub=req.vertebra_principal.sub)

    async_mw = bridge.create_middleware(_async_view)
    assert (await async_mw(SimpleNamespace(META={"REMOTE_ADDR": "1.1.1.3"}))).status_code == 401
    async_ok = await async_mw(
        SimpleNamespace(META={"REMOTE_ADDR": "1.1.1.3", "HTTP_AUTHORIZATION": "Bearer good-token"})
    )
    assert async_ok.status_code == 200
    assert async_ok.sub == "jwks-user"


def test_django_email_backend_settings_tls_attachments_and_single_loop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """EmailBackend reads EMAIL_* without deprecation warnings, fixes TLS/STARTTLS, keeps attachments, and batches."""
    wrapped = getattr(settings, "_wrapped", settings)
    monkeypatch.setitem(vars(wrapped), "EMAIL_HOST", "smtp.settings.test")
    monkeypatch.setitem(vars(wrapped), "EMAIL_PORT", 587)
    monkeypatch.setitem(vars(wrapped), "EMAIL_USE_TLS", True)
    monkeypatch.setitem(vars(wrapped), "EMAIL_USE_SSL", False)
    monkeypatch.setitem(vars(wrapped), "EMAIL_TIMEOUT", 15)

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        backend = EmailBackend()
    warning_cls = cast("type[Warning]", getattr(django_deprecation, "RemovedInDjango2028Warning", DeprecationWarning))
    assert [w for w in caught if issubclass(w.category, warning_cls)] == []
    assert backend.host == "smtp.settings.test"
    assert backend.port == 587
    assert backend._service.config.use_starttls is True
    assert backend._service.config.use_tls is False
    assert backend._service.config.timeout_seconds == 15.0

    ssl_backend = EmailBackend(host="smtp.ssl.test", port=465, use_tls=False, use_ssl=True)
    assert ssl_backend._service.config.use_tls is True
    assert ssl_backend._service.config.use_starttls is False

    with pytest.raises(ValueError, match="mutually exclusive"):
        EmailBackend(use_tls=True, use_ssl=True)

    mem_backend = EmailBackend(use_tls=False, use_ssl=False, suppress_send=True)
    mime_part = MIMEPart()
    mime_part.set_content("hello mime", subtype="plain", disposition="attachment", filename="note.txt")
    multi = EmailMultiAlternatives(
        subject="Invoice",
        body="Plain text",
        from_email="billing@example.test",
        to=["buyer@example.test"],
    )
    multi.attach("invoice.pdf", b"%PDF-1.4", "application/pdf")
    multi.attach(mime_part)
    multi.attach_alternative("<b>HTML</b>", "text/html")
    multi.attach_alternative("BEGIN:VCALENDAR", "text/calendar")

    run_calls = 0
    orig_run = run_async

    def _counting_run(coro: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal run_calls
        run_calls += 1
        return orig_run(coro, *args, **kwargs)

    monkeypatch.setattr("vertebra.extensions.django.mail.run_coro_sync", _counting_run)
    sent = mem_backend.send_messages([multi, {"subject": "Second", "to": ["a@example.test"]}])
    assert sent == 2
    assert run_calls == 1
    captured = mem_backend.outbox[0]
    assert captured.html_body == "<b>HTML</b>"
    filenames = [a.filename for a in captured.attachments]
    assert "invoice.pdf" in filenames
    assert "note.txt" in filenames
    assert any(a.content_type == "text/calendar" for a in captured.attachments)


async def test_django_channel_layer_capacity_binary_separator_subscribe_and_flush() -> None:
    """ChannelLayer raises ChannelFull, preserves bytes via msgpack, uses '!' names, avoids resubscribe, and flushes cleanly."""
    sub_calls = 0

    class _SpyChannelBus(ChannelBus):
        async def subscribe(self, channels: Any) -> None:
            nonlocal sub_calls
            sub_calls += 1
            await super().subscribe(channels)

    layer = ChannelLayer(capacity=1, expiry=60, bus=_SpyChannelBus(maxsize=1))
    try:
        ch = await layer.new_channel("worker")
        assert ch.startswith("specific.worker!")
        sub_calls = 0
        await layer.send(ch, {"type": "ws.bin", "bytes": b"\x00\x01\xff"})
        with pytest.raises(ChannelFull):
            await layer.send(ch, {"type": "ws.overflow"})
        received = await layer.receive(ch)
        assert received == {"type": "ws.bin", "bytes": b"\x00\x01\xff"}
        assert sub_calls == 0

        await layer.send("room.1", {"type": "m1"})
        assert (await layer.receive("room.1"))["type"] == "m1"
        await layer.send("room.1", {"type": "m2"})
        assert (await layer.receive("room.1"))["type"] == "m2"
        assert sub_calls == 1

        with ThreadPoolExecutor(max_workers=1) as executor:
            fut = executor.submit(layer.publish_sync, "room.1", {"type": "from.thread", "raw": b"\xab\xcd"})
            fut.result(timeout=5)
        thread_msg = await asyncio.wait_for(layer.receive("room.1"), timeout=2.0)
        assert thread_msg == {"type": "from.thread", "raw": b"\xab\xcd"}

        await layer.flush()
        await layer.send("room.after", {"type": "alive"})
        assert await layer.receive("room.after") == {"type": "alive"}
    finally:
        await layer.aclose()


def test_django_vite_template_tags_propagate_csp_nonce() -> None:
    """vertebra_vite template tags propagate Django 6.0 request.csp_nonce onto rendered tags."""
    clear_vite_bridges()
    try:
        attach_vite(config=ViteConfig(dev_mode=True, dev_server_url="http://localhost:5173"))
        engine = Engine(libraries={"vertebra_vite": "vertebra.extensions.django.templatetags.vertebra_vite"})
        tpl = engine.from_string("{% load vertebra_vite %}{% vite_hmr_client %}{% vite_asset 'src/app.ts' %}")
        rendered = tpl.render(Context({"request": SimpleNamespace(csp_nonce="nonce-abc-123")}))
        assert 'nonce="nonce-abc-123"' in rendered
        assert rendered.count('nonce="nonce-abc-123"') >= 2
    finally:
        clear_vite_bridges()


def test_django_mcp_lazy_app_init_is_thread_safe() -> None:
    """Concurrent dispatch_mcp_request calls share one WsgiMCPApp instance per ToolRegistry."""
    registry = ToolRegistry()
    cfg = MCPConfig(server_name="threaded-mcp")
    headers, body = _stateless_mcp_request("server/discover")
    req = Request.from_parts(method="POST", path="/mcp", headers=headers, body=body)
    apps_seen: list[int] = []
    barrier = threading.Barrier(4)

    def _worker() -> None:
        barrier.wait()
        resp = dispatch_mcp_request(registry, req, cfg)
        assert resp.status == 200
        apps_seen.append(id(getattr(registry, "_mcp_app", None)))

    threads = [threading.Thread(target=_worker) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=5)
    assert len(apps_seen) == 4
    assert len(set(apps_seen)) == 1


def test_django_mcp_native_request_rejects_duplicate_host_header() -> None:
    """Native Request duplicate Host headers are preserved and rejected by dispatch_mcp_request."""
    registry = ToolRegistry()
    cfg = MCPConfig(server_name="django-dup-host", allowed_hosts=())
    headers, body = _stateless_mcp_request("server/discover")
    dup_headers: list[tuple[bytes, bytes]] = [
        (b"host", b"good.example.test"),
        (b"host", b"evil.example.test"),
        *headers,
    ]
    req = Request.from_parts(method="POST", path="/mcp", headers=dup_headers, body=body)
    resp = dispatch_mcp_request(registry, req, cfg)
    assert resp.status == 403
    assert bytes(resp.body) == b"Host not allowed"


def test_django_drf_and_ninja_msgspec_adapters(monkeypatch: pytest.MonkeyPatch) -> None:
    """DRF and django-ninja msgspec renderers/parsers encode, decode, and activate cleanly without deps."""
    renderer = JSONRenderer()
    parser = JSONParser()
    assert renderer.render(None) == b""
    encoded = renderer.render({"sku": "X", "qty": 3})
    assert decode_json(encoded) == {"sku": "X", "qty": 3}
    pretty = renderer.render({"a": 1}, renderer_context={"indent": 2})
    assert b"\n" in pretty
    assert parser.parse(io.BytesIO(encoded)) == {"sku": "X", "qty": 3}
    assert parser.parse(io.BytesIO(b"")) == {}
    with pytest.raises(ValueError, match="JSON parse error"):
        parser.parse(io.BytesIO(b"{bad"))

    monkeypatch.setitem(sys.modules, "rest_framework", ModuleType("rest_framework"))
    drf_settings: dict[str, Any] = {
        "REST_FRAMEWORK": {
            "DEFAULT_RENDERER_CLASSES": ["rest_framework.renderers.JSONRenderer"],
            "DEFAULT_PARSER_CLASSES": ["rest_framework.parsers.JSONParser"],
        }
    }
    assert apply_drf_acceleration(drf_settings) is True
    assert drf_settings["REST_FRAMEWORK"]["DEFAULT_RENDERER_CLASSES"] == ["vertebra.extensions.django.drf.JSONRenderer"]
    assert drf_settings["REST_FRAMEWORK"]["DEFAULT_PARSER_CLASSES"] == ["vertebra.extensions.django.drf.JSONParser"]

    ninja_renderer = NinjaJSONRenderer()
    ninja_parser = NinjaJSONParser()
    ninja_bytes = ninja_renderer.render(None, {"ok": True}, response_status=200)
    assert decode_json(ninja_bytes) == {"ok": True}
    assert ninja_parser.parse_body(SimpleNamespace(body=ninja_bytes)) == {"ok": True}
    with pytest.raises(ValueError, match="Cannot parse request body"):
        ninja_parser.parse_body(SimpleNamespace(body=b"{bad"))

    default_renderer_cls = type("JSONRenderer", (), {})

    class Parser:
        pass

    class NinjaAPI:
        def __init__(self) -> None:
            self.renderer: Any = default_renderer_cls()
            self.parser: Any = Parser()

    fake_api = NinjaAPI()
    assert apply_ninja_acceleration(api=fake_api) is True
    assert isinstance(fake_api.renderer, NinjaJSONRenderer)
    assert isinstance(fake_api.parser, NinjaJSONParser)

    monkeypatch.setitem(sys.modules, "ninja", ModuleType("ninja"))
    ninja_dict_settings: dict[str, Any] = {}
    assert apply_ninja_acceleration(settings=ninja_dict_settings) is True
    assert ninja_dict_settings["NINJA_DEFAULT_RENDERER"] == "vertebra.extensions.django.ninja.NinjaJSONRenderer"
    ninja_obj_settings = SimpleNamespace()
    assert apply_ninja_acceleration(settings=ninja_obj_settings) is True
    assert ninja_obj_settings.NINJA_DEFAULT_RENDERER == "vertebra.extensions.django.ninja.NinjaJSONRenderer"


def test_direct_schema_editor_class_concurrent_identity_and_cap() -> None:
    """Verify _direct_schema_editor_class returns identical class identity across 8 concurrent threads and caps size."""

    class _BaseSchemaEditor:
        def __enter__(self) -> "_BaseSchemaEditor":
            return self

        def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
            _ = (exc_type, exc_val, exc_tb)

    thread_count = 8
    barrier = threading.Barrier(thread_count)

    def _worker() -> type[Any]:
        barrier.wait()
        return django_backends._direct_schema_editor_class(_BaseSchemaEditor)

    with ThreadPoolExecutor(max_workers=thread_count) as pool:
        futures = [pool.submit(_worker) for _ in range(thread_count)]
        results = [future.result(timeout=10) for future in futures]

    assert len(results) == thread_count
    first_cls = results[0]
    assert all(cls is first_cls for cls in results)
    assert issubclass(first_cls, _BaseSchemaEditor)

    extra_bases = [type(f"_DynamicSchemaEditor{idx}", (_BaseSchemaEditor,), {}) for idx in range(140)]
    for base in extra_bases:
        sub = django_backends._direct_schema_editor_class(base)
        assert issubclass(sub, base)
    assert len(django_backends._DIRECT_SCHEMA_EDITOR_CLASSES) <= django_backends._MAX_DIRECT_SCHEMA_EDITOR_CACHE
    assert django_backends._MAX_DIRECT_SCHEMA_EDITOR_CACHE == 128


def test_vite_bridges_concurrent_register_get_and_clear() -> None:
    """Verify concurrent register/get/missing-lookup/clear on _VITE_BRIDGES never raises RuntimeError."""
    thread_count = 8
    iterations = 40
    barrier = threading.Barrier(thread_count)

    def _worker(worker_id: int) -> None:
        barrier.wait()
        for step in range(iterations):
            name = f"bridge-{worker_id}-{step % 5}"
            bridge = NeutralViteBridge(NeutralViteConfig())
            register_vite_bridge(bridge, name=name)
            try:
                resolved = get_active_vite_bridge(name)
                assert isinstance(resolved, NeutralViteBridge)
            except KeyError:
                pass
            with pytest.raises(KeyError, match="Unknown Vite bridge"):
                get_active_vite_bridge(f"missing-{worker_id}-{step}")
            if step % 10 == 0:
                clear_vite_bridges()

    clear_vite_bridges()
    try:
        with ThreadPoolExecutor(max_workers=thread_count) as pool:
            futures = [pool.submit(_worker, idx) for idx in range(thread_count)]
            for future in futures:
                future.result(timeout=15)
    finally:
        clear_vite_bridges()


@pytest.mark.parametrize(
    ("case_id", "pattern", "request_path", "expected_converters", "dispatch_params", "expected_body"),
    [
        (
            "compiled_parameterized",
            "orders/<int:order_id>/<slug:code>/",
            "/orders/42/spring-sale/",
            {"order_id": "int", "code": "slug"},
            None,
            {"order_id": 42, "order_id_type": "int", "code": "spring-sale", "code_type": "str"},
        ),
        (
            "compiled_static",
            "ping/",
            "/ping/",
            {},
            None,
            {"pong": True},
        ),
        (
            "direct_construction",
            "items/<int:item_id>/",
            "/items/7/",
            {"item_id": "int"},
            {"item_id": "7"},
            {"item_id": 7, "item_id_type": "int"},
        ),
        (
            "unknown_path_param",
            "extra/",
            "/extra/",
            {"known_id": "int"},
            {"extra": "abc"},
            {"extra": "abc", "extra_type": "str"},
        ),
    ],
)
def test_django_compiled_route_caches_immutable_param_converters_map(
    case_id: str,
    pattern: str,
    request_path: str,
    expected_converters: dict[str, str],
    dispatch_params: dict[str, str] | None,
    expected_body: dict[str, Any],
) -> None:
    """Verify CompiledRoute caches an immutable MappingProxyType converter map and skips empty path_params coercion."""

    @vertebra_view(methods=("GET",))
    def order_view(request: Request, order_id: int, code: str) -> dict[str, Any]:
        _ = request
        return {
            "order_id": order_id,
            "order_id_type": type(order_id).__name__,
            "code": code,
            "code_type": type(code).__name__,
        }

    @vertebra_view(methods=("GET",))
    def ping_view(request: Request) -> dict[str, Any]:
        _ = request
        return {"pong": True}

    @vertebra_view(methods=("GET",))
    def direct_item_view(item_id: int) -> dict[str, Any]:
        return {"item_id": item_id, "item_id_type": type(item_id).__name__}

    @vertebra_view(methods=("GET",))
    def extra_param_view(extra: str) -> dict[str, Any]:
        return {"extra": extra, "extra_type": type(extra).__name__}

    if case_id in {"compiled_parameterized", "compiled_static"}:
        view_fn = order_view if case_id == "compiled_parameterized" else ping_view
        dispatcher = DirectRouteDispatcher.from_app(
            SimpleNamespace(urlpatterns=[_MockURLPattern(pattern, view_fn, name=case_id)])
        )
        assert dispatcher is not None
        compiled = next(iter(dispatcher.routes.values()))
        resp = dispatcher.dispatch(Request.from_parts(method="GET", path=request_path))
    else:
        target_view = direct_item_view if case_id == "direct_construction" else extra_param_view
        converters = tuple(expected_converters.items())
        compiled = CompiledRoute(
            handler_id=99,
            name=case_id,
            pattern=pattern,
            callback=target_view,
            param_converters=converters,
            accepts_request=False,
            is_fastpath_eligible=True,
        )
        assert dispatch_params is not None
        resp = dispatch_django_direct(compiled, Request.from_parts(method="GET", path=request_path), dispatch_params)

    assert isinstance(compiled.param_converters_map, MappingProxyType)
    assert dict(compiled.param_converters_map) == expected_converters
    with pytest.raises(TypeError):
        cast("Any", compiled.param_converters_map)["mutated"] = "str"
    assert resp is not None
    assert decode_json(bytes(resp.body)) == expected_body


def test_django_compiled_router_static_dict_and_precedence() -> None:
    """CompiledRouter indexes unshadowed static routes in O(1) dict while preserving dynamic precedence."""

    def _noop() -> None:
        return None

    patterns = [
        _MockURLPattern("health/", _noop, name="health"),
        _MockURLPattern("items/<slug:slug>/", _noop, name="by_slug"),
        _MockURLPattern("items/special/", _noop, name="shadowed_static"),
        _MockURLPattern("about/", _noop, name="unshadowed_after_dynamic"),
    ]
    compiler = RouteCompiler(urlpatterns=patterns)
    router = compiler.router

    assert "/health/" in router._static_by_method["GET"]
    assert "/about/" in router._static_by_method["GET"]
    assert "/items/special/" not in router._static_by_method["GET"]

    matched_health = router.match_route("GET", "/health/")
    assert matched_health is not None
    assert compiler.entries_by_id[matched_health[0]].name == "health"
    assert matched_health[1] == {}

    matched_special = router.match_route("GET", "/items/special/")
    assert matched_special is not None
    assert compiler.entries_by_id[matched_special[0]].name == "by_slug"
    assert matched_special[1] == {"slug": "special"}

    matched_about = router.match_route("GET", "/about/")
    assert matched_about is not None
    assert compiler.entries_by_id[matched_about[0]].name == "unshadowed_after_dynamic"


def test_django_fastpath_coerces_path_params_once_per_request(monkeypatch: pytest.MonkeyPatch) -> None:
    """Parameterized Django fastpath views run coerce_path_param once per request across router and fastpath."""
    calls: list[tuple[str, str]] = []

    def _counting_coerce(value: str, converter: str) -> Any:
        calls.append((value, converter))
        return real_coerce_path_param(value, converter)

    monkeypatch.setattr(django_router_mod, "coerce_path_param", _counting_coerce)
    monkeypatch.setattr(django_fp_mod, "coerce_path_param", _counting_coerce)

    @vertebra_view(methods=("GET",))
    def item_view(item_id: int, uid: Any) -> dict[str, Any]:
        return {"item_id": item_id, "uid": str(uid)}

    dispatcher = DirectRouteDispatcher.from_app(
        SimpleNamespace(urlpatterns=[_MockURLPattern("items/<int:item_id>/<uuid:uid>/", item_view, name="item")])
    )
    assert dispatcher is not None
    uid_str = "550e8400-e29b-41d4-a716-446655440000"
    resp = dispatcher.dispatch(Request.from_parts(method="GET", path=f"/items/42/{uid_str}/"))
    assert resp is not None
    assert decode_json(bytes(resp.body)) == {"item_id": 42, "uid": uid_str}
    assert calls == [("42", "int"), (uid_str, "uuid")]


async def test_django_channel_layer_atomic_capacity_and_idle_slot_eviction() -> None:
    """ChannelLayer enforces capacity atomically under cross-loop bursts and prunes expired idle slots."""
    layer = ChannelLayer(capacity=2, expiry=1)
    try:
        ch_active = await layer.new_channel("active")
        ch_idle = await layer.new_channel("idle")

        await layer.send(ch_active, {"seq": 1})
        await layer.send(ch_active, {"seq": 2})
        with pytest.raises(ChannelFull):
            await layer.send(ch_active, {"seq": 3})

        assert (await layer.receive(ch_active)) == {"seq": 1}
        assert (await layer.receive(ch_active)) == {"seq": 2}

        errors: list[BaseException] = []

        def _burst_from_thread() -> None:
            for idx in range(3):
                try:
                    layer.publish_sync(ch_active, {"thread_seq": idx})
                except ChannelFull as exc:
                    errors.append(exc)

        t = threading.Thread(target=_burst_from_thread)
        t.start()
        t.join(timeout=5.0)
        assert len(errors) == 1
        assert (await asyncio.wait_for(layer.receive(ch_active), timeout=5.0)) == {"thread_seq": 0}
        assert (await asyncio.wait_for(layer.receive(ch_active), timeout=5.0)) == {"thread_seq": 1}

        layer._channels[ch_idle].last_active = time.monotonic() - 10.0
        layer._channels.move_to_end(ch_idle, last=False)
        await layer.send(ch_active, {"trigger_prune": True})
        assert ch_idle not in layer._channels
        assert ch_active in layer._channels
    finally:
        await layer.aclose()


async def test_django_channel_layer_preserves_idle_waiter_and_evicts_waiterless_slot_behind_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An active receive() waiter survives past expiry while an expired waiter-less slot behind it is evicted."""
    now = [time.monotonic()]
    monkeypatch.setattr(django_channels_mod, "time", SimpleNamespace(monotonic=lambda: now[0]))
    layer = ChannelLayer(capacity=4, expiry=5)
    recv_task: asyncio.Task[dict[str, Any]] | None = None
    try:
        ch_waiter = await layer.new_channel("waiter")
        now[0] += 1.0
        ch_idle = await layer.new_channel("idle")

        recv_task = asyncio.create_task(layer.receive(ch_waiter))
        for _ in range(100):
            if recv_task.done() or layer._channels[ch_waiter].waiters > 0:
                break
            await asyncio.sleep(0)
        assert not recv_task.done()
        assert layer._channels[ch_waiter].waiters == 1

        now[0] += 1.0
        layer._channels[ch_idle].last_active = now[0]
        layer._channels.move_to_end(ch_idle)
        assert list(layer._channels.keys()) == [ch_waiter, ch_idle]

        now[0] += 10.0
        ch_probe = await layer.new_channel("probe")
        assert ch_waiter in layer._channels
        assert ch_idle not in layer._channels
        assert ch_probe in layer._channels

        await layer.send(ch_waiter, {"hello": "still-here"})
        assert await asyncio.wait_for(recv_task, timeout=2.0) == {"hello": "still-here"}
    finally:
        if recv_task is not None and not recv_task.done():
            recv_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.wait_for(recv_task, timeout=2.0)
        await layer.aclose()


def test_django_fastpath_plain_wsgi_dict_with_wsgi_input_populates_request_and_body() -> None:
    """Plain dict WSGI environ carrying WsgiInput populates both request.body and the decoded payload."""

    class _Payload(msgspec.Struct, frozen=True):
        name: str
        count: int

    @vertebra_view(methods=("POST",))
    def _create_item(request: Request, payload: _Payload) -> dict[str, Any]:
        return {
            "raw": bytes(request.body or b"").decode("utf-8"),
            "name": payload.name,
            "count": payload.count,
        }

    dispatcher = DirectRouteDispatcher.from_app(
        SimpleNamespace(urlpatterns=[_MockURLPattern("items/", _create_item, name="create_item")])
    )
    assert dispatcher is not None
    raw = b'{"name":"widget","count":3}'
    statuses: list[str] = []

    def _start_response(status: str, _headers: list[tuple[str, str]]) -> None:
        statuses.append(status)

    chunks = dispatcher.dispatch_wsgi(
        {
            "REQUEST_METHOD": "POST",
            "PATH_INFO": "/items/",
            "CONTENT_TYPE": "application/json",
            "CONTENT_LENGTH": str(len(raw)),
            "wsgi.url_scheme": "http",
            "wsgi.input": WsgiInput(raw),
        },
        _start_response,
    )
    assert chunks is not None
    assert statuses == ["200 OK"]
    assert decode_json(b"".join(chunks)) == {
        "raw": raw.decode("utf-8"),
        "name": "widget",
        "count": 3,
    }


def test_django_fastpath_skips_async_view_before_side_effects() -> None:
    """Direct synchronous dispatch returns None for async views without invoking pre-await side effects."""
    calls = 0

    async def _suspending_view(request: Request) -> dict[str, str]:
        nonlocal calls
        _ = request
        calls += 1
        await asyncio.sleep(0)
        return {"ok": "yes"}

    vertebra_view(_suspending_view, methods=("GET",))
    dispatcher = DirectRouteDispatcher.from_app(
        SimpleNamespace(urlpatterns=[_MockURLPattern("side-effect/", _suspending_view, name="side_effect")])
    )
    assert dispatcher is not None
    assert dispatcher.dispatch(Request.from_parts(method="GET", path="/side-effect/")) is None
    assert calls == 0


def test_django_offload_ignores_substring_matching_custom_middleware(tmp_path: "Path") -> None:
    """Custom Django middleware sharing substrings with built-in names is never offloaded or stripped."""
    static_root = tmp_path / "static"
    static_root.mkdir()
    custom_mw = [
        "myapp.middleware.MyGZipMiddleware",
        "myapp.middleware.CustomCorsMiddleware",
        "myapp.middleware.CustomWhiteNoiseMiddleware",
        "myapp.middleware.MyCompressionMiddleware",
    ]
    cfg = SimpleNamespace(MIDDLEWARE=list(custom_mw), STATIC_URL="/static/", STATIC_ROOT=str(static_root))
    plan = offload_middlewares(cfg, rust_offload_active=True)
    assert plan.compression is None
    assert plan.cors is None
    assert custom_mw == cfg.MIDDLEWARE


def test_django_fastpath_streaming_response_via_wrap_wsgi_runs_once() -> None:
    """wrap_wsgi streams StreamingHttpResponse directly without invoking fallback or re-running the view."""
    calls = 0

    @vertebra_view(methods=("GET",))
    def _stream_view(request: Request) -> StreamingHttpResponse:
        nonlocal calls
        _ = request
        calls += 1
        response = StreamingHttpResponse(iter([b"alpha-", b"beta"]), status=200)
        response["X-Stream"] = "yes"
        return response

    dispatcher = DirectRouteDispatcher.from_app(
        SimpleNamespace(urlpatterns=[_MockURLPattern("stream-once/", _stream_view, name="stream_once")])
    )
    assert dispatcher is not None

    fallback_calls = 0

    def _fallback(_env: dict[str, Any], start_response: Any) -> list[bytes]:
        nonlocal fallback_calls
        fallback_calls += 1
        start_response("500 Internal Server Error", [])
        return [b"fallback"]

    wrapped = dispatcher.wrap_wsgi(_fallback)
    statuses: list[str] = []
    headers_seen: list[list[tuple[str, str]]] = []

    def _start_response(status: str, headers: list[tuple[str, str]]) -> None:
        statuses.append(status)
        headers_seen.append(headers)

    chunks = wrapped({"REQUEST_METHOD": "GET", "PATH_INFO": "/stream-once/"}, _start_response)
    assert b"".join(chunks) == b"alpha-beta"
    assert calls == 1
    assert fallback_calls == 0
    assert statuses == ["200 OK"]
    assert ("x-stream", "yes") in headers_seen[0]


def test_django_fastpath_plain_wsgi_decodes_pydantic_body() -> None:
    """Plain WSGI dict carrying io.BytesIO decodes Pydantic request bodies accurately."""

    class _ItemModel(pydantic.BaseModel):
        sku: str
        qty: int

    @vertebra_view(methods=("POST",))
    def _create_item(body: _ItemModel) -> dict[str, Any]:
        return {"sku": body.sku, "qty": body.qty}

    dispatcher = DirectRouteDispatcher.from_app(
        SimpleNamespace(urlpatterns=[_MockURLPattern("pydantic-items/", _create_item, name="pydantic_items")])
    )
    assert dispatcher is not None
    raw = b'{"sku":"bolt","qty":7}'
    statuses: list[str] = []
    chunks = dispatcher.dispatch_wsgi(
        {
            "REQUEST_METHOD": "POST",
            "PATH_INFO": "/pydantic-items/",
            "CONTENT_TYPE": "application/json",
            "CONTENT_LENGTH": str(len(raw)),
            "wsgi.input": io.BytesIO(raw),
        },
        lambda s, _h: statuses.append(s),
    )
    assert chunks is not None
    assert statuses == ["200 OK"]
    assert decode_json(b"".join(chunks)) == {"sku": "bolt", "qty": 7}
