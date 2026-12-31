"""Tests for Vertebra container, route registration, plugins, AppConfig, and handler ID stability."""

import asyncio
import importlib
import importlib.resources
import re
import sys
from collections.abc import Callable
from types import ModuleType
from typing import Annotated, Any, cast
from uuid import UUID

import msgspec
import pytest

import vertebra
import vertebra.framework as vtb_framework
from vertebra import AppConfig, Vertebra
from vertebra._vertebra import Request, Response
from vertebra._vertebra._testing import TestResponseSink as NativeSink
from vertebra.build.codegen.metadata import RouteCollector
from vertebra.di import (
    NamedDependency,
    Provider,
    TypeDependency,
)
from vertebra.framework._welcome import WelcomePageRenderer, WelcomeRouteItem, WelcomeSnapshot
from vertebra.framework.app import HandlerInfo, State
from vertebra.framework.autowire import AutowireConfig, AutowireLoader
from vertebra.framework.exceptions import NoRouteMatchFoundException, RouteNameCollisionError
from vertebra.framework.openapi import OpenAPIConfig, OpenAPISpecBuilder
from vertebra.framework.params import Body, FromHeader, FromQuery, JSONBody, RequestBody
from vertebra.framework.plugins import (
    CLIPlugin,
    DIPlugin,
    InitPlugin,
    MsgspecDIPlugin,
    OpenAPISchemaPlugin,
    PluginRegistry,
    ReceiveRoutePlugin,
    SerializationPlugin,
)
from vertebra.framework.routing.procedures import mutation, query
from vertebra.framework.routing.response_cache import (
    CACHE_FOREVER,
    CompiledRouteCache,
    ResponseCacheConfig,
    default_cache_key_builder,
)
from vertebra.framework.routing.router import (
    Controller,
    ResponseSpec,
    Route,
    Router,
    delete,
    get,
    handler_id,
    head,
    http_query,
    options,
    patch,
    post,
    put,
    route,
    websocket,
)
from vertebra.framework.routing.websocket import WebSocket
from vertebra.framework.security import (
    PermissionDeniedError,
    Principal,
    SecurityContext,
)
from vertebra.framework.security.policy import public, required
from vertebra.framework.stores import MemoryStore
from vertebra.server.discovery import DiscoveryDocument
from vertebra.server.dispatch.batch import dispatch_batch, partition_batch
from vertebra.server.dispatch.handlers import compile_handler_table
from vertebra.server.routing.paths import make_handler_id
from vertebra.testing import SyncTestClient
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_grpc_frame, encode_grpc_frame_into, encode_json_bytes


@pytest.mark.parametrize(
    ("lhs", "rhs"),
    [
        (("GET", "/ping"), ("GET", "/ping")),
        (("get", "/ping"), ("GET", "/ping")),
    ],
    ids=["same-method-and-path", "method-normalized-to-upper"],
)
def test_handler_id_stability_equal(lhs: tuple[str, str], rhs: tuple[str, str]) -> None:
    assert make_handler_id(*lhs) == make_handler_id(*rhs)


@pytest.mark.parametrize(
    ("lhs", "rhs"),
    [
        (("GET", "/ping"), ("POST", "/ping")),
        (("GET", "/ping"), ("GET", "/pong")),
        (("GET", "/Ping"), ("GET", "/ping")),
    ],
    ids=["different-method", "different-path", "case-sensitive-path"],
)
def test_handler_id_stability_distinct(lhs: tuple[str, str], rhs: tuple[str, str]) -> None:
    assert make_handler_id(*lhs) != make_handler_id(*rhs)


def test_handler_id_stability_path_normalized_via_app_route() -> None:
    """Path normalization happens in Vertebra._route, not make_handler_id."""
    app = Vertebra()

    @app.get("ping")
    def handler() -> str:
        return "ok"

    assert app.routes[0].path == "/ping"
    expected_id = make_handler_id("GET", "/ping")
    assert expected_id in app.handler_index


def test_handler_id_stability_result_fits_uint64() -> None:
    value = make_handler_id("GET", "/x")
    assert 0 <= value < 2**64


def test_handler_id_stability_routing_module_handler_id_matches() -> None:
    """handler_id() from routing module must produce identical values."""
    assert handler_id("GET", "/ping") == make_handler_id("GET", "/ping")


def test_vertebra_app_route_registration_get_decorator_registers_route() -> None:
    app = Vertebra()

    @app.get("/ping")
    def ping() -> str:
        return "pong"

    assert len(app.routes) == 1
    assert app.routes[0].method == "GET"
    assert app.routes[0].path == "/ping"


def test_vertebra_app_route_registration_multiple_methods_on_same_path() -> None:
    app = Vertebra()

    @app.get("/items")
    def list_items() -> list[Any]:
        return []

    @app.post("/items")
    def create_item() -> dict[str, Any]:
        return {}

    assert len(app.routes) == 2
    methods = {r.method for r in app.routes}
    assert methods == {"GET", "POST"}


def test_vertebra_app_route_registration_handler_index_populated() -> None:
    app = Vertebra()

    @app.get("/hello")
    def hello() -> str:
        return "world"

    expected_id = make_handler_id("GET", "/hello")
    assert expected_id in app.handler_index
    info = app.handler_index[expected_id]
    assert isinstance(info, HandlerInfo)
    assert info.method == "GET"
    assert info.path == "/hello"
    assert "hello" in info.handler_name


class _UserController(Controller):
    path = "/users"

    @get("/{user_id:int}")
    def show(self, user_id: int) -> int:
        return user_id


def _items_handler(path: str = "/items", *, methods: tuple[str, ...] = ("GET",)) -> Callable[..., Any]:
    """Return a fresh standalone handler registered for ``methods`` on ``path``."""

    @route(path, http_method=list(methods))
    def items() -> str:
        return "items"

    return items


@pytest.mark.parametrize(
    ("first_path", "second_path", "reported_path"),
    [
        ("/items", "/items", "/items"),
        ("/items", "/items/", "/items"),
        ("/items", "items", "/items"),
        ("/", "", "/"),
    ],
    ids=["same-path", "trailing-slash", "missing-leading-slash", "root"],
)
def test_duplicate_route_rejected_at_construction(first_path: str, second_path: str, reported_path: str) -> None:
    with pytest.raises(
        ImproperConfigurationError,
        match=rf"^Handler already registered for path '{re.escape(reported_path)}' and http method GET$",
    ):
        Vertebra([_items_handler(first_path), _items_handler(second_path)])


def test_duplicate_route_rejected_for_controller_and_standalone_handler() -> None:
    @get("/users/{user_id:int}")
    def standalone(user_id: int) -> int:
        return user_id

    with pytest.raises(
        ImproperConfigurationError,
        match=r"^Handler already registered for path '/users/\{user_id:int\}' and http method GET$",
    ):
        Vertebra([_UserController, standalone])


@pytest.mark.parametrize("target", ["controller", "router", "handler"])
def test_duplicate_route_rejected_when_same_target_registered_twice(target: str) -> None:
    items = _items_handler()
    registered: dict[str, Any] = {
        "controller": _UserController,
        "router": Router("/r", route_handlers=[_UserController]),
        "handler": items,
    }
    with pytest.raises(ImproperConfigurationError, match="Handler already registered"):
        Vertebra([registered[target], registered[target]])


def test_duplicate_route_rejected_on_overlapping_method_of_multi_method_handler() -> None:
    app = Vertebra([_items_handler(methods=("POST",))])

    with pytest.raises(
        ImproperConfigurationError,
        match=r"^Handler already registered for path '/items' and http method POST$",
    ):

        @app.route("/items", http_method=["GET", "POST"])
        def both() -> str:
            return "both"

    assert [(r.method, r.path) for r in app.routes] == [("POST", "/items")]
    assert make_handler_id("GET", "/items") not in app._handlers


def test_duplicate_route_rejected_immediately_after_construction() -> None:
    app = Vertebra([_items_handler()])

    with pytest.raises(ImproperConfigurationError, match="and http method GET"):

        @app.get("/items")
        def again() -> str:
            return "again"

    with pytest.raises(ImproperConfigurationError, match="and http method GET"):
        app.register(_items_handler())

    with pytest.raises(ImproperConfigurationError, match="and http method GET"):
        app.register(Router("/", route_handlers=[_items_handler()]))

    assert app.routers == ()
    assert len(app.routes) == 1


def test_duplicate_route_check_allows_distinct_routes() -> None:
    @get("/u/{a:int}")
    def by_int(a: int) -> int:
        return a

    @get("/u/{b:int}")
    def by_other_name(b: int) -> int:
        return b

    @get("/u/{a:str}")
    def by_str(a: str) -> str:
        return a

    @websocket("/items")
    async def items_socket(socket: WebSocket) -> None:
        return None

    app = Vertebra(
        [
            _items_handler(methods=("GET",)),
            _items_handler(methods=("POST", "PUT")),
            _items_handler(methods=("HEAD",)),
            items_socket,
            by_int,
            by_other_name,
            by_str,
        ]
    )
    app.add_route(Route(method="GET", path="/items/", handler=lambda: "slash", preserve_trailing_slash=True))
    app.mount("/items", object())

    assert sorted((r.method, r.path) for r in app.routes) == [
        ("GET", "/items"),
        ("GET", "/items/"),
        ("GET", "/u/{a:int}"),
        ("GET", "/u/{a:str}"),
        ("GET", "/u/{b:int}"),
        ("HEAD", "/items"),
        ("POST", "/items"),
        ("PUT", "/items"),
    ]
    assert [(r.method, r.path) for r in app.websocket_routes] == [("WEBSOCKET", "/items")]


def _factory_handler() -> str:
    return "factory"


def test_redecorating_a_handler_replaces_its_route_for_each_app_factory_call() -> None:
    def create_app(status_code: int) -> Vertebra:
        return Vertebra([get("/factory", status_code=status_code)(_factory_handler)])

    first = create_app(200)
    second = create_app(202)

    assert [(r.method, r.path, r.status_code) for r in first.routes] == [("GET", "/factory", 200)]
    assert [(r.method, r.path, r.status_code) for r in second.routes] == [("GET", "/factory", 202)]


def test_duplicate_route_check_is_per_app() -> None:
    @get("/ping")
    def ping() -> str:
        return "pong"

    child = Vertebra(
        [_UserController, ping],
        dependencies={"tag": Provider(lambda: "child", sync_to_thread=False)},
    )
    parent = Vertebra(
        [_UserController, ping],
        dependencies={"tag": Provider(lambda: "parent", sync_to_thread=False)},
    )
    parent.mount("/child", child)

    for app in (child, parent):
        assert sorted((r.method, r.path) for r in app.routes) == [("GET", "/ping"), ("GET", "/users/{user_id:int}")]
    assert child.dependencies.keys() == parent.dependencies.keys() == {"tag"}
    assert child.dependencies["tag"] is not parent.dependencies["tag"]


def test_vertebra_app_route_registration_handlers_dict_populated() -> None:
    app = Vertebra()

    @app.get("/test")
    def test_handler() -> str:
        return "ok"

    expected_id = make_handler_id("GET", "/test")
    assert expected_id in app._handlers
    assert app._handlers[expected_id]() == test_handler() == "ok"
    assert app.routes[0].handler is test_handler


def test_vertebra_app_route_registration_mount_records_sub_app() -> None:
    app = Vertebra()
    sentinel = object()
    app.mount("/static", sentinel)
    assert len(app.mounts) == 1
    prefix, mounted, protocol = app.mounts[0]
    assert prefix == "/static"
    assert mounted is sentinel
    assert protocol == "auto"


def test_vertebra_app_route_registration_mount_with_protocol() -> None:
    app = Vertebra()
    sentinel = object()
    app.mount("/api", sentinel, protocol="wsgi")
    assert app.mounts == (("/api", sentinel, "wsgi"),)


def test_vertebra_app_route_registration_handler_info_is_msgspec_struct() -> None:
    assert issubclass(HandlerInfo, msgspec.Struct)


async def test_vertebra_app_route_registration_lifecycle_hooks_delegate_to_inner_app() -> None:
    app = Vertebra()
    calls: list[str] = []

    @app.on_startup
    async def startup() -> None:
        calls.append("startup")

    await app.startup()
    assert calls == ["startup"]


class _CreateWidgetPayload(msgspec.Struct, frozen=True, gc=False):
    """Input payload for widget creation tests."""

    title: str
    count: int = 1


class _WidgetDTO(msgspec.Struct, frozen=True, gc=False):
    """Output DTO for widget endpoints."""

    id: int
    title: str
    count: int


class _WidgetRepository:
    """In-memory repository injected into Controllers and Routes."""

    def __init__(self, prefix: str = "W") -> None:
        self.prefix = prefix

    def fetch(self, widget_id: int) -> _WidgetDTO:
        return _WidgetDTO(id=widget_id, title=f"{self.prefix}-{widget_id}", count=1)


def _make_widget_repository() -> _WidgetRepository:
    """Construct a default widget repository without undeclared provider parameters."""
    return _WidgetRepository()


class _WidgetController(Controller):
    """Controller testing method-level DI, routes, and RPC procedures."""

    path = "/widgets"
    dependencies = {"repo": Provider(_make_widget_repository, key="repo", scope="request", sync_to_thread=False)}
    tags = ("widgets",)

    @get("/{widget_id:int}")
    def get_widget(self, widget_id: int, repo: NamedDependency[_WidgetRepository]) -> _WidgetDTO:
        return repo.fetch(widget_id)

    @post("/", status_code=201)
    def create_widget(self, body: _CreateWidgetPayload, repo: NamedDependency[_WidgetRepository]) -> _WidgetDTO:
        return _WidgetDTO(id=99, title=f"{repo.prefix}:{body.title}", count=body.count)

    @query()
    def inspect_widget(self, widget_id: int, repo: NamedDependency[_WidgetRepository]) -> _WidgetDTO:
        return repo.fetch(widget_id)


class _ConstructorInjectedController(Controller):
    """Controller testing constructor-level dependency injection."""

    path = "/ctor-widgets"

    def __init__(self, repo: NamedDependency[_WidgetRepository]) -> None:
        self.repo = repo

    @get("/{widget_id:int}")
    def get_by_id(self, widget_id: int) -> _WidgetDTO:
        return self.repo.fetch(widget_id)

    @query()
    def inspect_inherited_widget(self, widget_id: int) -> _WidgetDTO:
        return self.repo.fetch(widget_id)


async def test_controller_router_procedure_registration_and_openapi_codegen_filtering() -> None:
    """Verify Controller, nested Router, ProcedureRouter, OpenAPI schema, and RouteCollector DI filtering."""
    api_router = Router(
        path="/api/v1",
        route_handlers=[_WidgetController, _ConstructorInjectedController],
        dependencies={"repo": Provider.value(_WidgetRepository("API"), key="repo", scope="request")},
        tags=("v1",),
    )
    app = Vertebra(route_handlers=[api_router])

    paths = {r.path: r for r in app.routes}
    assert "/api/v1/widgets/{widget_id:int}" in paths
    assert "/api/v1/widgets" in paths
    assert "/api/v1/ctor-widgets/{widget_id:int}" in paths
    assert "/_rpc/inspect_widget" in paths
    assert paths["/api/v1/widgets"].status_code == 201
    assert paths["/api/v1/widgets/{widget_id:int}"].tags == ("v1", "widgets")

    rpc_res = await app.call_procedure("inspect_widget", 7)
    assert rpc_res == _WidgetDTO(id=7, title="W-7", count=1)
    inherited_rpc_res = await app.call_procedure("inspect_inherited_widget", 7)
    assert inherited_rpc_res == _WidgetDTO(id=7, title="API-7", count=1)

    oa_doc = OpenAPISpecBuilder.from_app(app).build()
    post_op = oa_doc["paths"]["/api/v1/widgets"]["post"]
    assert post_op["tags"] == ["v1", "widgets"]
    assert post_op["requestBody"]["content"]["application/json"]["schema"] == {
        "$ref": "#/components/schemas/_CreateWidgetPayload"
    }

    collected = RouteCollector().collect(app)
    by_path = {(m.method, m.path): m for m in collected}
    get_meta = by_path[("GET", "/api/v1/widgets/{widget_id:int}")]
    assert set(get_meta.params.keys()) == {"widget_id"}
    ctor_meta = by_path[("GET", "/api/v1/ctor-widgets/{widget_id:int}")]
    assert set(ctor_meta.params.keys()) == {"widget_id"}


@pytest.mark.parametrize(
    "body_mode",
    ["json_body", "from_body", "body_marker", "plain_struct"],
)
def test_openapi_and_route_collector_exclude_di_and_framework_seeds(body_mode: str) -> None:
    """OpenAPI and RouteCollector exclude explicit DI markers and framework seeds while keeping bodies and params."""
    app = Vertebra(
        dependencies={"repo": Provider(_make_widget_repository, key="repo", scope="app", sync_to_thread=False)},
    )

    if body_mode == "json_body":

        @app.post("/items/{item_id:int}")
        def create_item(
            item_id: int,
            repo: NamedDependency[_WidgetRepository],
            req: Request,
            state: State,
            live_app: Vertebra,
            sec_ctx: SecurityContext,
            principal: Principal | None,
            payload: JSONBody[_CreateWidgetPayload],
            limit: FromQuery[int] = 10,
            x_trace: FromHeader[str] = "test-token-placeholder",
        ) -> _WidgetDTO:
            _ = (req, state, live_app, sec_ctx, principal, limit, x_trace)
            return _WidgetDTO(id=item_id, title=f"{repo.prefix}:{payload.title}", count=payload.count)
    elif body_mode == "from_body":

        @app.post("/items/{item_id:int}")
        def create_item(
            item_id: int,
            repo: NamedDependency[_WidgetRepository],
            req: Request,
            payload: RequestBody[_CreateWidgetPayload],
            limit: FromQuery[int] = 10,
            x_trace: FromHeader[str] = "test-token-placeholder",
        ) -> _WidgetDTO:
            _ = (req, limit, x_trace)
            return _WidgetDTO(id=item_id, title=f"{repo.prefix}:{payload.title}", count=payload.count)
    elif body_mode == "body_marker":

        @app.post("/items/{item_id:int}")
        def create_item(
            item_id: int,
            repo: NamedDependency[_WidgetRepository],
            req: Request,
            payload: Annotated[_CreateWidgetPayload, Body()],
            limit: FromQuery[int] = 10,
            x_trace: FromHeader[str] = "test-token-placeholder",
        ) -> _WidgetDTO:
            _ = (req, limit, x_trace)
            return _WidgetDTO(id=item_id, title=f"{repo.prefix}:{payload.title}", count=payload.count)
    else:

        @app.post("/items/{item_id:int}")
        def create_item(
            item_id: int,
            repo: NamedDependency[_WidgetRepository],
            req: Request,
            payload: _CreateWidgetPayload,
            limit: FromQuery[int] = 10,
            x_trace: FromHeader[str] = "test-token-placeholder",
        ) -> _WidgetDTO:
            _ = (req, limit, x_trace)
            return _WidgetDTO(id=item_id, title=f"{repo.prefix}:{payload.title}", count=payload.count)

    oa_doc = OpenAPISpecBuilder.from_app(app).build()
    post_op = oa_doc["paths"]["/items/{item_id:int}"]["post"]
    assert post_op["requestBody"]["content"]["application/json"]["schema"] == {
        "$ref": "#/components/schemas/_CreateWidgetPayload"
    }
    assert "_WidgetRepository" not in oa_doc["components"]["schemas"]
    assert "SecurityContext" not in oa_doc["components"]["schemas"]
    assert "Principal" not in oa_doc["components"]["schemas"]

    collected = RouteCollector().collect(app)
    assert len(collected) == 1
    assert set(collected[0].params.keys()) == {"item_id", "payload", "limit", "x_trace"}


def test_autowire_loader_registers_discovered_services_and_controllers(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify AutowireLoader.register_all registers discovered Service and Controller classes on Vertebra."""
    fake_mod: Any = ModuleType("fake_domain_pkg")

    class OrderService:
        def label(self) -> str:
            return "orders-ready"

    class OrderController(Controller):
        path = "/orders"

        @get("/")
        def status(self, svc: TypeDependency[OrderService]) -> str:
            return svc.label()

    OrderService.__module__ = "fake_domain_pkg"
    OrderController.__module__ = "fake_domain_pkg"
    fake_mod.OrderService = OrderService
    fake_mod.OrderController = OrderController
    monkeypatch.setitem(sys.modules, "fake_domain_pkg", fake_mod)

    loader = AutowireLoader(AutowireConfig(domain_packages=("fake_domain_pkg",)))
    app = Vertebra()
    controllers, services = loader.register_all(app)
    assert controllers == (OrderController,)
    assert services == (OrderService,)
    assert any(r.path == "/orders" for r in app.routes)
    assert app.dependency_context is not None
    assert app.dependency_context.solve_sync(OrderService).label() == "orders-ready"


def test_app_debug_flag_and_ensure_dev_welcome_route_unclaimed_root(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify Vertebra(debug=True) and VERTEBRA_DEV=1 register the GET / welcome route without mutating app.routes."""
    monkeypatch.delenv("VERTEBRA_DEV", raising=False)
    prod_app = Vertebra()
    assert prod_app.debug is False
    assert prod_app.ensure_dev_welcome_route() is False
    assert make_handler_id("GET", "/") not in prod_app.handler_index

    dev_app = Vertebra(debug=True)

    @dev_app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    assert dev_app.debug is True
    assert dev_app.ensure_dev_welcome_route() is True
    assert dev_app.ensure_dev_welcome_route() is True
    assert len(dev_app.routes) == 1
    assert dev_app.routes[0].path == "/health"

    root_id = make_handler_id("GET", "/")
    assert root_id in dev_app.handler_index
    assert dev_app.handler_index[root_id].path == "/"
    assert root_id in dev_app._handlers

    resp = dev_app._handlers[root_id]()
    assert isinstance(resp, Response)
    assert resp.status == 200
    assert (b"content-type", b"text/html; charset=utf-8") in resp.headers
    html_text = bytes(resp.body).decode("utf-8")
    assert "<!DOCTYPE html>" in html_text
    assert "VERTEBRA" in html_text
    assert "#EDB641" in html_text
    assert "Litestar" in html_text
    assert "/health" in html_text
    assert "data-endpoint-tester" in html_text
    assert "data-theme-toggle" in html_text

    env_app = Vertebra()
    monkeypatch.setenv("VERTEBRA_DEV", "1")
    assert env_app.ensure_dev_welcome_route() is True
    assert root_id in env_app.handler_index


def test_app_ensure_dev_welcome_route_respects_user_root_route_and_mount(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify user '/' routes and root mounts preempt or evict the synthetic dev welcome route."""
    monkeypatch.delenv("VERTEBRA_DEV", raising=False)
    root_id = make_handler_id("GET", "/")

    app_with_root = Vertebra(debug=True)

    @app_with_root.get("/")
    def custom_index() -> str:
        return "custom-home"

    assert app_with_root.ensure_dev_welcome_route() is False
    assert app_with_root._handlers[root_id]() == "custom-home"

    app_with_mount = Vertebra(debug=True)
    app_with_mount.mount("/", lambda *_args: None)
    assert app_with_mount.ensure_dev_welcome_route() is False
    assert root_id not in app_with_mount.handler_index

    app_late_route = Vertebra(debug=True)
    assert app_late_route.ensure_dev_welcome_route() is True
    assert root_id in app_late_route._handlers

    @app_late_route.get("/")
    def late_index() -> str:
        return "late-home"

    assert app_late_route._handlers[root_id]() == "late-home"
    assert app_late_route.ensure_dev_welcome_route() is False

    app_late_post = Vertebra(debug=True)
    assert app_late_post.ensure_dev_welcome_route() is True

    @app_late_post.post("/")
    def late_post() -> str:
        return "posted"

    @app_late_post.get("/health")
    def late_health() -> str:
        return "healthy"

    assert root_id in app_late_post._handlers
    assert app_late_post.ensure_dev_welcome_route() is True
    assert make_handler_id("POST", "/") in app_late_post._handlers
    assert make_handler_id("GET", "/health") in app_late_post._handlers

    app_late_any = Vertebra(debug=True)
    assert app_late_any.ensure_dev_welcome_route() is True
    app_late_any.add_route(Route(method="ANY", path="/", handler=lambda: "any-root"))
    assert root_id not in app_late_any._handlers
    assert app_late_any.ensure_dev_welcome_route() is False

    app_late_mount = Vertebra(debug=True)
    assert app_late_mount.ensure_dev_welcome_route() is True
    app_late_mount.mount("/", lambda *_args: None)
    assert root_id not in app_late_mount._handlers
    assert root_id not in app_late_mount.handler_index


def test_welcome_page_assets_shipped_in_package_data() -> None:
    """Verify welcome.html and welcome.css are stored as package data assets under vertebra.framework.assets."""
    assets_dir = importlib.resources.files("vertebra.framework").joinpath("assets")
    html_asset = assets_dir.joinpath("welcome.html")
    css_asset = assets_dir.joinpath("welcome.css")
    assert html_asset.is_file()
    assert css_asset.is_file()
    assert "<!DOCTYPE html>" in html_asset.read_text(encoding="utf-8")
    assert "--bg-canvas" in css_asset.read_text(encoding="utf-8")


@pytest.mark.parametrize("docs_path", ["/docs", "/swagger"], ids=["docs", "swagger"])
def test_app_enable_docs_serves_html_for_docs_routes(docs_path: str) -> None:
    """Verify Vertebra.enable_docs() registers HTML doc routes for /docs and /swagger."""
    app = Vertebra(debug=True)
    app.enable_docs()
    docs_id = make_handler_id("GET", docs_path)
    docs_resp = app._handlers[docs_id]()
    assert isinstance(docs_resp, Response)
    assert docs_resp.status == 200
    assert (b"content-type", b"text/html; charset=utf-8") in docs_resp.headers
    assert b"<!doctype html>" in bytes(docs_resp.body).lower()


def test_welcome_page_renderer_snapshot_and_html_escaping(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify WelcomePageRenderer.collect_snapshot and HTML escaping across routes, procedures, mounts, and docs."""
    monkeypatch.setenv("VERTEBRA_TOPOLOGY", "shm")
    monkeypatch.setenv("VERTEBRA_LOOP", "uvloop")
    monkeypatch.setenv("VERTEBRA_WORKERS", "4")
    monkeypatch.setenv("VERTEBRA_DEV", "1")

    welcome_cls = WelcomePageRenderer
    app = Vertebra(debug=True)

    @app.get("/items", tags=("<script>alert(1)</script>", "core"))
    def list_items() -> list[str]:
        return ["a"]

    @query()
    async def fetch_status() -> str:
        return "ready"

    app.register(fetch_status)
    app.mount("/sub", lambda *_args: None, protocol="asgi")
    app.enable_docs()

    snapshot = welcome_cls.collect_snapshot(app)
    assert isinstance(snapshot, WelcomeSnapshot)
    assert snapshot.topology == "SHM"
    assert snapshot.loop_backend == "uvloop"
    assert snapshot.workers == 4
    assert snapshot.openapi_enabled is True
    assert snapshot.docs_url == "/docs"
    assert snapshot.schema_url == "/openapi.json"
    assert "fetch_status" in snapshot.procedures
    assert "/sub (asgi)" in snapshot.mounts
    matching_routes: list[object] = [r for r in snapshot.routes if r.path == "/items"]
    assert matching_routes
    assert all(isinstance(r, WelcomeRouteItem) for r in matching_routes)

    rendered = welcome_cls.render_html(app)
    assert "<script>alert(1)</script>" not in rendered
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in rendered
    assert "fetch_status" in rendered
    assert "/sub (asgi)" in rendered
    assert '<link rel="stylesheet"' not in rendered.lower()
    assert '<script src="http' not in rendered.lower()
    assert '<img src="http' not in rendered.lower()
    assert "@import" not in rendered.lower()


@pytest.mark.parametrize(
    ("symbol_name", "expected_obj", "on_root", "on_framework"),
    [
        ("Vertebra", Vertebra, True, True),
        ("AppConfig", AppConfig, True, True),
        ("InitPlugin", InitPlugin, False, True),
        ("CLIPlugin", CLIPlugin, False, True),
        ("ReceiveRoutePlugin", ReceiveRoutePlugin, False, True),
        ("SerializationPlugin", SerializationPlugin, False, True),
        ("DIPlugin", DIPlugin, False, True),
        ("OpenAPISchemaPlugin", OpenAPISchemaPlugin, False, True),
        ("PluginRegistry", PluginRegistry, False, False),
        ("CACHE_FOREVER", CACHE_FOREVER, False, False),
        ("ResponseCacheConfig", ResponseCacheConfig, False, False),
        ("default_cache_key_builder", default_cache_key_builder, False, False),
    ],
)
def test_top_level_and_framework_lazy_exports(
    symbol_name: str,
    expected_obj: Any,
    on_root: bool,
    on_framework: bool,
) -> None:
    """Verify core exports resolve lazily on their canonical package surfaces."""
    if on_root:
        assert getattr(vertebra, symbol_name) is expected_obj
    else:
        assert not hasattr(vertebra, symbol_name)
    if on_framework:
        assert getattr(vtb_framework, symbol_name) is expected_obj
    else:
        assert not hasattr(vtb_framework, symbol_name)


def test_vertebra_positional_and_keyword_route_handlers() -> None:
    """Verify positional Vertebra([handler]) and keyword Vertebra(route_handlers=[handler]) both register routes."""

    @get("/hello")
    def hello() -> str:
        return "world"

    positional_app = Vertebra([hello])
    keyword_app = Vertebra(route_handlers=[hello])

    assert [r.path for r in positional_app.routes] == ["/hello"]
    assert [r.path for r in keyword_app.routes] == ["/hello"]


def test_vertebra_default_msgspec_di_plugin_and_frozen_properties() -> None:
    """Verify default Vertebra registers MsgspecDIPlugin and exposes frozen read properties."""

    def _handle_value_error(exc: Exception) -> str:
        return str(exc)

    def _after_exc(_exc: Exception) -> None:
        return None

    def _before_send(msg: Any) -> Any:
        return msg

    def _encode_int(value: Any) -> str:
        return str(value)

    app = Vertebra(
        dependencies={"token": Provider.value("test-token-placeholder", key="token", scope="app")},
        dependency_scopes=("app", "request"),
        exception_handlers={ValueError: _handle_value_error},
        after_exception=[_after_exc],
        before_send=[_before_send],
        state={"mode": "unit"},
        stores={"mem": {"ready": True}},
        type_encoders={int: _encode_int},
        tags=["core"],
    )

    assert isinstance(app.plugins, PluginRegistry)
    assert isinstance(app.plugins.get(MsgspecDIPlugin), MsgspecDIPlugin)
    assert app.dependency_scopes == ("app", "request")
    assert app.exception_handlers == {ValueError: _handle_value_error}
    assert app.after_exception == (_after_exc,)
    assert app.before_send == (_before_send,)
    assert app.state == {"mode": "unit"}
    assert app.stores == {"mem": {"ready": True}}
    assert app.type_encoders == {int: _encode_int}
    assert app.tags == ("core",)
    assert app.openapi_config is None

    deps_copy = app.dependencies
    deps_copy["injected"] = Provider.value("mutated", key="injected", scope="app")
    assert "injected" not in app.dependencies


def test_dynamic_child_plugin_expansion_order() -> None:
    """Verify Root -> A -> B -> C dynamic child plugin expansion runs each plugin once in order."""
    order: list[str] = []

    class GrandchildC(InitPlugin):
        def on_app_init(self, app_config: AppConfig) -> AppConfig:
            order.append("C")
            app_config.tags.append("grandchild-c")
            return app_config

    grandchild_c = GrandchildC()

    class ChildA(InitPlugin):
        def on_app_init(self, app_config: AppConfig) -> AppConfig:
            order.append("A")
            app_config.plugins.append(grandchild_c)
            return app_config

    class ChildB(InitPlugin):
        def on_app_init(self, app_config: AppConfig) -> AppConfig:
            order.append("B")
            return app_config

    child_a = ChildA()
    child_b = ChildB()

    class RootPlugin(InitPlugin):
        def on_app_init(self, app_config: AppConfig) -> AppConfig:
            order.append("Root")
            app_config.plugins.extend([child_a, child_b])
            return app_config

    root = RootPlugin()
    app = Vertebra(plugins=[root])

    assert order == ["Root", "A", "B", "C"]
    assert root in app.plugins
    assert child_a in app.plugins
    assert child_b in app.plugins
    assert grandchild_c in app.plugins
    assert "grandchild-c" in app.tags


def test_self_appending_plugin_does_not_infinite_loop() -> None:
    """Verify a plugin appending itself in on_app_init executes exactly once."""
    calls = 0

    class SelfAppendingPlugin(InitPlugin):
        def on_app_init(self, app_config: AppConfig) -> AppConfig:
            nonlocal calls
            calls += 1
            app_config.plugins.append(self)
            return app_config

    plugin = SelfAppendingPlugin()
    app = Vertebra(plugins=[plugin])

    assert calls == 1
    assert app.plugins.get(SelfAppendingPlugin) is plugin


@pytest.mark.parametrize("failure_stage", ["on_app_init", "on_app_ready", "imperative_register"])
def test_plugin_errors_propagate_without_suppression(failure_stage: str) -> None:
    """Verify exceptions raised in on_app_init, on_app_ready, and imperative register propagate directly."""

    class BadInitPlugin(InitPlugin):
        def on_app_init(self, app_config: AppConfig) -> AppConfig:
            _ = app_config
            msg = "bad config"
            raise TypeError(msg)

    class BadReadyPlugin(InitPlugin):
        def on_app_init(self, app_config: AppConfig) -> AppConfig:
            def _fail_ready(_app: Any) -> None:
                msg = "bad ready"
                raise RuntimeError(msg)

            app_config.on_app_ready.append(_fail_ready)
            return app_config

    if failure_stage == "on_app_init":
        with pytest.raises(TypeError, match="bad config"):
            Vertebra(plugins=[BadInitPlugin()])
    elif failure_stage == "on_app_ready":
        with pytest.raises(RuntimeError, match="bad ready"):
            Vertebra(plugins=[BadReadyPlugin()])
    else:
        app = Vertebra()
        with pytest.raises(TypeError, match="bad config"):
            app.register(BadInitPlugin())


def test_receive_route_plugin_observes_init_and_late_routes() -> None:
    """Verify ReceiveRoutePlugin observes initial routes and later decorator routes in order."""

    class RecordingRoutePlugin:
        def __init__(self) -> None:
            self.seen: list[tuple[str, str]] = []

        def receive_route(self, route: Route) -> None:
            self.seen.append((route.method, route.path))

    @get("/first")
    def first() -> str:
        return "first"

    observer = RecordingRoutePlugin()
    app = Vertebra(route_handlers=[first], plugins=[observer])

    @app.post("/second")
    def second() -> str:
        return "second"

    assert observer.seen == [("GET", "/first"), ("POST", "/second")]


def test_discovery_documents_and_on_app_ready_from_plugin_and_hooks() -> None:
    """Verify discovery_documents publish and on_app_ready receives the live Vertebra app after route registration."""
    ready_snapshots: list[tuple[Any, tuple[str, ...]]] = []
    doc = DiscoveryDocument(
        path="/.well-known/example",
        body=b'{"ok":true}',
        content_type="application/json",
        etag='"v1"',
    )

    class DiscoveryAndReadyPlugin(InitPlugin):
        def on_app_init(self, app_config: AppConfig) -> AppConfig:
            app_config.discovery_documents.append(doc)
            app_config.on_app_ready.append(
                lambda live_app: ready_snapshots.append((live_app, tuple(r.path for r in live_app.routes)))
            )
            return app_config

    def _add_hook_tag(cfg: AppConfig) -> AppConfig:
        cfg.tags.append("from-hook")
        return cfg

    @get("/ready-check")
    def ready_check() -> str:
        return "ok"

    app = Vertebra(
        route_handlers=[ready_check],
        plugins=[DiscoveryAndReadyPlugin()],
        on_app_init=[_add_hook_tag],
    )

    assert doc in app.discovery_documents
    assert ready_snapshots == [(app, ("/ready-check",))]
    assert "from-hook" in app.tags


def test_imperative_plugin_register_expands_children_and_replays_receive_route() -> None:
    """Verify imperative app.register(plugin) merges AppConfig mutations, expands children, and replays routes."""
    seen_routes: list[str] = []
    ready_calls: list[Any] = []
    doc = DiscoveryDocument(
        path="/.well-known/late",
        body=b'{"late":true}',
        content_type="application/json",
        etag='"late-1"',
    )

    class LateChildObserver:
        def receive_route(self, route: Route) -> None:
            seen_routes.append(route.path)

    child_observer = LateChildObserver()

    @get("/added-by-plugin")
    def added_by_plugin() -> str:
        return "added"

    class LateParentPlugin(InitPlugin):
        def on_app_init(self, app_config: AppConfig) -> AppConfig:
            app_config.state["late_key"] = "late_val"
            app_config.dependencies["late_dep"] = Provider(
                lambda: "resolved-late", key="late_dep", scope="app", sync_to_thread=False
            )
            app_config.plugins.append(child_observer)
            app_config.route_handlers.append(added_by_plugin)
            app_config.discovery_documents.append(doc)
            app_config.on_app_ready.append(ready_calls.append)
            return app_config

    @get("/existing")
    def existing() -> str:
        return "existing"

    app = Vertebra([existing])
    parent = LateParentPlugin()
    app.register(parent)

    @app.get("/after")
    def after() -> str:
        return "after"

    assert parent in app.plugins
    assert child_observer in app.plugins
    assert app.state["late_key"] == "late_val"
    assert app.dependency_context is not None
    assert app.dependency_context.solve_sync("late_dep") == "resolved-late"
    assert doc in app.discovery_documents
    assert ready_calls == [app]
    assert seen_routes == ["/existing", "/added-by-plugin", "/after"]


def _guarded_route_status(app: Vertebra) -> int:
    """Dispatch GET /guarded through the compiled handler table and return the response status."""
    compiled = compile_handler_table(app._handlers)
    request = Request.from_parts("GET", "/guarded", b"", handler_id=make_handler_id("GET", "/guarded"), request_id=1)
    with NativeSink() as sink:
        dispatch_batch(partition_batch([request], compiled, []), [])
        submitted = sink.responses
    assert len(submitted) == 1
    return int(submitted[0].status)


def _guarded_procedure_status(app: Vertebra) -> int:
    """Call the guarded_rpc procedure through the app ProcedureRouter and return the resulting status."""
    try:
        asyncio.run(app.call_procedure("guarded_rpc"))
    except PermissionDeniedError as exc:
        return exc.status_code
    return 200


@pytest.mark.parametrize(
    "probe_status",
    [_guarded_route_status, _guarded_procedure_status],
    ids=["route", "procedure"],
)
def test_imperative_plugin_register_enforces_late_guards_on_bound_routes_and_procedures(
    probe_status: Callable[[Vertebra], int],
) -> None:
    """Verify a guard contributed by app.register(plugin) denies already-bound routes and procedures with 403."""

    def allow_own() -> bool:
        return True

    def deny_late() -> bool:
        msg = "denied by late plugin"
        raise PermissionDeniedError(msg)

    class LateGuardPlugin(InitPlugin):
        def on_app_init(self, app_config: AppConfig) -> AppConfig:
            app_config.guards.append(deny_late)
            return app_config

    @get("/guarded", guards=(allow_own,))
    def guarded() -> str:
        return "ok"

    @query(guards=(allow_own,))
    def guarded_rpc() -> str:
        return "pong"

    app = Vertebra([guarded, guarded_rpc])
    assert probe_status(app) == 200

    app.register(LateGuardPlugin())

    assert probe_status(app) == 403
    assert app.guards == (deny_late,)
    assert app.procedure_router.guards == (deny_late,)
    assert app.procedures["guarded_rpc"].guards == (deny_late, allow_own)
    bound_routes = {route.path: route for route in app.routes}
    assert bound_routes["/guarded"].guards == (deny_late, allow_own)
    assert bound_routes["/_rpc/guarded_rpc"].guards == (deny_late,)


async def test_store_shutdown_cleanup_closes_async_and_sync_stores() -> None:
    """Verify Vertebra.shutdown() awaits aclose() on async stores and calls close() on sync stores."""
    events: list[str] = []

    class AsyncStore:
        async def aclose(self) -> None:
            events.append("async-closed")

    class SyncStore:
        def close(self) -> None:
            events.append("sync-closed")

    app = Vertebra(
        stores={"cache": AsyncStore(), "sync_cache": SyncStore()},
        on_shutdown=[lambda: events.append("hook-ran")],
    )

    await app.shutdown()

    assert events == ["hook-ran", "async-closed", "sync-closed"]


def test_vertebra_openapi_config_enables_docs_and_uses_vertebra_qualnames() -> None:
    """Verify passing openapi_config enables docs and sets Vertebra.* handler qualnames."""
    cfg = OpenAPIConfig(title="Vertebra Test API", version="1.0.0")
    app = Vertebra(openapi_config=cfg)

    assert app.openapi_config is cfg
    schema_id = make_handler_id("GET", cfg.schema_path)
    assert schema_id in app.handler_index
    assert app.handler_index[schema_id].handler_name == "Vertebra.openapi_schema"
    docs_id = make_handler_id("GET", cfg.scalar.path)
    assert app.handler_index[docs_id].handler_name.startswith("Vertebra.docs_")

    @query()
    def ping_rpc() -> str:
        return "pong"

    app.register(ping_rpc)
    rpc_id = make_handler_id("POST", "/_rpc/ping_rpc")
    assert app.handler_index[rpc_id].handler_name == "Vertebra.rpc_ping_rpc"


async def test_mounted_rpc_http_handler_supports_json_and_grpc_native_requests() -> None:
    """Mounted RPC handlers decode JSON and gRPC native Requests and frame gRPC responses."""

    class EchoInput(msgspec.Struct, frozen=True):
        message: str

    class EchoOutput(msgspec.Struct, frozen=True):
        reply: str

    app = Vertebra()

    @mutation()
    async def echo_rpc(payload: EchoInput) -> EchoOutput:
        return EchoOutput(reply=f"echo:{payload.message}")

    app.register(echo_rpc)

    json_handler = app._handlers[make_handler_id("POST", "/_rpc/echo_rpc")]
    json_req = Request.from_parts(
        "POST",
        "/_rpc/echo_rpc",
        encode_json_bytes({"message": "hi"}),
        request_id=10,
        headers=[("content-type", "application/json")],
    )
    assert await json_handler(json_req) == EchoOutput(reply="echo:hi")

    grpc_handler = app._handlers[make_handler_id("POST", "/vertebra.rpc.ProcedureService/echo_rpc")]
    grpc_frame = bytes(encode_grpc_frame_into(EchoInput(message="hello"), format="application/grpc+json"))
    grpc_req = Request.from_parts(
        "POST",
        "/vertebra.rpc.ProcedureService/echo_rpc",
        grpc_frame,
        request_id=23,
        headers=[("content-type", "application/grpc+json")],
    )
    grpc_resp = await grpc_handler(grpc_req)
    assert isinstance(grpc_resp, Response)
    assert grpc_resp.status == 200
    assert grpc_resp.request_id == 23
    assert (b"content-type", b"application/grpc+json") in grpc_resp.headers
    assert (b"grpc-status", b"0") in grpc_resp.headers
    assert decode_grpc_frame(grpc_resp.body, target_type=EchoOutput, format="application/grpc+json") == EchoOutput(
        reply="echo:hello"
    )


def test_app_route_name_collision_leaves_zero_partial_state_mutation() -> None:
    """Duplicate route names raise RouteNameCollisionError before mutating app routes, handlers, or registries."""
    app = Vertebra(debug=True)
    assert app.ensure_dev_welcome_route() is True

    @app.get("/users/{user_id:int}", name="users.detail")
    def get_user(user_id: int) -> dict[str, int]:
        return {"id": user_id}

    routes_before = list(app._routes)
    handlers_before = dict(app._handlers)
    index_before = dict(app._handler_index)
    registries_before = list(app._route_di_registries)
    named_before = dict(app._routes_by_name)

    with pytest.raises(RouteNameCollisionError, match="users.detail"):
        app.add_route(Route(method="GET", path="/", handler=lambda: "root", name="users.detail"))

    assert app._welcome_route_active is True
    assert app._routes == routes_before
    assert app._handlers == handlers_before
    assert app._handler_index == index_before
    assert app._route_di_registries == registries_before
    assert app._routes_by_name == named_before

    with pytest.raises(RouteNameCollisionError, match="multi.dup"):
        app.route("/multi", http_method=("GET", "POST"), name="multi.dup")

    assert app._routes == routes_before
    assert app._routes_by_name == named_before

    @get("/first", name="router.first")
    def first_handler() -> str:
        return "first"

    @get("/collide", name="users.detail")
    def colliding_handler() -> str:
        return "collide"

    bad_router = Router("/r", route_handlers=[first_handler, colliding_handler])
    with pytest.raises(RouteNameCollisionError, match="users.detail"):
        app.register(bad_router)

    assert app.routers == ()
    assert app._routes == routes_before
    assert "router.first" not in app._routes_by_name

    class BadController(Controller):
        path = "/ctrl"

        @get("/one", name="ctrl.one")
        def one(self) -> str:
            return "one"

        @get("/two", name="ctrl.one")
        def two(self) -> str:
            return "two"

    with pytest.raises(RouteNameCollisionError, match="ctrl.one"):
        app.register(BadController)

    assert app.controllers == ()
    assert app._routes == routes_before
    assert "ctrl.one" not in app._routes_by_name


def test_app_route_reverse_typed_converters_encoding_and_trailing_slash() -> None:
    """Vertebra.route_reverse validates and formats all converter types, percent encoding, and trailing slashes."""
    app = Vertebra()

    @app.get("/", name="home")
    def home() -> str:
        return "home"

    @app.get("/users/{user_id:int}/posts/{post_id:u64}", name="user.post")
    def user_post(user_id: int, post_id: int) -> str:
        return f"{user_id}:{post_id}"

    @app.get("/signed/{offset:i64}/score/{ratio:float}/{alt:f64}", name="metrics.sample")
    def metrics_sample(offset: int, ratio: float, alt: float) -> str:
        return f"{offset}:{ratio}:{alt}"

    @app.get("/flags/{enabled:bool}/items/{item_id:uuid}", name="flags.item")
    def flags_item(enabled: bool, item_id: UUID) -> str:
        return f"{enabled}:{item_id}"

    @app.get("/tags/{slug:str}/label/{label:string}", name="tags.show")
    def tags_show(slug: str, label: str) -> str:
        return f"{slug}:{label}"

    @app.get("/files/{filepath:path}", name="files.download")
    def files_download(filepath: str) -> str:
        return filepath

    app.add_route(
        Route(
            method="GET",
            path="/trailing/{item_id:int}/",
            handler=str,
            preserve_trailing_slash=True,
            name="trailing.item",
        )
    )
    app.add_route(
        Route(
            method="POST",
            path="/",
            handler=lambda: "root",
            preserve_trailing_slash=True,
            name="trailing.root",
        )
    )

    sample_uuid = UUID("12345678-1234-5678-1234-567812345678")
    assert app.route_reverse("home") == "/"
    assert app.route_reverse("trailing.root") == "/"
    assert app.route_reverse("trailing.item", item_id=42) == "/trailing/42/"
    assert app.route_reverse("user.post", user_id=-7, post_id=99) == "/users/-7/posts/99"
    assert app.route_reverse("user.post", user_id="12", post_id="34") == "/users/12/posts/34"
    assert app.route_reverse("metrics.sample", offset=-100, ratio=1.5, alt=2) == "/signed/-100/score/1.5/2.0"
    assert app.route_reverse("flags.item", enabled=True, item_id=sample_uuid) == f"/flags/true/items/{sample_uuid}"
    assert (
        app.route_reverse("flags.item", enabled=False, item_id=str(sample_uuid).upper())
        == f"/flags/false/items/{sample_uuid}"
    )
    assert (
        app.route_reverse("tags.show", slug="hello world", label="a+b?c=1#d")
        == "/tags/hello%20world/label/a%2Bb%3Fc%3D1%23d"
    )
    assert (
        app.route_reverse("files.download", filepath="docs/my guide/intro 1.md")
        == "/files/docs/my%20guide/intro%201.md"
    )


@pytest.mark.parametrize(
    ("route_name", "kwargs"),
    [
        ("unknown.route", {}),
        ("user.post", {"user_id": 1}),
        ("user.post", {"user_id": 1, "post_id": None}),
        ("user.post", {"user_id": 1, "post_id": 2, "extra": 3}),
        ("user.post", {"user_id": True, "post_id": 2}),
        ("user.post", {"user_id": False, "post_id": 2}),
        ("user.post", {"user_id": 1.5, "post_id": 2}),
        ("user.post", {"user_id": "abc", "post_id": 2}),
        ("user.post", {"user_id": "1_000", "post_id": 2}),
        ("user.post", {"user_id": 1, "post_id": -1}),
        ("user.post", {"user_id": 1, "post_id": 2**64}),
        ("metrics.sample", {"offset": 2**63, "ratio": 1.0, "alt": 1.0}),
        ("metrics.sample", {"offset": 1, "ratio": True, "alt": 1.0}),
        ("metrics.sample", {"offset": 1, "ratio": float("nan"), "alt": 1.0}),
        ("metrics.sample", {"offset": 1, "ratio": float("inf"), "alt": 1.0}),
        ("flags.item", {"enabled": 1, "item_id": "12345678-1234-5678-1234-567812345678"}),
        ("flags.item", {"enabled": "true", "item_id": "12345678-1234-5678-1234-567812345678"}),
        ("flags.item", {"enabled": True, "item_id": "not-a-uuid"}),
        ("tags.show", {"slug": "", "label": "ok"}),
        ("tags.show", {"slug": ".", "label": "ok"}),
        ("tags.show", {"slug": "..", "label": "ok"}),
        ("tags.show", {"slug": "%2e", "label": "ok"}),
        ("tags.show", {"slug": "%2e%2e", "label": "ok"}),
        ("tags.show", {"slug": "%2E%2E", "label": "ok"}),
        ("tags.show", {"slug": "a/b", "label": "ok"}),
        ("tags.show", {"slug": "..%2fsecret", "label": "ok"}),
        ("files.download", {"filepath": ""}),
        ("files.download", {"filepath": "/leading/slash"}),
        ("files.download", {"filepath": "trailing/slash/"}),
        ("files.download", {"filepath": "docs//double"}),
        ("files.download", {"filepath": "docs/./intro.md"}),
        ("files.download", {"filepath": "docs/../secret.txt"}),
        ("files.download", {"filepath": "docs/%2e/intro.md"}),
        ("files.download", {"filepath": "docs/%2e%2e/secret.txt"}),
        ("files.download", {"filepath": "docs/..%2fsecret.txt"}),
    ],
)
def test_app_route_reverse_rejects_invalid_params_and_traversal(route_name: str, kwargs: dict[str, Any]) -> None:
    """Vertebra.route_reverse raises NoRouteMatchFoundException on unknown names, invalid types, or traversal."""
    app = Vertebra()

    @app.get("/users/{user_id:int}/posts/{post_id:u64}", name="user.post")
    def user_post(user_id: int, post_id: int) -> str:
        return f"{user_id}:{post_id}"

    @app.get("/signed/{offset:i64}/score/{ratio:float}/{alt:f64}", name="metrics.sample")
    def metrics_sample(offset: int, ratio: float, alt: float) -> str:
        return f"{offset}:{ratio}:{alt}"

    @app.get("/flags/{enabled:bool}/items/{item_id:uuid}", name="flags.item")
    def flags_item(enabled: bool, item_id: UUID) -> str:
        return f"{enabled}:{item_id}"

    @app.get("/tags/{slug:str}/label/{label:string}", name="tags.show")
    def tags_show(slug: str, label: str) -> str:
        return f"{slug}:{label}"

    @app.get("/files/{filepath:path}", name="files.download")
    def files_download(filepath: str) -> str:
        return filepath

    with pytest.raises(NoRouteMatchFoundException):
        app.route_reverse(route_name, **kwargs)


def test_app_route_reverse_survives_imperative_plugin_metadata_refresh() -> None:
    """Imperative plugin registration refreshes _routes_by_name without breaking route_reverse."""

    class LateOptPlugin(InitPlugin):
        def on_app_init(self, app_config: AppConfig) -> AppConfig:
            app_config.opt["env"] = "staging"
            return app_config

    app = Vertebra()

    @app.get("/orders/{order_id:int}", name="orders.show")
    def show_order(order_id: int) -> int:
        return order_id

    app.register(LateOptPlugin())

    assert app.route_reverse("orders.show", order_id=55) == "/orders/55"
    assert app._routes_by_name["orders.show"].opt["env"] == "staging"


def test_app_enable_docs_marks_internal_routes_excluded_from_schema() -> None:
    """Vertebra.enable_docs registers schema and portal routes with include_in_schema=False."""
    app = Vertebra()
    app.enable_docs()
    docs_routes = [entry for entry in app.routes if entry.path in {"/openapi.json", "/docs", "/swagger"}]
    assert len(docs_routes) == 3
    assert all(entry.include_in_schema is False for entry in docs_routes)


@pytest.mark.parametrize("method_name", ["get", "post", "put", "delete", "patch", "head", "options", "query"])
def test_app_method_decorators_register_name_and_include_in_schema(method_name: str) -> None:
    """All Vertebra HTTP method decorators forward name and include_in_schema onto registered routes."""
    app = Vertebra()
    decorator_factory = getattr(app, method_name)
    route_name = f"items.{method_name}"

    def handler(item_id: int) -> int:
        return item_id

    decorator_factory("/items/{item_id:int}", name=route_name, include_in_schema=False)(handler)

    assert app.routes[0].name == route_name
    assert app.routes[0].include_in_schema is False
    assert app.route_reverse(route_name, item_id=11) == "/items/11"


def test_app_query_registers_route_populates_handler_index_and_rejects_duplicates() -> None:
    """Vertebra.query registers a QUERY route, populates handler_index, and enforces collision checks."""
    app = Vertebra()

    @app.query("/search")
    def search_items() -> dict[str, str]:
        return {"status": "ok"}

    assert len(app.routes) == 1
    assert app.routes[0].method == "QUERY"
    assert app.routes[0].path == "/search"

    expected_id = make_handler_id("QUERY", "/search")
    assert expected_id in app.handler_index
    info = app.handler_index[expected_id]
    assert isinstance(info, HandlerInfo)
    assert info.method == "QUERY"
    assert info.path == "/search"

    with pytest.raises(ImproperConfigurationError):

        @app.query("/search")
        def duplicate_search() -> dict[str, str]:
            return {"status": "duplicate"}


@pytest.mark.parametrize(
    ("method_name", "expected_method"),
    [
        ("get", "GET"),
        ("post", "POST"),
        ("put", "PUT"),
        ("delete", "DELETE"),
        ("patch", "PATCH"),
        ("head", "HEAD"),
        ("options", "OPTIONS"),
        ("query", "QUERY"),
    ],
)
def test_app_method_decorators_propagate_responses(method_name: str, expected_method: str) -> None:
    """Vertebra HTTP decorators propagate validated responses onto registered Route instances."""
    app = Vertebra()
    not_found = ResponseSpec(dict[str, str], description="Missing item")
    fallback = ResponseSpec(description="Fallback error")
    decorator_factory = getattr(app, method_name)

    def handler() -> str:
        return "ok"

    decorator_factory("/items", responses={404: not_found, "default": fallback})(handler)

    assert len(app.routes) == 1
    assert app.routes[0].method == expected_method
    assert app.routes[0].responses == {404: not_found, "default": fallback}


def test_app_route_propagates_responses_and_rejects_invalid_status_eagerly() -> None:
    """Vertebra.route forwards responses= and rejects invalid response keys at decorator creation."""
    app = Vertebra()
    conflict = ResponseSpec(dict[str, str], description="Conflict")

    @app.route("/items", http_method=("GET", "QUERY"), responses={409: conflict})
    def handle_items() -> str:
        return "ok"

    assert len(app.routes) == 2
    assert all(entry.responses == {409: conflict} for entry in app.routes)

    with pytest.raises(ValueError, match="99"):
        app.get("/x", responses={99: ResponseSpec()})

    with pytest.raises(ValueError, match="Duplicate equivalent"):
        app.post("/y", responses={404: ResponseSpec(), "404": ResponseSpec()})


def test_app_debug_setter_refreshes_bound_hooks_and_live_test_client() -> None:
    """Toggling app.debug refreshes bound route metadata and triggers live table refresh in SyncTestClient."""
    app = Vertebra(debug=False)

    @app.get("/boom")
    def boom() -> str:
        msg = "kaboom"
        raise RuntimeError(msg)

    @app.websocket("/ws")
    async def ws_handler(socket: WebSocket) -> None:
        await socket.accept()
        await socket.close()

    http_id = make_handler_id("GET", "/boom")
    ws_id = make_handler_id("WEBSOCKET", "/ws")
    initial_http_route = app.routes[0]

    assert app.debug is False
    assert cast("Any", app._handlers[http_id]).__vertebra_app_hooks__[2] is False
    assert cast("Any", app._websocket_handlers[ws_id]).__vertebra_app_hooks__[2] is False

    app.debug = False
    assert app.routes[0] is initial_http_route

    with SyncTestClient(app) as client:
        sanitized_first = client.get("/boom")
        assert sanitized_first.status_code == 500
        assert sanitized_first.json() == {"status_code": 500, "detail": "Internal Server Error"}

        app.debug = True
        assert app.debug is True
        assert cast("Any", app._handlers[http_id]).__vertebra_app_hooks__[2] is True
        assert cast("Any", app._websocket_handlers[ws_id]).__vertebra_app_hooks__[2] is True

        debug_response = client.get("/boom")
        assert debug_response.status_code == 500
        debug_payload = debug_response.json()
        assert "traceback" in debug_payload

        app.debug = False
        assert app.debug is False
        assert cast("Any", app._handlers[http_id]).__vertebra_app_hooks__[2] is False
        assert cast("Any", app._websocket_handlers[ws_id]).__vertebra_app_hooks__[2] is False

        sanitized_second = client.get("/boom")
        assert sanitized_second.status_code == 500
        assert sanitized_second.json() == {"status_code": 500, "detail": "Internal Server Error"}


def test_response_cache_config_store_provisioning_and_uncached_isolation() -> None:
    """Vertebra auto-provisions MemoryStore when configured or cached routes register, without touching uncached apps."""
    uncached_app = Vertebra()

    @uncached_app.get("/plain")
    def plain() -> str:
        return "plain"

    assert uncached_app.response_cache_config is None
    assert "response_cache" not in uncached_app.stores
    plain_hid = make_handler_id("GET", "/plain")
    assert not hasattr(uncached_app._handlers[plain_hid], "__vertebra_response_cache__")

    cfg = ResponseCacheConfig(store="custom_cache", default_expiration=120)
    configured_app = Vertebra(response_cache_config=cfg)
    assert configured_app.response_cache_config == cfg
    assert isinstance(configured_app.stores["custom_cache"], MemoryStore)

    preset_store = MemoryStore(key_prefix="preset")
    preset_app = Vertebra(
        stores={"response_cache": preset_store},
        response_cache_config=ResponseCacheConfig(),
    )
    assert preset_app.stores["response_cache"] is preset_store


def test_route_cache_auto_provisions_default_store_and_compiled_metadata() -> None:
    """Cached routes auto-provision MemoryStore and attach CompiledRouteCache onto route wrappers."""

    def custom_builder(_req: Any) -> str:
        return "custom-key"

    app = Vertebra()

    @app.get("/cached", cache=45, cache_key_builder=custom_builder)
    def cached_handler() -> str:
        return "cached"

    @app.get("/uncached")
    def uncached_handler() -> str:
        return "uncached"

    assert isinstance(app.stores["response_cache"], MemoryStore)
    cached_hid = make_handler_id("GET", "/cached")
    uncached_hid = make_handler_id("GET", "/uncached")
    cache_meta = getattr(app._handlers[cached_hid], "__vertebra_response_cache__", None)
    assert isinstance(cache_meta, CompiledRouteCache)
    assert cache_meta.store is app.stores["response_cache"]
    assert cache_meta.expiration == 45
    assert cache_meta.key_builder is custom_builder
    assert not hasattr(app._handlers[uncached_hid], "__vertebra_response_cache__")


@pytest.mark.parametrize(
    ("decorator_factory", "expected_method"),
    [
        (get, "GET"),
        (post, "POST"),
        (put, "PUT"),
        (delete, "DELETE"),
        (patch, "PATCH"),
        (head, "HEAD"),
        (options, "OPTIONS"),
        (http_query, "QUERY"),
    ],
)
def test_standalone_decorators_propagate_cache_settings_through_router(
    decorator_factory: Callable[..., Any],
    expected_method: str,
) -> None:
    """Standalone HTTP decorators preserve cache and cache_key_builder through Router and Controller wrapping."""

    def custom_key(_req: Any) -> str:
        return "v2:custom"

    def item_handler() -> str:
        return "ok"

    decorated_handler = decorator_factory("/items", cache=CACHE_FOREVER, cache_key_builder=custom_key)(item_handler)

    router = Router("/api", route_handlers=[decorated_handler])
    app = Vertebra([router])

    assert len(app.routes) == 1
    registered = app.routes[0]
    assert registered.method == expected_method
    assert registered.path == "/api/items"
    assert registered.cache == CACHE_FOREVER
    assert registered.cache_key_builder is custom_key
    hid = make_handler_id(expected_method, "/api/items")
    meta = getattr(app._handlers[hid], "__vertebra_response_cache__", None)
    assert isinstance(meta, CompiledRouteCache)
    assert meta.key_builder is custom_key


@pytest.mark.parametrize("method_name", ["get", "post", "put", "delete", "patch", "head", "options", "query"])
def test_app_and_router_decorators_propagate_and_validate_cache(method_name: str) -> None:
    """Vertebra.*, Router.query, and route() propagate cache and reject negative expirations."""
    app = Vertebra()
    app_decorator = getattr(app, method_name)

    def app_cached() -> str:
        return "ok"

    app_decorator("/app-cached", cache=True)(app_cached)

    @route("/multi", http_method=("GET", "HEAD"), cache=15)
    def multi_cached() -> str:
        return "ok"

    router = Router("/r")

    @router.query("/q", cache=30)
    def router_query_cached() -> str:
        return "ok"

    app.register(multi_cached)
    app.register(router)

    assert any(r.path == "/app-cached" and r.cache is True for r in app.routes)
    assert sum(1 for r in app.routes if r.path == "/multi" and r.cache == 15) == 2
    assert any(r.path == "/r/q" and r.cache == 30 for r in app.routes)

    with pytest.raises(ImproperConfigurationError, match=">= 0"):
        app_decorator("/bad", cache=-5)
    with pytest.raises(ImproperConfigurationError, match=">= 0"):
        route("/bad", http_method="GET", cache=-1)
    with pytest.raises(ImproperConfigurationError, match=">= 0"):
        router.query("/bad", cache=-2)
    with pytest.raises(ImproperConfigurationError, match=">= 0"):
        Route(method="GET", path="/bad", handler=app_cached, cache=-10)


def test_app_register_plugin_snapshots_and_mutates_auth_and_websocket_middleware() -> None:
    """Dynamic plugin registration exposes and persists AppConfig.auth and AppConfig.websocket_middleware."""
    seen: dict[str, Any] = {}

    async def ws_mw_first(ws: Any, call_next: Any) -> Any:
        return await call_next(ws)

    async def ws_mw_second(ws: Any, call_next: Any) -> Any:
        return await call_next(ws)

    class LateAuthAndWsPlugin(InitPlugin):
        def on_app_init(self, app_config: AppConfig) -> AppConfig:
            seen["auth"] = app_config.auth
            seen["opt_has_auth"] = "auth" in app_config.opt
            seen["ws_mw"] = list(app_config.websocket_middleware)
            app_config.auth = required()
            app_config.websocket_middleware.append(ws_mw_second)
            return app_config

    app = Vertebra(auth=public(), websocket_middleware=[ws_mw_first])

    @app.get("/items", name="items.list")
    def list_items() -> list[str]:
        return []

    assert app._opt["auth"] == public()
    assert list(app.websocket_middleware) == [ws_mw_first]

    app.register(LateAuthAndWsPlugin())

    assert seen == {
        "auth": public(),
        "opt_has_auth": False,
        "ws_mw": [ws_mw_first],
    }
    assert app._opt["auth"] == required()
    assert list(app.websocket_middleware) == [ws_mw_first, ws_mw_second]
    assert app._routes_by_name["items.list"].opt["auth"] == required()

    class ConflictingAuthPlugin(InitPlugin):
        def on_app_init(self, app_config: AppConfig) -> AppConfig:
            app_config.opt["auth"] = public()
            app_config.auth = required()
            return app_config

    with pytest.raises(ImproperConfigurationError, match="cannot specify both 'auth'"):
        app.register(ConflictingAuthPlugin())
    assert app._opt["auth"] == required()
    assert list(app.websocket_middleware) == [ws_mw_first, ws_mw_second]
