"""Unit tests for OpenAPIPlugin, AsyncAPIPlugin, and DI-aware OpenAPISpecBuilder.add_route."""

import dataclasses
import subprocess
import sys
from collections.abc import AsyncIterator, Mapping, Sequence
from typing import Annotated, Any

import msgspec
import pytest

from vertebra import (
    AppConfig,
    InitPlugin,
    ReceiveRoutePlugin,
    Vertebra,
)
from vertebra._vertebra import Response
from vertebra.di import NamedDependency, Provider, TypeDependency
from vertebra.framework import openapi as openapi_module
from vertebra.framework.app import _make_handler_id
from vertebra.framework.asyncapi import (
    AsyncAPIConfig,
    AsyncAPIPlugin,
    AsyncAPISpecBuilder,
    AsyncChannelDef,
    AsyncOperationDef,
    AsyncServerDef,
)
from vertebra.framework.frontend.htmx import HTMXRequest, HTMXResponse
from vertebra.framework.frontend.ssr import SSRFrame
from vertebra.framework.openapi import (
    ElementsDocsConfig,
    OpenAPIConfig,
    OpenAPIPlugin,
    OpenAPISpecBuilder,
    RapiDocDocsConfig,
    ResponseSpec,
    render_elements_html,
    render_rapidoc_html,
)
from vertebra.framework.params import BodyKwarg, QueryParameter
from vertebra.framework.plugins import FieldDefinition
from vertebra.framework.realtime.channels import ChannelBus
from vertebra.framework.routing.router import Controller, Route, Router, get, http_query, post, websocket
from vertebra.framework.routing.websocket import WebSocket
from vertebra.framework.security.websocket import WebSocketConnectAuthorization
from vertebra.utils.serializers import schema_components


class RequestContext(msgspec.Struct):
    """Dependency-injected request context struct that must never appear as requestBody."""

    tenant_id: str = "test-tenant"
    token: str = "test-token-placeholder"


class ItemPayload(msgspec.Struct):
    """HTTP JSON request payload struct."""

    name: str
    quantity: int = 1


class ItemResponse(msgspec.Struct):
    """HTTP JSON response payload struct."""

    id: int
    name: str


class CustomOpaqueId:
    """Custom domain type whose OpenAPI schema is supplied by an OpenAPISchemaPlugin."""


class CustomSchemaPlugin:
    """Custom OpenAPISchemaPlugin emitting a string/uuid-like schema for CustomOpaqueId."""

    def is_plugin_supported_field(self, field_definition: Any) -> bool:
        """Return True when the field annotation is CustomOpaqueId."""
        target = field_definition.annotation if isinstance(field_definition, FieldDefinition) else field_definition
        return target is CustomOpaqueId

    def to_openapi_schema(self, field_definition: Any, schema_creator: Any = None) -> dict[str, Any]:
        """Return the custom OpenAPI JSON Schema for CustomOpaqueId."""
        _ = (field_definition, schema_creator)
        return {"type": "string", "format": "custom-opaque-id", "x-custom": True}


def _make_request_context() -> RequestContext:
    """Construct a default request context without undeclared provider parameters."""
    return RequestContext()


class LateDependencyInitPlugin(InitPlugin):
    """Init plugin that registers a DI provider and schema plugin after OpenAPIPlugin initializes."""

    def __init__(self, *, add_schema_plugin: bool = False) -> None:
        """Configure optional dynamic OpenAPISchemaPlugin injection."""
        self._add_schema_plugin = add_schema_plugin

    def on_app_init(self, app_config: AppConfig) -> AppConfig:
        """Append a late dependency provider and optional schema plugin."""
        app_config.dependencies["ctx"] = Provider(_make_request_context, key="ctx", sync_to_thread=False)
        if self._add_schema_plugin:
            app_config.plugins.append(CustomSchemaPlugin())
        return app_config


def test_openapi_plugin_auto_attached_mounts_schema_and_docs_portals() -> None:
    """Vertebra(openapi_config=...) auto-attaches OpenAPIPlugin once and mounts /openapi.json and /docs."""

    @get("/hello")
    def hello() -> ItemResponse:
        """Say hello."""
        return ItemResponse(id=1, name="world")

    cfg = OpenAPIConfig(title="API", version="2.0.0")
    app = Vertebra(route_handlers=[hello], openapi_config=cfg)

    plugin = app.plugins.get(OpenAPIPlugin)
    assert isinstance(plugin, OpenAPIPlugin)
    assert isinstance(plugin, InitPlugin)
    assert isinstance(plugin, ReceiveRoutePlugin)
    assert plugin.config is cfg
    assert app.state["openapi_plugin"] is plugin
    assert app.state["openapi_builder"] is plugin.builder

    route_paths = [route.path for route in app.routes]
    assert route_paths.count("/openapi.json") == 1
    assert route_paths.count("/docs") == 1
    assert route_paths.count("/swagger") == 1

    schema_id = _make_handler_id("GET", "/openapi.json")
    spec = app._handlers[schema_id]()
    assert spec["info"]["title"] == "API"
    assert spec["info"]["version"] == "2.0.0"
    assert "/hello" in spec["paths"]
    assert "/openapi.json" not in spec["paths"]
    assert "/docs" not in spec["paths"]
    assert spec["paths"]["/hello"]["get"]["summary"] == "Say hello."
    assert "ItemResponse" in spec["components"]["schemas"]

    docs_id = _make_handler_id("GET", "/docs")
    docs_response = app._handlers[docs_id]()
    assert isinstance(docs_response, Response)
    assert docs_response.status == 200
    assert (b"content-type", b"text/html; charset=utf-8") in docs_response.headers
    assert b"<!doctype html>" in bytes(docs_response.body).lower()


def test_openapi_plugin_no_duplicate_plugin_or_routes_when_both_passed() -> None:
    """Passing both openapi_config and OpenAPIPlugin attaches a single plugin and single schema route."""
    cfg = OpenAPIConfig(title="Dedup API")
    explicit_plugin = OpenAPIPlugin(cfg)

    app = Vertebra(openapi_config=cfg, plugins=[explicit_plugin])

    openapi_plugins = [p for p in app.plugins if isinstance(p, OpenAPIPlugin)]
    assert openapi_plugins == [explicit_plugin]
    assert [route.path for route in app.routes].count("/openapi.json") == 1
    assert [route.path for route in app.routes].count("/docs") == 1


def test_openapi_plugin_registered_only_in_plugins_sets_app_openapi_config() -> None:
    """Registering OpenAPIPlugin solely via plugins=[...] configures app.openapi_config without duplicates."""
    cfg = OpenAPIConfig(title="Plugin Only API")
    plugin = OpenAPIPlugin(cfg)

    app = Vertebra(plugins=[plugin])

    assert app.openapi_config is cfg
    assert app.plugins.get(OpenAPIPlugin) is plugin
    assert [route.path for route in app.routes].count("/openapi.json") == 1


def test_openapi_plugin_respects_occupied_schema_and_docs_routes() -> None:
    """OpenAPIPlugin does not duplicate schema or docs routes when paths are already occupied."""

    @get("/openapi.json")
    def custom_schema() -> dict[str, Any]:
        return {"custom": True}

    @get("/docs")
    def custom_docs() -> str:
        return "custom-docs"

    cfg = OpenAPIConfig(title="Occupied Routes API")
    app = Vertebra(route_handlers=[custom_schema, custom_docs], openapi_config=cfg)

    assert [route.path for route in app.routes].count("/openapi.json") == 1
    assert [route.path for route in app.routes].count("/docs") == 1
    assert app._handlers[_make_handler_id("GET", "/openapi.json")]() == {"custom": True}
    assert app._handlers[_make_handler_id("GET", "/docs")]() == "custom-docs"


@pytest.mark.parametrize(
    "mode",
    ["named_app_dep", "named_route_dep", "named_late_init_plugin_dep", "type_app_dep"],
)
def test_openapi_plugin_excludes_di_struct_from_request_body(mode: str) -> None:
    """DI-injected msgspec.Struct parameters are excluded from OpenAPI requestBody across all binding modes."""
    dependencies: dict[Any, Any] = {}
    plugins: list[Any] = []
    route_deps: dict[str | type[Any], Any] = {}

    if mode == "named_app_dep":
        dependencies = {"ctx": Provider(_make_request_context, key="ctx", sync_to_thread=False)}
    elif mode == "type_app_dep":
        dependencies = {RequestContext: Provider(_make_request_context, key=RequestContext, sync_to_thread=False)}
    elif mode == "named_route_dep":
        route_deps = {"ctx": Provider(_make_request_context, key="ctx", sync_to_thread=False)}
    elif mode == "named_late_init_plugin_dep":
        plugins = [OpenAPIPlugin(OpenAPIConfig()), LateDependencyInitPlugin()]

    if mode == "type_app_dep":

        @post("/only-di")
        def only_di(ctx: TypeDependency[RequestContext]) -> ItemResponse:
            return ItemResponse(id=1, name=ctx.tenant_id)

        @post("/di-and-body")
        def di_and_body(ctx: TypeDependency[RequestContext], payload: ItemPayload) -> ItemResponse:
            return ItemResponse(id=1, name=f"{ctx.tenant_id}:{payload.name}")

    else:

        @post("/only-di", dependencies=route_deps)
        def only_di(ctx: NamedDependency[RequestContext]) -> ItemResponse:
            return ItemResponse(id=1, name=ctx.tenant_id)

        @post("/di-and-body", dependencies=route_deps)
        def di_and_body(ctx: NamedDependency[RequestContext], payload: ItemPayload) -> ItemResponse:
            return ItemResponse(id=1, name=f"{ctx.tenant_id}:{payload.name}")

    app = Vertebra(
        route_handlers=[only_di, di_and_body],
        dependencies=dependencies,
        plugins=plugins,
        openapi_config=OpenAPIConfig() if not plugins else None,
    )

    plugin = app.plugins.get(OpenAPIPlugin)
    plugin_spec = plugin.builder.build()
    from_app_spec = OpenAPISpecBuilder.from_app(app).build()

    for spec in (plugin_spec, from_app_spec):
        only_di_op = spec["paths"]["/only-di"]["post"]
        assert "requestBody" not in only_di_op

        di_and_body_op = spec["paths"]["/di-and-body"]["post"]
        assert di_and_body_op["requestBody"]["content"]["application/json"]["schema"] == {
            "$ref": "#/components/schemas/ItemPayload"
        }
        assert "RequestContext" not in spec.get("components", {}).get("schemas", {})


def test_openapi_plugin_incremental_receive_route_after_init() -> None:
    """Routes added after Vertebra construction trigger receive_route and appear in /openapi.json."""
    app = Vertebra(openapi_config=OpenAPIConfig(title="Incremental API"))
    plugin = app.plugins.get(OpenAPIPlugin)

    assert "/added" not in plugin.builder.build()["paths"]

    @app.get("/added", tags=("late",))
    def added() -> ItemResponse:
        """Late route."""
        return ItemResponse(id=2, name="added")

    spec = plugin.builder.build()
    assert "/added" in spec["paths"]
    assert spec["paths"]["/added"]["get"]["tags"] == ["late"]
    assert spec["paths"]["/added"]["get"]["summary"] == "Late route."

    schema_id = _make_handler_id("GET", "/openapi.json")
    served_spec = app._handlers[schema_id]()
    assert "/added" in served_spec["paths"]


@pytest.mark.parametrize(
    "plugin_order",
    ["custom_before_openapi", "custom_after_openapi", "dynamic_late_schema_plugin"],
)
def test_openapi_plugin_delegates_to_custom_schema_plugins(plugin_order: str) -> None:
    """OpenAPISchemaPlugin instances emit custom OpenAPI schemas for response and request body fields."""

    @get("/opaque")
    def get_opaque() -> CustomOpaqueId:
        return CustomOpaqueId()

    @post("/opaque")
    def post_opaque(payload: CustomOpaqueId) -> ItemResponse:
        _ = payload
        return ItemResponse(id=1, name="ok")

    cfg = OpenAPIConfig(title="Custom Schema API")
    if plugin_order == "custom_before_openapi":
        plugins: list[Any] = [CustomSchemaPlugin(), OpenAPIPlugin(cfg)]
    elif plugin_order == "custom_after_openapi":
        plugins = [OpenAPIPlugin(cfg), CustomSchemaPlugin()]
    else:
        plugins = [OpenAPIPlugin(cfg), LateDependencyInitPlugin(add_schema_plugin=True)]

    app = Vertebra(route_handlers=[get_opaque, post_opaque], plugins=plugins)
    spec = app.plugins.get(OpenAPIPlugin).builder.build()

    expected_custom = {"type": "string", "format": "custom-opaque-id", "x-custom": True}
    assert (
        spec["paths"]["/opaque"]["get"]["responses"]["200"]["content"]["application/json"]["schema"] == expected_custom
    )
    assert spec["paths"]["/opaque"]["post"]["requestBody"]["content"]["application/json"]["schema"] == expected_custom
    assert spec["paths"]["/opaque"]["post"]["responses"]["200"]["content"]["application/json"]["schema"] == {
        "$ref": "#/components/schemas/ItemResponse"
    }


@pytest.mark.parametrize(
    ("method", "path", "tags", "expected_channel", "expected_protocol"),
    [
        ("GET", "/events", ("sse",), "events", "sse"),
        ("GET", "/stream/updates", ("realtime",), "stream_updates", "ws"),
        ("GET", "/topics/orders", ("channel",), "topics_orders", "ws"),
        ("GET", "/ws/chat", ("websocket",), "ws_chat", "ws"),
        ("WS", "/ws/raw", (), "ws_raw", "ws"),
        ("WEBSOCKET", "/socket/live", (), "socket_live", "ws"),
    ],
)
def test_asyncapi_plugin_discovers_realtime_routes_and_ignores_http_routes(
    method: str,
    path: str,
    tags: tuple[str, ...],
    expected_channel: str,
    expected_protocol: str,
) -> None:
    """AsyncAPIPlugin mounts /asyncapi.json, records realtime routes, and ignores plain HTTP routes."""

    def realtime_handler() -> str:
        """Realtime stream endpoint."""
        return "stream"

    @get("/health")
    def health() -> str:
        return "ok"

    explicit_channel = AsyncChannelDef(
        address="/ws/orders",
        protocol="ws",
        description="Explicit order events",
        message_schema={"type": "object", "properties": {"order_id": {"type": "integer"}}},
    )
    plugin = AsyncAPIPlugin(
        AsyncAPIConfig(title="Realtime API", version="1.2.0"),
        channels={"orders": explicit_channel},
    )
    app = Vertebra(
        route_handlers=[health, Route(method=method, path=path, handler=realtime_handler, tags=tags)],
        plugins=[plugin],
    )

    assert isinstance(plugin, InitPlugin)
    assert isinstance(plugin, ReceiveRoutePlugin)
    assert app.plugins.get(AsyncAPIPlugin) is plugin
    assert app.state["asyncapi_plugin"] is plugin
    assert app.state["asyncapi_builder"] is plugin.builder
    assert isinstance(plugin.builder, AsyncAPISpecBuilder)

    schema_id = _make_handler_id("GET", "/asyncapi.json")
    assert schema_id in app.handler_index
    doc = app._handlers[schema_id]()

    assert doc["asyncapi"] == "3.1.0"
    assert doc["info"] == {"title": "Realtime API", "version": "1.2.0"}
    assert "health" not in doc["channels"]
    assert "asyncapi.json" not in doc["channels"]
    assert "orders" in doc["channels"]
    assert doc["channels"]["orders"]["address"] == "/ws/orders"
    assert doc["channels"]["orders"]["description"] == "Explicit order events"

    assert expected_channel in doc["channels"]
    assert doc["channels"][expected_channel]["address"] == path
    expected_binding: dict[str, dict[str, Any]] = {"http": {}} if expected_protocol == "sse" else {"ws": {}}
    assert doc["channels"][expected_channel]["bindings"] == expected_binding
    assert doc["channels"][expected_channel]["description"] == "Realtime stream endpoint."
    if expected_protocol == "sse":
        assert f"send_{expected_channel}" in doc["operations"]
        assert f"receive_{expected_channel}" not in doc["operations"]
    else:
        assert f"send_{expected_channel}" in doc["operations"]
        assert f"receive_{expected_channel}" in doc["operations"]


def test_asyncapi_plugin_preserves_explicit_channel_and_imports_channel_bus() -> None:
    """AsyncAPIPlugin imports ChannelBus channels from argument or app state without overwriting explicit channels."""
    bus = ChannelBus()
    bus._subscribed_channels.add("metrics")
    bus._subscribed_channels.add("events")

    explicit_events = AsyncChannelDef(
        address="/custom/events",
        protocol="sse",
        description="Explicitly configured events channel",
    )
    plugin = AsyncAPIPlugin(channels={"events": explicit_events})

    @get("/events", tags=("sse",))
    def sse_events() -> str:
        """Auto-discovered route that must not overwrite explicit events channel."""
        return "data: ok\n\n"

    app = Vertebra(
        route_handlers=[sse_events],
        state={"channels": bus},
        plugins=[plugin],
    )

    @app.get("/late-sse", tags=("sse",))
    def late_sse() -> str:
        """Late SSE endpoint."""
        return "data: late\n\n"

    doc = plugin.builder.build()
    assert doc["channels"]["events"]["address"] == "/custom/events"
    assert doc["channels"]["events"]["description"] == "Explicitly configured events channel"
    assert doc["channels"]["metrics"]["address"] == "/channels/metrics"
    assert doc["channels"]["metrics"]["bindings"] == {"ws": {}}
    assert doc["channels"]["late-sse"]["address"] == "/late-sse"
    assert doc["channels"]["late-sse"]["bindings"] == {"http": {}}

    explicit_bus_plugin = AsyncAPIPlugin(channel_bus=bus, channels={"events": explicit_events})
    direct_doc = explicit_bus_plugin.builder.build()
    assert direct_doc["channels"]["events"]["address"] == "/custom/events"
    assert direct_doc["channels"]["metrics"]["address"] == "/channels/metrics"


@pytest.mark.parametrize("offline", [False, True])
def test_elements_and_rapidoc_html_honor_offline_flag(offline: bool) -> None:
    """render_elements_html and render_rapidoc_html switch to local bundle paths when offline=True."""
    elements_html = render_elements_html(
        ElementsDocsConfig(
            offline=offline,
            bundle_js_path="/static/elements.js",
            bundle_css_path="/static/elements.css",
        )
    )
    rapidoc_html = render_rapidoc_html(
        RapiDocDocsConfig(
            offline=offline,
            bundle_js_path="/static/rapidoc.js",
        )
    )
    if offline:
        assert "/static/elements.js" in elements_html
        assert "/static/elements.css" in elements_html
        assert "unpkg.com" not in elements_html
        assert "/static/rapidoc.js" in rapidoc_html
        assert "unpkg.com" not in rapidoc_html
    else:
        assert "unpkg.com/@stoplight/elements" in elements_html
        assert "unpkg.com/rapidoc" in rapidoc_html


class ItemSchema(msgspec.Struct, frozen=True, gc=False):
    """Sample msgspec schema for OpenAPI 3.1.0 generation."""

    id: int
    name: str


def test_htmx_ssr_openapi_and_asyncapi() -> None:
    """Verify HTMXRequest/HTMXResponse, SSRFrame, OpenAPI 3.1.0, and AsyncAPI 3.1.0 builders."""
    hx_req = HTMXRequest.from_headers({"HX-Request": "true", "HX-Target": "main-panel"})
    assert hx_req.is_htmx is True
    assert hx_req.target == "main-panel"

    hx_resp = HTMXResponse(html="<div>Updated</div>", reswap="outerHTML", trigger={"saved": True})
    headers = hx_resp.to_headers()
    assert headers["HX-Reswap"] == "outerHTML"
    assert headers["HX-Trigger"] == '{"saved":true}'

    ssr_frame = SSRFrame.encode("Dashboard", {"count": 3})
    assert int.from_bytes(ssr_frame[:4], "big") == len(ssr_frame) - 4

    oa = OpenAPISpecBuilder()
    oa.add_operation("/items", "GET", summary="List items", response_schema=ItemSchema, tags=("items",))
    oa_doc = oa.build()
    assert oa_doc["openapi"] == "3.1.0"
    assert "ItemSchema" in oa_doc["components"]["schemas"]

    aa = AsyncAPISpecBuilder()
    aa.add_channel("orders", AsyncChannelDef(address="/ws/orders", protocol="ws"))
    aa_doc = aa.build()
    assert aa_doc["asyncapi"] == "3.1.0"
    assert aa_doc["channels"]["orders"]["address"] == "/ws/orders"


@pytest.mark.parametrize("docs_path", ["/docs", "/swagger"])
def test_openapi_spec_builder_from_app_and_enable_docs(docs_path: str) -> None:
    """Verify OpenAPISpecBuilder.from_app route inspection and Vertebra.enable_docs route handlers."""
    app = Vertebra()

    @app.get("/items")
    def list_items() -> ItemSchema:
        """List all available items."""
        return ItemSchema(id=1, name="first")

    builder = OpenAPISpecBuilder.from_app(app)
    spec = builder.build()
    assert "/items" in spec["paths"]
    assert "get" in spec["paths"]["/items"]
    assert spec["paths"]["/items"]["get"]["summary"] == "List all available items."
    assert "ItemSchema" in spec["components"]["schemas"]

    app.enable_docs(OpenAPIConfig(title="Store API", schema_path="/custom-openapi.json"))
    route_paths = [r.path for r in app.routes]
    assert "/custom-openapi.json" in route_paths
    assert "/docs" in route_paths

    docs_id = _make_handler_id("GET", docs_path)
    docs_resp = app._handlers[docs_id]()
    assert isinstance(docs_resp, Response)
    assert docs_resp.status == 200
    assert (b"content-type", b"text/html; charset=utf-8") in docs_resp.headers
    assert b"<!DOCTYPE html>" in bytes(docs_resp.body) or b"<!doctype html>" in bytes(docs_resp.body).lower()


def test_asyncapi_spec_builder_from_channels() -> None:
    """Verify AsyncAPISpecBuilder.from_channels constructs valid AsyncAPI 3.1.0 documents."""
    bus = ChannelBus()
    bus._subscribed_channels.add("telemetry")
    bus._subscribed_channels.add("alerts")

    builder = AsyncAPISpecBuilder.from_channels(bus)
    doc = builder.build()
    assert doc["asyncapi"] == "3.1.0"
    assert "telemetry" in doc["channels"]
    assert "alerts" in doc["channels"]
    assert doc["channels"]["telemetry"]["address"] == "/channels/telemetry"


def test_openapi_filters_schema_hidden_routes_and_uses_route_name_as_operation_id() -> None:
    """OpenAPISpecBuilder and OpenAPIPlugin omit include_in_schema=False/exclude_from_schema routes and use route.name."""

    @get("/public", name="public.list")
    def list_public() -> ItemResponse:
        return ItemResponse(id=1, name="visible")

    @get("/fallback")
    def fallback_handler() -> ItemResponse:
        return ItemResponse(id=2, name="fallback")

    @get("/hidden-flag", name="internal.hidden", include_in_schema=False)
    def hidden_flag() -> ItemResponse:
        return ItemResponse(id=3, name="hidden")

    @get("/hidden-opt", name="internal.opt", opt={"exclude_from_schema": True})
    def hidden_opt() -> ItemResponse:
        return ItemResponse(id=4, name="hidden-opt")

    class InternalController(Controller):
        path = "/ctrl-hidden"
        include_in_schema = False

        @get("/ping", name="ctrl.ping")
        def ping(self) -> str:
            return "pong"

    hidden_router = Router("/router-hidden", include_in_schema=False)

    @get("/metrics", name="router.metrics")
    def router_metrics() -> str:
        return "ok"

    hidden_router.register(router_metrics)

    app = Vertebra(
        route_handlers=[list_public, fallback_handler, hidden_flag, hidden_opt, InternalController, hidden_router],
        openapi_config=OpenAPIConfig(title="Filtered API"),
    )

    @app.get("/late-visible", name="late.visible")
    def late_visible() -> str:
        return "ok"

    @app.get("/late-hidden", name="late.hidden", include_in_schema=False)
    def late_hidden() -> str:
        return "hidden"

    @app.get("/late-opt-hidden", opt={"exclude_from_schema": True})
    def late_opt_hidden() -> str:
        return "hidden"

    plugin_spec = app.plugins.get(OpenAPIPlugin).builder.build()
    from_app_spec = OpenAPISpecBuilder.from_app(app).build()

    for spec in (plugin_spec, from_app_spec):
        paths = spec["paths"]
        assert set(paths.keys()) == {"/public", "/fallback", "/late-visible"}
        assert paths["/public"]["get"]["operationId"] == "public.list"
        assert paths["/fallback"]["get"]["operationId"] == "fallback_handler"
        assert paths["/late-visible"]["get"]["operationId"] == "late.visible"


class _ChatInbound(msgspec.Struct, frozen=True, gc=False):
    text: str
    sender: str


class _ChatOutbound(msgspec.Struct, frozen=True, gc=False):
    message_id: int
    text: str


def test_asyncapi_3_0_servers_operations_bindings_params_and_handler_schemas() -> None:
    """AsyncAPISpecBuilder and AsyncAPIPlugin emit servers, operations, protocol bindings, params, and schemas."""
    builder = AsyncAPISpecBuilder(AsyncAPIConfig(title="Chat Realtime", version="2.0.0"))
    builder.add_server(
        "production",
        AsyncServerDef(
            host="realtime.example.com:443",
            protocol="wss",
            pathname="/v2",
            description="Production WebSocket gateway",
            protocol_version="13",
        ),
    )
    builder.add_channel(
        "chat_room",
        AsyncChannelDef(
            address="/ws/rooms/{room_id:int}",
            protocol="ws",
            description="Room messaging channel",
            receive_schema={"type": "object", "properties": {"text": {"type": "string"}}},
            send_schema={"type": "object", "properties": {"id": {"type": "integer"}}},
        ),
    )
    builder.add_operation(
        "publish_chat",
        AsyncOperationDef(
            action="send",
            channel="chat_room",
            summary="Broadcast room message",
            messages=("send",),
        ),
    )
    doc = builder.build()

    assert doc["servers"]["production"] == {
        "host": "realtime.example.com:443",
        "protocol": "wss",
        "pathname": "/v2",
        "description": "Production WebSocket gateway",
        "protocolVersion": "13",
    }
    room_ch = doc["channels"]["chat_room"]
    assert room_ch["address"] == "/ws/rooms/{room_id}"
    assert room_ch["bindings"] == {"ws": {}}
    assert room_ch["parameters"]["room_id"]["schema"] == {"type": "integer"}
    assert "receive" in room_ch["messages"]
    assert "send" in room_ch["messages"]
    assert doc["operations"]["publish_chat"] == {
        "action": "send",
        "channel": {"$ref": "#/channels/chat_room"},
        "summary": "Broadcast room message",
        "messages": [{"$ref": "#/channels/chat_room/messages/send"}],
    }
    assert "send_chat_room" not in doc["operations"]
    assert doc["operations"]["receive_chat_room"] == {
        "action": "receive",
        "channel": {"$ref": "#/channels/chat_room"},
        "messages": [{"$ref": "#/channels/chat_room/messages/receive"}],
    }

    plugin = AsyncAPIPlugin(
        AsyncAPIConfig(title="Discovered Realtime"),
        servers={"local": AsyncServerDef(host="127.0.0.1:8000", protocol="ws")},
    )

    def ws_room_handler(room_id: int, payload: _ChatInbound) -> _ChatOutbound:
        """Bi-directional room socket."""
        _ = room_id
        return _ChatOutbound(message_id=1, text=payload.text)

    async def sse_feed_handler(topic: str) -> AsyncIterator[_ChatOutbound]:
        """Server-sent event stream for a topic."""
        yield _ChatOutbound(message_id=1, text=topic)

    app = Vertebra(
        route_handlers=[
            Route(method="WS", path="/ws/rooms/{room_id:int}", handler=ws_room_handler),
            Route(method="GET", path="/sse/{topic}", handler=sse_feed_handler, tags=("sse",)),
        ],
        plugins=[plugin],
    )
    _ = app
    plugin_doc = plugin.builder.build()

    assert "local" in plugin_doc["servers"]
    ws_ch = plugin_doc["channels"]["ws_rooms_room_id"]
    assert ws_ch["address"] == "/ws/rooms/{room_id}"
    assert ws_ch["bindings"] == {"ws": {}}
    assert ws_ch["parameters"]["room_id"]["schema"] == {"type": "integer"}
    assert "text" in ws_ch["messages"]["receive"]["payload"]["properties"]
    assert "message_id" in ws_ch["messages"]["send"]["payload"]["properties"]
    assert "receive_ws_rooms_room_id" in plugin_doc["operations"]
    assert "send_ws_rooms_room_id" in plugin_doc["operations"]

    sse_ch = plugin_doc["channels"]["sse_topic"]
    assert sse_ch["address"] == "/sse/{topic}"
    assert sse_ch["bindings"] == {"http": {}}
    assert sse_ch["parameters"]["topic"]["schema"] == {"type": "string"}
    assert "message_id" in sse_ch["messages"]["send"]["payload"]["properties"]
    assert "send_sse_topic" in plugin_doc["operations"]
    assert "receive_sse_topic" not in plugin_doc["operations"]


class _RoomInbound(msgspec.Struct):
    """Client-to-server room message."""

    body: str


class _RoomOutbound(msgspec.Struct):
    """Server-to-client room message."""

    sequence: int


class _RoomService:
    """Dependency that must never appear as a message payload."""

    label: str = "rooms"


def _asyncapi_doc(*route_handlers: Any) -> dict[str, Any]:
    plugin = AsyncAPIPlugin(AsyncAPIConfig(title="Native Sockets"))
    Vertebra(route_handlers=list(route_handlers), plugins=[plugin])
    return plugin.builder.build()


def test_asyncapi_documents_native_route_with_message_types() -> None:
    """A native WebSocket route's receives and sends options become its message schemas."""

    @websocket("/rooms/{room_id:int}", receives=_RoomInbound, sends=_RoomOutbound)
    async def room(socket: WebSocket, room_id: int, service: TypeDependency[_RoomService]) -> None:
        """Room socket."""
        await socket.accept()

    channel = _asyncapi_doc(room)["channels"]["rooms_room_id"]

    assert channel["address"] == "/rooms/{room_id}"
    assert channel["parameters"]["room_id"]["schema"] == {"type": "integer"}
    assert set(channel["messages"]["receive"]["payload"]["properties"]) == {"body"}
    assert set(channel["messages"]["send"]["payload"]["properties"]) == {"sequence"}


def test_asyncapi_native_route_without_types_has_no_dependency_payload() -> None:
    """Without message types, the connection, connect authorization, and dependencies are not payloads."""

    @websocket("/feed")
    async def feed(
        socket: WebSocket,
        auth: WebSocketConnectAuthorization,
        service: TypeDependency[_RoomService],
    ) -> None:
        await socket.accept()

    messages = _asyncapi_doc(feed)["channels"]["feed"]["messages"]

    assert messages == {"default": {"payload": {"type": "object"}}}


def test_asyncapi_skips_excluded_websocket_route() -> None:
    """A WebSocket route excluded from the schema gets no channel."""

    @websocket("/hidden", include_in_schema=False)
    async def hidden(socket: WebSocket) -> None:
        await socket.accept()

    assert "hidden" not in _asyncapi_doc(hidden)["channels"]


def test_asyncapi_keeps_schema_hidden_sse_and_declared_websocket_routes() -> None:
    """Only native WebSocket routes drop out of AsyncAPI with include_in_schema=False."""

    @get("/events", tags=("sse",), include_in_schema=False)
    def events() -> str:
        return "data: ok\\n\\n"

    def declared(data: dict[str, Any]) -> dict[str, Any]:
        return data

    channels = _asyncapi_doc(events, Route(method="WS", path="/ws/raw", handler=declared, include_in_schema=False))[
        "channels"
    ]

    assert channels["events"]["address"] == "/events"
    assert channels["ws_raw"]["address"] == "/ws/raw"


def test_openapi_omits_websocket_routes() -> None:
    """OpenAPI documents HTTP routes and leaves WebSocket routes to AsyncAPI."""

    @websocket("/rooms")
    async def rooms(socket: WebSocket) -> None:
        await socket.accept()

    @get("/ping")
    def ping() -> str:
        return "pong"

    app = Vertebra(route_handlers=[rooms, ping], openapi_config=OpenAPIConfig(title="API"))
    spec = app._handlers[_make_handler_id("GET", "/openapi.json")]()

    assert "/ping" in spec["paths"]
    assert "/rooms" not in spec["paths"]


class _NestedAddress(msgspec.Struct, frozen=True, gc=False):
    """Nested struct shared across batched OpenAPI routes."""

    city: str
    postal_code: str


class _OrderCreate(msgspec.Struct, frozen=True, gc=False):
    """Request payload embedding a nested address struct."""

    item: ItemPayload
    shipping: _NestedAddress


class _OrderSummary(msgspec.Struct, frozen=True, gc=False):
    """Response payload embedding nested structs."""

    order_id: int
    item: ItemResponse
    shipping: _NestedAddress


def test_openapi_from_app_batches_schema_components_with_custom_plugin_priority(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """OpenAPISpecBuilder.from_app batches non-plugin schemas in one call while honoring OpenAPISchemaPlugin."""

    @get("/plugin-opaque")
    def get_opaque() -> CustomOpaqueId:
        return CustomOpaqueId()

    @post("/plugin-opaque")
    def create_opaque(payload: CustomOpaqueId) -> _OrderSummary:
        _ = payload
        return _OrderSummary(
            order_id=1,
            item=ItemResponse(id=1, name="a"),
            shipping=_NestedAddress(city="NYC", postal_code="10001"),
        )

    @post("/orders")
    def create_order(payload: _OrderCreate) -> _OrderSummary:
        return _OrderSummary(
            order_id=1,
            item=ItemResponse(id=1, name=payload.item.name),
            shipping=payload.shipping,
        )

    @get("/orders/{order_id:int}")
    def get_order(order_id: int) -> _OrderSummary:
        return _OrderSummary(
            order_id=order_id,
            item=ItemResponse(id=order_id, name="a"),
            shipping=_NestedAddress(city="NYC", postal_code="10001"),
        )

    cfg = OpenAPIConfig(title="Plugin Batch API")
    app = Vertebra(
        route_handlers=[get_opaque, create_opaque, create_order, get_order],
        plugins=[CustomSchemaPlugin()],
        openapi_config=cfg,
    )

    recorded_batches: list[tuple[Any, ...]] = []

    def spy_schema_components(
        types: Any,
        *,
        schema_hook: Any = None,
        ref_template: str = "#/$defs/{name}",
    ) -> tuple[tuple[dict[str, Any], ...], dict[str, Any]]:
        batch = tuple(types)
        recorded_batches.append(batch)
        return schema_components(batch, schema_hook=schema_hook, ref_template=ref_template)

    monkeypatch.setattr(openapi_module, "schema_components", spy_schema_components)

    from_app_spec = OpenAPISpecBuilder.from_app(app, config=cfg).build()
    plugin_spec = app.plugins.get(OpenAPIPlugin).builder.build()

    assert len(recorded_batches) == 1
    assert CustomOpaqueId not in recorded_batches[0]
    assert _OrderCreate in recorded_batches[0]
    assert _OrderSummary in recorded_batches[0]
    assert from_app_spec == plugin_spec

    expected_custom = {"type": "string", "format": "custom-opaque-id", "x-custom": True}
    assert (
        from_app_spec["paths"]["/plugin-opaque"]["get"]["responses"]["200"]["content"]["application/json"]["schema"]
        == expected_custom
    )
    assert (
        from_app_spec["paths"]["/plugin-opaque"]["post"]["requestBody"]["content"]["application/json"]["schema"]
        == expected_custom
    )
    assert "_NestedAddress" in from_app_spec["components"]["schemas"]
    assert "_OrderCreate" in from_app_spec["components"]["schemas"]
    assert "_OrderSummary" in from_app_spec["components"]["schemas"]


@dataclasses.dataclass
class _StdlibRecord:
    """Plain standard-library dataclass that must not be treated as a Pydantic schema type."""

    label: str


def test_openapi_pydantic_zero_eager_import_in_fresh_interpreter() -> None:
    """Importing _openapi_pydantic and inspecting non-Pydantic types does not import pydantic."""
    probe = "import dataclasses\nimport sys\nimport msgspec\nfrom vertebra.framework._openapi_pydantic import is_pydantic_schema_type\nclass S(msgspec.Struct):\n    x: int\n@dataclasses.dataclass\nclass D:\n    x: int\nassert not is_pydantic_schema_type(S)\nassert not is_pydantic_schema_type(D)\nassert not is_pydantic_schema_type(int)\nassert not is_pydantic_schema_type(list[str])\nassert 'pydantic' not in sys.modules"
    proc = subprocess.run(
        [sys.executable, "-c", probe],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr


@pytest.mark.parametrize(
    ("case_kind", "expected"),
    [
        ("base_model", True),
        ("pydantic_dataclass", True),
        ("custom_core_schema", True),
        ("list_model", True),
        ("dict_model", True),
        ("tuple_model", True),
        ("set_model", True),
        ("sequence_model", True),
        ("mapping_model", True),
        ("union_model", True),
        ("annotated_unhashable", True),
        ("type_alias_model", True),
        ("generic_model", True),
        ("msgspec_struct", False),
        ("stdlib_dataclass", False),
        ("builtin_int", False),
        ("list_str", False),
        ("dict_str_int", False),
        ("typing_any", False),
        ("none_type", False),
    ],
)
def test_openapi_pydantic_is_pydantic_schema_type(case_kind: str, expected: bool) -> None:
    """Detect BaseModel, pydantic dataclass, custom core schema, wrappers, and reject non-Pydantic types."""
    pytest.importorskip("pydantic")
    import pydantic

    from vertebra.framework._openapi_pydantic import is_pydantic_schema_type

    class UserModel(pydantic.BaseModel):
        name: str

    @pydantic.dataclasses.dataclass
    class UserDC:
        name: str

    class CustomCoreType:
        @classmethod
        def __get_pydantic_core_schema__(cls, source: Any, handler: Any) -> Any:
            _ = source
            return handler(str)

    class GenericBox[T](pydantic.BaseModel):
        item: T

    type UserAlias = UserModel

    annotations: dict[str, Any] = {
        "base_model": UserModel,
        "pydantic_dataclass": UserDC,
        "custom_core_schema": CustomCoreType,
        "list_model": list[UserModel],
        "dict_model": dict[str, UserModel],
        "tuple_model": tuple[UserModel, ...],
        "set_model": set[UserModel],
        "sequence_model": Sequence[UserModel],
        "mapping_model": Mapping[str, UserModel],
        "union_model": UserModel | None,
        "annotated_unhashable": Annotated[UserModel, {"meta": "unhashable"}],
        "type_alias_model": UserAlias,
        "generic_model": GenericBox[UserModel],
        "msgspec_struct": ItemPayload,
        "stdlib_dataclass": _StdlibRecord,
        "builtin_int": int,
        "list_str": list[str],
        "dict_str_int": dict[str, int],
        "typing_any": Any,
        "none_type": type(None),
    }

    assert is_pydantic_schema_type(annotations[case_kind]) is expected


def test_openapi_pydantic_build_json_schemas_identical_and_diverging_modes() -> None:
    """Emit unsuffixed components for plain models and -Input/-Output splits for diverging modes."""
    pytest.importorskip("pydantic")
    import pydantic

    from vertebra.framework._openapi_pydantic import build_pydantic_json_schemas

    assert build_pydantic_json_schemas(()) == ({}, {})

    class PlainUser(pydantic.BaseModel):
        name: str

    class DivergingUser(pydantic.BaseModel):
        secret: str = pydantic.Field(exclude=True)
        name: str

        @pydantic.computed_field
        def display_name(self) -> str:
            return self.name.upper()

    keyed, defs = build_pydantic_json_schemas(
        [
            ("plain_in", "validation", PlainUser),
            ("plain_out", "serialization", PlainUser),
            ("div_in", "validation", DivergingUser),
            ("div_out", "serialization", DivergingUser),
        ]
    )

    assert keyed["plain_in"] == {"$ref": "#/components/schemas/PlainUser"}
    assert keyed["plain_out"] == {"$ref": "#/components/schemas/PlainUser"}
    assert "PlainUser" in defs
    assert "PlainUser-Input" not in defs
    assert "PlainUser-Output" not in defs

    assert keyed["div_in"] == {"$ref": "#/components/schemas/DivergingUser-Input"}
    assert keyed["div_out"] == {"$ref": "#/components/schemas/DivergingUser-Output"}
    assert "DivergingUser-Input" in defs
    assert "DivergingUser-Output" in defs
    assert "secret" in defs["DivergingUser-Input"]["properties"]
    assert "display_name" not in defs["DivergingUser-Input"]["properties"]
    assert "secret" not in defs["DivergingUser-Output"]["properties"]
    assert "display_name" in defs["DivergingUser-Output"]["properties"]


def test_openapi_pydantic_build_json_schemas_dataclass_and_custom_core_schema() -> None:
    """Generate component schemas for pydantic dataclasses, compound generics, and custom core-schema types."""
    pytest.importorskip("pydantic")
    import pydantic

    from vertebra.framework._openapi_pydantic import build_pydantic_json_schemas

    @pydantic.dataclasses.dataclass
    class MetricDC:
        name: str
        count: int

    class OpaqueToken:
        @classmethod
        def __get_pydantic_core_schema__(cls, source: Any, handler: Any) -> Any:
            _ = source
            return handler(str)

    keyed, defs = build_pydantic_json_schemas(
        [
            ("dc_single", "validation", MetricDC),
            ("dc_list", "serialization", list[MetricDC]),
            ("opaque", "validation", OpaqueToken),
            ("annotated_dc", "validation", Annotated[MetricDC, {"tag": "v1"}]),
        ]
    )

    assert keyed["dc_single"] == {"$ref": "#/components/schemas/MetricDC"}
    assert keyed["dc_list"] == {"type": "array", "items": {"$ref": "#/components/schemas/MetricDC"}}
    assert keyed["opaque"] == {"type": "string"}
    assert keyed["annotated_dc"] == {"$ref": "#/components/schemas/MetricDC"}
    assert "MetricDC" in defs
    assert set(defs["MetricDC"]["properties"]) == {"name", "count"}


def test_openapi_pydantic_rebuild_and_build_forward_references() -> None:
    """Auto-rebuild incomplete forward-referenced and self-referential models and dataclasses."""
    pytest.importorskip("pydantic")
    import pydantic

    from vertebra.framework._openapi_pydantic import build_pydantic_json_schemas, rebuild_pydantic_types

    class DeferredTree(pydantic.BaseModel):
        model_config = pydantic.ConfigDict(defer_build=True)
        label: str
        children: list["DeferredTree"] = []

    class ForwardLeaf(pydantic.BaseModel):
        value: int

    class ForwardHolder(pydantic.BaseModel):
        model_config = pydantic.ConfigDict(defer_build=True)
        leaf: "ForwardLeaf"

    @pydantic.dataclasses.dataclass(config=pydantic.ConfigDict(defer_build=True))
    class DeferredDC:
        title: str

    assert getattr(DeferredTree, "__pydantic_complete__", None) is False
    assert getattr(ForwardHolder, "__pydantic_complete__", None) is False
    assert getattr(DeferredDC, "__pydantic_complete__", None) is False

    rebuild_pydantic_types(list[ForwardHolder])
    assert getattr(ForwardHolder, "__pydantic_complete__", None) is True

    keyed, defs = build_pydantic_json_schemas(
        [
            ("tree", "serialization", DeferredTree),
            ("holder", "validation", ForwardHolder),
            ("dc", "validation", DeferredDC),
        ]
    )

    assert getattr(DeferredTree, "__pydantic_complete__", None) is True
    assert getattr(DeferredDC, "__pydantic_complete__", None) is True
    assert keyed["tree"] == {"$ref": "#/components/schemas/DeferredTree"}
    assert defs["DeferredTree"]["properties"]["children"]["items"] == {"$ref": "#/components/schemas/DeferredTree"}
    assert keyed["holder"] == {"$ref": "#/components/schemas/ForwardHolder"}
    assert "ForwardLeaf" in defs
    assert keyed["dc"] == {"$ref": "#/components/schemas/DeferredDC"}


def test_openapi_pydantic_mixed_batch_fallback_and_shared_cache() -> None:
    """Skip unrepresentable types in a mixed batch while preserving valid schemas and shared TypeAdapter cache."""
    pytest.importorskip("pydantic")
    pytest.importorskip("pydantic_core")
    import pydantic
    import pydantic_core

    from vertebra.framework._openapi_pydantic import build_pydantic_json_schemas
    from vertebra.utils.serializers import pydantic as serializers_pydantic

    class ValidInput(pydantic.BaseModel):
        secret: str = pydantic.Field(exclude=True)
        name: str

        @pydantic.computed_field
        def slug(self) -> str:
            return self.name.lower()

    class UnbuildableOpaque:
        pass

    class InvalidJsonSchemaType:
        @classmethod
        def __get_pydantic_core_schema__(cls, source: Any, handler: Any) -> Any:
            _ = (source, handler)
            return pydantic_core.core_schema.any_schema()

        @classmethod
        def __get_pydantic_json_schema__(cls, core_schema_obj: Any, handler: Any) -> Any:
            _ = (core_schema_obj, handler)
            raise pydantic.PydanticInvalidForJsonSchema("unsupported json schema")

    keyed, defs = build_pydantic_json_schemas(
        [
            ("valid_in", "validation", ValidInput),
            ("valid_out", "serialization", ValidInput),
            ("opaque", "validation", UnbuildableOpaque),
            ("bad_json", "validation", InvalidJsonSchemaType),
        ]
    )

    assert "opaque" not in keyed
    assert "bad_json" not in keyed
    assert keyed["valid_in"] == {"$ref": "#/components/schemas/ValidInput-Input"}
    assert keyed["valid_out"] == {"$ref": "#/components/schemas/ValidInput-Output"}
    assert "ValidInput-Input" in defs
    assert "ValidInput-Output" in defs
    assert ValidInput in serializers_pydantic._TYPE_ADAPTER_CACHE


class ErrorDetail(msgspec.Struct, frozen=True):
    """Error payload struct used in additional Route.responses."""

    code: str
    message: str


def test_openapi_route_responses_and_response_spec_export() -> None:
    """ResponseSpec re-export and Route.responses emit OpenAPI responses for codes, ranges, defaults, and overrides."""
    from vertebra.framework.routing.router import ResponseSpec as RouterResponseSpec

    assert ResponseSpec is RouterResponseSpec
    assert "ResponseSpec" in openapi_module.__all__

    @post(
        "/orders",
        status_code=201,
        media_type="application/vnd.orders+json",
        responses={
            201: ResponseSpec(
                description="Order created",
                headers={"Location": {"schema": {"type": "string"}, "description": "Resource URL"}},
                examples=({"id": 7, "name": "order-7"},),
            ),
            "404": ResponseSpec(
                data_container=ErrorDetail,
                description="Missing order",
                media_type="application/problem+json",
                examples={"not_found": {"value": {"code": "not_found", "message": "Missing"}}},
                headers={"X-Request-Id": "Correlation identifier"},
            ),
            "4XX": ResponseSpec(
                data_container=ErrorDetail,
                description="Client error",
            ),
            "default": ResponseSpec(
                description="Unexpected failure",
            ),
        },
    )
    def create_order(payload: ItemPayload) -> ItemResponse:
        return ItemResponse(id=1, name=payload.name)

    app = Vertebra(route_handlers=[create_order], openapi_config=OpenAPIConfig(title="Responses API"))
    for spec in (
        app.plugins.get(OpenAPIPlugin).builder.build(),
        OpenAPISpecBuilder.from_app(app).build(),
    ):
        responses = spec["paths"]["/orders"]["post"]["responses"]
        assert set(responses) == {"201", "404", "4XX", "default"}
        assert responses["201"]["description"] == "Order created"
        assert responses["201"]["headers"] == {
            "Location": {"schema": {"type": "string"}, "description": "Resource URL"}
        }
        assert responses["201"]["content"]["application/vnd.orders+json"]["schema"] == {
            "$ref": "#/components/schemas/ItemResponse"
        }
        assert responses["201"]["content"]["application/vnd.orders+json"]["example"] == {"id": 7, "name": "order-7"}

        assert responses["404"]["description"] == "Missing order"
        assert responses["404"]["headers"] == {"X-Request-Id": {"description": "Correlation identifier"}}
        assert responses["404"]["content"]["application/problem+json"] == {
            "schema": {"$ref": "#/components/schemas/ErrorDetail"},
            "examples": {"not_found": {"value": {"code": "not_found", "message": "Missing"}}},
        }
        assert responses["4XX"]["content"]["application/vnd.orders+json"]["schema"] == {
            "$ref": "#/components/schemas/ErrorDetail"
        }
        assert responses["default"] == {"description": "Unexpected failure"}
        assert "ErrorDetail" in spec["components"]["schemas"]


def test_openapi_config_servers_root_path_and_docs_prefixing() -> None:
    """OpenAPIConfig normalizes servers and root_path, emits servers, and prefixes docs schema URLs."""
    import gc

    cfg_str = OpenAPIConfig(servers=["https://api.example.com"], root_path="/api/v1/")
    assert gc.is_tracked(cfg_str) is True
    assert cfg_str.servers == ({"url": "https://api.example.com"},)
    assert cfg_str.root_path == "/api/v1"

    cfg_root_only = OpenAPIConfig(
        root_path="/api/v1/",
        enabled_docs=("scalar", "swagger", "redoc", "elements", "rapidoc", "asyncapi"),
    )
    assert OpenAPIConfig(root_path="/").root_path == ""

    doc_root_only = OpenAPISpecBuilder(cfg_root_only).build()
    assert doc_root_only["servers"] == [{"url": "/api/v1"}]

    cfg_both = OpenAPIConfig(
        servers=[{"url": "https://prod.example.com", "description": "Prod"}],
        root_path="/api/v1",
    )
    doc_both = OpenAPISpecBuilder(cfg_both).build()
    assert doc_both["servers"] == [{"url": "https://prod.example.com", "description": "Prod"}]

    docs_routes = cfg_root_only.render_docs_routes()
    assert "/api/v1/openapi.json" in docs_routes["/docs"]
    assert "/api/v1/openapi.json" in docs_routes["/swagger"]
    assert "/api/v1/openapi.json" in docs_routes["/redoc"]
    assert "/api/v1/openapi.json" in docs_routes["/elements"]
    assert "/api/v1/openapi.json" in docs_routes["/rapidoc"]
    assert "/api/v1/asyncapi.json" in docs_routes["/asyncapi"]

    external_cfg = OpenAPIConfig(root_path="/api/v1", schema_path="https://cdn.example.com/openapi.json")
    assert "https://cdn.example.com/openapi.json" in external_cfg.render_docs_routes()["/docs"]


@pytest.mark.parametrize(
    "bad_servers",
    [
        "https://api.example.com",
        [""],
        ["   "],
        [{"description": "Missing url"}],
        [{"url": ""}],
        [123],
    ],
)
def test_openapi_config_servers_validation_errors(bad_servers: Any) -> None:
    """Invalid OpenAPIConfig.servers values raise ValueError."""
    with pytest.raises(ValueError):
        OpenAPIConfig(servers=bad_servers)


def test_openapi_end_to_end_pydantic_models_dataclasses_forward_refs_and_idempotency(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Vertebra OpenAPI builds Pydantic -Input/-Output schemas, dataclasses, forward refs, custom types, and allOf."""
    pytest.importorskip("pydantic")
    import pydantic

    class AccountModel(pydantic.BaseModel):
        password: str = pydantic.Field(exclude=True)
        username: str

        @pydantic.computed_field
        def handle(self) -> str:
            return f"@{self.username}"

    @pydantic.dataclasses.dataclass
    class MetricPayload:
        label: str
        value: int

    class TreeNode(pydantic.BaseModel):
        model_config = pydantic.ConfigDict(defer_build=True)
        name: str
        children: list["TreeNode"] = []

    class CustomToken:
        @classmethod
        def __get_pydantic_core_schema__(cls, source: Any, handler: Any) -> Any:
            _ = source
            return handler(str)

    @post("/accounts")
    def create_account(payload: Annotated[AccountModel, BodyKwarg(title="Account Request")]) -> AccountModel:
        return payload

    @post("/metrics")
    def record_metric(payload: MetricPayload) -> MetricPayload:
        return payload

    @get("/tree")
    def get_tree() -> TreeNode:
        return TreeNode(name="root")

    @post("/token")
    def submit_token(
        body_tok: CustomToken,
        query_tok: Annotated[
            CustomToken,
            QueryParameter(description="Token filter", default="test-token-placeholder"),
        ],
    ) -> str:
        _ = (body_tok, query_tok)
        return "ok"

    cfg = OpenAPIConfig(title="Pydantic E2E API")
    app = Vertebra(
        route_handlers=[create_account, record_metric, get_tree, submit_token],
        openapi_config=cfg,
    )

    from vertebra.framework._openapi_pydantic import build_pydantic_json_schemas as real_build_pydantic

    plugin_spec = app.plugins.get(OpenAPIPlugin).builder.build()
    from_app_builder = OpenAPISpecBuilder.from_app(app, config=cfg)
    call_count = 0

    def spy_build_pydantic(entries: Any, *, ref_template: str = "#/components/schemas/{model}") -> Any:
        nonlocal call_count
        call_count += 1
        return real_build_pydantic(entries, ref_template=ref_template)

    monkeypatch.setattr(openapi_module, "build_pydantic_json_schemas", spy_build_pydantic)

    spec_first = from_app_builder.build()
    spec_second = from_app_builder.build()
    assert call_count == 1
    assert spec_first == spec_second
    assert plugin_spec == spec_first

    schemas = spec_first["components"]["schemas"]
    assert "AccountModel-Input" in schemas
    assert "AccountModel-Output" in schemas
    assert "password" in schemas["AccountModel-Input"]["properties"]
    assert "handle" not in schemas["AccountModel-Input"]["properties"]
    assert "password" not in schemas["AccountModel-Output"]["properties"]
    assert "handle" in schemas["AccountModel-Output"]["properties"]
    assert "MetricPayload" in schemas
    assert "TreeNode" in schemas

    account_op = spec_first["paths"]["/accounts"]["post"]
    assert account_op["requestBody"]["content"]["application/json"]["schema"] == {
        "allOf": [{"$ref": "#/components/schemas/AccountModel-Input"}],
        "title": "Account Request",
    }
    assert account_op["responses"]["200"]["content"]["application/json"]["schema"] == {
        "$ref": "#/components/schemas/AccountModel-Output"
    }

    token_op = spec_first["paths"]["/token"]["post"]
    assert token_op["requestBody"]["content"]["application/json"]["schema"] == {"type": "string"}
    assert token_op["parameters"][0]["schema"] == {"type": "string", "default": "test-token-placeholder"}

    def _late_handler() -> AccountModel:
        return AccountModel(password="test-token-placeholder", username="late")

    from_app_builder.add_route(Route(method="GET", path="/late-pydantic", handler=_late_handler))
    spec_third = from_app_builder.build()
    assert call_count == 2
    assert "/late-pydantic" in spec_third["paths"]


@pytest.mark.parametrize(
    ("openapi_version", "expect_query"),
    [
        ("3.1.0", False),
        ("3.2.0", True),
    ],
)
def test_openapi_query_method_version_gating(openapi_version: str, expect_query: bool) -> None:
    """HTTP QUERY routes are skipped in OpenAPI 3.1 and emitted under paths[path]['query'] in OpenAPI 3.2."""

    @http_query("/search")
    def search_items(payload: ItemPayload) -> list[ItemResponse]:
        return [ItemResponse(id=1, name=payload.name)]

    @get("/health")
    def health() -> str:
        return "ok"

    cfg = OpenAPIConfig(title="Query API", openapi_version=openapi_version)
    app = Vertebra(route_handlers=[search_items, health], openapi_config=cfg)

    for spec in (
        app.plugins.get(OpenAPIPlugin).builder.build(),
        OpenAPISpecBuilder.from_app(app, config=cfg).build(),
    ):
        assert "/health" in spec["paths"]
        if expect_query:
            assert "query" in spec["paths"]["/search"]
            query_op = spec["paths"]["/search"]["query"]
            assert query_op["requestBody"]["content"]["application/json"]["schema"] == {
                "$ref": "#/components/schemas/ItemPayload"
            }
        else:
            assert "/search" not in spec["paths"]


def test_asyncapi_plugin_detects_sse_media_type_and_escapes_refs_with_reply() -> None:
    """AsyncAPIPlugin detects SSE routes via media_type or ServerSentEvent and emits RFC 6901 refs with reply."""

    class ServerSentEvent:
        pass

    class EventSourceResponse:
        pass

    @get("/sse-media", media_type="text/event-stream; charset=utf-8")
    def sse_media() -> str:
        return "data: hi\n\n"

    @get("/sse-type")
    def sse_type() -> ServerSentEvent:
        return ServerSentEvent()

    @get("/sse-esr")
    def sse_esr() -> EventSourceResponse:
        return EventSourceResponse()

    plugin = AsyncAPIPlugin(
        channels={
            "events/v1~beta": AsyncChannelDef(
                address="/events/v1",
                protocol="sse",
                send_schema={"type": "string"},
            )
        },
        operations={
            "ask": AsyncOperationDef(
                action="send",
                channel="events/v1~beta",
                messages=("msg/1 ~a",),
                reply={"channel": {"$ref": "#/channels/events~1v1~0beta"}},
            )
        },
    )
    Vertebra(route_handlers=[sse_media, sse_type, sse_esr], plugins=[plugin])
    doc = plugin.builder.build()
    assert doc["asyncapi"] == "3.1.0"
    assert doc["channels"]["sse-media"]["bindings"] == {"http": {}}
    assert doc["channels"]["sse-type"]["bindings"] == {"http": {}}
    assert doc["channels"]["sse-esr"]["bindings"] == {"http": {}}
    ask_op = doc["operations"]["ask"]
    assert ask_op["channel"]["$ref"] == "#/channels/events~1v1~0beta"
    assert ask_op["messages"][0]["$ref"] == "#/channels/events~1v1~0beta/messages/msg~11%20~0a"
    assert ask_op["reply"] == {"channel": {"$ref": "#/channels/events~1v1~0beta"}}
