"""Unit tests for vertebra.build.codegen (Valibot, Zod, OpenAPI 3.1.0, Protobuf v3, @procedure, Litestar v2/v3 markers)."""

import copy
import decimal
import threading
from collections.abc import AsyncGenerator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Annotated, Any, cast

import msgspec
import pytest

from vertebra import Vertebra, get
from vertebra.build.codegen import (
    AsyncAPIGenerator,
    Body,
    CodegenConfig,
    CodegenPlugin,
    FromCookie,
    FromHeader,
    FromPath,
    FromQuery,
    InertiaPageMetadata,
    JSONBody,
    MsgPackBody,
    MultipartBody,
    NamedDependency,
    OpenAPIGenerator,
    ParameterKwarg,
    ProcedureClientGenerator,
    ProcedureInfo,
    ProcedureRegistry,
    ProtobufGenerator,
    QueryParameter,
    RouteMetadata,
    SkipValidation,
    TypeExtractor,
    URLEncodedBody,
    ValibotGenerator,
    ZodGenerator,
    extract_inertia_pages,
    extract_ws_server_url,
    generate_inertia_pages_json,
    normalize_asyncapi_document,
    procedure,
    render_channels_ts,
    render_inertia_dts,
    render_page_props_ts,
)
from vertebra.build.codegen._ir import AnnotatedType, ArrayType, NamedTypeRef, ObjectType, PrimitiveType, UnknownType
from vertebra.build.codegen._json_schema import json_schema_to_type_node
from vertebra.build.codegen.metadata import RouteCollector
from vertebra.framework.asyncapi import AsyncAPIConfig, AsyncAPIPlugin, AsyncServerDef
from vertebra.framework.exceptions import RouteNameCollisionError
from vertebra.framework.frontend.inertia import InertiaConfig, InertiaPlugin, InertiaTypeGenConfig
from vertebra.framework.params import BodyKwarg
from vertebra.framework.plugins import InitPlugin
from vertebra.framework.routing.router import Route
from vertebra.framework.security import CsrfConfig, SecurityConfig, SecurityPlugin
from vertebra.utils.serializers import decode_json


class CreateOrderInput(msgspec.Struct, gc=False):
    """Order creation payload."""

    sku: str
    quantity: int
    notes: str | None = None


class OrderRecord(msgspec.Struct, gc=False):
    """Order response payload."""

    order_id: str
    sku: str
    quantity: int
    shipped: bool = False


class InternalService:
    """Dummy injected service dependency."""

    __slots__ = ()


class HeaderParameter:
    """Simulated Litestar v3 HeaderParameter metadata object with wire name alias and constraints."""

    __slots__ = ("min_length", "name")

    def __init__(self, *, name: str, min_length: int) -> None:
        self.name = name
        self.min_length = min_length


def _build_sample_route() -> RouteMetadata:
    extractor = TypeExtractor()

    async def create_order_handler(
        tenant_id: FromPath[str],
        page: Annotated[int, FromQuery[int], QueryParameter("page", ge=1, le=500)],
        trace_token: FromHeader[str],
        session_key: FromCookie[str],
        payload: JSONBody[CreateOrderInput],
        raw_audit: SkipValidation[str],
        hidden_token: Annotated[str, ParameterKwarg(include_in_schema=False)],
        db_service: NamedDependency[InternalService],
    ) -> OrderRecord:
        _ = (tenant_id, page, trace_token, session_key, payload, raw_audit, hidden_token, db_service)
        return OrderRecord(order_id="ord-1", sku="sku-1", quantity=1)

    params, return_type = extractor.extract(create_order_handler)
    return RouteMetadata(
        operation_id="post.tenants.by_tenant_id.orders",
        handler_fn=create_order_handler,
        source_file=Path("orders.py"),
        params=params,
        return_type=return_type,
        path="/tenants/{tenant_id:str}/orders",
        method="POST",
        handler_name="create_order_handler",
    )


def _build_msgpack_route() -> RouteMetadata:
    extractor = TypeExtractor()

    async def ingest_binary_handler(
        batch: MsgPackBody[CreateOrderInput],
        legacy_filter: Annotated[str, QueryParameter("filter", min_length=2, max_length=32, pattern="^[a-z]+$")],
        legacy_body_fallback: Annotated[str, ParameterKwarg(include_in_schema=False)] = "",
    ) -> OrderRecord:
        _ = (batch, legacy_filter, legacy_body_fallback)
        return OrderRecord(order_id="ord-2", sku="sku-2", quantity=2)

    params, return_type = extractor.extract(ingest_binary_handler)
    return RouteMetadata(
        operation_id="post.ingest",
        handler_fn=ingest_binary_handler,
        source_file=Path("orders.py"),
        params=params,
        return_type=return_type,
        path="/ingest",
        method="POST",
        handler_name="ingest_binary_handler",
    )


def test_valibot_and_zod_generators_respect_litestar_v2_and_v3_markers() -> None:
    """Verify ValibotGenerator and ZodGenerator emit constraints and exclude NamedDependency and hidden params."""
    routes = [_build_sample_route(), _build_msgpack_route()]

    valibot_code = ValibotGenerator().generate(routes)
    assert "import * as v from 'valibot';" in valibot_code
    assert "export const CreateOrderInputSchema = v.object({" in valibot_code
    assert "export type CreateOrderInput = v.InferOutput<typeof CreateOrderInputSchema>;" in valibot_code
    assert "v.pipe(v.number(), v.integer(), v.minValue(1), v.maxValue(500))" in valibot_code
    assert "filter: v.pipe(v.string(), v.minLength(2), v.maxLength(32), v.regex(/^[a-z]+$/))" in valibot_code
    assert "db_service" not in valibot_code
    assert "hidden_token" not in valibot_code
    assert "raw_audit: v.string()" in valibot_code

    zod_code = ZodGenerator().generate(routes)
    assert 'import { z } from "zod";' in zod_code
    assert "export const CreateOrderInputSchema = z.object({" in zod_code
    assert "z.int().gte(1).lte(500)" in zod_code
    assert "filter: z.string().min(2).max(32).regex(/^[a-z]+$/)" in zod_code
    assert "db_service" not in zod_code
    assert "hidden_token" not in zod_code


if TYPE_CHECKING:

    class _MissingRuntimeTarget:
        pass


type _CSPNonceAlias = NamedDependency[str]
type _UserIdQueryAlias = Annotated[int, FromQuery[int], QueryParameter("user_id", ge=1)]
type _UnresolvedRuntimeAlias = tuple[int, bytes | _MissingRuntimeTarget]


def test_type_extractor_unwraps_pep695_type_aliases() -> None:
    """Verify TypeExtractor unwraps PEP 695 aliases for DI markers and constrained query parameters."""

    async def handler(nonce: _CSPNonceAlias, user_id: _UserIdQueryAlias) -> str:
        _ = (nonce, user_id)
        return "ok"

    params, _ = TypeExtractor().extract(handler)
    route = RouteMetadata(
        operation_id="get.alias_check",
        handler_fn=handler,
        source_file=Path("alias_check.py"),
        params=params,
        return_type=TypeExtractor().from_hint(str),
        path="/alias-check",
        method="GET",
        handler_name="handler",
    )
    valibot_code = ValibotGenerator().generate([route])
    assert "nonce" not in valibot_code
    assert "user_id" in valibot_code
    assert "v.minValue(1)" in valibot_code
    assert isinstance(TypeExtractor().from_hint(_UnresolvedRuntimeAlias), UnknownType)


def test_openapi_310_generator_supports_litestar_v2_and_v3_markers() -> None:
    """Verify OpenAPIGenerator emits OpenAPI 3.1.0 with path/query/header/cookie params and JSON/MsgPack bodies."""
    routes = [_build_sample_route(), _build_msgpack_route()]
    doc = OpenAPIGenerator().generate(routes, title="Commerce API", version="2.1.0")

    assert doc["openapi"] == "3.1.0"
    assert doc["info"] == {"title": "Commerce API", "version": "2.1.0"}

    paths = doc["paths"]
    assert isinstance(paths, dict)
    order_op = paths["/tenants/{tenant_id}/orders"]["post"]
    param_map = {p["name"]: p for p in order_op["parameters"]}

    assert param_map["tenant_id"]["in"] == "path"
    assert param_map["page"]["in"] == "query"
    assert param_map["page"]["schema"]["minimum"] == 1
    assert param_map["page"]["schema"]["maximum"] == 500
    assert param_map["trace_token"]["in"] == "header"
    assert param_map["session_key"]["in"] == "cookie"
    assert param_map["raw_audit"]["in"] == "query"
    assert "db_service" not in param_map
    assert "hidden_token" not in param_map
    assert "payload" not in param_map

    req_content = order_op["requestBody"]["content"]
    assert req_content["application/json"]["schema"] == {"$ref": "#/components/schemas/CreateOrderInput"}

    ingest_op = paths["/ingest"]["post"]
    ingest_content = ingest_op["requestBody"]["content"]
    assert ingest_content["application/x-msgpack"]["schema"] == {"$ref": "#/components/schemas/CreateOrderInput"}

    v2_body_extractor = TypeExtractor()

    async def v2_upload_handler(
        data: Annotated[CreateOrderInput, Body(media_type="application/x-msgpack")],
    ) -> OrderRecord:
        _ = data
        return OrderRecord(order_id="ord-3", sku="sku-3", quantity=3)

    v2_params, v2_ret = v2_body_extractor.extract(v2_upload_handler)
    v2_route = RouteMetadata(
        operation_id="post.v2_upload",
        handler_fn=v2_upload_handler,
        source_file=Path("orders.py"),
        params=v2_params,
        return_type=v2_ret,
        path="/v2-upload",
        method="POST",
        handler_name="v2_upload_handler",
    )
    v2_doc = OpenAPIGenerator().generate([v2_route])
    assert v2_doc["paths"]["/v2-upload"]["post"]["requestBody"]["content"]["application/x-msgpack"]["schema"] == {
        "$ref": "#/components/schemas/CreateOrderInput"
    }

    async def form_handler(
        form_data: MultipartBody[CreateOrderInput],
        url_form: URLEncodedBody[CreateOrderInput],
        correlation_id: Annotated[str, HeaderParameter(name="X-Correlation-Id", min_length=8)],
    ) -> OrderRecord:
        _ = (form_data, url_form, correlation_id)
        return OrderRecord(order_id="ord-4", sku="sku-4", quantity=4)

    form_params, form_ret = v2_body_extractor.extract(form_handler)
    form_route = RouteMetadata(
        operation_id="post.form_upload",
        handler_fn=form_handler,
        source_file=Path("orders.py"),
        params=form_params,
        return_type=form_ret,
        path="/form-upload",
        method="POST",
        handler_name="form_handler",
    )
    form_doc = OpenAPIGenerator().generate([form_route])
    form_op = form_doc["paths"]["/form-upload"]["post"]
    assert "multipart/form-data" in form_op["requestBody"]["content"]
    assert "application/x-www-form-urlencoded" in form_op["requestBody"]["content"]
    header_param = form_op["parameters"][0]
    assert header_param["name"] == "X-Correlation-Id"
    assert header_param["in"] == "header"
    assert header_param["schema"]["minLength"] == 8


@pytest.mark.parametrize(
    ("gt_value", "lt_value"),
    [
        (0, 100),
        (1.5, 99.5),
    ],
)
def test_openapi_310_emits_numeric_exclusive_bounds(gt_value: int | float, lt_value: int | float) -> None:
    """Verify OpenAPIGenerator emits JSON Schema 2020-12 numeric exclusiveMinimum and exclusiveMaximum."""
    extractor = TypeExtractor()

    async def bounded_handler(
        score: Annotated[int | float, FromQuery[int | float], QueryParameter("score", gt=gt_value, lt=lt_value)],
    ) -> OrderRecord:
        _ = score
        return OrderRecord(order_id="ord-5", sku="sku-5", quantity=1)

    params, return_type = extractor.extract(bounded_handler)
    route = RouteMetadata(
        operation_id="get.bounded",
        handler_fn=bounded_handler,
        source_file=Path("orders.py"),
        params=params,
        return_type=return_type,
        path="/bounded",
        method="GET",
        handler_name="bounded_handler",
    )
    doc = OpenAPIGenerator().generate([route])
    schema = doc["paths"]["/bounded"]["get"]["parameters"][0]["schema"]
    assert schema["exclusiveMinimum"] == gt_value
    assert schema["exclusiveMaximum"] == lt_value
    assert "minimum" not in schema
    assert "maximum" not in schema


def test_codegen_config_enable_procedures_defaults_to_false() -> None:
    """Verify CodegenConfig.enable_procedures defaults to False consistently with from_targets."""
    default_config = CodegenConfig()
    target_config = CodegenConfig.from_targets(["zod"])
    assert default_config.enable_procedures is False
    assert target_config.enable_procedures is False
    assert default_config.enable_procedures is target_config.enable_procedures


def test_protobuf_v3_generator() -> None:
    """Verify ProtobufGenerator renders proto3 messages and service RPC definitions."""
    routes = [_build_sample_route()]
    proto_text = ProtobufGenerator(package="commerce.v1", service_name="OrderService").generate(routes)
    assert 'syntax = "proto3";' in proto_text
    assert "package commerce.v1;" in proto_text
    assert "message CreateOrderInput {" in proto_text
    assert "message OrderRecord {" in proto_text
    assert "service OrderService {" in proto_text
    assert "rpc CreateOrderHandler (" in proto_text
    assert "db_service" not in proto_text
    assert "hidden_token" not in proto_text


def test_procedure_decorator_registry_and_typescript_client_codegen() -> None:
    """Verify @procedure registration, Litestar dependency filtering, and TypeScript RPC client generation."""
    registry = ProcedureRegistry()
    registry.clear()

    @procedure(name="orders.create", mcp=True, grpc=True)
    async def create_order_rpc(
        input_data: JSONBody[CreateOrderInput],
        trace_id: FromHeader[str],
        injected_svc: NamedDependency[InternalService],
        internal_flag: Annotated[str, ParameterKwarg(include_in_schema=False)] = "internal",
    ) -> OrderRecord:
        _ = (trace_id, injected_svc, internal_flag)
        return OrderRecord(order_id="ord-100", sku=input_data.sku, quantity=input_data.quantity)

    assert "orders.create" in registry
    info = registry.get("orders.create")
    assert info is not None
    assert info.mcp_enabled is True
    assert info.grpc_enabled is True
    assert "input_data" in info.params
    assert "trace_id" in info.params
    assert "injected_svc" not in info.params
    assert "internal_flag" not in info.params

    ts_client = ProcedureClientGenerator(registry).generate_typescript_client()
    assert "export interface CreateOrderInput {" in ts_client
    assert "export interface OrderRecord {" in ts_client
    assert (
        '"orders.create": (params: { input_data: CreateOrderInput; trace_id: string }) => Promise<OrderRecord>;'
        in ts_client
    )
    assert "injected_svc" not in ts_client
    assert "internal_flag" not in ts_client

    plugin = CodegenPlugin(CodegenConfig(enable_valibot=True, enable_openapi=True, enable_protobuf=True))
    app_state: dict[str, object] = {}
    plugin.install_state(app_state)
    assert "codegen" in app_state


def test_emit_schema_on_zod_and_valibot_generators() -> None:
    """Verify emit_schema unifies TypeNode and JSON schema inputs across Zod and Valibot."""
    custom_type = ObjectType(
        fields={"id": PrimitiveType("string"), "count": PrimitiveType("number")},
        name="InventoryItem",
    )

    zod_from_node = ZodGenerator().emit_schema("InventoryItem", custom_type)
    assert "export const InventoryItemSchema = z.object" in zod_from_node
    assert "export type InventoryItem = z.infer<typeof InventoryItemSchema>;" in zod_from_node

    valibot_from_node = ValibotGenerator().emit_schema("InventoryItem", custom_type)
    assert "export const InventoryItemSchema = v.object" in valibot_from_node
    assert "export type InventoryItem = v.InferOutput<typeof InventoryItemSchema>;" in valibot_from_node

    json_schema = {
        "title": "Widget",
        "type": "object",
        "properties": {
            "name": {"type": "string", "minLength": 3},
            "price": {"type": "number", "minimum": 0},
        },
        "required": ["name"],
    }

    zod_from_dict = ZodGenerator().emit_schema("Widget", json_schema)
    assert "export const WidgetSchema = z.object" in zod_from_dict
    assert "name: z.string().min(3)" in zod_from_dict

    valibot_from_dict = ValibotGenerator().emit_schema("Widget", json_schema)
    assert "export const WidgetSchema = v.object" in valibot_from_dict
    assert "name: v.pipe(v.string(), v.minLength(3))" in valibot_from_dict


def test_codegen_config_load_and_unified_plugin_emit_all(tmp_path: Path) -> None:
    """Verify CodegenConfig.load reads [tool.vertebra] targets and CodegenPlugin.emit_all writes them."""
    (tmp_path / "pyproject.toml").write_text(
        '[tool.vertebra]\ncodegen_output = "generated"\ncodegen_targets = ["valibot", "openapi", "protobuf"]\n',
        encoding="utf-8",
    )
    config = CodegenConfig.load(tmp_path)
    assert config.output_dir == tmp_path / "generated"
    assert config.enable_typescript is True
    assert config.enable_routes is True
    assert config.enable_manifest is True
    assert config.enable_valibot is True
    assert config.enable_zod is False
    assert config.enable_openapi is True
    assert config.enable_protobuf is True
    assert config.enable_procedures is False

    written = CodegenPlugin(config).emit_all([_build_sample_route()])
    assert set(written) == {"typescript", "routes", "manifest", "valibot", "openapi", "protobuf"}
    assert (tmp_path / "generated" / "types.d.ts").is_file()
    assert (tmp_path / "generated" / "routes.ts").is_file()
    assert (tmp_path / "generated" / "manifest.json").is_file()
    assert (tmp_path / "generated" / "schemas.valibot.ts").is_file()
    assert not (tmp_path / "generated" / "schemas.zod.ts").exists()
    assert (tmp_path / "generated" / "openapi.json").is_file()
    assert (tmp_path / "generated" / "service.proto").is_file()

    missing_cfg = CodegenConfig.load(tmp_path / "missing" / "pyproject.toml")
    assert missing_cfg.output_dir == tmp_path / "missing" / ".vertebra/generated"
    assert missing_cfg.enable_zod is True
    assert missing_cfg.enable_valibot is False


class _HostState:
    """Minimal Litestar-style State container supporting update()."""

    __slots__ = ("_store",)

    def __init__(self) -> None:
        self._store: dict[str, Any] = {}

    def update(self, mapping: dict[str, Any]) -> None:
        self._store.update(mapping)

    def __getitem__(self, key: str) -> Any:
        return self._store[key]


def test_codegen_plugin_registers_with_vertebra_app_config() -> None:
    """Verify CodegenPlugin subclasses InitPlugin and installs state onto Vertebra AppConfig."""

    @get("/hello")
    def hello() -> dict[str, str]:
        return {"message": "hello"}

    plugin = CodegenPlugin()
    assert isinstance(plugin, InitPlugin)

    app = Vertebra(route_handlers=[hello], plugins=[plugin])
    assert app.state["codegen"] is plugin.config
    assert isinstance(app.state["codegen"], CodegenConfig)
    assert app.plugins.get(CodegenPlugin) is plugin


@pytest.mark.parametrize("state_kind", ["dict", "host_state"])
def test_codegen_plugin_on_app_init_host_framework_compatibility(state_kind: str) -> None:
    """Verify CodegenPlugin.on_app_init installs codegen config on dict and Litestar-like State objects."""
    plugin = CodegenPlugin()
    state: Any = {} if state_kind == "dict" else _HostState()
    host_app_config = SimpleNamespace(state=state)

    returned = plugin.on_app_init(host_app_config)

    assert returned is host_app_config
    assert host_app_config.state["codegen"] is plugin.config


def test_route_collector_excludes_schema_hidden_routes_and_deduplicates_operation_ids() -> None:
    """Verify RouteCollector honors opt['exclude_from_schema'], sanitizes dotted paths, and disambiguates collisions."""
    app = Vertebra()

    @app.get("/public")
    def public_endpoint() -> str:
        return "public"

    @app.get("/internal", opt={"exclude_from_schema": True})
    def internal_endpoint() -> str:
        return "internal"

    @app.get("/.well-known/mcp.json")
    def well_known_mcp() -> dict[str, str]:
        return {}

    @app.get("/foo-bar")
    def foo_dash() -> str:
        return "dash"

    @app.get("/foo_bar")
    def foo_underscore() -> str:
        return "underscore"

    collected = RouteCollector().collect(app)
    by_path = {route.path: route for route in collected}

    assert "/internal" not in by_path
    assert by_path["/public"].operation_id == "get.public"
    assert by_path["/.well-known/mcp.json"].operation_id == "get.well_known.mcp_json"
    assert by_path["/foo-bar"].operation_id == "get.foo_bar"
    assert by_path["/foo_bar"].operation_id == "get.foo_bar_2"
    operation_ids = [route.operation_id for route in collected]
    assert len(operation_ids) == len(set(operation_ids))


def test_openapi_excludes_schema_hidden_opt_in_and_websocket_routes() -> None:
    """OpenAPIGenerator skips routes with include_in_schema=False or protocol='websocket' while keeping visible routes."""
    app = Vertebra()

    @app.get("/orders/{order_id:int}", name="orders.get")
    def get_order(order_id: int) -> OrderRecord:
        return OrderRecord(order_id=str(order_id), sku="sku-1", quantity=1)

    @app.post("/internal/reindex", include_in_schema=False, opt={"vertebra_route": "internal:reindex"})
    def internal_reindex(payload: CreateOrderInput) -> OrderRecord:
        return OrderRecord(order_id="0", sku=payload.sku, quantity=payload.quantity)

    @app.get("/totally-hidden", include_in_schema=False)
    def totally_hidden() -> str:
        return "hidden"

    routes = RouteCollector().collect(app)
    op_ids = {r.operation_id for r in routes}
    assert op_ids == {"orders.get", "internal:reindex"}

    doc = OpenAPIGenerator().generate(routes)
    assert "/orders/{order_id}" in doc["paths"]
    assert "/internal/reindex" not in doc["paths"]
    assert "/totally-hidden" not in doc["paths"]
    assert "CreateOrderInput" not in doc["components"]["schemas"]
    assert "OrderRecord" in doc["components"]["schemas"]


def test_route_collector_deduplicate_rejects_explicit_name_collision() -> None:
    """RouteCollector.collect rejects distinct routes with identical explicit names."""
    app = Vertebra()

    @app.get("/a", opt={"vertebra_route": "custom:route"})
    def handler_a() -> str:
        return "a"

    @app.get("/b", opt={"vertebra_route": "custom:route"})
    def handler_b() -> str:
        return "b"

    with pytest.raises(RouteNameCollisionError, match="custom:route"):
        RouteCollector().collect(app)


def test_route_collector_filters_type_gen_false_and_only_exclude_after_collision_check() -> None:
    """RouteCollector skips type_gen=False, records component, and checks collisions before filtering."""
    app = Vertebra()

    @app.get("/users", name="users.list", opt={"component": "Users/Index"})
    def list_users() -> list[str]:
        return []

    @app.get("/admin/dashboard", name="admin.dashboard", opt={"page": "Admin/Dashboard"})
    def admin_dashboard() -> dict[str, int]:
        return {"count": 1}

    @app.get("/internal/debug", name="internal.debug", opt={"type_gen": False})
    def internal_debug() -> str:
        return "hidden"

    @app.get("/health", name="health.check")
    def health_check() -> str:
        return "ok"

    all_routes = RouteCollector().collect(app)
    by_op = {r.operation_id: r for r in all_routes}
    assert "internal.debug" not in by_op
    assert by_op["users.list"].component == "Users/Index"
    assert by_op["admin.dashboard"].component == "Admin/Dashboard"
    assert by_op["health.check"].component is None

    only_users = RouteCollector().collect(app, only_routes=("users.*",))
    assert [r.operation_id for r in only_users] == ["users.list"]

    only_by_path_sub = RouteCollector().collect(app, only_routes=("/admin",))
    assert [r.operation_id for r in only_by_path_sub] == ["admin.dashboard"]

    without_admin = RouteCollector().collect(app, exclude_routes=("admin.*", "/health"))
    assert [r.operation_id for r in without_admin] == ["users.list"]

    colliding_app = Vertebra()

    @colliding_app.get("/first", opt={"vertebra_route": "dup.name"})
    def first_handler() -> str:
        return "first"

    @colliding_app.get("/second", opt={"vertebra_route": "dup.name"})
    def second_handler() -> str:
        return "second"

    with pytest.raises(RouteNameCollisionError, match="dup.name"):
        RouteCollector().collect(colliding_app, exclude_routes=("dup.*",))


def test_codegen_plugin_emit_all_with_csrf_inertia_and_asyncapi(tmp_path: Path) -> None:
    """CodegenPlugin.emit_all extracts CsrfConfig from app and emits Inertia, AsyncAPI, and channels artifacts."""
    inertia_plugin = InertiaPlugin(
        InertiaConfig(
            enabled=True,
            static_props={"appName": "Vertebra"},
            extra_session_page_props=("locale",),
            shared_page_prop_types={"tenantId": int},
            type_gen=InertiaTypeGenConfig(include_default_auth=True, include_default_flash=True),
        )
    )
    asyncapi_plugin = AsyncAPIPlugin(
        AsyncAPIConfig(title="Vertebra Live", version="2.0.0"),
        servers={"prod": AsyncServerDef(host="realtime.example.com", protocol="wss", pathname="/rt")},
    )
    security_plugin = SecurityPlugin(
        SecurityConfig(
            csrf=CsrfConfig(
                secret="test-csrf-secret-value-for-codegen-1234",
                cookie_name="custom_csrf_cookie",
                header_name="x-custom-csrf",
                secure=False,
                allow_insecure=True,
            )
        )
    )

    app = Vertebra(plugins=[inertia_plugin, asyncapi_plugin, security_plugin])

    @app.get("/orders/{order_id:int}", name="orders.show", opt={"component": "Orders/Show"})
    def show_order(order_id: int) -> OrderRecord:
        return OrderRecord(order_id=str(order_id), sku="sku-1", quantity=1)

    @app.get("/admin/secret", name="admin.secret")
    def admin_secret() -> str:
        return "secret"

    async def order_updates(order_id: int, data: CreateOrderInput) -> OrderRecord:
        return OrderRecord(order_id=str(order_id), sku=data.sku, quantity=data.quantity)

    app.add_route(Route(method="WEBSOCKET", path="/ws/orders/{order_id:int}", handler=order_updates, name="orders_ws"))

    routes = RouteCollector().collect(app)
    cfg = CodegenConfig(
        output_dir=tmp_path / "gen",
        enable_routes=True,
        enable_typescript=False,
        enable_manifest=False,
        enable_valibot=False,
        enable_zod=False,
        enable_openapi=False,
        enable_procedures=False,
        enable_inertia_types=True,
        enable_asyncapi=True,
        enable_channels=True,
        exclude_routes=("admin.*",),
    )
    written = CodegenPlugin(cfg).emit_all(routes, app=app)

    assert set(written) == {"routes", "inertia_pages", "page_props", "inertia_dts", "asyncapi", "channels"}

    routes_ts = written["routes"].read_text(encoding="utf-8")
    assert 'export const CSRF_COOKIE_NAME = "custom_csrf_cookie";' in routes_ts
    assert 'export const CSRF_HEADER_NAME = "x-custom-csrf";' in routes_ts
    assert "admin.secret" not in routes_ts
    assert "orders.show" in routes_ts

    inertia_json = decode_json(written["inertia_pages"].read_text(encoding="utf-8"))
    assert "Orders/Show" in inertia_json["pages"]
    assert inertia_json["sharedProps"]["appName"] == {"optional": False, "type": "string"}
    assert inertia_json["sharedProps"]["locale"] == {"optional": True, "type": "unknown"}
    assert inertia_json["sharedProps"]["tenantId"] == {"optional": False, "type": "number"}

    page_props_ts = written["page_props"].read_text(encoding="utf-8")
    assert '"Orders/Show":' in page_props_ts
    assert "readonly tenantId: number;" in page_props_ts

    inertia_dts = written["inertia_dts"].read_text(encoding="utf-8")
    assert 'declare module "@inertiajs/core"' in inertia_dts

    asyncapi_doc = decode_json(written["asyncapi"].read_text(encoding="utf-8"))
    assert asyncapi_doc["asyncapi"] == "3.1.0"
    assert asyncapi_doc["info"]["title"] == "Vertebra Live"

    channels_ts = written["channels"].read_text(encoding="utf-8")
    assert 'export const WS_SERVER_URL = "wss://realtime.example.com/rt";' in channels_ts
    assert "export function createTypedChannels(" in channels_ts

    assert callable(extract_inertia_pages)
    assert callable(generate_inertia_pages_json)
    assert callable(render_page_props_ts)
    assert callable(render_inertia_dts)
    assert callable(normalize_asyncapi_document)
    assert callable(extract_ws_server_url)
    assert callable(render_channels_ts)
    assert InertiaPageMetadata is not None
    assert AsyncAPIGenerator is not None


def test_codegen_config_from_targets_maps_inertia_and_asyncapi_end_to_end(tmp_path: Path) -> None:
    """CodegenConfig.from_targets maps inertia and asyncapi targets and emits all five expected files."""
    inertia_plugin = InertiaPlugin(
        InertiaConfig(
            enabled=True,
            static_props={"site": "Vertebra"},
            shared_page_prop_types={"orgId": int},
        )
    )
    asyncapi_plugin = AsyncAPIPlugin(
        AsyncAPIConfig(title="Vertebra Events", version="1.2.0"),
        servers={"prod": AsyncServerDef(host="ws.example.com", protocol="wss", pathname="/events")},
    )
    app = Vertebra(plugins=[inertia_plugin, asyncapi_plugin])

    @app.get("/orders/{order_id:int}", name="orders.show", opt={"component": "Orders/Show"})
    def show_order(order_id: int) -> OrderRecord:
        return OrderRecord(order_id=str(order_id), sku="sku-1", quantity=1)

    async def order_stream(order_id: int, data: CreateOrderInput) -> OrderRecord:
        return OrderRecord(order_id=str(order_id), sku=data.sku, quantity=data.quantity)

    app.add_route(Route(method="WEBSOCKET", path="/ws/orders/{order_id:int}", handler=order_stream, name="orders_ws"))

    out_dir = tmp_path / "from-targets"
    cfg = CodegenConfig.from_targets(["inertia", "asyncapi"], output_dir=out_dir)
    assert cfg.enable_inertia_types is True
    assert cfg.enable_asyncapi is True
    assert cfg.enable_channels is True

    routes = RouteCollector().collect(app)
    written = CodegenPlugin(cfg).emit_all(routes, app=app)

    for expected_file in ("inertia-pages.json", "page-props.ts", "inertia.d.ts", "asyncapi.json", "channels.ts"):
        assert (out_dir / expected_file).is_file()
    assert {"inertia_pages", "page_props", "inertia_dts", "asyncapi", "channels"}.issubset(written)

    inertia_pages = decode_json((out_dir / "inertia-pages.json").read_text(encoding="utf-8"))
    assert "Orders/Show" in inertia_pages["pages"]
    assert inertia_pages["sharedProps"]["orgId"] == {"optional": False, "type": "number"}
    assert "Orders/Show" in (out_dir / "page-props.ts").read_text(encoding="utf-8")
    assert 'declare module "@inertiajs/core"' in (out_dir / "inertia.d.ts").read_text(encoding="utf-8")

    asyncapi_doc = decode_json((out_dir / "asyncapi.json").read_text(encoding="utf-8"))
    assert asyncapi_doc["info"]["title"] == "Vertebra Events"
    assert 'export const WS_SERVER_URL = "wss://ws.example.com/events";' in (out_dir / "channels.ts").read_text(
        encoding="utf-8"
    )


def test_procedure_registry_concurrent_reads_and_writes() -> None:
    """Verify ProcedureRegistry locks reads and writes safely under concurrent thread contention."""
    registry = ProcedureRegistry()
    registry.clear()
    worker_count = 8
    iterations = 40
    barrier = threading.Barrier(worker_count)

    def _dummy_proc(value: int) -> int:
        return value

    def _make_info(proc_name: str) -> ProcedureInfo:
        return ProcedureInfo(
            name=proc_name,
            func=_dummy_proc,
            params={},
            return_type=PrimitiveType("number", format="integer"),
            is_async=False,
        )

    def _writer(worker_id: int) -> None:
        barrier.wait()
        for step in range(iterations):
            name = f"worker.{worker_id}.{step}"
            registry.register(_make_info(name))
            assert name in registry
            assert registry.get(name) is not None
            if step % 2 == 0:
                assert registry.unregister(name) is True

    def _reader() -> None:
        barrier.wait()
        for _ in range(iterations * 2):
            snapshot = registry.get_all()
            version = registry.get_version()
            count = len(registry)
            assert isinstance(snapshot, dict)
            assert len(version) == 16
            assert count >= 0
            _ = "worker.0.0" in registry
            _ = registry.get("worker.0.0")

    try:
        with ThreadPoolExecutor(max_workers=worker_count) as pool:
            futures = [pool.submit(_writer, idx) if idx < 4 else pool.submit(_reader) for idx in range(worker_count)]
            for future in futures:
                future.result()
        assert len(registry) == 4 * (iterations // 2)
    finally:
        registry.clear()


@pytest.mark.parametrize(
    ("field_node", "expected_decl"),
    [
        (PrimitiveType("number", format="integer"), "int64 value = 1;"),
        (PrimitiveType("number"), "double value = 1;"),
        (PrimitiveType("number", format="integer"), "int64 value = 1;"),
    ],
)
def test_protobuf_generator_numeric_scalar_types(field_node: PrimitiveType, expected_decl: str) -> None:
    """Verify ProtobufGenerator emits int64 for integer primitives and double for float primitives."""
    payload_type = ObjectType(name="MetricPayload", fields={"value": field_node})
    route = RouteMetadata(
        operation_id="post.metrics.record",
        handler_fn=None,
        source_file=Path("<test>"),
        params={"body": payload_type},
        return_type=payload_type,
        path="/metrics",
        method="POST",
        handler_name="record_metric",
    )
    proto_text = ProtobufGenerator(package="metrics.v1", service_name="MetricService").generate([route])
    assert expected_decl in proto_text


def test_protobuf_generator_int_and_float_struct_fields() -> None:
    """Verify RouteCollector + ProtobufGenerator emits int64 for Python int and double for Python float."""

    class NumericSample(msgspec.Struct, frozen=True):
        count: int
        ratio: float
        scores: list[int]

    app = Vertebra()

    @app.post("/numbers")
    def submit_numbers(data: NumericSample) -> NumericSample:
        return data

    proto_text = ProtobufGenerator(package="numbers.v1", service_name="NumberService").generate_from_app(app)
    assert "int64 count = 1;" in proto_text
    assert "double ratio = 2;" in proto_text
    assert "repeated int64 scores = 3;" in proto_text


def test_closed_recursive_schema_with_defaults_escaped_pointers_and_bounds() -> None:
    """Closed recursive JSON Schema preserves defaults, bounds, escaped pointers, and scalar defs."""
    schema: dict[str, Any] = {
        "title": "RecursiveItem",
        "type": "object",
        "additionalProperties": False,
        "required": ["price", "tags"],
        "$defs": {
            "a/b~c": {
                "type": "string",
                "minLength": 2,
                "maxLength": 16,
                "pattern": r"^[a-z]+$",
            },
            "Node": {
                "type": "object",
                "additionalProperties": False,
                "required": ["id"],
                "properties": {
                    "id": {"type": "integer", "minimum": 1, "exclusiveMaximum": 100},
                    "enabled": {"type": "boolean", "default": False},
                    "count": {"type": "integer", "default": 0},
                    "label": {"type": "string", "default": ""},
                    "next": {"$ref": "#/$defs/Node"},
                },
            },
        },
        "properties": {
            "price": {"type": "string", "format": "decimal"},
            "slug": {"$ref": "#/$defs/a~1b~0c"},
            "node": {"$ref": "#/$defs/Node"},
            "tags": {
                "type": "array",
                "minItems": 1,
                "maxItems": 5,
                "uniqueItems": True,
                "items": {"type": "string"},
            },
        },
    }

    node = json_schema_to_type_node(schema)
    assert isinstance(node, ObjectType)
    assert node.closed is True
    assert node.optional_fields == {"slug", "node"}
    assert node.fields["price"] == PrimitiveType("string", format="decimal")

    slug_node = node.fields["slug"]
    assert isinstance(slug_node, AnnotatedType)
    assert slug_node.base == PrimitiveType("string")
    assert ("min_length", 2) in slug_node.metadata
    assert ("max_length", 16) in slug_node.metadata
    assert ("pattern", r"^[a-z]+$") in slug_node.metadata

    tags_node = node.fields["tags"]
    assert isinstance(tags_node, AnnotatedType)
    assert isinstance(tags_node.base, ArrayType)
    assert ("min_items", 1) in tags_node.metadata
    assert ("max_items", 5) in tags_node.metadata
    assert ("unique_items", True) in tags_node.metadata

    inner_node = node.fields["node"]
    assert isinstance(inner_node, ObjectType)
    assert inner_node.closed is True
    assert inner_node.defaults == {"enabled": False, "count": 0, "label": ""}
    assert inner_node.fields["next"] == NamedTypeRef("Node")
    id_node = inner_node.fields["id"]
    assert isinstance(id_node, AnnotatedType)
    assert ("ge", 1) in id_node.metadata
    assert ("lt", 100) in id_node.metadata


def test_allof_merges_compatible_objects_and_rejects_conflicts() -> None:
    """Compatible allOf object branches merge fields and required sets; conflicting properties fail."""
    merged = json_schema_to_type_node(
        {
            "title": "Combined",
            "allOf": [
                {
                    "type": "object",
                    "required": ["id"],
                    "properties": {"id": {"type": "integer"}, "note": {"type": "string"}},
                },
                {
                    "type": "object",
                    "required": ["note"],
                    "properties": {"note": {"type": "string"}, "active": {"type": "boolean", "default": False}},
                },
            ],
        }
    )
    assert isinstance(merged, ObjectType)
    assert merged.name == "Combined"
    assert set(merged.fields) == {"id", "note", "active"}
    assert merged.optional_fields == {"active"}
    assert merged.defaults == {"active": False}

    with pytest.raises(ValueError, match="Incompatible allOf"):
        json_schema_to_type_node(
            {
                "allOf": [
                    {"type": "object", "properties": {"id": {"type": "integer"}}},
                    {"type": "object", "properties": {"id": {"type": "string"}}},
                ]
            }
        )


@pytest.mark.parametrize(
    "bad_schema",
    [
        {"$ref": "#/$defs/Missing"},
        {"$ref": "https://example.com/schema.json"},
        {"type": "object", "if": {"properties": {"a": {"const": 1}}}, "then": {"required": ["b"]}},
        {"not": {"type": "string"}},
        {"type": "object", "dependentRequired": {"a": ["b"]}},
    ],
)
def test_json_schema_rejects_missing_external_refs_and_conditionals(bad_schema: dict[str, Any]) -> None:
    """Missing refs, external refs, and conditional validation keywords raise ValueError."""
    with pytest.raises(ValueError):
        json_schema_to_type_node(bad_schema)


class ClosedOrder(msgspec.Struct, forbid_unknown_fields=True):
    total: decimal.Decimal
    tags: set[str]
    active: bool = False
    retries: int = 0


def test_openapi_document_extras_handler_metadata_optional_body_and_constraints() -> None:
    """OpenAPI preserves document extras without mutating input, handler __openapi__, decimals, sets, and streams."""
    app = Vertebra()

    @app.post("/orders/{order_id:int}")
    def create_order(
        order_id: Annotated[int, ParameterKwarg(ge=1)],
        trace: Annotated[str, ParameterKwarg(param_type="header", name="X-Trace")],
        body: Annotated[ClosedOrder | None, BodyKwarg(media_type="application/vnd.order+json")] = None,
    ) -> AsyncGenerator[ClosedOrder, None]:
        _ = (order_id, trace, body)
        raise NotImplementedError

    cast("Any", create_order).__openapi__ = {
        "description": "Create an order",
        "deprecated": True,
        "tags": ["orders"],
        "security": [{"bearerAuth": []}],
        "responses": {"409": {"description": "Order already exists"}},
    }

    document_in: dict[str, Any] = {
        "servers": [{"url": "https://api.example.com"}],
        "security": [{"bearerAuth": []}],
        "tags": [{"name": "orders", "description": "Order operations"}],
        "webhooks": {"orderCreated": {"post": {"responses": {"200": {"description": "ok"}}}}},
        "components": {"securitySchemes": {"bearerAuth": {"type": "http", "scheme": "bearer"}}},
    }
    snapshot = copy.deepcopy(document_in)

    raw_json = OpenAPIGenerator().generate_json(
        RouteCollector().collect(app),
        title="Shop API",
        version="2.0.0",
        document=document_in,
    )
    assert document_in == snapshot

    spec = decode_json(raw_json)
    assert spec["servers"] == document_in["servers"]
    assert spec["security"] == document_in["security"]
    assert spec["tags"] == document_in["tags"]
    assert spec["webhooks"] == document_in["webhooks"]
    assert spec["components"]["securitySchemes"] == document_in["components"]["securitySchemes"]

    op = spec["paths"]["/orders/{order_id}"]["post"]
    assert op["description"] == "Create an order"
    assert op["deprecated"] is True
    assert op["tags"] == ["orders"]
    assert op["security"] == [{"bearerAuth": []}]
    assert "409" in op["responses"]
    assert op["requestBody"]["required"] is False
    assert "application/vnd.order+json" in op["requestBody"]["content"]

    params_by_name = {p["name"]: p for p in op["parameters"]}
    assert params_by_name["order_id"]["required"] is True
    assert params_by_name["order_id"]["schema"]["minimum"] == 1
    assert params_by_name["X-Trace"]["in"] == "header"

    resp_schema = op["responses"]["200"]["content"]["application/json"]["schema"]
    assert resp_schema == {"type": "array", "items": {"$ref": "#/components/schemas/ClosedOrder"}}

    order_schema = spec["components"]["schemas"]["ClosedOrder"]
    assert order_schema["additionalProperties"] is False
    assert order_schema["properties"]["total"]["format"] == "decimal"
    assert order_schema["properties"]["total"]["pattern"].startswith("^[+-]?")
    assert order_schema["properties"]["tags"] == {
        "type": "array",
        "items": {"type": "string"},
        "uniqueItems": True,
    }
    assert order_schema["properties"]["active"]["default"] is False
    assert order_schema["properties"]["retries"]["default"] == 0


def test_openapi_rejects_malformed_metadata_and_duplicate_operations() -> None:
    """Malformed __openapi__ mappings, bad document sections, and duplicate operations raise ValueError."""
    app = Vertebra()

    @app.get("/bad")
    def bad_handler() -> str:
        return "x"

    cast("Any", bad_handler).__openapi__ = {"deprecated": "yes"}
    with pytest.raises(ValueError, match="deprecated"):
        OpenAPIGenerator().generate(RouteCollector().collect(app))

    with pytest.raises(ValueError, match="servers"):
        OpenAPIGenerator().generate([], document={"servers": "not-a-list"})

    def fn() -> str:
        return "ok"

    dup_routes = [
        RouteMetadata(
            operation_id="op.a",
            handler_fn=fn,
            source_file=Path("a.py"),
            params={},
            return_type=PrimitiveType("string"),
            path="/items/{id:int}",
            method="GET",
            handler_name="fn",
        ),
        RouteMetadata(
            operation_id="op.b",
            handler_fn=fn,
            source_file=Path("b.py"),
            params={},
            return_type=PrimitiveType("string"),
            path="/items/<int:id>",
            method="GET",
            handler_name="fn",
        ),
    ]
    with pytest.raises(ValueError, match="Duplicate OpenAPI operation"):
        OpenAPIGenerator().generate(dup_routes)


def test_openapi_resolves_colliding_component_names() -> None:
    """Colliding component names across routes emit distinct $ref pointers and component schemas."""

    def fn() -> None:
        return None

    r1 = RouteMetadata(
        operation_id="get.a",
        handler_fn=fn,
        source_file=Path("a.py"),
        params={},
        return_type=ObjectType(fields={"x": PrimitiveType("string")}, name="Box", origin="pkg_a.Box"),
        path="/a",
        method="GET",
        handler_name="fn",
    )
    r2 = RouteMetadata(
        operation_id="get.b",
        handler_fn=fn,
        source_file=Path("b.py"),
        params={},
        return_type=ObjectType(fields={"y": PrimitiveType("number")}, name="Box", origin="pkg_b.Box"),
        path="/b",
        method="GET",
        handler_name="fn",
    )

    spec = OpenAPIGenerator().generate([r1, r2])
    schemas = spec["components"]["schemas"]
    assert len(schemas) == 2
    for path_key in ("/a", "/b"):
        ref = spec["paths"][path_key]["get"]["responses"]["200"]["content"]["application/json"]["schema"]["$ref"]
        schema_name = ref.removeprefix("#/components/schemas/")
        assert schema_name in schemas
