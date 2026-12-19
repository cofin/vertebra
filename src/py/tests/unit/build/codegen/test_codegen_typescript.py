"""Tests for route-driven TypeScript and bidirectional Protobuf v3 generation."""

import asyncio
import enum
import importlib.util
import re
import runpy
import shutil
import subprocess
import sys
import textwrap
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import msgspec
import pytest

from vertebra.agent.a2a import A2ABindingsConfig, A2AConfig, A2AHttpHandler, A2AService
from vertebra.agent.mcp import MCPConfig, MCPCore, MCPHttpHandler
from vertebra.build._orchestrator import BuildOrchestrator
from vertebra.build.codegen._ir import NamedTypeRef, ObjectType, PrimitiveType
from vertebra.build.codegen._manifest import ManifestGenerator
from vertebra.build.codegen.metadata import RouteCollector, RouteMetadata
from vertebra.build.codegen.openapi import OpenAPIGenerator
from vertebra.build.codegen.protobuf import ProtobufGenerator, ProtobufParser
from vertebra.build.codegen.typescript import TypeScriptGenerator, format_typescript, render_routes_ts
from vertebra.build.codegen.valibot import ValibotGenerator
from vertebra.build.codegen.zod import ZodGenerator
from vertebra.build.config import BuildConfig
from vertebra.framework.app import Vertebra
from vertebra.framework.di import Provider, TypeDependency
from vertebra.framework.exceptions import RouteNameCollisionError
from vertebra.framework.routing.procedures import ProcedureRouter
from vertebra.framework.routing.router import Route
from vertebra.framework.routing.websocket import WebSocket
from vertebra.framework.security.websocket import WebSocketConnectAuthorization
from vertebra.utils.serializers import decode_grpc_frame, decode_json, encode_grpc_frame_into


class User(msgspec.Struct):
    id: int
    name: str


class CreateUserInput(msgspec.Struct, frozen=True, gc=False):
    name: str
    tags: list[str] = msgspec.field(default_factory=list)


@dataclass
class Payload:
    value: int


def test_generate_typescript_from_routes() -> None:
    app = Vertebra()

    @app.get("/users/{user_id}")
    def get_user(user_id: int) -> User:
        return User(id=user_id, name="Ada")

    routes = RouteCollector().collect(app)
    output = TypeScriptGenerator().generate(routes)

    assert "DO NOT EDIT" in output
    assert "export interface User" in output
    assert "export namespace Procedures" in output
    assert "export type by_user_id" in output
    assert "Promise<User>" in output


def test_generate_typescript_with_dataclass_body() -> None:
    app = Vertebra()

    @app.post("/payload")
    def create_payload(payload: Payload) -> Payload:
        return payload

    routes = RouteCollector().collect(app)
    output = format_typescript(TypeScriptGenerator().generate(routes))

    assert "interface Payload" in output
    assert "value: number" in output
    assert "export type payload" in output


def test_protobuf_stubs_defer_only_forward_references(tmp_path: Path) -> None:
    source = ProtobufGenerator.generate_python_stubs(
        """
        syntax = "proto3";
        package graph;
        message Node {
          string name = 1;
          repeated Node children = 2;
          optional Label label = 3;
          map<string, Label> labels = 4;
        }
        message Label { string value = 1; }
        message Root { Node node = 1; }
        """
    )
    path = tmp_path / "graph.py"
    path.write_text(source)
    module = runpy.run_path(str(path))
    assert module["Node"].__annotations__ == {
        "name": str,
        "children": "list[Node]",
        "label": "Label | None",
        "labels": "dict[str, Label]",
    }
    assert module["Root"].__annotations__["node"] is module["Node"]


def test_bidirectional_protobuf_routes_and_procedures() -> None:
    app = Vertebra()
    rpc = ProcedureRouter(prefix="/_rpc")

    @app.get("/users/{user_id}")
    def get_user(user_id: int) -> User:
        return User(id=user_id, name="Ada")

    @rpc.mutation(name="CreateUser")
    async def create_user(payload: CreateUserInput) -> User:
        return User(id=42, name=payload.name)

    app.register(rpc)

    proto_gen = ProtobufGenerator(package="acme.users.v1", service_name="UserService")
    proto_text = proto_gen.generate_from_app(app)

    assert 'syntax = "proto3";' in proto_text
    assert "package acme.users.v1;" in proto_text
    assert "message User {" in proto_text
    assert "message CreateUserInput {" in proto_text
    assert "service UserService {" in proto_text
    assert "rpc GetUser (GetUserRequest) returns (User);" in proto_text
    assert "rpc CreateUser (CreateUserInput) returns (User);" in proto_text

    parsed = ProtobufParser.parse(proto_text)
    assert parsed.package == "acme.users.v1"
    assert "User" in parsed.messages
    assert "CreateUserInput" in parsed.messages
    assert "UserService" in parsed.services

    ts_out = TypeScriptGenerator(declared=dict(parsed.declared_types)).generate(parsed.routes)
    assert "export interface User" in ts_out
    assert "export interface CreateUserInput" in ts_out

    zod_out = ZodGenerator(declared=dict(parsed.declared_types)).generate(parsed.routes)
    assert "UserSchema = z.object" in zod_out

    valibot_out = ValibotGenerator(declared=dict(parsed.declared_types)).generate(parsed.routes)
    assert "UserSchema = v.object" in valibot_out

    openapi_doc = OpenAPIGenerator(declared=dict(parsed.declared_types)).generate(parsed.routes)
    assert "/acme.users.v1.UserService/CreateUser" in openapi_doc["paths"]

    stubs_code = ProtobufGenerator.generate_python_stubs(proto_text)
    assert "class User(msgspec.Struct, frozen=True, gc=False):" in stubs_code
    assert "def create_user_service_router() -> ProcedureRouter:" in stubs_code

    runtime_structs = ProtobufGenerator.load_runtime_types(proto_text)
    dynamic_in_cls = runtime_structs["CreateUserInput"]
    dynamic_out_cls = runtime_structs["User"]

    async def handle_create(req: Any) -> Any:
        return dynamic_out_cls(id=99, name=req.name)

    proto_router = ProcedureRouter.from_proto(
        proto_text,
        handlers={"CreateUser": handle_create},
    )
    frame = encode_grpc_frame_into(
        dynamic_in_cls(name="Grace", tags=["admin"]),
        format="application/grpc+msgpack",
    )
    decoded_req = decode_grpc_frame(
        frame,
        target_type=dynamic_in_cls,
        format="application/grpc+msgpack",
    )
    result = asyncio.run(proto_router.call("CreateUser", decoded_req))
    assert result.id == 99
    assert result.name == "Grace"


def test_websocket_route_extraction_and_ws_url_codegen(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    app = Vertebra()

    @app.get("/users/{user_id:int}")
    def get_user(user_id: int) -> User:
        return User(id=user_id, name="Ada")

    async def chat_room(room_id: str, data: CreateUserInput) -> User:
        return User(id=1, name=f"{room_id}:{data.name}")

    app.add_route(Route(method="WEBSOCKET", path="/ws/rooms/{room_id:str}", handler=chat_room))

    routes = RouteCollector().collect(app)
    ws_routes = [r for r in routes if r.protocol == "websocket"]
    assert len(ws_routes) == 1
    assert ws_routes[0].channel_key == "ws_rooms_by_room_id"
    assert ws_routes[0].receive_schema is not None
    assert ws_routes[0].send_schema is not None

    manifest_data = decode_json(ManifestGenerator().generate(routes))
    assert "websocketRoutes" in manifest_data
    assert "ws_rooms_by_room_id" in manifest_data["websocketRoutes"]
    assert manifest_data["websocketRoutes"]["ws_rooms_by_room_id"]["route"] == "/ws/rooms/{room_id:str}"

    ts_out = TypeScriptGenerator().generate(routes)
    assert 'export type WebSocketRouteName = "ws_rooms_by_room_id";' in ts_out
    assert (
        'export declare const websocketRoutes: Record<WebSocketRouteName, { readonly method: "WS"; readonly path: string }>;'
        in ts_out
    )
    assert "export declare const routes: Record<string, { readonly method: string; readonly path: string }>;" in ts_out
    assert "export interface WebSocketRoutePathParams {" in ts_out
    assert "export interface WebSocketChannelPayloads {" in ts_out
    assert "receive: CreateUserInput; send: User" in ts_out
    assert "export declare function wsUrl<K extends WebSocketRouteName>(" in ts_out
    assert "export function wsUrl" not in ts_out
    assert "export const websocketRoutes" not in ts_out

    routes_ts = BuildOrchestrator._render_routes_ts(routes)
    assert '"ws_rooms_by_room_id": { method: "WS", path: "/ws/rooms/{room_id:str}" }' in routes_ts
    assert "export function wsUrl<K extends WebSocketRouteName>(" in routes_ts
    assert "if (v === undefined || v === null) continue;" in routes_ts

    app_module = tmp_path / "ws_codegen_sample_app.py"
    app_module.write_text(
        textwrap.dedent(
            """
            import msgspec
            from vertebra.framework.app import Vertebra
            from vertebra.framework.routing.router import Route

            class User(msgspec.Struct):
                id: int
                name: str

            class ChatInput(msgspec.Struct):
                text: str

            app = Vertebra()

            @app.get("/users/{user_id:int}")
            def get_user(user_id: int) -> User:
                return User(id=user_id, name="Ada")

            async def chat_room(room_id: str, data: ChatInput) -> User:
                return User(id=1, name=f"{room_id}:{data.text}")

            app.add_route(Route(method="WEBSOCKET", path="/ws/rooms/{room_id:str}", handler=chat_room))
            """
        ),
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))

    orch = BuildOrchestrator(
        tmp_path,
        config=BuildConfig(app="ws_codegen_sample_app:app", codegen=True, codegen_output="generated"),
    )
    output_dir = orch.codegen_only()
    generated_types = (output_dir / "types.d.ts").read_text(encoding="utf-8")
    generated_routes = (output_dir / "routes.ts").read_text(encoding="utf-8")

    assert "export declare const routes:" in generated_types
    assert "export declare const websocketRoutes:" in generated_types
    assert "export declare function wsUrl<K extends WebSocketRouteName>(" in generated_types
    assert "export function wsUrl" not in generated_types
    assert "export const websocketRoutes" not in generated_types

    assert "export const routes = {" in generated_routes
    assert "export const websocketRoutes = {" in generated_routes
    assert '"ws_rooms_by_room_id": { method: "WS", path: "/ws/rooms/{room_id:str}" }' in generated_routes
    assert "export function wsUrl<K extends WebSocketRouteName>(" in generated_routes


def test_mcp_and_a2a_mount_deduplicate_trailing_slash_and_sanitize_well_known() -> None:
    """Mounted MCP and A2A routes emit unique routes.ts keys and valid types.d.ts namespaces."""
    app = Vertebra()
    MCPHttpHandler(MCPCore(MCPConfig(path="/mcp"))).mount(app)
    a2a_service = A2AService(A2AConfig(path="/a2a"))
    A2AHttpHandler(a2a_service, bindings=A2ABindingsConfig(http_json_path="/a2a/rest")).mount(app)

    mcp_slash_routes = [route for route in app.routes if route.path == "/mcp/"]
    assert len(mcp_slash_routes) == 4
    assert all(
        route.preserve_trailing_slash and route.opt.get("exclude_from_schema") is True for route in mcp_slash_routes
    )
    mcp_canonical_routes = [route for route in app.routes if route.path == "/mcp"]
    assert len(mcp_canonical_routes) == 4
    assert all(not route.opt.get("exclude_from_schema") for route in mcp_canonical_routes)

    a2a_slash_routes = [route for route in app.routes if route.path == "/a2a/"]
    assert len(a2a_slash_routes) == 2
    assert all(
        route.preserve_trailing_slash and route.opt.get("exclude_from_schema") is True for route in a2a_slash_routes
    )

    routes = RouteCollector().collect(app)
    routes_ts = render_routes_ts(routes)
    types_dts = TypeScriptGenerator().generate(routes)

    entries = _extract_routes_object_entries(routes_ts)
    keys = [key for key, _ in entries]
    assert len(keys) == len(set(keys))

    entry_map = dict(entries)
    for mcp_key in ("post.mcp", "get.mcp", "delete.mcp", "options.mcp"):
        assert keys.count(mcp_key) == 1
        assert entry_map[mcp_key] == "/mcp"

    for a2a_key in ("post.a2a", "options.a2a"):
        assert keys.count(a2a_key) == 1
        assert entry_map[a2a_key] == "/a2a"

    assert entry_map["get.well_known.mcp_json"] == "/.well-known/mcp.json"
    assert entry_map["get.well_known.agent_card_json"] == "/.well-known/agent-card.json"
    assert "export namespace  {" not in types_dts
    _assert_no_duplicate_namespace_types(types_dts)


def test_manual_duplicate_trailing_slash_routes_emit_single_canonical_entry() -> None:
    """Manually registered canonical and trailing-slash routes collapse to one canonical entry regardless of order."""
    app = Vertebra()

    def list_items() -> list[str]:
        return []

    def list_orders() -> list[str]:
        return []

    app.add_route(Route(method="GET", path="/items", handler=list_items, preserve_trailing_slash=True))
    app.add_route(Route(method="GET", path="/items/", handler=list_items, preserve_trailing_slash=True))
    app.add_route(Route(method="GET", path="/orders/", handler=list_orders, preserve_trailing_slash=True))
    app.add_route(Route(method="GET", path="/orders", handler=list_orders, preserve_trailing_slash=True))

    routes = RouteCollector().collect(app)
    routes_ts = render_routes_ts(routes)
    types_dts = TypeScriptGenerator().generate(routes)

    entries = _extract_routes_object_entries(routes_ts)
    keys = [key for key, _ in entries]
    assert keys == ["get.items", "get.orders"]
    assert dict(entries) == {"get.items": "/items", "get.orders": "/orders"}
    assert types_dts.count("export type items =") == 1
    assert types_dts.count("export type orders =") == 1
    _assert_no_duplicate_namespace_types(types_dts)


def test_typescript_generators_defend_against_duplicate_operation_ids_and_empty_segments() -> None:
    """Direct calls to render_routes_ts and TypeScriptGenerator deduplicate keys and skip empty namespace segments."""

    def dummy() -> str:
        return "ok"

    slash_route = RouteMetadata(
        operation_id="get.items",
        handler_fn=dummy,
        source_file=Path("items.py"),
        params={},
        return_type=PrimitiveType("string"),
        path="/items/",
        method="GET",
        handler_name="dummy",
    )
    canonical_route = RouteMetadata(
        operation_id="get.items",
        handler_fn=dummy,
        source_file=Path("items.py"),
        params={},
        return_type=PrimitiveType("string"),
        path="/items",
        method="GET",
        handler_name="dummy",
    )
    malformed_dots_route = RouteMetadata(
        operation_id="get..well_known.mcp",
        handler_fn=dummy,
        source_file=Path("items.py"),
        params={},
        return_type=PrimitiveType("string"),
        path="/.well-known/mcp",
        method="GET",
        handler_name="dummy",
    )

    routes_ts = render_routes_ts([slash_route, canonical_route, malformed_dots_route])
    entries = _extract_routes_object_entries(routes_ts)
    keys = [key for key, _ in entries]
    assert keys.count("get.items") == 1
    assert dict(entries)["get.items"] == "/items"

    types_dts = TypeScriptGenerator().generate([slash_route, canonical_route, malformed_dots_route])
    assert types_dts.count("export type items =") == 1
    assert "export namespace  {" not in types_dts
    _assert_no_duplicate_namespace_types(types_dts)


def test_typescript_generator_deduplicates_duplicate_websocket_channel_keys() -> None:
    """Direct TypeScriptGenerator.generate deduplicates duplicate WebSocket channel keys preferring canonical paths."""

    async def ws_handler(room_id: str) -> str:
        return room_id

    ws_slash = RouteMetadata(
        operation_id="ws.rooms_slash",
        handler_fn=ws_handler,
        source_file=Path("rooms.py"),
        params={"room_id": PrimitiveType("number")},
        return_type=PrimitiveType("string"),
        path="/ws/rooms/{room_id}/",
        method="WEBSOCKET",
        handler_name="ws_handler",
        protocol="websocket",
        channel_key="ws_rooms",
        receive_schema=PrimitiveType("number"),
        send_schema=PrimitiveType("boolean"),
    )
    ws_canonical = RouteMetadata(
        operation_id="ws.rooms",
        handler_fn=ws_handler,
        source_file=Path("rooms.py"),
        params={"room_id": PrimitiveType("string")},
        return_type=PrimitiveType("string"),
        path="/ws/rooms/{room_id}",
        method="WEBSOCKET",
        handler_name="ws_handler",
        protocol="websocket",
        channel_key="ws_rooms",
        receive_schema=PrimitiveType("string"),
        send_schema=PrimitiveType("string"),
    )

    types_dts = TypeScriptGenerator().generate([ws_slash, ws_canonical])
    assert 'export type WebSocketRouteName = "ws_rooms";' in types_dts

    path_params_match = re.search(
        r"export interface WebSocketRoutePathParams \{(.*?)\n\}",
        types_dts,
        flags=re.DOTALL,
    )
    assert path_params_match is not None
    assert path_params_match.group(1).count('"ws_rooms":') == 1
    assert '"ws_rooms": { room_id: string; };' in path_params_match.group(1)

    payloads_match = re.search(
        r"export interface WebSocketChannelPayloads \{(.*?)\n\}",
        types_dts,
        flags=re.DOTALL,
    )
    assert payloads_match is not None
    assert payloads_match.group(1).count('"ws_rooms":') == 1
    assert '"ws_rooms": { receive: string; send: string };' in payloads_match.group(1)

    routes_ts = render_routes_ts([ws_slash, ws_canonical])
    ws_obj_match = re.search(r"export const websocketRoutes = \{(.*?)\} as const;", routes_ts, flags=re.DOTALL)
    assert ws_obj_match is not None
    assert ws_obj_match.group(1).count('"ws_rooms":') == 1
    assert '"ws_rooms": { method: "WS", path: "/ws/rooms/{room_id}" }' in ws_obj_match.group(1)
    ws_params_match = re.search(r"export interface WebSocketRouteParams \{(.*?)\n\}", routes_ts, flags=re.DOTALL)
    assert ws_params_match is not None
    assert ws_params_match.group(1).count('"ws_rooms":') == 1
    assert '"ws_rooms": { readonly room_id: string };' in ws_params_match.group(1)


def test_named_routes_typed_params_and_hidden_opt_in_filtering() -> None:
    """Route.name and opt['vertebra_route'] emit exact routes.ts keys, typed RouteParams, and OpenAPI filtering."""
    app = Vertebra()

    @app.get("/health", name="health.check")
    def health() -> str:
        return "ok"

    @app.get("/users/{id:int}", name="users.detail")
    def get_user(id: int) -> User:
        return User(id=id, name="Ada")

    @app.get("/metrics/{count:i64}/{offset:u64}/{ratio:float}/{score:f64}", name="metrics.sample")
    def sample_metrics(count: int, offset: int, ratio: float, score: float) -> str:
        return f"{count}:{offset}:{ratio}:{score}"

    @app.get("/flags/{enabled:bool}", name="flags.read")
    def read_flag(enabled: bool) -> bool:
        return enabled

    @app.get("/items/{slug}/{uid:uuid}/{filepath:path}", name="items.file")
    def read_item_file(slug: str, uid: str, filepath: str) -> str:
        return f"{slug}/{uid}/{filepath}"

    @app.get("/hidden-only", include_in_schema=False)
    def hidden_only() -> str:
        return "secret"

    @app.get("/hidden-blank-opt", include_in_schema=False, opt={"vertebra_route": "   "})
    def hidden_blank_opt() -> str:
        return "blank"

    @app.post("/internal/hook", include_in_schema=False, opt={"vertebra_route": "internal_hook"})
    def internal_hook() -> str:
        return "hook"

    @app.get("/excluded/opt-in", opt={"exclude_from_schema": True, "vertebra_route": "excluded_opt_in"})
    def excluded_opt_in() -> str:
        return "opt-in"

    routes = RouteCollector().collect(app)
    by_op = {r.operation_id: r for r in routes}

    assert "health.check" in by_op
    assert "users.detail" in by_op
    assert "internal_hook" in by_op
    assert by_op["internal_hook"].include_in_schema is False
    assert "excluded_opt_in" in by_op
    assert by_op["excluded_opt_in"].include_in_schema is False
    assert all(r.path not in {"/hidden-only", "/hidden-blank-opt"} for r in routes)

    routes_ts = render_routes_ts(routes)
    assert '"health.check": Record<string, never>;' in routes_ts
    assert '"users.detail": { readonly id: number };' in routes_ts
    assert (
        '"metrics.sample": { readonly count: number; readonly offset: number; readonly ratio: number; readonly score: number };'
        in routes_ts
    )
    assert '"flags.read": { readonly enabled: boolean };' in routes_ts
    assert '"items.file": { readonly slug: string; readonly uid: string; readonly filepath: string };' in routes_ts
    assert '"internal_hook": { method: "POST", path: "/internal/hook" }' in routes_ts
    assert '"excluded_opt_in": { method: "GET", path: "/excluded/opt-in" }' in routes_ts
    assert "/hidden-only" not in routes_ts
    assert "/hidden-blank-opt" not in routes_ts

    openapi_doc = OpenAPIGenerator().generate(routes)
    assert "/health" in openapi_doc["paths"]
    assert "/users/{id}" in openapi_doc["paths"]
    assert "/hidden-only" not in openapi_doc["paths"]
    assert "/hidden-blank-opt" not in openapi_doc["paths"]
    assert "/internal/hook" not in openapi_doc["paths"]
    assert "/excluded/opt-in" not in openapi_doc["paths"]


def test_non_identifier_explicit_route_names_emit_valid_artifacts() -> None:
    """Non-identifier explicit names remain exact in routes.ts/manifest.json and sanitize in types/validators."""
    app = Vertebra()

    @app.get("/users/{id:int}", name="users:detail")
    def user_detail(id: int) -> User:
        return User(id=id, name="Ada")

    @app.get("/admin", opt={"vertebra_route": "admin/panel"})
    def admin_panel() -> str:
        return "panel"

    @app.delete("/items/{id:int}", name="delete")
    def delete_item(id: int) -> bool:
        return id > 0

    @app.get("/v1/users", opt={"vertebra_route": "users-detail"})
    def v1_users() -> list[str]:
        return []

    routes = RouteCollector().collect(app)

    routes_ts = render_routes_ts(routes)
    entries = dict(_extract_routes_object_entries(routes_ts))
    assert entries["users:detail"] == "/users/{id:int}"
    assert entries["admin/panel"] == "/admin"
    assert entries["delete"] == "/items/{id:int}"
    assert entries["users-detail"] == "/v1/users"

    manifest = decode_json(ManifestGenerator().generate(routes))
    assert set(manifest["routes"]) == {"users:detail", "admin/panel", "delete", "users-detail"}
    assert manifest["routes"]["admin/panel"]["paramsSchema"] == "admin_panelParams"
    assert manifest["routes"]["delete"]["paramsSchema"] == "_deleteParams"
    assert manifest["routes"]["users:detail"]["paramsSchema"] == "users_detail_2Params"
    assert manifest["routes"]["users-detail"]["paramsSchema"] == "users_detailParams"

    types_dts = TypeScriptGenerator().generate(routes)
    assert "export type users_detail =" in types_dts
    assert "export type users_detail_2 =" in types_dts
    assert "export type admin_panel =" in types_dts
    assert "export type _delete =" in types_dts
    assert "export type delete =" not in types_dts
    assert "export type users:detail" not in types_dts
    assert "export type admin/panel" not in types_dts
    _assert_no_duplicate_namespace_types(types_dts)

    zod_out = ZodGenerator().generate(routes)
    assert "export const users_detailParams = z.object({});" in zod_out
    assert "export const users_detailResponse = z.array(z.string());" in zod_out
    assert "export const users_detail_2Params = z.object({id: z.int()});" in zod_out
    assert "export const users_detail_2Response = UserSchema;" in zod_out
    assert "export const admin_panelParams = z.object({});" in zod_out
    assert "export const _deleteParams = z.object({id: z.int()});" in zod_out

    valibot_out = ValibotGenerator().generate(routes)
    assert "export const users_detailParams = v.object({});" in valibot_out
    assert "export const users_detailResponse = v.array(v.string());" in valibot_out
    assert "export const users_detail_2Params = v.object({id: v.pipe(v.number(), v.integer())});" in valibot_out
    assert "export const users_detail_2Response = UserSchema;" in valibot_out
    assert "export const admin_panelParams = v.object({});" in valibot_out
    assert "export const _deleteParams = v.object({id: v.pipe(v.number(), v.integer())});" in valibot_out


def test_explicit_route_name_collision_raises_before_codegen(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Colliding explicit opt['vertebra_route'] or name values raise RouteNameCollisionError before writing files."""
    app = Vertebra()

    @app.get("/first", opt={"vertebra_route": "dup"})
    def first() -> str:
        return "first"

    @app.get("/second", opt={"vertebra_route": "dup"})
    def second() -> str:
        return "second"

    with pytest.raises(RouteNameCollisionError, match="dup"):
        RouteCollector().collect(app)

    mixed_app = Vertebra()

    @mixed_app.get("/named", name="shared_key")
    def named_handler() -> str:
        return "named"

    @mixed_app.get("/hidden", include_in_schema=False, opt={"vertebra_route": "shared_key"})
    def hidden_handler() -> str:
        return "hidden"

    with pytest.raises(RouteNameCollisionError, match="shared_key"):
        RouteCollector().collect(mixed_app)

    app_module = tmp_path / "colliding_routes_app.py"
    app_module.write_text(
        textwrap.dedent(
            """
            from vertebra.framework.app import Vertebra

            app = Vertebra()

            @app.get("/a", opt={"vertebra_route": "dup_artifact"})
            def handler_a() -> str:
                return "a"

            @app.get("/b", opt={"vertebra_route": "dup_artifact"})
            def handler_b() -> str:
                return "b"
            """
        ),
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))

    out_dir = tmp_path / "generated"
    orch = BuildOrchestrator(
        tmp_path,
        config=BuildConfig(app="colliding_routes_app:app", codegen=True, codegen_output="generated"),
    )
    with pytest.raises(RouteNameCollisionError, match="dup_artifact"):
        orch.codegen_only()
    assert not (out_dir / "routes.ts").exists()
    assert not (out_dir / "types.d.ts").exists()


def test_generated_routes_ts_passes_strict_tsc_and_runtime_checks(tmp_path: Path) -> None:
    """Generated populated and empty routes.ts pass strict tsc checks and runtime path-safety tests."""
    repo_root = Path(__file__).resolve().parents[6]
    tsc_bin = repo_root / "src" / "ts" / "vertebra-client" / "node_modules" / ".bin" / "tsc"
    if not tsc_bin.exists():
        pytest.skip("TypeScript compiler binary not installed in src/ts/vertebra-client/node_modules/.bin/tsc")

    app = Vertebra()

    @app.get("/health", name="health")
    def health() -> str:
        return "ok"

    @app.get("/users/{id:int}", name="users:detail")
    def get_user(id: int) -> User:
        return User(id=id, name="Ada")

    @app.get("/flags/{enabled:bool}", name="flags.check")
    def check_flag(enabled: bool) -> bool:
        return enabled

    @app.get("/files/{filepath:path}", name="files.read")
    def read_file(filepath: str) -> str:
        return filepath

    @app.get("/assets/{*asset_path}", name="assets.serve")
    def serve_asset(asset_path: str) -> str:
        return asset_path

    @app.delete("/items/{id:int}", name="delete")
    def delete_item(id: int) -> bool:
        return id > 0

    @app.post("/internal/sync", include_in_schema=False, opt={"vertebra_route": "internal/sync"})
    def internal_sync() -> str:
        return "synced"

    @app.get("/legacy/:id", name="legacy.detail")
    def legacy_detail() -> str:
        return "legacy"

    @app.get("/api/v1:custom", name="api.custom")
    def api_custom() -> str:
        return "custom"

    @app.get("/proto/{toString}", name="proto.key")
    def proto_key(toString: str) -> str:
        return toString

    async def chat_room(room_id: str, data: CreateUserInput) -> User:
        return User(id=1, name=f"{room_id}:{data.name}")

    async def events_stream() -> str:
        return "ok"

    app.add_route(Route(method="WEBSOCKET", path="/ws/rooms/{room_id:str}", handler=chat_room, name="ws:chat"))
    app.add_route(Route(method="WEBSOCKET", path="/ws/events", handler=events_stream, name="ws:events"))

    routes = RouteCollector().collect(app)
    populated_ts = render_routes_ts(routes, csrf_cookie_name="app_csrf", csrf_header_name="x-app-csrf")
    assert 'export const CSRF_COOKIE_NAME = "app_csrf";' in populated_ts
    assert 'export const CSRF_HEADER_NAME = "x-app-csrf";' in populated_ts
    assert '"legacy.detail": { readonly id: string };' in populated_ts
    assert '"api.custom": Record<string, never>;' in populated_ts
    assert '"proto.key": { readonly toString: string };' in populated_ts
    empty_ts = render_routes_ts([])
    assert 'export const CSRF_COOKIE_NAME = "vtb_csrf";' in empty_ts
    assert 'export const CSRF_HEADER_NAME = "x-csrf-token";' in empty_ts
    types_dts = TypeScriptGenerator().generate(routes)

    populated_file = tmp_path / "routes.ts"
    empty_file = tmp_path / "routes_empty.ts"
    types_file = tmp_path / "types.d.ts"
    consumer_file = tmp_path / "consumer.ts"

    populated_file.write_text(populated_ts, encoding="utf-8")
    empty_file.write_text(empty_ts, encoding="utf-8")
    types_file.write_text(types_dts, encoding="utf-8")
    consumer_file.write_text(
        textwrap.dedent(
            """
            import {
              CSRF_COOKIE_NAME,
              CSRF_HEADER_NAME,
              type RouteName,
              createRoutes,
              getRouteNames,
              hasRoute,
              isRoute,
              route,
              toRoute,
              wsUrl,
            } from "./routes.ts";

            const cookieName: string = CSRF_COOKIE_NAME;
            const headerName: string = CSRF_HEADER_NAME;
            const allNames: RouteName[] = getRouteNames();
            const maybeName: RouteName | null = toRoute("/users/42");
            const matched: boolean = isRoute("/users/42", "users:*");
            const checkName: string = "health";
            const narrowed: RouteName | null = hasRoute(checkName) ? checkName : null;
            const a: string = route("health");
            const b: string = route("health", undefined, { query: { verbose: true, skip: null } });
            const c: string = route("users:detail", { id: 42 });
            const d: string = route("flags.check", { enabled: true }, { baseUrl: "https://api.example.com" });
            const e: string = route("files.read", { filepath: "docs/guide.md" });
            const f: string = route("assets.serve", { asset_path: "img/logo.svg" });
            const g: string = route("delete", { id: 9 });
            const h: string = route("internal/sync");
            const i: string = route("legacy.detail", { id: "abc" });
            const j: string = route("api.custom");
            const k: string = route("proto.key", { toString: "safe" });
            const w1: string = wsUrl("ws:chat", { room_id: "lobby" });
            const w2: string = wsUrl("ws:events");
            const client = createRoutes({ baseUrl: "https://api.example.com/" });
            const c1: string = client.route("users:detail", { id: 7 });
            const c2: string = client.wsUrl("ws:chat", { room_id: "general" });

            // @ts-expect-error missing required parameter
            route("users:detail");
            // @ts-expect-error missing required colon parameter
            route("legacy.detail");
            // @ts-expect-error wrong parameter type
            route("users:detail", { id: "not-a-number" });
            // @ts-expect-error unknown route name
            route("does.not.exist");

            void [cookieName, headerName, allNames, maybeName, matched, narrowed, a, b, c, d, e, f, g, h, i, j, k, w1, w2, c1, c2];
            """
        ),
        encoding="utf-8",
    )

    strict_flags = [
        "--noEmit",
        "--strict",
        "--noUncheckedIndexedAccess",
        "--noUnusedLocals",
        "--noUnusedParameters",
        "--noImplicitReturns",
        "--allowImportingTsExtensions",
        "--target",
        "ES2022",
        "--module",
        "ESNext",
    ]
    for target_file in (populated_file, empty_file, types_file, consumer_file):
        proc = subprocess.run(
            [str(tsc_bin), *strict_flags, str(target_file)],
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, f"tsc failed for {target_file.name}:\n{proc.stdout}\n{proc.stderr}"

    bun_bin = shutil.which("bun")
    if bun_bin is not None:
        runtime_check = tmp_path / "runtime_check.ts"
        runtime_check.write_text(
            textwrap.dedent(
                """
                import {
                  CSRF_COOKIE_NAME,
                  CSRF_HEADER_NAME,
                  createRoutes,
                  getRouteNames,
                  hasRoute,
                  isRoute,
                  route,
                  toRoute,
                  wsUrl,
                } from "./routes.ts";

                function assertEqual(actual: string | boolean | null, expected: string | boolean | null): void {
                  if (actual !== expected) {
                    throw new Error(`Expected ${JSON.stringify(expected)}, got ${JSON.stringify(actual)}`);
                  }
                }

                function assertThrows(fn: () => unknown, pattern: RegExp): void {
                  let threw = false;
                  try {
                    fn();
                  } catch (err) {
                    threw = true;
                    const message = err instanceof Error ? err.message : String(err);
                    if (!pattern.test(message)) {
                      throw new Error(`Expected error matching ${pattern}, got ${message}`);
                    }
                  }
                  if (!threw) {
                    throw new Error(`Expected function to throw matching ${pattern}`);
                  }
                }

                assertEqual(CSRF_COOKIE_NAME, "app_csrf");
                assertEqual(CSRF_HEADER_NAME, "x-app-csrf");
                assertEqual(hasRoute("health"), true);
                assertEqual(hasRoute("toString"), false);
                assertEqual(hasRoute("missing"), false);
                assertEqual(getRouteNames().includes("users:detail"), true);
                assertEqual(toRoute("/health"), "health");
                assertEqual(toRoute("https://example.com/users/42?tab=profile#bio"), "users:detail");
                assertEqual(toRoute("/users/not-a-number"), null);
                assertEqual(toRoute("/flags/true"), "flags.check");
                assertEqual(toRoute("/files/docs/guide.md"), "files.read");
                assertEqual(toRoute("/api/v1:custom"), "api.custom");
                assertEqual(isRoute("/users/42", "users:detail"), true);
                assertEqual(isRoute("/users/42", "users:*"), true);
                assertEqual(isRoute("/users/42", "*"), true);
                assertEqual(isRoute("/users/42", "flags.*"), false);
                assertEqual(isRoute("/nonexistent", "*"), false);
                assertEqual(route("health"), "/health");
                assertEqual(
                  route("health", undefined, { query: { a: "1", b: 2, c: true, d: null, e: undefined } }),
                  "/health?a=1&b=2&c=true",
                );
                assertEqual(route("users:detail", { id: 42 }), "/users/42");
                assertEqual(route("flags.check", { enabled: false }), "/flags/false");
                assertEqual(route("files.read", { filepath: "docs/my file.md" }), "/files/docs/my%20file.md");
                assertEqual(route("assets.serve", { asset_path: "img/2026/hero image.png" }), "/assets/img/2026/hero%20image.png");
                assertEqual(route("legacy.detail", { id: "abc 1" }), "/legacy/abc%201");
                assertEqual(route("api.custom"), "/api/v1:custom");
                assertEqual(route("proto.key", { toString: "safe" }), "/proto/safe");
                assertEqual(wsUrl("ws:chat", { room_id: "room 1" }, { baseUrl: "https://example.com/" }), "wss://example.com/ws/rooms/room%201");
                assertEqual(wsUrl("ws:events", undefined, { baseUrl: "http://localhost:8000" }), "ws://localhost:8000/ws/events");

                const api = createRoutes({ baseUrl: "https://api.example.com/" });
                assertEqual(api.route("users:detail", { id: 7 }), "https://api.example.com/users/7");
                assertEqual(
                  api.route("users:detail", { id: 7 }, { baseUrl: "https://override.example.com" }),
                  "https://override.example.com/users/7",
                );
                assertEqual(api.wsUrl("ws:chat", { room_id: "lobby" }), "wss://api.example.com/ws/rooms/lobby");

                assertThrows(() => route("files.read", { filepath: "docs/../secret" }), /traversal/i);
                assertThrows(() => route("files.read", { filepath: "docs/%2e%2e/secret" }), /traversal/i);
                assertThrows(() => route("files.read", { filepath: "docs/%2E/secret" }), /traversal/i);
                assertThrows(() => route("files.read", { filepath: "" }), /empty segment/i);
                assertThrows(() => route("files.read", { filepath: "/docs/intro.md" }), /empty segment/i);
                assertThrows(() => route("files.read", { filepath: "docs//intro.md" }), /empty segment/i);
                assertThrows(() => route("files.read", { filepath: "docs/intro.md/" }), /empty segment/i);
                assertThrows(() => wsUrl("ws:chat", { room_id: ".." }), /Invalid path parameter/i);
                assertThrows(() => wsUrl("ws:chat", { room_id: "%2e%2e" }), /Invalid path parameter/i);
                assertThrows(() => wsUrl("ws:chat", { room_id: "." }), /Invalid path parameter/i);
                assertThrows(() => (route as (n: string, p?: Record<string, string>) => string)("users:detail", {}), /Missing required path parameter/i);
                assertThrows(() => (route as (n: string, p?: Record<string, string>) => string)("proto.key", {}), /Missing required path parameter "toString"/);
                assertThrows(() => (route as (n: string) => string)("toString"), /Unknown route: toString/);
                assertThrows(() => (wsUrl as (n: string) => string)("toString"), /Unknown WebSocket route: toString/);
                """
            ),
            encoding="utf-8",
        )
        bun_proc = subprocess.run(
            [bun_bin, "run", str(runtime_check)],
            capture_output=True,
            text=True,
            check=False,
        )
        assert bun_proc.returncode == 0, f"bun runtime check failed:\n{bun_proc.stdout}\n{bun_proc.stderr}"


def _extract_routes_object_entries(routes_ts: str) -> list[tuple[str, str]]:
    """Return ``(operation_id, path)`` pairs from the ``export const routes`` block."""
    match = re.search(r"export const routes = \{(.*?)\} as const;", routes_ts, flags=re.DOTALL)
    assert match is not None
    return re.findall(r'^\s*"([^"]+)":\s*\{[^}]*path:\s*"([^"]+)"', match.group(1), flags=re.MULTILINE)


def _assert_no_duplicate_namespace_types(types_dts: str) -> None:
    """Assert that no namespace scope declares duplicate ``export type`` identifiers or empty names."""
    assert re.search(r"export namespace\s*\{", types_dts) is None
    stack: list[tuple[str, set[str]]] = []
    for raw_line in types_dts.splitlines():
        line = raw_line.strip()
        ns_match = re.match(r"^export namespace\s+([A-Za-z_$][A-Za-z0-9_$]*)\s*\{$", line)
        if ns_match is not None:
            stack.append((ns_match.group(1), set()))
            continue
        type_match = re.match(r"^export type\s+([A-Za-z_$][A-Za-z0-9_$]*)\s*=", line)
        if type_match is not None and stack:
            type_name = type_match.group(1)
            scope_name, seen = stack[-1]
            assert type_name not in seen, f"Duplicate export type {type_name!r} in namespace {scope_name!r}"
            seen.add(type_name)
            continue
        if line == "}" and stack:
            stack.pop()


class _RoomService:
    def handle(self, room_id: int) -> str:
        return str(room_id)


def _websocket_route_metadata(app: Vertebra) -> RouteMetadata:
    (meta,) = [route for route in RouteCollector().collect(app) if route.protocol == "websocket"]
    return meta


def test_websocket_routes_route_uses_receives_and_sends() -> None:
    app = Vertebra()

    @app.websocket("/rooms/{room_id:int}", receives=CreateUserInput, sends=User)
    async def room(socket: WebSocket, room_id: int, data: str = "") -> None:
        await socket.accept()

    meta = _websocket_route_metadata(app)
    ts_out = TypeScriptGenerator().generate([meta])

    assert meta.receive_schema is not None
    assert meta.send_schema is not None
    assert "receive: CreateUserInput; send: User" in ts_out
    assert set(meta.params) == {"room_id", "data"}


def test_websocket_routes_route_excludes_socket_and_dependencies() -> None:
    app = Vertebra(dependencies={_RoomService: Provider(_RoomService, key=_RoomService)})

    @app.websocket("/rooms/{room_id:int}")
    async def room(
        socket: WebSocket,
        room_id: int,
        rooms: TypeDependency[_RoomService],
        auth: WebSocketConnectAuthorization | None = None,
    ) -> None:
        await socket.accept()

    meta = _websocket_route_metadata(app)

    assert list(meta.params) == ["room_id"]
    assert meta.receive_schema is None
    assert meta.send_schema is None


def test_message_shaped_websocket_route_keeps_inference() -> None:
    app = Vertebra()

    async def chat_room(room_id: str, data: CreateUserInput) -> User:
        return User(id=1, name=f"{room_id}:{data.name}")

    app.add_route(Route(method="WS", path="/ws/rooms/{room_id:str}", handler=chat_room))
    meta = _websocket_route_metadata(app)

    assert list(meta.params) == ["room_id"]
    assert "receive: CreateUserInput; send: User" in TypeScriptGenerator().generate([meta])


@pytest.mark.parametrize(
    (
        "proto_source",
        "expected_messages",
        "expected_enums",
        "expected_services",
        "expected_field_checks",
    ),
    [
        (
            """
            syntax = "proto3";
            package acme.nested.v1;

            option (custom_file_opt) = {
              description: "brace { inside } string // and ;"
              nested: { a: 1; b: 2; }
            };

            message Outer {
              option (msg_opt) = {
                note: "keep { outer } intact"
              };
              reserved 10, 11 to 15;
              reserved "legacy_field";

              message Inner {
                string label = 1;
                int64 weight = 2;
              }

              enum Status {
                option allow_alias = true;
                STATUS_UNSPECIFIED = 0;
                STATUS_READY = 1;
              }

              oneof selection {
                Inner inner_choice = 1;
                string raw_choice = 2 [(rules).string = { min_len: 1 }];
              }

              Status status = 3;
              string tail = 4;
            }

            service NestedService {
              rpc Inspect (Outer) returns (Outer.Inner) {
                option (google.api.http) = {
                  post: "/v1/inspect/{id}"
                  body: "*"
                };
              }
              rpc Ping (Outer.Inner) returns (Outer);
            }
            """,
            {"Inner", "Outer"},
            {"Status": ("STATUS_UNSPECIFIED", "STATUS_READY")},
            {"NestedService": ("Inspect", "Ping")},
            {
                "Outer": {
                    "inner_choice": ("Inner", True),
                    "raw_choice": ("string", True),
                    "status": ("Status", False),
                    "tail": ("string", False),
                },
                "Inner": {
                    "label": ("string", False),
                    "weight": ("int64", False),
                },
            },
        ),
        (
            """
            syntax = "proto3";
            package acme.collision.v1;

            message OuterA {
              message Item {
                string code = 1;
              }
              enum Kind {
                KIND_UNSPECIFIED = 0;
                KIND_A = 1;
              }
              Item item = 1;
              Kind kind = 2;
            }

            message OuterB {
              message Item {
                int64 qty = 1;
              }
              enum Kind {
                KIND_UNSPECIFIED = 0;
                KIND_B = 1;
              }
              Item item = 1;
              OuterA.Item from_a = 2;
              Kind kind = 3;
            }

            service InventoryService {
              rpc SyncA (OuterA) returns (OuterB) {
                option (rpc_opt) = { path: "/sync/{scope}"; };
              }
            }
            """,
            {"OuterA_Item", "OuterA", "OuterB_Item", "OuterB"},
            {
                "OuterA_Kind": ("KIND_UNSPECIFIED", "KIND_A"),
                "OuterB_Kind": ("KIND_UNSPECIFIED", "KIND_B"),
            },
            {"InventoryService": ("SyncA",)},
            {
                "OuterA": {
                    "item": ("OuterA_Item", False),
                    "kind": ("OuterA_Kind", False),
                },
                "OuterB": {
                    "item": ("OuterB_Item", False),
                    "from_a": ("OuterA_Item", False),
                    "kind": ("OuterB_Kind", False),
                },
            },
        ),
    ],
)
def test_protobuf_parser_nested_blocks_oneof_options_and_stubs(
    tmp_path: Path,
    proto_source: str,
    expected_messages: set[str],
    expected_enums: dict[str, tuple[str, ...]],
    expected_services: dict[str, tuple[str, ...]],
    expected_field_checks: dict[str, dict[str, tuple[str, bool]]],
) -> None:
    """Verify ProtobufParser handles nested blocks, collisions, oneof, options, and emits valid Python identifiers."""
    spec = ProtobufParser.parse(proto_source)

    assert set(spec.messages) == expected_messages
    assert all(name.isidentifier() and "." not in name for name in spec.messages)
    assert all(name.isidentifier() and "." not in name for name in spec.enums)
    assert spec.enums == expected_enums
    assert set(spec.declared_types) == expected_messages

    for svc_name, method_names in expected_services.items():
        assert svc_name in spec.services
        assert tuple(m.name for m in spec.services[svc_name].methods) == method_names

    for msg_name, field_expectations in expected_field_checks.items():
        field_map = {f.name: f for f in spec.messages[msg_name].fields}
        for fname, (expected_type, expected_opt) in field_expectations.items():
            assert field_map[fname].proto_type == expected_type
            assert field_map[fname].optional is expected_opt

    stubs_code = ProtobufGenerator.generate_python_stubs(proto_source)
    for msg_name in expected_messages:
        assert f"class {msg_name}(msgspec.Struct" in stubs_code
    assert "class OuterA.Item" not in stubs_code
    assert "class OuterB.Item" not in stubs_code
    assert "class Outer.Inner" not in stubs_code

    stub_path = tmp_path / "nested_stubs.py"
    stub_path.write_text(stubs_code, encoding="utf-8")
    loaded_module = runpy.run_path(str(stub_path))
    for msg_name in expected_messages:
        assert msg_name in loaded_module

    runtime_structs = ProtobufGenerator.load_runtime_types(proto_source)
    assert set(runtime_structs) == expected_messages
    for msg_name, struct_cls in runtime_structs.items():
        assert struct_cls.__name__ == msg_name


@pytest.mark.parametrize(
    "malformed_proto",
    [
        'syntax = "proto3";\nmessage Unclosed {\n  string name = 1;\n',
        'syntax = "proto3";\nmessage ExtraClose {\n  string name = 1;\n}\n}\n',
        'syntax = "proto3";\nmessage NestedBroken {\n  message Inner {\n    string x = 1;\n}\n',
        'syntax = "proto3";\nservice BrokenSvc {\n  rpc Call (Req) returns (Resp) {\n    option (x) = { a: 1;\n  }\n',
    ],
)
def test_protobuf_parser_rejects_unbalanced_braces(malformed_proto: str) -> None:
    """Verify ProtobufParser raises ValueError on unbalanced braces rather than silently truncating."""
    with pytest.raises(ValueError, match="Unbalanced"):
        ProtobufParser.parse(malformed_proto)


def _load_stub_module(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, name: str, source: str) -> Any:
    """Write generated stub source to disk and import it into sys.modules for forward-ref resolution."""
    stub_path = tmp_path / f"{name}.py"
    stub_path.write_text(source, encoding="utf-8")
    spec = importlib.util.spec_from_file_location(name, stub_path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, name, module)
    spec.loader.exec_module(module)
    return module


def test_protobuf_stubs_and_runtime_types_enums_maps_and_keywords(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify enums, non-string map keys, and Python keyword field names work in stubs and runtime types."""
    proto_source = """
    syntax = "proto3";
    package demo.v1;

    enum Priority {
      PRIORITY_UNSPECIFIED = 0;
      HIGH = 1;
      LOW = 2;
    }

    message Envelope {
      string from = 1;
      Priority priority = 2;
      optional string class = 3;
      repeated int32 global = 4;
      map<int32, Priority> by_code = 5;
      map<bool, string> flags = 6;
      map<int64, Target> targets = 7;
      map<uint32, string> return = 8;
    }

    message Target {
      string label = 1;
    }
    """

    stubs = ProtobufGenerator.generate_python_stubs(proto_source)
    assert "class Priority(enum.StrEnum):" in stubs
    assert stubs.index("class Priority(enum.StrEnum):") < stubs.index("class Envelope(")
    assert "dict[int, Priority]" in stubs
    assert "dict[bool, str]" in stubs
    assert "'dict[int, Target]'" in stubs
    assert "from_: str = msgspec.field(name='from')" in stubs
    assert "class_: str | None = msgspec.field(default=None, name='class')" in stubs
    assert "global_: list[int] = msgspec.field(default_factory=list, name='global')" in stubs
    assert "return_: dict[int, str] = msgspec.field(default_factory=dict, name='return')" in stubs

    mod = _load_stub_module(tmp_path, monkeypatch, "_test_demo_stubs", stubs)

    assert issubclass(mod.Priority, enum.StrEnum)
    assert mod.Envelope.__annotations__["priority"] is mod.Priority
    decoded_stub = msgspec.convert(
        {
            "from": "alice",
            "priority": "HIGH",
            "class": "vip",
            "global": [1, 2],
            "by_code": {10: "LOW"},
            "flags": {True: "on"},
            "targets": {99: {"label": "west"}},
            "return": {7: "ok"},
        },
        type=mod.Envelope,
    )
    assert decoded_stub.from_ == "alice"
    assert decoded_stub.priority is mod.Priority.HIGH
    assert decoded_stub.class_ == "vip"
    assert decoded_stub.global_ == [1, 2]
    assert decoded_stub.by_code == {10: mod.Priority.LOW}
    assert decoded_stub.flags == {True: "on"}
    assert decoded_stub.targets == {99: mod.Target(label="west")}
    assert decoded_stub.return_ == {7: "ok"}

    with pytest.raises(msgspec.ValidationError):
        msgspec.convert({"from": "alice", "priority": "INVALID"}, type=mod.Envelope)

    runtime = ProtobufGenerator.load_runtime_types(proto_source)
    assert set(runtime) == {"Envelope", "Target"}
    env_cls: Any = runtime["Envelope"]
    target_cls: Any = runtime["Target"]
    field_types = {f.name: f.type for f in msgspec.structs.fields(env_cls)}
    priority_enum = field_types["priority"]
    assert issubclass(priority_enum, enum.StrEnum)
    assert field_types["by_code"] == dict.__class_getitem__((int, priority_enum))
    assert field_types["flags"] == dict[bool, str]
    assert field_types["targets"] == dict.__class_getitem__((int, target_cls))
    assert field_types["return_"] == dict[int, str]

    decoded_rt: Any = msgspec.convert(
        {
            "from": "bob",
            "priority": "LOW",
            "class": "std",
            "global": [3],
            "by_code": {1: "HIGH"},
            "flags": {False: "off"},
            "targets": {42: {"label": "east"}},
            "return": {2: "done"},
        },
        type=env_cls,
    )
    assert decoded_rt.from_ == "bob"
    assert decoded_rt.priority == "LOW"
    assert decoded_rt.targets == {42: target_cls(label="east")}
    assert decoded_rt.return_ == {2: "done"}

    with pytest.raises(msgspec.ValidationError):
        msgspec.convert({"from": "bob", "priority": "NOT_A_MEMBER"}, type=env_cls)


def test_protobuf_transitive_forward_refs_and_cycles_in_ir_and_runtime(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify A -> B -> C forward refs resolve transitively and cyclic messages terminate cleanly."""
    proto_source = """
    syntax = "proto3";
    package refs.v1;

    message A {
      B b = 1;
    }

    message B {
      C c = 1;
    }

    message C {
      string leaf = 1;
    }

    message CycleA {
      optional CycleB other = 1;
    }

    message CycleB {
      optional CycleA back = 1;
    }
    """

    spec = ProtobufParser.parse(proto_source)
    a_b = spec.declared_types["A"].fields["b"]
    assert isinstance(a_b, ObjectType)
    assert a_b.name == "B"
    b_c = a_b.fields["c"]
    assert isinstance(b_c, ObjectType)
    assert b_c.name == "C"
    assert b_c.fields["leaf"] == PrimitiveType("string")

    cycle_a_other: Any = spec.declared_types["CycleA"].fields["other"]
    cycle_b_back: Any = spec.declared_types["CycleB"].fields["back"]
    assert any(isinstance(v, ObjectType) and v.name == "CycleB" for v in cycle_a_other.variants)
    resolved_cycle_b = next(v for v in cycle_a_other.variants if isinstance(v, ObjectType))
    resolved_cycle_b_back: Any = resolved_cycle_b.fields["back"]
    assert any(isinstance(v, NamedTypeRef) and v.name == "CycleA" for v in resolved_cycle_b_back.variants)
    assert any(isinstance(v, ObjectType) and v.name == "CycleA" for v in cycle_b_back.variants)

    stubs = ProtobufGenerator.generate_python_stubs(proto_source)
    mod = _load_stub_module(tmp_path, monkeypatch, "_test_refs_stubs", stubs)
    decoded_stub_a = msgspec.convert({"b": {"c": {"leaf": "ok"}}}, type=mod.A)
    assert decoded_stub_a.b.c.leaf == "ok"

    runtime = ProtobufGenerator.load_runtime_types(proto_source)
    a_fields = {f.name: f.type for f in msgspec.structs.fields(runtime["A"])}
    b_fields = {f.name: f.type for f in msgspec.structs.fields(runtime["B"])}
    assert a_fields["b"] is runtime["B"]
    assert b_fields["c"] is runtime["C"]

    decoded_a: Any = msgspec.convert({"b": {"c": {"leaf": "deep"}}}, type=runtime["A"])
    assert decoded_a.b.c.leaf == "deep"

    decoded_cycle: Any = msgspec.convert({"other": {"back": {"other": None}}}, type=runtime["CycleA"])
    assert decoded_cycle.other is not None
    assert decoded_cycle.other.back is not None
    assert decoded_cycle.other.back.other is None


def test_typescript_visible_params_method_aware_to_route_catchalls_and_repeated_query(tmp_path: Path) -> None:
    """Strict TS compilation and runtime checks for toRoute(url, method), catch-alls, repeated queries, and binary types."""
    import shutil
    import subprocess
    from typing import Annotated

    from vertebra.build.codegen.markers import ParameterKwarg
    from vertebra.utils.serializers import encode_json

    app = Vertebra()

    @app.get("/items/{item_id:int}")
    def get_item(
        item_id: int,
        trace: Annotated[str, ParameterKwarg(param_type="header", name="X-Trace-Id")],
        payload: bytes = b"",
        hidden: Annotated[str, ParameterKwarg(include_in_schema=False)] = "secret",
    ) -> bytes:
        _ = (item_id, trace, hidden)
        return payload

    @app.post("/items/{item_id:int}")
    def update_item(item_id: int) -> str:
        return str(item_id)

    @app.get("/files/{*rest}")
    def get_star_file(rest: str) -> str:
        return rest

    @app.get("/docs/<path:doc_path>")
    def get_angle_doc(doc_path: str) -> str:
        return doc_path

    routes = RouteCollector().collect(app)
    types_dts = TypeScriptGenerator().generate(routes)
    assert '"X-Trace-Id": string;' in types_dts
    assert "payload?: Uint8Array;" in types_dts
    assert "hidden" not in types_dts

    routes_ts = render_routes_ts(routes)
    assert "} as const;" in routes_ts

    repo_root = Path(__file__).resolve().parents[6]
    node_modules = repo_root / "src" / "ts" / "vertebra-client" / "node_modules"
    local_tsc = node_modules / ".bin" / "tsc"
    if shutil.which("bun") is None or not local_tsc.is_file():
        pytest.skip("Requires bun and local tsc in src/ts/vertebra-client/node_modules")

    (tmp_path / "routes.ts").write_text(routes_ts, encoding="utf-8")
    (tmp_path / "types.d.ts").write_text(types_dts, encoding="utf-8")
    consumer = """\
import { route, toRoute, isRoute } from "./routes.ts";

if (toRoute("/items/42") !== "get.items.by_item_id") {
  throw new Error("Expected GET preference when method omitted");
}
if (toRoute("/items/42", "post") !== "post.items.by_item_id") {
  throw new Error("Expected POST match when method provided");
}
if (toRoute("/items/42", "DELETE") !== null) {
  throw new Error("Expected null for unmatched method");
}
if (!isRoute("/items/42", "post.*", "POST")) {
  throw new Error("Expected isRoute method filter match");
}
const starUrl = route("get.files.by_rest", { rest: "a b/c/d.txt" }, { query: { tag: ["one", "two"], q: "ok" } });
if (starUrl !== "/files/a%20b/c/d.txt?tag=one&tag=two&q=ok") {
  throw new Error(`Unexpected star URL: ${starUrl}`);
}
if (toRoute("/files/a/b/c") !== "get.files.by_rest") {
  throw new Error("Expected star catch-all match");
}
if (toRoute("/docs/guide/intro") !== "get.docs.by_doc_path") {
  throw new Error("Expected angle catch-all match");
}
for (const bad of ["", ".", "..", "a//b", "a/../b"]) {
  let threw = false;
  try {
    route("get.files.by_rest", { rest: bad });
  } catch {
    threw = true;
  }
  if (!threw) {
    throw new Error(`Expected rejection for invalid catch-all segment ${JSON.stringify(bad)}`);
  }
}
"""
    (tmp_path / "verify.ts").write_text(consumer, encoding="utf-8")
    tsconfig = {
        "compilerOptions": {
            "target": "ES2022",
            "module": "ESNext",
            "moduleResolution": "Bundler",
            "strict": True,
            "noEmit": True,
            "allowImportingTsExtensions": True,
            "skipLibCheck": True,
        },
        "include": ["routes.ts", "types.d.ts", "verify.ts"],
    }
    (tmp_path / "tsconfig.json").write_text(encode_json(tsconfig), encoding="utf-8")
    tsc_res = subprocess.run(
        [str(local_tsc), "--project", str(tmp_path / "tsconfig.json")],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )
    assert tsc_res.returncode == 0, f"tsc failed:\n{tsc_res.stdout}\n{tsc_res.stderr}"
    bun_res = subprocess.run(
        ["bun", "run", str(tmp_path / "verify.ts")],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )
    assert bun_res.returncode == 0, f"bun failed:\n{bun_res.stdout}\n{bun_res.stderr}"
