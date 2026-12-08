"""Tests for route-driven TypeScript and bidirectional Protobuf v3 generation."""

import asyncio
import re
import textwrap
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import msgspec
import pytest

from vertebra.agent.a2a import A2ABindingsConfig, A2AConfig, A2AHttpHandler, A2AService
from vertebra.agent.mcp import MCPConfig, MCPCore, MCPHttpHandler
from vertebra.build._config import BuildConfig
from vertebra.build._orchestrator import BuildOrchestrator
from vertebra.build.codegen._ir import PrimitiveType
from vertebra.build.codegen._manifest import ManifestGenerator
from vertebra.build.codegen._metadata import RouteCollector, RouteMetadata
from vertebra.build.codegen._typescript import TypeScriptGenerator, format_typescript, render_routes_ts
from vertebra.build.codegen.openapi import OpenAPIGenerator
from vertebra.build.codegen.protobuf import ProtobufGenerator, ProtobufParser
from vertebra.build.codegen.valibot import ValibotGenerator
from vertebra.build.codegen.zod import ZodGenerator
from vertebra.framework._app import Vertebra
from vertebra.framework._router import Route
from vertebra.framework.procedures import ProcedureRouter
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
            from vertebra.framework._app import Vertebra
            from vertebra.framework._router import Route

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

    def list_items_slash() -> list[str]:
        return []

    def list_orders_slash() -> list[str]:
        return []

    def list_orders() -> list[str]:
        return []

    app.add_route(Route(method="GET", path="/items", handler=list_items, preserve_trailing_slash=True))
    app.add_route(Route(method="GET", path="/items/", handler=list_items_slash, preserve_trailing_slash=True))
    app.add_route(Route(method="GET", path="/orders/", handler=list_orders_slash, preserve_trailing_slash=True))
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
    assert routes_ts.count('"ws_rooms":') == 1
    assert '"ws_rooms": { method: "WS", path: "/ws/rooms/{room_id}" }' in routes_ts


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
