"""Tests for shared validator emitter inputs, WebSocket directions, and recursion detection."""

from pathlib import Path
from typing import Annotated

import msgspec

from vertebra.build.codegen._ir import NamedTypeRef, ObjectType, PrimitiveType
from vertebra.build.codegen.markers import ParameterKwarg
from vertebra.build.codegen.metadata import RouteCollector, RouteMetadata
from vertebra.build.codegen.valibot import ValibotGenerator
from vertebra.build.codegen.zod import ZodGenerator
from vertebra.framework.app import Vertebra
from vertebra.framework.routing.router import Route, WebSocketRouteOptions


class ClientEvent(msgspec.Struct):
    kind: str


class ServerEvent(msgspec.Struct):
    ok: bool


def test_validators_share_visible_inputs_and_emit_declared_socket_directions() -> None:
    """Zod and Valibot exclude hidden parameters and emit Receive/Send only when declared."""
    app = Vertebra()

    @app.get("/search")
    def search(
        query: Annotated[str, ParameterKwarg(name="q")],
        hidden: Annotated[str, ParameterKwarg(include_in_schema=False)] = "secret",
    ) -> str:
        return f"{query}:{hidden}"

    async def recv_only(room: str) -> None:
        _ = room

    async def send_only(room: str) -> None:
        _ = room

    app.add_route(
        Route(
            method="WEBSOCKET",
            path="/ws/in/{room}",
            handler=recv_only,
            name="ws_in",
            websocket=WebSocketRouteOptions(receives=ClientEvent),
        )
    )
    app.add_route(
        Route(
            method="WEBSOCKET",
            path="/ws/out/{room}",
            handler=send_only,
            name="ws_out",
            websocket=WebSocketRouteOptions(sends=ServerEvent),
        )
    )

    routes = RouteCollector().collect(app)
    for gen in (ZodGenerator(), ValibotGenerator()):
        output = gen.generate(routes)
        assert "hidden" not in output
        assert "q:" in output
        assert "export const ws_inReceive =" in output
        assert "export const ws_inSend =" not in output
        assert "export const ws_outSend =" in output
        assert "export const ws_outReceive =" not in output


def test_validators_detect_self_mutual_and_acyclic_references() -> None:
    """Self and mutual cycles emit lazy references and structural aliases; acyclic refs stay direct."""
    leaf = ObjectType(fields={"id": PrimitiveType("string")}, name="Leaf", origin="m.Leaf")
    mutual_a = ObjectType(
        fields={"b": NamedTypeRef("MutualB", origin="m.MutualB"), "leaf": leaf},
        name="MutualA",
        optional_fields={"b"},
        origin="m.MutualA",
    )
    mutual_b = ObjectType(
        fields={"a": NamedTypeRef("MutualA", origin="m.MutualA")},
        name="MutualB",
        optional_fields={"a"},
        origin="m.MutualB",
    )

    def fn() -> None:
        return None

    routes = [
        RouteMetadata(
            operation_id="get.graph",
            handler_fn=fn,
            source_file=Path("g.py"),
            params={"b": mutual_b},
            return_type=mutual_a,
            path="/graph",
            method="GET",
            handler_name="fn",
        )
    ]

    zod_out = ZodGenerator().generate(routes)
    assert "export type MutualA =" in zod_out
    assert "export type MutualB =" in zod_out
    assert "z.lazy(() => MutualBSchema)" in zod_out
    assert "z.lazy(() => MutualASchema)" in zod_out
    assert "z.lazy(() => LeafSchema)" not in zod_out
    assert "leaf: LeafSchema" in zod_out

    valibot_out = ValibotGenerator().generate(routes)
    assert "export type MutualA =" in valibot_out
    assert "export type MutualB =" in valibot_out
    assert "v.lazy(() => MutualBSchema)" in valibot_out
    assert "v.lazy(() => MutualASchema)" in valibot_out
    assert "v.lazy(() => LeafSchema)" not in valibot_out
    assert "leaf: LeafSchema" in valibot_out
