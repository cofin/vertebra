"""Tests for route manifest generation."""

from pathlib import Path
from typing import Annotated

import msgspec
import pytest

from vertebra.build.codegen._ir import ObjectType, PrimitiveType
from vertebra.build.codegen._manifest import ManifestGenerator
from vertebra.build.codegen.markers import ParameterKwarg
from vertebra.build.codegen.metadata import RouteCollector, RouteMetadata
from vertebra.framework.app import Vertebra
from vertebra.framework.routing.router import Route, WebSocketRouteOptions
from vertebra.utils.serializers import decode_json


class InboundMsg(msgspec.Struct):
    text: str


class OutboundMsg(msgspec.Struct):
    echo: str


def test_manifest_uses_route_metadata() -> None:
    app = Vertebra()

    @app.get("/hello")
    def hello() -> str:
        return "world"

    routes = RouteCollector().collect(app)
    output = ManifestGenerator().generate(routes)
    data = decode_json(output)

    assert data["version"] == 2
    entry = data["routes"]["get.hello"]
    assert entry["method"] == "GET"
    assert entry["route"] == "/hello"
    assert entry["paramsSchema"] == "get_helloParams"
    assert entry["responseSchema"] == "get_helloResponse"
    assert entry["parameters"] == []


def test_manifest_handles_multiple_routes() -> None:
    app = Vertebra()

    @app.get("/items")
    def list_items() -> list[str]:
        return []

    @app.post("/items")
    def create_item(name: str) -> str:
        return name

    routes = RouteCollector().collect(app)
    data = decode_json(ManifestGenerator().generate(routes))

    assert len(data["routes"]) == 2
    assert "get.items" in data["routes"]
    assert "post.items" in data["routes"]


def test_manifest_emits_parameters_aliases_component_and_websocket_directions() -> None:
    app = Vertebra()

    def page_view(
        item_id: int,
        trace_id: Annotated[str, ParameterKwarg(param_type="header", name="X-Trace-Id")],
        limit: int = 10,
        secret: Annotated[str, ParameterKwarg(include_in_schema=False)] = "x",
    ) -> str:
        return f"{item_id}:{trace_id}:{limit}:{secret}"

    app.add_route(Route(method="GET", path="/pages/{item_id}", handler=page_view, opt={"component": "Pages/Detail"}))

    def hidden_route() -> str:
        return "hidden"

    app.add_route(Route(method="GET", path="/internal", handler=hidden_route, include_in_schema=False, name="internal"))

    async def chat_ws(room: str) -> None:
        _ = room

    app.add_route(
        Route(
            method="WEBSOCKET",
            path="/ws/chat/{room}",
            handler=chat_ws,
            name="chat_room",
            websocket=WebSocketRouteOptions(receives=InboundMsg, sends=OutboundMsg),
        )
    )

    routes = RouteCollector().collect(app)
    data = decode_json(ManifestGenerator().generate(routes))

    assert data["version"] == 2
    assert "internal" not in data["routes"]

    page_entry = data["routes"]["get.pages.by_item_id"]
    assert page_entry["component"] == "Pages/Detail"
    assert page_entry["parameters"] == [
        {"location": "path", "name": "item_id", "required": True},
        {"location": "header", "name": "X-Trace-Id", "required": True},
        {"location": "query", "name": "limit", "required": False},
    ]

    ws_entry = data["websocketRoutes"]["chat_room"]
    assert ws_entry["receiveSchema"] == "{ text: string; }"
    assert ws_entry["sendSchema"] == "{ echo: string; }"
    assert ws_entry["parameters"] == [{"location": "path", "name": "room", "required": True}]


@pytest.mark.parametrize(
    ("opt", "expected_present"),
    [
        ({}, False),
        ({"type_gen": True}, True),
        ({"vertebra_route": "internal:hook"}, True),
        ({"exclude_from_schema": True, "type_gen": True}, True),
        ({"vertebra_route": "   "}, False),
    ],
)
def test_manifest_honors_explicit_opt_in_for_hidden_routes(opt: dict[str, object], expected_present: bool) -> None:
    """ManifestGenerator includes hidden routes only when explicitly opted in via vertebra_route or type_gen=True."""
    app = Vertebra()

    def hidden_endpoint() -> str:
        return "ok"

    app.add_route(
        Route(
            method="POST",
            path="/internal/hook",
            handler=hidden_endpoint,
            name="internal.hook",
            include_in_schema=False,
            opt=opt,
        )
    )

    routes = RouteCollector().collect(app)
    data = decode_json(ManifestGenerator().generate(routes))
    expected_key = str(opt["vertebra_route"]) if opt.get("vertebra_route") == "internal:hook" else "internal.hook"
    assert (expected_key in data["routes"]) is expected_present


def test_manifest_rejects_duplicate_operation_and_channel_keys() -> None:
    def h1() -> str:
        return "a"

    def h2() -> str:
        return "b"

    dup_ops = [
        RouteMetadata(
            operation_id="dup.op",
            handler_fn=h1,
            source_file=Path("a.py"),
            params={},
            return_type=PrimitiveType("string"),
            path="/a",
            method="GET",
            handler_name="h1",
        ),
        RouteMetadata(
            operation_id="dup.op",
            handler_fn=h2,
            source_file=Path("b.py"),
            params={},
            return_type=PrimitiveType("string"),
            path="/b",
            method="GET",
            handler_name="h2",
        ),
    ]
    with pytest.raises(ValueError, match="dup.op"):
        ManifestGenerator().generate(dup_ops)

    dup_ws = [
        RouteMetadata(
            operation_id="ws.one",
            handler_fn=h1,
            source_file=Path("a.py"),
            params={},
            return_type=ObjectType(fields={}),
            path="/ws/1",
            method="WEBSOCKET",
            handler_name="h1",
            protocol="websocket",
            channel_key="shared_chan",
        ),
        RouteMetadata(
            operation_id="ws.two",
            handler_fn=h2,
            source_file=Path("b.py"),
            params={},
            return_type=ObjectType(fields={}),
            path="/ws/2",
            method="WEBSOCKET",
            handler_name="h2",
            protocol="websocket",
            channel_key="shared_chan",
        ),
    ]
    with pytest.raises(ValueError, match="shared_chan"):
        ManifestGenerator().generate(dup_ws)
