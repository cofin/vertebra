"""Tests for visible parameter resolution, Django URLResolver collection, and component disambiguation."""

from pathlib import Path
from types import SimpleNamespace
from typing import Annotated

import msgspec
import pytest

from vertebra.build.codegen._ir import NamedTypeRef, ObjectType, PrimitiveType
from vertebra.build.codegen.markers import Dependency, ParameterKwarg
from vertebra.build.codegen.metadata import (
    RouteCollector,
    RouteMetadata,
    normalize_components,
    visible_parameters,
)
from vertebra.framework.app import Vertebra
from vertebra.framework.routing.router import Route, WebSocketRouteOptions


class _FakeRoutePattern:
    def __init__(self, route: str) -> None:
        self._route = route


class _FakeURLPattern:
    def __init__(self, route: str, callback: object, *, name: str | None = None) -> None:
        self.pattern = _FakeRoutePattern(route)
        self.callback = callback
        self.name = name


class _FakeURLResolver:
    def __init__(self, route: str, url_patterns: list[object]) -> None:
        self.pattern = _FakeRoutePattern(route)
        self.url_patterns = url_patterns


def test_visible_parameters_excludes_hidden_di_and_requires_all_path_syntaxes() -> None:
    """visible_parameters resolves aliases, excludes hidden/DI params, and enforces required path params."""
    app = Vertebra()

    @app.get("/files/{*rest}")
    def read_file(
        rest: str = "fallback",
        trace_id: Annotated[str, ParameterKwarg(param_type="header", name="X-Trace-Id")] = "t",
        hidden_token: Annotated[str, ParameterKwarg(include_in_schema=False)] = "secret",
        db: Annotated[object, Dependency()] = None,
    ) -> str:
        return f"{rest}:{trace_id}:{hidden_token}:{db}"

    routes = RouteCollector().collect(app)
    params = visible_parameters(routes[0])
    assert [(p.external_name, p.location, p.required) for p in params] == [
        ("rest", "path", True),
        ("X-Trace-Id", "header", False),
    ]


def test_visible_parameters_rejects_duplicate_aliases_per_location() -> None:
    """Duplicate external names in the same parameter location raise ValueError."""
    app = Vertebra()

    @app.get("/dup")
    def dup_headers(
        first: Annotated[str, ParameterKwarg(param_type="header", name="X-Key")],
        second: Annotated[str, ParameterKwarg(param_type="header", name="X-Key")],
    ) -> str:
        return f"{first}:{second}"

    with pytest.raises(ValueError, match="Duplicate header parameter alias"):
        RouteCollector().collect(app)


def test_route_collector_rejects_conflicting_handlers_in_both_orders_and_keeps_distinct_methods() -> None:
    """Different handlers on normalized method+path fail in both orders; distinct methods coexist."""

    def handler_a() -> str:
        return "a"

    def handler_b() -> str:
        return "b"

    for order in ((("/items", handler_a), ("/items/", handler_b)), (("/items/", handler_b), ("/items", handler_a))):
        app = Vertebra()
        for path, fn in order:
            app.add_route(Route(method="GET", path=path, handler=fn, preserve_trailing_slash=True))
        with pytest.raises(ValueError, match="handler_a") as exc_info:
            RouteCollector().collect(app)
        assert "handler_b" in str(exc_info.value)

    app_methods = Vertebra()
    app_methods.add_route(Route(method="GET", path="/items", handler=handler_a))
    app_methods.add_route(Route(method="POST", path="/items", handler=handler_b))
    collected = RouteCollector().collect(app_methods)
    assert {(r.method, r.path) for r in collected} == {("GET", "/items"), ("POST", "/items")}


def test_route_collector_collects_django_url_resolver_tree() -> None:
    """RouteCollector.collect() walks nested Django URLResolver.url_patterns with parameter typing."""

    def user_detail(request: object, user_id: int, include_meta: bool = False) -> dict[str, object]:
        _ = (request, user_id, include_meta)
        return {}

    class _ItemView:
        http_method_names = ["get", "post", "options"]

        def get(self, request: object) -> list[str]:
            _ = request
            return []

        def post(self, request: object) -> str:
            _ = request
            return "created"

    item_cb = SimpleNamespace(view_class=_ItemView, __name__="item_view")

    def item_view_fn(request: object, slug: str) -> str:
        _ = request
        return slug

    item_view_fn.view_class = _ItemView  # type: ignore[attr-defined]
    _ = item_cb

    resolver = _FakeURLResolver(
        "",
        [
            _FakeURLResolver(
                "api/",
                [
                    _FakeURLPattern("users/<int:user_id>/", user_detail, name="django_user_detail"),
                    _FakeURLPattern("items/<slug:slug>/", item_view_fn),
                ],
            )
        ],
    )

    routes = RouteCollector().collect(resolver)
    by_path_method = {(r.method, r.path): r for r in routes}
    assert ("GET", "/api/users/<int:user_id>/") in by_path_method
    assert ("GET", "/api/items/<slug:slug>/") in by_path_method
    assert ("POST", "/api/items/<slug:slug>/") in by_path_method

    user_route = by_path_method[("GET", "/api/users/<int:user_id>/")]
    assert user_route.operation_id == "django_user_detail"
    assert [(p.external_name, p.location, p.required) for p in visible_parameters(user_route)] == [
        ("user_id", "path", True),
        ("include_meta", "query", False),
    ]


def test_normalize_components_disambiguates_recursive_models_in_both_orders_without_mutation() -> None:
    """Two distinct recursive models sharing a short name disambiguate deterministically without mutating inputs."""
    node_a = ObjectType(
        fields={"id": PrimitiveType("number", format="integer"), "child": NamedTypeRef("Node", origin="mod_a.Node")},
        name="Node",
        optional_fields={"child"},
        origin="mod_a.Node",
    )
    node_b = ObjectType(
        fields={"label": PrimitiveType("string"), "next": NamedTypeRef("Node", origin="mod_b.Node")},
        name="Node",
        optional_fields={"next"},
        origin="mod_b.Node",
    )

    def fn_a() -> None:
        return None

    def fn_b() -> None:
        return None

    route_a = RouteMetadata(
        operation_id="get.a",
        handler_fn=fn_a,
        source_file=Path("a.py"),
        params={},
        return_type=node_a,
        path="/a",
        method="GET",
        handler_name="fn_a",
    )
    route_b = RouteMetadata(
        operation_id="ws.b",
        handler_fn=fn_b,
        source_file=Path("b.py"),
        params={},
        return_type=PrimitiveType("null"),
        path="/ws/b",
        method="WEBSOCKET",
        handler_name="fn_b",
        protocol="websocket",
        channel_key="b",
        receive_schema=node_b,
        send_schema=NamedTypeRef("Node", origin="mod_b.Node"),
    )

    norm_ab = normalize_components([route_a, route_b])
    norm_ba = normalize_components([route_b, route_a])

    assert route_a.return_type.name == "Node"  # type: ignore[union-attr]
    assert route_b.receive_schema is not None and route_b.receive_schema.name == "Node"  # type: ignore[union-attr]

    a_out_1 = norm_ab[0].return_type
    b_out_1 = norm_ab[1].receive_schema
    b_send_1 = norm_ab[1].send_schema
    a_out_2 = norm_ba[1].return_type
    b_out_2 = norm_ba[0].receive_schema

    assert isinstance(a_out_1, ObjectType) and isinstance(b_out_1, ObjectType)
    assert isinstance(a_out_2, ObjectType) and isinstance(b_out_2, ObjectType)
    assert a_out_1.name == a_out_2.name
    assert b_out_1.name == b_out_2.name
    assert a_out_1.name != b_out_1.name
    assert a_out_1.name is not None and a_out_1.name.startswith("Node_")
    assert isinstance(a_out_1.fields["child"], NamedTypeRef)
    assert a_out_1.fields["child"].name == a_out_1.name
    assert isinstance(b_send_1, NamedTypeRef)
    assert b_send_1.name == b_out_1.name


def test_normalize_components_rejects_ambiguous_hand_built_nodes_without_origin() -> None:
    """Conflicting named ObjectTypes without distinct origins raise ValueError."""
    n1 = ObjectType(fields={"a": PrimitiveType("string")}, name="Item")
    n2 = ObjectType(fields={"b": PrimitiveType("number")}, name="Item")

    def fn() -> None:
        return None

    routes = [
        RouteMetadata(
            operation_id="get.one",
            handler_fn=fn,
            source_file=Path("a.py"),
            params={},
            return_type=n1,
            path="/one",
            method="GET",
            handler_name="fn",
        ),
        RouteMetadata(
            operation_id="get.two",
            handler_fn=fn,
            source_file=Path("b.py"),
            params={},
            return_type=n2,
            path="/two",
            method="GET",
            handler_name="fn",
        ),
    ]
    with pytest.raises(ValueError, match="without distinct origins"):
        normalize_components(routes)


def test_websocket_visible_parameters_and_schemas() -> None:
    """WebSocket routes resolve visible parameters and preserve receive/send schemas."""

    class Ping(msgspec.Struct):
        seq: int

    app = Vertebra()

    async def ws_echo(
        room: str,
        token: Annotated[str, ParameterKwarg(param_type="header", name="X-Token")],
        hidden: Annotated[str, ParameterKwarg(include_in_schema=False)] = "x",
    ) -> None:
        _ = (room, token, hidden)

    app.add_route(
        Route(
            method="WEBSOCKET",
            path="/ws/{room}",
            handler=ws_echo,
            name="echo_room",
            websocket=WebSocketRouteOptions(receives=Ping, sends=Ping),
        )
    )
    routes = RouteCollector().collect(app)
    assert [(p.external_name, p.location, p.required) for p in visible_parameters(routes[0])] == [
        ("room", "path", True),
        ("X-Token", "header", True),
    ]
