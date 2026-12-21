"""Unit tests for 20-slot AsgiScope acceleration and Litestar v2/v3 route extraction."""

import importlib
from collections.abc import Callable
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from types import SimpleNamespace
from typing import TYPE_CHECKING, Annotated, Any, Generic, TypeVar, cast
from uuid import UUID

import pytest

from vertebra._vertebra import AsgiScope
from vertebra.extensions.litestar.router import (
    ExtractedRoute,
    RouterTable,
    _unpack_route_handler_map_entry,
    convert_path_params,
    extract_routes,
    normalize_path_for_matchit,
    resolve_controller_typevar_map,
    substitute_controller_type_params,
)


def _load_litestar_primitives() -> tuple[Any, Any, Any, Any, Any, Any]:
    """Load Litestar routing primitives or fallback stubs when optional extra is absent."""
    try:
        mod = importlib.import_module("litestar")
        params_mod = importlib.import_module("litestar.params")
    except ImportError:

        class _ControllerStub:
            path: str = ""

        class _FromPathStub:
            def __class_getitem__(cls, item: Any) -> Any:
                return item

        def make_decorator(http_method: str) -> Callable[..., Callable[[Callable[..., Any]], Any]]:
            def decorator(path: str, **_kwargs: Any) -> Callable[[Callable[..., Any]], Any]:
                def wrap(fn: Callable[..., Any]) -> Any:
                    return SimpleNamespace(
                        paths={path},
                        http_methods={http_method},
                        fn=fn,
                    )

                return wrap

            return decorator

        class LitestarStub:
            """Minimal Litestar application stub for route extraction tests."""

            def __init__(self, route_handlers: list[Any] | None = None, **_kwargs: Any) -> None:
                by_path: dict[str, dict[str, Any]] = {}
                for handler in route_handlers or ():
                    paths = getattr(handler, "paths", ("/",))
                    methods = getattr(handler, "http_methods", ("GET",))
                    for path in paths:
                        method_map = by_path.setdefault(path, {})
                        for method in methods:
                            method_map[method] = handler
                self.routes = [
                    SimpleNamespace(path=path, route_handler_map=method_map, path_parameters=())
                    for path, method_map in by_path.items()
                ]

        return (
            LitestarStub,
            _ControllerStub,
            make_decorator("GET"),
            make_decorator("POST"),
            _FromPathStub,
            _FromPathStub,
        )
    return mod.Litestar, mod.Controller, mod.get, mod.post, params_mod.FromPath, params_mod.JSONBody


if TYPE_CHECKING:
    from litestar import Controller, Litestar, get, post
    from litestar.params import FromPath, JSONBody
else:
    Litestar, Controller, get, post, FromPath, JSONBody = _load_litestar_primitives()


def test_asgi_scope_20_known_keys_no_extras_allocation() -> None:
    """Verify setting Litestar and Starlette/FastAPI per-request keys uses fixed slots without allocating extras."""
    scope = AsgiScope()
    assert len(scope.known_keys()) == 24
    assert "route_handler" not in scope
    assert "path_params" not in scope
    assert "connection" not in scope
    assert "router" not in scope
    assert "endpoint" not in scope
    assert "route" not in scope
    assert "vertebra_request" not in scope

    marker_app = object()
    marker_handler = object()
    marker_connection = object()
    path_params = {"user_id": 42}

    scope["app"] = marker_app
    scope["litestar_app"] = marker_app
    scope["path_params"] = path_params
    scope["route_handler"] = marker_handler
    scope["path_template"] = "/users/{user_id:int}"
    scope["connection"] = marker_connection

    assert scope["app"] is marker_app
    assert scope["litestar_app"] is marker_app
    assert scope["path_params"] is path_params
    assert scope["route_handler"] is marker_handler
    assert scope["path_template"] == "/users/{user_id:int}"
    assert scope["connection"] is marker_connection


def test_asgi_scope_setdefault_adopts_caller_dict() -> None:
    """Verify scope.setdefault('state', d) adopts d directly without allocating a second dict."""
    scope = AsgiScope()
    caller_state: dict[str, Any] = {"seeded": True}
    returned = scope.setdefault("state", caller_state)
    assert returned is caller_state
    assert scope["state"] is caller_state

    second_dict: dict[str, Any] = {"other": True}
    assert scope.setdefault("state", second_dict) is caller_state


def test_normalize_all_10_litestar_path_parameter_types() -> None:
    """Verify all 10 Litestar path parameter types normalize to matchit 0.9 syntax."""
    cases = [
        ("/users/{name:str}", "/users/{name}"),
        ("/users/{user_id:int}", "/users/{user_id}"),
        ("/metrics/{score:float}", "/metrics/{score}"),
        ("/objects/{obj_id:uuid}", "/objects/{obj_id}"),
        ("/ledger/{amount:decimal}", "/ledger/{amount}"),
        ("/events/{day:date}", "/events/{day}"),
        ("/events/{ts:datetime}", "/events/{ts}"),
        ("/alarms/{at:time}", "/alarms/{at}"),
        ("/windows/{span:timedelta}", "/windows/{span}"),
        ("/files/{file_path:path}", "/files/{*file_path}"),
    ]
    for raw_path, expected in cases:
        assert normalize_path_for_matchit(raw_path) == expected


def test_convert_all_10_litestar_path_parameter_values() -> None:
    """Verify pre-compiled converters parse all 10 Litestar path parameter types."""
    param_types = {
        "name": "str",
        "user_id": "int",
        "score": "float",
        "obj_id": "uuid",
        "amount": "decimal",
        "day": "date",
        "ts": "datetime",
        "at": "time",
        "span": "timedelta",
        "file_path": "path",
    }
    raw = {
        "name": "alice",
        "user_id": "42",
        "score": "3.5",
        "obj_id": "12345678-1234-5678-1234-567812345678",
        "amount": "19.99",
        "day": "2026-10-20",
        "ts": "2026-10-20T12:30:00",
        "at": "12:30:00",
        "span": "PT15M",
        "file_path": "/a/b/c.txt",
    }
    parsed = convert_path_params(raw, param_types)
    assert parsed["name"] == "alice"
    assert parsed["user_id"] == 42
    assert parsed["score"] == pytest.approx(3.5)
    assert parsed["obj_id"] == UUID("12345678-1234-5678-1234-567812345678")
    assert parsed["amount"] == Decimal("19.99")
    assert parsed["day"] == date(2026, 10, 20)
    assert parsed["ts"] == datetime(2026, 10, 20, 12, 30, 0)
    assert parsed["at"] == time(12, 30, 0)
    assert parsed["span"] == timedelta(minutes=15)
    assert parsed["file_path"] == "a/b/c.txt"


def test_unpack_route_handler_map_entry_supports_v2_and_v3() -> None:
    """Verify _unpack_route_handler_map_entry handles both v2 2-tuples and v3 direct handlers."""
    handler_obj = SimpleNamespace(name="v3_handler")
    kwargs_model_obj = SimpleNamespace(name="v2_kwargs")

    unpacked_v2 = _unpack_route_handler_map_entry((handler_obj, kwargs_model_obj))
    assert unpacked_v2 == (handler_obj, kwargs_model_obj)

    unpacked_v3 = _unpack_route_handler_map_entry(handler_obj)
    assert unpacked_v3 == (handler_obj, None)


def test_extract_litestar_routes_and_405_allow_discovery() -> None:
    """Verify extract_routes inspects app.routes and discovers 405 Allow headers."""

    @get("/items/{item_id:int}", sync_to_thread=False)
    def get_item(item_id: FromPath[int]) -> dict[str, int]:
        return {"item_id": item_id}

    @post("/items/{item_id:int}", sync_to_thread=False)
    def update_item(item_id: FromPath[int]) -> dict[str, int]:
        return {"item_id": item_id}

    app = Litestar(route_handlers=[get_item, update_item])
    table: RouterTable = extract_routes(app)

    methods = {(entry.method, entry.matchit_path) for entry in table.routes.values()}
    assert ("GET", "/items/{item_id}") in methods
    assert ("POST", "/items/{item_id}") in methods

    matched_get = table.match("GET", "/items/99")
    assert isinstance(matched_get, ExtractedRoute)
    assert table.convert_params(matched_get, {"item_id": "99"}) == {"item_id": 99}

    allowed = table.allowed_methods("/items/99")
    assert "GET" in allowed
    assert "POST" in allowed


_RouterModelT = TypeVar("_RouterModelT")


class _StubControllerBase:
    """Minimal Controller stand-in for TypeVar resolution tests."""


_StubControllerBase.__name__ = "Controller"


class _PEP695BaseController[ModelT](_StubControllerBase):
    def create(self, data: ModelT) -> ModelT:
        return data


class _PEP695MidController[ItemT](_PEP695BaseController[dict[str, ItemT]]):
    pass


class _ConcretePEP695Controller(_PEP695MidController[UUID]):
    pass


@pytest.mark.parametrize(
    "case", ["single-level", "multi-level", "pep695-multi-level", "shadowed-base", "shadowed-mid", "unspecialized"]
)
def test_resolve_and_substitute_controller_typevar_map(case: str) -> None:
    """Verify __orig_bases__ TypeVar resolution and annotation substitution across generic Controller hierarchies."""
    model_t = TypeVar("model_t")
    item_t = TypeVar("item_t")
    shadow_t = TypeVar("shadow_t")

    class _SingleGenericController(_StubControllerBase, Generic[model_t]):
        def create(self, data: model_t) -> model_t:
            return data

    class _ConcreteSingleGenericController(_SingleGenericController[int]):
        pass

    class _MultiLevelMidController(_SingleGenericController[list[item_t]], Generic[item_t]):
        pass

    class _ConcreteMultiLevelGenericController(_MultiLevelMidController[str]):
        pass

    class _ShadowedBaseController(_StubControllerBase, Generic[shadow_t]):
        def create(self, data: shadow_t) -> shadow_t:
            return data

    class _ShadowedMidController(_ShadowedBaseController[list[shadow_t]], Generic[shadow_t]):
        def fetch(self) -> shadow_t:
            raise NotImplementedError

    class _ConcreteShadowedController(_ShadowedMidController[str]):
        pass

    cases: dict[str, tuple[type[Any], Any, Any, Any]] = {
        "single-level": (_ConcreteSingleGenericController, None, model_t, int),
        "multi-level": (_ConcreteMultiLevelGenericController, None, model_t, list[str]),
        "pep695-multi-level": (
            _ConcretePEP695Controller,
            _PEP695BaseController.create,
            cast("Any", list)[cast("Any", _PEP695BaseController).__type_params__[0]],
            list[dict[str, UUID]],
        ),
        "shadowed-base": (
            _ConcreteShadowedController,
            _ShadowedBaseController.create,
            shadow_t | None,
            list[str] | None,
        ),
        "shadowed-mid": (
            _ConcreteShadowedController,
            _ShadowedMidController.fetch,
            Annotated[shadow_t, "meta"],
            Annotated[str, "meta"],
        ),
        "unspecialized": (_SingleGenericController, None, model_t, model_t),
    }
    controller_cls, method, annotation, expected = cases[case]
    resolved = resolve_controller_typevar_map(controller_cls, method=method)
    assert substitute_controller_type_params(annotation, resolved) == expected


def test_extract_routes_for_generic_litestar_controller() -> None:
    """Verify extract_routes extracts path and POST routes from a concrete generic Litestar Controller."""
    pytest.importorskip("litestar")

    class _BaseController(Controller, Generic[_RouterModelT]):
        path = "/generic-items"

        @get("/{item_id:int}", sync_to_thread=False)
        def get_item(self, item_id: FromPath[int]) -> dict[str, int]:
            return {"item_id": item_id}

        @post("/", sync_to_thread=False)
        def create_item(self, data: JSONBody[_RouterModelT]) -> _RouterModelT:
            return data

    class _ConcreteController(_BaseController[dict[str, str]]):
        pass

    app = Litestar(route_handlers=[_ConcreteController])
    table = extract_routes(app)

    matched_get = table.match("GET", "/generic-items/7")
    assert isinstance(matched_get, ExtractedRoute)
    assert table.convert_params(matched_get, {"item_id": "7"}) == {"item_id": 7}

    matched_post = table.match("POST", "/generic-items")
    assert isinstance(matched_post, ExtractedRoute)
    assert getattr(matched_post.route_handler.fn, "__self__", None) is not None
    assert isinstance(matched_post.route_handler.fn.__self__, _ConcreteController)


def test_substitute_controller_type_params_handles_unhashable_annotations() -> None:
    """Unhashable type annotations such as generic aliases must not raise or match TypeVar mappings."""
    param_t = TypeVar("param_t")
    unhashable_annotation: Any = list[int]
    assert substitute_controller_type_params(unhashable_annotation, {param_t: str}) is unhashable_annotation
