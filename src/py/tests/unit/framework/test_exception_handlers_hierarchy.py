"""Unit tests for hierarchical exception_handlers and hook metadata across routing and Vertebra."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, cast

import pytest

from vertebra import AppConfig, InitPlugin, Vertebra
from vertebra._vertebra import Response
from vertebra.framework._app import _make_handler_id
from vertebra.framework._exceptions import ExceptionHandler
from vertebra.framework._router import Controller, Route, Router, delete, get, patch, post, put


def _make_handler(label: str) -> ExceptionHandler:
    """Create a distinct labeled exception handler callable for identity assertions."""

    def _handler(request: Any, exc: Exception) -> Response:
        return Response(500, label.encode("utf-8"), [("content-type", "text/plain")])

    _handler.__name__ = f"handler_{label}"
    return _handler


def _make_hook(label: str) -> Callable[..., Any]:
    """Create a distinct labeled hook callable for identity assertions."""

    def _hook(*args: Any) -> None:
        return None

    _hook.__name__ = f"hook_{label}"
    return _hook


def _wrapper_meta(app: Vertebra, method: str, path: str) -> Any:
    """Return the bound handler wrapper for a registered route as Any for metadata inspection."""
    return cast("Any", app._handlers[_make_handler_id(method, path)])


def test_full_layer_cascade_precedence() -> None:
    """Innermost layer overrides outer layers while inheriting non-overridden handlers."""
    h_app_404 = _make_handler("app_404")
    h_app_400 = _make_handler("app_400")
    h_outer_404 = _make_handler("outer_404")
    h_outer_409 = _make_handler("outer_409")
    h_inner_404 = _make_handler("inner_404")
    h_inner_401 = _make_handler("inner_401")
    h_ctrl_404 = _make_handler("ctrl_404")
    h_ctrl_403 = _make_handler("ctrl_403")
    h_route_404 = _make_handler("route_404")

    class ItemController(Controller):
        path = "/items"
        exception_handlers = {404: h_ctrl_404, 403: h_ctrl_403}

        @get("/detail", exception_handlers={404: h_route_404})
        def detail(self) -> str:
            return "ok"

        @get("/inherit")
        def inherit(self) -> str:
            return "ok"

    inner_router = Router(
        "/v1",
        route_handlers=[ItemController],
        exception_handlers={404: h_inner_404, 401: h_inner_401},
    )
    outer_router = Router(
        "/api",
        route_handlers=[inner_router],
        exception_handlers={404: h_outer_404, 409: h_outer_409},
    )
    app = Vertebra(
        route_handlers=[outer_router],
        exception_handlers={404: h_app_404, 400: h_app_400},
    )

    detail_route = _wrapper_meta(app, "GET", "/api/v1/items/detail").__vertebra_bound_route__
    inherit_route = _wrapper_meta(app, "GET", "/api/v1/items/inherit").__vertebra_bound_route__

    assert detail_route.exception_handlers[404] is h_route_404
    assert detail_route.exception_handlers[403] is h_ctrl_403
    assert detail_route.exception_handlers[401] is h_inner_401
    assert detail_route.exception_handlers[409] is h_outer_409
    assert detail_route.exception_handlers[400] is h_app_400

    assert inherit_route.exception_handlers[404] is h_ctrl_404
    assert inherit_route.exception_handlers[403] is h_ctrl_403
    assert inherit_route.exception_handlers[401] is h_inner_401
    assert inherit_route.exception_handlers[409] is h_outer_409
    assert inherit_route.exception_handlers[400] is h_app_400


@pytest.mark.parametrize(
    ("decorator", "expected_method"),
    [
        (get, "GET"),
        (post, "POST"),
        (put, "PUT"),
        (delete, "DELETE"),
        (patch, "PATCH"),
    ],
)
def test_standalone_http_decorators_propagate_exception_handlers(
    decorator: Callable[..., Callable[[Callable[..., Any]], Callable[..., Any]]],
    expected_method: str,
) -> None:
    """Standalone HTTP route decorators attach exception_handlers onto Route and preserve them in Router."""
    h_route = _make_handler("route")
    h_router = _make_handler("router")
    h_router_fallback = _make_handler("router_fallback")

    def endpoint() -> str:
        return "ok"

    decorator("/resource", exception_handlers={404: h_route})(endpoint)

    router = Router(
        "/api",
        route_handlers=[endpoint],
        exception_handlers={404: h_router, 400: h_router_fallback},
    )
    assert len(router.routes) == 1
    route = router.routes[0]
    assert route.method == expected_method
    assert route.path == "/api/resource"
    assert route.exception_handlers[404] is h_route
    assert route.exception_handlers[400] is h_router_fallback


@pytest.mark.parametrize("method_name", ["get", "post", "put", "delete", "patch"])
def test_app_bound_decorators_merge_exception_handlers(method_name: str) -> None:
    """App-bound HTTP decorators merge app-level exception_handlers under route-level overrides."""
    h_app = _make_handler("app")
    h_app_val = _make_handler("app_val")
    h_route_val = _make_handler("route_val")
    app = Vertebra(exception_handlers={404: h_app, ValueError: h_app_val})

    decorator = getattr(app, method_name)

    def endpoint() -> str:
        return "ok"

    decorator("/y", exception_handlers={ValueError: h_route_val})(endpoint)

    wrapper = _wrapper_meta(app, method_name.upper(), "/y")
    bound_route = wrapper.__vertebra_bound_route__

    assert bound_route.exception_handlers[404] is h_app
    assert bound_route.exception_handlers[ValueError] is h_route_val
    assert wrapper.__vertebra_route_exception_handlers__ == {ValueError: h_route_val}


def test_router_register_all_target_types_propagate_exception_handlers() -> None:
    """Router.register merges router exception_handlers onto Route, nested Router, Controller class/instance, and callables."""
    h_router = _make_handler("router")
    h_inner = _make_handler("inner")

    def direct_fn() -> str:
        return "direct"

    raw_route = Route(method="GET", path="/raw", handler=direct_fn, exception_handlers={404: h_inner})

    class InstanceController(Controller):
        path = "/inst"

        @get("/one")
        def one(self) -> str:
            return "one"

    class ClassController(Controller):
        path = "/cls"

        @get("/two")
        def two(self) -> str:
            return "two"

    @get("/fn")
    def decorated_fn() -> str:
        return "fn"

    sub_router = Router("/sub", route_handlers=[Route(method="GET", path="/leaf", handler=direct_fn)])

    router = Router("/root", exception_handlers={404: h_router, 400: h_router})
    router.register(raw_route)
    router.register(InstanceController())
    router.register(ClassController)
    router.register(decorated_fn)
    router.register(sub_router)

    by_path = {route.path: route for route in router.routes}
    assert by_path["/root/raw"].exception_handlers[404] is h_inner
    assert by_path["/root/raw"].exception_handlers[400] is h_router
    assert by_path["/root/inst/one"].exception_handlers[404] is h_router
    assert by_path["/root/cls/two"].exception_handlers[404] is h_router
    assert by_path["/root/fn"].exception_handlers[404] is h_router
    assert by_path["/root/sub/leaf"].exception_handlers[404] is h_router


def test_plugin_on_app_init_mutation_capture() -> None:
    """InitPlugin mutations to exception_handlers, after_exception, before_send, and type_encoders bind to app and routes."""
    h_plugin = _make_handler("plugin")
    h_child = _make_handler("child")
    after_hook = _make_hook("after")
    before_hook = _make_hook("before")

    def custom_encoder(value: Any) -> str:
        return str(value)

    class ChildPlugin(InitPlugin):
        def on_app_init(self, app_config: AppConfig) -> AppConfig:
            app_config.exception_handlers[422] = h_child
            return app_config

    class ParentPlugin(InitPlugin):
        def on_app_init(self, app_config: AppConfig) -> AppConfig:
            app_config.exception_handlers[404] = h_plugin
            app_config.after_exception.append(after_hook)
            app_config.before_send.append(before_hook)
            app_config.type_encoders[complex] = custom_encoder
            app_config.plugins.append(ChildPlugin())
            return app_config

    @get("/ping")
    def ping() -> str:
        return "pong"

    app = Vertebra(route_handlers=[ping], plugins=[ParentPlugin()], debug=True)

    assert app.exception_handlers[404] is h_plugin
    assert app.exception_handlers[422] is h_child
    assert app.after_exception == (after_hook,)
    assert app.before_send == (before_hook,)
    assert app.type_encoders[complex] is custom_encoder

    wrapper = _wrapper_meta(app, "GET", "/ping")
    bound_route = wrapper.__vertebra_bound_route__
    assert bound_route.exception_handlers[404] is h_plugin
    assert bound_route.exception_handlers[422] is h_child
    assert wrapper.__vertebra_app_hooks__ == ((after_hook,), (before_hook,), True, {complex: custom_encoder})
    assert not hasattr(ping, "__vertebra_app_hooks__")
    assert not hasattr(ping, "__vertebra_route_exception_handlers__")


def test_imperative_post_route_plugin_registration_refreshes_bound_routes() -> None:
    """Calling app.register(plugin) after route registration refreshes wrappers while preserving route overrides."""
    h_route_400 = _make_handler("route_400")
    h_plugin_400 = _make_handler("plugin_400")
    h_plugin_404 = _make_handler("plugin_404")
    after_hook = _make_hook("after_post")
    before_hook = _make_hook("before_post")

    def custom_encoder(value: Any) -> str:
        return f"enc:{value}"

    class LatePlugin(InitPlugin):
        def on_app_init(self, app_config: AppConfig) -> AppConfig:
            app_config.exception_handlers[400] = h_plugin_400
            app_config.exception_handlers[404] = h_plugin_404
            app_config.after_exception.append(after_hook)
            app_config.before_send.append(before_hook)
            app_config.type_encoders[set] = custom_encoder
            return app_config

    app = Vertebra()

    @app.get("/x", exception_handlers={400: h_route_400})
    def endpoint() -> str:
        return "ok"

    app.register(LatePlugin())

    wrapper = _wrapper_meta(app, "GET", "/x")
    bound_route = wrapper.__vertebra_bound_route__

    assert bound_route.exception_handlers[400] is h_route_400
    assert bound_route.exception_handlers[404] is h_plugin_404
    assert wrapper.__vertebra_app_hooks__ == ((after_hook,), (before_hook,), False, {set: custom_encoder})

    matching_routes = [route for route in app.routes if route.path == "/x"]
    assert len(matching_routes) == 1
    assert matching_routes[0] is bound_route
    assert matching_routes[0].exception_handlers[400] is h_route_400
    assert matching_routes[0].exception_handlers[404] is h_plugin_404


def test_defensive_shallow_copy_and_immutable_hook_properties() -> None:
    """Mutating app.exception_handlers copy does not affect app; hook properties are immutable tuples."""
    h_404 = _make_handler("404")
    h_500 = _make_handler("500")
    after_hook = _make_hook("after")
    before_hook = _make_hook("before")

    app = Vertebra(
        exception_handlers={404: h_404},
        after_exception=[after_hook],
        before_send=[before_hook],
    )

    copied = app.exception_handlers
    assert isinstance(copied, dict)
    copied[500] = h_500
    assert 500 not in app.exception_handlers
    assert app.exception_handlers[404] is h_404

    assert isinstance(app.after_exception, tuple)
    assert isinstance(app.before_send, tuple)
    assert app.after_exception == (after_hook,)
    assert app.before_send == (before_hook,)


def test_multi_app_handler_reuse_isolation() -> None:
    """Registering the same @get handler or Controller on two apps keeps exception_handlers isolated."""
    h_a = _make_handler("app_a")
    h_b = _make_handler("app_b")
    h_route = _make_handler("route_400")
    after_a = _make_hook("after_a")
    after_b = _make_hook("after_b")

    @get("/x", exception_handlers={400: h_route})
    def shared_handler() -> str:
        return "shared"

    class SharedController(Controller):
        path = "/ctrl"

        @get("/y")
        def shared_method(self) -> str:
            return "ctrl"

    app_a = Vertebra(
        route_handlers=[shared_handler, SharedController],
        exception_handlers={404: h_a},
        after_exception=[after_a],
    )
    app_b = Vertebra(
        route_handlers=[shared_handler, SharedController],
        exception_handlers={404: h_b},
        after_exception=[after_b],
    )

    app_a_x = _wrapper_meta(app_a, "GET", "/x")
    app_b_x = _wrapper_meta(app_b, "GET", "/x")
    app_a_y = _wrapper_meta(app_a, "GET", "/ctrl/y")
    app_b_y = _wrapper_meta(app_b, "GET", "/ctrl/y")

    assert app_a_x.__vertebra_bound_route__.exception_handlers[404] is h_a
    assert app_a_x.__vertebra_bound_route__.exception_handlers[400] is h_route
    assert app_b_x.__vertebra_bound_route__.exception_handlers[404] is h_b
    assert app_b_x.__vertebra_bound_route__.exception_handlers[400] is h_route

    assert app_a_y.__vertebra_bound_route__.exception_handlers[404] is h_a
    assert app_b_y.__vertebra_bound_route__.exception_handlers[404] is h_b

    assert app_a_x.__vertebra_app_hooks__[0] == (after_a,)
    assert app_b_x.__vertebra_app_hooks__[0] == (after_b,)
    assert not hasattr(shared_handler, "__vertebra_bound_route__")
    assert not hasattr(shared_handler, "__vertebra_app_hooks__")
