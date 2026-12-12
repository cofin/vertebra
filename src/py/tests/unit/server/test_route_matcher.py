"""Unit tests for the shared segment trie route matcher."""

import pytest

from vertebra import Route, Vertebra, get, post
from vertebra.server._discovery import DiscoveryDocument
from vertebra.server._route_matcher import (
    DiscoveryMatch,
    MethodNotAllowedMatch,
    NotFoundMatch,
    RouteMatch,
    RouteMatcher,
    RouteResolution,
    catchall_static_prefix_len,
    match_mount_prefix,
)


def _build_app() -> Vertebra:
    """Create an app with static, parameter, typed, catch-all, and method-specific routes."""

    @get("/items/new")
    def new_item() -> str:
        return "new"

    @get("/items/{item_id:int}")
    def read_item(item_id: int) -> int:
        return item_id

    @get("/files/{rest:path}")
    def read_file(rest: str) -> str:
        return rest

    @get("/ping")
    def ping() -> str:
        return "pong"

    @post("/echo")
    def echo() -> str:
        return "echo"

    app = Vertebra(route_handlers=[new_item, read_item, read_file, ping, echo])
    app.publish_discovery_document(DiscoveryDocument(path="/.well-known/service.json", body=b'{"service":"vertebra"}'))
    return app


def _route_match(resolution: RouteResolution) -> RouteMatch:
    """Return ``resolution`` narrowed to a ``RouteMatch``."""
    assert isinstance(resolution, RouteMatch)
    return resolution


@pytest.mark.parametrize(
    ("method", "path", "route_path", "raw_params"),
    [
        ("GET", "/items/new", "/items/new", {}),
        ("GET", "/items/3", "/items/{item_id:int}", {"item_id": "3"}),
        ("GET", "/files/a/b", "/files/{rest:path}", {"rest": "a/b"}),
        ("get", "/ping", "/ping", {}),
    ],
)
def test_resolve_matches_routes_with_static_precedence(
    method: str,
    path: str,
    route_path: str,
    raw_params: dict[str, str],
) -> None:
    """Static segments beat parameters, and captures keep their raw segment text."""
    matched = _route_match(RouteMatcher.from_app(_build_app()).resolve(method, path))
    assert matched.route.path == route_path
    assert matched.raw_path_params == raw_params


def test_resolve_keeps_typed_parameter_converter_on_route() -> None:
    """A typed parameter resolves to its route, which carries the converter the dispatcher applies."""
    matched = _route_match(RouteMatcher.from_app(_build_app()).resolve("GET", "/items/3"))
    param = matched.route.segments[-1]
    assert not isinstance(param, str)
    assert (param.name, param.param_type) == ("item_id", "int")


@pytest.mark.parametrize(
    ("method", "path", "allowed"),
    [
        ("POST", "/ping", ("GET",)),
        ("GET", "/echo", ("POST",)),
    ],
)
def test_resolve_reports_method_mismatch(method: str, path: str, allowed: tuple[str, ...]) -> None:
    """A path served only by other methods resolves to ``MethodNotAllowedMatch``."""
    resolution = RouteMatcher.from_app(_build_app()).resolve(method, path)
    assert resolution == MethodNotAllowedMatch(allowed=allowed)


@pytest.mark.parametrize("path", ["/missing", "/files", "/items/3/extra"])
def test_resolve_reports_not_found(path: str) -> None:
    """A path no route or document serves resolves to ``NotFoundMatch``."""
    assert RouteMatcher.from_app(_build_app()).resolve("GET", path) == NotFoundMatch()


@pytest.mark.parametrize("method", ["GET", "HEAD", "OPTIONS"])
def test_resolve_matches_published_discovery_document(method: str) -> None:
    """A published discovery document resolves for read and preflight methods."""
    resolution = RouteMatcher.from_app(_build_app()).resolve(method, "/.well-known/service.json")
    assert isinstance(resolution, DiscoveryMatch)
    assert resolution.document.body == b'{"service":"vertebra"}'


@pytest.mark.parametrize(
    ("path", "prefix", "expected"),
    [
        ("/sub", "/sub", "/"),
        ("/sub/x", "/sub", "/x"),
        ("/sub/x/y", "/sub", "/x/y"),
        ("/subway", "/sub", None),
        ("/other", "/sub", None),
        ("/x", "", "/x"),
        ("x", "", "/x"),
    ],
)
def test_match_mount_prefix_strips_on_segment_boundaries(path: str, prefix: str, expected: str | None) -> None:
    """A prefix matches only whole segments and leaves a path beginning with ``/``."""
    assert match_mount_prefix(path, prefix) == expected


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        ("/files/{rest:path}", 1),
        ("/{rest:path}", 0),
        ("/a/{b}/{rest:path}", 2),
        ("/items/{item_id:int}", None),
        ("/ping", None),
    ],
)
def test_catchall_static_prefix_len_counts_segments_before_catchall(path: str, expected: int | None) -> None:
    """The segment count before a ``:path`` parameter is returned, or ``None`` without one."""
    app = Vertebra(route_handlers=[Route(method="GET", path=path, handler=lambda: None)])
    assert catchall_static_prefix_len(app.routes[0]) == expected


def _trailing_slash_app() -> Vertebra:
    """Create an app with plain, parameter, catch-all, method-specific, and exact-slash routes."""

    def handler() -> None:
        return None

    routes = [
        Route(method="GET", path="/users", handler=handler),
        Route(method="GET", path="/p/{x:int}", handler=handler),
        Route(method="GET", path="/files/{rest:path}", handler=handler),
        Route(method="GET", path="/files/readme", handler=handler),
        Route(method="POST", path="/postonly", handler=handler),
        Route(method="GET", path="/strict/", handler=handler, preserve_trailing_slash=True),
        Route(method="GET", path="/strict", handler=handler, preserve_trailing_slash=True),
        Route(method="GET", path="/onlyslash/", handler=handler, preserve_trailing_slash=True),
        Route(method="GET", path="/only", handler=handler, preserve_trailing_slash=True),
    ]
    app = Vertebra(route_handlers=routes)
    app.publish_discovery_document(DiscoveryDocument(path="/.well-known/service.json", body=b'{"service":"vertebra"}'))
    return app


@pytest.mark.parametrize(
    ("method", "path", "expected"),
    [
        ("GET", "/users/", "/users"),
        ("GET", "/users//", "/users"),
        ("GET", "/users///", "/users"),
        ("GET", "/p/1/", "/p/{x:int}"),
        ("GET", "/files/a/b/", "/files/{rest:path}"),
        ("GET", "/files/readme/", "/files/readme"),
        ("POST", "/postonly/", "/postonly"),
        ("GET", "/strict", "/strict"),
        ("GET", "/strict/", "/strict/"),
        ("GET", "/strict//", "/strict/"),
        ("GET", "/only/", "/only"),
        ("GET", "/onlyslash//", "/onlyslash/"),
        ("GET", "/files/", NotFoundMatch()),
        ("GET", "/files//", NotFoundMatch()),
        ("GET", "/", NotFoundMatch()),
        ("GET", "//", NotFoundMatch()),
        ("GET", "/onlyslash", NotFoundMatch()),
        ("POST", "/users/", MethodNotAllowedMatch(allowed=("GET",))),
        ("GET", "/postonly/", MethodNotAllowedMatch(allowed=("POST",))),
    ],
)
def test_resolve_folds_trailing_slashes_onto_the_route_without_them(
    method: str, path: str, expected: str | RouteResolution
) -> None:
    """A path ending in slashes serves the route without them unless a route keeps that slash."""
    resolution = RouteMatcher.from_app(_trailing_slash_app()).resolve(method, path)
    if isinstance(expected, str):
        assert _route_match(resolution).route.path == expected
    else:
        assert resolution == expected


def test_resolve_drops_the_trailing_slash_from_a_catch_all_capture() -> None:
    """A catch-all captures the path without its trailing slashes."""
    matched = _route_match(RouteMatcher.from_app(_trailing_slash_app()).resolve("GET", "/files/a/b//"))
    assert matched.raw_path_params == {"rest": "a/b"}


@pytest.mark.parametrize("path", ["/.well-known/service.json/", "/.well-known/service.json//"])
def test_resolve_folds_trailing_slashes_onto_a_discovery_document(path: str) -> None:
    """A discovery document path with trailing slashes serves the document."""
    resolution = RouteMatcher.from_app(_trailing_slash_app()).resolve("GET", path)
    assert isinstance(resolution, DiscoveryMatch)
    assert resolution.document.path == "/.well-known/service.json"
