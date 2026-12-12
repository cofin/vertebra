"""Unit tests for the native PyO3 ``Router`` and ``normalize_request_path`` bindings."""

from collections.abc import Callable
from typing import Any, Protocol

import pytest

from vertebra import _vertebra


class _NativeRouteMatchResult(Protocol):
    """Typed view of ``vertebra._vertebra.RouteMatchResult``."""

    @property
    def kind(self) -> str: ...
    @property
    def handler_id(self) -> int | None: ...
    @property
    def is_mount(self) -> bool: ...
    @property
    def mount_index(self) -> int | None: ...
    @property
    def matched_prefix_len(self) -> int | None: ...
    @property
    def params(self) -> list[tuple[str, str]]: ...
    @property
    def allowed_methods(self) -> list[str]: ...


class _NativeRouter(Protocol):
    """Typed view of ``vertebra._vertebra.Router``."""

    def add_route(self, method: str, path: str, handler_id: int) -> None: ...
    def add_mount(self, prefix: str, mount_index: int) -> None: ...
    def resolve(self, method: str, path: str) -> _NativeRouteMatchResult: ...
    def allowed_methods(self, path: str) -> list[str]: ...
    @property
    def route_count(self) -> int: ...
    @property
    def mount_count(self) -> int: ...


_NATIVE_EXT: Any = _vertebra
Router: Callable[[], _NativeRouter] = _NATIVE_EXT.Router
normalize_request_path: Callable[[str], str] = _NATIVE_EXT.normalize_request_path


def _build_router() -> _NativeRouter:
    """Create a native router with static, typed-param, catch-all, and custom-method routes."""
    router = Router()
    router.add_route("GET", "/items/new", 1)
    router.add_route("GET", "/items/{id:int}", 2)
    router.add_route("GET", "/files/{rest:path}", 3)
    router.add_route("GET", "/ping", 4)
    router.add_route("POST", "/echo", 5)
    router.add_route("PROPFIND", "/dav/{rest:path}", 6)
    return router


@pytest.mark.parametrize(
    ("method", "path", "handler_id", "params"),
    [
        ("GET", "/items/new", 1, []),
        ("GET", "/items/3", 2, [("id", "3")]),
        ("GET", "/files/a/b", 3, [("rest", "a/b")]),
        ("get", "/ping", 4, []),
        ("PROPFIND", "/dav/folder/doc.xml", 6, [("rest", "folder/doc.xml")]),
        ("propfind", "/dav/root.xml", 6, [("rest", "root.xml")]),
    ],
)
def test_resolve_matches_static_param_catchall_and_custom_method_routes(
    method: str,
    path: str,
    handler_id: int,
    params: list[tuple[str, str]],
) -> None:
    """Static segments beat parameters, captures preserve raw text, and custom methods resolve."""
    router = _build_router()
    assert router.route_count == 6
    assert router.mount_count == 0
    matched = router.resolve(method, path)
    assert matched.kind == "found"
    assert matched.is_mount is False
    assert matched.mount_index is None
    assert matched.matched_prefix_len is None
    assert matched.handler_id == handler_id
    assert matched.params == params
    assert matched.allowed_methods == []


@pytest.mark.parametrize(
    ("method", "path", "allowed"),
    [
        ("POST", "/ping", ["GET"]),
        ("GET", "/echo", ["POST"]),
        ("HEAD", "/ping", ["GET"]),
        ("HEAD", "/items/3", ["GET"]),
        ("DELETE", "/dav/a/b", ["PROPFIND"]),
    ],
)
def test_resolve_reports_method_not_allowed_without_head_fallback(
    method: str,
    path: str,
    allowed: list[str],
) -> None:
    """Unregistered methods including ``HEAD`` on ``GET``-only routes resolve to 405."""
    router = _build_router()
    result = router.resolve(method, path)
    assert result.kind == "method_not_allowed"
    assert result.handler_id is None
    assert result.is_mount is False
    assert result.allowed_methods == allowed
    assert router.allowed_methods(path) == allowed


@pytest.mark.parametrize("path", ["/missing", "/files", "/items/3/extra"])
def test_resolve_reports_not_found(path: str) -> None:
    """Paths served by no route or mount resolve to ``not_found``."""
    result = _build_router().resolve("GET", path)
    assert result.kind == "not_found"
    assert result.handler_id is None
    assert result.is_mount is False
    assert result.allowed_methods == []


@pytest.mark.parametrize(
    ("route_path", "mount_prefix", "request_path", "expect_mount"),
    [
        ("/files/{rest:path}", "/files", "/files/x", True),
        ("/files/{rest:path}", "/files/static", "/files/static/x", True),
        ("/files/{rest:path}", "/files/static", "/files/other", False),
        ("/{rest:path}", "/asgi", "/asgi/x", True),
        ("/a/b/{rest:path}", "/a", "/a/b/c", False),
        ("/asgi/x", "/asgi", "/asgi/x", False),
    ],
)
def test_mount_precedence_respects_catch_all_depth(
    route_path: str,
    mount_prefix: str,
    request_path: str,
    expect_mount: bool,
) -> None:
    """A mount wins when ``catch_all_depth <= mount.depth`` and loses to deeper catch-alls or plain routes."""
    router = Router()
    router.add_route("GET", route_path, 10)
    router.add_mount(mount_prefix, 0)
    result = router.resolve("GET", request_path)
    assert result.kind == "found"
    assert result.is_mount is expect_mount
    if expect_mount:
        assert result.mount_index == 0
    else:
        assert result.handler_id == 10
        assert result.mount_index is None


def test_head_hits_mount_without_falling_back_to_get_route() -> None:
    """``HEAD`` on a ``GET``-only path falls through to a matching mount rather than ``GET``."""
    router = Router()
    router.add_route("GET", "/sub/ping", 10)
    router.add_mount("/sub", 2)
    head_hit = router.resolve("HEAD", "/sub/ping")
    assert head_hit.kind == "found"
    assert head_hit.is_mount is True
    assert head_hit.mount_index == 2
    assert head_hit.matched_prefix_len == len("/sub")


@pytest.mark.parametrize(
    ("method", "path", "expected_kind", "expected_mount_index", "expected_prefix_len", "expected_params"),
    [
        ("GET", "/admin/dashboard", "found", 0, len("/admin"), []),
        ("POST", "//tenants//9876/orders/1", "found", 3, len("/tenants/9876"), [("tenant_id", "9876")]),
        ("GET", "/tenants/42", "found", 3, len("/tenants/42"), [("tenant_id", "42")]),
        ("GET", "/tenants/abc/orders", "not_found", None, None, []),
        ("GET", "/adminish/panel", "not_found", None, None, []),
    ],
)
def test_parameterized_and_static_mounts_enforce_segment_boundaries_and_types(
    method: str,
    path: str,
    expected_kind: str,
    expected_mount_index: int | None,
    expected_prefix_len: int | None,
    expected_params: list[tuple[str, str]],
) -> None:
    """Static and typed parameterized mounts match whole segments, enforce types, and report prefix lengths."""
    router = Router()
    router.add_mount("/admin", 0)
    router.add_mount("/tenants/{tenant_id:int}", 3)
    assert router.mount_count == 2
    result = router.resolve(method, path)
    assert result.kind == expected_kind
    assert result.is_mount is (expected_kind == "found")
    assert result.mount_index == expected_mount_index
    assert result.matched_prefix_len == expected_prefix_len
    assert result.params == expected_params


def _trailing_slash_router() -> _NativeRouter:
    """Create a router with plain, parameter, catch-all, method-specific, and exact-slash routes."""
    router = Router()
    router.add_route("GET", "/users", 1)
    router.add_route("GET", "/p/{x:int}", 2)
    router.add_route("GET", "/files/{rest:path}", 3)
    router.add_route("GET", "/files/readme", 4)
    router.add_route("POST", "/postonly", 5)
    router.add_route("GET", "/strict/", 6)
    router.add_route("GET", "/strict", 7)
    router.add_route("GET", "/onlyslash/", 8)
    router.add_route("GET", "/only", 9)
    return router


@pytest.mark.parametrize(
    ("method", "path", "expected_kind", "expected_handler_id", "expected_allowed"),
    [
        ("GET", "/users/", "found", 1, []),
        ("GET", "/users//", "found", 1, []),
        ("GET", "/users///", "found", 1, []),
        ("GET", "/p/1/", "found", 2, []),
        ("GET", "/files/a/b/", "found", 3, []),
        ("GET", "/files/readme/", "found", 4, []),
        ("POST", "/postonly/", "found", 5, []),
        ("GET", "/strict", "found", 7, []),
        ("GET", "/strict/", "found", 6, []),
        ("GET", "/strict//", "found", 6, []),
        ("GET", "/only/", "found", 9, []),
        ("GET", "/onlyslash//", "found", 8, []),
        ("GET", "/files/", "not_found", None, []),
        ("GET", "/files//", "not_found", None, []),
        ("GET", "/", "not_found", None, []),
        ("GET", "//", "not_found", None, []),
        ("GET", "/onlyslash", "not_found", None, []),
        ("POST", "/users/", "method_not_allowed", None, ["GET"]),
        ("GET", "/postonly/", "method_not_allowed", None, ["POST"]),
    ],
)
def test_resolve_folds_trailing_and_repeated_slashes(
    method: str,
    path: str,
    expected_kind: str,
    expected_handler_id: int | None,
    expected_allowed: list[str],
) -> None:
    """Trailing and repeated slashes fold onto canonical routes unless an explicit slash route exists."""
    result = _trailing_slash_router().resolve(method, path)
    assert result.kind == expected_kind
    assert result.handler_id == expected_handler_id
    assert result.allowed_methods == expected_allowed


def test_resolve_drops_trailing_slashes_from_catch_all_capture() -> None:
    """A catch-all route captures the trailing segment path without trailing slashes."""
    result = _trailing_slash_router().resolve("GET", "/files/a/b//")
    assert result.kind == "found"
    assert result.handler_id == 3
    assert result.params == [("rest", "a/b")]


@pytest.mark.parametrize(
    ("raw_path", "expected"),
    [
        ("", "/"),
        ("/", "/"),
        ("///", "/"),
        ("/users//42/", "/users/42"),
        ("/strict/", "/strict"),
        ("//api///v1//items///", "/api/v1/items"),
    ],
)
def test_normalize_request_path_edge_cases(raw_path: str, expected: str) -> None:
    """``normalize_request_path`` collapses repeated slashes and strips non-root trailing slashes."""
    assert normalize_request_path(raw_path) == expected


@pytest.mark.parametrize(
    ("action", "target"),
    [
        ("route", "/items/{id:bogus}"),
        ("mount", "/tenants/{*rest}"),
    ],
)
def test_router_rejects_invalid_route_and_mount_syntax(action: str, target: str) -> None:
    """Malformed parameter types and catch-all mount prefixes raise ``ValueError``."""
    router = Router()
    with pytest.raises(ValueError):
        if action == "route":
            router.add_route("GET", target, 1)
        else:
            router.add_mount(target, 0)
