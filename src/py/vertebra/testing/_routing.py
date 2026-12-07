"""In-process segment trie route matcher mirroring ``vertebra-http`` ``matchit`` semantics."""

from __future__ import annotations

from typing import TYPE_CHECKING, ClassVar

import msgspec

from vertebra.framework._router import Route, _make_handler_id

if TYPE_CHECKING:
    from vertebra.framework._app import Vertebra
    from vertebra.server._discovery import DiscoveryDocument

__all__ = (
    "DiscoveryMatch",
    "MethodNotAllowedMatch",
    "NotFoundMatch",
    "RouteMatch",
    "RouteResolution",
    "TestRouter",
)


class RouteMatch(msgspec.Struct, frozen=True, gc=False):
    """Successful route resolution carrying the matched route, handler ID, and raw path parameters."""

    route: Route
    """Registered ``Route`` definition matched by the request."""
    handler_id: int
    """Stable uint64 handler identifier matching ``Vertebra._handlers``."""
    raw_path_params: dict[str, str]
    """Unconverted path parameter values captured directly from URL segments."""


class DiscoveryMatch(msgspec.Struct, frozen=True, gc=False):
    """Resolution matching a published ``DiscoveryDocument`` for ``GET``, ``HEAD``, or ``OPTIONS``."""

    document: DiscoveryDocument
    """Matched static discovery document."""


class MethodNotAllowedMatch(msgspec.Struct, frozen=True, gc=False):
    """Resolution indicating other HTTP methods serve the requested path."""

    allowed: tuple[str, ...]
    """Sorted HTTP method names allowed for the requested path."""


class NotFoundMatch(msgspec.Struct, frozen=True, gc=False):
    """Resolution indicating no route or discovery document matched the requested path."""


type RouteResolution = RouteMatch | DiscoveryMatch | MethodNotAllowedMatch | NotFoundMatch


class TestRouter:
    """In-process segment-based router with static > single-param > ``:path`` precedence."""

    __test__: ClassVar[bool] = False
    __slots__ = ("_discovery_docs", "_trees")
    _DISCOVERY_METHODS: ClassVar[frozenset[str]] = frozenset({"GET", "HEAD", "OPTIONS"})

    def __init__(
        self,
        routes: tuple[Route, ...],
        discovery_documents: tuple[DiscoveryDocument, ...] = (),
    ) -> None:
        """Compile per-method segment tries and discovery lookup from application routes."""
        self._trees: dict[str, _TrieNode] = {}
        self._discovery_docs: dict[str, DiscoveryDocument] = {doc.path: doc for doc in discovery_documents}
        for route in routes:
            self._insert_route(route)

    @classmethod
    def from_app(cls, app: Vertebra) -> TestRouter:
        """Build a ``TestRouter`` snapshot from a ``Vertebra`` application instance."""
        return cls(app.routes, app.discovery_documents)

    def resolve(self, method: str, path: str) -> RouteResolution:
        """Resolve ``(method, path)`` against exact routes, ``ANY`` routes, discovery docs, 405, or 404."""
        method_upper = method.upper()
        normalized_path = path if path.startswith("/") else f"/{path}"
        has_trailing_slash = len(normalized_path) > 1 and normalized_path.endswith("/")
        segments = _split_segments(normalized_path)

        exact_tree = self._trees.get(method_upper)
        if exact_tree is not None:
            matched = _match_node(exact_tree, segments, 0, has_trailing_slash, {})
            if matched is not None:
                return matched

        any_tree = self._trees.get("ANY")
        if any_tree is not None and method_upper != "ANY":
            matched = _match_node(any_tree, segments, 0, has_trailing_slash, {})
            if matched is not None:
                return matched

        if method_upper in self._DISCOVERY_METHODS:
            doc = self._discovery_docs.get(normalized_path)
            if doc is not None:
                return DiscoveryMatch(document=doc)

        allowed = self._allowed_methods(segments, has_trailing_slash)
        if allowed:
            return MethodNotAllowedMatch(allowed=tuple(allowed))

        return NotFoundMatch()

    def _insert_route(self, route: Route) -> None:
        """Insert a single ``Route`` into the trie for its HTTP method."""
        method_upper = route.method.upper()
        hid = _make_handler_id(method_upper, route.path)
        entry = _RouteEntry(route=route, handler_id=hid)
        node = self._trees.setdefault(method_upper, _TrieNode())
        for segment in route.segments:
            if isinstance(segment, str):
                node = node.static.setdefault(segment, _TrieNode())
            elif segment.param_type == "path":
                node.catchall = _CatchAllEdge(param_name=segment.name, entry=entry)
                return
            else:
                node = node.get_or_add_param(segment.name)

        if route.preserve_trailing_slash and route.path != "/":
            if route.path.endswith("/"):
                node.terminal_trailing_slash = entry
            else:
                node.terminal_no_trailing_slash = entry
        else:
            node.terminal = entry

    def _allowed_methods(self, segments: tuple[str, ...], has_trailing_slash: bool) -> list[str]:
        """Return sorted HTTP method names whose route tree matches ``segments``."""
        allowed: list[str] = []
        for method_name, tree in self._trees.items():
            if method_name == "ANY":
                continue
            if _match_node(tree, segments, 0, has_trailing_slash, {}) is not None:
                allowed.append(method_name)
        allowed.sort()
        return allowed


class _RouteEntry(msgspec.Struct, frozen=True, gc=False):
    """Compiled route target stored at a trie terminal or catch-all edge."""

    route: Route
    handler_id: int


class _CatchAllEdge(msgspec.Struct, frozen=True, gc=False):
    """Terminal ``{name:path}`` catch-all edge on a trie node."""

    param_name: str
    entry: _RouteEntry


class _ParamEdge:
    """Single-segment parameter edge ``{name}`` pointing to a child trie node."""

    __slots__ = ("child", "param_name")

    def __init__(self, param_name: str) -> None:
        self.param_name = param_name
        self.child = _TrieNode()


class _TrieNode:
    """Segment trie node enforcing static > single-parameter > catch-all precedence."""

    __slots__ = (
        "catchall",
        "params",
        "static",
        "terminal",
        "terminal_no_trailing_slash",
        "terminal_trailing_slash",
    )

    def __init__(self) -> None:
        self.static: dict[str, _TrieNode] = {}
        self.params: list[_ParamEdge] = []
        self.catchall: _CatchAllEdge | None = None
        self.terminal: _RouteEntry | None = None
        self.terminal_trailing_slash: _RouteEntry | None = None
        self.terminal_no_trailing_slash: _RouteEntry | None = None

    def get_or_add_param(self, param_name: str) -> _TrieNode:
        """Return the child node for ``param_name``, creating a new edge if absent."""
        for edge in self.params:
            if edge.param_name == param_name:
                return edge.child
        edge = _ParamEdge(param_name)
        self.params.append(edge)
        return edge.child

    def select_terminal(self, *, has_trailing_slash: bool) -> _RouteEntry | None:
        """Select the terminal route matching the request's trailing-slash form."""
        if has_trailing_slash:
            if self.terminal_trailing_slash is not None:
                return self.terminal_trailing_slash
            return self.terminal
        if self.terminal_no_trailing_slash is not None:
            return self.terminal_no_trailing_slash
        return self.terminal


def _split_segments(path: str) -> tuple[str, ...]:
    """Split a normalized URL path into non-empty path segments."""
    if not path or path == "/":
        return ()
    return tuple(segment for segment in path.strip("/").split("/") if segment)


def _match_node(
    node: _TrieNode,
    segments: tuple[str, ...],
    index: int,
    has_trailing_slash: bool,
    captured: dict[str, str],
) -> RouteMatch | None:
    """Recursively match ``segments[index:]`` against ``node`` with matchit precedence and backtracking."""
    if index == len(segments):
        entry = node.select_terminal(has_trailing_slash=has_trailing_slash)
        if entry is None:
            return None
        return RouteMatch(route=entry.route, handler_id=entry.handler_id, raw_path_params=dict(captured))

    current = segments[index]

    static_child = node.static.get(current)
    if static_child is not None:
        matched = _match_node(static_child, segments, index + 1, has_trailing_slash, captured)
        if matched is not None:
            return matched

    for param_edge in node.params:
        prev = captured.get(param_edge.param_name)
        captured[param_edge.param_name] = current
        matched = _match_node(param_edge.child, segments, index + 1, has_trailing_slash, captured)
        if matched is not None:
            return matched
        if prev is None:
            captured.pop(param_edge.param_name, None)
        else:
            captured[param_edge.param_name] = prev

    if node.catchall is not None:
        catchall_route = node.catchall.entry.route
        if not catchall_route.preserve_trailing_slash or catchall_route.path.endswith("/") == has_trailing_slash:
            params = dict(captured)
            params[node.catchall.param_name] = "/".join(segments[index:])
            return RouteMatch(
                route=catchall_route,
                handler_id=node.catchall.entry.handler_id,
                raw_path_params=params,
            )

    return None
