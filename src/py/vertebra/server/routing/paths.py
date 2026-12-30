"""Low-level route path parameter converters, segment trie routing, and FNV-1a handler ID hashing."""

import math
import re
from collections.abc import Callable, Iterable, Mapping, Sequence
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from typing import Any, Final, Literal
from uuid import UUID

import msgspec

__all__ = (
    "PARAM_CONVERTERS",
    "BaseRouteCompiler",
    "ExtractedRoute",
    "PathParamConverter",
    "RouterTable",
    "convert_path_params",
    "get_path_converter",
    "make_handler_id",
    "normalize_path",
    "normalize_path_for_matchit",
    "parse_path_param",
    "parse_timedelta",
    "register_path_converter",
    "resolve_path_converter",
    "unregister_path_converter",
)

_FNV_OFFSET = 0xCBF29CE484222325
_FNV_PRIME = 0x100000001B3
_MASK_64 = 0xFFFFFFFFFFFFFFFF
_ISO_DURATION_RE = re.compile(
    r"^P(?:(?P<days>\d+)D)?(?:T(?:(?P<hours>\d+)H)?(?:(?P<minutes>\d+)M)?(?:(?P<seconds>\d+(?:\.\d+)?)S)?)?$"
)
_SEGMENT_PARAM_RE = re.compile(r"^\{(\*?)([a-zA-Z_][a-zA-Z0-9_]*)(?::([a-zA-Z0-9_-]+))?\}$")
_INLINE_PARAM_RE = re.compile(r"\{(\*?)([a-zA-Z_][a-zA-Z0-9_]*)(?::([a-zA-Z0-9_-]+))?\}")
_GENERIC_PARAM_TYPES: frozenset[str] = frozenset({"str", "string", "slug"})
_NONNEG_FLOAT_RE = re.compile(r"^[0-9]+(?:\.[0-9]+)?$")
PARAM_TYPE_RE: Final[re.Pattern[str]] = re.compile(r"^[a-zA-Z0-9_-]+$")


class PathParamConverter(msgspec.Struct, frozen=True, kw_only=True):
    """Custom path parameter converter with optional regex validation, formatter, and OpenAPI schema."""

    name: str
    """Normalized lowercase converter identifier referenced in path templates."""
    parser: Callable[[str], Any]
    """Callable converting a raw path segment string into the target Python value."""
    regex: str | re.Pattern[str] | None = None
    """Optional regular expression validated via ``fullmatch`` before invoking ``parser``."""
    formatter: Callable[[Any], str] | None = None
    """Optional reverse-URL formatter converting a Python parameter value back into a URL segment."""
    openapi_schema: Mapping[str, Any] | None = None
    """Optional OpenAPI schema override describing the path parameter."""
    on_error: Literal["not_found", "validation_error"] = "not_found"
    """HTTP error policy applied when regex matching or ``parser`` raises ``ValueError``."""

    def __post_init__(self) -> None:
        """Normalize the converter name, validate callables and policy, and compile regex eagerly."""
        norm_name = self.name.strip().lower()
        if not norm_name or PARAM_TYPE_RE.fullmatch(norm_name) is None:
            msg = f"invalid path converter name: {self.name!r}"
            raise ValueError(msg)
        if norm_name != self.name:
            msgspec.structs.force_setattr(self, "name", norm_name)
        raw_parser: Any = self.parser
        if not callable(raw_parser):
            msg = f"path converter {norm_name!r} parser must be callable"
            raise TypeError(msg)
        raw_formatter: Any = self.formatter
        if raw_formatter is not None and not callable(raw_formatter):
            msg = f"path converter {norm_name!r} formatter must be callable"
            raise TypeError(msg)
        on_error: object = self.on_error
        if on_error not in {"not_found", "validation_error"}:
            msg = f"invalid on_error policy {self.on_error!r}; expected 'not_found' or 'validation_error'"
            raise ValueError(msg)
        raw_regex: Any = self.regex
        if isinstance(raw_regex, str):
            msgspec.structs.force_setattr(self, "regex", re.compile(raw_regex))
        elif raw_regex is not None and not isinstance(raw_regex, re.Pattern):
            msg = f"path converter {norm_name!r} regex must be str, re.Pattern, or None"
            raise TypeError(msg)
        raw_schema: Any = self.openapi_schema
        if isinstance(raw_schema, Mapping):
            msgspec.structs.force_setattr(self, "openapi_schema", dict(raw_schema))
        elif raw_schema is not None:
            msg = f"path converter {norm_name!r} openapi_schema must be a Mapping or None"
            raise TypeError(msg)

    def to_openapi_schema(self) -> dict[str, Any] | None:
        """Build a fresh OpenAPI parameter schema dictionary for this converter, if customized."""
        raw_regex: Any = self.regex
        pattern_str: str | None = raw_regex.pattern if isinstance(raw_regex, re.Pattern) else raw_regex
        if self.openapi_schema is not None:
            schema = dict(self.openapi_schema)
            if pattern_str is not None and "pattern" not in schema and schema.get("type") in (None, "string"):
                schema["pattern"] = pattern_str
            return schema
        if pattern_str is not None:
            return {"type": "string", "pattern": pattern_str}
        return None


GLOBAL_PATH_CONVERTERS: dict[str, PathParamConverter] = {}


def register_path_converter(
    name: str | PathParamConverter,
    parser: Callable[[str], Any] | None = None,
    *,
    regex: str | re.Pattern[str] | None = None,
    formatter: Callable[[Any], str] | None = None,
    openapi_schema: Mapping[str, Any] | None = None,
    on_error: Literal["not_found", "validation_error"] = "not_found",
) -> PathParamConverter:
    """Register a global custom path parameter converter available to all routers and apps."""
    converter = coerce_path_converter(
        name,
        parser,
        regex=regex,
        formatter=formatter,
        openapi_schema=openapi_schema,
        on_error=on_error,
    )
    GLOBAL_PATH_CONVERTERS[converter.name] = converter
    return converter


def unregister_path_converter(name: str) -> PathParamConverter | None:
    """Remove a globally registered custom path parameter converter by name, if present."""
    return GLOBAL_PATH_CONVERTERS.pop(name.strip().lower(), None)


def get_path_converter(name: str) -> PathParamConverter | None:
    """Return a globally registered custom path parameter converter by name, or ``None``."""
    return GLOBAL_PATH_CONVERTERS.get(name.strip().lower())


def resolve_path_converter(
    param_type: str,
    *,
    converter: PathParamConverter | None = None,
    route_converters: Mapping[str, PathParamConverter] | None = None,
    app_converters: Mapping[str, PathParamConverter] | None = None,
) -> PathParamConverter | None:
    """Resolve a custom path parameter converter across explicit, route, app, and global scopes."""
    if converter is not None:
        return converter
    norm_type = param_type.strip().lower()
    if route_converters is not None:
        found = route_converters.get(norm_type)
        if found is not None:
            return found
    if app_converters is not None:
        found = app_converters.get(norm_type)
        if found is not None:
            return found
    return GLOBAL_PATH_CONVERTERS.get(norm_type)


def parse_timedelta(raw: str) -> timedelta:
    """Parse an ISO-8601 duration or float seconds string into a timedelta."""
    match = _ISO_DURATION_RE.match(raw)
    if match and any(match.groupdict().values()):
        days = int(match.group("days") or 0)
        hours = int(match.group("hours") or 0)
        minutes = int(match.group("minutes") or 0)
        seconds = float(match.group("seconds") or 0.0)
        return timedelta(days=days, hours=hours, minutes=minutes, seconds=seconds)
    return timedelta(seconds=float(raw))


def parse_path_param(raw: str) -> str:
    """Normalize a greedy path parameter by stripping any leading slash."""
    return raw.lstrip("/")


def normalize_path(path: str, *, preserve_trailing_slash: bool = False) -> str:
    """Normalize a route path to start with '/'."""
    if not path:
        return "/"
    if not path.startswith("/"):
        return f"/{path}"
    if len(path) > 1 and path.endswith("/") and not preserve_trailing_slash:
        return path.rstrip("/")
    return path


def make_handler_id(method: str, path: str, name: str | None = None) -> int:
    """Derive a stable uint64 handler ID from method, path, and optional route name using FNV-1a."""
    h = _FNV_OFFSET
    h = _fnv1a_write(h, method.upper().encode())
    h = _fnv1a_write(h, b"\xff")
    h = _fnv1a_write(h, b" ")
    h = _fnv1a_write(h, path.encode())
    h = _fnv1a_write(h, b"\xff")
    if name is not None:
        h = _fnv1a_write(h, name.encode())
        h = _fnv1a_write(h, b"\xfe")
    return h


def normalize_path_for_matchit(path: str) -> str:
    """Convert a typed route path template into a matchit 0.9 route pattern."""
    if "{" not in path:
        return path
    segments: list[str] = []
    for segment in path.split("/"):
        matched = _SEGMENT_PARAM_RE.match(segment)
        if matched is None:
            segments.append(segment)
            continue
        is_catchall, param_name, param_type = matched.group(1), matched.group(2), matched.group(3) or "str"
        if is_catchall or param_type == "path":
            segments.append(f"{{*{param_name}}}")
        else:
            segments.append(f"{{{param_name}}}")
    return "/".join(segments)


def convert_path_params(
    raw_params: dict[str, str],
    param_types: dict[str, str],
) -> dict[str, Any]:
    """Convert raw string path parameters into typed Python objects using ``PARAM_CONVERTERS``."""
    converted: dict[str, Any] = {}
    for name, raw_val in raw_params.items():
        type_name = param_types.get(name, "str")
        converter = PARAM_CONVERTERS.get(type_name, str)
        converted[name] = converter(raw_val)
    return converted


class ExtractedRoute(msgspec.Struct, frozen=True, kw_only=True):
    """Framework-neutral compiled route descriptor indexed by stable uint64 handler_id."""

    handler_id: int
    method: str
    path_template: str
    matchit_path: str
    param_types: dict[str, str] = msgspec.field(default_factory=dict)
    regex_pattern: re.Pattern[str] | None = None
    name: str | None = None
    handler: Any = None


class RouterTable:
    """Lookup table mapping Rust handler_id and (method, path) to route entries via segment trie."""

    __slots__ = ("_by_method", "_fallback_routes", "_next_id", "_static_routes", "_trees", "routes")

    def __init__(self, routes: dict[int, Any] | Sequence[Any] | None = None) -> None:
        """Initialize the routing table from an existing handler-ID mapping or route sequence."""
        self.routes: dict[int, Any] = {}
        self._by_method: dict[str, list[Any]] = {}
        self._static_routes: dict[str, dict[str, Any]] = {}
        self._trees: dict[str, _TrieNode] = {}
        self._fallback_routes: dict[str, list[Any]] = {}
        self._next_id = 1

        if isinstance(routes, dict):
            for hid, entry in routes.items():
                resolved_id = int(hid)
                if resolved_id >= self._next_id:
                    self._next_id = resolved_id + 1
                self._index_entry(resolved_id, entry)
        elif routes is not None:
            for raw_entry in routes:
                entry = raw_entry
                raw_id = getattr(entry, "handler_id", 0)
                resolved_id = int(raw_id) if isinstance(raw_id, int) and raw_id > 0 and raw_id not in self.routes else 0
                if resolved_id == 0:
                    resolved_id = self._allocate_id()
                    if isinstance(entry, ExtractedRoute):
                        entry = msgspec.structs.replace(entry, handler_id=resolved_id)
                elif resolved_id >= self._next_id:
                    self._next_id = resolved_id + 1
                self._index_entry(resolved_id, entry)

    def add_route(
        self,
        method: str,
        path_template: str,
        handler: Any = None,
        *,
        name: str | None = None,
        handler_id: int | None = None,
    ) -> ExtractedRoute:
        """Register a route into the table, assigning a distinct monotonic handler ID when omitted."""
        resolved_id = handler_id if handler_id is not None and handler_id not in self.routes else self._allocate_id()
        if resolved_id >= self._next_id:
            self._next_id = resolved_id + 1
        normalized_method = method.upper()
        normalized_path = path_template if path_template.startswith("/") else f"/{path_template}"
        entry = ExtractedRoute(
            handler_id=resolved_id,
            method=normalized_method,
            path_template=normalized_path,
            matchit_path=normalize_path_for_matchit(normalized_path),
            param_types=extract_param_types_from_path(normalized_path),
            regex_pattern=compile_match_regex(normalized_path),
            name=name,
            handler=handler,
        )
        self._index_entry(resolved_id, entry)
        return entry

    def get_by_handler_id(self, handler_id: int) -> Any | None:
        """Look up an extracted route by its stable uint64 handler_id."""
        return self.routes.get(handler_id)

    def match(self, method: str, path: str) -> Any | None:
        """Match a request method and path to a route entry, preferring static segments over parameters."""
        matched = self.match_with_params(method, path)
        return None if matched is None else matched[0]

    def match_with_params(self, method: str, path: str) -> tuple[Any, dict[str, Any]] | None:
        """Match a request method and path and return the route entry with converted path parameters."""
        method_upper = method.upper()
        static_entry = self._static_routes.get(method_upper, {}).get(path)
        if static_entry is not None:
            return static_entry, {}

        root = self._trees.get(method_upper)
        if root is not None:
            segments = _split_path_segments(path)
            raw_params: dict[str, Any] = {}
            matched_entry = _match_trie(root, segments, 0, raw_params)
            if matched_entry is not None:
                return matched_entry, raw_params

        for entry in self._fallback_routes.get(method_upper, ()):
            pattern = getattr(entry, "regex_pattern", None)
            if pattern is None:
                continue
            matched = pattern.match(path)
            if matched is not None:
                raw_groups = matched.groupdict()
                param_types = getattr(entry, "param_types", {})
                try:
                    params = convert_path_params(raw_groups, param_types) if raw_groups else {}
                except (ValueError, TypeError):
                    continue
                return entry, params
        return None

    def allowed_methods(self, path: str) -> list[str]:
        """Return a sorted list of HTTP methods matching ``path`` for 405 Allow generation."""
        allowed: set[str] = set()
        for method in self._by_method:
            if self.match(method, path) is not None:
                allowed.add(method)
        return sorted(allowed)

    def convert_params(
        self,
        route_entry: Any,
        raw_params: dict[str, str],
    ) -> dict[str, Any]:
        """Convert raw string path parameters using the route's pre-compiled converters."""
        param_types = getattr(route_entry, "param_types", {})
        return convert_path_params(raw_params, param_types)

    def _allocate_id(self) -> int:
        while self._next_id in self.routes:
            self._next_id += 1
        assigned = self._next_id
        self._next_id += 1
        return assigned

    def _index_entry(self, handler_id: int, entry: Any) -> None:
        self.routes[handler_id] = entry
        method_upper = str(getattr(entry, "method", "GET")).upper()
        self._by_method.setdefault(method_upper, []).append(entry)

        path_template = str(getattr(entry, "path_template", getattr(entry, "matchit_path", "/")))
        matchit_path = str(getattr(entry, "matchit_path", path_template))
        param_types: dict[str, str] = dict(getattr(entry, "param_types", {}))

        if "{" not in matchit_path and "{" not in path_template:
            self._static_routes.setdefault(method_upper, {})[path_template] = entry
            return

        if _insert_trie_route(self._trees.setdefault(method_upper, _TrieNode()), matchit_path, param_types, entry):
            return
        self._fallback_routes.setdefault(method_upper, []).append(entry)


class BaseRouteCompiler:
    """Framework-neutral base compiler providing path normalization, monotonic IDs, and parameter conversion."""

    __slots__ = ("_next_id",)

    def __init__(self) -> None:
        """Initialize the base route compiler with a monotonic handler ID counter."""
        self._next_id = 0

    def allocate_handler_id(self) -> int:
        """Return the next strictly increasing handler identifier."""
        self._next_id += 1
        return self._next_id

    def normalize_path(self, path: str) -> str:
        """Convert a typed route template into a matchit 0.9 pattern."""
        return normalize_path_for_matchit(path)

    def extract_param_types(self, path: str) -> dict[str, str]:
        """Extract parameter name to type-name mappings from a route template."""
        return extract_param_types_from_path(path)

    def convert_params(self, raw_params: dict[str, str], param_types: dict[str, str]) -> dict[str, Any]:
        """Convert raw string path parameters using ``PARAM_CONVERTERS``."""
        return convert_path_params(raw_params, param_types)

    def compile_route(
        self,
        method: str,
        path_template: str,
        *,
        handler: Any = None,
        name: str | None = None,
        handler_id: int | None = None,
    ) -> ExtractedRoute:
        """Compile a single method and path template into an ``ExtractedRoute``."""
        normalized_method = method.upper()
        normalized_path = path_template if path_template.startswith("/") else f"/{path_template}"
        matchit_path = self.normalize_path(normalized_path)
        resolved_id = self.allocate_handler_id() if handler_id is None else handler_id
        return ExtractedRoute(
            handler_id=resolved_id,
            method=normalized_method,
            path_template=normalized_path,
            matchit_path=matchit_path,
            param_types=self.extract_param_types(normalized_path),
            regex_pattern=compile_match_regex(normalized_path),
            name=name,
            handler=handler,
        )

    def build_table(self, routes: Iterable[ExtractedRoute]) -> RouterTable:
        """Build a ``RouterTable`` from compiled ``ExtractedRoute`` instances."""
        return RouterTable(list(routes))

    def compile(self, app: Any) -> RouterTable:
        """Compile routes exposed on ``app.routes`` into a ``RouterTable``."""
        compiled: list[ExtractedRoute] = []
        for route in getattr(app, "routes", ()):
            path_template = getattr(route, "path_template", getattr(route, "path", None))
            method = getattr(route, "method", None)
            if not isinstance(path_template, str) or not isinstance(method, str):
                continue
            compiled.append(
                self.compile_route(
                    method,
                    path_template,
                    handler=getattr(route, "handler", getattr(route, "endpoint", None)),
                    name=getattr(route, "name", None),
                )
            )
        return self.build_table(compiled)


def _parse_int_param(raw: str) -> int:
    """Parse a strict non-negative ASCII digit integer path parameter."""
    if not raw or not raw.isascii() or not raw.isdigit():
        msg = f"invalid integer path parameter: {raw!r}"
        raise ValueError(msg)
    return int(raw)


def _parse_float_param(raw: str) -> float:
    """Parse a strict finite non-negative float path parameter without underscores."""
    if not raw or "_" in raw or not _NONNEG_FLOAT_RE.match(raw):
        msg = f"invalid float path parameter: {raw!r}"
        raise ValueError(msg)
    val = float(raw)
    if not math.isfinite(val) or val < 0.0:
        msg = f"invalid float path parameter: {raw!r}"
        raise ValueError(msg)
    return val


PARAM_CONVERTERS: dict[str, Callable[[str], Any]] = {
    "str": str,
    "string": str,
    "int": _parse_int_param,
    "float": _parse_float_param,
    "uuid": UUID,
    "decimal": Decimal,
    "date": date.fromisoformat,
    "datetime": datetime.fromisoformat,
    "time": time.fromisoformat,
    "timedelta": parse_timedelta,
    "path": parse_path_param,
    "slug": str,
}


def _fnv1a_write(h: int, data: bytes) -> int:
    """Update FNV-1a hash with each byte of ``data``."""
    for b in data:
        h ^= b
        h = (h * _FNV_PRIME) & _MASK_64
    return h


def extract_param_types_from_path(path: str) -> dict[str, str]:
    param_types: dict[str, str] = {}
    for segment in path.split("/"):
        matched = _SEGMENT_PARAM_RE.match(segment)
        if matched is not None:
            is_catchall, param_name, param_type = matched.group(1), matched.group(2), matched.group(3)
            param_types[param_name] = "path" if is_catchall else (param_type or "str")
            continue
        if "{" in segment:
            for inline in _INLINE_PARAM_RE.finditer(segment):
                is_catchall, param_name, param_type = inline.group(1), inline.group(2), inline.group(3)
                param_types[param_name] = "path" if is_catchall else (param_type or "str")
    return param_types


def compile_match_regex(path_template: str) -> re.Pattern[str]:
    parts: list[str] = []
    for segment in path_template.split("/"):
        matched = _SEGMENT_PARAM_RE.match(segment)
        if matched is not None:
            is_catchall, param_name, param_type = matched.group(1), matched.group(2), matched.group(3) or "str"
            if is_catchall or param_type == "path":
                parts.append(f"(?P<{param_name}>.+)")
            else:
                parts.append(f"(?P<{param_name}>[^/]+)")
            continue
        if "{" in segment:
            seg_parts: list[str] = []
            cursor = 0
            for inline in _INLINE_PARAM_RE.finditer(segment):
                if inline.start() > cursor:
                    seg_parts.append(re.escape(segment[cursor : inline.start()]))
                is_catchall, param_name, param_type = inline.group(1), inline.group(2), inline.group(3) or "str"
                if is_catchall or param_type == "path":
                    seg_parts.append(f"(?P<{param_name}>.+)")
                else:
                    seg_parts.append(f"(?P<{param_name}>[^/]+?)")
                cursor = inline.end()
            if cursor < len(segment):
                seg_parts.append(re.escape(segment[cursor:]))
            parts.append("".join(seg_parts))
            continue
        parts.append(re.escape(segment))
    pattern = "/".join(parts) or "/"
    return re.compile(f"^{pattern}$")


class _TrieNode:
    """Segment trie node resolving static segments before typed parameters and catch-alls."""

    __slots__ = ("param_children", "route", "static_children", "wildcard_child")

    def __init__(self) -> None:
        self.static_children: dict[str, _TrieNode] = {}
        self.param_children: list[tuple[str, str, _TrieNode]] = []
        self.wildcard_child: tuple[str, _TrieNode] | None = None
        self.route: Any = None


def _split_path_segments(path: str) -> list[str]:
    if not path:
        return []
    if path.startswith("/"):
        return path.split("/")[1:]
    return path.split("/")


def _insert_trie_route(
    root: _TrieNode,
    matchit_path: str,
    param_types: dict[str, str],
    entry: Any,
) -> bool:
    node = root
    segments = _split_path_segments(matchit_path)
    for idx, segment in enumerate(segments):
        if segment.startswith("{*") and segment.endswith("}"):
            if idx != len(segments) - 1:
                return False
            param_name = segment[2:-1]
            if not param_name or "{" in param_name or "}" in param_name:
                return False
            if node.wildcard_child is not None and node.wildcard_child[0] == param_name:
                child = node.wildcard_child[1]
            else:
                child = _TrieNode()
                node.wildcard_child = (param_name, child)
            child.route = entry
            return True

        if segment.startswith("{") and segment.endswith("}"):
            inner = segment[1:-1]
            if "{" in inner or "}" in inner:
                return False
            param_name, _, explicit_type = inner.partition(":")
            if not param_name:
                return False
            param_type = explicit_type or param_types.get(param_name, "str")
            child = _get_or_create_param_child(node, param_name, param_type)
            node = child
            continue

        if "{" in segment or "}" in segment:
            return False
        static_child = node.static_children.get(segment)
        if static_child is None:
            static_child = _TrieNode()
            node.static_children[segment] = static_child
        node = static_child

    node.route = entry
    return True


def _get_or_create_param_child(node: _TrieNode, param_name: str, param_type: str) -> _TrieNode:
    for existing_name, existing_type, existing_child in node.param_children:
        if existing_name == param_name and existing_type == param_type:
            return existing_child
    child = _TrieNode()
    node.param_children.append((param_name, param_type, child))
    node.param_children.sort(key=lambda item: 1 if item[1] in _GENERIC_PARAM_TYPES else 0)
    return child


def _match_trie(
    node: _TrieNode,
    segments: list[str],
    index: int,
    params: dict[str, Any],
) -> Any | None:
    if index == len(segments):
        return node.route

    segment = segments[index]
    static_child = node.static_children.get(segment)
    if static_child is not None:
        matched = _match_trie(static_child, segments, index + 1, params)
        if matched is not None:
            return matched

    if segment != "":
        for param_name, param_type, param_child in node.param_children:
            converter = PARAM_CONVERTERS.get(param_type, str)
            try:
                converted_val = converter(segment)
            except (ValueError, TypeError):
                continue
            had_prev = param_name in params
            prev_val = params.get(param_name)
            params[param_name] = converted_val
            matched = _match_trie(param_child, segments, index + 1, params)
            if matched is not None:
                return matched
            if had_prev:
                params[param_name] = prev_val
            else:
                params.pop(param_name, None)

    if node.wildcard_child is not None:
        param_name, wildcard_node = node.wildcard_child
        if wildcard_node.route is not None:
            params[param_name] = "/".join(segments[index:])
            return wildcard_node.route

    return None


def coerce_path_converter(
    name: str | PathParamConverter,
    parser: Callable[[str], Any] | None = None,
    *,
    regex: str | re.Pattern[str] | None = None,
    formatter: Callable[[Any], str] | None = None,
    openapi_schema: Mapping[str, Any] | None = None,
    on_error: Literal["not_found", "validation_error"] = "not_found",
) -> PathParamConverter:
    """Normalize converter registration arguments into a validated ``PathParamConverter``."""
    raw_name: Any = name
    if isinstance(raw_name, PathParamConverter):
        if (
            parser is not None
            or regex is not None
            or formatter is not None
            or openapi_schema is not None
            or on_error != "not_found"
        ):
            msg = "Cannot pass extra converter options when supplying a PathParamConverter instance"
            raise ValueError(msg)
        return raw_name
    if not isinstance(raw_name, str):
        msg = f"converter name must be str or PathParamConverter, got {type(raw_name).__name__}"
        raise TypeError(msg)
    if parser is None:
        msg = "parser is required when registering a path parameter converter by name"
        raise ValueError(msg)
    return PathParamConverter(
        name=raw_name,
        parser=parser,
        regex=regex,
        formatter=formatter,
        openapi_schema=openapi_schema,
        on_error=on_error,
    )
