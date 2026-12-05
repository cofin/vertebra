"""Flask / Werkzeug URLMap to Vertebra CompiledRouter compiler."""

from __future__ import annotations

import ast
import re
from typing import TYPE_CHECKING, Any

import msgspec

from vertebra.server._routing import make_handler_id

if TYPE_CHECKING:
    from collections.abc import Callable

__all__ = (
    "CompiledRouter",
    "RouteCompiler",
    "RouteEntry",
    "convert_werkzeug_rule",
)

_WERKZEUG_PARAM_RE = re.compile(
    r"<(?:(?P<converter>[a-zA-Z_][a-zA-Z0-9_]*)(?:\((?P<args>[^)]*)\))?:)?(?P<name>[a-zA-Z_][a-zA-Z0-9_]*)>"
)
_UUID_SEGMENT_PATTERN = r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
_CONVERTER_SPECIFICITY: dict[str, int] = {
    "uuid": 0,
    "any": 1,
    "int": 2,
    "float": 3,
    "string": 5,
    "default": 5,
    "path": 6,
}


def convert_werkzeug_rule(rule_str: str) -> tuple[str, tuple[tuple[str, str], ...]]:
    """Convert a Werkzeug URL rule ``/users/<int(min=1):user_id>/<path:rest>`` into matchit syntax.

    Args:
        rule_str: Werkzeug route pattern string.

    Returns:
        Tuple of ``(matchit_pattern, ((param_name, converter_name), ...))``.
    """
    converters: list[tuple[str, str]] = []

    def _replace(match: re.Match[str]) -> str:
        conv = (match.group("converter") or "string").lower()
        name = match.group("name")
        converters.append((name, conv))
        if conv == "path":
            return f"{{*{name}}}"
        return f"{{{name}}}"

    converted = _WERKZEUG_PARAM_RE.sub(_replace, rule_str)
    if not converted.startswith("/"):
        converted = "/" + converted
    return converted, tuple(converters)


def _parse_converter_args(raw_args: str | None) -> tuple[list[Any], dict[str, Any]]:
    """Parse Werkzeug converter positional and keyword arguments safely without eval."""
    if not raw_args or not raw_args.strip():
        return [], {}
    pos_args: list[Any] = []
    kw_args: dict[str, Any] = {}
    for token in raw_args.split(","):
        item = token.strip()
        if not item:
            continue
        if "=" in item:
            key, _, raw_val = item.partition("=")
            key_clean = key.strip()
            val_clean = raw_val.strip()
            try:
                kw_args[key_clean] = ast.literal_eval(val_clean)
            except (ValueError, SyntaxError):
                kw_args[key_clean] = val_clean
        else:
            try:
                pos_args.append(ast.literal_eval(item))
            except (ValueError, SyntaxError):
                pos_args.append(item)
    return pos_args, kw_args


def _build_segment_pattern(
    conv: str,
    raw_args: str | None,
) -> tuple[str, tuple[float | None, float | None] | None, int]:
    """Return ``(regex_fragment, numeric_bounds, specificity_rank)`` for a Werkzeug converter."""
    pos_args, kw_args = _parse_converter_args(raw_args)
    if conv == "path":
        return r".+", None, _CONVERTER_SPECIFICITY["path"]
    if conv == "uuid":
        return _UUID_SEGMENT_PATTERN, None, _CONVERTER_SPECIFICITY["uuid"]
    if conv == "any":
        if pos_args:
            choices = "|".join(re.escape(str(item)) for item in pos_args)
            return f"(?:{choices})", None, _CONVERTER_SPECIFICITY["any"]
        return r"[^/]+", None, _CONVERTER_SPECIFICITY["string"]
    if conv == "int":
        signed = bool(kw_args.get("signed", False))
        fixed_digits = kw_args.get("fixed_digits")
        min_val = kw_args.get("min")
        max_val = kw_args.get("max")
        digits_re = rf"\d{{{int(fixed_digits)}}}" if isinstance(fixed_digits, int) and fixed_digits > 0 else r"\d+"
        sign_re = r"-?" if signed else ""
        bounds = (
            (float(min_val) if isinstance(min_val, (int, float)) else None),
            (float(max_val) if isinstance(max_val, (int, float)) else None),
        )
        return f"{sign_re}{digits_re}", bounds if (bounds[0] is not None or bounds[1] is not None) else None, 2
    if conv == "float":
        signed = bool(kw_args.get("signed", False))
        min_val = kw_args.get("min")
        max_val = kw_args.get("max")
        sign_re = r"-?" if signed else ""
        bounds = (
            (float(min_val) if isinstance(min_val, (int, float)) else None),
            (float(max_val) if isinstance(max_val, (int, float)) else None),
        )
        return (
            rf"{sign_re}\d+(?:\.\d+)?",
            bounds if (bounds[0] is not None or bounds[1] is not None) else None,
            3,
        )
    if conv in ("string", "default"):
        length = kw_args.get("length")
        minlength = kw_args.get("minlength")
        maxlength = kw_args.get("maxlength")
        if isinstance(length, int) and length >= 0:
            return rf"[^/]{{{length}}}", None, 4
        if isinstance(minlength, int) or isinstance(maxlength, int):
            lo = int(minlength) if isinstance(minlength, int) else 1
            hi = str(int(maxlength)) if isinstance(maxlength, int) else ""
            return rf"[^/]{{{lo},{hi}}}", None, 4
        return r"[^/]+", None, _CONVERTER_SPECIFICITY["string"]
    return r"[^/]+", None, 4


def _compile_werkzeug_rule_matcher(
    rule_str: str,
) -> tuple[re.Pattern[str], tuple[tuple[str, float | None, float | None], ...], tuple[int, int, int]]:
    """Compile a Werkzeug URL rule into a typed regex, numeric bounds checks, and sort key."""
    pos = 0
    parts: list[str] = []
    bounds_list: list[tuple[str, float | None, float | None]] = []
    param_ranks: list[int] = []
    static_chars = 0
    for match in _WERKZEUG_PARAM_RE.finditer(rule_str):
        literal = rule_str[pos : match.start()]
        static_chars += len(literal)
        parts.append(re.escape(literal))
        conv = (match.group("converter") or "string").lower()
        name = match.group("name")
        frag, bounds, rank = _build_segment_pattern(conv, match.group("args"))
        parts.append(f"(?P<{name}>{frag})")
        if bounds is not None:
            bounds_list.append((name, bounds[0], bounds[1]))
        param_ranks.append(rank)
        pos = match.end()
    tail = rule_str[pos:]
    static_chars += len(tail)
    parts.append(re.escape(tail))
    pattern = "".join(parts) or "/"
    if not pattern.startswith("/"):
        pattern = "/" + pattern
    has_path = 1 if any(r == _CONVERTER_SPECIFICITY["path"] for r in param_ranks) else 0
    max_rank = max(param_ranks, default=0)
    sort_key = (has_path, max_rank, -static_chars)
    return re.compile(f"^{pattern}$"), tuple(bounds_list), sort_key


def _compile_werkzeug_regex(rule_str: str) -> re.Pattern[str]:
    """Compile a Werkzeug URL rule into a typed named-group regular expression."""
    pattern, _, _ = _compile_werkzeug_rule_matcher(rule_str)
    return pattern


class RouteEntry(msgspec.Struct, frozen=True, gc=False):
    """Metadata for a compiled Flask route rule."""

    rule: str
    """Original Werkzeug URL rule string."""

    matchit_path: str
    """Normalized matchit 0.9 path pattern."""

    endpoint: str
    """Flask endpoint name."""

    methods: tuple[str, ...]
    """HTTP methods accepted by this route entry."""

    handler_id: int
    """Stable uint64 handler identifier."""

    view_func: Callable[..., Any]
    """Target Flask view callable."""

    regex_pattern: re.Pattern[str]
    """Compiled typed regular expression for matching."""

    param_converters: tuple[tuple[str, str], ...] = ()
    """Ordered ``(param_name, converter_name)`` pairs."""

    is_fastpath_eligible: bool = False
    """Whether the view opted into direct fastpath dispatch via ``@vertebra_route``."""

    numeric_bounds: tuple[tuple[str, float | None, float | None], ...] = ()
    """Optional ``(param_name, min_val, max_val)`` constraints from converter arguments."""

    specificity_key: tuple[int, int, int] = (0, 0, 0)
    """Deterministic matcher ordering placing static and typed rules ahead of generic rules."""


class CompiledRouter:
    """Compiled route matcher mapping ``(method, path)`` to ``(handler_id, params)``."""

    __slots__ = ("_by_method", "_static_by_method")

    def __init__(self, entries: dict[int, RouteEntry]) -> None:
        static_by_method: dict[str, dict[str, int]] = {}
        dynamic_by_method: dict[str, list[RouteEntry]] = {}
        for entry in entries.values():
            is_static = not entry.param_converters and "<" not in entry.rule
            norm_rule = entry.rule if entry.rule.startswith("/") else f"/{entry.rule}"
            for method in entry.methods:
                method_upper = method.upper()
                if is_static:
                    static_by_method.setdefault(method_upper, {})[norm_rule] = entry.handler_id
                else:
                    dynamic_by_method.setdefault(method_upper, []).append(entry)
        for dynamic_list in dynamic_by_method.values():
            dynamic_list.sort(key=lambda item: item.specificity_key)
        self._static_by_method = static_by_method
        self._by_method = dynamic_by_method

    def match_route(self, method: str, path: str) -> tuple[int, dict[str, str]] | None:
        """Match ``(method, path)`` and return ``(handler_id, raw_params)``."""
        method_upper = method.upper()
        static_hid = self._static_by_method.get(method_upper, {}).get(path)
        if static_hid is not None:
            return static_hid, {}
        for entry in self._by_method.get(method_upper, ()):
            matched = entry.regex_pattern.match(path)
            if matched is None:
                continue
            groups = matched.groupdict()
            if entry.numeric_bounds and not _satisfies_numeric_bounds(groups, entry.numeric_bounds):
                continue
            return entry.handler_id, groups
        return None


def _satisfies_numeric_bounds(
    groups: dict[str, str],
    bounds: tuple[tuple[str, float | None, float | None], ...],
) -> bool:
    for name, min_val, max_val in bounds:
        raw = groups.get(name)
        if raw is None:
            return False
        try:
            num = float(raw)
        except ValueError:
            return False
        if min_val is not None and num < min_val:
            return False
        if max_val is not None and num > max_val:
            return False
    return True


class RouteCompiler:
    """Compiles a Flask application's ``url_map`` into a ``CompiledRouter``."""

    __slots__ = ("_app", "_entries", "_router")

    def __init__(self, app: Any = None) -> None:
        self._app: Any = app
        self._entries: dict[int, RouteEntry] = {}
        self._router: CompiledRouter | None = None
        if app is not None:
            self.compile_app(app)

    @property
    def entries(self) -> dict[int, RouteEntry]:
        """Return mapping from ``handler_id`` to ``RouteEntry``."""
        return self._entries

    @property
    def router(self) -> CompiledRouter:
        """Return the compiled router, compiling lazily if needed."""
        if self._router is None:
            self._router = CompiledRouter(self._entries)
        return self._router

    def compile_app(self, app: Any) -> CompiledRouter:
        """Inspect ``app.url_map`` and ``app.view_functions`` and build a ``CompiledRouter``."""
        self._app = app
        url_map = getattr(app, "url_map", None)
        view_functions: dict[str, Callable[..., Any]] = getattr(app, "view_functions", {}) or {}
        if url_map is not None and hasattr(url_map, "iter_rules"):
            for rule_obj in url_map.iter_rules():
                endpoint = str(getattr(rule_obj, "endpoint", ""))
                if endpoint == "static" or endpoint.endswith(".static"):
                    continue
                view_func = view_functions.get(endpoint)
                if view_func is None:
                    continue
                rule_str = str(getattr(rule_obj, "rule", "/"))
                raw_methods = getattr(rule_obj, "methods", None) or ("GET",)
                methods = tuple(
                    sorted(str(m).upper() for m in raw_methods if str(m).upper() not in {"HEAD", "OPTIONS"})
                )
                if not methods:
                    methods = ("GET",)
                self.register_rule(rule_str, endpoint, methods, view_func)
        self._router = CompiledRouter(self._entries)
        return self._router

    def register_rule(
        self,
        rule_str: str,
        endpoint: str,
        methods: tuple[str, ...],
        view_func: Callable[..., Any],
    ) -> None:
        """Register a single Werkzeug rule and view function into the route table."""
        matchit_path, converters = convert_werkzeug_rule(rule_str)
        regex_pattern, numeric_bounds, specificity_key = _compile_werkzeug_rule_matcher(rule_str)
        is_fast = bool(getattr(view_func, "__vertebra_fastpath__", False))
        for method in methods:
            handler_id = self._allocate_handler_id(method, matchit_path, rule_str, endpoint)
            self._entries[handler_id] = RouteEntry(
                rule=rule_str,
                matchit_path=matchit_path,
                endpoint=endpoint,
                methods=(method,),
                handler_id=handler_id,
                view_func=view_func,
                regex_pattern=regex_pattern,
                param_converters=converters,
                is_fastpath_eligible=is_fast,
                numeric_bounds=numeric_bounds,
                specificity_key=specificity_key,
            )

    def _allocate_handler_id(self, method: str, matchit_path: str, rule_str: str, endpoint: str) -> int:
        handler_id = make_handler_id(method, matchit_path)
        if handler_id not in self._entries:
            return handler_id
        typed_id = make_handler_id(method, rule_str)
        if typed_id not in self._entries:
            return typed_id
        return make_handler_id(method, rule_str, name=endpoint)
