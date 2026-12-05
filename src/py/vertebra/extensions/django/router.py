"""Django URLPattern / URLResolver to Vertebra CompiledRouter compiler."""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Any

import msgspec

from vertebra.server._fastpath_core import coerce_path_param
from vertebra.server._routing import make_handler_id
from vertebra.utils.module_loader import import_optional

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Mapping

__all__ = (
    "CompiledRouter",
    "RouteCompiler",
    "RouteEntry",
    "convert_django_pattern",
)

_DJANGO_PARAM_RE = re.compile(r"<(?:(?P<converter>[a-zA-Z_][a-zA-Z0-9_]*):)?(?P<name>[a-zA-Z_][a-zA-Z0-9_]*)>")
_REGEX_GROUP_RE = re.compile(r"\(\?P<(?P<name>[a-zA-Z_][a-zA-Z0-9_]*)>(?P<expr>[^)]+)\)")
_MATCHIT_TOKEN_RE = re.compile(r"\{(?P<wild>\*?)(?P<name>[a-zA-Z_][a-zA-Z0-9_]*)\}")

_CONVERTER_REGEX: dict[str, str] = {
    "int": r"[0-9]+",
    "uuid": r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
    "slug": r"[-a-zA-Z0-9_]+",
    "path": r".+",
    "str": r"[^/]+",
}

_DEFAULT_METHODS: tuple[str, ...] = ("GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS")


def _strip_single_anchors(pattern_str: str) -> str:
    """Remove at most one leading ``^`` and one trailing ``$`` anchor from a route pattern."""
    cleaned = pattern_str.removeprefix("^")
    if cleaned.endswith("$") and not cleaned.endswith(r"\$"):
        cleaned = cleaned[:-1]
    return cleaned


def _convert_django_pattern_with_regex(
    pattern_str: str,
    *,
    is_regex: bool = False,
) -> tuple[str, tuple[tuple[str, str], ...], dict[str, str]]:
    """Convert a Django route pattern into matchit syntax, converter pairs, and optional raw group regexes."""
    cleaned = _strip_single_anchors(pattern_str)
    converters: list[tuple[str, str]] = []
    regex_overrides: dict[str, str] = {}

    if is_regex or "(?P<" in cleaned:

        def _replace_re(match: re.Match[str]) -> str:
            name = match.group("name")
            expr = match.group("expr")
            conv = "int" if expr in {r"\d+", "[0-9]+"} else ("path" if ".*" in expr or ".+" in expr else "str")
            converters.append((name, conv))
            regex_overrides[name] = expr
            if conv == "path":
                return f"{{*{name}}}"
            return f"{{{name}}}"

        converted = _REGEX_GROUP_RE.sub(_replace_re, cleaned)
    else:

        def _replace_path(match: re.Match[str]) -> str:
            conv = (match.group("converter") or "str").lower()
            name = match.group("name")
            converters.append((name, conv))
            if conv == "path":
                return f"{{*{name}}}"
            return f"{{{name}}}"

        converted = _DJANGO_PARAM_RE.sub(_replace_path, cleaned)

    if not converted.startswith("/"):
        converted = "/" + converted
    return converted, tuple(converters), regex_overrides


def convert_django_pattern(
    pattern_str: str,
    *,
    is_regex: bool = False,
) -> tuple[str, tuple[tuple[str, str], ...]]:
    """Convert a Django ``path()`` or ``re_path()`` route string into matchit 0.9 syntax.

    Args:
        pattern_str: Django URL route pattern string.
        is_regex: Whether the pattern originates from ``re_path()`` / regex syntax.

    Returns:
        Tuple of ``(matchit_pattern, ((param_name, converter_name), ...))``.
    """
    converted, converters, _ = _convert_django_pattern_with_regex(pattern_str, is_regex=is_regex)
    return converted, converters


def _compile_django_regex(
    matchit_path: str,
    param_converters: tuple[tuple[str, str], ...] = (),
    regex_overrides: Mapping[str, str] | None = None,
) -> re.Pattern[str]:
    """Compile a normalized matchit path into a typed named-group regex, supporting inline parameters."""
    converter_map = dict(param_converters)
    overrides = regex_overrides or {}
    segments: list[str] = []
    for seg in matchit_path.split("/"):
        if "{" not in seg:
            segments.append(re.escape(seg))
            continue
        parts: list[str] = []
        cursor = 0
        for match in _MATCHIT_TOKEN_RE.finditer(seg):
            start, end = match.span()
            if start > cursor:
                parts.append(re.escape(seg[cursor:start]))
            wild = match.group("wild")
            name = match.group("name")
            if name in overrides:
                expr = overrides[name]
            elif wild == "*":
                expr = _CONVERTER_REGEX["path"]
            else:
                conv = converter_map.get(name, "str")
                expr = _CONVERTER_REGEX.get(conv, _CONVERTER_REGEX["str"])
            parts.append(f"(?P<{name}>{expr})")
            cursor = end
        if cursor < len(seg):
            parts.append(re.escape(seg[cursor:]))
        segments.append("".join(parts))
    joined = "/".join(segments) or "/"
    return re.compile(f"\\A{joined}\\Z")


class RouteEntry(msgspec.Struct, frozen=True, gc=False):
    """Metadata for a compiled Django URL pattern."""

    pattern: str
    """Original Django URL route string."""

    matchit_path: str
    """Normalized matchit path template."""

    name: str
    """Django URL pattern name."""

    methods: tuple[str, ...]
    """Allowed uppercase HTTP methods for this entry."""

    handler_id: int
    """Deterministic handler identifier within the compiled router."""

    callback: Callable[..., Any]
    """Target Django view callable."""

    regex_pattern: re.Pattern[str]
    """Compiled anchored regular expression matching request paths."""

    param_converters: tuple[tuple[str, str], ...] = ()
    """Ordered ``(param_name, converter_name)`` pairs extracted from the pattern."""

    is_fastpath_eligible: bool = False
    """Whether the callback explicitly opted into direct fastpath dispatch."""


class CompiledRouter:
    """Compiled route matcher mapping ``(method, path)`` to ``(handler_id, params)``."""

    __slots__ = ("_by_method",)

    def __init__(self, entries: dict[int, RouteEntry]) -> None:
        by_method: dict[str, list[RouteEntry]] = {}
        for entry in entries.values():
            for method in entry.methods:
                by_method.setdefault(method.upper(), []).append(entry)
        self._by_method = by_method

    def match_route(self, method: str, path: str) -> tuple[int, dict[str, str]] | None:
        """Match ``(method, path)`` and return ``(handler_id, raw_params)``, skipping coercion mismatches."""
        for entry in self._by_method.get(method.upper(), ()):
            matched = entry.regex_pattern.match(path)
            if matched is None:
                continue
            raw_params = matched.groupdict()
            if entry.param_converters:
                valid = True
                for param_name, converter_name in entry.param_converters:
                    raw_val = raw_params.get(param_name)
                    if raw_val is None:
                        continue
                    try:
                        coerce_path_param(raw_val, converter_name)
                    except (ValueError, TypeError):
                        valid = False
                        break
                if not valid:
                    continue
            return entry.handler_id, raw_params
        return None


class RouteCompiler:
    """Recursively walks Django ``URLPattern`` and ``URLResolver`` trees into a ``CompiledRouter``."""

    __slots__ = ("_entries", "_router")

    def __init__(
        self,
        *,
        urlpatterns: Iterable[Any] | None = None,
        urlconf: str | Any = None,
    ) -> None:
        self._entries: dict[int, RouteEntry] = {}
        self._router: CompiledRouter | None = None
        if urlpatterns is not None:
            self.compile_urlpatterns(urlpatterns)
        elif urlconf is not None:
            self.compile_urlconf(urlconf)

    @property
    def entries(self) -> list[RouteEntry]:
        """Return the compiled ``RouteEntry`` list."""
        return list(self._entries.values())

    @property
    def entries_by_id(self) -> dict[int, RouteEntry]:
        """Return mapping from ``handler_id`` to ``RouteEntry``."""
        return self._entries

    @property
    def router(self) -> CompiledRouter:
        """Return the compiled router."""
        if self._router is None:
            self._router = CompiledRouter(self._entries)
        return self._router

    def compile_urlconf(self, urlconf: str | Any) -> CompiledRouter:
        """Compile a Django ``ROOT_URLCONF`` module path or module object."""
        mod = import_optional(urlconf) if isinstance(urlconf, str) else urlconf
        patterns = getattr(mod, "urlpatterns", ()) if mod is not None else ()
        return self.compile_urlpatterns(patterns)

    def compile_urlpatterns(self, urlpatterns: Iterable[Any], *, prefix: str = "") -> CompiledRouter:
        """Walk an iterable of Django ``URLPattern`` and ``URLResolver`` objects."""
        for item in urlpatterns:
            raw_pat = getattr(item, "pattern", getattr(item, "route", ""))
            regex_attr = getattr(raw_pat, "_regex", None)
            route_attr = getattr(raw_pat, "_route", None)
            is_regex = regex_attr is not None
            pat_str = str(regex_attr if is_regex else (route_attr if route_attr is not None else raw_pat))
            if prefix:
                clean_prefix = _strip_single_anchors(prefix).rstrip("/")
                clean_part = pat_str.removeprefix("^").lstrip("/")
                combined = f"{clean_prefix}/{clean_part}" if clean_prefix else clean_part
            else:
                combined = pat_str
            nested = getattr(item, "url_patterns", None)
            if nested is not None:
                self.compile_urlpatterns(nested, prefix=combined)
                continue
            callback = getattr(item, "callback", None)
            if callback is None:
                continue
            name = str(getattr(item, "name", None) or getattr(callback, "__name__", "view"))
            methods = getattr(callback, "__vertebra_methods__", _DEFAULT_METHODS)
            self.register_pattern(combined, name, tuple(methods), callback, is_regex=is_regex)
        self._router = CompiledRouter(self._entries)
        return self._router

    def register_pattern(
        self,
        pattern_str: str,
        name: str,
        methods: tuple[str, ...],
        callback: Callable[..., Any],
        *,
        is_regex: bool = False,
    ) -> None:
        """Register a single Django URL pattern and view callback."""
        matchit_path, converters, regex_overrides = _convert_django_pattern_with_regex(
            pattern_str,
            is_regex=is_regex,
        )
        regex_pattern = _compile_django_regex(matchit_path, converters, regex_overrides)
        is_fast = bool(getattr(callback, "__vertebra_fastpath__", False))
        for method in methods:
            method_upper = method.upper()
            handler_id = make_handler_id(method_upper, matchit_path)
            if handler_id in self._entries:
                existing = self._entries[handler_id]
                if existing.param_converters != converters or existing.pattern != pattern_str:
                    discriminator = ",".join(f"{k}:{v}" for k, v in converters) or pattern_str
                    handler_id = make_handler_id(method_upper, f"{matchit_path}#{discriminator}")
                    salt = 1
                    while handler_id in self._entries:
                        handler_id = make_handler_id(method_upper, f"{matchit_path}#{discriminator}#{salt}")
                        salt += 1
            self._entries[handler_id] = RouteEntry(
                pattern=pattern_str,
                matchit_path=matchit_path,
                name=name,
                methods=(method_upper,),
                handler_id=handler_id,
                callback=callback,
                regex_pattern=regex_pattern,
                param_converters=converters,
                is_fastpath_eligible=is_fast,
            )
