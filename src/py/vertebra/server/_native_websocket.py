"""Native WebSocket route matching and the ASGI adapter that runs WebSocket handlers."""

from collections.abc import Iterator
from typing import Any, cast

import msgspec

from vertebra.framework._app import Vertebra
from vertebra.framework._router import (
    WEBSOCKET_METHOD,
    ParamSpec,
    Route,
    _coerce_param,
    _split_path,
    handler_id,
    is_servable_websocket_handler,
)
from vertebra.server._handler_spec import HandlerSpec, compile_handler_spec
from vertebra.server._realtime import _join_prefix, collect_realtime_mounts, ingress_eligible_mounts
from vertebra.typing import ImproperConfigurationError

__all__ = (
    "NativeWebSocketMatch",
    "NativeWebSocketRouter",
)


class NativeWebSocketMatch(msgspec.Struct, frozen=True, gc=False):
    """A native WebSocket route matched for one request path."""

    route: Route
    """Registered route, with app-level layers merged."""
    app: Vertebra
    """Application that owns the route."""
    spec: HandlerSpec
    """Compiled handler specification."""
    root_path: str
    """Mount prefix of the owning application, empty for the root application."""
    path: str
    """Request path with ``root_path`` removed."""
    raw_path_params: dict[str, str]
    """Path parameters as matched, before type conversion."""


class NativeWebSocketRouter:
    """Matches request paths to the native WebSocket routes of an application tree.

    Construction collects every servable ``WEBSOCKET`` route of the application and of
    ``Vertebra`` applications mounted under it, checks them for conflicts, and compiles
    each handler, so configuration errors surface before any connection arrives.
    """

    __slots__ = ("_entries",)

    def __init__(self, entries: tuple["_RouteEntry", ...]) -> None:
        """Store pre-sorted route entries.

        Args:
            entries: Compiled entries, most specific first.
        """
        self._entries = entries

    @classmethod
    def from_app(cls, app: Vertebra) -> "NativeWebSocketRouter":
        """Collect, check, and compile the servable WebSocket routes under ``app``.

        Args:
            app: Root application.

        Returns:
            Router over every servable route.

        Raises:
            ImproperConfigurationError: Two applications register the same full path, a
                route sits under a LiveState prefix that the ingress serves, or a handler
                fails to compile.
        """
        live_prefixes = tuple(
            prefix.rstrip("/") for prefix, _ in ingress_eligible_mounts(collect_realtime_mounts(app.mounts))
        )
        entries: list[_RouteEntry] = []
        seen: set[str] = set()
        for root_path, owner in _walk_apps(app, ""):
            for route in owner.websocket_routes:
                if not is_servable_websocket_handler(route.handler):
                    continue
                full_path = _join_prefix(root_path, route.path) if root_path else route.path
                if full_path in seen:
                    msg = f"WebSocket route {full_path!r} is registered by more than one application"
                    raise ImproperConfigurationError(msg)
                seen.add(full_path)
                for prefix in live_prefixes:
                    if full_path == prefix or full_path.startswith(f"{prefix}/"):
                        msg = f"WebSocket route {full_path!r} is under the LiveState prefix {prefix!r}"
                        raise ImproperConfigurationError(msg)
                wrapper = owner.websocket_handlers[handler_id(WEBSOCKET_METHOD, route.path)]
                try:
                    spec = compile_handler_spec(wrapper)
                except Exception as exc:
                    msg = f"WebSocket route {full_path!r} failed to compile: {exc}"
                    raise ImproperConfigurationError(msg) from exc
                bound_route = cast("Route", cast("Any", wrapper).__vertebra_bound_route__)
                segments = tuple(_parse_full_segments(root_path, bound_route))
                entries.append(_RouteEntry(segments, bound_route, owner, spec, root_path))
        entries.sort(key=lambda entry: (-entry.static_count, -len(entry.segments)))
        return cls(tuple(entries))

    def __bool__(self) -> bool:
        """Return whether the router holds any route."""
        return bool(self._entries)

    def match(self, path: str) -> NativeWebSocketMatch | None:
        """Return the most specific route matching ``path``.

        A typed path parameter that does not convert is not a match.

        Args:
            path: Decoded request path.

        Returns:
            The match, or ``None``.
        """
        parts = _split_path(path)
        for entry in self._entries:
            raw = entry.match(parts)
            if raw is None:
                continue
            stripped = path[len(entry.root_path) :] if entry.root_path else path
            return NativeWebSocketMatch(
                route=entry.route,
                app=entry.app,
                spec=entry.spec,
                root_path=entry.root_path,
                path=stripped or "/",
                raw_path_params=raw,
            )
        return None


class _RouteEntry:
    """One compiled route with its full-path segments."""

    __slots__ = ("app", "root_path", "route", "segments", "spec", "static_count")

    def __init__(
        self,
        segments: tuple[str | ParamSpec, ...],
        route: Route,
        app: Vertebra,
        spec: HandlerSpec,
        root_path: str,
    ) -> None:
        self.segments = segments
        self.route = route
        self.app = app
        self.spec = spec
        self.root_path = root_path
        self.static_count = sum(1 for segment in segments if isinstance(segment, str))

    def match(self, parts: list[str]) -> dict[str, str] | None:
        """Return raw path parameters when ``parts`` fits the template, else ``None``."""
        raw: dict[str, str] = {}
        index = 0
        count = len(parts)
        for segment in self.segments:
            if isinstance(segment, str):
                if index >= count or parts[index] != segment:
                    return None
                index += 1
                continue
            if segment.param_type == "path":
                remainder = "/".join(parts[index:])
                if not remainder:
                    return None
                raw[segment.name] = remainder
                return raw
            if index >= count:
                return None
            value = parts[index]
            try:
                _coerce_param(segment.param_type, value)
            except ValueError:
                return None
            raw[segment.name] = value
            index += 1
        return raw if index == count else None


def _walk_apps(app: Vertebra, root_path: str) -> Iterator[tuple[str, Vertebra]]:
    yield root_path, app
    for prefix, target, _protocol in app.mounts:
        if isinstance(target, Vertebra):
            joined = _join_prefix(root_path, prefix)
            yield from _walk_apps(target, "" if joined == "/" else joined)


def _parse_full_segments(root_path: str, route: Route) -> Iterator[str | ParamSpec]:
    yield from _split_path(root_path)
    yield from route.segments
