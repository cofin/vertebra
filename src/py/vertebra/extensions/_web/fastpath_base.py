"""Shared ASGI FastPath base class, Starlette/FastAPI request fallback, body preseeding, and response buffering."""

from __future__ import annotations

import threading
from typing import TYPE_CHECKING, Any, ClassVar, Self
from urllib.parse import parse_qsl

from vertebra.server._fastpath import wrap_asgi_fastpath
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import decode_json

if TYPE_CHECKING:
    from collections.abc import Callable

    BUFFERED_RESPONSE_TYPES: frozenset[type]

__all__ = (
    "BUFFERED_RESPONSE_TYPES",
    "AsgiFastPathBase",
    "FallbackStarletteRequest",
    "get_starlette_request_cls",
    "preseed_request_body",
    "serialize_buffered_response",
)


class AsgiFastPathBase[RouterTableT, CompiledRouteT]:
    """Shared ASGI FastPath lifecycle, route extraction, compilation, and wrapping base."""

    __slots__ = ("_app", "_compiled_routes", "_mount_prefix", "_router_table")

    _router_table_cls: ClassVar[type[Any] | None] = None

    def __init__(
        self,
        router_table: Any = None,
        *,
        app: Any = None,
        compiled_routes: dict[int, CompiledRouteT] | None = None,
        mount_prefix: str = "",
    ) -> None:
        resolved_app = app
        resolved_table = router_table
        if (
            resolved_app is None
            and resolved_table is not None
            and (self._router_table_cls is None or not isinstance(resolved_table, self._router_table_cls))
            and not hasattr(resolved_table, "match_with_params")
            and not hasattr(resolved_table, "match")
            and hasattr(resolved_table, "routes")
        ):
            resolved_app = resolved_table
            resolved_table = self._extract_routes(resolved_app)

        self._app = resolved_app
        self._mount_prefix = mount_prefix
        self._router_table: RouterTableT | None = None
        self._compiled_routes: dict[int, CompiledRouteT] = {}
        self.bind_app(resolved_app, router_table=resolved_table, compiled_routes=compiled_routes)

    @property
    def router_table(self) -> RouterTableT | None:
        """Return the extracted router table."""
        return self._router_table

    @property
    def compiled_routes(self) -> dict[int, CompiledRouteT]:
        """Return the compiled route lookup table."""
        return self._compiled_routes

    @classmethod
    def from_app(cls, app: Any, *, mount_prefix: str = "") -> Self:
        """Construct a bound FastPath directly from an ASGI application."""
        table = cls._extract_routes(app)
        compiled = cls._compile_routes(table, app)
        return cls(
            table,
            app=app,
            compiled_routes=compiled,
            mount_prefix=mount_prefix,
        )

    def bind_app(
        self,
        app: Any,
        *,
        router_table: Any = None,
        compiled_routes: dict[int, CompiledRouteT] | None = None,
    ) -> None:
        """Bind or refresh the target application, router table, and compiled routes."""
        if app is not None:
            self._app = app
        if router_table is not None:
            self._router_table = router_table
        elif self._router_table is None and self._app is not None:
            self._router_table = self._extract_routes(self._app)

        if compiled_routes is not None:
            self._compiled_routes = dict(compiled_routes)
        elif self._router_table is not None:
            self._compiled_routes = self._compile_routes(self._router_table, self._app)

        self._after_bind_app()

    def wrap_asgi(self, fallback_app: Callable[..., Any]) -> Callable[..., Any]:
        """Wrap an ASGI 3.0 callable so eligible HTTP requests execute via direct fastpath dispatch."""
        return wrap_asgi_fastpath(self, fallback_app)

    def _after_bind_app(self) -> None:
        """Subclass hook invoked after ``bind_app`` updates app, router table, and compiled routes."""

    @staticmethod
    def _extract_routes(app: Any) -> Any:
        """Extract a router table from ``app``."""
        msg = "AsgiFastPathBase subclasses must implement _extract_routes"
        raise NotImplementedError(msg)

    @staticmethod
    def _compile_routes(router_table: Any, app: Any) -> dict[int, Any]:
        """Compile routes from ``router_table`` and ``app``."""
        msg = "AsgiFastPathBase subclasses must implement _compile_routes"
        raise NotImplementedError(msg)


class FallbackStarletteRequest:
    """Lightweight Starlette ``Request`` fallback used when ``starlette`` is not installed."""

    __slots__ = ("_body", "_json", "_receive", "_send", "scope")

    def __init__(self, scope: Any, receive: Any = None, send: Any = None) -> None:
        self.scope = scope
        self._receive = receive
        self._send = send
        self._body: bytes = b""
        self._json: Any = None

    @property
    def method(self) -> str:
        return str(self.scope.get("method", "GET"))

    @property
    def path_params(self) -> dict[str, Any]:
        params: dict[str, Any] = self.scope.get("path_params") or {}
        return params

    @property
    def query_params(self) -> dict[str, str]:
        raw = self.scope.get("query_string", b"")
        text = raw.decode("latin-1") if isinstance(raw, bytes) else str(raw)
        if not text:
            return {}
        return dict(parse_qsl(text, keep_blank_values=True))

    async def body(self) -> bytes:
        return self._body

    async def json(self) -> Any:
        if self._json is None:
            self._json = decode_json(self._body)
        return self._json


def serialize_buffered_response(
    response: Any,
    *,
    default_status: int = 200,
) -> tuple[int, list[tuple[bytes, bytes]], bytes | memoryview] | None:
    """Serialize an exact-type buffered response without copying its body buffer."""
    if type(response) not in _get_buffered_response_types():
        return None
    if getattr(response, "background", None) is not None:
        return None
    raw_headers = getattr(response, "raw_headers", None)
    resp_body = getattr(response, "body", None)
    if isinstance(raw_headers, list) and isinstance(resp_body, (bytes, memoryview)):
        status_code = int(getattr(response, "status_code", default_status))
        return status_code, list(raw_headers), resp_body
    return None


def get_starlette_request_cls() -> Any:
    """Resolve and cache ``starlette.requests.Request`` when installed, or return a lightweight fallback."""
    global _CACHED_STARLETTE_REQUEST_CLS
    cached = _CACHED_STARLETTE_REQUEST_CLS
    if cached is not None:
        return cached
    with _REQUEST_CLS_LOCK:
        cached = _CACHED_STARLETTE_REQUEST_CLS
        if cached is not None:
            return cached
        req_mod = import_optional("starlette.requests")
        resolved = (
            req_mod.Request if (req_mod is not None and hasattr(req_mod, "Request")) else FallbackStarletteRequest
        )
        _CACHED_STARLETTE_REQUEST_CLS = resolved
        return resolved


def preseed_request_body(scope: Any, request: Any, body: bytes | None = None) -> None:
    """Pre-populate Starlette ``Request._body`` via C-API ``PyObject_GenericSetAttr`` when available."""
    preseed_fn = getattr(scope, "preseed_request_body", None)
    if callable(preseed_fn):
        preseed_fn(request, body)
        return
    resolved = body if body is not None else b""
    request._body = resolved


def __getattr__(name: str) -> Any:
    """Lazily resolve optional Starlette/FastAPI response types on first attribute access."""
    if name == "BUFFERED_RESPONSE_TYPES":
        resolved = _get_buffered_response_types()
        globals()[name] = resolved
        return resolved
    msg = f"module {__name__!r} has no attribute {name!r}"
    raise AttributeError(msg)


_BUFFERED_TYPES_LOCK = threading.Lock()
_CACHED_BUFFERED_RESPONSE_TYPES: frozenset[type] | None = None
_REQUEST_CLS_LOCK = threading.Lock()
_CACHED_STARLETTE_REQUEST_CLS: Any | None = None


def _build_buffered_response_types() -> frozenset[type]:
    """Collect exact Starlette, FastAPI, and Vertebra buffered Response classes when installed."""
    candidates: list[type] = []
    starlette_mod = import_optional("starlette.responses")
    if starlette_mod is not None:
        for name in ("Response", "HTMLResponse", "PlainTextResponse", "JSONResponse", "RedirectResponse"):
            cls = getattr(starlette_mod, name, None)
            if isinstance(cls, type):
                candidates.append(cls)
    fastapi_mod = import_optional("fastapi.responses")
    if fastapi_mod is not None:
        for name in ("ORJSONResponse", "UJSONResponse"):
            cls = getattr(fastapi_mod, name, None)
            if isinstance(cls, type):
                candidates.append(cls)
    vertebra_fastapi_mod = import_optional("vertebra.extensions.fastapi.responses")
    if vertebra_fastapi_mod is not None:
        candidates.append(vertebra_fastapi_mod.MsgspecJSONResponse)
    if starlette_mod is not None:
        vertebra_starlette_mod = import_optional("vertebra.extensions.starlette.responses")
        if vertebra_starlette_mod is not None:
            candidates.append(vertebra_starlette_mod.MsgspecJSONResponse)
    return frozenset(candidates)


def _get_buffered_response_types() -> frozenset[type]:
    """Return the cached set of exact-type buffered response classes."""
    global _CACHED_BUFFERED_RESPONSE_TYPES
    cached = _CACHED_BUFFERED_RESPONSE_TYPES
    if cached is not None:
        return cached
    with _BUFFERED_TYPES_LOCK:
        cached = _CACHED_BUFFERED_RESPONSE_TYPES
        if cached is not None:
            return cached
        resolved = _build_buffered_response_types()
        _CACHED_BUFFERED_RESPONSE_TYPES = resolved
        return resolved
