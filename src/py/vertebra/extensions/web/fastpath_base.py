"""Shared ASGI DirectRouteDispatcher base class, Starlette request resolution, body preseeding, and response buffering."""

import threading
from typing import TYPE_CHECKING, Any, ClassVar, Self

from vertebra.server.routing.direct import wrap_asgi_fastpath
from vertebra.utils.module_loader import ensure_module, import_optional
from vertebra.utils.serializers import encode_json_bytes

if TYPE_CHECKING:
    from collections.abc import Callable

    BUFFERED_RESPONSE_TYPES: frozenset[type]

__all__ = (
    "BUFFERED_RESPONSE_TYPES",
    "AsgiDirectRouteBase",
    "AsgiJSONResponseImpl",
    "get_buffered_response_types",
    "get_fastapi_json_response",
    "get_starlette_request_cls",
    "preseed_request_body",
    "register_buffered_response_type",
    "serialize_buffered_response",
)

_BUFFERED_TYPES_LOCK = threading.Lock()
_REGISTERED_BUFFERED_RESPONSE_TYPES: set[type] = set()
_CACHED_BUFFERED_RESPONSE_TYPES: frozenset[type] | None = None
_REQUEST_CLS_LOCK = threading.Lock()
_CACHED_STARLETTE_REQUEST_CLS: Any | None = None
_FASTAPI_JSON_RESPONSE_LOCK = threading.Lock()
_CACHED_FASTAPI_JSON_RESPONSE: type[Any] | None = None


class AsgiJSONResponseImpl:
    """Starlette/FastAPI ``JSONResponse`` mixin rendering payloads via ``encode_json_bytes``."""

    def render(self, content: Any) -> bytes:
        """Encode ``content`` directly to UTF-8 JSON bytes via msgspec."""
        if isinstance(content, bytes):
            return content
        if isinstance(content, memoryview):
            return bytes(content)
        return encode_json_bytes(content)


def get_fastapi_json_response() -> type[Any]:
    """Lazily bind and cache FastAPI's msgspec-backed ``JSONResponse`` class."""
    global _CACHED_FASTAPI_JSON_RESPONSE
    cached = _CACHED_FASTAPI_JSON_RESPONSE
    if cached is not None:
        return cached
    with _FASTAPI_JSON_RESPONSE_LOCK:
        if _CACHED_FASTAPI_JSON_RESPONSE is not None:
            return _CACHED_FASTAPI_JSON_RESPONSE
        responses_mod = ensure_module("fastapi.responses", package="fastapi")
        created = type(
            "JSONResponse",
            (AsgiJSONResponseImpl, responses_mod.JSONResponse),
            {
                "__module__": "vertebra.extensions.fastapi",
                "__doc__": "FastAPI-compatible JSON response class backed by Vertebra's msgspec serializer.",
            },
        )
        register_buffered_response_type(created)
        _CACHED_FASTAPI_JSON_RESPONSE = created
        return created


class AsgiDirectRouteBase[RouterTableT, CompiledRouteT]:
    """Shared ASGI direct-route lifecycle, route extraction, compilation, and wrapping base."""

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
        """Extracted router table."""
        return self._router_table

    @property
    def compiled_routes(self) -> dict[int, CompiledRouteT]:
        """Compiled route lookup table."""
        return self._compiled_routes

    @classmethod
    def from_app(cls, app: Any, *, mount_prefix: str = "") -> Self:
        """Construct a bound DirectRouteDispatcher directly from an ASGI application."""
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

    def wrap_asgi(self, fallback_app: "Callable[..., Any]") -> "Callable[..., Any]":
        """Wrap an ASGI 3.0 callable so eligible HTTP requests execute via direct fastpath dispatch."""
        return wrap_asgi_fastpath(self, fallback_app)

    def _after_bind_app(self) -> None:
        """Subclass hook invoked after ``bind_app`` updates app, router table, and compiled routes."""

    @staticmethod
    def _extract_routes(app: Any) -> Any:
        """Extract a router table from ``app``."""
        msg = "AsgiDirectRouteBase subclasses must implement _extract_routes"
        raise NotImplementedError(msg)

    @staticmethod
    def _compile_routes(router_table: Any, app: Any) -> dict[int, Any]:
        """Compile routes from ``router_table`` and ``app``."""
        msg = "AsgiDirectRouteBase subclasses must implement _compile_routes"
        raise NotImplementedError(msg)


def serialize_buffered_response(
    response: Any,
    *,
    default_status: int = 200,
    buffered_types: frozenset[type] | None = None,
) -> tuple[int, list[tuple[bytes, bytes]], bytes | memoryview] | None:
    """Serialize an exact-type buffered response without copying its body buffer."""
    types = (
        buffered_types
        if buffered_types is not None
        else (
            _CACHED_BUFFERED_RESPONSE_TYPES
            if _CACHED_BUFFERED_RESPONSE_TYPES is not None
            else get_buffered_response_types()
        )
    )
    if type(response) not in types:
        return None
    if getattr(response, "background", None) is not None:
        return None
    raw_headers = getattr(response, "raw_headers", None)
    resp_body = getattr(response, "body", None)
    if isinstance(raw_headers, list) and isinstance(resp_body, (bytes, memoryview)):
        status_code = int(getattr(response, "status_code", default_status))
        return status_code, list(raw_headers), resp_body
    return None


def register_buffered_response_type(cls: type[Any]) -> None:
    """Register an exact response class as eligible for zero-copy buffered serialization."""
    global _CACHED_BUFFERED_RESPONSE_TYPES
    with _BUFFERED_TYPES_LOCK:
        if cls in _REGISTERED_BUFFERED_RESPONSE_TYPES:
            return
        _REGISTERED_BUFFERED_RESPONSE_TYPES.add(cls)
        if _CACHED_BUFFERED_RESPONSE_TYPES is not None:
            _CACHED_BUFFERED_RESPONSE_TYPES = _CACHED_BUFFERED_RESPONSE_TYPES | frozenset((cls,))


def get_buffered_response_types() -> frozenset[type]:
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


def get_starlette_request_cls() -> Any:
    """Resolve and cache ``starlette.requests.Request`` via ``ensure_module``."""
    global _CACHED_STARLETTE_REQUEST_CLS
    cached = _CACHED_STARLETTE_REQUEST_CLS
    if cached is not None:
        return cached
    with _REQUEST_CLS_LOCK:
        cached = _CACHED_STARLETTE_REQUEST_CLS
        if cached is not None:
            return cached
        req_mod = ensure_module("starlette.requests", package="starlette")
        resolved = req_mod.Request
        _CACHED_STARLETTE_REQUEST_CLS = resolved
        return resolved


def preseed_request_body(scope: Any, request: Any, body: bytes | None = None) -> None:
    """Pre-populate Starlette ``Request._body`` via C-API ``PyObject_GenericSetAttr`` when available."""
    if type(scope) is not dict:
        preseed_fn = getattr(scope, "preseed_request_body", None)
        if callable(preseed_fn):
            preseed_fn(request, body)
            return
    resolved = body if body is not None else b""
    request._body = resolved


def _build_buffered_response_types() -> frozenset[type]:
    """Collect exact Starlette, FastAPI, and registered buffered Response classes when installed."""
    candidates: list[type] = list(_REGISTERED_BUFFERED_RESPONSE_TYPES)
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
    return frozenset(candidates)


def __getattr__(name: str) -> Any:
    """Lazily resolve optional Starlette/FastAPI response types on first attribute access."""
    if name == "BUFFERED_RESPONSE_TYPES":
        return get_buffered_response_types()
    msg = f"module {__name__!r} has no attribute {name!r}"
    raise AttributeError(msg)
