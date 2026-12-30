"""Shared route-compilation primitives, scalar converters, and RouteDispatchProvider registry."""

import enum
import inspect
import re
import sys
import types
import uuid
from collections.abc import Callable, Mapping
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from typing import Any, Protocol, Union, get_args, get_origin, runtime_checkable

import msgspec
from msgspec.inspect import is_struct

from vertebra._vertebra import ArrowCursor as RustArrowCursor
from vertebra._vertebra import RawJsonResponse, RawMsgPackResponse
from vertebra._vertebra import Response as NativeResponse
from vertebra.server.routing.paths import PathParamConverter, get_path_converter
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import encode_json_bytes

__all__ = (
    "ARROW_STREAM_MEDIA_TYPE",
    "BODYLESS_HTTP_METHODS",
    "FASTPATH_ATTR",
    "UNSET_DEFAULT",
    "CompiledHandlerPlan",
    "CompiledRoute",
    "CompiledRouteBase",
    "QueryParamSpec",
    "RouteDispatchProvider",
    "coerce_path_param",
    "get_attached_fastpath",
    "get_fastpath_providers",
    "has_custom_exception_handlers",
    "parse_bool_query",
    "register_fastpath_provider",
    "resolve_fastpath_provider",
    "resolve_scalar_query_converter",
    "resolve_wsgi_relative_path",
    "serialize_buffered_response",
    "serialize_fastpath_special_result",
    "serialize_litestar_http_exception",
    "serialize_starlette_http_exception",
    "set_attached_fastpath",
    "step_coro_sync",
    "unregister_fastpath_provider",
)

ARROW_STREAM_MEDIA_TYPE: bytes = b"application/vnd.apache.arrow.stream"
BODYLESS_HTTP_METHODS: frozenset[str] = frozenset({"GET", "HEAD", "OPTIONS"})
FASTPATH_ATTR: str = "__vertebra_fastpath__"
UNSET_DEFAULT: object = object()
_BUFFERED_RESPONSE_SPECS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("starlette.responses", ("Response", "HTMLResponse", "PlainTextResponse", "JSONResponse", "RedirectResponse")),
    ("fastapi.responses", ("ORJSONResponse", "UJSONResponse")),
    ("vertebra.extensions.fastapi", ("JSONResponse",)),
    ("vertebra.extensions.starlette.responses", ("JSONResponse",)),
)


class CompiledRouteBase(msgspec.Struct, frozen=True, kw_only=True):
    """Shared base struct for pre-compiled framework fastpath routes."""

    handler_id: int
    """Compiled router handler identifier."""

    is_async: bool = False
    """Whether the target handler is an asynchronous coroutine callable."""

    status_code: int = 200
    """Default HTTP response status code."""

    param_converters: tuple[tuple[str, str], ...] = ()
    """Ordered ``(param_name, converter_name)`` pairs extracted from the route pattern."""


class CompiledRoute(CompiledRouteBase, frozen=True, kw_only=True):
    """Framework-neutral compiled fastpath route descriptor."""

    method: str = "GET"
    """HTTP method associated with this compiled route."""

    path_template: str = "/"
    """Normalized route path template."""

    handler: Any = None
    """Target Python route handler callable."""

    media_type: str = "application/json"
    """Default response media type string."""

    sync_to_thread: bool = False
    """Whether synchronous execution should offload to a worker thread."""

    has_middleware: bool = False
    """Whether outer framework middleware wraps this route."""

    has_custom_exception_handlers: bool = False
    """Whether custom user exception handlers apply to this route."""


def serialize_fastpath_special_result(
    result: Any,
    *,
    default_status: int = 200,
) -> tuple[int, list[tuple[bytes, bytes]], bytes | memoryview] | None:
    """Serialize a raw response, Arrow cursor, or buffered response struct.

    ``StreamingStorageResponse`` and the buffered frontend response structs share that method, so this
    module recognises them by the one attribute instead of importing their modules.
    """
    if result is None:
        return None
    if isinstance(result, (RawJsonResponse, RawMsgPackResponse)):
        return result.to_fastpath_tuple(status=default_status if result.status == 200 else result.status)
    if isinstance(result, RustArrowCursor) or _is_loaded_instance(result, "vertebra.db.arrow", "ArrowCursor"):
        raw_arrow: memoryview = result.buffer_view()
        return (
            default_status,
            [
                (b"content-type", ARROW_STREAM_MEDIA_TYPE),
                (b"content-length", str(len(raw_arrow)).encode("ascii")),
            ],
            raw_arrow,
        )
    if is_struct(result):
        to_fastpath_tuple = getattr(type(result), "to_fastpath_tuple", None)
        if to_fastpath_tuple is not None:
            serialized: tuple[int, list[tuple[bytes, bytes]], bytes | memoryview] = to_fastpath_tuple(result)
            return serialized
    return None


def serialize_buffered_response(
    response: Any,
    *,
    default_status: int = 200,
    buffered_types: frozenset[type] | None = None,
) -> tuple[int, list[tuple[bytes, bytes]], bytes | memoryview] | None:
    """Serialize an exact-type buffered response or native ``Response`` without loading host frameworks."""
    if isinstance(response, NativeResponse):
        native_headers: list[tuple[bytes, bytes]] = list(response.headers)
        return int(response.status), native_headers, bytes(response.body)
    allowed_types = buffered_types if buffered_types is not None else _loaded_buffered_response_types()
    if type(response) not in allowed_types:
        return None
    if getattr(response, "background", None) is not None:
        return None
    raw_headers: Any = getattr(response, "raw_headers", None)
    resp_body = getattr(response, "body", None)
    if isinstance(raw_headers, list) and isinstance(resp_body, (bytes, memoryview)):
        status_code = int(getattr(response, "status_code", default_status))
        return status_code, list(raw_headers), resp_body
    return None


def get_attached_fastpath(app: Any) -> Any:
    """Return the fastpath dispatcher attached to ``app`` or its ``state``."""
    direct = getattr(app, FASTPATH_ATTR, None)
    if direct is not None:
        return direct
    state = getattr(app, "state", None)
    if state is None:
        return None
    if hasattr(state, "get"):
        return state.get(FASTPATH_ATTR)
    return getattr(state, FASTPATH_ATTR, None)


def set_attached_fastpath(app: Any, fastpath: Any) -> None:
    """Attach ``fastpath`` onto ``app`` or its ``state``, raising ``TypeError`` when unsupported."""
    try:
        setattr(app, FASTPATH_ATTR, fastpath)
    except (AttributeError, TypeError) as exc:
        state = getattr(app, "state", None)
        if state is None:
            msg = f"cannot attach {FASTPATH_ATTR} to {type(app).__name__!r}"
            raise TypeError(msg) from exc
        if hasattr(state, "__setitem__"):
            try:
                state[FASTPATH_ATTR] = fastpath
            except (AttributeError, TypeError) as state_exc:
                msg = f"cannot attach {FASTPATH_ATTR} to {type(app).__name__!r}"
                raise TypeError(msg) from state_exc
            return
        try:
            setattr(state, FASTPATH_ATTR, fastpath)
        except (AttributeError, TypeError) as state_exc:
            msg = f"cannot attach {FASTPATH_ATTR} to {type(app).__name__!r}"
            raise TypeError(msg) from state_exc


def has_custom_exception_handlers(
    handlers: Any,
    builtin_prefixes: tuple[str, ...],
) -> bool:
    """Return ``True`` when ``handlers`` maps any handler outside ``builtin_prefixes``."""
    if not isinstance(handlers, dict) or not handlers:
        return False
    for handler_fn in handlers.values():
        module_name = str(getattr(handler_fn, "__module__", "") or "")
        if not module_name.startswith(builtin_prefixes):
            return True
    return False


@runtime_checkable
class RouteDispatchProvider(Protocol):
    """Structural protocol for per-framework DirectRouteDispatcher discovery and lazy compilation."""

    name: str

    def detect(self, app: Any) -> bool:
        """Return ``True`` when ``app`` belongs to this framework provider."""
        ...

    def build(self, app: Any, *, mount_prefix: str = "") -> Any:
        """Compile and return a framework ``DirectRouteDispatcher`` instance for ``app``."""
        ...


class QueryParamSpec(msgspec.Struct, frozen=True):
    """Compiled scalar query parameter extraction specification for ``CompiledHandlerPlan``."""

    name: str
    """Query parameter name."""

    converter: Callable[[str], Any]
    """Scalar string-to-value converter callable."""

    default: Any
    """Default parameter value or ``UNSET_DEFAULT`` when required."""


class CompiledHandlerPlan(msgspec.Struct, frozen=True):
    """Zero-allocation compiled signature execution plan for pure route handlers."""

    fn: Callable[..., Any]
    """Underlying route handler callable."""

    is_async: bool
    """Whether ``fn`` is an asynchronous coroutine callable."""

    status_code: int
    """Default HTTP response status code."""

    media_type: str
    """Default response media type string."""

    path_param_names: tuple[str, ...]
    """Ordered path parameter names accepted by ``fn``."""

    query_params: tuple[QueryParamSpec, ...]
    """Compiled scalar query parameter specifications."""

    body_param: str | None
    """Optional request body parameter name."""

    body_type: Any
    """Target request body annotation or ``Any``."""

    json_headers: list[tuple[bytes, bytes]] | tuple[tuple[bytes, bytes], ...]
    """Pre-encoded headers for JSON responses."""

    text_headers: list[tuple[bytes, bytes]] | tuple[tuple[bytes, bytes], ...]
    """Pre-encoded headers for plain-text responses."""

    raw_bytes_headers: list[tuple[bytes, bytes]] | tuple[tuple[bytes, bytes], ...]
    """Pre-encoded headers for raw byte responses."""

    max_body_size: int | None = None
    """Optional per-route request payload byte ceiling."""

    body_decoder: Any = None
    """Optional pre-compiled ``msgspec.json.Decoder`` bound to ``body_type``."""

    sync_to_thread: bool = False
    """Whether a synchronous handler should run inside a worker thread."""


def parse_bool_query(raw: str) -> bool:
    """Parse a boolean query parameter strictly, raising ``ValueError`` on unrecognized tokens."""
    lowered = raw.strip().lower()
    if lowered in {"1", "true", "t", "yes", "y", "on"}:
        return True
    if lowered in {"0", "false", "f", "no", "n", "off"}:
        return False
    msg = f"invalid boolean query parameter: {raw!r}"
    raise ValueError(msg)


def resolve_scalar_query_converter(annotation: Any) -> Callable[[str], Any] | None:
    """Resolve a strict scalar converter for ``annotation``, or ``None`` for non-scalar types."""
    if annotation is inspect.Parameter.empty or annotation is Any or annotation is str:
        return str
    origin = get_origin(annotation)
    if origin is Union or origin is types.UnionType:
        non_none = [arg for arg in get_args(annotation) if arg is not type(None)]
        if len(non_none) == 1:
            return resolve_scalar_query_converter(non_none[0])
        return None
    if annotation is bool:
        return parse_bool_query
    if annotation is int:
        return int
    if annotation is float:
        return float
    if annotation is uuid.UUID:
        return uuid.UUID
    if annotation is Decimal:
        return _parse_decimal_query
    if annotation is datetime:
        return datetime.fromisoformat
    if annotation is date:
        return date.fromisoformat
    if isinstance(annotation, type) and issubclass(annotation, enum.Enum):
        return _make_enum_query_converter(annotation)
    return None


def coerce_path_param(
    raw: str,
    converter: str,
    *,
    converters: Mapping[str, PathParamConverter] | None = None,
) -> Any:
    """Coerce a raw URL path segment according to its named route converter."""
    norm = converter.lower()
    custom = converters.get(norm) if converters is not None else None
    if custom is None:
        custom = get_path_converter(norm)
    if custom is not None:
        if custom.regex is not None and isinstance(custom.regex, re.Pattern) and custom.regex.fullmatch(raw) is None:
            msg = f"Invalid path parameter for {norm!r}: {raw!r}"
            raise ValueError(msg)
        return custom.parser(raw)
    if norm == "int":
        return int(raw)
    if norm == "float":
        return float(raw)
    if norm == "uuid":
        return uuid.UUID(raw)
    return raw


def resolve_wsgi_relative_path(environ: Any, mount_prefix: str = "") -> str:
    """Extract the WSGI ``PATH_INFO`` normalized against ``mount_prefix`` or ``SCRIPT_NAME``."""
    raw_path = str(environ.get("PATH_INFO", "/"))
    prefix = mount_prefix or str(environ.get("SCRIPT_NAME", "") or "")
    if prefix:
        norm = prefix.rstrip("/")
        if norm:
            if raw_path == norm:
                return "/"
            if raw_path.startswith(f"{norm}/"):
                return raw_path[len(norm) :]
    return raw_path or "/"


def step_coro_sync(coro: Any) -> tuple[bool, Any]:
    """Step ``coro`` once synchronously and return ``(True, value)`` if it finishes without suspending."""
    try:
        coro.send(None)
    except StopIteration as stop:
        return True, stop.value
    finally:
        close_fn = getattr(coro, "close", None)
        if callable(close_fn):
            close_fn()
    return False, None


def serialize_litestar_http_exception(exc: Exception) -> tuple[int, list[tuple[bytes, bytes]], bytes] | None:
    """Serialize a Litestar-style ``HTTPException`` into ``(status, headers, body)``."""
    status_code = getattr(exc, "status_code", None)
    if not isinstance(status_code, int) or isinstance(status_code, bool) or not (100 <= status_code <= 599):
        return None
    if not hasattr(exc, "detail"):
        return None

    detail = getattr(exc, "detail", "")
    payload: dict[str, Any] = {
        "status_code": status_code,
        "detail": detail or str(exc),
    }
    extra = getattr(exc, "extra", None)
    if extra is not None:
        payload["extra"] = extra

    headers: list[tuple[bytes, bytes]] = [(b"content-type", b"application/json")]
    exc_headers = getattr(exc, "headers", None)
    if isinstance(exc_headers, dict):
        for hk, hv in exc_headers.items():
            headers.append((str(hk).lower().encode("latin-1"), str(hv).encode("latin-1")))
    elif isinstance(exc_headers, list | tuple):
        for pair in exc_headers:
            if isinstance(pair, list | tuple) and len(pair) == 2:
                k_raw, v_raw = pair
                kb = k_raw.lower() if isinstance(k_raw, bytes) else str(k_raw).lower().encode("latin-1")
                vb = v_raw if isinstance(v_raw, bytes) else str(v_raw).encode("latin-1")
                headers.append((kb, vb))

    return (status_code, headers, encode_json_bytes(payload))


def serialize_starlette_http_exception(exc: Exception) -> tuple[int, list[tuple[bytes, bytes]], bytes] | None:
    """Serialize a Starlette or FastAPI ``HTTPException`` into ``(status, headers, body)``."""
    is_http_exc = _is_loaded_instance(exc, "starlette.exceptions", "HTTPException") or _is_loaded_instance(
        exc, "fastapi.exceptions", "HTTPException"
    )
    if not is_http_exc:
        return None
    status_code = getattr(exc, "status_code", None)
    if not isinstance(status_code, int) or isinstance(status_code, bool) or not (100 <= status_code <= 599):
        return None
    headers: list[tuple[bytes, bytes]] = []
    seen_keys: set[bytes] = set()
    raw_hdrs = getattr(exc, "headers", None)
    if isinstance(raw_hdrs, dict):
        for k, v in raw_hdrs.items():
            key_bytes = str(k).lower().encode("latin-1")
            seen_keys.add(key_bytes)
            headers.append((key_bytes, str(v).encode("latin-1")))
    if status_code in (204, 304):
        return status_code, headers, b""
    detail = getattr(exc, "detail", None)
    if isinstance(detail, str):
        body = detail.encode("utf-8")
        default_ct = b"text/plain; charset=utf-8"
    else:
        body = encode_json_bytes({"detail": detail})
        default_ct = b"application/json"
    if b"content-type" not in seen_keys:
        headers.append((b"content-type", default_ct))
    if b"content-length" not in seen_keys:
        headers.append((b"content-length", str(len(body)).encode("ascii")))
    return status_code, headers, body


def register_fastpath_provider(provider: RouteDispatchProvider, *, prepend: bool = False) -> None:
    """Register or replace a ``RouteDispatchProvider`` in the server provider table."""
    unregister_fastpath_provider(provider.name)
    if prepend:
        _PROVIDERS.insert(0, provider)
    else:
        _PROVIDERS.append(provider)


def unregister_fastpath_provider(name: str) -> bool:
    """Remove any registered ``RouteDispatchProvider`` with ``provider.name == name``."""
    removed = False
    for idx in range(len(_PROVIDERS) - 1, -1, -1):
        if _PROVIDERS[idx].name == name:
            _PROVIDERS.pop(idx)
            removed = True
    return removed


def get_fastpath_providers() -> tuple[RouteDispatchProvider, ...]:
    """Return an immutable snapshot of registered ``RouteDispatchProvider`` entries."""
    return tuple(_PROVIDERS)


def resolve_fastpath_provider(app: Any) -> RouteDispatchProvider | None:
    """Return the first registered ``RouteDispatchProvider`` matching ``app``, or ``None``."""
    if app is None:
        return None
    for provider in _PROVIDERS:
        if provider.detect(app):
            return provider
    return None


def _loaded_buffered_response_types() -> frozenset[type]:
    candidates: list[type] = []
    for module_name, attr_names in _BUFFERED_RESPONSE_SPECS:
        mod = sys.modules.get(module_name)
        if mod is None:
            continue
        for attr_name in attr_names:
            cls = getattr(mod, attr_name, None)
            if isinstance(cls, type):
                candidates.append(cls)
    return frozenset(candidates)


def _parse_decimal_query(raw: str) -> Decimal:
    """Parse a Decimal query parameter, normalizing ``InvalidOperation`` to ``ValueError``."""
    try:
        return Decimal(raw)
    except InvalidOperation as exc:
        msg = f"invalid decimal query parameter: {raw!r}"
        raise ValueError(msg) from exc


def _make_enum_query_converter(enum_cls: type[enum.Enum]) -> Callable[[str], enum.Enum]:
    """Return a converter mapping query strings onto ``enum_cls`` values."""
    if issubclass(enum_cls, enum.IntEnum):

        def _convert_int_enum(raw: str) -> enum.Enum:
            return enum_cls(int(raw))

        return _convert_int_enum

    def _convert_enum(raw: str) -> enum.Enum:
        return enum_cls(raw)

    return _convert_enum


def _is_loaded_instance(app: Any, module_name: str, attr_name: str) -> bool:
    """Check ``isinstance(app, cls)`` only when ``module_name`` is already imported in ``sys.modules``."""
    mod = sys.modules.get(module_name)
    if mod is None:
        return False
    cls = getattr(mod, attr_name, None)
    return isinstance(cls, type) and isinstance(app, cls)


def is_loaded_subclass(candidate: type[Any], module_name: str, attr_name: str) -> bool:
    """Check ``issubclass(candidate, cls)`` only when ``module_name`` is already imported in ``sys.modules``."""
    mod = sys.modules.get(module_name)
    if mod is None:
        return False
    cls = getattr(mod, attr_name, None)
    return isinstance(cls, type) and issubclass(candidate, cls)


class _LazyRouteDispatchProvider:
    """Data-driven lazy direct-route dispatch provider delegating detection and extension loading."""

    __slots__ = ("_detector", "_module_path", "name")

    def __init__(self, name: str, module_path: str, detector: Callable[[Any], bool]) -> None:
        self.name = name
        self._module_path = module_path
        self._detector = detector

    def detect(self, app: Any) -> bool:
        """Return True when ``app`` matches this framework provider."""
        return self._detector(app)

    def build(self, app: Any, *, mount_prefix: str = "") -> Any:
        """Lazily import the framework extension module and build its ``DirectRouteDispatcher`` wrapper."""
        mod = import_optional(self._module_path)
        return None if mod is None else mod.DirectRouteDispatcher.from_app(app, mount_prefix=mount_prefix)


_PROVIDERS: list[RouteDispatchProvider] = [
    _LazyRouteDispatchProvider(
        "litestar",
        "vertebra.extensions.litestar.fastpath",
        lambda app: (
            _is_loaded_instance(app, "litestar", "Litestar")
            or (
                hasattr(app, "routes") and (hasattr(app, "compression_config") or hasattr(app, "response_cache_config"))
            )
        ),
    ),
    _LazyRouteDispatchProvider(
        "fastapi",
        "vertebra.extensions.fastapi.fastpath",
        lambda app: (
            _is_loaded_instance(app, "fastapi", "FastAPI")
            or (hasattr(app, "routes") and hasattr(app, "dependency_overrides"))
        ),
    ),
    _LazyRouteDispatchProvider(
        "starlette",
        "vertebra.extensions.starlette.fastpath",
        lambda app: (
            not hasattr(app, "dependency_overrides")
            and (
                _is_loaded_instance(app, "starlette.applications", "Starlette")
                or (hasattr(app, "routes") and hasattr(app, "user_middleware"))
            )
        ),
    ),
    _LazyRouteDispatchProvider(
        "flask",
        "vertebra.extensions.flask.fastpath",
        lambda app: (
            not _is_loaded_instance(app, "quart", "Quart")
            and not str(getattr(type(app), "__module__", "") or "").startswith("quart")
            and (
                _is_loaded_instance(app, "flask", "Flask")
                or (hasattr(app, "url_map") and hasattr(app, "view_functions"))
            )
        ),
    ),
    _LazyRouteDispatchProvider(
        "django",
        "vertebra.extensions.django.fastpath",
        lambda app: (
            _is_loaded_instance(app, "django.core.handlers.base", "BaseHandler")
            or hasattr(app, "urlpatterns")
            or hasattr(app, "urlconf")
        ),
    ),
]
