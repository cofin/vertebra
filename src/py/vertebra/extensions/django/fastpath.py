"""Zero-copy C-API fastpath, @vertebra_view decorator, and MsgspecView for Django."""

from __future__ import annotations

import inspect
from collections.abc import Callable
from http import HTTPStatus
from typing import Any, ClassVar, Protocol, Self, cast, get_type_hints, overload

import msgspec

from vertebra._vertebra import Request, Response, WsgiEnviron, WsgiInput
from vertebra.extensions.django.router import RouteCompiler
from vertebra.server._fastpath import (
    extract_scope_body_fast,
    resolve_relative_path,
    serialize_fastpath_special_result,
    wrap_asgi_fastpath,
)
from vertebra.server._fastpath_core import (
    CompiledRouteBase,
    coerce_path_param,
    resolve_wsgi_relative_path,
    step_coro_sync,
)
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import decode_json, encode_json_bytes
from vertebra.utils.type_guards import (
    is_coroutine_callable,
    is_msgspec_struct_type,
    is_pydantic_model_type,
)

__all__ = (
    "CompiledRoute",
    "FastPath",
    "MsgspecView",
    "compile_fastpath_routes",
    "dispatch_django_direct",
    "http_status_line",
    "vertebra_view",
)

_DEFAULT_MAX_BODY_BYTES: int = 10 * 1024 * 1024


class _ViewDecorator(Protocol):
    """Typed decorator returned by ``vertebra_view(...)`` when invoked with options."""

    def __call__[F: Callable[..., Any]](self, target: F) -> F: ...


class _PayloadTooLargeError(Exception):
    """Internal marker raised when a non-native WSGI body exceeds the configured limit."""


class _InvalidRequestBodyError(Exception):
    """Internal marker raised when JSON request body decoding fails."""


def http_status_line(status: int) -> str:
    """Format an HTTP status line using ``http.HTTPStatus`` reason phrases with safe fallbacks."""
    try:
        phrase = HTTPStatus(status).phrase
    except ValueError:
        phrase = "OK" if status < 400 else "ERROR"
    return f"{status} {phrase}"


def _resolve_max_body_bytes() -> int:
    """Resolve the maximum buffered WSGI body length from Django settings when configured."""
    django_conf = import_optional("django.conf")
    settings_obj = getattr(django_conf, "settings", None) if django_conf is not None else None
    if settings_obj is not None and getattr(settings_obj, "configured", False):
        configured = getattr(settings_obj, "DATA_UPLOAD_MAX_MEMORY_SIZE", None)
        if isinstance(configured, int) and configured > 0:
            return configured
    return _DEFAULT_MAX_BODY_BYTES


def _is_fastpath_enabled(compiled: CompiledRoute) -> bool:
    """Return True only when a compiled route explicitly opted into direct fastpath dispatch."""
    return compiled.is_fastpath_eligible and bool(getattr(compiled.callback, "__vertebra_fastpath__", False))


class MsgspecView:
    """Base class for high-throughput Django class-based views using zero-copy msgspec/Pydantic DTOs.

    By default a fresh instance is created per request for thread safety. Set
    ``stateless = True`` on a subclass to opt into reusing a single instance when
    ``as_view()`` is called without ``initkwargs``.
    """

    http_method_names: ClassVar[tuple[str, ...]] = ("get", "head", "post", "put", "patch", "delete", "options")
    stateless: ClassVar[bool] = False

    @classmethod
    def as_view(cls, **initkwargs: Any) -> Callable[..., Any]:
        """Return a fastpath-enabled view callable dispatching by HTTP method."""
        cached_instance = cls() if (cls.stateless and not initkwargs) else None

        def _view(request: Request, *args: Any, **kwargs: Any) -> Any:
            self = cached_instance if cached_instance is not None else cls(**initkwargs)
            handler = getattr(self, request.method.lower(), None)
            if handler is None:
                return Response.error(405, int(request.request_id))
            return handler(request, *args, **kwargs)

        _view.__name__ = cls.__name__
        _view.__qualname__ = cls.__qualname__
        dyn_view = cast("Any", _view)
        dyn_view.__vertebra_fastpath__ = True
        dyn_view.__vertebra_view_class__ = cls
        methods = tuple(m.upper() for m in cls.http_method_names if hasattr(cls, m))
        dyn_view.__vertebra_methods__ = methods or ("GET",)
        dyn_view.__vertebra_is_async__ = any(
            is_coroutine_callable(getattr(cls, m, None)) for m in cls.http_method_names if hasattr(cls, m)
        )
        return _view


class CompiledRoute(CompiledRouteBase, frozen=True, gc=False, kw_only=True):
    """Pre-compiled Django fastpath execution plan for a single view."""

    name: str
    """Django URL pattern name."""

    pattern: str
    """Django URL pattern string."""

    callback: Callable[..., Any]
    """Underlying Django view callable."""

    body_param_name: str | None = None
    """Optional request body parameter name."""

    body_type: Any = None
    """Target request body annotation or ``None``."""

    body_is_msgspec: bool = False
    """Whether ``body_type`` is a ``msgspec.Struct`` subclass."""

    body_is_pydantic: bool = False
    """Whether ``body_type`` is a Pydantic ``BaseModel`` subclass."""

    accepts_request: bool = True
    """Whether the view expects ``Request`` as its first positional argument."""

    is_fastpath_eligible: bool = False
    """Whether this route explicitly opted into direct fastpath dispatch."""


class FastPath:
    """Fastpath route table and dispatcher for Django applications."""

    __slots__ = ("_compiler", "_mount_prefix", "_routes")

    def __init__(self, compiler: RouteCompiler, *, mount_prefix: str = "") -> None:
        self._compiler = compiler
        self._mount_prefix = mount_prefix
        self._routes = compile_fastpath_routes(compiler)

    @property
    def routes(self) -> dict[int, CompiledRoute]:
        """Return mapping from ``handler_id`` to ``CompiledRoute``."""
        return self._routes

    @classmethod
    def from_app(cls, app: Any, *, mount_prefix: str = "") -> Self | None:
        """Construct a bound ``FastPath`` from a Django handler or return ``None`` when no opt-in routes exist."""
        urlconf = getattr(app, "urlconf", None)
        urlpatterns = getattr(app, "urlpatterns", None)
        if urlconf is None and urlpatterns is None:
            django_conf = import_optional("django.conf")
            django_settings = getattr(django_conf, "settings", None) if django_conf is not None else None
            if django_settings is not None and getattr(django_settings, "configured", False):
                candidate = getattr(django_settings, "ROOT_URLCONF", None)
                if candidate:
                    urlconf = candidate
        if urlconf is None and urlpatterns is None:
            return None
        compiler = RouteCompiler(urlpatterns=urlpatterns, urlconf=urlconf)
        if not any(entry.is_fastpath_eligible for entry in compiler.entries):
            return None
        return cls(compiler, mount_prefix=mount_prefix)

    def match(self, method: str, path: str) -> tuple[CompiledRoute, dict[str, str]] | None:
        """Match ``(method, path)`` in the router and return ``(CompiledRoute, params)``."""
        matched = self._compiler.router.match_route(method, path)
        if matched is None:
            return None
        handler_id, params = matched
        route = self._routes.get(handler_id)
        if route is None:
            return None
        return route, params

    def dispatch(self, request: Request) -> Response | None:
        """Dispatch ``request`` directly if it matches an opt-in fastpath route."""
        matched = self.match(request.method, request.path)
        if matched is None:
            return None
        compiled, params = matched
        if not _is_fastpath_enabled(compiled):
            return None
        return dispatch_django_direct(compiled, request, params)

    async def dispatch_async(
        self,
        scope: Any,
        receive: Any,
        send: Any,
        *,
        body: bytes | None = None,
    ) -> tuple[int, list[tuple[bytes, bytes]], bytes] | None:
        """Dispatch an ASGI request directly through an opt-in sync or async Django view."""
        _ = send
        scope_type = scope.get("type", "http") if hasattr(scope, "get") else scope["type"]
        if scope_type != "http":
            return None
        method = str(scope.get("method", "GET") if hasattr(scope, "get") else scope["method"]).upper()
        path = resolve_relative_path(scope, self._mount_prefix)
        matched = self.match(method, path)
        if matched is None:
            return None
        compiled, params = matched
        if not _is_fastpath_enabled(compiled):
            return None
        raw_body = await extract_scope_body_fast(scope, receive, body, method=method)
        raw_qs = scope.get("query_string", b"") if hasattr(scope, "get") else b""
        if raw_qs:
            qs_text = (
                bytes(raw_qs).decode("latin-1") if isinstance(raw_qs, (bytes, bytearray, memoryview)) else str(raw_qs)
            )
            full_path = f"{path}?{qs_text}"
        else:
            full_path = path
        raw_headers = scope.get("headers", ()) if hasattr(scope, "get") else ()
        req_headers = [
            (
                bytes(k) if isinstance(k, (bytes, bytearray, memoryview)) else str(k).encode("latin-1"),
                bytes(v) if isinstance(v, (bytes, bytearray, memoryview)) else str(v).encode("latin-1"),
            )
            for k, v in (raw_headers or ())
        ]
        scheme = str(scope.get("scheme", "http") if hasattr(scope, "get") else "http").lower()
        req_obj = Request.from_parts(
            method=method,
            path=full_path,
            body=raw_body,
            headers=req_headers,
            tls=scheme == "https",
            path_params=params,
        )
        resp = await _dispatch_django_async(compiled, req_obj, params)
        if resp is None:
            return None
        encoded_headers = [
            (
                k if isinstance(k, bytes) else str(k).encode("latin-1"),
                v if isinstance(v, bytes) else str(v).encode("latin-1"),
            )
            for k, v in resp.headers
        ]
        return int(resp.status), encoded_headers, bytes(resp.body)

    def dispatch_wsgi(
        self,
        environ: WsgiEnviron | dict[str, Any],
        start_response: Callable[..., Any],
    ) -> list[bytes] | None:
        """Attempt zero-copy fastpath dispatch for a PEP 3333 WSGI call."""
        method = str(environ.get("REQUEST_METHOD", "GET"))
        raw_path = resolve_wsgi_relative_path(environ, self._mount_prefix)
        matched = self.match(method, raw_path)
        if matched is None:
            return None
        compiled, params = matched
        if not _is_fastpath_enabled(compiled):
            return None
        resp = dispatch_django_direct(compiled, environ, params)
        if resp is None:
            return None
        raw_send = getattr(start_response, "send_raw_response", None)
        if callable(raw_send):
            return cast("list[bytes]", raw_send(int(resp.status), resp.headers, bytes(resp.body)))
        status_line = http_status_line(int(resp.status))
        hdrs = [
            (
                k.decode("latin-1") if isinstance(k, bytes) else str(k),
                v.decode("latin-1") if isinstance(v, bytes) else str(v),
            )
            for k, v in resp.headers
        ]
        start_response(status_line, hdrs)
        return [bytes(resp.body)]

    def wrap_wsgi(self, wsgi_handler: Callable[..., Any] | None = None) -> Callable[..., Any]:
        """Wrap a Django WSGI callable so eligible routes execute via the zero-copy fastpath."""

        def _wrapped_wsgi(environ: WsgiEnviron | dict[str, Any], start_response: Callable[..., Any]) -> Any:
            chunks = self.dispatch_wsgi(environ, start_response)
            if chunks is not None:
                return chunks
            if callable(wsgi_handler):
                return wsgi_handler(environ, start_response)
            start_response("404 Not Found", [("content-type", "text/plain")])
            return [b"Not Found"]

        dyn_wsgi = cast("Any", _wrapped_wsgi)
        dyn_wsgi.__vertebra_fastpath__ = self
        dyn_wsgi.__vertebra_fastpath_attached__ = True
        return _wrapped_wsgi

    def wrap_asgi(self, fallback_app: Callable[..., Any] | None = None) -> Callable[..., Any]:
        """Wrap an ASGI callable so eligible sync and async Django views execute via the fastpath."""

        async def _default_fallback(_scope: Any, _receive: Any, send: Any) -> None:
            await send({"type": "http.response.start", "status": 404, "headers": [(b"content-type", b"text/plain")]})
            await send({"type": "http.response.body", "body": b"Not Found", "more_body": False})

        return wrap_asgi_fastpath(self, fallback_app or _default_fallback)


@overload
def vertebra_view[F: Callable[..., Any]](
    fn: F,
    *,
    methods: tuple[str, ...] | list[str] = ...,
    status_code: int = ...,
) -> F: ...


@overload
def vertebra_view(
    fn: None = None,
    *,
    methods: tuple[str, ...] | list[str] = ...,
    status_code: int = ...,
) -> _ViewDecorator: ...


def vertebra_view[F: Callable[..., Any]](
    fn: F | None = None,
    *,
    methods: tuple[str, ...] | list[str] = ("GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"),
    status_code: int = 200,
) -> F | _ViewDecorator:
    """Mark a Django view function as eligible for the zero-copy Vertebra fastpath."""

    def _decorate[G: Callable[..., Any]](target: G) -> G:
        dyn = cast("Any", target)
        dyn.__vertebra_fastpath__ = True
        dyn.__vertebra_methods__ = tuple(m.upper() for m in methods)
        dyn.__vertebra_status_code__ = status_code
        return target

    if fn is not None:
        return _decorate(fn)
    return _decorate


def compile_fastpath_routes(compiler: RouteCompiler) -> dict[int, CompiledRoute]:
    """Compile all Django routes in ``compiler`` into ``CompiledRoute`` plans."""
    compiled: dict[int, CompiledRoute] = {}
    for handler_id, entry in compiler.entries_by_id.items():
        compiled[handler_id] = _compile_single_callback(
            handler_id=handler_id,
            name=entry.name,
            pattern=entry.pattern,
            callback=entry.callback,
            param_converters=entry.param_converters,
            http_method=entry.methods[0] if entry.methods else "GET",
            is_fastpath_eligible=entry.is_fastpath_eligible,
        )
    return compiled


def dispatch_django_direct(
    compiled: CompiledRoute,
    request_or_environ: Request | WsgiEnviron | dict[str, Any],
    path_params: dict[str, str],
) -> Response | None:
    """Execute a synchronous or non-suspending async Django view directly using zero-copy body decoding."""
    invoked, request_id, result, early_response = _invoke_django_view(compiled, request_or_environ, path_params)
    if not invoked:
        return early_response
    if inspect.iscoroutine(result):
        completed, stepped_val = step_coro_sync(result)
        if not completed:
            return None
        result = stepped_val
    return _serialize_django_result(result, compiled.status_code, request_id)


def _compile_single_callback(
    handler_id: int,
    name: str,
    pattern: str,
    callback: Callable[..., Any],
    param_converters: tuple[tuple[str, str], ...],
    *,
    http_method: str = "GET",
    is_fastpath_eligible: bool = False,
) -> CompiledRoute:
    """Inspect a Django view callable and type annotations to build a ``CompiledRoute``."""
    view_cls = getattr(callback, "__vertebra_view_class__", None)
    target_fn: Callable[..., Any] = (
        getattr(view_cls, http_method.lower(), callback) if view_cls is not None else callback
    )
    is_async = (
        is_coroutine_callable(target_fn)
        if view_cls is not None
        else (is_coroutine_callable(target_fn) or bool(getattr(callback, "__vertebra_is_async__", False)))
    )
    status_code = int(
        getattr(target_fn, "__vertebra_status_code__", getattr(callback, "__vertebra_status_code__", 200))
    )
    sig = inspect.signature(target_fn)
    try:
        hints = get_type_hints(target_fn)
    except Exception:
        hints = {}

    path_param_names = {p_name for p_name, _ in param_converters}
    body_param_name: str | None = None
    body_type: Any = None
    body_is_msgspec = False
    body_is_pydantic = False
    accepts_request = view_cls is not None

    params = list(sig.parameters.values())
    for idx, param in enumerate(params):
        p_name = param.name
        if p_name == "self":
            continue
        ann = hints.get(p_name, param.annotation)
        if (
            p_name == "request"
            or ann is Request
            or (idx == 0 and p_name not in path_param_names and ann is inspect.Parameter.empty)
        ):
            accepts_request = True
            continue
        if p_name in path_param_names or param.kind in {
            inspect.Parameter.VAR_POSITIONAL,
            inspect.Parameter.VAR_KEYWORD,
        }:
            continue
        if is_msgspec_struct_type(ann):
            body_param_name = p_name
            body_type = ann
            body_is_msgspec = True
        elif is_pydantic_model_type(ann):
            body_param_name = p_name
            body_type = ann
            body_is_pydantic = True
        elif p_name in {"body", "data", "payload"} and body_param_name is None:
            body_param_name = p_name
            body_type = None if ann is inspect.Parameter.empty else ann
            body_is_msgspec = True

    return CompiledRoute(
        handler_id=handler_id,
        name=name,
        pattern=pattern,
        callback=callback,
        is_async=is_async,
        status_code=status_code,
        param_converters=param_converters,
        body_param_name=body_param_name,
        body_type=body_type,
        body_is_msgspec=body_is_msgspec,
        body_is_pydantic=body_is_pydantic,
        accepts_request=accepts_request,
        is_fastpath_eligible=is_fastpath_eligible or bool(getattr(callback, "__vertebra_fastpath__", False)),
    )


def _serialize_django_result(result: Any, default_status: int, request_id: int) -> Response | None:
    """Convert a Django view return value into a Rust ``Response``, or ``None`` for streaming responses."""
    if isinstance(result, Response):
        return result

    if hasattr(result, "streaming_content") and not hasattr(result, "content"):
        return None

    special = serialize_fastpath_special_result(result, default_status=default_status)
    if special is not None:
        sp_status, sp_headers, sp_body = special
        str_headers = [(k.decode("latin-1"), v.decode("latin-1")) for k, v in sp_headers]
        return Response.from_buffer(sp_status, sp_body, str_headers, request_id)

    if hasattr(result, "status_code") and hasattr(result, "content"):
        status = int(result.status_code)
        raw_content = result.content
        body_bytes = raw_content if isinstance(raw_content, bytes) else str(raw_content).encode("utf-8")
        headers: list[tuple[str, str]] = []
        if hasattr(result, "headers") and hasattr(result.headers, "items"):
            headers = [(str(k).lower(), str(v)) for k, v in result.headers.items()]
        cookies = getattr(result, "cookies", None)
        if cookies is not None and hasattr(cookies, "values"):
            for morsel in cookies.values():
                output_fn = getattr(morsel, "OutputString", None)
                if callable(output_fn):
                    headers.append(("set-cookie", str(output_fn())))
        return Response(status=status, body=body_bytes, headers=headers, request_id=request_id)

    if isinstance(result, bytes):
        return Response(
            status=default_status,
            body=result,
            headers=[("content-type", "application/octet-stream")],
            request_id=request_id,
        )

    if isinstance(result, str):
        return Response(
            status=default_status,
            body=result.encode("utf-8"),
            headers=[("content-type", "text/html; charset=utf-8")],
            request_id=request_id,
        )

    if is_pydantic_model_type(type(result)):
        serializer = getattr(type(result), "__pydantic_serializer__", None)
        if serializer is not None:
            return Response(
                status=default_status,
                body=serializer.to_json(result),
                headers=[("content-type", "application/json")],
                request_id=request_id,
            )

    return Response(
        status=default_status,
        body=encode_json_bytes(result),
        headers=[("content-type", "application/json")],
        request_id=request_id,
    )


def _read_bounded_wsgi_input(wsgi_inp: Any, environ: dict[str, Any]) -> bytes:
    """Read a non-native ``wsgi.input`` stream bounded by ``CONTENT_LENGTH`` and maximum upload size."""
    max_bytes = _resolve_max_body_bytes()
    raw_len = environ.get("CONTENT_LENGTH")
    if raw_len not in (None, ""):
        try:
            content_length = int(str(raw_len).strip())
        except ValueError as exc:
            raise _InvalidRequestBodyError from exc
        if content_length < 0:
            raise _InvalidRequestBodyError
        if content_length > max_bytes:
            raise _PayloadTooLargeError
        return bytes(wsgi_inp.read(content_length))
    data = bytes(wsgi_inp.read(max_bytes + 1))
    if len(data) > max_bytes:
        raise _PayloadTooLargeError
    return data


def _request_from_wsgi_dict(environ: dict[str, Any], path_params: dict[str, str], *, body: bytes = b"") -> Request:
    """Build a ``Request`` handle from a plain PEP 3333 WSGI environ dictionary."""
    method = str(environ.get("REQUEST_METHOD", "GET") or "GET").upper()
    path = str(environ.get("PATH_INFO", "/") or "/")
    query = str(environ.get("QUERY_STRING", "") or "")
    full_path = f"{path}?{query}" if query else path
    headers: list[tuple[str, str]] = []
    content_type = environ.get("CONTENT_TYPE")
    if content_type:
        headers.append(("content-type", str(content_type)))
    content_length = environ.get("CONTENT_LENGTH")
    if content_length not in (None, ""):
        headers.append(("content-length", str(content_length)))
    for key, val in environ.items():
        if key.startswith("HTTP_") and val is not None:
            headers.append((key[5:].replace("_", "-").lower(), str(val)))
    scheme = str(environ.get("wsgi.url_scheme", "http") or "http").lower()
    return Request.from_parts(
        method=method,
        path=full_path,
        body=body,
        headers=headers,
        tls=scheme == "https",
        path_params=path_params,
    )


def _prepare_django_kwargs(
    compiled: CompiledRoute,
    request_or_environ: Request | WsgiEnviron | dict[str, Any],
    path_params: dict[str, str],
) -> tuple[int, Request | None, dict[str, Any]]:
    """Build keyword arguments and Request handle for a compiled Django view."""
    request_id = int(getattr(request_or_environ, "request_id", 0))
    kwargs: dict[str, Any] = {}
    converter_map = dict(compiled.param_converters)
    for k, v in path_params.items():
        kwargs[k] = coerce_path_param(v, converter_map.get(k, "str"))

    req_obj: Request | None = None
    if isinstance(request_or_environ, Request):
        req_obj = request_or_environ
    elif isinstance(request_or_environ, WsgiEnviron):
        req_obj = request_or_environ.request()

    if compiled.body_param_name is not None:
        raw_body = b""
        try:
            if req_obj is not None:
                if compiled.body_is_pydantic and compiled.body_type is not None:
                    kwargs[compiled.body_param_name] = req_obj.decode_pydantic_json(compiled.body_type)
                else:
                    kwargs[compiled.body_param_name] = req_obj.decode_msgspec(compiled.body_type)
            elif isinstance(request_or_environ, dict):
                wsgi_inp = request_or_environ.get("wsgi.input")
                if isinstance(wsgi_inp, WsgiInput):
                    if compiled.body_is_pydantic and compiled.body_type is not None:
                        kwargs[compiled.body_param_name] = wsgi_inp.decode_pydantic_json(compiled.body_type)
                    else:
                        kwargs[compiled.body_param_name] = wsgi_inp.decode_msgspec(compiled.body_type)
                elif wsgi_inp is not None and hasattr(wsgi_inp, "read"):
                    raw_body = _read_bounded_wsgi_input(wsgi_inp, request_or_environ)
                    if compiled.body_type is not None:
                        kwargs[compiled.body_param_name] = decode_json(raw_body, type=compiled.body_type)
                    else:
                        kwargs[compiled.body_param_name] = decode_json(raw_body)
        except msgspec.DecodeError as exc:
            raise _InvalidRequestBodyError from exc
        if req_obj is None and compiled.accepts_request and isinstance(request_or_environ, dict):
            req_obj = _request_from_wsgi_dict(request_or_environ, path_params, body=raw_body)
    elif req_obj is None and compiled.accepts_request and isinstance(request_or_environ, dict):
        req_obj = _request_from_wsgi_dict(request_or_environ, path_params)
    return request_id, req_obj, kwargs


def _invoke_django_view(
    compiled: CompiledRoute,
    request_or_environ: Request | WsgiEnviron | dict[str, Any],
    path_params: dict[str, str],
) -> tuple[bool, int, Any, Response | None]:
    """Prepare kwargs and invoke the compiled Django callback, returning ``(invoked, request_id, result, early)``."""
    request_id = int(getattr(request_or_environ, "request_id", 0))
    try:
        request_id, req_obj, kwargs = _prepare_django_kwargs(compiled, request_or_environ, path_params)
    except _PayloadTooLargeError:
        err = Response(
            status=413,
            headers=[("content-type", "application/json")],
            body=encode_json_bytes({"detail": "Request body too large"}),
            request_id=request_id,
        )
        return False, request_id, None, err
    except _InvalidRequestBodyError:
        err = Response(
            status=400,
            headers=[("content-type", "application/json")],
            body=encode_json_bytes({"detail": "Invalid request body"}),
            request_id=request_id,
        )
        return False, request_id, None, err
    except ValueError:
        return False, request_id, None, None
    if compiled.accepts_request and req_obj is not None:
        return True, request_id, compiled.callback(req_obj, **kwargs), None
    return True, request_id, compiled.callback(**kwargs), None


async def _dispatch_django_async(
    compiled: CompiledRoute,
    request_obj: Request,
    path_params: dict[str, str],
) -> Response | None:
    """Execute a synchronous or async Django view within an ASGI event loop."""
    invoked, request_id, result, early_response = _invoke_django_view(compiled, request_obj, path_params)
    if not invoked:
        return early_response
    if inspect.isawaitable(result):
        result = await result
    return _serialize_django_result(result, compiled.status_code, request_id)
