"""Fused direct Litestar v2/v3 HTTPRouteHandler execution and ScopeState.body pre-seeding."""

from __future__ import annotations

import contextlib
import enum
import functools
import inspect
import threading
from collections.abc import AsyncGenerator, AsyncIterable, Callable, Generator, Iterable, Sequence
from typing import Annotated, Any, Self, get_args, get_origin, get_type_hints
from urllib.parse import parse_qsl

import anyio.to_thread
import msgspec

from vertebra.extensions.litestar.offload import (
    _get_handler_after_response,
    _get_handler_exception_handlers,
    _get_handler_guards,
    _get_handler_middleware,
    _get_handler_opt,
    _get_handler_request_class,
    _is_default_local_filesystem,
    _is_empty_sentinel,
    _supports_v2_layer_resolution,
)
from vertebra.extensions.litestar.router import (
    ExtractedRoute,
    RouterTable,
    extract_routes,
)
from vertebra.server._fastpath import (
    extract_scope_body_fast,
    resolve_relative_path,
    serialize_fastpath_special_result,
    wrap_asgi_fastpath,
)
from vertebra.server._fastpath_core import (
    UNSET_DEFAULT,
    CompiledRouteBase,
    DirectPlan,
    QueryParamSpec,
    has_custom_exception_handlers,
    resolve_scalar_query_converter,
    serialize_litestar_http_exception,
)
from vertebra.server._offload import is_rust_offload_active
from vertebra.typing import Empty
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import decode_json, encode_json_bytes
from vertebra.utils.type_guards import is_coroutine_callable

__all__ = (
    "CompiledRoute",
    "FastPath",
    "compile_fastpath_routes",
    "dispatch_handler_direct",
    "preseed_scope_body",
)


class CompiledRoute(CompiledRouteBase, frozen=True, gc=False, kw_only=True):
    """Pre-compiled per-route dispatch metadata for zero-overhead Litestar v2/v3 handler invocation."""

    method: str
    path_template: str
    route: Any
    route_handler: Any
    kwargs_model: Any
    request_class: Any
    has_guards: bool
    has_middleware: bool
    has_before_send: bool
    after_response: Callable[..., Any] | None
    handler_owns_get_response: bool
    handler_owns_call_handler: bool = False
    has_injection_setup: bool = False
    has_exception_handlers: bool = False
    has_response_cache: bool = False
    max_body_size: int | None = None
    sync_to_thread: bool = False

    @property
    def is_bypass_eligible(self) -> bool:
        """Return True when outer Litestar ASGI middleware and guard layers can be bypassed safely."""
        return (
            not self.has_guards
            and not self.has_middleware
            and not self.has_before_send
            and not self.has_exception_handlers
            and not self.has_response_cache
        )

    @property
    def can_dispatch_direct(self) -> bool:
        """Return True when Litestar v2 or v3 direct handler invocation is available."""
        return self.request_class is not None and (
            self.handler_owns_call_handler
            or self.handler_owns_get_response
            or callable(getattr(self.route, "_get_response_for_request", None))
        )


class FastPath:
    """Fast-path bypass router dispatching directly to compiled Litestar routes."""

    __slots__ = ("_app", "_compiled_routes", "_direct_plans", "_mount_prefix", "_router_table")

    def __init__(
        self,
        router_table: Any = None,
        *,
        app: Any = None,
        compiled_routes: dict[int, CompiledRoute] | None = None,
        mount_prefix: str = "",
    ) -> None:
        resolved_app = app
        resolved_table = router_table
        if (
            resolved_app is None
            and resolved_table is not None
            and not isinstance(resolved_table, RouterTable)
            and not hasattr(resolved_table, "match")
            and hasattr(resolved_table, "routes")
        ):
            resolved_app = resolved_table
            resolved_table = extract_routes(resolved_app)

        self._app = resolved_app
        self._mount_prefix = mount_prefix
        self._router_table: RouterTable | None = None
        self._compiled_routes: dict[int, CompiledRoute] = {}
        self._direct_plans: dict[int, DirectPlan] = {}
        self.bind_app(resolved_app, router_table=resolved_table, compiled_routes=compiled_routes)

    @property
    def router_table(self) -> Any:
        """Return the wrapped router table."""
        return self._router_table

    @classmethod
    def from_app(cls, app: Any, *, mount_prefix: str = "") -> Self:
        """Construct a bound FastPath directly from an initialized Litestar application."""
        table = extract_routes(app)
        compiled = compile_fastpath_routes(app, router_table=table)
        return cls(table, app=app, compiled_routes=compiled, mount_prefix=mount_prefix)

    def bind_app(
        self,
        app: Any,
        *,
        router_table: Any = None,
        compiled_routes: dict[int, CompiledRoute] | None = None,
    ) -> None:
        """Bind or refresh the target Litestar application, router table, and compiled route plans."""
        if app is not None:
            self._app = app
        if router_table is not None:
            self._router_table = router_table
        elif self._router_table is None and self._app is not None:
            self._router_table = extract_routes(self._app)

        if compiled_routes is not None:
            self._compiled_routes = dict(compiled_routes)
        elif self._router_table is not None:
            self._compiled_routes = _compile_routes_from_table(self._router_table, self._app)

        plans: dict[int, DirectPlan] = {}
        if self._router_table is not None:
            for handler_id, entry in self._router_table.routes.items():
                compiled = self._compiled_routes.get(handler_id)
                if compiled is None or not compiled.is_bypass_eligible:
                    continue
                plan = _compile_direct_signature_plan(entry, compiled)
                if plan is not None:
                    plans[handler_id] = plan
        self._direct_plans = plans

    def wrap_asgi(self, fallback_app: Callable[..., Any]) -> Callable[..., Any]:
        """Wrap an ASGI 3.0 callable so eligible HTTP requests execute via direct fastpath dispatch."""
        return wrap_asgi_fastpath(self, fallback_app)

    async def dispatch(
        self,
        scope: Any,
        receive: Any,
        send: Any,
        *,
        body: bytes | None = None,
    ) -> tuple[int, Sequence[tuple[bytes, bytes]], bytes | memoryview] | None:
        """Attempt to dispatch the request directly via the compiled fastpath routes."""
        if self._app is None and hasattr(scope, "get"):
            app_candidate = scope.get("litestar_app") or scope.get("app")
            if app_candidate is not None:
                cand_state = getattr(app_candidate, "state", None)
                plugin = (
                    cand_state.get("vertebra_plugin")
                    if (cand_state is not None and hasattr(cand_state, "get"))
                    else None
                )
                ensure_fn = getattr(plugin, "ensure_finalized", None)
                if callable(ensure_fn):
                    ensure_fn(app_candidate)
                else:
                    self.bind_app(app_candidate)

        table = self._router_table
        if table is None or not table.routes:
            return None

        scope_type = scope.get("type", "http") if hasattr(scope, "get") else scope["type"]
        if scope_type != "http":
            return None

        method = str(scope.get("method", "GET") if hasattr(scope, "get") else scope["method"]).upper()
        path = resolve_relative_path(scope, self._mount_prefix)

        try:
            matched = (
                table.match_with_params(method, path)
                if hasattr(table, "match_with_params")
                else _fallback_match_with_params(table, method, path)
            )
        except (ValueError, TypeError):
            return None
        if matched is None:
            return None

        entry, path_params = matched
        compiled = self._compiled_routes.get(entry.handler_id)
        if compiled is None or not compiled.is_bypass_eligible:
            return None

        direct_plan = self._direct_plans.get(entry.handler_id)
        if direct_plan is not None:
            try:
                return await _execute_direct_signature_plan(
                    direct_plan,
                    scope=scope,
                    method=method,
                    path_params=path_params,
                    receive=receive,
                    body=body,
                )
            except Exception as exc:
                if _is_debug_or_pdb_enabled(self._app):
                    raise
                http_exc_resp = serialize_litestar_http_exception(exc)
                if http_exc_resp is not None:
                    return http_exc_resp
                raise

        if not compiled.can_dispatch_direct:
            return None

        if self._app is not None:
            scope["app"] = self._app
            scope["litestar_app"] = self._app
        scope["path_params"] = path_params
        scope["route_handler"] = compiled.route_handler
        scope["path_template"] = compiled.path_template

        resolved_body = await _resolve_request_body(
            scope,
            receive,
            body,
            method=method,
            max_body_size=compiled.max_body_size,
        )
        if compiled.max_body_size is not None and len(resolved_body) > compiled.max_body_size:
            return None

        try:
            return await dispatch_handler_direct(
                compiled,
                scope=scope,
                body=resolved_body,
                receive=receive,
                send=send,
            )
        except Exception as exc:
            if _is_debug_or_pdb_enabled(self._app):
                raise
            http_exc_resp = serialize_litestar_http_exception(exc)
            if http_exc_resp is not None:
                return http_exc_resp
            raise


def preseed_scope_body(scope: Any, body: bytes) -> Any:
    """Pre-populate Litestar ScopeState.body on scope so await request.body() never calls AsgiReceive."""
    connection_state = _get_scope_state_cls().from_scope(scope)
    connection_state.body = body
    return connection_state


def compile_fastpath_routes(
    app: Any,
    *,
    router_table: RouterTable | None = None,
) -> dict[int, CompiledRoute]:
    """Compile all Litestar routes into CompiledRoute descriptors keyed by handler_id."""
    table = router_table if router_table is not None else extract_routes(app)
    return _compile_routes_from_table(table, app)


async def dispatch_handler_direct(
    compiled: CompiledRoute,
    *,
    scope: Any,
    body: bytes,
    receive: Any,
    send: Any,
) -> tuple[int, list[tuple[bytes, bytes]], bytes] | None:
    """Execute a middleware-free Litestar v2 or v3 HTTPRouteHandler and return (status, headers, body)."""
    preseed_scope_body(scope, body)
    request = compiled.request_class(scope=scope, receive=receive, send=send)
    scope["connection"] = request
    raw_method = scope.get("method", "GET") if hasattr(scope, "get") else scope["method"]
    method = raw_method if isinstance(raw_method, str) and raw_method.isupper() else str(raw_method).upper()

    try:
        async with contextlib.AsyncExitStack() as exit_stack:
            if compiled.has_injection_setup:
                create_di_ctx = getattr(compiled.route_handler, "_create_di_request_context", None)
                app_obj = (scope.get("litestar_app") or scope.get("app")) if hasattr(scope, "get") else None
                dep_context = getattr(app_obj, "dependency_context", None) if app_obj is not None else None
                if callable(create_di_ctx) and dep_context is not None:
                    di_ctx: Any = create_di_ctx(dep_context, scope)
                    if hasattr(di_ctx, "__aenter__"):
                        await exit_stack.enter_async_context(di_ctx)
                    elif hasattr(di_ctx, "__enter__"):
                        exit_stack.enter_context(di_ctx)

            if compiled.has_guards:
                await compiled.route_handler.authorize_connection(request)

            if compiled.handler_owns_call_handler:
                asgi_response = await compiled.route_handler._call_handler_function(request=request)
            elif compiled.handler_owns_get_response:
                asgi_response = await compiled.route_handler._get_response_for_request(request=request)
            else:
                asgi_response = await compiled.route._get_response_for_request(
                    scope=scope,
                    request=request,
                    route_handler=compiled.route_handler,
                    parameter_model=compiled.kwargs_model,
                )

            result: tuple[int, list[tuple[bytes, bytes]], bytes] | None = None
            resp_cls_name = type(asgi_response).__name__

            if type(asgi_response) is ASGIResponse or resp_cls_name == "ASGIResponse":
                encoded_headers = list(asgi_response.encode_headers())
                raw_body = asgi_response.body if isinstance(asgi_response.body, bytes) else bytes(asgi_response.body)
                if method == "HEAD":
                    encoded_headers = _ensure_content_length_header(encoded_headers, len(raw_body))
                    raw_body = b""
                background = getattr(asgi_response, "background", None)
                if background is not None and callable(background):
                    bg_res = background()
                    if inspect.isawaitable(bg_res):
                        await bg_res
                result = (int(asgi_response.status_code), encoded_headers, raw_body)
            elif resp_cls_name == "ASGIFileResponse" and _can_pathsend_file_response(
                asgi_response,
                scope=scope,
                method=method,
            ):
                file_path = getattr(asgi_response, "file_path", None)
                file_info = getattr(asgi_response, "file_info", None)
                start_resp_fn: Any = getattr(asgi_response, "start_response", None)
                if inspect.iscoroutine(file_info):
                    if callable(start_resp_fn):
                        start_res: Any = start_resp_fn(send)
                        await start_res
                        await send({"type": "http.response.pathsend", "path": str(file_path)})
                    else:
                        await asgi_response(scope, receive, send)
                else:
                    await send(
                        {
                            "type": "http.response.start",
                            "status": int(getattr(asgi_response, "status_code", 200)),
                            "headers": asgi_response.encode_headers(),
                        }
                    )
                    await send({"type": "http.response.pathsend", "path": str(file_path)})
            elif resp_cls_name in ("ASGIStreamingSSEResponse", "ASGIStreamingResponse") and (
                hasattr(asgi_response, "_ping_interval")
                or any(k.lower() == b"x-vertebra-sse-ping-interval" for k, _ in asgi_response.encode_headers())
                or type(getattr(asgi_response, "iterator", None)).__name__ == "_ServerSentEventIterator"
            ):
                await _offload_sse_response(asgi_response, send)
            else:
                await asgi_response(scope, receive, send)

            if compiled.after_response is not None:
                after_res = compiled.after_response(request)
                if inspect.isawaitable(after_res):
                    await after_res

            return result
    finally:
        await _close_scope_upload_files(scope)


_RESERVED_CONNECTION_KWARGS: frozenset[str] = frozenset(
    {"request", "socket", "scope", "state", "headers", "cookies", "query", "body"}
)
_CUSTOM_RESPONSE_RETURN_NAMES: frozenset[str] = frozenset(
    {"Response", "Redirect", "File", "Stream", "Template", "ServerSentEvent", "ASGIResponse"}
)


class _FallbackScopeState:
    """Fallback ScopeState representation when the optional litestar extra is not installed."""

    __slots__ = ("_form", "body", "form")

    def __init__(self) -> None:
        self.body: Any = Empty
        self._form: Any = Empty
        self.form: Any = Empty

    @classmethod
    def from_scope(cls, scope: Any) -> Self:
        state = scope.setdefault("state", {})
        existing = state.get("_ls_connection_state") if hasattr(state, "get") else None
        if isinstance(existing, cls):
            return existing
        created = cls()
        state["_ls_connection_state"] = created
        return created


class _FallbackASGIResponse:
    """Fallback ASGIResponse representation when the optional litestar extra is not installed."""

    __slots__ = ("body", "headers", "status_code")

    def __init__(
        self,
        *,
        body: bytes = b"",
        status_code: int = 200,
        headers: list[tuple[bytes, bytes]] | None = None,
    ) -> None:
        self.body = body
        self.status_code = status_code
        self.headers = headers or []

    def encode_headers(self) -> list[tuple[bytes, bytes]]:
        return list(self.headers)


def _load_litestar_fastpath_types() -> tuple[Any, Any]:
    resp_mod = import_optional("litestar.response.base")
    state_mod = import_optional("litestar.utils.scope.state")
    if resp_mod is not None and state_mod is not None:
        return resp_mod.ASGIResponse, state_mod.ScopeState
    return _FallbackASGIResponse, _FallbackScopeState


ASGIResponse, ScopeState = _load_litestar_fastpath_types()


def _get_scope_state_cls() -> Any:
    return ScopeState


def _has_lifecycle_hook(handler: Any, app: Any, attr_name: str, resolve_name: str) -> bool:
    if _supports_v2_layer_resolution(handler):
        resolve_fn = getattr(handler, resolve_name, None)
        if callable(resolve_fn):
            val = resolve_fn()
            return not _is_empty_sentinel(val) and bool(val)
        for layer in getattr(handler, "ownership_layers", ()) or ():
            layer_val = getattr(layer, attr_name, None)
            if not _is_empty_sentinel(layer_val) and bool(layer_val):
                return True
    raw = getattr(handler, attr_name, None)
    if not _is_empty_sentinel(raw) and bool(raw):
        return True
    if app is not None:
        app_val = getattr(app, attr_name, None)
        return not _is_empty_sentinel(app_val) and bool(app_val)
    return False


def _resolve_max_body_size(handler: Any, app: Any) -> int | None:
    if hasattr(handler, "request_max_body_size"):
        raw = handler.request_max_body_size
        if raw is None:
            return None
        if not _is_empty_sentinel(raw) and isinstance(raw, int):
            return raw
    if _supports_v2_layer_resolution(handler):
        resolve_fn = getattr(handler, "resolve_request_max_body_size", None)
        if callable(resolve_fn):
            resolved = resolve_fn()
            if resolved is None:
                return None
            if not _is_empty_sentinel(resolved) and isinstance(resolved, int):
                return resolved
    if app is not None and hasattr(app, "request_max_body_size"):
        app_max = app.request_max_body_size
        if app_max is None:
            return None
        if not _is_empty_sentinel(app_max) and isinstance(app_max, int):
            return app_max
    return None


def _resolve_sync_to_thread(handler: Any) -> bool:
    raw = getattr(handler, "sync_to_thread", Empty)
    if not _is_empty_sentinel(raw):
        return bool(raw)
    if _supports_v2_layer_resolution(handler):
        resolve_fn = getattr(handler, "resolve_sync_to_thread", None)
        if callable(resolve_fn):
            resolved = resolve_fn()
            if not _is_empty_sentinel(resolved):
                return bool(resolved)
    return False


def _is_debug_or_pdb_enabled(app: Any) -> bool:
    if app is None:
        return False
    return bool(getattr(app, "debug", False) or getattr(app, "pdb_on_exception", False))


def _ensure_content_length_header(
    headers: list[tuple[bytes, bytes]],
    length: int,
) -> list[tuple[bytes, bytes]]:
    encoded_len = str(length).encode("ascii")
    for idx, (key, _) in enumerate(headers):
        if key.lower() == b"content-length":
            headers[idx] = (b"content-length", encoded_len)
            return headers
    headers.append((b"content-length", encoded_len))
    return headers


def _can_pathsend_file_response(asgi_response: Any, *, scope: Any, method: str) -> bool:
    if method == "HEAD" or bool(getattr(asgi_response, "is_head_response", False)):
        return False
    if getattr(asgi_response, "file_path", None) is None:
        return False
    if getattr(asgi_response, "etag", None) is not None or getattr(asgi_response, "background", None) is not None:
        return False
    if not _is_default_local_filesystem(getattr(asgi_response, "file_system", None)):
        return False
    adapter = getattr(asgi_response, "adapter", None)
    if adapter is not None and not _is_default_local_filesystem(adapter):
        return False
    raw_headers = scope.get("headers") if hasattr(scope, "get") else None
    if raw_headers:
        for raw_k, _ in raw_headers:
            key_lower = raw_k.lower() if isinstance(raw_k, bytes) else str(raw_k).lower().encode("latin-1")
            if key_lower in {b"range", b"if-none-match", b"if-modified-since"}:
                return False
    return True


def _iter_app_plugins(app: Any) -> tuple[Any, ...]:
    raw_plugins = getattr(app, "plugins", None)
    if raw_plugins is None:
        return ()
    for attr in ("plugins", "_plugins"):
        seq = getattr(raw_plugins, attr, None)
        if seq is not None:
            return tuple(seq)
    if isinstance(raw_plugins, Iterable):
        return tuple(raw_plugins)
    return ()


_DEFAULT_CODECS_LOCK = threading.Lock()
_DEFAULT_LITESTAR_CODECS: tuple[dict[Any, Any], tuple[Any, ...]] | None = None


def _get_default_litestar_codecs() -> tuple[dict[Any, Any], tuple[Any, ...]]:
    global _DEFAULT_LITESTAR_CODECS
    cached = _DEFAULT_LITESTAR_CODECS
    if cached is not None:
        return cached
    with _DEFAULT_CODECS_LOCK:
        cached = _DEFAULT_LITESTAR_CODECS
        if cached is not None:
            return cached
        litestar_mod = import_optional("litestar")
        if litestar_mod is None or not hasattr(litestar_mod, "Litestar"):
            _DEFAULT_LITESTAR_CODECS = ({}, ())
            return _DEFAULT_LITESTAR_CODECS
        try:
            baseline = litestar_mod.Litestar()
            encoders = dict(getattr(baseline, "type_encoders", None) or {})
            decoders = tuple(getattr(baseline, "type_decoders", None) or ())
        except Exception:
            encoders, decoders = {}, ()
        _DEFAULT_LITESTAR_CODECS = (encoders, decoders)
        return _DEFAULT_LITESTAR_CODECS


def _callable_identity(fn: Any) -> Any:
    """Normalize plain functions, lambdas, and ``functools.partial`` callables for structural comparison."""
    if isinstance(fn, functools.partial):
        return (
            "partial",
            _callable_identity(fn.func),
            fn.args,
            tuple(sorted((fn.keywords or {}).items())),
        )
    code = getattr(fn, "__code__", None)
    if code is not None:
        return ("code", getattr(fn, "__module__", ""), getattr(fn, "__qualname__", ""), code)
    return ("obj", fn)


def _has_custom_litestar_app_codecs(layer: Any, codec_attr: str) -> bool:
    default_encoders, default_decoders = _get_default_litestar_codecs()
    if codec_attr == "type_decoders":
        decoders: tuple[Any, ...] = tuple(getattr(layer, "type_decoders", None) or ())
        if not decoders:
            return False
        default_identities = {
            (_callable_identity(item[0]), _callable_identity(item[1]))
            if isinstance(item, tuple) and len(item) == 2
            else _callable_identity(item)
            for item in default_decoders
        }
        for actual in decoders:
            actual_id = (
                (_callable_identity(actual[0]), _callable_identity(actual[1]))
                if isinstance(actual, tuple) and len(actual) == 2
                else _callable_identity(actual)
            )
            if actual_id not in default_identities:
                return True
        return False
    encoders = getattr(layer, "type_encoders", None) or {}
    if not encoders:
        return False
    if not isinstance(encoders, dict):
        return True
    for key, fn in encoders.items():
        if key not in default_encoders:
            return True
        if _callable_identity(fn) != _callable_identity(default_encoders[key]):
            return True
    return False


def _compile_routes_from_table(
    router_table: RouterTable,
    app: Any,
) -> dict[int, CompiledRoute]:
    rust_offload = is_rust_offload_active()
    app_state = getattr(app, "state", None) if app is not None else None
    vtb_cfg = app_state.get("vertebra_config") if (app_state is not None and hasattr(app_state, "get")) else None
    cors_offloaded = rust_offload and (vtb_cfg is None or bool(getattr(vtb_cfg, "offload_cors", True)))
    has_before_send = bool(getattr(app, "before_send", None)) if app is not None else False
    app_has_middleware = bool(getattr(app, "middleware", None)) if app is not None else False
    app_has_csrf = not _is_empty_sentinel(getattr(app, "csrf_config", None)) if app is not None else False
    app_has_allowed_hosts = (
        not _is_empty_sentinel(getattr(app, "allowed_hosts", None)) and bool(getattr(app, "allowed_hosts", None))
        if app is not None
        else False
    )
    app_has_py_compression = (
        not _is_empty_sentinel(getattr(app, "compression_config", None)) if app is not None else False
    )
    app_has_py_cors = (
        (not cors_offloaded) and not _is_empty_sentinel(getattr(app, "cors_config", None)) if app is not None else False
    )
    app_guards = getattr(app, "guards", None) if app is not None else None
    has_app_guards = bool(app_guards) and not _is_empty_sentinel(app_guards)
    app_plugins = _iter_app_plugins(app) if app is not None else ()
    has_security_plugin = any(type(p).__name__ == "SecurityPlugin" for p in app_plugins)
    app_requires_pipeline = (
        app_has_middleware or app_has_csrf or app_has_allowed_hosts or app_has_py_compression or app_has_py_cors
    )
    app_exc_handlers = getattr(app, "exception_handlers", None) if app is not None else None
    has_app_custom_exc = has_custom_exception_handlers(app_exc_handlers, ("litestar.",))

    compiled: dict[int, CompiledRoute] = {}

    for handler_id, entry in router_table.routes.items():
        handler = entry.route_handler
        guards = _get_handler_guards(handler)
        handler_has_guards = bool(guards) or has_app_guards
        if has_security_plugin:
            handler_opt = _get_handler_opt(handler)
            is_exempt = bool(handler_opt.get("exclude_from_auth")) or getattr(
                handler_opt.get("auth"), "is_public", False
            )
            if not is_exempt:
                handler_has_guards = True
        middleware = _get_handler_middleware(handler)
        has_hooks = (
            _has_lifecycle_hook(handler, app, "before_request", "resolve_before_request")
            or _has_lifecycle_hook(handler, app, "after_request", "resolve_after_request")
            or _has_lifecycle_hook(handler, app, "after_exception", "resolve_after_exception")
        )
        request_class = _get_handler_request_class(handler, app)
        after_response = _get_handler_after_response(handler)
        exception_handlers = _get_handler_exception_handlers(handler)
        has_custom_exc = has_app_custom_exc or has_custom_exception_handlers(exception_handlers, ("litestar.",))
        has_cache = bool(getattr(handler, "cache", False))
        handler_owns_get_response = callable(getattr(handler, "_get_response_for_request", None))
        handler_owns_call_handler = callable(getattr(handler, "_call_handler_function", None))
        has_injection_setup = (
            getattr(entry, "injection_setup", None) is not None
            or getattr(handler, "_injection_setup", None) is not None
        )
        max_body_size = _resolve_max_body_size(handler, app)
        sync_to_thread = _resolve_sync_to_thread(handler)
        compiled[handler_id] = CompiledRoute(
            handler_id=handler_id,
            method=entry.method,
            path_template=entry.path_template,
            route=entry.route,
            route_handler=handler,
            kwargs_model=entry.kwargs_model,
            request_class=request_class,
            has_guards=handler_has_guards,
            has_middleware=app_requires_pipeline or bool(middleware) or has_hooks,
            has_before_send=has_before_send,
            after_response=after_response,
            handler_owns_get_response=handler_owns_get_response,
            handler_owns_call_handler=handler_owns_call_handler,
            has_injection_setup=has_injection_setup,
            has_exception_handlers=has_custom_exc,
            has_response_cache=has_cache,
            max_body_size=max_body_size,
            sync_to_thread=sync_to_thread,
        )
    return compiled


def _handler_has_dependencies_or_dto(handler: Any) -> bool:
    if _supports_v2_layer_resolution(handler):
        resolve_deps = getattr(handler, "resolve_dependencies", None)
        if callable(resolve_deps) and resolve_deps():
            return True
    raw_deps = getattr(handler, "dependencies", None)
    if not _is_empty_sentinel(raw_deps) and bool(raw_deps):
        return True

    for dto_attr, resolve_attr in (("dto", "resolve_data_dto"), ("return_dto", "resolve_return_dto")):
        if _supports_v2_layer_resolution(handler):
            resolve_dto = getattr(handler, resolve_attr, None)
            if callable(resolve_dto):
                if not _is_empty_sentinel(resolve_dto()):
                    return True
                continue
        if not _is_empty_sentinel(getattr(handler, dto_attr, None)):
            return True
    return False


def _handler_has_custom_response_metadata(handler: Any) -> bool:
    v2_layers = _supports_v2_layer_resolution(handler)
    for attr_name, resolve_name in (
        ("response_headers", "resolve_response_headers"),
        ("response_cookies", "resolve_response_cookies"),
    ):
        if v2_layers:
            resolve_fn = getattr(handler, resolve_name, None)
            if callable(resolve_fn):
                resolved_val = resolve_fn()
                if not _is_empty_sentinel(resolved_val) and bool(resolved_val):
                    return True
                continue
            for layer in getattr(handler, "ownership_layers", ()) or ():
                layer_val = getattr(layer, attr_name, None)
                if not _is_empty_sentinel(layer_val) and bool(layer_val):
                    return True
        raw_val = getattr(handler, attr_name, None)
        if not _is_empty_sentinel(raw_val) and bool(raw_val):
            return True

    for codec_attr, resolve_codec in (
        ("type_encoders", "resolve_type_encoders"),
        ("type_decoders", "resolve_type_decoders"),
    ):
        raw_codec = getattr(handler, codec_attr, None)
        if not _is_empty_sentinel(raw_codec) and bool(raw_codec):
            return True
        if resolve_codec in getattr(handler, "__dict__", {}):
            return True
        for layer in getattr(handler, "ownership_layers", ()) or ():
            if layer is not handler:
                if type(layer).__name__ == "Litestar":
                    if _has_custom_litestar_app_codecs(layer, codec_attr):
                        return True
                    continue
                layer_val = getattr(layer, codec_attr, None)
                if not _is_empty_sentinel(layer_val) and bool(layer_val):
                    return True
                if resolve_codec in getattr(layer, "__dict__", {}):
                    return True

    for direct_attr in ("etag", "cache_control", "background"):
        val = getattr(handler, direct_attr, None)
        if not _is_empty_sentinel(val) and bool(val):
            return True
        if v2_layers:
            for layer in getattr(handler, "ownership_layers", ()) or ():
                layer_val = getattr(layer, direct_attr, None)
                if not _is_empty_sentinel(layer_val) and bool(layer_val):
                    return True

    resp_cls = getattr(handler, "response_class", None)
    if v2_layers and _is_empty_sentinel(resp_cls):
        resolve_resp_cls = getattr(handler, "resolve_response_class", None)
        if callable(resolve_resp_cls):
            resp_cls = resolve_resp_cls()
        else:
            for layer in reversed(tuple(getattr(handler, "ownership_layers", ()) or ())):
                candidate_cls = getattr(layer, "response_class", None)
                if not _is_empty_sentinel(candidate_cls):
                    resp_cls = candidate_cls
                    break
    return bool(not _is_empty_sentinel(resp_cls) and getattr(resp_cls, "__name__", "Response") != "Response")


def _extract_json_body_annotation(ann: Any) -> tuple[bool, Any]:
    """Detect Litestar v3 ``JSONBody[T]`` or default ``BodyKwarg`` annotations for any parameter name."""
    if get_origin(ann) is Annotated:
        args = get_args(ann)
        if len(args) == 2:
            meta = args[1]
            meta_cls = type(meta)
            meta_name = meta_cls.__name__
            if meta_name == "JSONBody":
                return True, args[0]
            if meta_name == "BodyKwarg":
                try:
                    if bool(meta == meta_cls()):
                        return True, args[0]
                except Exception:
                    return False, None
    origin = get_origin(ann)
    if origin is not None and getattr(origin, "__name__", "") == "JSONBody":
        args = get_args(ann)
        if len(args) == 1:
            return True, args[0]
    return False, None


def _build_body_decoder(body_type: Any) -> Any:
    """Compile a cached typed ``msgspec.json.Decoder`` when ``body_type`` is natively supported."""
    if body_type is Any or body_type is inspect.Parameter.empty:
        return None
    try:
        return msgspec.json.Decoder(body_type)
    except (TypeError, ValueError):
        return None


def _unwrap_direct_param_annotation(ann: Any, expected_marker_cls: str) -> tuple[bool, Any]:
    if get_origin(ann) is not Annotated:
        return True, ann
    args = get_args(ann)
    if len(args) != 2:
        return False, None
    meta = args[1]
    meta_cls = type(meta)
    if meta_cls.__name__ != expected_marker_cls:
        return False, None
    try:
        is_default = bool(meta == meta_cls())
    except Exception:
        return False, None
    if not is_default:
        return False, None
    return True, args[0]


def _compile_direct_signature_plan(
    entry: ExtractedRoute,
    compiled: CompiledRoute,
) -> DirectPlan | None:
    handler = compiled.route_handler
    if (
        compiled.after_response is not None
        or _handler_has_dependencies_or_dto(handler)
        or _handler_has_custom_response_metadata(handler)
    ):
        return None

    raw_fn = getattr(handler, "fn", None)
    fn = getattr(raw_fn, "value", raw_fn)
    if not callable(fn):
        return None

    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return None

    try:
        hints = get_type_hints(fn, include_extras=True)
    except Exception:
        hints = {}

    ret_hint = hints.get("return", sig.return_annotation)
    ret_name = getattr(ret_hint, "__name__", "")
    if ret_name in _CUSTOM_RESPONSE_RETURN_NAMES:
        return None

    path_param_names: list[str] = []
    query_specs: list[QueryParamSpec] = []
    body_param: str | None = None
    body_type: Any = Any

    for param in sig.parameters.values():
        if param.kind in {inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD}:
            return None
        if param.name in _RESERVED_CONNECTION_KWARGS:
            return None
        raw_ann = hints.get(param.name, param.annotation)

        if param.name in entry.param_types:
            ok, _ = _unwrap_direct_param_annotation(raw_ann, "PathParameter")
            if not ok:
                return None
            path_param_names.append(param.name)
        elif param.name == "data":
            if body_param is not None:
                return None
            is_json_body, json_inner = _extract_json_body_annotation(raw_ann)
            if is_json_body:
                ann = json_inner
            else:
                ok, ann = _unwrap_direct_param_annotation(raw_ann, "BodyKwarg")
                if not ok:
                    return None
            body_param = "data"
            body_type = Any if ann is inspect.Parameter.empty else ann
        else:
            is_json_body, json_inner = _extract_json_body_annotation(raw_ann)
            if is_json_body:
                if body_param is not None:
                    return None
                body_param = param.name
                body_type = Any if json_inner is inspect.Parameter.empty else json_inner
                continue
            ok, ann = _unwrap_direct_param_annotation(raw_ann, "QueryParameter")
            if not ok:
                return None
            converter = resolve_scalar_query_converter(ann)
            if converter is None:
                return None
            default_val = UNSET_DEFAULT if param.default is inspect.Parameter.empty else param.default
            query_specs.append(QueryParamSpec(name=param.name, converter=converter, default=default_val))

    raw_status = getattr(handler, "status_code", None)
    if isinstance(raw_status, enum.IntEnum):
        status_code = int(raw_status.value)
    elif isinstance(raw_status, int):
        status_code = raw_status
    elif entry.method == "POST":
        status_code = 201
    elif entry.method == "DELETE":
        status_code = 204
    else:
        status_code = 200

    raw_media = getattr(handler, "media_type", None)
    if isinstance(raw_media, enum.Enum):
        media_type = str(raw_media.value)
    elif isinstance(raw_media, str) and raw_media:
        media_type = raw_media
    elif ret_hint is str:
        media_type = "text/plain; charset=utf-8"
    else:
        media_type = "application/json"

    media_bytes = media_type.encode("latin-1")
    body_decoder = _build_body_decoder(body_type) if body_param is not None else None
    return DirectPlan(
        fn=fn,
        is_async=is_coroutine_callable(fn),
        status_code=status_code,
        media_type=media_type,
        path_param_names=tuple(path_param_names),
        query_params=tuple(query_specs),
        body_param=body_param,
        body_type=body_type,
        json_headers=((b"content-type", b"application/json"),),
        text_headers=(
            (
                b"content-type",
                (media_bytes + b"; charset=utf-8")
                if media_type == "text/plain"
                else (media_bytes if media_type.startswith("text/") else b"text/plain; charset=utf-8"),
            ),
        ),
        raw_bytes_headers=(
            (b"content-type", media_bytes if media_type != "application/json" else b"application/octet-stream"),
        ),
        max_body_size=compiled.max_body_size,
        body_decoder=body_decoder,
        sync_to_thread=compiled.sync_to_thread,
    )


def _fallback_match_with_params(
    table: Any,
    method: str,
    path: str,
) -> tuple[ExtractedRoute, dict[str, Any]] | None:
    entry = table.match(method, path)
    if entry is None:
        return None
    matched = entry.regex_pattern.match(path) if entry.regex_pattern is not None else None
    raw_groups = matched.groupdict() if matched is not None else {}
    params = table.convert_params(entry, raw_groups) if raw_groups else {}
    return entry, params


async def _resolve_request_body(
    scope: Any,
    receive: Any,
    body: bytes | None,
    *,
    method: str = "POST",
    max_body_size: int | None = None,
) -> bytes:
    if body is not None:
        return body
    state_obj = scope.get("state") if hasattr(scope, "get") else None
    if state_obj is not None and hasattr(state_obj, "get"):
        conn_state = state_obj.get("_ls_connection_state")
        preseeded: Any = getattr(conn_state, "body", Empty) if conn_state is not None else Empty
        if isinstance(preseeded, bytes):
            return preseeded
        if isinstance(preseeded, bytearray | memoryview):
            return bytes(preseeded)
    resolved = await extract_scope_body_fast(scope, receive, body, method=method, max_body_size=max_body_size)
    preseed_scope_body(scope, resolved)
    return resolved


async def _execute_direct_signature_plan(
    plan: DirectPlan,
    *,
    scope: Any,
    method: str = "GET",
    path_params: dict[str, Any],
    receive: Any,
    body: bytes | None,
) -> tuple[int, Sequence[tuple[bytes, bytes]], bytes | memoryview] | None:
    kwargs: dict[str, Any] = {}
    for name in plan.path_param_names:
        if name not in path_params:
            return None
        kwargs[name] = path_params[name]

    if plan.query_params:
        raw_qs = scope.get("query_string", b"") if hasattr(scope, "get") else scope["query_string"]
        if isinstance(raw_qs, bytes | bytearray):
            qs_str = raw_qs.decode("latin-1")
        elif isinstance(raw_qs, memoryview):
            qs_str = bytes(raw_qs).decode("latin-1")
        else:
            qs_str = str(raw_qs or "")
        parsed_qs: dict[str, str] = {}
        if qs_str:
            for qk, qv in parse_qsl(qs_str, keep_blank_values=True):
                parsed_qs.setdefault(qk, qv)
        for qspec in plan.query_params:
            if qspec.name in parsed_qs:
                try:
                    kwargs[qspec.name] = qspec.converter(parsed_qs[qspec.name])
                except (ValueError, TypeError):
                    return None
            elif qspec.default is not UNSET_DEFAULT:
                kwargs[qspec.name] = qspec.default
            else:
                return None

    if plan.body_param is not None:
        raw_body = await _resolve_request_body(
            scope,
            receive,
            body,
            method=method,
            max_body_size=plan.max_body_size,
        )
        if plan.max_body_size is not None and len(raw_body) > plan.max_body_size:
            return None
        try:
            if plan.body_decoder is not None:
                kwargs[plan.body_param] = plan.body_decoder.decode(raw_body)
            else:
                decoded = decode_json(raw_body)
                kwargs[plan.body_param] = (
                    decoded if plan.body_type is Any else msgspec.convert(decoded, type=plan.body_type)
                )
        except (msgspec.ValidationError, msgspec.DecodeError, ValueError, TypeError):
            return None

    if plan.is_async:
        out = await plan.fn(**kwargs)
    elif plan.sync_to_thread:
        out = await anyio.to_thread.run_sync(functools.partial(plan.fn, **kwargs) if kwargs else plan.fn)
    else:
        out = plan.fn(**kwargs)
        if inspect.isawaitable(out):
            out = await out

    if out is None or plan.status_code == 204:
        return (plan.status_code, (), b"")
    special = serialize_fastpath_special_result(out, default_status=plan.status_code)
    if special is not None:
        if method == "HEAD":
            s_code, s_headers, s_body = special
            return (s_code, _ensure_content_length_header(list(s_headers), len(s_body)), b"")
        return special
    if type(out).__module__.startswith("litestar.response"):
        litestar_resp = _serialize_litestar_response(out, default_status=plan.status_code)
        if litestar_resp is None:
            return None
        if method == "HEAD":
            r_code, r_headers, r_body = litestar_resp
            return (r_code, _ensure_content_length_header(r_headers, len(r_body)), b"")
        return litestar_resp
    if isinstance(out, bytes):
        out_headers: Sequence[tuple[bytes, bytes]] = plan.raw_bytes_headers
        out_body: bytes | memoryview = out
    elif isinstance(out, bytearray | memoryview):
        out_headers = plan.raw_bytes_headers
        out_body = bytes(out)
    elif isinstance(out, str) and plan.media_type.startswith("text/"):
        out_headers = plan.text_headers
        out_body = out.encode("utf-8")
    else:
        out_headers = plan.json_headers
        out_body = encode_json_bytes(out)
    if method == "HEAD":
        return (plan.status_code, _ensure_content_length_header(list(out_headers), len(out_body)), b"")
    return (plan.status_code, out_headers, out_body)


def _serialize_litestar_response(
    out: Any,
    *,
    default_status: int,
) -> tuple[int, list[tuple[bytes, bytes]], bytes] | None:
    """Serialize an exact ``litestar.Response`` instance directly for the ASGI fastpath."""
    out_type = type(out)
    if out_type.__name__ != "Response" or not out_type.__module__.startswith("litestar.response"):
        return None
    if not (hasattr(out, "content") and hasattr(out, "status_code")):
        return None
    if (
        getattr(out, "background", None) is not None
        or getattr(out, "cookies", None)
        or getattr(out, "etag", None) is not None
        or getattr(out, "cache_control", None) is not None
    ):
        return None
    raw_status = getattr(out, "status_code", None)
    status_code = default_status if raw_status is None else int(raw_status)
    encoding = str(getattr(out, "encoding", None) or "utf-8")
    raw_content = out.content
    if raw_content is None:
        body = b""
    elif isinstance(raw_content, bytes):
        body = raw_content
    elif isinstance(raw_content, bytearray | memoryview):
        body = bytes(raw_content)
    elif isinstance(raw_content, str):
        body = raw_content.encode(encoding)
    else:
        body = encode_json_bytes(raw_content)
    raw_headers = getattr(out, "headers", None)
    headers: list[tuple[bytes, bytes]] = []
    has_ct = False
    if raw_headers:
        for k, v in raw_headers.items():
            key_bytes = str(k).lower().encode("latin-1")
            if key_bytes == b"content-type":
                has_ct = True
            headers.append((key_bytes, str(v).encode("latin-1")))
    if not has_ct:
        media_type = getattr(out, "media_type", None) or "application/json"
        if isinstance(media_type, enum.Enum):
            media_type = media_type.value
        media_str = str(media_type)
        if media_str.startswith("text/") and "charset=" not in media_str.lower():
            media_str = f"{media_str}; charset={encoding}"
        headers.append((b"content-type", media_str.encode("latin-1")))
    return (status_code, headers, body)


async def _close_scope_upload_files(scope: Any) -> None:
    if not hasattr(scope, "get"):
        return
    state_obj = scope.get("state")
    if state_obj is None or not hasattr(state_obj, "get"):
        return
    conn_state = state_obj.get("_ls_connection_state")
    if conn_state is None:
        return

    seen_ids: set[int] = set()
    for form_attr in ("_form", "form"):
        form_data = getattr(conn_state, form_attr, Empty)
        if _is_empty_sentinel(form_data):
            continue
        values: Iterable[Any]
        if isinstance(form_data, dict):
            values = form_data.values()
        elif isinstance(form_data, list | tuple):
            values = form_data
        else:
            continue
        for entry in values:
            candidates = entry if isinstance(entry, list | tuple) else (entry,)
            for item in candidates:
                obj_id = id(item)
                if obj_id in seen_ids:
                    continue
                close_fn = getattr(item, "close", None)
                if callable(close_fn):
                    seen_ids.add(obj_id)
                    res = close_fn()
                    if inspect.isawaitable(res):
                        await res


async def _offload_sse_response(asgi_response: Any, send: Any) -> None:
    ping_interval = getattr(asgi_response, "_ping_interval", None)
    raw_headers = asgi_response.encode_headers()
    headers: list[tuple[bytes, bytes]] = []
    for k, v in raw_headers:
        if k.lower() == b"x-vertebra-sse-ping-interval":
            if ping_interval is None:
                with contextlib.suppress(ValueError, TypeError):
                    ping_interval = int(v.decode("latin-1"))
            continue
        headers.append((k, v))
    status_code = int(getattr(asgi_response, "status_code", 200))
    await send(
        {
            "type": "http.response.start",
            "status": status_code,
            "headers": headers,
        }
    )
    if ping_interval is not None:
        await send(
            {
                "type": "http.response.sse",
                "ping_interval_s": ping_interval,
                "more_body": True,
            }
        )
    iterator = getattr(asgi_response, "iterator", None)
    try:
        if isinstance(iterator, AsyncIterable | AsyncGenerator):
            async for chunk in iterator:
                raw = chunk if isinstance(chunk, bytes) else str(chunk).encode("utf-8")
                await send({"type": "http.response.body", "body": raw, "more_body": True})
        elif isinstance(iterator, Iterable | Generator):
            for chunk in iterator:
                raw = chunk if isinstance(chunk, bytes) else str(chunk).encode("utf-8")
                await send({"type": "http.response.body", "body": raw, "more_body": True})
    finally:
        aclose: Any = getattr(iterator, "aclose", None)
        if callable(aclose):
            with contextlib.suppress(Exception):
                close_res: Any = aclose()
                await close_res
        else:
            close_fn = getattr(iterator, "close", None)
            if callable(close_fn):
                with contextlib.suppress(Exception):
                    close_fn()
    await send({"type": "http.response.body", "body": b"", "more_body": False})
    background = getattr(asgi_response, "background", None)
    if background is not None and callable(background):
        bg_res = background()
        if inspect.isawaitable(bg_res):
            await bg_res
