"""Fused direct Litestar v2/v3 HTTPRouteHandler execution and ScopeState.body pre-seeding."""

import inspect
import threading
from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, ClassVar, cast

from vertebra.extensions.litestar._direct_plan import (
    compile_direct_signature_plan,
    execute_direct_signature_plan,
    resolve_request_body,
)
from vertebra.extensions.litestar._handlers import (
    has_lifecycle_hook,
    is_debug_or_pdb_enabled,
    iter_app_plugins,
    resolve_max_body_size,
    resolve_sync_to_thread,
)
from vertebra.extensions.litestar._responses import (
    can_pathsend_file_response,
    close_scope_upload_files,
    ensure_content_length_header,
    has_scope_upload_files,
    offload_sse_response,
)
from vertebra.extensions.litestar.offload import (
    _get_handler_guards,
    _get_handler_middleware,
    _get_handler_opt,
    _is_empty_sentinel,
    _supports_v2_layer_resolution,
)
from vertebra.extensions.litestar.router import RouterTable, extract_routes
from vertebra.extensions.web.fastpath_base import AsgiDirectRouteBase
from vertebra.server.offload import is_rust_offload_active
from vertebra.server.routing.compiled import (
    CompiledHandlerPlan,
    CompiledRouteBase,
    has_custom_exception_handlers,
    serialize_litestar_http_exception,
)
from vertebra.server.routing.direct import resolve_relative_path
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from litestar.response.base import ASGIResponse as ASGIResponse
    from litestar.utils.scope.state import ScopeState as ScopeState

    from vertebra.extensions.litestar.config import VertebraConfig

__all__ = (
    "CompiledRoute",
    "DirectRouteDispatcher",
    "compile_fastpath_routes",
    "dispatch_handler_direct",
    "preseed_scope_body",
)

_UNRESOLVED: Any = object()
_LITESTAR_TYPES_LOCK = threading.Lock()
_CACHED_ASGI_RESPONSE: type[Any] | None = None
_CACHED_SCOPE_STATE: type[Any] | None = None
_CACHED_LITESTAR_EMPTY: Any = _UNRESOLVED


class CompiledRoute(CompiledRouteBase, frozen=True, kw_only=True):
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
    injection_setup: Any = None
    is_litestar_v3: bool = False
    call_handler_takes_v3_args: bool = False
    has_exception_handlers: bool = False
    has_response_cache: bool = False
    max_body_size: int | None = None
    sync_to_thread: bool = False

    @property
    def is_bypass_eligible(self) -> bool:
        """Whether outer Litestar ASGI middleware and guard layers can be bypassed safely."""
        return (
            not self.has_guards
            and not self.has_middleware
            and not self.has_before_send
            and not self.has_exception_handlers
            and not self.has_response_cache
        )

    @property
    def can_dispatch_direct(self) -> bool:
        """Whether Litestar v2 or v3 direct handler invocation is available."""
        return self.request_class is not None and (
            self.handler_owns_call_handler
            or self.handler_owns_get_response
            or callable(getattr(self.route, "_get_response_for_request", None))
        )


class DirectRouteDispatcher(AsgiDirectRouteBase[RouterTable, CompiledRoute]):
    """Fast-path bypass router dispatching directly to compiled Litestar routes."""

    __slots__ = ("_direct_plans",)

    _direct_plans: dict[int, CompiledHandlerPlan]
    _router_table_cls: ClassVar[type[Any] | None] = RouterTable

    async def dispatch(
        self,
        scope: Any,
        receive: Any,
        send: Any,
        *,
        body: bytes | None = None,
    ) -> tuple[int, Sequence[tuple[bytes, bytes]], bytes | memoryview] | None:
        """Attempt to dispatch the request directly via the compiled fastpath routes."""
        if self._app is None:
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

        scope_type = scope.get("type", "http")
        if scope_type != "http":
            return None

        method = str(scope.get("method", "GET")).upper()
        path = resolve_relative_path(scope, self._mount_prefix)

        try:
            matched = table.match_with_params(method, path)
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
                return await execute_direct_signature_plan(
                    direct_plan,
                    scope=scope,
                    method=method,
                    path_params=path_params,
                    receive=receive,
                    body=body,
                    preseed_body=preseed_scope_body,
                )
            except Exception as exc:
                if is_debug_or_pdb_enabled(self._app):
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

        resolved_body = await resolve_request_body(
            scope,
            receive,
            body,
            method=method,
            max_body_size=compiled.max_body_size,
            preseed_body=preseed_scope_body,
        )

        try:
            return await dispatch_handler_direct(
                compiled,
                scope=scope,
                body=resolved_body,
                receive=receive,
                send=send,
            )
        except Exception as exc:
            if is_debug_or_pdb_enabled(self._app):
                raise
            http_exc_resp = serialize_litestar_http_exception(exc)
            if http_exc_resp is not None:
                return http_exc_resp
            raise

    def _after_bind_app(self) -> None:
        plans: dict[int, CompiledHandlerPlan] = {}
        if self._router_table is not None:
            for handler_id, entry in self._router_table.routes.items():
                compiled = self._compiled_routes.get(handler_id)
                if compiled is None or not compiled.is_bypass_eligible:
                    continue
                plan = compile_direct_signature_plan(entry, compiled)
                if plan is not None:
                    plans[handler_id] = plan
        self._direct_plans = plans

    @staticmethod
    def _extract_routes(app: Any) -> RouterTable:
        return extract_routes(app)

    @staticmethod
    def _compile_routes(router_table: RouterTable, app: Any) -> dict[int, CompiledRoute]:
        return _compile_routes_from_table(router_table, app)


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
    raw_method = scope.get("method", "GET")
    method = raw_method if isinstance(raw_method, str) and raw_method.isupper() else str(raw_method).upper()

    try:
        if compiled.has_injection_setup:
            create_di_ctx = getattr(compiled.route_handler, "_create_di_request_context", None)
            if callable(create_di_ctx):
                app_obj = scope.get("litestar_app") or scope.get("app")
                app_context = getattr(app_obj, "dependency_context", None) if app_obj is not None else None
                if app_context is None and getattr(app_obj, "dependency_registry", None) is not None:
                    msg = f"Cannot handle the request to {scope['path']!r}: the lifespan of the app is not running"
                    raise RuntimeError(msg)
                di_ctx: Any = create_di_ctx(app_context, scope)
                if hasattr(di_ctx, "__aenter__"):
                    async with di_ctx:
                        return await _invoke_compiled_handler(compiled, request, scope, receive, send, method)
                if hasattr(di_ctx, "__enter__"):
                    with di_ctx:
                        return await _invoke_compiled_handler(compiled, request, scope, receive, send, method)
        return await _invoke_compiled_handler(compiled, request, scope, receive, send, method)
    finally:
        if has_scope_upload_files(scope):
            await close_scope_upload_files(scope)


async def _call_v3_handler(
    compiled: CompiledRoute,
    handler: Any,
    request: Any,
    scope: Any,
) -> Any:
    setup = compiled.injection_setup
    if setup is None:
        setup = getattr(handler, "_injection_setup", None)
    validate = getattr(handler, "_validate_guard_request_parameters", None)
    if callable(validate):
        validate_res: Any = validate(request)
        seeds: dict[Any, Any] = await validate_res
    else:
        seeds = {}
    for key in getattr(setup, "connection_seed_keys", ()):
        seeds[key] = request
    needs_handler_ctx = setup is not None and (
        getattr(setup, "fn_has_dependencies_to_resolve", False) or getattr(setup, "guards_take_dependencies", False)
    )
    run_authorize = compiled.has_guards and not getattr(handler, "guards", None)
    try:
        if needs_handler_ctx:
            async with handler._create_di_handler_context(request, seeds) as handler_context:
                if run_authorize:
                    await handler.authorize_connection(request)
                return await handler._call_handler_function(request, seeds, handler_context)
        if run_authorize:
            await handler.authorize_connection(request)
        return await handler._call_handler_function(request, seeds, None)
    finally:
        state = scope.get("state")
        scope_state = state.get("_ls_connection_state") if state is not None and hasattr(state, "get") else None
        if scope_state is not None and hasattr(scope_state, "handler_dependency_context"):
            scope_state.handler_dependency_context = _get_litestar_empty()


async def _invoke_compiled_handler(
    compiled: CompiledRoute,
    request: Any,
    scope: Any,
    receive: Any,
    send: Any,
    method: str,
) -> tuple[int, list[tuple[bytes, bytes]], bytes] | None:
    handler = compiled.route_handler
    if compiled.handler_owns_call_handler and compiled.call_handler_takes_v3_args:
        asgi_response = await _call_v3_handler(compiled, handler, request, scope)
    else:
        if compiled.has_guards:
            await handler.authorize_connection(request)
        if compiled.handler_owns_call_handler:
            asgi_response = await handler._call_handler_function(request=request)
        elif compiled.handler_owns_get_response:
            asgi_response = await handler._get_response_for_request(request=request)
        else:
            asgi_response = await compiled.route._get_response_for_request(
                scope=scope,
                request=request,
                route_handler=handler,
                parameter_model=compiled.kwargs_model,
            )

    result: tuple[int, list[tuple[bytes, bytes]], bytes] | None = None
    resp_cls_name = type(asgi_response).__name__

    if type(asgi_response) is _get_asgi_response_cls() or resp_cls_name == "ASGIResponse":
        encoded_headers = list(asgi_response.encode_headers())
        raw_body = asgi_response.body if isinstance(asgi_response.body, bytes) else bytes(asgi_response.body)
        if method == "HEAD":
            encoded_headers = ensure_content_length_header(encoded_headers, len(raw_body))
            raw_body = b""
        background = getattr(asgi_response, "background", None)
        if background is not None and callable(background):
            bg_res = background()
            if inspect.isawaitable(bg_res):
                await bg_res
        result = (int(asgi_response.status_code), encoded_headers, raw_body)
    elif resp_cls_name == "ASGIFileResponse" and can_pathsend_file_response(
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
        await offload_sse_response(asgi_response, send)
    else:
        await asgi_response(scope, receive, send)

    if compiled.after_response is not None:
        after_res = compiled.after_response(request)
        if inspect.isawaitable(after_res):
            await after_res

    return result


def _get_asgi_response_cls() -> type[Any]:
    global _CACHED_ASGI_RESPONSE
    cached = _CACHED_ASGI_RESPONSE
    if cached is not None:
        return cached
    with _LITESTAR_TYPES_LOCK:
        cached = _CACHED_ASGI_RESPONSE
        if cached is not None:
            return cached
        resp_mod = ensure_module("litestar.response.base", package="litestar")
        resolved: type[Any] = resp_mod.ASGIResponse
        _CACHED_ASGI_RESPONSE = resolved
        globals()["ASGIResponse"] = resolved
        return resolved


def _get_scope_state_cls() -> type[Any]:
    global _CACHED_SCOPE_STATE
    cached = _CACHED_SCOPE_STATE
    if cached is not None:
        return cached
    with _LITESTAR_TYPES_LOCK:
        cached = _CACHED_SCOPE_STATE
        if cached is not None:
            return cached
        state_mod = ensure_module("litestar.utils.scope.state", package="litestar")
        resolved: type[Any] = state_mod.ScopeState
        _CACHED_SCOPE_STATE = resolved
        globals()["ScopeState"] = resolved
        return resolved


def _get_litestar_empty() -> Any:
    global _CACHED_LITESTAR_EMPTY
    cached = _CACHED_LITESTAR_EMPTY
    if cached is not _UNRESOLVED:
        return cached
    with _LITESTAR_TYPES_LOCK:
        cached = _CACHED_LITESTAR_EMPTY
        if cached is not _UNRESOLVED:
            return cached
        types_mod = ensure_module("litestar.types", package="litestar")
        resolved: Any = types_mod.Empty
        _CACHED_LITESTAR_EMPTY = resolved
        return resolved


def _call_handler_accepts_v3_args(handler: Any) -> bool:
    call_fn = getattr(handler, "_call_handler_function", None)
    if not callable(call_fn):
        return False
    try:
        params = inspect.signature(call_fn).parameters
    except (TypeError, ValueError):
        return False
    return "handler_context" in params or len(params) >= 3


def _compile_routes_from_table(
    router_table: RouterTable,
    app: Any,
) -> dict[int, CompiledRoute]:
    rust_offload = is_rust_offload_active()
    app_state = getattr(app, "state", None) if app is not None else None
    vtb_cfg = (
        cast("VertebraConfig | None", app_state.get("vertebra_config", None))
        if (app_state is not None and hasattr(app_state, "get"))
        else None
    )
    cors_offloaded = rust_offload and (vtb_cfg is None or vtb_cfg.offload_cors)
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
    app_plugins = iter_app_plugins(app) if app is not None else ()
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
            has_lifecycle_hook(handler, app, "before_request", "resolve_before_request")
            or has_lifecycle_hook(handler, app, "after_request", "resolve_after_request")
            or has_lifecycle_hook(handler, app, "after_exception", "resolve_after_exception")
        )
        request_class = _get_handler_request_class(handler, app)
        after_response = _get_handler_after_response(handler)
        exception_handlers = _get_handler_exception_handlers(handler)
        has_custom_exc = has_app_custom_exc or has_custom_exception_handlers(exception_handlers, ("litestar.",))
        has_cache = bool(getattr(handler, "cache", False))
        handler_owns_get_response = callable(getattr(handler, "_get_response_for_request", None))
        handler_owns_call_handler = callable(getattr(handler, "_call_handler_function", None))
        call_handler_takes_v3_args = _call_handler_accepts_v3_args(handler) if handler_owns_call_handler else False
        injection_setup = entry.injection_setup
        if injection_setup is None:
            injection_setup = getattr(handler, "_injection_setup", None)
        has_injection_setup = (
            bool(getattr(injection_setup, "needs_request_context", True)) if injection_setup is not None else False
        )
        is_litestar_v3 = injection_setup is not None or call_handler_takes_v3_args
        max_body_size = resolve_max_body_size(handler, app)
        sync_to_thread = resolve_sync_to_thread(handler)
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
            injection_setup=injection_setup,
            is_litestar_v3=is_litestar_v3,
            call_handler_takes_v3_args=call_handler_takes_v3_args,
            has_exception_handlers=has_custom_exc,
            has_response_cache=has_cache,
            max_body_size=max_body_size,
            sync_to_thread=sync_to_thread,
        )
    return compiled


def _get_handler_exception_handlers(handler: Any) -> dict[Any, Any]:
    if _supports_v2_layer_resolution(handler):
        resolve_fn = getattr(handler, "resolve_exception_handlers", None)
        if callable(resolve_fn):
            return dict(cast("Mapping[Any, Any]", resolve_fn()))
    raw = getattr(handler, "exception_handlers", None)
    if _is_empty_sentinel(raw) or not isinstance(raw, dict):
        return {}
    return dict(raw)


def _get_handler_request_class(handler: Any, app: Any) -> Any:
    raw = getattr(handler, "request_class", None)
    if not _is_empty_sentinel(raw):
        return raw
    if _supports_v2_layer_resolution(handler):
        resolve_fn = getattr(handler, "resolve_request_class", None)
        if callable(resolve_fn):
            return resolve_fn()
    return getattr(app, "request_class", None)


def _get_handler_after_response(handler: Any) -> Any:
    raw = getattr(handler, "after_response", None)
    if not _is_empty_sentinel(raw):
        return raw
    if _supports_v2_layer_resolution(handler):
        resolve_fn = getattr(handler, "resolve_after_response", None)
        if callable(resolve_fn):
            return resolve_fn()
    return None


def __getattr__(name: str) -> Any:
    """Lazily resolve Litestar ``ASGIResponse`` and ``ScopeState`` on first access."""
    if name == "ASGIResponse":
        return _get_asgi_response_cls()
    if name == "ScopeState":
        return _get_scope_state_cls()
    msg = f"module {__name__!r} has no attribute {name!r}"
    raise AttributeError(msg)
