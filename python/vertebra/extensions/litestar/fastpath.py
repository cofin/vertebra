"""Fused direct Litestar v2/v3 HTTPRouteHandler execution and ScopeState.body pre-seeding."""

import asyncio
import contextvars
import enum
import functools
import inspect
import threading
import types
from collections.abc import Callable, Mapping, Sequence
from typing import (
    TYPE_CHECKING,
    Annotated,
    Any,
    ClassVar,
    TypeAliasType,
    Union,
    cast,
    get_args,
    get_origin,
    get_type_hints,
)
from urllib.parse import parse_qsl

import msgspec

from vertebra.extensions.litestar._compat import (
    call_handler_accepts_v3_args,
    clear_handler_dependency_context,
    get_scope_state_cls,
    is_empty_sentinel,
    supports_v2_layer_resolution,
)
from vertebra.extensions.litestar._handlers import (
    handler_has_custom_response_metadata,
    handler_has_dependencies_or_dto,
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
    serialize_litestar_response,
)
from vertebra.extensions.litestar.offload import (
    get_handler_guards,
    get_handler_middleware,
    get_handler_opt,
)
from vertebra.extensions.litestar.router import (
    RouterTable,
    contains_unresolved_typevar,
    extract_routes,
    resolve_controller_typevar_map,
    resolve_handler_callable_and_controller,
    substitute_controller_type_params,
)
from vertebra.extensions.web.fastpath_base import AsgiDirectRouteBase
from vertebra.server.offload import is_rust_offload_active
from vertebra.server.routing.compiled import (
    UNSET_DEFAULT,
    CompiledHandlerPlan,
    CompiledRouteBase,
    QueryParamSpec,
    has_custom_exception_handlers,
    resolve_scalar_query_converter,
    serialize_litestar_http_exception,
)
from vertebra.server.routing.direct import (
    PayloadTooLargeError,
    extract_scope_body_fast,
    resolve_relative_path,
    serialize_fastpath_special_result,
)
from vertebra.typing import Empty, MissingDependencyError
from vertebra.utils.concurrency import run_sync
from vertebra.utils.module_loader import ensure_module, import_optional
from vertebra.utils.serializers import decode_json, encode_json_bytes, get_default_json_serializer
from vertebra.utils.serializers.pydantic import (
    get_pydantic_serializer,
    get_pydantic_type_adapter,
    get_pydantic_validator,
    is_pydantic_schema_type,
)
from vertebra.utils.type_guards import is_coroutine_callable, unwrap_type_alias

if TYPE_CHECKING:
    from litestar.response.base import ASGIResponse as ASGIResponse
    from litestar.utils.scope.state import ScopeState as ScopeState

    from vertebra.extensions.litestar.config import VertebraConfig
    from vertebra.extensions.litestar.router import ExtractedRoute

__all__ = (
    "CompiledRoute",
    "DirectRouteDispatcher",
    "compile_direct_signature_plan",
    "compile_fastpath_routes",
    "dispatch_handler_direct",
    "execute_direct_signature_plan",
    "preseed_scope_body",
    "resolve_request_body",
)

_UNRESOLVED: Any = object()
_LITESTAR_TYPES_LOCK = threading.Lock()
_CACHED_ASGI_RESPONSE: type[Any] | None = None
_CACHED_SCOPE_STATE: type[Any] | None = None
_RESERVED_CONNECTION_KWARGS: frozenset[str] = frozenset(
    {"request", "socket", "scope", "state", "headers", "cookies", "query", "body"}
)
_CUSTOM_RESPONSE_RETURN_NAMES: frozenset[str] = frozenset(
    {"Response", "Redirect", "File", "Stream", "Template", "ServerSentEvent", "ASGIResponse"}
)
_PLAIN_JSON_TYPES: frozenset[type[Any]] = frozenset({dict, list, int, float, bool})
_CACHED_GET_ASYNCIO_EXECUTOR: Any = _UNRESOLVED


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

        raw_method = scope.get("method", "GET")
        method = raw_method if isinstance(raw_method, str) and raw_method.isupper() else str(raw_method).upper()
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
                    send=send,
                    compiled=compiled,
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
    scope_state_cls = _get_scope_state_cls()
    if scope_state_cls is None:
        if import_optional("litestar") is None:
            raise MissingDependencyError("litestar")
        return None
    connection_state = scope_state_cls.from_scope(scope)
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
    if preseed_scope_body(scope, body) is None:
        return None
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
        clear_handler_dependency_context(scope)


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
    elif resp_cls_name in ("ASGIStreamingSSEResponse", "ASGIStreamingResponse"):
        raw_headers: list[tuple[bytes, bytes]] | None = None
        is_sse_offload = hasattr(asgi_response, "_ping_interval") or (
            type(getattr(asgi_response, "iterator", None)).__name__ == "_ServerSentEventIterator"
        )
        if not is_sse_offload:
            sse_raw_headers: list[tuple[bytes, bytes]] = asgi_response.encode_headers()
            raw_headers = sse_raw_headers
            is_sse_offload = any(k.lower() == b"x-vertebra-sse-ping-interval" for k, _ in sse_raw_headers)
        if is_sse_offload:
            await offload_sse_response(asgi_response, send, raw_headers=raw_headers)
        else:
            await asgi_response(scope, receive, send)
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


def _get_scope_state_cls() -> type[Any] | None:
    if _CACHED_SCOPE_STATE is not None:
        return _CACHED_SCOPE_STATE
    resolved = get_scope_state_cls()
    if resolved is not None:
        globals()["ScopeState"] = resolved
    return resolved


def _call_handler_accepts_v3_args(handler: Any) -> bool:
    return call_handler_accepts_v3_args(handler)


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
    app_has_csrf = not is_empty_sentinel(getattr(app, "csrf_config", None)) if app is not None else False
    app_has_allowed_hosts = (
        not is_empty_sentinel(getattr(app, "allowed_hosts", None)) and bool(getattr(app, "allowed_hosts", None))
        if app is not None
        else False
    )
    app_has_py_compression = (
        not is_empty_sentinel(getattr(app, "compression_config", None)) if app is not None else False
    )
    app_has_py_cors = (
        (not cors_offloaded) and not is_empty_sentinel(getattr(app, "cors_config", None)) if app is not None else False
    )
    app_guards = getattr(app, "guards", None) if app is not None else None
    has_app_guards = bool(app_guards) and not is_empty_sentinel(app_guards)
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
        guards = get_handler_guards(handler)
        handler_has_guards = bool(guards) or has_app_guards
        if has_security_plugin:
            handler_opt = get_handler_opt(handler)
            is_exempt = bool(handler_opt.get("exclude_from_auth")) or getattr(
                handler_opt.get("auth"), "is_public", False
            )
            if not is_exempt:
                handler_has_guards = True
        middleware = get_handler_middleware(handler)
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
    if supports_v2_layer_resolution(handler):
        resolve_fn = getattr(handler, "resolve_exception_handlers", None)
        if callable(resolve_fn):
            return dict(cast("Mapping[Any, Any]", resolve_fn()))
    raw = getattr(handler, "exception_handlers", None)
    if is_empty_sentinel(raw) or not isinstance(raw, dict):
        return {}
    return dict(raw)


def _get_handler_request_class(handler: Any, app: Any) -> Any:
    raw = getattr(handler, "request_class", None)
    if not is_empty_sentinel(raw):
        return raw
    if supports_v2_layer_resolution(handler):
        resolve_fn = getattr(handler, "resolve_request_class", None)
        if callable(resolve_fn):
            return resolve_fn()
    return getattr(app, "request_class", None)


def _get_handler_after_response(handler: Any) -> Any:
    raw = getattr(handler, "after_response", None)
    if not is_empty_sentinel(raw):
        return raw
    if supports_v2_layer_resolution(handler):
        resolve_fn = getattr(handler, "resolve_after_response", None)
        if callable(resolve_fn):
            return resolve_fn()
    return None


def _classify_direct_signature_params(
    sig: inspect.Signature,
    hints: dict[str, Any],
    entry: "ExtractedRoute",
    typevar_map: dict[Any, Any],
    controller_cls: type[Any] | None,
    *,
    is_v3: bool,
) -> tuple[list[str], list[QueryParamSpec], str | None, Any] | None:
    path_param_names: list[str] = []
    query_specs: list[QueryParamSpec] = []
    body_param: str | None = None
    body_type: Any = Any

    for index, param in enumerate(sig.parameters.values()):
        if (
            index == 0
            and param.name == "self"
            and controller_cls is not None
            and param.kind in {inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD}
        ):
            continue
        if param.kind in {inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD}:
            return None
        if param.name in _RESERVED_CONNECTION_KWARGS:
            return None
        raw_ann = hints.get(param.name, param.annotation)
        if typevar_map:
            raw_ann = substitute_controller_type_params(raw_ann, typevar_map)
        if contains_unresolved_typevar(raw_ann) or _is_disqualified_direct_annotation(raw_ann):
            return None

        if param.name in entry.param_types:
            ok, _ = _unwrap_direct_param_annotation(raw_ann, "PathParameter", require_marker=is_v3)
            if not ok:
                return None
            path_param_names.append(param.name)
            continue

        if not is_v3 and param.name == "data":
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
            if contains_unresolved_typevar(body_type):
                return None
            continue

        is_json_body, json_inner = _extract_json_body_annotation(raw_ann)
        if is_json_body:
            if body_param is not None:
                return None
            body_param = param.name
            body_type = Any if json_inner is inspect.Parameter.empty else json_inner
            if contains_unresolved_typevar(body_type):
                return None
            continue

        ok, ann = _unwrap_direct_param_annotation(raw_ann, "QueryParameter", require_marker=is_v3)
        if not ok:
            return None
        converter = resolve_scalar_query_converter(ann)
        if converter is None:
            return None
        default_val = UNSET_DEFAULT if param.default is inspect.Parameter.empty else param.default
        query_specs.append(QueryParamSpec(name=param.name, converter=converter, default=default_val))

    return path_param_names, query_specs, body_param, body_type


def _resolve_route_status_and_media(handler: Any, entry: "ExtractedRoute", ret_hint: Any) -> tuple[int, str]:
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

    return status_code, media_type


def compile_direct_signature_plan(
    entry: "ExtractedRoute",
    compiled: "CompiledRoute",
) -> CompiledHandlerPlan | None:
    """Compile a zero-Request direct invocation plan when the route signature is eligible."""
    handler = compiled.route_handler
    raw_plugin_configs = getattr(handler, "plugin_configs", None)
    has_plugin_configs = not is_empty_sentinel(raw_plugin_configs) and bool(raw_plugin_configs)
    if (
        compiled.after_response is not None
        or has_plugin_configs
        or handler_has_dependencies_or_dto(handler)
        or handler_has_custom_response_metadata(handler)
    ):
        return None

    fn, hint_fn, controller_cls = resolve_handler_callable_and_controller(handler)
    if fn is None or hint_fn is None or not callable(fn):
        return None

    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return None

    if fn is not hint_fn and any(
        p.kind in {inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD} for p in sig.parameters.values()
    ):
        try:
            sig = inspect.signature(hint_fn)
        except (TypeError, ValueError):
            return None

    localns = _collect_type_param_localns(controller_cls, hint_fn)
    try:
        hints = get_type_hints(hint_fn, localns=localns or None, include_extras=True)
    except (NameError, TypeError, AttributeError, ValueError, SyntaxError):
        hints = {}

    typevar_map = resolve_controller_typevar_map(controller_cls, method=hint_fn) if controller_cls is not None else {}

    ret_hint = hints.get("return", sig.return_annotation)
    if typevar_map:
        ret_hint = substitute_controller_type_params(ret_hint, typevar_map)
    if contains_unresolved_typevar(ret_hint):
        return None
    if _is_custom_response_return_hint(ret_hint):
        return None

    is_v3 = compiled.is_litestar_v3 or getattr(handler, "_injection_setup", None) is not None
    classified = _classify_direct_signature_params(sig, hints, entry, typevar_map, controller_cls, is_v3=is_v3)
    if classified is None:
        return None
    path_param_names, query_specs, body_param, body_type = classified
    status_code, media_type = _resolve_route_status_and_media(handler, entry, ret_hint)

    media_bytes = media_type.encode("latin-1")
    body_decoder = _build_body_decoder(body_type) if body_param is not None else None
    response_encoder = _build_response_encoder(ret_hint)
    plain_struct_return_type = _resolve_plain_struct_return_type(ret_hint)
    return _LitestarCompiledHandlerPlan(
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
        response_encoder=response_encoder,
        plain_struct_return_type=plain_struct_return_type,
    )


async def resolve_request_body(
    scope: Any,
    receive: Any,
    body: bytes | None,
    *,
    method: str = "POST",
    max_body_size: int | None = None,
    preseed_body: Callable[[Any, bytes], Any] | None = None,
) -> bytes:
    """Resolve and validate request body bytes, pre-seeding ScopeState when drained from receive."""
    if body is not None:
        if max_body_size is not None and len(body) > max_body_size:
            raise PayloadTooLargeError(max_body_size)
        return body
    state_obj = scope.get("state")
    if state_obj is not None and hasattr(state_obj, "get"):
        conn_state = state_obj.get("_ls_connection_state")
        preseeded: Any = getattr(conn_state, "body", Empty) if conn_state is not None else Empty
        if isinstance(preseeded, bytes):
            if max_body_size is not None and len(preseeded) > max_body_size:
                raise PayloadTooLargeError(max_body_size)
            return preseeded
        if isinstance(preseeded, bytearray | memoryview):
            if max_body_size is not None and len(preseeded) > max_body_size:
                raise PayloadTooLargeError(max_body_size)
            return bytes(preseeded)
    resolved = await extract_scope_body_fast(scope, receive, body, method=method, max_body_size=max_body_size)
    if preseed_body is not None:
        preseed_body(scope, resolved)
    return resolved


async def execute_direct_signature_plan(
    plan: CompiledHandlerPlan,
    *,
    scope: Any,
    method: str = "GET",
    path_params: dict[str, Any],
    receive: Any,
    body: bytes | None,
    preseed_body: Callable[[Any, bytes], Any] | None = None,
    send: Any = None,
    compiled: CompiledRoute | None = None,
) -> tuple[int, Sequence[tuple[bytes, bytes]], bytes | memoryview] | None:
    """Execute a compiled direct signature plan and encode the response tuple."""
    kwargs: dict[str, Any] = {}
    for name in plan.path_param_names:
        if name not in path_params:
            return None
        kwargs[name] = path_params[name]

    if plan.query_params:
        raw_qs = scope.get("query_string", b"")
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
        raw_body = await resolve_request_body(
            scope,
            receive,
            body,
            method=method,
            max_body_size=plan.max_body_size,
            preseed_body=preseed_body,
        )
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
        out = await _run_litestar_sync(plan.fn, kwargs)
    else:
        out = plan.fn(**kwargs)
        if inspect.isawaitable(out):
            out = await out

    if out is None:
        return (plan.status_code, (), b"")
    out_type = type(out)
    if isinstance(plan, _LitestarCompiledHandlerPlan):
        response_encoder = plan.response_encoder
        plain_struct_type = plan.plain_struct_return_type
    else:
        response_encoder = None
        plain_struct_type = None
    if plan.status_code != 204 and (
        out_type in _PLAIN_JSON_TYPES
        or out_type is plain_struct_type
        or (isinstance(out, msgspec.Struct) and not hasattr(out_type, "to_fastpath_tuple"))
    ):
        out_headers: Sequence[tuple[bytes, bytes]] = plan.json_headers
        out_body: bytes | memoryview = response_encoder(out) if response_encoder is not None else encode_json_bytes(out)
        if method == "HEAD":
            return (plan.status_code, ensure_content_length_header(list(out_headers), len(out_body)), b"")
        return (plan.status_code, out_headers, out_body)
    special = serialize_fastpath_special_result(out, default_status=plan.status_code)
    if special is not None:
        if method == "HEAD":
            s_code, s_headers, s_body = special
            return (s_code, ensure_content_length_header(list(s_headers), len(s_body)), b"")
        return special
    if out_type.__module__.startswith("litestar.response"):
        return await _handle_litestar_response_result(
            out,
            default_status=plan.status_code,
            scope=scope,
            method=method,
            path_params=path_params,
            receive=receive,
            send=send,
            compiled=compiled,
        )
    if plan.status_code == 204:
        return (204, (), b"")
    if isinstance(out, bytes):
        out_headers = plan.raw_bytes_headers
        out_body = out
    elif isinstance(out, bytearray | memoryview):
        out_headers = plan.raw_bytes_headers
        out_body = bytes(out)
    elif isinstance(out, str) and plan.media_type.startswith("text/"):
        out_headers = plan.text_headers
        out_body = out.encode("utf-8")
    else:
        out_headers = plan.json_headers
        out_body = response_encoder(out) if response_encoder is not None else encode_json_bytes(out)
    if method == "HEAD":
        return (plan.status_code, ensure_content_length_header(list(out_headers), len(out_body)), b"")
    return (plan.status_code, out_headers, out_body)


class _LitestarCompiledHandlerPlan(CompiledHandlerPlan, frozen=True):
    """Litestar-specific direct handler execution plan with optional precompiled response encoder."""

    response_encoder: Callable[[Any], bytes] | None = None
    plain_struct_return_type: type[msgspec.Struct] | None = None


class _PydanticBodyDecoder:
    """Thin callable-slot wrapper matching ``msgspec.json.Decoder.decode`` for Pydantic types."""

    __slots__ = ("decode",)

    def __init__(self, validate_json: Callable[[Any], Any]) -> None:
        self.decode = validate_json


async def _handle_litestar_response_result(
    out: Any,
    *,
    default_status: int,
    scope: Any,
    method: str,
    path_params: dict[str, Any],
    receive: Any,
    send: Any,
    compiled: CompiledRoute | None,
) -> tuple[int, list[tuple[bytes, bytes]], bytes] | None:
    """Serialize a Litestar response directly or emit it on ``send`` to prevent double handler execution."""
    litestar_resp = serialize_litestar_response(out, default_status=default_status)
    if litestar_resp is not None:
        if method == "HEAD":
            r_code, r_headers, r_body = litestar_resp
            return (r_code, ensure_content_length_header(r_headers, len(r_body)), b"")
        return litestar_resp
    if not callable(send):
        return None
    app_obj = scope.get("litestar_app") or scope.get("app")
    if app_obj is None and compiled is not None:
        layers = getattr(compiled.route_handler, "ownership_layers", ()) or ()
        if layers and type(layers[0]).__name__ == "Litestar":
            app_obj = layers[0]
    if app_obj is not None:
        scope["app"] = app_obj
        scope["litestar_app"] = app_obj
    scope["path_params"] = path_params
    if compiled is not None:
        scope["route_handler"] = compiled.route_handler
        scope["path_template"] = compiled.path_template
    to_asgi = getattr(out, "to_asgi_response", None)
    if callable(to_asgi):
        req_cls = compiled.request_class if compiled is not None and compiled.request_class is not None else None
        if req_cls is None:
            conn_mod = import_optional("litestar.connection")
            req_cls = getattr(conn_mod, "Request", None) if conn_mod is not None else None
        request = req_cls(scope=scope, receive=receive, send=send) if req_cls is not None else scope
        if req_cls is not None:
            scope["connection"] = request
        resp_kwargs: dict[str, Any] = {
            "status_code": getattr(out, "status_code", None) or default_status,
            "is_head_response": method == "HEAD",
        }
        try:
            params: Mapping[str, inspect.Parameter] = inspect.signature(to_asgi).parameters
        except (TypeError, ValueError):
            params = {}
        if "app" in params:
            asgi_resp = to_asgi(app=None, request=request, **resp_kwargs)
        else:
            asgi_resp = to_asgi(request=request, **resp_kwargs)
        asgi_call = cast("Callable[..., Any]", asgi_resp)
        await asgi_call(scope, receive, send)
        return None
    if callable(out):
        out_call = cast("Callable[..., Any]", out)
        await out_call(scope, receive, send)
        return None
    return None


def _is_custom_response_return_hint(annotation: Any, _seen: set[int] | None = None) -> bool:
    """Return True when ``annotation`` names, wraps, unions, or subclasses a Litestar response type."""
    if (
        annotation is None
        or annotation is Any
        or annotation is inspect.Parameter.empty
        or annotation is inspect.Signature.empty
    ):
        return False
    seen = _seen if _seen is not None else set()
    obj_id = id(annotation)
    if obj_id in seen:
        return False
    seen.add(obj_id)
    if isinstance(annotation, TypeAliasType):
        unwrapped = unwrap_type_alias(annotation)
        if unwrapped is not annotation:
            return _is_custom_response_return_hint(unwrapped, seen)
        return False
    origin = get_origin(annotation)
    if origin is Annotated:
        args = get_args(annotation)
        return bool(args) and _is_custom_response_return_hint(args[0], seen)
    if origin in (Union, types.UnionType):
        return any(_is_custom_response_return_hint(arg, seen) for arg in get_args(annotation))
    target = origin if origin is not None else annotation
    if getattr(target, "__name__", "") in _CUSTOM_RESPONSE_RETURN_NAMES:
        return True
    if isinstance(target, type):
        return any(
            base.__name__ in _CUSTOM_RESPONSE_RETURN_NAMES and base.__module__.startswith("litestar.response")
            for base in target.__mro__
        )
    return False


def _resolve_plain_struct_return_type(ret_hint: Any) -> type[msgspec.Struct] | None:
    """Return ``ret_hint`` when it is a concrete ``msgspec.Struct`` without ``to_fastpath_tuple``."""
    target = ret_hint
    while True:
        origin = get_origin(target)
        if origin is Annotated:
            args = get_args(target)
            if not args:
                return None
            target = args[0]
            continue
        if origin in (Union, types.UnionType):
            non_none = [arg for arg in get_args(target) if arg is not type(None)]
            if len(non_none) != 1:
                return None
            target = non_none[0]
            continue
        if origin is not None:
            return None
        break
    if isinstance(target, type) and issubclass(target, msgspec.Struct) and not hasattr(target, "to_fastpath_tuple"):
        return target
    return None


def _is_raw_body_type(ann: Any) -> bool:
    return getattr(ann, "__name__", None) == "RawBody" and getattr(ann, "__supertype__", None) is bytes


def _is_disqualified_direct_annotation(ann: Any) -> bool:
    """Return True for ``RawBody`` or ``Annotated`` metadata containing ``SkipValidationMarker``."""
    if _is_raw_body_type(ann):
        return True
    if get_origin(ann) is Annotated:
        args = get_args(ann)
        if not args:
            return False
        if any(type(meta).__name__ == "SkipValidationMarker" for meta in args[1:]):
            return True
        return _is_disqualified_direct_annotation(args[0])
    return False


def _extract_json_body_annotation(ann: Any) -> tuple[bool, Any]:
    """Detect Litestar ``JSONBody[T]``, ``RequestBody[T]``, or default JSON ``BodyKwarg`` annotations."""
    if get_origin(ann) is Annotated:
        args = get_args(ann)
        if len(args) == 2:
            meta = args[1]
            meta_cls = type(meta)
            meta_name = meta_cls.__name__
            if meta_name == "JSONBody":
                return True, args[0]
            if meta_name == "BodyKwarg":
                raw_media = getattr(meta, "media_type", None)
                media_str = str(raw_media.value) if isinstance(raw_media, enum.Enum) else str(raw_media or "")
                if media_str != "application/json":
                    return False, None
                try:
                    if bool(meta == meta_cls() or meta == meta_cls(media_type=raw_media)):
                        return True, args[0]
                except (TypeError, ValueError, AttributeError):
                    return False, None
    origin = get_origin(ann)
    if origin is not None and getattr(origin, "__name__", "") == "JSONBody":
        args = get_args(ann)
        if len(args) == 1:
            return True, args[0]
    return False, None


def _collect_type_param_localns(controller_cls: type[Any] | None, hint_fn: Callable[..., Any]) -> dict[str, Any]:
    localns: dict[str, Any] = {}
    if controller_cls is not None:
        for base in reversed(controller_cls.__mro__):
            for tp in getattr(base, "__type_params__", ()):
                tp_name = getattr(tp, "__name__", None)
                if isinstance(tp_name, str):
                    localns[tp_name] = tp
    for tp in getattr(hint_fn, "__type_params__", ()):
        tp_name = getattr(tp, "__name__", None)
        if isinstance(tp_name, str):
            localns[tp_name] = tp
    return localns


def _build_response_encoder(ret_hint: Any) -> Callable[[Any], bytes] | None:
    """Compile a cached Pydantic serializer or TypeAdapter JSON encoder for ``ret_hint``."""
    if ret_hint is Any or ret_hint is inspect.Parameter.empty or ret_hint is inspect.Signature.empty:
        return None
    if not is_pydantic_schema_type(ret_hint):
        return None
    if isinstance(ret_hint, type):
        serializer = get_pydantic_serializer(ret_hint)
        if serializer is not None:
            to_json = getattr(serializer, "to_json", None)
            if callable(to_json):
                return cast("Callable[[Any], bytes]", to_json)
    try:
        return cast("Callable[[Any], bytes]", get_pydantic_type_adapter(ret_hint).dump_json)
    except (TypeError, ValueError, RuntimeError, AttributeError):
        return None


def _build_body_decoder(body_type: Any) -> Any:
    """Compile a cached typed ``msgspec.json.Decoder`` or Pydantic validator wrapper for ``body_type``."""
    if body_type is Any or body_type is inspect.Parameter.empty:
        return None
    if is_pydantic_schema_type(body_type):
        validator = get_pydantic_validator(body_type)
        if validator is not None:
            validate_json = getattr(validator, "validate_json", None)
            if callable(validate_json):
                return _PydanticBodyDecoder(validate_json)
        return _PydanticBodyDecoder(get_pydantic_type_adapter(body_type).validate_json)
    try:
        decode_fn = get_default_json_serializer().get_decoder(body_type)
    except (TypeError, ValueError):
        return None
    owner = getattr(decode_fn, "__self__", None)
    return owner if owner is not None and callable(getattr(owner, "decode", None)) else _PydanticBodyDecoder(decode_fn)


def _unwrap_direct_param_annotation(
    ann: Any,
    expected_marker_cls: str,
    *,
    require_marker: bool = False,
) -> tuple[bool, Any]:
    if get_origin(ann) is not Annotated:
        return (not require_marker), ann
    args = get_args(ann)
    if len(args) != 2:
        return False, None
    meta = args[1]
    meta_cls = type(meta)
    if meta_cls.__name__ != expected_marker_cls:
        return False, None
    try:
        is_default = bool(meta == meta_cls())
    except (TypeError, ValueError, AttributeError):
        return False, None
    if not is_default:
        return False, None
    return True, args[0]


def _resolve_litestar_get_executor() -> Callable[[], Any] | None:
    """Resolve and cache ``litestar.concurrency.get_asyncio_executor`` once."""
    global _CACHED_GET_ASYNCIO_EXECUTOR
    cached = _CACHED_GET_ASYNCIO_EXECUTOR
    if cached is not _UNRESOLVED:
        return cast("Callable[[], Any] | None", cached)
    conc_mod = import_optional("litestar.concurrency")
    get_executor = getattr(conc_mod, "get_asyncio_executor", None) if conc_mod is not None else None
    resolved = cast("Callable[[], Any] | None", get_executor if callable(get_executor) else None)
    _CACHED_GET_ASYNCIO_EXECUTOR = resolved
    return resolved


async def _run_litestar_sync(fn: Callable[..., Any], kwargs: dict[str, Any]) -> Any:
    """Execute a sync Litestar handler honoring ``litestar.concurrency.get_asyncio_executor()``."""
    get_executor = _resolve_litestar_get_executor()
    executor = get_executor() if get_executor is not None else None
    bound = functools.partial(fn, **kwargs) if kwargs else fn
    if executor is not None:
        ctx = contextvars.copy_context()
        return await asyncio.get_running_loop().run_in_executor(
            executor,
            functools.partial(ctx.run, bound),
        )
    return await run_sync(bound)


def __getattr__(name: str) -> Any:
    """Lazily resolve Litestar ``ASGIResponse`` and ``ScopeState`` on first access."""
    if name == "ASGIResponse":
        return _get_asgi_response_cls()
    if name == "ScopeState":
        resolved = _get_scope_state_cls()
        if resolved is None:
            if import_optional("litestar") is None:
                raise MissingDependencyError("litestar")
            msg = "ScopeState is unavailable for the installed Litestar version"
            raise AttributeError(msg)
        return resolved
    msg = f"module {__name__!r} has no attribute {name!r}"
    raise AttributeError(msg)
