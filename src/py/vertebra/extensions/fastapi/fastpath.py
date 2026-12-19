"""Fused direct FastAPI APIRoute execution, CompiledDependantPlan solver, and zero-copy DTO bridge."""

import contextlib
import inspect
from collections.abc import Awaitable, Callable
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, ClassVar, Self, cast
from urllib.parse import parse_qsl

import msgspec

from vertebra.extensions.fastapi.dependencies import (
    CompiledDependantPlan,
    CookieParamSpec,
    HeaderParamSpec,
    ListQueryParamSpec,
    RequestParamValidationError,
    compile_dependant_plan,
    execute_dependant_plan,
    extract_annotated_param_descriptor,
    extract_oauth_scopes,
    get_security_scopes_cls,
    inspect_field_info_constraints,
    is_field_info_descriptor,
    is_undefined_default,
    is_upload_file_annotation,
    plan_needs_exit_stack,
    resolve_cookie_wire_name,
    resolve_header_wire_name,
    resolve_request_param_values,
    resolve_type_hints,
    unwrap_list_query_converter,
    unwrap_optional_scalar_converter,
)
from vertebra.extensions.fastapi.offload import has_non_offloadable_middleware
from vertebra.extensions.fastapi.router import (
    RouterTable,
    extract_routes,
)
from vertebra.extensions.web.fastpath_base import (
    AsgiDirectRouteBase,
    get_buffered_response_types,
)
from vertebra.extensions.web.fastpath_base import (
    get_starlette_request_cls as _get_starlette_request_cls,
)
from vertebra.extensions.web.fastpath_base import (
    preseed_request_body as _preseed_request_body,
)
from vertebra.extensions.web.threadpool import run_asgi_sync
from vertebra.server.routing.compiled import (
    UNSET_DEFAULT,
    CompiledRouteBase,
    has_custom_exception_handlers,
    serialize_buffered_response,
)
from vertebra.server.routing.direct import (
    extract_scope_body_fast,
    resolve_relative_path,
    serialize_fastpath_special_result,
)
from vertebra.utils.serializers import decode_json, encode_json_bytes, get_default_json_serializer
from vertebra.utils.serializers.pydantic import (
    get_pydantic_serializer,
    get_pydantic_type_adapter,
    get_pydantic_validator,
    is_pydantic_schema_type,
)
from vertebra.utils.type_guards import (
    is_coroutine_callable,
    is_msgspec_struct_type,
    is_pydantic_model_type,
)

if TYPE_CHECKING:
    BUFFERED_RESPONSE_TYPES: frozenset[type]

__all__ = (
    "BUFFERED_RESPONSE_TYPES",
    "CompiledRoute",
    "DirectRouteDispatcher",
    "compile_fastpath_routes",
    "dispatch_handler_direct",
)

_EMPTY_BODY_STATUS_CODES: frozenset[int] = frozenset({204, 304})
_DEFAULT_JSON_RESPONSE_CLASS_NAMES: frozenset[str] = frozenset({"JSONResponse", "ORJSONResponse", "UJSONResponse"})
_FASTPATH_ATTEMPTED_KEY = "_vertebra_fastpath_attempted"


class CompiledRoute(CompiledRouteBase, frozen=True, kw_only=True):
    """Pre-compiled per-route dispatch metadata for zero-jsonable_encoder FastAPI execution."""

    method: str
    """Uppercase HTTP method string."""

    path_template: str
    """Full route path template."""

    route: Any
    """Underlying FastAPI or Starlette route object."""

    endpoint: Any
    """Route endpoint callable."""

    has_middleware: bool
    """Whether custom Python middleware wraps this application."""

    has_custom_exception_handlers: bool
    """Whether user-defined exception handlers are registered on the application."""

    dependant_plan: CompiledDependantPlan | None
    """Flattened topological ``Depends()`` execution plan or ``None``."""

    request_param_name: str | None
    """Parameter name accepting a Starlette ``Request`` instance, if any."""

    path_param_names: tuple[str, ...]
    """Ordered path parameter names bound to the endpoint."""

    query_params: tuple[tuple[str, Callable[[str], Any], Any], ...]
    """Ordered ``(name, converter, default_or_unset)`` scalar query parameter specs."""

    body_param_name: str | None
    """Parameter name accepting a single JSON request body, if any."""

    body_type: Any
    """Target annotation for the request body parameter."""

    body_is_msgspec: bool
    """Whether ``body_type`` is a ``msgspec.Struct`` subclass."""

    body_is_pydantic: bool
    """Whether ``body_type`` is a Pydantic schema type."""

    response_serializer: Callable[[Any], bytes] | None
    """Optional pre-compiled validated response model JSON serializer."""

    sync_to_thread: bool | None = None
    """Explicit per-endpoint threadpool override, or ``None`` to inherit ``DirectRouteDispatcher.sync_to_thread``."""

    has_unsupported_params: bool = False
    """Whether the endpoint signature uses parameters requiring full FastAPI routing."""

    has_unsupported_response_model: bool = False
    """Whether the route defines response model options or a custom response class ineligible for bypass."""

    body_default: Any = UNSET_DEFAULT
    """Default value for an optional request body parameter, or ``UNSET_DEFAULT`` when required."""

    body_decoder: Callable[[Any], Any] | None = None
    """Optional pre-compiled JSON body decoder callable bound to ``body_type``."""

    header_params: tuple[HeaderParamSpec, ...] = ()
    """Compiled HTTP header parameter extraction specs."""

    cookie_params: tuple[CookieParamSpec, ...] = ()
    """Compiled HTTP cookie parameter extraction specs."""

    list_query_params: tuple[ListQueryParamSpec, ...] = ()
    """Compiled multi-value list/sequence query parameter specs."""

    security_scopes_param_name: str | None = None
    """Optional endpoint parameter name expecting a ``SecurityScopes`` instance."""

    security_scopes: tuple[str, ...] = ()
    """Ordered OAuth/security scopes propagated to the endpoint."""

    custom_route_handler: Callable[[Any], Awaitable[Any]] | None = None
    """Pre-built custom ``APIRoute.get_route_handler()`` wrapper when overridden."""

    @property
    def needs_request(self) -> bool:
        """Whether the endpoint or any sub-dependency accepts a Request parameter."""
        if self.custom_route_handler is not None or self.request_param_name is not None:
            return True
        return bool(self.dependant_plan is not None and self.dependant_plan.needs_request)

    @property
    def needs_multi_query(self) -> bool:
        """Whether the endpoint or any sub-dependency requires grouped multi-value query parsing."""
        if self.list_query_params:
            return True
        return bool(self.dependant_plan is not None and self.dependant_plan.needs_multi_query)

    @property
    def is_bypass_eligible(self) -> bool:
        """Whether outer middleware and custom exception layers can be bypassed safely."""
        if (
            self.has_middleware
            or self.has_custom_exception_handlers
            or self.has_unsupported_params
            or self.has_unsupported_response_model
        ):
            return False
        return not (self.dependant_plan is not None and self.dependant_plan.has_unsupported_params)


class DirectRouteDispatcher(AsgiDirectRouteBase[RouterTable, CompiledRoute]):
    """Fast-path bypass router dispatching directly to compiled FastAPI APIRoutes."""

    __slots__ = ("_sync_to_thread",)

    _sync_to_thread: bool
    _router_table_cls: ClassVar[type[Any] | None] = RouterTable

    def __init__(
        self,
        router_table: Any = None,
        *,
        app: Any = None,
        compiled_routes: dict[int, CompiledRoute] | None = None,
        mount_prefix: str = "",
        sync_to_thread: bool = True,
    ) -> None:
        self._sync_to_thread = sync_to_thread
        super().__init__(
            router_table,
            app=app,
            compiled_routes=compiled_routes,
            mount_prefix=mount_prefix,
        )

    @classmethod
    def from_app(cls, app: Any, *, mount_prefix: str = "", sync_to_thread: bool = True) -> Self:
        """Construct a bound DirectRouteDispatcher directly from a FastAPI application."""
        instance = super().from_app(app, mount_prefix=mount_prefix)
        instance._sync_to_thread = sync_to_thread
        return instance

    def wrap_asgi(self, fallback_app: Callable[..., Any]) -> Callable[..., Any]:
        """Wrap an ASGI 3.0 callable so eligible HTTP requests execute via direct FastAPI fastpath."""
        self_id = id(self)

        async def _marked_fallback(scope: Any, receive: Any, send: Any) -> None:
            if hasattr(scope, "__setitem__"):
                with contextlib.suppress(TypeError, AttributeError):
                    scope[_FASTPATH_ATTEMPTED_KEY] = self_id
            await fallback_app(scope, receive, send)

        return super().wrap_asgi(_marked_fallback)

    async def dispatch(
        self,
        scope: Any,
        receive: Any,
        send: Any,
        *,
        body: bytes | None = None,
    ) -> tuple[int, list[tuple[bytes, bytes]], bytes | memoryview] | None:
        """Attempt to dispatch the request directly via the compiled FastAPI fastpath."""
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

        if self._app is not None:
            scope["app"] = self._app
            router_obj = getattr(self._app, "router", None)
            if router_obj is not None:
                scope["router"] = router_obj
        scope["path_params"] = path_params
        scope["endpoint"] = compiled.endpoint
        scope["route"] = compiled.route

        resolved_body = await extract_scope_body_fast(scope, receive, body, method=method)
        overrides: dict[Callable[..., Any], Callable[..., Any]] | None = getattr(
            self._app, "dependency_overrides", None
        )
        try:
            return await dispatch_handler_direct(
                compiled,
                scope=scope,
                path_params=path_params,
                body=resolved_body,
                receive=receive,
                send=send,
                dependency_overrides=overrides,
                sync_to_thread=self._sync_to_thread,
            )
        except Exception as exc:
            http_exc_resp = _serialize_fastapi_http_exception(exc)
            if http_exc_resp is not None:
                return http_exc_resp
            raise

    @staticmethod
    def _extract_routes(app: Any) -> RouterTable:
        return extract_routes(app)

    @staticmethod
    def _compile_routes(router_table: RouterTable, app: Any) -> dict[int, CompiledRoute]:
        return _compile_routes_from_table(router_table, app)


def compile_fastpath_routes(
    app: Any,
    *,
    router_table: RouterTable | None = None,
) -> dict[int, CompiledRoute]:
    """Compile all FastAPI routes into CompiledRoute descriptors keyed by handler_id."""
    table = router_table if router_table is not None else extract_routes(app)
    return _compile_routes_from_table(table, app)


async def dispatch_handler_direct(
    compiled: CompiledRoute,
    *,
    scope: Any,
    path_params: dict[str, Any],
    body: bytes,
    receive: Any,
    send: Any,
    dependency_overrides: dict[Callable[..., Any], Callable[..., Any]] | None = None,
    sync_to_thread: bool = True,
) -> tuple[int, list[tuple[bytes, bytes]], bytes | memoryview] | None:
    """Execute a FastAPI APIRoute with zero-AsyncExitStack Depends() and zero-copy DTO decoding."""
    try:
        request: Any = None
        if compiled.needs_request:
            req_cls = _get_starlette_request_cls()
            request = req_cls(scope, receive=receive, send=send)
            _preseed_request_body(scope, request, body)

        if compiled.custom_route_handler is not None:
            return await _dispatch_custom_route_handler(
                compiled,
                request=request,
                scope=scope,
                receive=receive,
                send=send,
            )

        native_req: Any = None
        req_fn = getattr(scope, "request", None)
        if callable(req_fn):
            native_req = req_fn()
            scope["vertebra_request"] = native_req

        raw_qs = scope.get("query_string", b"")
        qs_text = raw_qs.decode("latin-1") if isinstance(raw_qs, bytes) else str(raw_qs)
        query_map: dict[str, str] = {}
        query_multi_map: dict[str, list[str]] = {}
        if qs_text:
            if compiled.needs_multi_query:
                for q_key, q_val in parse_qsl(qs_text, keep_blank_values=True):
                    query_map[q_key] = q_val
                    bucket = query_multi_map.get(q_key)
                    if bucket is None:
                        query_multi_map[q_key] = [q_val]
                    else:
                        bucket.append(q_val)
            else:
                query_map = dict(parse_qsl(qs_text, keep_blank_values=True))

        kwargs: dict[str, Any] = {}
        if compiled.request_param_name is not None:
            kwargs[compiled.request_param_name] = request
        if compiled.security_scopes_param_name is not None:
            kwargs[compiled.security_scopes_param_name] = get_security_scopes_cls()(
                scopes=list(compiled.security_scopes)
            )
        for p_name in compiled.path_param_names:
            if p_name in path_params:
                kwargs[p_name] = path_params[p_name]

        raw_headers = scope.get("headers", ())
        validation_errors: list[dict[str, Any]] = []
        resolve_request_param_values(
            query_params=compiled.query_params,
            list_query_params=compiled.list_query_params,
            header_params=compiled.header_params,
            cookie_params=compiled.cookie_params,
            query_map=query_map,
            query_multi_map=query_multi_map,
            raw_headers=raw_headers,
            cookie_map=None,
            kwargs=kwargs,
            errors=validation_errors,
        )
        if validation_errors:
            return _build_422_response(validation_errors)

        if compiled.body_param_name is not None:
            if not body and compiled.body_default is not UNSET_DEFAULT:
                kwargs[compiled.body_param_name] = compiled.body_default
            else:
                try:
                    kwargs[compiled.body_param_name] = _decode_body_payload(
                        compiled,
                        native_req=native_req,
                        body=body,
                    )
                except Exception as exc:
                    err_resp = _serialize_body_validation_error(exc)
                    if err_resp is not None:
                        return err_resp
                    raise

        result: Any = None
        plan = compiled.dependant_plan
        if plan is not None and plan.nodes:
            try:
                if plan_needs_exit_stack(plan, dependency_overrides):
                    async with contextlib.AsyncExitStack() as stack:
                        dep_kwargs = await execute_dependant_plan(
                            plan,
                            request=request,
                            path_params=path_params,
                            query_params=query_map,
                            query_multi_params=query_multi_map,
                            raw_headers=raw_headers,
                            dependency_overrides=dependency_overrides,
                            exit_stack=stack,
                            sync_to_thread=sync_to_thread,
                        )
                        kwargs.update(dep_kwargs)
                        result = await _invoke_endpoint(compiled, kwargs, sync_to_thread=sync_to_thread)
                else:
                    dep_kwargs = await execute_dependant_plan(
                        plan,
                        request=request,
                        path_params=path_params,
                        query_params=query_map,
                        query_multi_params=query_multi_map,
                        raw_headers=raw_headers,
                        dependency_overrides=dependency_overrides,
                        exit_stack=None,
                        sync_to_thread=sync_to_thread,
                    )
                    kwargs.update(dep_kwargs)
                    result = await _invoke_endpoint(compiled, kwargs, sync_to_thread=sync_to_thread)
            except RequestParamValidationError as exc:
                return _build_422_response(exc.errors)
        else:
            result = await _invoke_endpoint(compiled, kwargs, sync_to_thread=sync_to_thread)

        return await _serialize_fastapi_result(
            compiled,
            result,
            scope=scope,
            receive=receive,
            send=send,
        )
    except Exception as exc:
        http_exc_resp = _serialize_fastapi_http_exception(exc)
        if http_exc_resp is not None:
            return http_exc_resp
        raise


async def _dispatch_custom_route_handler(
    compiled: CompiledRoute,
    *,
    request: Any,
    scope: Any,
    receive: Any,
    send: Any,
) -> tuple[int, list[tuple[bytes, bytes]], bytes | memoryview] | None:
    handler = compiled.custom_route_handler
    assert handler is not None
    added_keys: list[str] = []
    async with contextlib.AsyncExitStack() as root_stack:
        for stack_key in ("fastapi_middleware_astack", "fastapi_inner_astack", "fastapi_function_astack"):
            if stack_key not in scope:
                scope[stack_key] = await root_stack.enter_async_context(contextlib.AsyncExitStack())
                added_keys.append(stack_key)
        try:
            try:
                response = await handler(request)
            except Exception as exc:
                err_resp = _serialize_request_validation_error(exc)
                if err_resp is not None:
                    return err_resp
                raise
            return await _serialize_fastapi_result(
                compiled,
                response,
                scope=scope,
                receive=receive,
                send=send,
            )
        finally:
            for key in added_keys:
                if hasattr(scope, "__delitem__"):
                    with contextlib.suppress(KeyError, TypeError, AttributeError):
                        del scope[key]
                elif hasattr(scope, "__setitem__"):
                    with contextlib.suppress(TypeError, AttributeError):
                        scope[key] = None


async def _invoke_endpoint(
    compiled: CompiledRoute,
    kwargs: dict[str, Any],
    *,
    sync_to_thread: bool = True,
) -> Any:
    if compiled.is_async:
        return await compiled.endpoint(**kwargs)
    should_thread = compiled.sync_to_thread if compiled.sync_to_thread is not None else sync_to_thread
    if should_thread:
        return await run_asgi_sync(compiled.endpoint, **kwargs)
    return compiled.endpoint(**kwargs)


def _decode_body_payload(
    compiled: CompiledRoute,
    *,
    native_req: Any,
    body: bytes,
) -> Any:
    body_type = compiled.body_type
    body_decoder = compiled.body_decoder
    if compiled.body_is_msgspec:
        if body_decoder is not None:
            if native_req is not None and len(body) > 0:
                try:
                    return native_req.decode_with(body_decoder)
                except (TypeError, RuntimeError, AttributeError):
                    pass
            return body_decoder(body)
        return decode_json(body, type=body_type)

    if compiled.body_is_pydantic:
        if native_req is not None and len(body) > 0:
            try:
                return native_req.decode_pydantic_json(body_type)
            except (TypeError, RuntimeError, AttributeError):
                pass
        if body_decoder is not None:
            return body_decoder(body)
        validator = get_pydantic_validator(body_type)
        if validator is not None:
            return validator.validate_json(body)
        return get_pydantic_type_adapter(body_type).validate_json(body)

    if body_decoder is not None:
        if native_req is not None and len(body) > 0:
            try:
                return native_req.decode_with(body_decoder)
            except (TypeError, RuntimeError, AttributeError):
                pass
        return body_decoder(body)

    return decode_json(body)


def _build_422_response(detail: list[dict[str, Any]]) -> tuple[int, list[tuple[bytes, bytes]], bytes]:
    payload = bytes(encode_json_bytes({"detail": detail}))
    return (
        422,
        [
            (b"content-type", b"application/json"),
            (b"content-length", str(len(payload)).encode("ascii")),
        ],
        payload,
    )


def _sanitize_pydantic_errors(raw_errors: Any, *, prefix_body: bool = True) -> list[dict[str, Any]]:
    sanitized: list[dict[str, Any]] = []
    for item in raw_errors or ():
        if not isinstance(item, dict):
            continue
        cleaned: dict[str, Any] = {}
        for k, v in item.items():
            if k == "loc" and isinstance(v, (list, tuple)):
                cleaned[k] = ["body", *v] if prefix_body else list(v)
            elif k == "ctx" and isinstance(v, dict):
                cleaned[k] = {
                    ck: cv if isinstance(cv, (str, int, float, bool, type(None))) else str(cv) for ck, cv in v.items()
                }
            elif isinstance(v, (str, int, float, bool, list, dict, type(None))):
                cleaned[k] = v
            else:
                cleaned[k] = str(v)
        sanitized.append(cleaned)
    return sanitized


def _serialize_request_validation_error(exc: Exception) -> tuple[int, list[tuple[bytes, bytes]], bytes] | None:
    """Serialize FastAPI ``RequestValidationError`` instances into an HTTP 422 response."""
    if any(cls.__name__ == "RequestValidationError" for cls in type(exc).__mro__) and callable(
        getattr(exc, "errors", None)
    ):
        errors_fn = cast("Any", exc).errors
        try:
            raw_errors = errors_fn(include_url=False)
        except TypeError:
            raw_errors = errors_fn()
        return _build_422_response(_sanitize_pydantic_errors(raw_errors, prefix_body=False))
    return None


def _serialize_body_validation_error(exc: Exception) -> tuple[int, list[tuple[bytes, bytes]], bytes] | None:
    """Serialize request body decoding or validation exceptions into an HTTP 422 response."""
    req_err_resp = _serialize_request_validation_error(exc)
    if req_err_resp is not None:
        return req_err_resp
    if type(exc).__name__ == "ValidationError" and callable(getattr(exc, "errors", None)):
        errors_fn = cast("Any", exc).errors
        try:
            raw_errors = errors_fn(include_url=False)
        except TypeError:
            raw_errors = errors_fn()
        return _build_422_response(_sanitize_pydantic_errors(raw_errors, prefix_body=True))
    if isinstance(exc, msgspec.DecodeError):
        err_type = "value_error" if isinstance(exc, msgspec.ValidationError) else "json_invalid"
        return _build_422_response([{"type": err_type, "loc": ["body"], "msg": str(exc)}])
    if isinstance(exc, ValueError):
        return _build_422_response([{"type": "value_error", "loc": ["body"], "msg": str(exc)}])
    return None


def _serialize_fastapi_http_exception(exc: Exception) -> tuple[int, list[tuple[bytes, bytes]], bytes] | None:
    """Serialize a FastAPI or Starlette ``HTTPException`` as JSON matching FastAPI's handler."""
    status_code = getattr(exc, "status_code", None)
    if not isinstance(status_code, int) or isinstance(status_code, bool) or not (100 <= status_code <= 599):
        return None
    if not hasattr(exc, "detail"):
        return None

    headers: list[tuple[bytes, bytes]] = []
    has_content_type = False
    raw_hdrs = getattr(exc, "headers", None)
    if isinstance(raw_hdrs, dict):
        for k, v in raw_hdrs.items():
            key_bytes = str(k).lower().encode("latin-1")
            if key_bytes == b"content-length":
                continue
            if key_bytes == b"content-type":
                has_content_type = True
            headers.append((key_bytes, str(v).encode("latin-1")))
    elif isinstance(raw_hdrs, (list, tuple)):
        for pair in raw_hdrs:
            if isinstance(pair, (list, tuple)) and len(pair) == 2:
                k_raw, v_raw = pair
                key_bytes = k_raw.lower() if isinstance(k_raw, bytes) else str(k_raw).lower().encode("latin-1")
                if key_bytes == b"content-length":
                    continue
                if key_bytes == b"content-type":
                    has_content_type = True
                val_bytes = v_raw if isinstance(v_raw, bytes) else str(v_raw).encode("latin-1")
                headers.append((key_bytes, val_bytes))

    if status_code in _EMPTY_BODY_STATUS_CODES or status_code < 200:
        filtered = [(k, v) for k, v in headers if k != b"content-type"]
        return status_code, filtered, b""

    body = bytes(encode_json_bytes({"detail": getattr(exc, "detail", None)}))
    if not has_content_type:
        headers.append((b"content-type", b"application/json"))
    headers.append((b"content-length", str(len(body)).encode("ascii")))
    return status_code, headers, body


async def _serialize_fastapi_result(
    compiled: CompiledRoute,
    result: Any,
    *,
    scope: Any,
    receive: Any,
    send: Any,
) -> tuple[int, list[tuple[bytes, bytes]], bytes | memoryview] | None:
    if result is None:
        if compiled.status_code in _EMPTY_BODY_STATUS_CODES or compiled.status_code < 200:
            return compiled.status_code, [], b""
        return (
            compiled.status_code,
            [
                (b"content-type", b"application/json"),
                (b"content-length", b"4"),
            ],
            b"null",
        )

    special = serialize_fastpath_special_result(result, default_status=compiled.status_code)
    if special is not None:
        return special

    buffered = serialize_buffered_response(
        result,
        default_status=compiled.status_code,
        buffered_types=get_buffered_response_types(),
    )
    if buffered is not None:
        return buffered

    if callable(result) and not isinstance(result, type):
        await cast("Awaitable[Any]", result(scope, receive, send))
        return None

    if compiled.status_code in _EMPTY_BODY_STATUS_CODES or compiled.status_code < 200:
        return compiled.status_code, [], b""

    pydantic_ser = get_pydantic_serializer(result)
    if compiled.response_serializer is not None:
        payload = compiled.response_serializer(result)
    elif pydantic_ser is not None:
        payload = bytes(pydantic_ser.to_json(result))
    else:
        payload = bytes(encode_json_bytes(result))

    return (
        compiled.status_code,
        [
            (b"content-type", b"application/json"),
            (b"content-length", str(len(payload)).encode("ascii")),
        ],
        payload,
    )


def _unwrap_default_placeholder(val: Any) -> Any:
    if type(val).__name__ == "DefaultPlaceholder" and hasattr(val, "value"):
        return val.value
    return val


def _has_custom_response_class(route: Any) -> bool:
    resp_cls = _unwrap_default_placeholder(getattr(route, "response_class", None))
    if resp_cls is None:
        return False
    cls_name = getattr(resp_cls, "__name__", "")
    return bool(cls_name) and cls_name not in _DEFAULT_JSON_RESPONSE_CLASS_NAMES


def _build_response_serializer(
    route: Any,
    response_field: Any,
    return_annotation: Any,
) -> tuple[Callable[[Any], bytes] | None, bool]:
    """Build a validated response serializer honoring FastAPI ``response_model_*`` filters."""
    if _has_custom_response_class(route):
        return None, False

    response_model = _unwrap_default_placeholder(getattr(route, "response_model", None))
    include = getattr(route, "response_model_include", None)
    exclude = getattr(route, "response_model_exclude", None)
    by_alias = bool(getattr(route, "response_model_by_alias", True))
    exclude_unset = bool(getattr(route, "response_model_exclude_unset", False))
    exclude_defaults = bool(getattr(route, "response_model_exclude_defaults", False))
    exclude_none = bool(getattr(route, "response_model_exclude_none", False))
    has_filter_flags = (
        include is not None or exclude is not None or not by_alias or exclude_unset or exclude_defaults or exclude_none
    )

    if response_field is not None:
        adapter = getattr(response_field, "_type_adapter", None)
        validate_fn = getattr(adapter, "validate_python", None) if adapter is not None else None
        dump_json_fn = getattr(adapter, "dump_json", None) if adapter is not None else None
        if callable(validate_fn) and callable(dump_json_fn):

            def _serialize_adapter(val: Any) -> bytes:
                validated = validate_fn(val)
                return bytes(
                    cast(
                        "bytes",
                        dump_json_fn(
                            validated,
                            include=include,
                            exclude=exclude,
                            by_alias=by_alias,
                            exclude_unset=exclude_unset,
                            exclude_defaults=exclude_defaults,
                            exclude_none=exclude_none,
                        ),
                    )
                )

            return _serialize_adapter, True
        return None, False

    if has_filter_flags or response_model is not None:
        return None, False

    pydantic_ser = get_pydantic_serializer(return_annotation) if isinstance(return_annotation, type) else None
    pydantic_val = get_pydantic_validator(return_annotation)
    to_json_direct = getattr(pydantic_ser, "to_json", None) if pydantic_ser is not None else None
    validate_direct = getattr(pydantic_val, "validate_python", None) if pydantic_val is not None else None
    if callable(to_json_direct):

        def _serialize_direct(val: Any) -> bytes:
            target = val if type(val) is return_annotation or not callable(validate_direct) else validate_direct(val)
            return bytes(cast("bytes", to_json_direct(target)))

        return _serialize_direct, True
    if is_pydantic_schema_type(return_annotation):
        adapter = get_pydantic_type_adapter(return_annotation)
        validate_adapter = adapter.validate_python
        dump_adapter_json = adapter.dump_json

        def _serialize_adapter_direct(val: Any) -> bytes:
            validated = validate_adapter(val)
            return bytes(cast("bytes", dump_adapter_json(validated)))

        return _serialize_adapter_direct, True
    return None, True


def _build_body_decoder(
    body_param_name: str | None,
    body_type: Any,
    *,
    body_is_msgspec: bool,
    body_is_pydantic: bool,
) -> Callable[[Any], Any] | None:
    """Pre-compile a JSON body decoder callable bound to ``body_type`` at route compile time."""
    if body_param_name is None:
        return None
    if body_is_msgspec:
        return get_default_json_serializer().get_decoder(body_type)
    if body_is_pydantic:
        validator = get_pydantic_validator(body_type)
        if validator is not None:
            validate_json = getattr(validator, "validate_json", None)
            if callable(validate_json):
                return cast("Callable[[Any], Any]", validate_json)
        return cast("Callable[[Any], Any]", get_pydantic_type_adapter(body_type).validate_json)
    if body_type is not Any and body_type is not inspect.Parameter.empty:
        try:
            return get_default_json_serializer().get_decoder(body_type)
        except TypeError:
            return None
    return None


def _compile_routes_from_table(
    router_table: RouterTable,
    app: Any,
) -> dict[int, CompiledRoute]:
    has_mw = has_non_offloadable_middleware(app) if app is not None else False
    has_exc = (
        has_custom_exception_handlers(getattr(app, "exception_handlers", None), ("starlette.", "fastapi."))
        if app is not None
        else False
    )
    compiled: dict[int, CompiledRoute] = {}

    for handler_id, entry in router_table.routes.items():
        endpoint = entry.endpoint
        is_async = is_coroutine_callable(endpoint)
        known_path_names = set(entry.param_types.keys())
        dep_plan = compile_dependant_plan(entry.dependant, path_param_names=known_path_names)
        dep_param_names = {name for name, _ in dep_plan.root_dep_params} if dep_plan is not None else set()

        has_unsupported_params = bool(
            getattr(entry.route, "_embed_body_fields", False)
            or getattr(entry.route, "stream_item_field", None) is not None
        )

        try:
            sig = inspect.signature(endpoint)
        except (TypeError, ValueError):
            sig = None
        hints = resolve_type_hints(endpoint)

        req_param: str | None = None
        sec_scopes_param: str | None = getattr(entry.dependant, "security_scopes_param_name", None)
        if not isinstance(sec_scopes_param, str):
            sec_scopes_param = None
        sec_scopes = extract_oauth_scopes(entry.dependant)
        dependant_query_names = {
            getattr(qp, "name", None)
            for qp in (getattr(entry.dependant, "query_params", None) or ())
            if getattr(qp, "name", None)
        }
        path_param_names: list[str] = []
        query_params: list[tuple[str, Callable[[str], Any], Any]] = []
        list_query_params: list[ListQueryParamSpec] = []
        header_params: list[HeaderParamSpec] = []
        cookie_params: list[CookieParamSpec] = []
        body_param_name: str | None = None
        body_type: Any = Any
        body_default: Any = UNSET_DEFAULT

        if entry.body_field is not None:
            bf_name = getattr(entry.body_field, "name", None)
            bf_fi = getattr(entry.body_field, "field_info", None)
            bf_type = getattr(entry.body_field, "type_", None) or getattr(bf_fi, "annotation", None)
            if bf_fi is not None and isinstance(bf_name, str):
                bf_ok, bf_default = inspect_field_info_constraints(bf_fi, bf_name, is_body=True)
                if not bf_ok:
                    has_unsupported_params = True
                else:
                    body_default = bf_default
            if is_upload_file_annotation(bf_type):
                has_unsupported_params = True
            if isinstance(bf_name, str):
                body_param_name = bf_name
                body_type = bf_type if bf_type is not None else Any

        if sig is not None:
            for p_name, param in sig.parameters.items():
                if p_name in dep_param_names:
                    continue
                if sec_scopes_param is not None and p_name == sec_scopes_param:
                    continue
                ann = hints.get(p_name, param.annotation)
                default_obj = param.default
                if getattr(default_obj, "dependency", None) is not None and callable(default_obj.dependency):
                    if dep_plan is None or not dep_plan.nodes:
                        synthetic_dep = _build_synthetic_dependant(sig, hints)
                        dep_plan = compile_dependant_plan(synthetic_dep, path_param_names=known_path_names)
                        dep_param_names = (
                            {name for name, _ in dep_plan.root_dep_params} if dep_plan is not None else set()
                        )
                    continue
                if is_upload_file_annotation(ann):
                    has_unsupported_params = True
                    continue
                ann_name = getattr(ann, "__name__", "")
                if sec_scopes_param is None and ann_name == "SecurityScopes":
                    sec_scopes_param = p_name
                    continue
                if p_name == "request" or ann_name in {"Request", "HTTPConnection"}:
                    req_param = p_name
                    continue

                is_body_candidate = (
                    p_name == body_param_name
                    or is_msgspec_struct_type(ann)
                    or is_pydantic_model_type(ann)
                    or is_pydantic_schema_type(ann)
                    or (is_field_info_descriptor(default_obj) and type(default_obj).__name__ == "Body")
                    or (p_name in {"body", "payload", "data"} and entry.method in {"POST", "PUT", "PATCH"})
                )
                meta_ok, base_ann, annotated_fi = extract_annotated_param_descriptor(
                    ann, p_name, is_body=is_body_candidate
                )
                if not meta_ok:
                    has_unsupported_params = True
                    continue
                if not is_body_candidate and (
                    is_msgspec_struct_type(base_ann)
                    or is_pydantic_model_type(base_ann)
                    or is_pydantic_schema_type(base_ann)
                ):
                    is_body_candidate = True

                descriptor = default_obj if is_field_info_descriptor(default_obj) else annotated_fi
                if is_field_info_descriptor(default_obj):
                    fi_ok, unwrapped_default = inspect_field_info_constraints(
                        default_obj,
                        p_name,
                        is_body=is_body_candidate,
                    )
                    if not fi_ok:
                        has_unsupported_params = True
                        continue
                elif annotated_fi is not None:
                    fi_ok, fi_default = inspect_field_info_constraints(
                        annotated_fi,
                        p_name,
                        is_body=is_body_candidate,
                    )
                    if not fi_ok:
                        has_unsupported_params = True
                        continue
                    unwrapped_default = fi_default if is_undefined_default(default_obj) else default_obj
                elif is_undefined_default(default_obj):
                    unwrapped_default = UNSET_DEFAULT
                else:
                    unwrapped_default = default_obj

                descriptor_kind = type(descriptor).__name__ if descriptor is not None else None
                if descriptor_kind == "Header":
                    scalar_conv = unwrap_optional_scalar_converter(base_ann)
                    if scalar_conv is not None:
                        hdr_conv = scalar_conv
                        hdr_is_list = False
                    else:
                        list_conv = unwrap_list_query_converter(base_ann)
                        if list_conv is None:
                            has_unsupported_params = True
                            continue
                        hdr_conv = list_conv
                        hdr_is_list = True
                    wire_name = resolve_header_wire_name(descriptor, p_name)
                    header_params.append(
                        HeaderParamSpec(
                            name=p_name,
                            wire_name=wire_name,
                            lookup_name=wire_name.lower().encode("latin-1"),
                            converter=hdr_conv,
                            default=unwrapped_default,
                            is_list=hdr_is_list,
                        )
                    )
                elif descriptor_kind == "Cookie":
                    cookie_conv = unwrap_optional_scalar_converter(base_ann)
                    if cookie_conv is None:
                        has_unsupported_params = True
                        continue
                    wire_name = resolve_cookie_wire_name(descriptor, p_name)
                    cookie_params.append(
                        CookieParamSpec(
                            name=p_name,
                            wire_name=wire_name,
                            converter=cookie_conv,
                            default=unwrapped_default,
                        )
                    )
                elif p_name in known_path_names:
                    path_param_names.append(p_name)
                elif is_body_candidate:
                    if body_param_name is not None and body_param_name != p_name:
                        has_unsupported_params = True
                        continue
                    body_param_name = p_name
                    body_type = base_ann
                    if unwrapped_default is not UNSET_DEFAULT:
                        body_default = unwrapped_default
                else:
                    converter = unwrap_optional_scalar_converter(base_ann)
                    if converter is not None:
                        query_params.append((p_name, converter, unwrapped_default))
                    else:
                        list_conv = unwrap_list_query_converter(base_ann)
                        if list_conv is not None and (descriptor_kind == "Query" or p_name in dependant_query_names):
                            list_query_params.append(
                                ListQueryParamSpec(name=p_name, converter=list_conv, default=unwrapped_default)
                            )
                        else:
                            has_unsupported_params = True
                            continue

        ret_ann = hints.get("return", sig.return_annotation if sig is not None else Any)
        resp_serializer, resp_supported = _build_response_serializer(entry.route, entry.response_field, ret_ann)
        explicit_sync = getattr(endpoint, "__vertebra_sync_to_thread__", None)
        if explicit_sync is None and hasattr(endpoint, "__wrapped__"):
            explicit_sync = getattr(inspect.unwrap(endpoint), "__vertebra_sync_to_thread__", None)
        custom_route_handler: Callable[[Any], Awaitable[Any]] | None = None
        if getattr(entry, "has_custom_handler", False) and callable(getattr(entry.route, "get_route_handler", None)):
            custom_route_handler = entry.route.get_route_handler()
        body_is_msgspec = is_msgspec_struct_type(body_type)
        body_is_pydantic = is_pydantic_schema_type(body_type)
        body_decoder = _build_body_decoder(
            body_param_name,
            body_type,
            body_is_msgspec=body_is_msgspec,
            body_is_pydantic=body_is_pydantic,
        )

        compiled[handler_id] = CompiledRoute(
            handler_id=handler_id,
            method=entry.method,
            path_template=entry.path_template,
            route=entry.route,
            endpoint=endpoint,
            is_async=is_async,
            status_code=entry.status_code,
            has_middleware=has_mw,
            has_custom_exception_handlers=has_exc,
            dependant_plan=dep_plan,
            request_param_name=req_param,
            path_param_names=tuple(path_param_names),
            query_params=tuple(query_params),
            body_param_name=body_param_name,
            body_type=body_type,
            body_is_msgspec=body_is_msgspec,
            body_is_pydantic=body_is_pydantic,
            response_serializer=resp_serializer,
            sync_to_thread=None if explicit_sync is None else bool(explicit_sync),
            has_unsupported_params=has_unsupported_params,
            has_unsupported_response_model=not resp_supported,
            body_default=body_default,
            body_decoder=body_decoder,
            header_params=tuple(header_params),
            cookie_params=tuple(cookie_params),
            list_query_params=tuple(list_query_params),
            security_scopes_param_name=sec_scopes_param,
            security_scopes=sec_scopes,
            custom_route_handler=custom_route_handler,
        )
    return compiled


def _build_synthetic_dependant(sig: inspect.Signature, hints: dict[str, Any]) -> Any:
    """Construct a lightweight Dependant tree from inspect.Signature default Depends() markers."""
    children: list[Any] = []
    for p_name, param in sig.parameters.items():
        dep_marker = param.default
        dep_call = getattr(dep_marker, "dependency", None)
        if not callable(dep_call):
            ann = hints.get(p_name, param.annotation)
            if callable(dep_marker) and hasattr(dep_marker, "use_cache"):
                dep_call = ann if callable(ann) else None
        if callable(dep_call):
            use_cache = bool(getattr(dep_marker, "use_cache", True))
            try:
                sub_sig = inspect.signature(dep_call)
                sub_hints = resolve_type_hints(dep_call)
                sub_dep = _build_synthetic_dependant(sub_sig, sub_hints)
                sub_children = sub_dep.dependencies
            except (NameError, TypeError, AttributeError, ValueError, SyntaxError):
                sub_children = ()
            children.append(
                SimpleNamespace(
                    name=p_name,
                    call=dep_call,
                    cache_key=(dep_call, ()),
                    use_cache=use_cache,
                    dependencies=sub_children,
                    security_requirements=(),
                )
            )
    return SimpleNamespace(dependencies=tuple(children), security_requirements=())


def __getattr__(name: str) -> Any:
    """Lazily resolve buffered response types on first attribute access."""
    if name == "BUFFERED_RESPONSE_TYPES":
        return get_buffered_response_types()
    msg = f"module {__name__!r} has no attribute {name!r}"
    raise AttributeError(msg)
