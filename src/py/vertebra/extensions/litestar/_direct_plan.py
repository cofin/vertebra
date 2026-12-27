"""Litestar direct signature plan compilation, body resolution, and execution."""

import asyncio
import contextvars
import enum
import functools
import inspect
import types
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Annotated, Any, Union, cast, get_args, get_origin, get_type_hints
from urllib.parse import parse_qsl

import msgspec

from vertebra.extensions.litestar._handlers import (
    handler_has_custom_response_metadata,
    handler_has_dependencies_or_dto,
)
from vertebra.extensions.litestar._responses import (
    ensure_content_length_header,
    serialize_litestar_response,
)
from vertebra.extensions.litestar.router import (
    contains_unresolved_typevar,
    resolve_controller_typevar_map,
    resolve_handler_callable_and_controller,
    substitute_controller_type_params,
)
from vertebra.server.routing.compiled import (
    UNSET_DEFAULT,
    CompiledHandlerPlan,
    QueryParamSpec,
    resolve_scalar_query_converter,
)
from vertebra.server.routing.direct import (
    PayloadTooLargeError,
    extract_scope_body_fast,
    serialize_fastpath_special_result,
)
from vertebra.typing import Empty
from vertebra.utils.concurrency import run_sync
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import decode_json, encode_json_bytes
from vertebra.utils.serializers.pydantic import (
    get_pydantic_serializer,
    get_pydantic_type_adapter,
    get_pydantic_validator,
    is_pydantic_schema_type,
)
from vertebra.utils.type_guards import is_coroutine_callable

if TYPE_CHECKING:
    from vertebra.extensions.litestar.fastpath import CompiledRoute
    from vertebra.extensions.litestar.router import ExtractedRoute

__all__ = (
    "compile_direct_signature_plan",
    "execute_direct_signature_plan",
    "resolve_request_body",
)

_RESERVED_CONNECTION_KWARGS: frozenset[str] = frozenset(
    {"request", "socket", "scope", "state", "headers", "cookies", "query", "body"}
)
_CUSTOM_RESPONSE_RETURN_NAMES: frozenset[str] = frozenset(
    {"Response", "Redirect", "File", "Stream", "Template", "ServerSentEvent", "ASGIResponse"}
)
_PLAIN_JSON_TYPES: frozenset[type[Any]] = frozenset({dict, list, int, float, bool})
_UNRESOLVED: Any = object()
_CACHED_GET_ASYNCIO_EXECUTOR: Any = _UNRESOLVED


def compile_direct_signature_plan(
    entry: "ExtractedRoute",
    compiled: "CompiledRoute",
) -> CompiledHandlerPlan | None:
    """Compile a zero-Request direct invocation plan when the route signature is eligible."""
    handler = compiled.route_handler
    if (
        compiled.after_response is not None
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
    ret_name = getattr(ret_hint, "__name__", "")
    if ret_name in _CUSTOM_RESPONSE_RETURN_NAMES:
        return None

    is_v3 = compiled.is_litestar_v3 or getattr(handler, "_injection_setup", None) is not None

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
        if contains_unresolved_typevar(raw_ann):
            return None
        if _is_disqualified_direct_annotation(raw_ann):
            return None

        if param.name in entry.param_types:
            ok, _ = _unwrap_direct_param_annotation(raw_ann, "PathParameter", require_marker=is_v3)
            if not ok:
                return None
            path_param_names.append(param.name)
        elif not is_v3 and param.name == "data":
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
        else:
            is_json_body, json_inner = _extract_json_body_annotation(raw_ann)
            if is_json_body:
                if body_param is not None:
                    return None
                body_param = param.name
                body_type = Any if json_inner is inspect.Parameter.empty else json_inner
                if contains_unresolved_typevar(body_type):
                    return None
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

    if out is None or plan.status_code == 204:
        return (plan.status_code, (), b"")
    out_type = type(out)
    if isinstance(plan, _LitestarCompiledHandlerPlan):
        response_encoder = plan.response_encoder
        plain_struct_type = plan.plain_struct_return_type
    else:
        response_encoder = None
        plain_struct_type = None
    if (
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
    if type(out).__module__.startswith("litestar.response"):
        litestar_resp = serialize_litestar_response(out, default_status=plan.status_code)
        if litestar_resp is None:
            return None
        if method == "HEAD":
            r_code, r_headers, r_body = litestar_resp
            return (r_code, ensure_content_length_header(r_headers, len(r_body)), b"")
        return litestar_resp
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


class _PydanticBodyDecoder:
    """Thin callable-slot wrapper matching ``msgspec.json.Decoder.decode`` for Pydantic types."""

    __slots__ = ("decode",)

    def __init__(self, validate_json: Callable[[Any], Any]) -> None:
        self.decode = validate_json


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
        return msgspec.json.Decoder(body_type)
    except (TypeError, ValueError):
        return None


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
