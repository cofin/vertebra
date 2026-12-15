"""Litestar direct signature plan compilation, body resolution, and execution."""

import enum
import functools
import inspect
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Annotated, Any, get_args, get_origin, get_type_hints
from urllib.parse import parse_qsl

import anyio.to_thread
import msgspec

from vertebra.extensions.litestar._handlers import (
    handler_has_custom_response_metadata,
    handler_has_dependencies_or_dto,
)
from vertebra.extensions.litestar._responses import (
    ensure_content_length_header,
    serialize_litestar_response,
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
from vertebra.utils.serializers import decode_json, encode_json_bytes
from vertebra.utils.serializers._pydantic import (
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
    except (NameError, TypeError, AttributeError, ValueError, SyntaxError):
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
    return CompiledHandlerPlan(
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
        return (plan.status_code, ensure_content_length_header(list(out_headers), len(out_body)), b"")
    return (plan.status_code, out_headers, out_body)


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
    except (TypeError, ValueError, AttributeError):
        return False, None
    if not is_default:
        return False, None
    return True, args[0]
