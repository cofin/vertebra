"""Startup dependency DAG flattening and zero-AsyncExitStack execution for FastAPI."""

import collections.abc
import contextlib
import inspect
import threading
import types
from collections.abc import Callable
from http.cookies import CookieError, SimpleCookie
from typing import Annotated, Any, Union, get_args, get_origin, get_type_hints

import msgspec

from vertebra.extensions.web.threadpool import run_asgi_sync, sync_contextmanager_in_threadpool
from vertebra.server.routing.compiled import UNSET_DEFAULT, resolve_scalar_query_converter
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.type_guards import (
    is_async_generator_callable,
    is_coroutine_callable,
    is_generator_callable,
)

__all__ = (
    "CompiledDependantNode",
    "CompiledDependantPlan",
    "CookieParamSpec",
    "HeaderParamSpec",
    "ListQueryParamSpec",
    "RequestParamValidationError",
    "compile_dependant_plan",
    "compile_request_param",
    "execute_dependant_plan",
    "extract_annotated_param_descriptor",
    "extract_oauth_scopes",
    "get_security_scopes_cls",
    "parse_cookie_header",
    "resolve_cookie_wire_name",
    "resolve_header_wire_name",
    "resolve_param_default",
    "resolve_request_param_values",
    "resolve_type_hints",
    "unwrap_list_query_converter",
)

_DISALLOWED_PARAM_DESCRIPTOR_NAMES: frozenset[str] = frozenset({"Form", "File"})
_FIELD_INFO_CLASS_NAMES: frozenset[str] = frozenset(
    {"FieldInfo", "Param", "Query", "Path", "Header", "Cookie", "Body", "Form", "File"}
)
_COLLECTION_ORIGINS: tuple[Any, ...] = (
    list,
    set,
    frozenset,
    tuple,
    dict,
    collections.abc.Sequence,
    collections.abc.MutableSequence,
    collections.abc.Set,
    collections.abc.Iterable,
    collections.abc.Mapping,
)
_LIST_QUERY_ORIGINS: tuple[Any, ...] = (
    list,
    collections.abc.Sequence,
    collections.abc.MutableSequence,
)
_SECURITY_SCOPES_CLS_LOCK = threading.Lock()
_CACHED_SECURITY_SCOPES_CLS: Any | None = None


class RequestParamValidationError(ValueError):
    """Raised when request query or dependency parameter extraction fails validation."""

    def __init__(self, errors: list[dict[str, Any]]) -> None:
        self.errors = errors
        super().__init__(errors[0]["msg"] if errors else "Request validation failed")


class HeaderParamSpec(msgspec.Struct, frozen=True, kw_only=True):
    """Compiled HTTP header parameter extraction specification."""

    name: str
    """Target Python parameter name."""

    wire_name: str
    """Wire header name used for lookup and validation error locations."""

    lookup_name: bytes
    """Lowercase ASCII header name bytes for case-insensitive ASGI scope lookup."""

    converter: Callable[[str], Any]
    """Scalar value converter applied to each header value."""

    default: Any = UNSET_DEFAULT
    """Default value when the header is absent, or ``UNSET_DEFAULT`` if required."""

    is_list: bool = False
    """Whether repeated header entries should be collected into a list."""


class CookieParamSpec(msgspec.Struct, frozen=True, kw_only=True):
    """Compiled HTTP cookie parameter extraction specification."""

    name: str
    """Target Python parameter name."""

    wire_name: str
    """Cookie key name used for lookup and validation error locations."""

    converter: Callable[[str], Any]
    """Scalar value converter applied to the decoded cookie string."""

    default: Any = UNSET_DEFAULT
    """Default value when the cookie is absent, or ``UNSET_DEFAULT`` if required."""


class ListQueryParamSpec(msgspec.Struct, frozen=True, kw_only=True):
    """Compiled multi-value list or sequence query parameter extraction specification."""

    name: str
    """Query parameter name."""

    converter: Callable[[str], Any]
    """Element-wise scalar converter applied to each query string value."""

    default: Any = UNSET_DEFAULT
    """Default value when the query key is absent, or ``UNSET_DEFAULT`` if required."""


class CompiledDependantNode(msgspec.Struct, frozen=True, kw_only=True):
    """Single flattened node in a topological FastAPI dependency execution plan."""

    name: str | None
    """Parameter name bound to this dependency on its parent callable."""

    call: Callable[..., Any]
    """Original dependency provider callable."""

    cache_key: tuple[Any, tuple[str, ...]]
    """Unique slot key inside the per-request resolution cache."""

    use_cache: bool
    """Whether repeated references to the same dependency share one result per request."""

    is_async: bool
    """Whether ``call`` is a coroutine or async generator callable."""

    is_generator: bool
    """Whether ``call`` is a synchronous generator callable."""

    is_async_generator: bool
    """Whether ``call`` is an asynchronous generator callable."""

    sub_param_names: tuple[tuple[str, tuple[Any, tuple[str, ...]]], ...]
    """Mapping pairs from sub-dependency parameter name to cache slot key."""

    request_param_name: str | None
    """Optional parameter name expecting a Starlette ``Request`` instance."""

    path_param_names: tuple[str, ...]
    """Ordered path parameter names forwarded to ``call``."""

    query_param_names: tuple[tuple[str, Callable[[str], Any], Any], ...]
    """Ordered ``(name, converter, default_or_unset)`` scalar query parameter specs."""

    header_params: tuple[HeaderParamSpec, ...] = ()
    """Compiled HTTP header parameter extraction specs forwarded to ``call``."""

    cookie_params: tuple[CookieParamSpec, ...] = ()
    """Compiled HTTP cookie parameter extraction specs forwarded to ``call``."""

    list_query_params: tuple[ListQueryParamSpec, ...] = ()
    """Compiled multi-value sequence query parameter specs forwarded to ``call``."""

    security_scopes: tuple[str, ...] = ()
    """Ordered OAuth/security scopes propagated to this dependency node."""

    security_scopes_param_name: str | None = None
    """Optional parameter name expecting a ``SecurityScopes`` instance."""

    has_request_params: bool = False
    """Whether this dependency node extracts query, header, or cookie parameters."""

    def __post_init__(self) -> None:
        """Derive ``has_request_params`` from compiled parameter specs."""
        expected = bool(self.query_param_names or self.list_query_params or self.header_params or self.cookie_params)
        if self.has_request_params != expected:
            msgspec.structs.force_setattr(self, "has_request_params", expected)


class CompiledDependantPlan(msgspec.Struct, frozen=True, kw_only=True):
    """Topological execution plan for a FastAPI route's Depends() graph."""

    nodes: tuple[CompiledDependantNode, ...]
    """Topologically sorted dependency nodes."""

    root_dep_params: tuple[tuple[str, tuple[Any, tuple[str, ...]]], ...]
    """Endpoint parameter name to cache slot key bindings."""

    has_generator_dependencies: bool
    """Whether any compiled node is a sync or async generator dependency."""

    has_security_requirements: bool
    """Whether the endpoint or any sub-dependency declares FastAPI security requirements."""

    needs_request: bool = False
    """Whether any compiled node requires a ``Request`` instance."""

    has_unsupported_params: bool = False
    """Whether the endpoint or any sub-dependency uses parameters requiring full FastAPI routing."""

    needs_multi_query: bool = False
    """Whether any compiled node declares a multi-value list/sequence query parameter."""

    needs_query: bool = False
    """Whether any compiled node declares scalar or list query parameters."""

    has_request_params: bool = False
    """Whether any compiled node extracts query, header, or cookie parameters."""

    def __post_init__(self) -> None:
        """Derive ``needs_query`` and ``has_request_params`` from ``nodes``."""
        needs_query = any(bool(n.query_param_names or n.list_query_params) for n in self.nodes)
        if self.needs_query != needs_query:
            msgspec.structs.force_setattr(self, "needs_query", needs_query)
        has_request_params = any(n.has_request_params for n in self.nodes)
        if self.has_request_params != has_request_params:
            msgspec.structs.force_setattr(self, "has_request_params", has_request_params)


def is_field_info_descriptor(obj: Any) -> bool:
    """Return True when ``obj`` is a Pydantic or FastAPI ``FieldInfo`` parameter descriptor."""
    if obj is None or isinstance(obj, (str, bytes, int, float, bool, list, tuple, dict, set, type)):
        return False
    cls = type(obj)
    if cls.__name__ in _FIELD_INFO_CLASS_NAMES and hasattr(obj, "default"):
        return True
    return any(base.__name__ == "FieldInfo" for base in cls.__mro__)


def is_undefined_default(val: Any) -> bool:
    """Return True when ``val`` represents a missing required parameter default."""
    if val is inspect.Parameter.empty or val is Ellipsis or val is UNSET_DEFAULT:
        return True
    return type(val).__name__ in {"PydanticUndefinedType", "UndefinedType"}


def is_upload_file_annotation(annotation: Any) -> bool:
    """Return True when ``annotation`` references a FastAPI or Starlette ``UploadFile``."""
    if annotation is inspect.Parameter.empty or annotation is None:
        return False
    if getattr(annotation, "__name__", "") == "UploadFile":
        return True
    origin = get_origin(annotation)
    if origin is None:
        return False
    return any(is_upload_file_annotation(arg) for arg in get_args(annotation))


def is_collection_annotation(annotation: Any) -> bool:
    """Return True when ``annotation`` represents a multi-value collection or mapping type."""
    if annotation in (list, set, frozenset, tuple, dict):
        return True
    origin = get_origin(annotation)
    if origin is Annotated:
        args = get_args(annotation)
        return is_collection_annotation(args[0]) if args else False
    if origin in (Union, types.UnionType):
        return any(is_collection_annotation(arg) for arg in get_args(annotation) if arg is not type(None))
    return origin in _COLLECTION_ORIGINS


def unwrap_optional_scalar_converter(annotation: Any) -> Callable[[str], Any] | None:
    """Resolve a strict scalar converter for ``T`` or ``T | None``, or ``None`` if unsupported."""
    if annotation is inspect.Parameter.empty or annotation is Any:
        return str
    origin = get_origin(annotation)
    if origin is Annotated:
        args = get_args(annotation)
        if not args:
            return None
        return unwrap_optional_scalar_converter(args[0])
    if origin in (Union, types.UnionType):
        non_none = [arg for arg in get_args(annotation) if arg is not type(None)]
        if len(non_none) != 1:
            return None
        return unwrap_optional_scalar_converter(non_none[0])
    if is_collection_annotation(annotation):
        return None
    return resolve_scalar_query_converter(annotation)


def unwrap_list_query_converter(annotation: Any) -> Callable[[str], Any] | None:
    """Resolve an element-wise scalar converter for ``list[T]``, ``Sequence[T]``, or ``list[T] | None``."""
    if annotation is inspect.Parameter.empty or annotation is None:
        return None
    origin = get_origin(annotation)
    if origin is Annotated:
        args = get_args(annotation)
        return unwrap_list_query_converter(args[0]) if args else None
    if origin in (Union, types.UnionType):
        non_none = [arg for arg in get_args(annotation) if arg is not type(None)]
        if len(non_none) != 1:
            return None
        return unwrap_list_query_converter(non_none[0])
    if annotation in _LIST_QUERY_ORIGINS:
        return str
    if origin in _LIST_QUERY_ORIGINS:
        args = get_args(annotation)
        elem_type = args[0] if args else Any
        return unwrap_optional_scalar_converter(elem_type)
    return None


def resolve_header_wire_name(field_info: Any, param_name: str) -> str:
    """Resolve the HTTP wire header name honoring explicit ``alias`` and ``convert_underscores``."""
    alias = getattr(field_info, "alias", None)
    if isinstance(alias, str) and alias:
        return alias
    convert_underscores = bool(getattr(field_info, "convert_underscores", True))
    return param_name.replace("_", "-") if convert_underscores else param_name


def resolve_cookie_wire_name(field_info: Any, param_name: str) -> str:
    """Resolve the HTTP cookie key name honoring explicit ``alias``."""
    alias = getattr(field_info, "alias", None)
    if isinstance(alias, str) and alias:
        return alias
    return param_name


def resolve_type_hints(target: Any) -> dict[str, Any]:
    """Resolve type hints safely for functions, classes, callable instances, and ``__wrapped__`` chains."""
    candidates: list[Any] = []
    targets: list[Any] = [target]
    if hasattr(target, "__wrapped__"):
        unwrapped = inspect.unwrap(target)
        if unwrapped is not target:
            targets.append(unwrapped)

    for obj in targets:
        if inspect.isfunction(obj) or inspect.ismethod(obj) or inspect.isbuiltin(obj):
            candidates.append(obj)
        elif inspect.isclass(obj):
            init_fn = getattr(obj, "__init__", None)
            if callable(init_fn):
                candidates.append(init_fn)
        elif callable(obj):
            candidates.append(type(obj).__call__)
            candidates.append(obj)

    for candidate in candidates:
        try:
            resolved = get_type_hints(candidate, include_extras=True)
        except (NameError, TypeError, AttributeError, ValueError, SyntaxError):
            continue
        if resolved:
            return resolved
    return {}


def extract_oauth_scopes(dep: Any) -> tuple[str, ...]:
    """Extract ordered, deduplicated OAuth scopes from ``parent_oauth_scopes`` and ``own_oauth_scopes``."""
    if dep is None:
        return ()
    scopes: list[str] = []
    for raw in (getattr(dep, "parent_oauth_scopes", None) or (), getattr(dep, "own_oauth_scopes", None) or ()):
        for scope in raw:
            if isinstance(scope, str) and scope not in scopes:
                scopes.append(scope)
    return tuple(scopes)


def parse_cookie_header(raw_headers: Any) -> dict[str, str]:
    """Parse ``Cookie`` header entries from ASGI headers, using ``SimpleCookie`` for quoted or escaped values."""
    cookies: dict[str, str] = {}
    for key, value in raw_headers or ():
        if isinstance(key, bytes):
            if key != b"cookie" and key.lower() != b"cookie":
                continue
        elif str(key).lower() != "cookie":
            continue
        part = value.decode("latin-1") if isinstance(value, bytes) else str(value)
        if '"' in part or "\\" in part:
            _parse_quoted_cookie_header(part, cookies)
            continue
        for chunk in part.split(";"):
            eq_idx = chunk.find("=")
            if eq_idx <= 0:
                continue
            c_key = chunk[:eq_idx].strip()
            if not c_key:
                continue
            cookies[c_key] = chunk[eq_idx + 1 :].strip()
    return cookies


def resolve_param_default(
    default_obj: Any,
    annotated_fi: Any,
    param_name: str,
    *,
    is_body: bool = False,
) -> tuple[bool, Any, Any]:
    """Unwrap FieldInfo defaults from parameter default or ``Annotated`` metadata."""
    descriptor = default_obj if is_field_info_descriptor(default_obj) else annotated_fi
    if is_field_info_descriptor(default_obj):
        fi_ok, default_val = inspect_field_info_constraints(default_obj, param_name, is_body=is_body)
        return fi_ok, default_val, descriptor
    if annotated_fi is not None:
        fi_ok, fi_default = inspect_field_info_constraints(annotated_fi, param_name, is_body=is_body)
        if not fi_ok:
            return False, UNSET_DEFAULT, descriptor
        return True, fi_default if is_undefined_default(default_obj) else default_obj, descriptor
    if is_undefined_default(default_obj):
        return True, UNSET_DEFAULT, descriptor
    return True, default_obj, descriptor


def compile_request_param(
    *,
    param_name: str,
    base_ann: Any,
    descriptor: Any,
    default_val: Any,
    query_names: set[Any],
    header_params: list[HeaderParamSpec],
    cookie_params: list[CookieParamSpec],
    query_params: list[tuple[str, Callable[[str], Any], Any]],
    list_query_params: list[ListQueryParamSpec],
) -> bool:
    """Classify a single non-path, non-body parameter into header/cookie/query specs, returning True if supported."""
    descriptor_kind = type(descriptor).__name__ if descriptor is not None else None
    if descriptor_kind == "Header":
        scalar_conv = unwrap_optional_scalar_converter(base_ann)
        if scalar_conv is not None:
            hdr_conv, hdr_is_list = scalar_conv, False
        else:
            list_conv = unwrap_list_query_converter(base_ann)
            if list_conv is None:
                return False
            hdr_conv, hdr_is_list = list_conv, True
        wire_name = resolve_header_wire_name(descriptor, param_name)
        header_params.append(
            HeaderParamSpec(
                name=param_name,
                wire_name=wire_name,
                lookup_name=wire_name.lower().encode("latin-1"),
                converter=hdr_conv,
                default=default_val,
                is_list=hdr_is_list,
            )
        )
        return True
    if descriptor_kind == "Cookie":
        cookie_conv = unwrap_optional_scalar_converter(base_ann)
        if cookie_conv is None:
            return False
        cookie_params.append(
            CookieParamSpec(
                name=param_name,
                wire_name=resolve_cookie_wire_name(descriptor, param_name),
                converter=cookie_conv,
                default=default_val,
            )
        )
        return True
    converter = unwrap_optional_scalar_converter(base_ann)
    if converter is not None:
        query_params.append((param_name, converter, default_val))
        return True
    list_conv = unwrap_list_query_converter(base_ann)
    if list_conv is not None and (descriptor_kind == "Query" or param_name in query_names):
        list_query_params.append(ListQueryParamSpec(name=param_name, converter=list_conv, default=default_val))
        return True
    return False


def resolve_request_param_values(
    *,
    query_params: tuple[tuple[str, Callable[[str], Any], Any], ...],
    list_query_params: tuple[ListQueryParamSpec, ...],
    header_params: tuple[HeaderParamSpec, ...],
    cookie_params: tuple[CookieParamSpec, ...],
    query_map: dict[str, str],
    query_multi_map: dict[str, list[str]],
    raw_headers: Any,
    cookie_map: dict[str, str] | None,
    kwargs: dict[str, Any],
    errors: list[dict[str, Any]],
) -> dict[str, str] | None:
    """Resolve scalar query, list query, header, and cookie parameters into ``kwargs``, recording 422 errors."""
    for q_name, converter, default_val in query_params:
        _convert_scalar_param("query", q_name, q_name, query_map.get(q_name), converter, default_val, kwargs, errors)

    for lq_spec in list_query_params:
        _convert_list_param(
            "query",
            lq_spec.name,
            lq_spec.name,
            query_multi_map.get(lq_spec.name),
            lq_spec.converter,
            lq_spec.default,
            kwargs,
            errors,
        )

    if len(header_params) > 1:
        header_index: dict[bytes, list[Any]] = {}
        for h_key, h_val in raw_headers or ():
            key_bytes = h_key.lower() if isinstance(h_key, bytes) else str(h_key).lower().encode("latin-1")
            bucket = header_index.get(key_bytes)
            if bucket is None:
                header_index[key_bytes] = [h_val]
            else:
                bucket.append(h_val)
        for h_spec in header_params:
            matched = header_index.get(h_spec.lookup_name)
            if h_spec.is_list:
                raw_list = [_decode_header_value(val) for val in matched] if matched else None
                _convert_list_param(
                    "header",
                    h_spec.wire_name,
                    h_spec.name,
                    raw_list,
                    h_spec.converter,
                    h_spec.default,
                    kwargs,
                    errors,
                )
            else:
                raw_scalar = _decode_header_value(matched[0]) if matched else None
                _convert_scalar_param(
                    "header",
                    h_spec.wire_name,
                    h_spec.name,
                    raw_scalar,
                    h_spec.converter,
                    h_spec.default,
                    kwargs,
                    errors,
                )
    elif header_params:
        h_spec = header_params[0]
        if h_spec.is_list:
            matched_headers: list[str] = []
            for h_key, h_val in raw_headers or ():
                key_bytes = h_key.lower() if isinstance(h_key, bytes) else str(h_key).lower().encode("latin-1")
                if key_bytes == h_spec.lookup_name:
                    matched_headers.append(_decode_header_value(h_val))
            _convert_list_param(
                "header",
                h_spec.wire_name,
                h_spec.name,
                matched_headers,
                h_spec.converter,
                h_spec.default,
                kwargs,
                errors,
            )
        else:
            found_header: str | None = None
            for h_key, h_val in raw_headers or ():
                key_bytes = h_key.lower() if isinstance(h_key, bytes) else str(h_key).lower().encode("latin-1")
                if key_bytes == h_spec.lookup_name:
                    found_header = _decode_header_value(h_val)
                    break
            _convert_scalar_param(
                "header",
                h_spec.wire_name,
                h_spec.name,
                found_header,
                h_spec.converter,
                h_spec.default,
                kwargs,
                errors,
            )

    resolved_cookies = cookie_map
    if cookie_params:
        if resolved_cookies is None:
            resolved_cookies = parse_cookie_header(raw_headers)
        for c_spec in cookie_params:
            _convert_scalar_param(
                "cookie",
                c_spec.wire_name,
                c_spec.name,
                resolved_cookies.get(c_spec.wire_name),
                c_spec.converter,
                c_spec.default,
                kwargs,
                errors,
            )

    return resolved_cookies


def inspect_field_info_constraints(field_info: Any, param_name: str, *, is_body: bool = False) -> tuple[bool, Any]:
    """Check whether ``field_info`` is fastpath-safe and return ``(is_supported, unwrapped_default)``."""
    cls_name = type(field_info).__name__
    if cls_name in _DISALLOWED_PARAM_DESCRIPTOR_NAMES:
        return False, UNSET_DEFAULT
    if is_body or cls_name == "Body":
        if bool(getattr(field_info, "embed", False)):
            return False, UNSET_DEFAULT
        media_type = getattr(field_info, "media_type", None)
        if isinstance(media_type, str) and media_type != "application/json":
            return False, UNSET_DEFAULT
    if getattr(field_info, "metadata", None):
        return False, UNSET_DEFAULT
    allow_alias = cls_name in {"Header", "Cookie"}
    alias = getattr(field_info, "alias", None)
    if not allow_alias and alias is not None and alias != param_name:
        return False, UNSET_DEFAULT
    validation_alias = getattr(field_info, "validation_alias", None)
    if (
        validation_alias is not None
        and validation_alias != param_name
        and (not allow_alias or validation_alias != alias)
    ):
        return False, UNSET_DEFAULT
    if getattr(field_info, "default_factory", None) is not None:
        return False, UNSET_DEFAULT
    raw_default = getattr(field_info, "default", UNSET_DEFAULT)
    if is_undefined_default(raw_default):
        return True, UNSET_DEFAULT
    return True, raw_default


def extract_annotated_param_descriptor(
    annotation: Any,
    param_name: str,
    *,
    is_body: bool = False,
) -> tuple[bool, Any, Any]:
    """Validate ``Annotated[T, ...]`` metadata descriptors and return ``(is_supported, base_type, field_info)``."""
    if get_origin(annotation) is not Annotated:
        return True, annotation, None
    args = get_args(annotation)
    if not args:
        return False, annotation, None
    base_type = args[0]
    found_field_info: Any = None
    for meta in args[1:]:
        if getattr(meta, "dependency", None) is not None:
            return False, base_type, found_field_info
        if is_field_info_descriptor(meta):
            supported, _ = inspect_field_info_constraints(meta, param_name, is_body=is_body)
            if not supported or found_field_info is not None:
                return False, base_type, found_field_info
            found_field_info = meta
        else:
            return False, base_type, found_field_info
    return True, base_type, found_field_info


def plan_needs_exit_stack(
    plan: CompiledDependantPlan,
    dependency_overrides: dict[Callable[..., Any], Callable[..., Any]] | None = None,
) -> bool:
    """Return True when ``plan`` or any active ``dependency_overrides`` requires an ``AsyncExitStack``."""
    if not dependency_overrides:
        return plan.has_generator_dependencies
    for node in plan.nodes:
        target_call = dependency_overrides.get(node.call, node.call)
        if target_call is node.call:
            if node.is_generator or node.is_async_generator:
                return True
        elif is_async_generator_callable(target_call) or is_generator_callable(target_call):
            return True
    return False


def compile_dependant_plan(dependant: Any, *, path_param_names: set[str] | None = None) -> CompiledDependantPlan | None:
    """Flatten a FastAPI Dependant tree into a topological CompiledDependantPlan."""
    if dependant is None:
        return None

    known_path_params = path_param_names or set()
    ordered_nodes: list[CompiledDependantNode] = []
    visited_keys: set[tuple[Any, tuple[str, ...]]] = set()
    has_generators = False
    has_security = _dependant_has_security(dependant)
    has_unsupported = _dependant_has_unsupported_params(dependant)
    uncached_seq = 0

    def _visit(dep: Any) -> tuple[Any, tuple[str, ...]] | None:
        nonlocal has_generators, has_security, has_unsupported, uncached_seq
        if _dependant_has_security(dep):
            has_security = True
        if _dependant_has_unsupported_params(dep):
            has_unsupported = True
        call = getattr(dep, "call", None)
        if not callable(call):
            return None

        security_scopes = extract_oauth_scopes(dep)
        raw_key = getattr(dep, "cache_key", None)
        if isinstance(raw_key, tuple) and len(raw_key) == 2:
            base_key: tuple[Any, tuple[str, ...]] = (
                raw_key[0],
                raw_key[1] if isinstance(raw_key[1], tuple) else (),
            )
        else:
            scope_key = tuple(sorted(set(security_scopes))) if security_scopes else ()
            base_key = (call, scope_key)
        use_cache = bool(getattr(dep, "use_cache", True))

        sub_params: list[tuple[str, tuple[Any, tuple[str, ...]]]] = []
        for sub_dep in getattr(dep, "dependencies", None) or ():
            sub_key = _visit(sub_dep)
            sub_name = getattr(sub_dep, "name", None)
            if sub_key is not None and isinstance(sub_name, str):
                sub_params.append((sub_name, sub_key))

        if use_cache and base_key in visited_keys:
            return base_key

        if use_cache:
            slot_key = base_key
        else:
            uncached_seq += 1
            slot_key = (base_key[0], (*base_key[1], f"__uncached_{uncached_seq}__"))

        is_async_gen = is_async_generator_callable(call)
        is_sync_gen = is_generator_callable(call)
        if is_async_gen or is_sync_gen:
            has_generators = True

        is_async = is_async_gen or is_coroutine_callable(call)

        req_param = getattr(dep, "request_param_name", None)
        if not isinstance(req_param, str):
            http_conn_param = getattr(dep, "http_connection_param_name", None)
            if isinstance(http_conn_param, str):
                req_param = http_conn_param
        sec_scopes_param = getattr(dep, "security_scopes_param_name", None)
        if not isinstance(sec_scopes_param, str):
            sec_scopes_param = None

        dep_path_params: list[str] = []
        dep_query_params: list[tuple[str, Callable[[str], Any], Any]] = []
        dep_list_query_params: list[ListQueryParamSpec] = []
        dep_header_params: list[HeaderParamSpec] = []
        dep_cookie_params: list[CookieParamSpec] = []
        dep_query_names = {
            getattr(qp, "name", None) for qp in (getattr(dep, "query_params", None) or ()) if getattr(qp, "name", None)
        }
        sub_name_set = {name for name, _ in sub_params}

        try:
            sig = inspect.signature(call)
            hints = resolve_type_hints(call)
            for p_name, param in sig.parameters.items():
                if p_name in sub_name_set or p_name == req_param:
                    continue
                if sec_scopes_param is not None and p_name == sec_scopes_param:
                    continue
                ann = hints.get(p_name, param.annotation)
                if is_upload_file_annotation(ann):
                    has_unsupported = True
                    continue
                ann_name = getattr(ann, "__name__", "")
                if sec_scopes_param is None and ann_name == "SecurityScopes":
                    sec_scopes_param = p_name
                    continue
                if p_name == "request" or ann_name in {"Request", "HTTPConnection"}:
                    req_param = p_name
                    continue
                meta_ok, base_ann, annotated_fi = extract_annotated_param_descriptor(ann, p_name)
                if not meta_ok:
                    has_unsupported = True
                    continue
                fi_ok, default_val, descriptor = resolve_param_default(param.default, annotated_fi, p_name)
                if not fi_ok:
                    has_unsupported = True
                    continue

                descriptor_kind = type(descriptor).__name__ if descriptor is not None else None
                if descriptor_kind not in {"Header", "Cookie"} and p_name in known_path_params:
                    dep_path_params.append(p_name)
                elif (
                    descriptor_kind in {"Header", "Cookie"}
                    or param.kind in (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)
                ) and not compile_request_param(
                    param_name=p_name,
                    base_ann=base_ann,
                    descriptor=descriptor,
                    default_val=default_val,
                    query_names=dep_query_names,
                    header_params=dep_header_params,
                    cookie_params=dep_cookie_params,
                    query_params=dep_query_params,
                    list_query_params=dep_list_query_params,
                ):
                    has_unsupported = True
                    continue
        except (TypeError, ValueError):
            has_unsupported = True

        node = CompiledDependantNode(
            name=getattr(dep, "name", None),
            call=call,
            cache_key=slot_key,
            use_cache=use_cache,
            is_async=is_async,
            is_generator=is_sync_gen,
            is_async_generator=is_async_gen,
            sub_param_names=tuple(sub_params),
            request_param_name=req_param if isinstance(req_param, str) else None,
            path_param_names=tuple(dep_path_params),
            query_param_names=tuple(dep_query_params),
            header_params=tuple(dep_header_params),
            cookie_params=tuple(dep_cookie_params),
            list_query_params=tuple(dep_list_query_params),
            security_scopes=security_scopes,
            security_scopes_param_name=sec_scopes_param,
            has_request_params=bool(
                dep_query_params or dep_list_query_params or dep_header_params or dep_cookie_params
            ),
        )
        ordered_nodes.append(node)
        if use_cache:
            visited_keys.add(slot_key)
        return slot_key

    root_deps: list[tuple[str, tuple[Any, tuple[str, ...]]]] = []
    for child in getattr(dependant, "dependencies", None) or ():
        key = _visit(child)
        child_name = getattr(child, "name", None)
        if key is not None and isinstance(child_name, str):
            root_deps.append((child_name, key))

    return CompiledDependantPlan(
        nodes=tuple(ordered_nodes),
        root_dep_params=tuple(root_deps),
        has_generator_dependencies=has_generators,
        has_security_requirements=has_security,
        needs_request=any(n.request_param_name is not None for n in ordered_nodes),
        has_unsupported_params=has_unsupported,
        needs_multi_query=any(bool(n.list_query_params) for n in ordered_nodes),
        needs_query=any(bool(n.query_param_names or n.list_query_params) for n in ordered_nodes),
        has_request_params=any(n.has_request_params for n in ordered_nodes),
    )


async def execute_dependant_plan(
    plan: CompiledDependantPlan,
    *,
    request: Any,
    path_params: dict[str, Any],
    query_params: dict[str, str],
    query_multi_params: dict[str, list[str]] | None = None,
    raw_headers: Any = None,
    dependency_overrides: dict[Callable[..., Any], Callable[..., Any]] | None = None,
    exit_stack: contextlib.AsyncExitStack | None = None,
    sync_to_thread: bool = True,
) -> dict[str, Any]:
    """Execute a CompiledDependantPlan, eliding AsyncExitStack when no generator dependencies exist."""
    if not plan.nodes:
        return {}

    cache: dict[tuple[Any, tuple[str, ...]], Any] = {}
    overrides = dependency_overrides or {}
    resolved_headers = raw_headers
    if resolved_headers is None and request is not None and plan.has_request_params:
        req_headers = getattr(request, "headers", None)
        resolved_headers = getattr(req_headers, "raw", None)
        if resolved_headers is None:
            req_scope = getattr(request, "scope", None)
            if req_scope is not None and (isinstance(req_scope, dict) or hasattr(req_scope, "get")):
                resolved_headers = req_scope.get("headers", ())
    resolved_multi_query = (
        query_multi_params
        if query_multi_params is not None
        else ({k: [v] for k, v in query_params.items()} if plan.needs_multi_query else {})
    )
    cookie_map: dict[str, str] | None = None

    for node in plan.nodes:
        if node.use_cache and node.cache_key in cache:
            continue

        target_call = overrides.get(node.call, node.call)
        kwargs: dict[str, Any] = {}
        if node.request_param_name is not None:
            kwargs[node.request_param_name] = request
        if node.security_scopes_param_name is not None:
            kwargs[node.security_scopes_param_name] = get_security_scopes_cls()(scopes=list(node.security_scopes))
        for p_name in node.path_param_names:
            if p_name in path_params:
                kwargs[p_name] = path_params[p_name]
        if node.has_request_params:
            node_errors: list[dict[str, Any]] = []
            cookie_map = resolve_request_param_values(
                query_params=node.query_param_names,
                list_query_params=node.list_query_params,
                header_params=node.header_params,
                cookie_params=node.cookie_params,
                query_map=query_params,
                query_multi_map=resolved_multi_query,
                raw_headers=resolved_headers,
                cookie_map=cookie_map,
                kwargs=kwargs,
                errors=node_errors,
            )
            if node_errors:
                raise RequestParamValidationError(node_errors)
        for sub_name, sub_key in node.sub_param_names:
            kwargs[sub_name] = cache[sub_key]

        if target_call is node.call:
            target_is_async_gen = node.is_async_generator
            target_is_sync_gen = node.is_generator
            target_is_async = node.is_async
        else:
            target_is_async_gen = is_async_generator_callable(target_call)
            target_is_sync_gen = is_generator_callable(target_call)
            target_is_async = target_is_async_gen or is_coroutine_callable(target_call)

        if target_is_async_gen:
            if exit_stack is None:
                msg = "AsyncExitStack required for async generator dependency"
                raise RuntimeError(msg)
            cm = contextlib.asynccontextmanager(target_call)(**kwargs)
            val = await exit_stack.enter_async_context(cm)
        elif target_is_sync_gen:
            if exit_stack is None:
                msg = "AsyncExitStack required for generator dependency"
                raise RuntimeError(msg)
            sync_cm = contextlib.contextmanager(target_call)(**kwargs)
            if _resolve_sync_to_thread(target_call, sync_to_thread):
                val = await exit_stack.enter_async_context(sync_contextmanager_in_threadpool(sync_cm))
            else:
                val = exit_stack.enter_context(sync_cm)
        elif target_is_async:
            val = await target_call(**kwargs)
        elif _resolve_sync_to_thread(target_call, sync_to_thread):
            val = await run_asgi_sync(target_call, **kwargs)
        else:
            val = target_call(**kwargs)

        cache[node.cache_key] = val

    return {param_name: cache[cache_key] for param_name, cache_key in plan.root_dep_params}


def get_security_scopes_cls() -> Any:
    """Resolve and cache ``fastapi.security.SecurityScopes`` via ``ensure_module``."""
    global _CACHED_SECURITY_SCOPES_CLS
    cached = _CACHED_SECURITY_SCOPES_CLS
    if cached is not None:
        return cached
    with _SECURITY_SCOPES_CLS_LOCK:
        cached = _CACHED_SECURITY_SCOPES_CLS
        if cached is not None:
            return cached
        security_mod = ensure_module("fastapi.security", package="fastapi")
        resolved = security_mod.SecurityScopes
        _CACHED_SECURITY_SCOPES_CLS = resolved
        return resolved


def _parse_quoted_cookie_header(part: str, cookies: dict[str, str]) -> None:
    """Split a ``Cookie`` header on unquoted semicolons and decode quoted/escaped pairs via ``SimpleCookie``.

    Splitting per pair prevents ``SimpleCookie.load`` from silently discarding an entire
    header when an adjacent pair is malformed (such as a bare token or missing key),
    while preserving quoted semicolons and octal escape decoding.
    """
    start = 0
    in_quotes = False
    escaped = False
    length = len(part)
    for idx in range(length + 1):
        if idx < length:
            ch = part[idx]
            if escaped:
                escaped = False
                continue
            if ch == "\\" and in_quotes:
                escaped = True
                continue
            if ch == '"':
                in_quotes = not in_quotes
                continue
            if ch != ";" or in_quotes:
                continue
        chunk = part[start:idx].strip()
        start = idx + 1
        eq_idx = chunk.find("=")
        if eq_idx <= 0:
            continue
        c_key = chunk[:eq_idx].strip()
        if not c_key:
            continue
        if '"' in chunk or "\\" in chunk:
            jar: SimpleCookie = SimpleCookie()
            try:
                jar.load(chunk)
            except CookieError:
                jar.clear()
            if jar:
                for k, morsel in jar.items():
                    cookies[k] = morsel.value
                continue
        cookies[c_key] = chunk[eq_idx + 1 :].strip()


def _decode_header_value(raw_val: Any) -> str:
    """Decode a raw ASGI header value into a latin-1 string."""
    return raw_val.decode("latin-1") if isinstance(raw_val, bytes) else str(raw_val)


def _convert_scalar_param(
    loc_kind: str,
    wire_name: str,
    target_name: str,
    raw_value: str | None,
    converter: Callable[[str], Any],
    default_val: Any,
    kwargs: dict[str, Any],
    errors: list[dict[str, Any]],
) -> None:
    """Convert one optional or required scalar request parameter into ``kwargs``."""
    if raw_value is not None:
        try:
            kwargs[target_name] = converter(raw_value)
        except ValueError as exc:
            errors.append(_value_error(loc_kind, wire_name, exc, raw_value))
    elif default_val is not UNSET_DEFAULT:
        kwargs[target_name] = default_val
    else:
        errors.append(_missing_error(loc_kind, wire_name))


def _convert_list_param(
    loc_kind: str,
    wire_name: str,
    target_name: str,
    raw_values: list[str] | None,
    converter: Callable[[str], Any],
    default_val: Any,
    kwargs: dict[str, Any],
    errors: list[dict[str, Any]],
) -> None:
    """Convert one multi-value request parameter into ``kwargs``."""
    if raw_values:
        converted: list[Any] = []
        had_error = False
        for idx, raw_item in enumerate(raw_values):
            try:
                converted.append(converter(raw_item))
            except ValueError as exc:
                had_error = True
                errors.append(_value_error(loc_kind, wire_name, exc, raw_item, idx))
        if not had_error:
            kwargs[target_name] = converted
    elif default_val is not UNSET_DEFAULT:
        kwargs[target_name] = list(default_val) if isinstance(default_val, list) else default_val
    else:
        errors.append(_missing_error(loc_kind, wire_name))


def _missing_error(loc_kind: str, name: str) -> dict[str, Any]:
    return {"type": "missing", "loc": [loc_kind, name], "msg": "Field required", "input": None}


def _value_error(loc_kind: str, name: str, exc: ValueError, raw: str, idx: int | None = None) -> dict[str, Any]:
    loc: list[Any] = [loc_kind, name] if idx is None else [loc_kind, name, idx]
    return {"type": "value_error", "loc": loc, "msg": str(exc), "input": raw}


def _field_param_is_unsupported(
    field: Any,
    *,
    is_body: bool = False,
    is_path: bool = False,
    is_header: bool = False,
    is_cookie: bool = False,
) -> bool:
    name = str(getattr(field, "name", "") or "")
    fi = getattr(field, "field_info", None)
    if fi is not None:
        supported, _ = inspect_field_info_constraints(fi, name, is_body=is_body)
        if not supported:
            return True
    ann = getattr(field, "type_", None)
    if ann is None and fi is not None:
        ann = getattr(fi, "annotation", None)
    if is_upload_file_annotation(ann):
        return True
    if not is_body and not is_path and ann is not None:
        if is_cookie:
            if unwrap_optional_scalar_converter(ann) is None:
                return True
        elif is_header:
            if unwrap_optional_scalar_converter(ann) is None and unwrap_list_query_converter(ann) is None:
                return True
        elif unwrap_optional_scalar_converter(ann) is None and unwrap_list_query_converter(ann) is None:
            return True
    return False


def _dependant_has_unsupported_params(dep: Any) -> bool:
    if (
        getattr(dep, "response_param_name", None)
        or getattr(dep, "background_tasks_param_name", None)
        or getattr(dep, "websocket_param_name", None)
    ):
        return True
    body_params = getattr(dep, "body_params", None) or ()
    if len(body_params) > 1:
        return True
    for bp in body_params:
        if _field_param_is_unsupported(bp, is_body=True):
            return True
    for qp in getattr(dep, "query_params", None) or ():
        if _field_param_is_unsupported(qp):
            return True
    for hp in getattr(dep, "header_params", None) or ():
        if _field_param_is_unsupported(hp, is_header=True):
            return True
    for cp in getattr(dep, "cookie_params", None) or ():
        if _field_param_is_unsupported(cp, is_cookie=True):
            return True
    return any(_field_param_is_unsupported(pp, is_path=True) for pp in getattr(dep, "path_params", None) or ())


def _dependant_has_security(dep: Any) -> bool:
    return bool(
        getattr(dep, "security_requirements", None)
        or getattr(dep, "own_oauth_scopes", None)
        or getattr(dep, "parent_oauth_scopes", None)
        or getattr(dep, "security_scopes_param_name", None)
    )


def _resolve_sync_to_thread(target_call: Callable[..., Any], default: bool) -> bool:
    explicit = getattr(target_call, "__vertebra_sync_to_thread__", None)
    if explicit is not None:
        return bool(explicit)
    return default
