"""Startup dependency DAG flattening and zero-AsyncExitStack execution for FastAPI."""

from __future__ import annotations

import collections.abc
import contextlib
import inspect
import types
from collections.abc import AsyncGenerator, Callable
from typing import Annotated, Any, Union, get_args, get_origin, get_type_hints

import anyio.to_thread
import msgspec

from vertebra.server._fastpath_core import UNSET_DEFAULT, resolve_scalar_query_converter
from vertebra.utils.type_guards import (
    is_async_generator_callable,
    is_coroutine_callable,
    is_generator_callable,
)

__all__ = (
    "CompiledDependantNode",
    "CompiledDependantPlan",
    "RequestParamValidationError",
    "compile_dependant_plan",
    "execute_dependant_plan",
)

_DISALLOWED_PARAM_DESCRIPTOR_NAMES: frozenset[str] = frozenset({"Header", "Cookie", "Form", "File"})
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


class RequestParamValidationError(ValueError):
    """Raised when request query or dependency parameter extraction fails validation."""

    def __init__(self, errors: list[dict[str, Any]]) -> None:
        self.errors = errors
        super().__init__(errors[0]["msg"] if errors else "Request validation failed")


class CompiledDependantNode(msgspec.Struct, frozen=True, gc=False, kw_only=True):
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


class CompiledDependantPlan(msgspec.Struct, frozen=True, gc=False, kw_only=True):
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
    alias = getattr(field_info, "alias", None)
    if alias is not None and alias != param_name:
        return False, UNSET_DEFAULT
    validation_alias = getattr(field_info, "validation_alias", None)
    if validation_alias is not None and validation_alias != param_name:
        return False, UNSET_DEFAULT
    if getattr(field_info, "default_factory", None) is not None:
        return False, UNSET_DEFAULT
    raw_default = getattr(field_info, "default", UNSET_DEFAULT)
    if is_undefined_default(raw_default):
        return True, UNSET_DEFAULT
    return True, raw_default


def inspect_annotated_metadata(annotation: Any, param_name: str, *, is_body: bool = False) -> tuple[bool, Any]:
    """Validate ``Annotated[T, ...]`` metadata descriptors and return ``(is_supported, base_type)``."""
    if get_origin(annotation) is not Annotated:
        return True, annotation
    args = get_args(annotation)
    if not args:
        return False, annotation
    base_type = args[0]
    for meta in args[1:]:
        if getattr(meta, "dependency", None) is not None:
            return False, base_type
        if is_field_info_descriptor(meta):
            supported, _ = inspect_field_info_constraints(meta, param_name, is_body=is_body)
            if not supported:
                return False, base_type
        else:
            return False, base_type
    return True, base_type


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

        raw_key = getattr(dep, "cache_key", None)
        base_key: tuple[Any, tuple[str, ...]] = (
            (raw_key[0], raw_key[1] if isinstance(raw_key[1], tuple) else ())
            if (isinstance(raw_key, tuple) and len(raw_key) == 2)
            else (call, ())
        )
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
        dep_path_params: list[str] = []
        dep_query_params: list[tuple[str, Callable[[str], Any], Any]] = []
        sub_name_set = {name for name, _ in sub_params}

        try:
            sig = inspect.signature(call)
            try:
                hints = get_type_hints(call, include_extras=True)
            except (NameError, TypeError, AttributeError, ValueError, SyntaxError):
                hints = {}
            for p_name, param in sig.parameters.items():
                if p_name in sub_name_set or p_name == req_param:
                    continue
                ann = hints.get(p_name, param.annotation)
                if is_upload_file_annotation(ann):
                    has_unsupported = True
                    continue
                if p_name == "request" or getattr(ann, "__name__", "") == "Request":
                    req_param = p_name
                    continue
                meta_ok, base_ann = inspect_annotated_metadata(ann, p_name)
                if not meta_ok:
                    has_unsupported = True
                    continue
                default_obj = param.default
                if is_field_info_descriptor(default_obj):
                    fi_ok, default_val = inspect_field_info_constraints(default_obj, p_name)
                    if not fi_ok:
                        has_unsupported = True
                        continue
                elif is_undefined_default(default_obj):
                    default_val = UNSET_DEFAULT
                else:
                    default_val = default_obj

                if p_name in known_path_params:
                    dep_path_params.append(p_name)
                elif param.kind in (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY):
                    converter = unwrap_optional_scalar_converter(base_ann)
                    if converter is None:
                        has_unsupported = True
                        continue
                    dep_query_params.append((p_name, converter, default_val))
        except (TypeError, ValueError):
            pass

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
    )


async def execute_dependant_plan(
    plan: CompiledDependantPlan,
    *,
    request: Any,
    path_params: dict[str, Any],
    query_params: dict[str, str],
    dependency_overrides: dict[Callable[..., Any], Callable[..., Any]] | None = None,
    exit_stack: contextlib.AsyncExitStack | None = None,
    sync_to_thread: bool = True,
) -> dict[str, Any]:
    """Execute a CompiledDependantPlan, eliding AsyncExitStack when no generator dependencies exist."""
    if not plan.nodes:
        return {}

    cache: dict[tuple[Any, tuple[str, ...]], Any] = {}
    overrides = dependency_overrides or {}

    for node in plan.nodes:
        if node.use_cache and node.cache_key in cache:
            continue

        target_call = overrides.get(node.call, node.call)
        kwargs: dict[str, Any] = {}
        if node.request_param_name is not None:
            kwargs[node.request_param_name] = request
        for p_name in node.path_param_names:
            if p_name in path_params:
                kwargs[p_name] = path_params[p_name]
        for q_name, converter, default_val in node.query_param_names:
            if q_name in query_params:
                try:
                    kwargs[q_name] = converter(query_params[q_name])
                except ValueError as exc:
                    raise RequestParamValidationError(
                        [
                            {
                                "type": "value_error",
                                "loc": ["query", q_name],
                                "msg": str(exc),
                                "input": query_params[q_name],
                            }
                        ]
                    ) from exc
            elif default_val is not UNSET_DEFAULT:
                kwargs[q_name] = default_val
            else:
                raise RequestParamValidationError(
                    [
                        {
                            "type": "missing",
                            "loc": ["query", q_name],
                            "msg": "Field required",
                            "input": None,
                        }
                    ]
                )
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
                val = await exit_stack.enter_async_context(_sync_cm_in_threadpool(sync_cm))
            else:
                val = exit_stack.enter_context(sync_cm)
        elif target_is_async:
            val = await target_call(**kwargs)
        elif _resolve_sync_to_thread(target_call, sync_to_thread):

            def _invoke_sync(fn: Callable[..., Any] = target_call, kw: dict[str, Any] = kwargs) -> Any:
                return fn(**kw)

            val = await anyio.to_thread.run_sync(_invoke_sync)
        else:
            val = target_call(**kwargs)

        cache[node.cache_key] = val

    return {param_name: cache[cache_key] for param_name, cache_key in plan.root_dep_params}


def _field_param_is_unsupported(field: Any, *, is_body: bool = False, is_path: bool = False) -> bool:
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
        if is_collection_annotation(ann):
            return True
        if unwrap_optional_scalar_converter(ann) is None:
            return True
    return False


def _dependant_has_unsupported_params(dep: Any) -> bool:
    if (
        getattr(dep, "header_params", None)
        or getattr(dep, "cookie_params", None)
        or getattr(dep, "response_param_name", None)
        or getattr(dep, "background_tasks_param_name", None)
        or getattr(dep, "websocket_param_name", None)
        or getattr(dep, "http_connection_param_name", None)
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


@contextlib.asynccontextmanager
async def _sync_cm_in_threadpool(sync_cm: contextlib.AbstractContextManager[Any]) -> AsyncGenerator[Any]:
    value = await anyio.to_thread.run_sync(sync_cm.__enter__)
    try:
        yield value
    except BaseException as exc:
        suppressed = await anyio.to_thread.run_sync(sync_cm.__exit__, type(exc), exc, exc.__traceback__)
        if not suppressed:
            raise
    else:
        await anyio.to_thread.run_sync(sync_cm.__exit__, None, None, None)
