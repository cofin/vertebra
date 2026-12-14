"""Schema hydration, recursive dictionary key transformation, and scalar value coercion."""

import threading
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from datetime import date, datetime, time
from decimal import Decimal
from pathlib import Path
from types import GenericAlias, UnionType
from typing import (
    TYPE_CHECKING,
    Annotated,
    Any,
    Final,
    TypeAliasType,
    Union,
    cast,
    get_args,
    get_origin,
    get_type_hints,
    overload,
)
from uuid import UUID

import msgspec

if TYPE_CHECKING:
    from typing_extensions import TypeForm

from vertebra.utils.serializers._pydantic import (
    get_pydantic_list_adapter,
    get_pydantic_type_adapter,
    get_pydantic_validator,
    has_pydantic_core_schema,
    is_pydantic_schema_type,
)
from vertebra.utils.type_guards import (
    dataclass_to_dict,
    is_attrs_schema,
    is_dataclass,
    is_dataclass_instance,
    is_msgspec_struct,
    is_msgspec_struct_type,
    is_pydantic_model,
    is_pydantic_model_type,
    is_typed_dict,
    unwrap_type_alias,
)

__all__ = (
    "can_vectorcall_hydrate_schema",
    "to_schema",
    "to_value_type",
    "transform_dict_keys",
)

_SCHEMA_CACHE_MAX_SIZE = 1024
_NULLABLE_UNION_ARG_COUNT = 2
_MAPPING_TYPE_ARG_COUNT = 2
_MISSING: Final[object] = object()
_SEQUENCE_ORIGINS: frozenset[Any] = frozenset({list, tuple, set, frozenset, Sequence, Collection, Iterable})
_SCALAR_PASSTHROUGH_TYPES: frozenset[type[Any]] = frozenset({str, int, float, bool, bytes, type(None)})

type _MsgspecFieldPlan = tuple[
    tuple[tuple[str, str, Any], ...],
    frozenset[str],
    frozenset[str],
    bool,
    bool,
    bool,
    Any,
]
type _HydratorPair = tuple[Callable[[Any], Any], Callable[[Sequence[Any]], list[Any]]]

_MSGSPEC_FIELD_CACHE_LOCK: Final[threading.Lock] = threading.Lock()
_MSGSPEC_FIELD_CACHE: dict[type[Any], _MsgspecFieldPlan] = {}
_HYDRATOR_CACHE_LOCK: Final[threading.Lock] = threading.Lock()
_HYDRATOR_CACHE: dict[tuple[Any, bool], _HydratorPair] = {}
_VECTORCALL_ELIGIBLE_LOCK: Final[threading.Lock] = threading.Lock()
_VECTORCALL_ELIGIBLE_CACHE: dict[type[Any], bool] = {}


def transform_dict_keys(data: Any, converter: Callable[[str], str]) -> Any:
    """Recursively transform dictionary keys across nested mappings, lists, and tuples."""
    if type(data) in _SCALAR_PASSTHROUGH_TYPES:
        return data
    return _transform_dict_keys_cached(data, converter, {})


@overload
def to_schema(data: Any, *, schema_type: None = None, normalize_nested: bool = False) -> Any: ...


@overload
def to_schema[T](data: Sequence[Any], *, schema_type: "TypeForm[T]", normalize_nested: bool = False) -> list[T]: ...


@overload
def to_schema[T](data: Any, *, schema_type: "TypeForm[T]", normalize_nested: bool = False) -> T: ...


@overload
def to_schema(data: Sequence[Any], *, schema_type: Any, normalize_nested: bool = False) -> list[Any]: ...


@overload
def to_schema(data: Any, *, schema_type: Any = None, normalize_nested: bool = False) -> Any: ...


def to_schema(data: Any, *, schema_type: Any = None, normalize_nested: bool = False) -> Any:
    """Convert a dictionary or sequence of dictionaries into ``schema_type``.

    Supports ``msgspec.Struct`` (including ``rename='camel'``, ``'kebab'``, ``'pascal'``,
    callable ``rename``, and per-field ``msgspec.field(name=...)``), standard library
    ``dataclasses``, ``TypedDict``, ``Pydantic`` models, and ``attrs`` classes.

    Args:
        data: Input mapping, object, or sequence of rows to hydrate.
        schema_type: Target schema class. Returns ``data`` unchanged when ``None``.
        normalize_nested: Accept Python field names inside nested ``msgspec.Struct``
            fields from trusted SQL projections. Defaults to ``False``.

    Returns:
        Hydrated instance or list of hydrated instances matching ``schema_type``.
    """
    if schema_type is None or data is None:
        return data

    single_fn, batch_fn = _resolve_schema_hydrator(schema_type, normalize_nested)
    if _is_sequence_input(data):
        return batch_fn(data)
    return single_fn(data)


def can_vectorcall_hydrate_schema(schema_type: Any) -> bool:
    """Return True when ``schema_type`` can bypass ``msgspec.convert`` via C-API vectorcall."""
    if not isinstance(schema_type, type) or is_typed_dict(schema_type):
        return False
    if (
        get_pydantic_validator(schema_type) is not None
        or is_pydantic_model_type(schema_type)
        or hasattr(schema_type, "__get_pydantic_core_schema__")
    ):
        return False

    global _VECTORCALL_ELIGIBLE_CACHE
    try:
        cached = _VECTORCALL_ELIGIBLE_CACHE.get(schema_type)
    except TypeError:
        return _compute_vectorcall_eligible(schema_type)
    if cached is not None:
        return cached

    eligible = _compute_vectorcall_eligible(schema_type)
    with _VECTORCALL_ELIGIBLE_LOCK:
        existing = _VECTORCALL_ELIGIBLE_CACHE.get(schema_type)
        if existing is not None:
            return existing
        _VECTORCALL_ELIGIBLE_CACHE = _bounded_copy_insert(
            _VECTORCALL_ELIGIBLE_CACHE,
            schema_type,
            eligible,
            _SCHEMA_CACHE_MAX_SIZE,
        )
    return eligible


@overload
def to_value_type[T](value: Any, value_type: "TypeForm[T]") -> T: ...


@overload
def to_value_type(value: Any, value_type: Any) -> Any: ...


def to_value_type(value: Any, value_type: Any) -> Any:
    """Coerce a raw scalar or mapping value into ``value_type``."""
    if value is None:
        return value
    runtime_type: Any = value_type
    if runtime_type is Any or runtime_type is object:
        return value

    if is_typed_dict(value_type):
        return _convert_typed_dict(value, value_type)

    if isinstance(runtime_type, type):
        try:
            if isinstance(value, runtime_type):
                return value
        except TypeError:
            pass

    if is_msgspec_struct_type(value_type):
        return _resolve_schema_hydrator(value_type, False)[0](value)

    if (
        is_dataclass(value_type)
        or is_pydantic_model(value_type)
        or is_attrs_schema(value_type)
        or is_pydantic_schema_type(value_type)
    ):
        return _resolve_schema_hydrator(value_type, False)[0](value)

    if value_type is bool:
        if isinstance(value, str):
            lowered = value.strip().lower()
            if lowered in {"1", "true", "yes", "on", "t", "y"}:
                return True
            if lowered in {"0", "false", "no", "off", "f", "n", ""}:
                return False
        return bool(value)

    raw_value: Any = value
    if value_type is int:
        return int(raw_value)
    if value_type is float:
        return float(raw_value)
    if value_type is str:
        return str(value)
    if value_type is bytes:
        if isinstance(value, str):
            return value.encode("utf-8")
        return bytes(raw_value)
    if value_type is Decimal:
        return Decimal(str(value))
    if value_type is UUID:
        return UUID(str(value))
    if value_type is Path:
        return Path(str(value))
    if value_type is datetime and isinstance(value, str):
        return datetime.fromisoformat(value)
    if value_type is date and isinstance(value, str):
        return date.fromisoformat(value)
    if value_type is time and isinstance(value, str):
        return time.fromisoformat(value)

    return msgspec.convert(value, type=value_type, strict=False)


def _transform_dict_keys_cached(
    data: Any,
    converter: Callable[[str], str],
    key_cache: dict[str, str],
) -> Any:
    """Transform dictionary keys recursively while skipping scalar recursion and caching converted keys."""
    data_type = type(data)
    if data_type in _SCALAR_PASSTHROUGH_TYPES:
        return data
    if data_type is dict or isinstance(data, Mapping):
        out: dict[Any, Any] = {}
        for k, v in data.items():
            if type(k) is str:
                new_key: Any = key_cache.get(k)
                if new_key is None:
                    new_key = converter(k)
                    key_cache[k] = new_key
            elif isinstance(k, str):
                new_key = converter(k)
            else:
                new_key = k
            out[new_key] = (
                v if type(v) in _SCALAR_PASSTHROUGH_TYPES else _transform_dict_keys_cached(v, converter, key_cache)
            )
        return out
    if data_type is list:
        return [
            item if type(item) in _SCALAR_PASSTHROUGH_TYPES else _transform_dict_keys_cached(item, converter, key_cache)
            for item in data
        ]
    if data_type is tuple:
        return tuple(
            item if type(item) in _SCALAR_PASSTHROUGH_TYPES else _transform_dict_keys_cached(item, converter, key_cache)
            for item in data
        )
    return data


def _is_sequence_input(value: Any) -> bool:
    """Return True for non-string, non-bytes, non-mapping sequences."""
    value_type = type(value)
    if value_type is list or value_type is tuple:
        return True
    if value_type is dict or value_type is str or value_type is bytes:
        return False
    return isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray, memoryview, Mapping))


def _bounded_copy_insert[K, V](cache: dict[K, V], key: K, value: V, max_size: int) -> dict[K, V]:
    """Return a copy-on-write snapshot of ``cache`` with FIFO eviction at ``max_size``."""
    updated = dict(cache)
    while len(updated) >= max_size:
        updated.pop(next(iter(updated)), None)
    updated[key] = value
    return updated


def _compute_vectorcall_eligible(schema_type: type[Any]) -> bool:
    """Compute vectorcall hydration eligibility for non-Pydantic, non-TypedDict classes."""
    if is_msgspec_struct_type(schema_type):
        return _msgspec_field_plan(schema_type)[3]
    if is_dataclass(schema_type) or is_attrs_schema(schema_type):
        return not _has_nested_schema_fields(schema_type)
    return True


def _resolve_schema_hydrator(schema_type: Any, normalize_nested: bool) -> _HydratorPair:
    """Return cached ``(single_fn, batch_fn)`` hydrators for ``(schema_type, normalize_nested)``."""
    global _HYDRATOR_CACHE
    cache_key = (schema_type, normalize_nested)
    try:
        cached = _HYDRATOR_CACHE.get(cache_key)
    except TypeError:
        return _compile_schema_hydrator(schema_type, normalize_nested)
    if cached is not None:
        return cached

    compiled = _compile_schema_hydrator(schema_type, normalize_nested)
    with _HYDRATOR_CACHE_LOCK:
        existing = _HYDRATOR_CACHE.get(cache_key)
        if existing is not None:
            return existing
        _HYDRATOR_CACHE = _bounded_copy_insert(
            _HYDRATOR_CACHE,
            cache_key,
            compiled,
            _SCHEMA_CACHE_MAX_SIZE,
        )
    return compiled


def _compile_schema_hydrator(schema_type: Any, normalize_nested: bool) -> _HydratorPair:
    """Compile specialized single and batch hydrator callables for ``schema_type``."""
    if is_msgspec_struct_type(schema_type):
        return _compile_msgspec_hydrator(schema_type, normalize_nested=normalize_nested)

    if is_typed_dict(schema_type):
        return _compile_typed_dict_hydrator(schema_type)

    validator = get_pydantic_validator(schema_type)
    if validator is not None or is_pydantic_schema_type(schema_type):
        return _compile_pydantic_hydrator(schema_type, validator)

    if is_dataclass(schema_type) or is_attrs_schema(schema_type):
        return _compile_dataclass_or_attrs_hydrator(schema_type)

    return _compile_fallback_hydrator(schema_type)


def _compile_msgspec_hydrator(schema_type: type[Any], *, normalize_nested: bool) -> _HydratorPair:
    """Compile single and batch hydrators for a ``msgspec.Struct`` type."""
    plan = _msgspec_field_plan(schema_type)
    has_renames = plan[4]
    has_nested_struct = plan[5]
    list_type: Any = plan[6]
    use_direct_fast_path = not has_renames and (not normalize_nested or not has_nested_struct)

    def _hydrate_single_msgspec(item: Any) -> Any:
        if use_direct_fast_path:
            try:
                return msgspec.convert(item, type=schema_type, strict=False, from_attributes=True)
            except msgspec.ValidationError:
                pass
        transformed = _normalize_msgspec_struct(item, schema_type, normalize_nested=normalize_nested, plan=plan)
        return msgspec.convert(transformed, type=schema_type, strict=False, from_attributes=True)

    def _hydrate_batch_msgspec(items: Sequence[Any]) -> list[Any]:
        if not items:
            return []
        if use_direct_fast_path:
            try:
                return cast("list[Any]", msgspec.convert(items, type=list_type, strict=False, from_attributes=True))
            except msgspec.ValidationError:
                pass
        transformed = [
            _normalize_msgspec_struct(item, schema_type, normalize_nested=normalize_nested, plan=plan) for item in items
        ]
        return cast("list[Any]", msgspec.convert(transformed, type=list_type, strict=False, from_attributes=True))

    return _hydrate_single_msgspec, _hydrate_batch_msgspec


def _compile_typed_dict_hydrator(schema_type: Any) -> _HydratorPair:
    """Compile single and batch hydrators for a ``TypedDict`` target."""
    declared_keys: frozenset[str] = getattr(schema_type, "__required_keys__", frozenset()) | getattr(
        schema_type, "__optional_keys__", frozenset()
    )
    list_type: Any = GenericAlias(list, (schema_type,))

    def _hydrate_single_typed_dict(item: Any) -> Any:
        return _convert_typed_dict(item, schema_type, declared_keys=declared_keys)

    def _hydrate_batch_typed_dict(items: Sequence[Any]) -> list[Any]:
        if not items:
            return []
        if all(type(item) is dict for item in items):
            return cast("list[Any]", msgspec.convert(items, type=list_type, strict=False, from_attributes=True))
        return [_convert_typed_dict(item, schema_type, declared_keys=declared_keys) for item in items]

    return _hydrate_single_typed_dict, _hydrate_batch_typed_dict


def _compile_pydantic_hydrator(schema_type: Any, validator: Any | None) -> _HydratorPair:
    """Compile single and batch hydrators for Pydantic models, dataclasses, compound, and custom schema types."""
    list_validate: Callable[[Any], list[Any]] | None = None

    def _hydrate_batch_pydantic(items: Sequence[Any]) -> list[Any]:
        nonlocal list_validate
        if not items:
            return []
        validate = list_validate
        if validate is None:
            validate = cast("Callable[[Any], list[Any]]", get_pydantic_list_adapter(schema_type).validate_python)
            list_validate = validate
        return validate(items)

    if validator is not None:

        def _hydrate_single_validator(item: Any) -> Any:
            if isinstance(item, schema_type):
                return item
            return validator.validate_python(item)

        return _hydrate_single_validator, _hydrate_batch_pydantic

    single_validate: Callable[[Any], Any] | None = None
    is_type = isinstance(schema_type, type)

    def _hydrate_single_adapter(item: Any) -> Any:
        nonlocal single_validate
        if is_type:
            try:
                if isinstance(item, schema_type):
                    return item
            except TypeError:
                pass
        validate = single_validate
        if validate is None:
            validate = cast("Callable[[Any], Any]", get_pydantic_type_adapter(schema_type).validate_python)
            single_validate = validate
        return validate(item)

    return _hydrate_single_adapter, _hydrate_batch_pydantic


def _compile_dataclass_or_attrs_hydrator(schema_type: type[Any]) -> _HydratorPair:
    """Compile flat constructor fast paths or nested ``msgspec.convert`` hydrators for dataclasses and attrs."""
    if not _has_nested_schema_fields(schema_type):

        def _hydrate_single_flat(item: Any) -> Any:
            if isinstance(item, schema_type):
                return item
            if isinstance(item, Mapping):
                return schema_type(**item)
            return msgspec.convert(item, type=schema_type, strict=False, from_attributes=True)

        def _hydrate_batch_flat(items: Sequence[Any]) -> list[Any]:
            if not items:
                return []
            return [_hydrate_single_flat(item) for item in items]

        return _hydrate_single_flat, _hydrate_batch_flat

    list_type: Any = GenericAlias(list, (schema_type,))

    def _hydrate_single_nested(item: Any) -> Any:
        if isinstance(item, schema_type):
            return item
        return msgspec.convert(item, type=schema_type, strict=False, from_attributes=True)

    def _hydrate_batch_nested(items: Sequence[Any]) -> list[Any]:
        if not items:
            return []
        return cast("list[Any]", msgspec.convert(items, type=list_type, strict=False, from_attributes=True))

    return _hydrate_single_nested, _hydrate_batch_nested


def _compile_fallback_hydrator(schema_type: Any) -> _HydratorPair:
    """Compile single and batch hydrators for plain custom classes and generic type targets."""
    is_plain_class = isinstance(schema_type, type) and get_origin(schema_type) is None
    if is_plain_class:

        def _hydrate_single_plain(item: Any) -> Any:
            try:
                if isinstance(item, schema_type):
                    return item
            except TypeError:
                pass
            if isinstance(item, Mapping):
                return schema_type(**item)
            return msgspec.convert(item, type=schema_type, strict=False)

        def _hydrate_batch_plain(items: Sequence[Any]) -> list[Any]:
            if not items:
                return []
            return [_hydrate_single_plain(item) for item in items]

        return _hydrate_single_plain, _hydrate_batch_plain

    list_type: Any = GenericAlias(list, (schema_type,))

    def _hydrate_single_generic(item: Any) -> Any:
        return msgspec.convert(item, type=schema_type, strict=False)

    def _hydrate_batch_generic(items: Sequence[Any]) -> list[Any]:
        if not items:
            return []
        return cast("list[Any]", msgspec.convert(items, type=list_type, strict=False))

    return _hydrate_single_generic, _hydrate_batch_generic


def _normalize_msgspec_struct(
    data: Any,
    schema_type: type[Any],
    *,
    normalize_nested: bool,
    plan: _MsgspecFieldPlan | None = None,
) -> Any:
    """Map top-level Python field names onto encoded Struct field names with optional nested recursion."""
    if type(data) is not dict and (isinstance(data, schema_type) or not isinstance(data, Mapping)):
        return data

    fields, python_names, encoded_names, _, _, _, _ = plan if plan is not None else _msgspec_field_plan(schema_type)
    normalized: dict[Any, Any] = {
        key: value for key, value in data.items() if key not in python_names and key not in encoded_names
    }
    for name, encode_name, _ in fields:
        if encode_name in data:
            normalized[encode_name] = data[encode_name]
        elif name in data:
            normalized[encode_name] = data[name]

    if normalize_nested:
        for _, encode_name, field_type in fields:
            if encode_name in normalized:
                normalized[encode_name] = _normalize_msgspec_input(normalized[encode_name], field_type)

    return normalized


def _normalize_msgspec_input(data: Any, target_type: Any) -> Any:
    """Recursively normalize nested ``msgspec.Struct`` fields along declared container annotations."""
    unwrapped = _unwrap_msgspec_target(target_type)
    if unwrapped is None:
        return data

    if is_msgspec_struct_type(unwrapped):
        return _normalize_msgspec_struct(data, unwrapped, normalize_nested=True)

    origin = get_origin(unwrapped)
    args = get_args(unwrapped)
    if origin is None or not args:
        return data

    if _is_mapping_origin(origin):
        if not isinstance(data, Mapping) or len(args) < _MAPPING_TYPE_ARG_COUNT:
            return data
        value_type = args[1]
        return {key: _normalize_msgspec_input(value, value_type) for key, value in data.items()}

    if origin in _SEQUENCE_ORIGINS or (isinstance(origin, type) and issubclass(origin, (Sequence, set, frozenset))):
        if isinstance(data, (str, bytes, bytearray, memoryview, Mapping)) or not isinstance(data, Iterable):
            return data
        if origin is tuple and len(args) > 1 and args[1] is not Ellipsis:
            return [
                _normalize_msgspec_input(value, args[index]) if index < len(args) else value
                for index, value in enumerate(data)
            ]
        item_type = next(iter(args), Any)
        return [_normalize_msgspec_input(value, item_type) for value in data]

    return data


def _unwrap_msgspec_target(target_type: Any) -> Any:
    """Unwrap ``Annotated`` and single-target ``Optional`` unions, returning ``None`` on multi-branch unions."""
    while get_origin(target_type) is Annotated:
        annotated_args = get_args(target_type)
        if not annotated_args:
            break
        target_type = next(iter(annotated_args), Any)

    origin = get_origin(target_type)
    if origin is Union or origin is UnionType:
        args = get_args(target_type)
        non_null = tuple(arg for arg in args if arg is not type(None))
        if len(args) == _NULLABLE_UNION_ARG_COUNT and len(non_null) == 1:
            return _unwrap_msgspec_target(next(iter(non_null)))
        return None

    return target_type


def _is_mapping_origin(origin: Any) -> bool:
    """Return True when ``origin`` is ``dict`` or a ``Mapping`` subclass."""
    return origin is dict or (isinstance(origin, type) and issubclass(origin, Mapping))


def _contains_nested_schema(target_type: Any, seen: set[int] | None = None) -> bool:
    """Return True when ``target_type`` references a nested schema type directly or inside containers/unions."""
    if seen is None:
        seen = set()
    raw_id = id(target_type)
    if raw_id in seen:
        return False
    seen.add(raw_id)

    current = target_type
    while True:
        if isinstance(current, TypeAliasType):
            unwrapped = unwrap_type_alias(current)
            if unwrapped is current:
                return True
            current = unwrapped
            continue
        if get_origin(current) is Annotated:
            annotated_args = get_args(current)
            if not annotated_args:
                break
            current = annotated_args[0]
            continue
        break

    current_id = id(current)
    if current_id != raw_id:
        if current_id in seen:
            return False
        seen.add(current_id)

    if (
        is_msgspec_struct_type(current)
        or is_dataclass(current)
        or is_attrs_schema(current)
        or is_typed_dict(current)
        or is_pydantic_model_type(current)
        or has_pydantic_core_schema(current)
        or is_pydantic_schema_type(current)
    ):
        return True

    args = get_args(current)
    return any(_contains_nested_schema(arg, seen) for arg in args if arg is not type(None) and arg is not Ellipsis)


def _has_nested_schema_fields(schema_type: type[Any]) -> bool:
    """Return True when a dataclass or attrs class has nested schema fields or unresolvable hints."""
    try:
        hints = get_type_hints(schema_type, include_extras=True)
    except (NameError, TypeError):
        return True
    if any(_contains_nested_schema(hint) for hint in hints.values()):
        return True
    attrs_attrs = getattr(schema_type, "__attrs_attrs__", None)
    if attrs_attrs is not None:
        for attr_field in attrs_attrs:
            attr_type = getattr(attr_field, "type", None)
            if isinstance(attr_type, str):
                if attr_field.name not in hints:
                    return True
            elif attr_type is not None and _contains_nested_schema(attr_type):
                return True
    return False


def _msgspec_field_plan(schema_type: type[Any]) -> _MsgspecFieldPlan:
    """Compile and cache field metadata and batch conversion type for ``schema_type``."""
    global _MSGSPEC_FIELD_CACHE
    cached = _MSGSPEC_FIELD_CACHE.get(schema_type)
    if cached is not None:
        return cached

    try:
        fields = tuple(
            (field.name, field.encode_name, field.type) for field in msgspec.structs.fields(cast("Any", schema_type))
        )
        has_renames = any(name != encode_name for name, encode_name, _ in fields)
        has_nested_struct = any(_contains_nested_schema(field_type) for _, _, field_type in fields)
        vectorcall_safe = not has_renames and not has_nested_struct
    except (NameError, TypeError):
        raw_names = tuple(getattr(schema_type, "__struct_fields__", ()))
        raw_encoded = tuple(getattr(schema_type, "__struct_encode_fields__", ()))
        fields = tuple((name, encoded, Any) for name, encoded in zip(raw_names, raw_encoded, strict=False))
        has_renames = any(name != encode_name for name, encode_name, _ in fields)
        has_nested_struct = True
        vectorcall_safe = False

    python_names = frozenset(field[0] for field in fields)
    encoded_names = frozenset(field[1] for field in fields)
    list_type: Any = GenericAlias(list, (schema_type,))
    plan: _MsgspecFieldPlan = (
        fields,
        python_names,
        encoded_names,
        vectorcall_safe,
        has_renames,
        has_nested_struct,
        list_type,
    )
    with _MSGSPEC_FIELD_CACHE_LOCK:
        existing = _MSGSPEC_FIELD_CACHE.get(schema_type)
        if existing is not None:
            return existing
        _MSGSPEC_FIELD_CACHE = _bounded_copy_insert(
            _MSGSPEC_FIELD_CACHE,
            schema_type,
            plan,
            _SCHEMA_CACHE_MAX_SIZE,
        )
    return plan


def _convert_typed_dict(
    item: Any,
    schema_type: Any,
    *,
    declared_keys: frozenset[str] | None = None,
) -> Any:
    """Validate and coerce ``item`` into a ``TypedDict`` via ``msgspec.convert``."""
    if isinstance(item, Mapping):
        return msgspec.convert(item, type=schema_type, strict=False, from_attributes=True)
    if is_msgspec_struct(item):
        return msgspec.convert(msgspec.to_builtins(item), type=schema_type, strict=False, from_attributes=True)
    if is_dataclass_instance(item):
        return msgspec.convert(dataclass_to_dict(item), type=schema_type, strict=False, from_attributes=True)

    resolved_keys = (
        declared_keys
        if declared_keys is not None
        else (
            getattr(schema_type, "__required_keys__", frozenset())
            | getattr(schema_type, "__optional_keys__", frozenset())
        )
    )
    extracted: dict[str, Any] = {}
    for key in resolved_keys:
        attr_val = getattr(item, key, _MISSING)
        if attr_val is not _MISSING:
            extracted[key] = attr_val

    if extracted:
        return msgspec.convert(extracted, type=schema_type, strict=False, from_attributes=True)

    if isinstance(item, Iterable) and not isinstance(item, (str, bytes, bytearray, memoryview)):
        try:
            mapped = dict(item)
        except (TypeError, ValueError):
            mapped = None
        if mapped is not None:
            return msgspec.convert(mapped, type=schema_type, strict=False, from_attributes=True)

    if not isinstance(item, type) and (hasattr(item, "__dict__") or getattr(type(item), "__slots__", None) is not None):
        return msgspec.convert(extracted, type=schema_type, strict=False, from_attributes=True)

    return msgspec.convert(item, type=schema_type, strict=False, from_attributes=True)
