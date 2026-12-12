"""Schema hydration, recursive dictionary key transformation, and scalar value coercion."""

from __future__ import annotations

import threading
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from datetime import date, datetime, time
from decimal import Decimal
from pathlib import Path
from types import GenericAlias, UnionType
from typing import TYPE_CHECKING, Annotated, Any, Final, Union, cast, get_args, get_origin, overload
from uuid import UUID

import msgspec

if TYPE_CHECKING:
    from typing_extensions import TypeForm

from vertebra.utils.type_guards import (
    dataclass_to_dict,
    is_attrs_schema,
    is_dataclass,
    is_dataclass_instance,
    is_msgspec_struct,
    is_msgspec_struct_type,
    is_pydantic_model,
    is_typed_dict,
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
_MSGSPEC_FIELD_CACHE_LOCK: Final[threading.Lock] = threading.Lock()
_MSGSPEC_FIELD_CACHE: dict[type[Any], _MsgspecFieldPlan] = {}


def transform_dict_keys(data: Any, converter: Callable[[str], str]) -> Any:
    """Recursively transform dictionary keys across nested mappings, lists, and tuples."""
    if type(data) in _SCALAR_PASSTHROUGH_TYPES:
        return data
    return _transform_dict_keys_cached(data, converter, {})


@overload
def to_schema(data: Any, *, schema_type: None = None, normalize_nested: bool = False) -> Any: ...


@overload
def to_schema[T](data: Sequence[Any], *, schema_type: TypeForm[T], normalize_nested: bool = False) -> list[T]: ...


@overload
def to_schema[T](data: Any, *, schema_type: TypeForm[T], normalize_nested: bool = False) -> T: ...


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

    is_batch = _is_sequence_input(data)
    if is_msgspec_struct_type(schema_type):
        return _convert_msgspec(data, schema_type, is_batch=is_batch, normalize_nested=normalize_nested)

    if is_batch:
        return [_hydrate_single_schema(item, schema_type) for item in data]

    return _hydrate_single_schema(data, schema_type)


def can_vectorcall_hydrate_schema(schema_type: Any) -> bool:
    """Return True when ``schema_type`` can bypass ``msgspec.convert`` via C-API vectorcall."""
    if not isinstance(schema_type, type) or is_typed_dict(schema_type):
        return False
    if not is_msgspec_struct_type(schema_type):
        return True
    return _msgspec_field_plan(schema_type)[3]


@overload
def to_value_type[T](value: Any, value_type: TypeForm[T]) -> T: ...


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
        return _convert_msgspec(value, value_type, is_batch=False, normalize_nested=False)

    if is_dataclass(value_type) or is_pydantic_model(value_type) or is_attrs_schema(value_type):
        return _hydrate_single_schema(value, value_type)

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


def _convert_msgspec(
    data: Any,
    schema_type: type[Any],
    *,
    is_batch: bool,
    normalize_nested: bool,
) -> Any:
    """Normalize declared ``msgspec.Struct`` field names and convert with ``msgspec.convert``."""
    plan = _msgspec_field_plan(schema_type)
    has_renames = plan[4]
    has_nested_struct = plan[5]
    target_type: Any = plan[6] if is_batch else schema_type
    if not has_renames and (not normalize_nested or not has_nested_struct):
        try:
            return msgspec.convert(data, type=target_type, strict=False, from_attributes=True)
        except msgspec.ValidationError:
            pass
    transformed = (
        [_normalize_msgspec_struct(item, schema_type, normalize_nested=normalize_nested, plan=plan) for item in data]
        if is_batch
        else _normalize_msgspec_struct(data, schema_type, normalize_nested=normalize_nested, plan=plan)
    )
    return msgspec.convert(transformed, type=target_type, strict=False, from_attributes=True)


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


def _contains_msgspec_struct(target_type: Any) -> bool:
    """Return True when ``target_type`` references a ``msgspec.Struct`` directly or inside containers/unions."""
    while get_origin(target_type) is Annotated:
        annotated_args = get_args(target_type)
        if not annotated_args:
            break
        target_type = next(iter(annotated_args), Any)
    if is_msgspec_struct_type(target_type):
        return True
    args = get_args(target_type)
    return any(_contains_msgspec_struct(arg) for arg in args if arg is not type(None) and arg is not Ellipsis)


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
        has_nested_struct = any(_contains_msgspec_struct(field_type) for _, _, field_type in fields)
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
        updated = dict(_MSGSPEC_FIELD_CACHE)
        while len(updated) >= _SCHEMA_CACHE_MAX_SIZE:
            updated.pop(next(iter(updated)), None)
        updated[schema_type] = plan
        _MSGSPEC_FIELD_CACHE = updated
    return plan


def _convert_typed_dict(item: Any, schema_type: Any) -> Any:
    """Validate and coerce ``item`` into a ``TypedDict`` via ``msgspec.convert``."""
    if isinstance(item, Mapping):
        return msgspec.convert(item, type=schema_type, strict=False, from_attributes=True)
    if is_msgspec_struct(item):
        return msgspec.convert(msgspec.to_builtins(item), type=schema_type, strict=False, from_attributes=True)
    if is_dataclass_instance(item):
        return msgspec.convert(dataclass_to_dict(item), type=schema_type, strict=False, from_attributes=True)

    declared_keys: frozenset[str] = getattr(schema_type, "__required_keys__", frozenset()) | getattr(
        schema_type, "__optional_keys__", frozenset()
    )
    extracted: dict[str, Any] = {}
    for key in declared_keys:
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


def _hydrate_single_schema(item: Any, schema_type: Any) -> Any:
    """Hydrate a single row or mapping into a non-Struct ``schema_type``."""
    if is_typed_dict(schema_type):
        return _convert_typed_dict(item, schema_type)

    if isinstance(schema_type, type):
        try:
            if isinstance(item, schema_type):
                return item
        except TypeError:
            pass

    if is_dataclass(schema_type):
        if isinstance(item, Mapping):
            return schema_type(**item)
        return msgspec.convert(item, type=schema_type, strict=False)

    if is_pydantic_model(schema_type):
        model_validate = getattr(schema_type, "model_validate", None)
        if callable(model_validate):
            return model_validate(item)
        pydantic_cls = cast("Callable[..., Any]", schema_type)
        if isinstance(item, Mapping):
            return pydantic_cls(**item)
        return pydantic_cls(item)

    if is_attrs_schema(schema_type) and isinstance(item, Mapping):
        return schema_type(**item)

    if isinstance(item, Mapping) and callable(schema_type) and get_origin(schema_type) is None:
        return schema_type(**item)

    return msgspec.convert(item, type=schema_type, strict=False)
