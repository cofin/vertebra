"""Type guard functions and structural protocols for runtime type checking in Vertebra."""

import functools
import inspect
import operator
import sys
import types
from collections.abc import Mapping
from dataclasses import Field
from dataclasses import fields as dataclasses_fields
from dataclasses import is_dataclass as dataclasses_is_dataclass
from typing import (
    TYPE_CHECKING,
    Annotated,
    Any,
    TypeAliasType,
    TypeGuard,
    Union,
    cast,
    get_args,
    get_origin,
    is_typeddict,
)

import msgspec

from vertebra import typing as vertebra_typing
from vertebra.typing import (
    ATTRS_INSTALLED,
    PYDANTIC_INSTALLED,
    UNSET,
    DataclassProtocol,
    Empty,
)

if TYPE_CHECKING:
    from vertebra.typing import BaseModel

__all__ = (
    "dataclass_to_dict",
    "expand_type_alias",
    "extract_dataclass_fields",
    "is_async_callable",
    "is_async_generator_callable",
    "is_attrs_instance",
    "is_attrs_schema",
    "is_coroutine_callable",
    "is_dataclass",
    "is_dataclass_instance",
    "is_dict",
    "is_generator_callable",
    "is_msgspec_struct",
    "is_msgspec_struct_type",
    "is_pydantic_model",
    "is_pydantic_model_type",
    "is_schema",
    "is_schema_or_dict",
    "is_typed_dict",
    "substitute_type_params",
    "unwrap_type_alias",
)


def substitute_type_params(annotation: Any, mapping: Mapping[Any, Any]) -> Any:
    """Substitute bound ``TypeVar`` instances inside ``annotation`` while preserving wrappers and metadata."""
    if not mapping:
        return annotation
    if isinstance(annotation, list):
        return [substitute_type_params(item, mapping) for item in annotation]
    try:
        if annotation in mapping:
            return mapping[annotation]
    except TypeError:
        pass
    origin = get_origin(annotation)
    if origin is None:
        return annotation
    args = get_args(annotation)
    if not args:
        return annotation
    if origin is Annotated:
        inner = args[0]
        new_inner = substitute_type_params(inner, mapping)
        if new_inner is inner:
            return annotation
        return cast("Any", Annotated)[(new_inner, *args[1:])]
    if origin is Union or origin is types.UnionType:
        new_args = tuple(substitute_type_params(arg, mapping) for arg in args)
        if all(new_arg is old_arg for new_arg, old_arg in zip(new_args, args, strict=True)):
            return annotation
        try:
            return functools.reduce(operator.or_, new_args)
        except TypeError:
            return cast("Any", Union)[new_args]
    if len(args) == 2 and isinstance(args[0], list):
        new_param_types = [substitute_type_params(arg, mapping) for arg in args[0]]
        new_return = substitute_type_params(args[1], mapping)
        if new_return is args[1] and all(new_p is old_p for new_p, old_p in zip(new_param_types, args[0], strict=True)):
            return annotation
        return origin[new_param_types, new_return]
    new_args = tuple(substitute_type_params(arg, mapping) for arg in args)
    if all(new_arg is old_arg for new_arg, old_arg in zip(new_args, args, strict=True)):
        return annotation
    if len(new_args) == 1:
        return origin[new_args[0]]
    return origin[new_args]


def expand_type_alias(annotation: Any, seen_aliases: set[int]) -> Any:
    """Expand a PEP 695 ``TypeAliasType`` or parameterized alias application one step."""
    if isinstance(annotation, TypeAliasType):
        alias_id = id(annotation)
        if alias_id in seen_aliases:
            return annotation
        seen_aliases.add(alias_id)
        try:
            return annotation.__value__
        except NameError:
            return annotation

    origin = get_origin(annotation)
    if isinstance(origin, TypeAliasType):
        alias_id = id(origin)
        if alias_id in seen_aliases:
            return annotation
        seen_aliases.add(alias_id)
        type_params = origin.__type_params__
        args = get_args(annotation)
        try:
            value = origin.__value__
        except NameError:
            return annotation
        if type_params:
            param_map = dict(zip(type_params, args, strict=False))
            if value in param_map:
                return param_map[value]
            value_params: tuple[Any, ...] = getattr(value, "__parameters__", ())
            if value_params:
                ordered_args = tuple(param_map.get(param, param) for param in value_params)
                return value[ordered_args[0]] if len(ordered_args) == 1 else value[ordered_args]
            if len(type_params) == len(args):
                return substitute_type_params(value, param_map)
        return value

    return annotation


def unwrap_type_alias(annotation: Any) -> Any:
    """Resolve PEP 695 aliases until a cycle or a name unavailable at runtime."""
    if not isinstance(annotation, TypeAliasType):
        return annotation
    seen: set[int] = set()
    while isinstance(annotation, TypeAliasType):
        identity = id(annotation)
        if identity in seen:
            break
        seen.add(identity)
        try:
            annotation = annotation.__value__
        except NameError:
            break
    return annotation


def is_dataclass_instance(obj: Any) -> TypeGuard[DataclassProtocol]:
    """Check if an object is a dataclass instance (not a dataclass type)."""
    if isinstance(obj, type):
        return False
    return dataclasses_is_dataclass(obj)


def is_dataclass(obj: Any) -> TypeGuard[type[DataclassProtocol]]:
    """Check if an object is a dataclass type or instance."""
    return dataclasses_is_dataclass(obj)


def is_pydantic_model(obj: Any) -> TypeGuard["BaseModel"]:
    """Check if a value is a Pydantic BaseModel or Pydantic dataclass class or instance."""
    target = obj if isinstance(obj, type) else type(obj)
    if hasattr(target, "__pydantic_validator__"):
        return True
    if sys.modules.get("pydantic") is None or not PYDANTIC_INSTALLED:
        return False
    base_model = vertebra_typing.BaseModel
    if isinstance(obj, type):
        try:
            return issubclass(obj, base_model)
        except TypeError:
            return False
    return isinstance(obj, base_model)


def is_pydantic_model_type(obj: Any) -> TypeGuard[type["BaseModel"]]:
    """Check if ``obj`` is a Pydantic BaseModel subclass rather than an instance."""
    if not isinstance(obj, type):
        return False
    if hasattr(obj, "__pydantic_validator__"):
        return True
    if sys.modules.get("pydantic") is None or not PYDANTIC_INSTALLED:
        return False
    try:
        return issubclass(obj, vertebra_typing.BaseModel)
    except TypeError:
        return False


def is_msgspec_struct(obj: Any) -> TypeGuard[msgspec.Struct]:
    """Check if a value is a ``msgspec.Struct`` class or instance."""
    return isinstance(obj, msgspec.Struct) or (isinstance(obj, type) and issubclass(obj, msgspec.Struct))


def is_msgspec_struct_type(obj: Any) -> TypeGuard[type[msgspec.Struct]]:
    """Check if ``obj`` is a ``msgspec.Struct`` subclass rather than an instance."""
    return isinstance(obj, type) and issubclass(obj, msgspec.Struct)


def is_async_callable(fn: Any) -> bool:
    """Return True when ``fn`` (or its ``__call__`` method) is a coroutine function after unwrapping."""
    unwrapped = inspect.unwrap(fn)
    if inspect.iscoroutinefunction(unwrapped):
        return True
    if not isinstance(unwrapped, type) and callable(unwrapped):
        return inspect.iscoroutinefunction(inspect.unwrap(cast("Any", type(unwrapped)).__call__))
    return False


def is_coroutine_callable(obj: Any) -> bool:
    """Check if ``obj`` is an async coroutine function or callable object with an async ``__call__``."""
    if inspect.iscoroutinefunction(obj):
        return True
    if callable(obj) and not isinstance(obj, type):
        return inspect.iscoroutinefunction(cast("Any", type(obj)).__call__)
    return False


def is_async_generator_callable(obj: Any) -> bool:
    """Check if ``obj`` is an async generator function or callable object with an async generator ``__call__``."""
    if inspect.isasyncgenfunction(obj):
        return True
    if callable(obj) and not isinstance(obj, type):
        return inspect.isasyncgenfunction(cast("Any", type(obj)).__call__)
    return False


def is_generator_callable(obj: Any) -> bool:
    """Check if ``obj`` is a generator function or callable object with a generator ``__call__``."""
    if inspect.isgeneratorfunction(obj):
        return True
    if callable(obj) and not isinstance(obj, type):
        return inspect.isgeneratorfunction(cast("Any", type(obj)).__call__)
    return False


def is_attrs_instance(obj: Any) -> bool:
    """Check if a value is an ``attrs`` class instance."""
    if isinstance(obj, type):
        return False
    target = obj.__class__
    if hasattr(target, "__attrs_attrs__"):
        return True
    if sys.modules.get("attrs") is None or not ATTRS_INSTALLED:
        return False
    return bool(vertebra_typing.attrs_has(target))


def is_attrs_schema(obj: Any) -> bool:
    """Check if a value is an ``attrs`` class or instance."""
    target = obj if isinstance(obj, type) else obj.__class__
    if hasattr(target, "__attrs_attrs__"):
        return True
    if sys.modules.get("attrs") is None or not ATTRS_INSTALLED:
        return False
    return bool(vertebra_typing.attrs_has(target))


def is_typed_dict(obj: Any) -> bool:
    """Check if ``obj`` is a ``typing.TypedDict`` class."""
    return isinstance(obj, type) and is_typeddict(obj)


def is_dict(obj: Any) -> TypeGuard[dict[str, Any]]:
    """Check if a value is a ``dict`` instance."""
    return isinstance(obj, dict)


def is_schema(obj: Any) -> bool:
    """Check if ``obj`` is a msgspec Struct, dataclass, Pydantic model, or attrs class/instance."""
    return is_msgspec_struct(obj) or is_dataclass(obj) or is_pydantic_model(obj) or is_attrs_schema(obj)


def is_schema_or_dict(obj: Any) -> bool:
    """Check if ``obj`` is a schema instance (Struct, dataclass, Pydantic, attrs) or a ``dict``."""
    if isinstance(obj, type):
        return False
    return is_dict(obj) or is_schema(obj)


def extract_dataclass_fields(
    obj: DataclassProtocol,
    *,
    exclude_none: bool = False,
    exclude_empty: bool = False,
    include: set[str] | frozenset[str] | None = None,
    exclude: set[str] | frozenset[str] | None = None,
) -> tuple[Field[Any], ...]:
    """Extract ``dataclasses.Field`` descriptors from a dataclass instance with filtering."""
    if not is_dataclass_instance(obj):
        msg = f"Expected a dataclass instance, got {type(obj)!r}"
        raise TypeError(msg)
    selected: list[Field[Any]] = []
    for field in dataclasses_fields(obj):
        if include is not None and field.name not in include:
            continue
        if exclude is not None and field.name in exclude:
            continue
        if exclude_none or exclude_empty:
            value = getattr(obj, field.name)
            if exclude_none and value is None:
                continue
            if exclude_empty and (value is Empty or value is UNSET):
                continue
        selected.append(field)
    return tuple(selected)


def dataclass_to_dict(
    obj: DataclassProtocol,
    exclude_none: bool = False,
    exclude_empty: bool = False,
    convert_nested: bool = True,
) -> dict[str, Any]:
    """Convert a dataclass instance to a dictionary."""
    if not is_dataclass_instance(obj):
        msg = f"Expected a dataclass instance, got {type(obj)!r}"
        raise TypeError(msg)
    ret: dict[str, Any] = {}
    for field in dataclasses_fields(obj):
        value = getattr(obj, field.name)
        if exclude_none and value is None:
            continue
        if exclude_empty and (value is Empty or value is UNSET):
            continue
        if is_dataclass_instance(value) and convert_nested:
            ret[field.name] = dataclass_to_dict(value, exclude_none=exclude_none, exclude_empty=exclude_empty)
        else:
            ret[field.name] = value
    return ret
