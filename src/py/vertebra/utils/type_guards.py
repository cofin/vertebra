"""Type guard functions and structural protocols for runtime type checking in Vertebra."""

import inspect
from dataclasses import Field
from dataclasses import fields as dataclasses_fields
from dataclasses import is_dataclass as dataclasses_is_dataclass
from typing import TYPE_CHECKING, Any, TypeAliasType, TypeGuard, cast, is_typeddict

import msgspec
from msgspec.inspect import is_struct, is_struct_type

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
    "extract_dataclass_fields",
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
    "unwrap_type_alias",
)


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
    if not PYDANTIC_INSTALLED:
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
    if not PYDANTIC_INSTALLED:
        return False
    try:
        return issubclass(obj, vertebra_typing.BaseModel)
    except TypeError:
        return False


def is_msgspec_struct(obj: Any) -> TypeGuard[msgspec.Struct]:
    """Check if a value is a ``msgspec.Struct`` class or instance."""
    return is_struct(obj) or is_struct_type(obj)


def is_msgspec_struct_type(obj: Any) -> TypeGuard[type[msgspec.Struct]]:
    """Check if ``obj`` is a ``msgspec.Struct`` subclass rather than an instance."""
    return is_struct_type(obj)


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
    if isinstance(obj, type) or not ATTRS_INSTALLED:
        return False
    return bool(vertebra_typing.attrs_has(obj.__class__))


def is_attrs_schema(obj: Any) -> bool:
    """Check if a value is an ``attrs`` class or instance."""
    if not ATTRS_INSTALLED:
        return False
    target = obj if isinstance(obj, type) else obj.__class__
    return bool(vertebra_typing.attrs_has(target))


def is_typed_dict(obj: Any) -> bool:
    """Check if ``obj`` is a ``typing.TypedDict`` class."""
    return isinstance(obj, type) and is_typeddict(obj)


def is_dict(obj: Any) -> TypeGuard[dict[str, Any]]:
    """Check if a value is an exact ``dict`` or ``Mapping`` instance."""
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
    ret: dict[str, Any] = {}
    for field in extract_dataclass_fields(
        obj,
        exclude_none=exclude_none,
        exclude_empty=exclude_empty,
    ):
        value = getattr(obj, field.name)
        if is_dataclass_instance(value) and convert_nested:
            ret[field.name] = dataclass_to_dict(value, exclude_none=exclude_none, exclude_empty=exclude_empty)
        else:
            ret[field.name] = value
    return ret
