"""Runtime type extraction from route handler annotations."""

import dataclasses
import datetime
import decimal
import enum
import inspect
import math
import types
import typing
import uuid
from collections.abc import (
    AsyncGenerator,
    AsyncIterable,
    Generator,
    Iterable,
    Iterator,
    Mapping,
    MutableMapping,
    MutableSequence,
    MutableSet,
    Sequence,
)
from collections.abc import Set as AbstractSet
from typing import Any, get_args, get_origin

import msgspec

from vertebra.build.codegen._ir import (
    AnnotatedType,
    ArrayType,
    GenericType,
    LiteralType,
    NamedTypeRef,
    ObjectType,
    PrimitiveType,
    RawType,
    StreamType,
    TupleType,
    TypeNode,
    UnionType,
    UnknownType,
)
from vertebra.di import Dependency
from vertebra.framework.params import BodyKwarg, ParameterKwarg
from vertebra.typing import UNSET, Empty
from vertebra.utils.type_guards import expand_type_alias, is_msgspec_struct_type

__all__ = ("TypeExtractor",)

_NODEFAULT = msgspec.NODEFAULT

_OPTIONAL_PARAMETER = ParameterKwarg(required=False)
"""Marker attached to a handler parameter that has a default, so validators treat it as optional."""

_STRING_FORMATS: tuple[tuple[type[Any], str], ...] = (
    (uuid.UUID, "uuid"),
    (datetime.datetime, "date-time"),
    (datetime.date, "date"),
    (datetime.time, "time"),
    (datetime.timedelta, "duration"),
    (decimal.Decimal, "decimal"),
)
"""Python types msgspec encodes as strings, with their JSON Schema format, most specific first."""


_SENTINEL_NO_DEFAULT: object = object()

_SEQUENCE_ORIGINS: frozenset[Any] = frozenset(
    {
        list,
        Sequence,
        MutableSequence,
        typing.Sequence,
        typing.MutableSequence,
    }
)
_SET_ORIGINS: frozenset[Any] = frozenset(
    {
        set,
        frozenset,
        AbstractSet,
        MutableSet,
        typing.AbstractSet,
        typing.MutableSet,
    }
)
_MAPPING_ORIGINS: frozenset[Any] = frozenset(
    {
        dict,
        Mapping,
        MutableMapping,
        typing.Mapping,
        typing.MutableMapping,
    }
)
_WRAPPER_ORIGINS: frozenset[Any] = frozenset(
    item
    for item in (
        getattr(typing, "Required", None),
        getattr(typing, "NotRequired", None),
        getattr(typing, "ReadOnly", None),
    )
    if item is not None
)


def _type_origin(model: type[Any]) -> str:
    """Return a canonical ``module.qualname`` origin string for *model*."""
    return f"{model.__module__}.{model.__qualname__}"


def _is_classvar(annotation: Any) -> bool:
    """Return True when *annotation* is ``ClassVar`` or ``ClassVar[T]``."""
    return annotation is typing.ClassVar or get_origin(annotation) is typing.ClassVar


def _normalize_literal_default(value: object) -> object:
    """Return a JSON-safe literal default or ``_SENTINEL_NO_DEFAULT`` when unsupported."""
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else _SENTINEL_NO_DEFAULT
    if isinstance(value, decimal.Decimal):
        return str(value) if value.is_finite() else _SENTINEL_NO_DEFAULT
    if isinstance(value, enum.Enum):
        return _normalize_literal_default(value.value)
    if isinstance(value, (list, tuple)):
        items: list[object] = []
        for item in value:
            normalized = _normalize_literal_default(item)
            if normalized is _SENTINEL_NO_DEFAULT:
                return _SENTINEL_NO_DEFAULT
            items.append(normalized)
        return items
    if isinstance(value, dict):
        result: dict[str, object] = {}
        for k, v in value.items():
            if not isinstance(k, str):
                return _SENTINEL_NO_DEFAULT
            normalized = _normalize_literal_default(v)
            if normalized is _SENTINEL_NO_DEFAULT:
                return _SENTINEL_NO_DEFAULT
            result[k] = normalized
        return result
    return _SENTINEL_NO_DEFAULT


def _is_marker_default(value: object) -> bool:
    """Return True when a parameter default is a Vertebra/Litestar/FastAPI parameter or DI marker."""
    if isinstance(value, (ParameterKwarg, BodyKwarg, Dependency)):
        return True
    cls_name = type(value).__name__
    return cls_name in {
        "ParameterKwarg",
        "PathParameter",
        "QueryParameter",
        "HeaderParameter",
        "CookieParameter",
        "BodyKwarg",
        "Dependency",
        "DependencyKwarg",
        "Depends",
        "Param",
        "Path",
        "Query",
        "Header",
        "Cookie",
        "Body",
    }


def _append_metadata(node: TypeNode, extra: tuple[object, ...]) -> TypeNode:
    """Attach *extra* metadata items to *node*, flattening nested AnnotatedType wrappers."""
    if not extra:
        return node
    if isinstance(node, AnnotatedType):
        return AnnotatedType(base=node.base, metadata=(*node.metadata, *extra))
    return AnnotatedType(base=node, metadata=extra)


class TypeExtractor:
    """Convert runtime Python type hints into route codegen IR."""

    def __init__(self) -> None:
        self._model_cache: dict[type[Any], ObjectType] = {}
        self._building: set[type[Any]] = set()

    def from_hint(self, annotation: Any) -> TypeNode:
        """Convert a single Python type annotation into a TypeNode."""
        seen_aliases: set[int] = set()
        for _ in range(16):
            expanded = expand_type_alias(annotation, seen_aliases)
            if expanded is annotation:
                break
            annotation = expanded
        if annotation is None or annotation is type(None):
            return PrimitiveType("null")
        if annotation is int:
            return PrimitiveType("number", format="integer")
        if annotation is float:
            return PrimitiveType("number")
        if annotation is str:
            return PrimitiveType("string")
        if annotation is bool:
            return PrimitiveType("boolean")
        if annotation in {bytes, bytearray, memoryview}:
            return PrimitiveType("Uint8Array")
        if annotation in {Any, object, inspect._empty} or _is_classvar(annotation):
            return UnknownType()
        if isinstance(annotation, typing.TypeVar):
            if annotation.__constraints__:
                return self._from_union(annotation.__constraints__)
            if annotation.__bound__ is not None:
                return self.from_hint(annotation.__bound__)
            return RawType(annotation.__name__)

        origin = get_origin(annotation)
        args = get_args(annotation)

        if origin is typing.Annotated:
            if not args:
                return UnknownType()
            return _append_metadata(self.from_hint(args[0]), tuple(args[1:]))

        if origin in _WRAPPER_ORIGINS:
            return self.from_hint(args[0] if args else Any)

        if origin is typing.Union or origin is types.UnionType or isinstance(annotation, types.UnionType):
            return self._from_union(args)

        if origin in _SEQUENCE_ORIGINS or origin in _SET_ORIGINS or origin in _MAPPING_ORIGINS or origin is tuple:
            return self._from_collection(origin, args)

        if origin in {
            AsyncGenerator,
            AsyncIterable,
            Generator,
            Iterable,
            Iterator,
            typing.AsyncGenerator,
            typing.AsyncIterable,
            typing.Generator,
            typing.Iterable,
            typing.Iterator,
        }:
            return StreamType(self.from_hint(args[0] if args else Any))

        if origin is typing.Literal:
            return self._from_literal(args)

        if inspect.isclass(annotation):
            if issubclass(annotation, enum.Enum):
                return self._from_literal(tuple(member.value for member in annotation))
            for python_type, string_format in _STRING_FORMATS:
                if issubclass(annotation, python_type):
                    return PrimitiveType("string", format=string_format)
            if typing.is_typeddict(annotation):
                return self._from_typeddict(annotation)
            if self._is_msgspec_struct(annotation):
                return self._from_msgspec_struct(annotation)
            if dataclasses.is_dataclass(annotation):
                return self._from_dataclass(annotation)

        return UnknownType()

    def extract(self, handler: Any) -> tuple[dict[str, TypeNode], TypeNode]:
        """Extract parameter types and return type from a route handler."""
        signature = inspect.signature(handler)
        globalns = getattr(handler, "__globals__", {})
        localns = dict(globalns)
        try:
            closure = inspect.getclosurevars(handler)
            localns.update(closure.nonlocals)
        except TypeError:
            pass
        try:
            hints = typing.get_type_hints(handler, globalns=globalns, localns=localns, include_extras=True)
        except (NameError, TypeError, AttributeError, ValueError, SyntaxError):
            hints = getattr(handler, "__annotations__", {})

        params: dict[str, TypeNode] = {}
        for name, parameter in signature.parameters.items():
            if name in {"self", "cls"}:
                continue
            annotation = hints.get(name, parameter.annotation)
            node = self.from_hint(annotation)
            if parameter.default is not inspect.Parameter.empty:
                default = parameter.default
                if _is_marker_default(default):
                    node = _append_metadata(node, (default,))
                elif default is UNSET or default is Empty:
                    node = _append_metadata(node, (_OPTIONAL_PARAMETER,))
                else:
                    normalized = _normalize_literal_default(default)
                    if normalized is not _SENTINEL_NO_DEFAULT:
                        node = _append_metadata(node, (_OPTIONAL_PARAMETER, ("default", normalized)))
                    else:
                        node = _append_metadata(node, (_OPTIONAL_PARAMETER,))
            params[name] = node

        return_annotation = hints.get("return", signature.return_annotation)
        return_type = self.from_hint(return_annotation)
        return params, return_type

    def _from_collection(self, origin: Any, args: tuple[Any, ...]) -> TypeNode:
        if origin in _SEQUENCE_ORIGINS:
            return ArrayType(self.from_hint(args[0] if args else Any))
        if origin in _SET_ORIGINS:
            return GenericType("Set", (self.from_hint(args[0] if args else Any),))
        if origin in _MAPPING_ORIGINS:
            key = self.from_hint(args[0] if args else str)
            value = self.from_hint(args[1] if len(args) > 1 else Any)
            return GenericType("Record", (key, value))
        if origin is tuple:
            if len(args) == 2 and args[1] is Ellipsis:
                return ArrayType(self.from_hint(args[0]))
            return TupleType(tuple(self.from_hint(arg) for arg in args))
        return UnknownType()

    def _from_union(self, args: tuple[Any, ...]) -> TypeNode:
        if not args:
            return UnknownType()
        return UnionType(tuple(self.from_hint(arg) for arg in args))

    def _from_literal(self, args: tuple[Any, ...]) -> TypeNode:
        if not args:
            return UnknownType()
        if len(args) == 1:
            return LiteralType(args[0])
        return UnionType(tuple(LiteralType(arg) for arg in args))

    def _from_msgspec_struct(self, model: type[Any]) -> TypeNode:
        cached = self._model_cache.get(model)
        if cached is not None:
            return cached
        origin = _type_origin(model)
        if model in self._building:
            return NamedTypeRef(model.__name__, origin=origin)

        self._building.add(model)
        try:
            try:
                hints = typing.get_type_hints(model, include_extras=True)
            except (NameError, TypeError, AttributeError, ValueError, SyntaxError):
                hints = {}
            fields: dict[str, TypeNode] = {}
            optional_fields: set[str] = set()
            defaults: dict[str, object] = {}
            for field in msgspec.structs.fields(model):
                field_hint = hints.get(field.name, field.type)
                if _is_classvar(field_hint):
                    continue
                wire_name = field.encode_name
                fields[wire_name] = self.from_hint(field_hint)
                if field.default is not _NODEFAULT:
                    optional_fields.add(wire_name)
                    normalized = _normalize_literal_default(field.default)
                    if normalized is not _SENTINEL_NO_DEFAULT:
                        defaults[wire_name] = normalized
                elif field.default_factory is not _NODEFAULT:
                    optional_fields.add(wire_name)
            struct_cfg = getattr(model, "__struct_config__", None)
            closed = bool(getattr(struct_cfg, "forbid_unknown_fields", False))
            result = ObjectType(
                fields=fields,
                name=model.__name__,
                optional_fields=optional_fields,
                origin=origin,
                defaults=defaults,
                closed=closed,
            )
            self._model_cache[model] = result
            return result
        finally:
            self._building.remove(model)

    def _from_dataclass(self, model: type[Any]) -> TypeNode:
        cached = self._model_cache.get(model)
        if cached is not None:
            return cached
        origin = _type_origin(model)
        if model in self._building:
            return NamedTypeRef(model.__name__, origin=origin)

        self._building.add(model)
        try:
            try:
                hints = typing.get_type_hints(model, include_extras=True)
            except (NameError, TypeError, AttributeError, ValueError, SyntaxError):
                hints = {}
            fields: dict[str, TypeNode] = {}
            optional_fields: set[str] = set()
            defaults: dict[str, object] = {}
            for field in dataclasses.fields(model):
                field_hint = hints.get(field.name, field.type)
                if _is_classvar(field_hint):
                    continue
                fields[field.name] = self.from_hint(field_hint)
                if field.default is not dataclasses.MISSING:
                    optional_fields.add(field.name)
                    normalized = _normalize_literal_default(field.default)
                    if normalized is not _SENTINEL_NO_DEFAULT:
                        defaults[field.name] = normalized
                elif field.default_factory is not dataclasses.MISSING:
                    optional_fields.add(field.name)
            result = ObjectType(
                fields=fields,
                name=model.__name__,
                optional_fields=optional_fields,
                origin=origin,
                defaults=defaults,
            )
            self._model_cache[model] = result
            return result
        finally:
            self._building.remove(model)

    def _from_typeddict(self, model: type[Any]) -> TypeNode:
        cached = self._model_cache.get(model)
        if cached is not None:
            return cached
        origin = _type_origin(model)
        if model in self._building:
            return NamedTypeRef(model.__name__, origin=origin)

        self._building.add(model)
        try:
            try:
                hints = typing.get_type_hints(model, include_extras=True)
            except (NameError, TypeError, AttributeError, ValueError, SyntaxError):
                hints = getattr(model, "__annotations__", {})
            required_keys: frozenset[str] = frozenset(getattr(model, "__required_keys__", ()))
            fields: dict[str, TypeNode] = {}
            optional_fields: set[str] = set()
            for field_name, field_hint in hints.items():
                if _is_classvar(field_hint):
                    continue
                fields[field_name] = self.from_hint(field_hint)
                if field_name not in required_keys:
                    optional_fields.add(field_name)
            closed = bool(getattr(model, "__closed__", False))
            result = ObjectType(
                fields=fields,
                name=model.__name__,
                optional_fields=optional_fields,
                origin=origin,
                closed=closed,
            )
            self._model_cache[model] = result
            return result
        finally:
            self._building.remove(model)

    def _is_msgspec_struct(self, annotation: type[Any]) -> bool:
        return is_msgspec_struct_type(annotation)
