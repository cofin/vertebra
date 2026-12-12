"""Runtime type extraction from route handler annotations."""

import dataclasses
import datetime
import decimal
import enum
import inspect
import types
import typing
import uuid
from collections.abc import AsyncGenerator, AsyncIterable, Generator, Iterable, Iterator
from typing import Any, get_args, get_origin

import msgspec
from msgspec.inspect import is_struct_type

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
from vertebra.build.codegen.markers import ParameterKwarg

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


class TypeExtractor:
    """Convert runtime Python type hints into route codegen IR."""

    def __init__(self) -> None:
        self._model_cache: dict[type[Any], ObjectType] = {}
        self._building: set[type[Any]] = set()

    def from_hint(self, annotation: Any) -> TypeNode:
        """Convert a single Python type annotation into a TypeNode."""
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
        if annotation in {Any, object, inspect._empty}:
            return UnknownType()
        if isinstance(annotation, typing.TypeVar):
            return RawType(annotation.__name__)

        origin = get_origin(annotation)
        args = get_args(annotation)

        if origin is typing.Annotated:
            if not args:
                return UnknownType()
            return AnnotatedType(base=self.from_hint(args[0]), metadata=tuple(args[1:]))

        if origin is typing.Union or origin is types.UnionType or isinstance(annotation, types.UnionType):
            return self._from_union(args)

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

        if origin in {list, set, dict, tuple}:
            return self._from_collection(origin, args)

        if origin is typing.Literal:
            return self._from_literal(args)

        if inspect.isclass(annotation):
            if issubclass(annotation, enum.Enum):
                return self._from_literal(tuple(member.value for member in annotation))
            for python_type, string_format in _STRING_FORMATS:
                if issubclass(annotation, python_type):
                    return PrimitiveType("string", format=string_format)
            if self._is_msgspec_struct(annotation):
                return self._from_msgspec_struct(annotation)
            if dataclasses.is_dataclass(annotation):
                return self._from_dataclass(annotation)

        return UnknownType()

    def extract(self, handler: Any) -> tuple[dict[str, TypeNode], TypeNode]:
        """Extract parameter types and return type from a route handler."""
        signature = inspect.signature(handler)
        closure = inspect.getclosurevars(handler)
        localns = dict(handler.__globals__)
        localns.update(closure.nonlocals)
        try:
            hints = typing.get_type_hints(handler, globalns=handler.__globals__, localns=localns, include_extras=True)
        except (NameError, TypeError, AttributeError, ValueError, SyntaxError):
            hints = getattr(handler, "__annotations__", {})

        params: dict[str, TypeNode] = {}
        for name, parameter in signature.parameters.items():
            if name in {"self", "cls"}:
                continue
            annotation = hints.get(name, parameter.annotation)
            node = self.from_hint(annotation)
            if parameter.default is not inspect.Parameter.empty:
                node = AnnotatedType(base=node, metadata=(_OPTIONAL_PARAMETER,))
            params[name] = node

        return_annotation = hints.get("return", signature.return_annotation)
        return_type = self.from_hint(return_annotation)
        return params, return_type

    def _from_collection(self, origin: Any, args: tuple[Any, ...]) -> TypeNode:
        if origin is list:
            return ArrayType(self.from_hint(args[0] if args else Any))
        if origin is set:
            return GenericType("Set", (self.from_hint(args[0] if args else Any),))
        if origin is dict:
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
        if model in self._building:
            return NamedTypeRef(model.__name__)

        self._building.add(model)
        try:
            fields: dict[str, TypeNode] = {}
            optional_fields: set[str] = set()
            for field in msgspec.structs.fields(model):
                fields[field.encode_name] = self.from_hint(field.type)
                if field.default is not _NODEFAULT or field.default_factory is not _NODEFAULT:
                    optional_fields.add(field.encode_name)
            result = ObjectType(fields=fields, name=model.__name__, optional_fields=optional_fields)
            self._model_cache[model] = result
            return result
        finally:
            self._building.remove(model)

    def _from_dataclass(self, model: type[Any]) -> TypeNode:
        cached = self._model_cache.get(model)
        if cached is not None:
            return cached
        if model in self._building:
            return NamedTypeRef(model.__name__)

        self._building.add(model)
        try:
            hints = typing.get_type_hints(model, include_extras=True)
            fields: dict[str, TypeNode] = {}
            optional_fields: set[str] = set()
            for field in dataclasses.fields(model):
                fields[field.name] = self.from_hint(hints.get(field.name, field.type))
                if field.default is not dataclasses.MISSING or field.default_factory is not dataclasses.MISSING:
                    optional_fields.add(field.name)
            result = ObjectType(fields=fields, name=model.__name__, optional_fields=optional_fields)
            self._model_cache[model] = result
            return result
        finally:
            self._building.remove(model)

    def _is_msgspec_struct(self, annotation: type[Any]) -> bool:
        return is_struct_type(annotation)
