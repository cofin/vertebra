"""Unified Litestar v3 parameter, layer parameter, and body markers with startup msgspec.Struct validation."""

from __future__ import annotations

import dataclasses
import enum
import functools
import inspect
import re
import types
from collections.abc import Callable, Iterator, Mapping, Sequence
from collections.abc import Set as AbstractSet
from datetime import date, datetime, time
from decimal import Decimal
from types import MappingProxyType
from typing import Annotated, Any, Final, Literal, NewType, TypeAliasType, TypeVar, Union, get_args, get_origin
from urllib.parse import parse_qsl
from uuid import UUID

import msgspec

from vertebra._vertebra import Headers
from vertebra.framework.di._core import Dependency
from vertebra.typing import Empty, VertebraError
from vertebra.utils.serializers import TypeAdapterPlan, ZeroCopyCodecRegistry

__all__ = (
    "Body",
    "BodyKwarg",
    "CookieParameter",
    "FromCookie",
    "FromHeader",
    "FromPath",
    "FromQuery",
    "HeaderParameter",
    "JSONBody",
    "KwargDefinition",
    "LayerParameters",
    "MsgPackBody",
    "MultipartBody",
    "ParamConflictError",
    "ParamDeclaration",
    "ParamKey",
    "ParamValidationError",
    "ParameterKwarg",
    "ParameterLocation",
    "PathParameter",
    "QueryParameter",
    "RawBody",
    "RequestBody",
    "RequestParams",
    "SkipValidation",
    "URLEncodedBody",
    "apply_layer_parameters",
    "coerce_layer_parameters",
    "compile_request_params",
    "extract_param_declaration",
    "merge_parameter_kwargs",
)

type ParameterLocation = Literal["path", "query", "header", "cookie", "body"]
type ParamKey = tuple[ParameterLocation, str]

RawBody = NewType("RawBody", bytes)

_T = TypeVar("_T")

_EMPTY_MAPPING: Final[Mapping[str, Any]] = MappingProxyType({})
_DEFAULT_BODY_MEDIA_TYPE: Final[str] = "application/json"
_PARAM_LOCATIONS: Final[frozenset[str]] = frozenset({"path", "query", "header", "cookie"})
_RAW_BUFFER_TYPES: Final[frozenset[type[Any]]] = frozenset({bytes, bytearray, memoryview})
_SCALAR_QUERY_TYPES: Final[frozenset[type[Any]]] = frozenset(
    {
        str,
        int,
        float,
        bool,
        UUID,
        Decimal,
        date,
        datetime,
        time,
    }
)
_SEQUENCE_ORIGINS: Final[frozenset[Any]] = frozenset({list, tuple, set, frozenset, Sequence})
_CONSTRAINT_FIELDS: Final[tuple[str, ...]] = (
    "ge",
    "gt",
    "le",
    "lt",
    "multiple_of",
    "min_length",
    "max_length",
    "pattern",
)
_DOC_FIELDS: Final[tuple[str, ...]] = (
    "title",
    "description",
    "examples",
    "deprecated",
    "read_only",
    "const",
)
_AT_FIELD_RE: Final[re.Pattern[str]] = re.compile(r"- at `\$\.([A-Za-z0-9_]+)(?:\.[^`]*)?`")
_MISSING_FIELD_RE: Final[re.Pattern[str]] = re.compile(r"Object missing required field `([A-Za-z0-9_]+)`")


class ParamConflictError(VertebraError):
    """Raised at startup when declarations for the same (location, wire_name) are invalid or incompatible."""


class ParamValidationError(msgspec.ValidationError, VertebraError):
    """Raised when request parameter or body validation fails."""

    status_code: int = 400
    errors: tuple[dict[str, Any], ...]

    def __init__(
        self,
        message: str,
        *,
        errors: Sequence[dict[str, Any]] = (),
        status_code: int = 400,
    ) -> None:
        """Initialize the validation error with HTTP status code and structured error entries."""
        self.status_code = status_code
        self.errors = tuple(errors)
        super().__init__(message)


class _Location(msgspec.Struct, frozen=True, gc=False):
    """Internal parameter location metadata attached via ``typing.Annotated``."""

    location: ParameterLocation
    """Wire location where the parameter is read."""
    media_type: str | None = None
    """Optional explicit body media type for ``location == 'body'``."""


class _SkipValidation(msgspec.Struct, frozen=True, gc=False):
    """Internal metadata carried by ``SkipValidation[T]`` to bypass runtime validation."""


class KwargDefinition(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Base descriptor carrying validation constraints and OpenAPI metadata for parameters and bodies."""

    default: Any = Empty
    """Explicit default value, or ``Empty`` when no default is declared."""
    title: str | None = None
    """Optional OpenAPI schema title."""
    description: str | None = None
    """Optional OpenAPI schema description."""
    examples: tuple[Any, ...] | None = None
    """Optional OpenAPI example payloads."""
    deprecated: bool | None = None
    """Whether the parameter or payload is marked deprecated in OpenAPI output."""
    read_only: bool | None = None
    """Optional OpenAPI readOnly flag."""
    const: bool | None = None
    """Optional OpenAPI const constraint flag."""
    ge: int | float | None = None
    """Inclusive lower numeric bound."""
    gt: int | float | None = None
    """Exclusive lower numeric bound."""
    le: int | float | None = None
    """Inclusive upper numeric bound."""
    lt: int | float | None = None
    """Exclusive upper numeric bound."""
    multiple_of: int | float | None = None
    """Numeric divisibility factor."""
    min_length: int | None = None
    """Minimum length for strings, bytes, or collections."""
    max_length: int | None = None
    """Maximum length for strings, bytes, or collections."""
    pattern: str | None = None
    """Regular expression pattern for string validation."""
    include_in_schema: bool = True
    """Whether this parameter appears in generated OpenAPI and client schemas."""

    def _msgspec_meta(self) -> msgspec.Meta | None:
        """Return a cached ``msgspec.Meta`` capturing active constraints, or ``None`` when unconstrained."""
        key = (
            self.ge,
            self.gt,
            self.le,
            self.lt,
            self.multiple_of,
            self.min_length,
            self.max_length,
            self.pattern,
        )
        return _cached_msgspec_meta(key)


@functools.lru_cache(maxsize=512)
def _cached_msgspec_meta(
    values: tuple[
        int | float | None,
        int | float | None,
        int | float | None,
        int | float | None,
        int | float | None,
        int | None,
        int | None,
        str | None,
    ],
) -> msgspec.Meta | None:
    """Build and cache a ``msgspec.Meta`` instance for a normalized constraint tuple."""
    meta_kwargs: dict[str, Any] = {}
    for field, val in zip(_CONSTRAINT_FIELDS, values, strict=True):
        if val is not None:
            meta_kwargs[field] = val
    if not meta_kwargs:
        return None
    return msgspec.Meta(**meta_kwargs)


class ParameterKwarg(KwargDefinition, frozen=True, gc=False, kw_only=True):
    """Litestar v3 parameter specification for query, header, cookie, and path parameters."""

    name: str | None = None
    """Explicit wire name on the request; required for sequence-only layer declarations."""
    param_type: ParameterLocation | None = None
    """Explicit parameter location (``query``, ``header``, ``cookie``, or ``path``)."""
    annotation: Any = Empty
    """Optional Python type annotation used for orphan layer parameters or validation."""
    required: bool | None = None
    """Optional explicit required flag overriding signature inference."""
    documentation_only: bool = False
    """When True, expose this layer parameter only in schema generation without runtime extraction."""

    def __post_init__(self) -> None:
        """Validate explicit wire name and parameter location values."""
        if self.name is not None and (not isinstance(self.name, str) or not self.name):
            msg = f"Parameter name must be a non-empty string, got {self.name!r}"
            raise ParamConflictError(msg)
        if self.param_type is not None and self.param_type not in _PARAM_LOCATIONS:
            msg = f"Parameter param_type must be one of {sorted(_PARAM_LOCATIONS)!r}, got {self.param_type!r}"
            raise ParamConflictError(msg)

    @property
    def canonical_name(self) -> str | None:
        """Return the normalized wire name, lowercasing ASCII characters for headers."""
        if self.name is None:
            return None
        if self.param_type == "header":
            return _ascii_lower(self.name)
        return self.name

    @property
    def param_key(self) -> ParamKey | None:
        """Return ``(param_type, canonical_name)`` when both are declared, else ``None``."""
        if self.param_type is None or self.name is None:
            return None
        return (self.param_type, _ascii_lower(self.name) if self.param_type == "header" else self.name)


class QueryParameter(ParameterKwarg, frozen=True, gc=False):
    """Litestar v3 query parameter descriptor accepting an optional positional wire ``name``."""

    name: str | None = None
    """Optional explicit query wire name."""

    def __post_init__(self) -> None:
        """Bind ``param_type`` to ``'query'`` and validate consistency."""
        if self.param_type is not None and self.param_type != "query":
            msg = f"QueryParameter cannot declare param_type={self.param_type!r}"
            raise ParamConflictError(msg)
        if self.param_type is None:
            msgspec.structs.force_setattr(self, "param_type", "query")
        super().__post_init__()


class HeaderParameter(ParameterKwarg, frozen=True, gc=False):
    """Litestar v3 header parameter descriptor accepting an optional positional wire ``name``."""

    name: str | None = None
    """Optional explicit HTTP header wire name (matched ASCII case-insensitively)."""

    def __post_init__(self) -> None:
        """Bind ``param_type`` to ``'header'`` and validate consistency."""
        if self.param_type is not None and self.param_type != "header":
            msg = f"HeaderParameter cannot declare param_type={self.param_type!r}"
            raise ParamConflictError(msg)
        if self.param_type is None:
            msgspec.structs.force_setattr(self, "param_type", "header")
        super().__post_init__()


class CookieParameter(ParameterKwarg, frozen=True, gc=False):
    """Litestar v3 cookie parameter descriptor accepting an optional positional wire ``name``."""

    name: str | None = None
    """Optional explicit HTTP cookie wire name."""

    def __post_init__(self) -> None:
        """Bind ``param_type`` to ``'cookie'`` and validate consistency."""
        if self.param_type is not None and self.param_type != "cookie":
            msg = f"CookieParameter cannot declare param_type={self.param_type!r}"
            raise ParamConflictError(msg)
        if self.param_type is None:
            msgspec.structs.force_setattr(self, "param_type", "cookie")
        super().__post_init__()


class PathParameter(ParameterKwarg, frozen=True, gc=False):
    """Litestar v3 path parameter descriptor accepting an optional positional wire ``name``."""

    name: str | None = None
    """Optional explicit path template parameter name."""

    def __post_init__(self) -> None:
        """Bind ``param_type`` to ``'path'`` and validate consistency."""
        if self.param_type is not None and self.param_type != "path":
            msg = f"PathParameter cannot declare param_type={self.param_type!r}"
            raise ParamConflictError(msg)
        if self.param_type is None:
            msgspec.structs.force_setattr(self, "param_type", "path")
        super().__post_init__()


class BodyKwarg(KwargDefinition, frozen=True, gc=False, kw_only=True):
    """Litestar v3 request body specification for payload encoding, limits, and metadata."""

    media_type: str = "application/json"
    """Expected request payload media type."""
    multipart_form_part_limit: int | None = None
    """Optional maximum number of multipart form parts accepted during body decoding."""

    def __post_init__(self) -> None:
        """Validate ``multipart_form_part_limit`` when provided."""
        if self.multipart_form_part_limit is not None and self.multipart_form_part_limit <= 0:
            msg = f"multipart_form_part_limit must be positive, got {self.multipart_form_part_limit!r}"
            raise ParamConflictError(msg)


def Body(
    *,
    media_type: str = "application/json",
    title: str | None = None,
    description: str | None = None,
    examples: Sequence[Any] | None = None,
    deprecated: bool | None = None,
    include_in_schema: bool = True,
    multipart_form_part_limit: int | None = None,
) -> BodyKwarg:
    """Construct a Litestar v3 compatible ``BodyKwarg`` specification marker."""
    return BodyKwarg(
        media_type=media_type,
        title=title,
        description=description,
        examples=tuple(examples) if examples is not None else None,
        deprecated=deprecated,
        include_in_schema=include_in_schema,
        multipart_form_part_limit=multipart_form_part_limit,
    )


class LayerParameters:
    """Immutable sequence-only container of layered ``ParameterKwarg`` definitions with ``.over()`` merging."""

    __slots__ = ("_by_key", "_items")

    def __init__(self, parameters: Sequence[ParameterKwarg] = ()) -> None:
        """Validate sequence-only parameter items, require explicit names, and reject duplicates."""
        if isinstance(parameters, (Mapping, str, bytes, bytearray)):
            msg = "Layer parameters must be provided as a sequence of ParameterKwarg instances, not a mapping or string"
            raise TypeError(msg)
        if not isinstance(parameters, Sequence):
            msg = f"Layer parameters must be a sequence of ParameterKwarg instances, got {type(parameters).__name__}"
            raise TypeError(msg)

        by_key: dict[ParamKey, ParameterKwarg] = {}
        items: list[ParameterKwarg] = []
        for item in parameters:
            if not isinstance(item, ParameterKwarg):
                msg = f"Layer parameter entries must be ParameterKwarg instances, got {item!r}"
                raise TypeError(msg)
            if item.param_type is None:
                msg = f"Layer parameter {item!r} must declare an explicit param_type (use QueryParameter, HeaderParameter, CookieParameter, or PathParameter)"
                raise ParamConflictError(msg)
            if not item.name:
                msg = f"Layer {item.param_type} parameter requires an explicit non-empty name"
                raise ParamConflictError(msg)
            key = (item.param_type, _ascii_lower(item.name) if item.param_type == "header" else item.name)
            if key in by_key:
                msg = f"Duplicate layer {key[0]} parameter {item.name!r}"
                raise ParamConflictError(msg)
            by_key[key] = item
            items.append(item)

        self._items: tuple[ParameterKwarg, ...] = tuple(items)
        self._by_key: MappingProxyType[ParamKey, ParameterKwarg] = MappingProxyType(by_key)

    @classmethod
    def _from_validated(
        cls,
        items: tuple[ParameterKwarg, ...],
        by_key: dict[ParamKey, ParameterKwarg],
    ) -> LayerParameters:
        """Construct a ``LayerParameters`` from already validated entries."""
        instance = cls.__new__(cls)
        instance._items = items
        instance._by_key = MappingProxyType(by_key)
        return instance

    def over(self, outer: LayerParameters | Sequence[ParameterKwarg] | None) -> LayerParameters:
        """Return a new ``LayerParameters`` layering ``self`` (inner) on top of ``outer``."""
        if outer is None:
            return self
        outer_layer = outer if isinstance(outer, LayerParameters) else LayerParameters(outer)
        if not outer_layer._items:
            return self
        if not self._items:
            return outer_layer

        merged_map: dict[ParamKey, ParameterKwarg] = dict(outer_layer._by_key)
        for item in self._items:
            key = item.param_key
            if key is None:
                continue
            existing = merged_map.get(key)
            if existing is None:
                merged_map[key] = item
            else:
                merged_map[key] = merge_parameter_kwargs(existing, item)
        return LayerParameters._from_validated(tuple(merged_map.values()), merged_map)

    def get(self, location: ParameterLocation, wire_name: str) -> ParameterKwarg | None:
        """Look up a layer parameter by ``(location, wire_name)`` using ASCII case-folding for headers."""
        key = (location, _ascii_lower(wire_name) if location == "header" else wire_name)
        return self._by_key.get(key)

    def as_tuple(self) -> tuple[ParameterKwarg, ...]:
        """Return all layer parameters as an ordered tuple."""
        return self._items

    def __iter__(self) -> Iterator[ParameterKwarg]:
        """Iterate over contained ``ParameterKwarg`` definitions in declaration order."""
        return iter(self._items)

    def __len__(self) -> int:
        """Return the number of declared layer parameters."""
        return len(self._items)

    def __bool__(self) -> bool:
        """Return True when at least one layer parameter is declared."""
        return bool(self._items)

    def __contains__(self, key: object) -> bool:
        """Return True when a ``ParamKey`` exists in this layer."""
        if isinstance(key, tuple) and len(key) == 2 and isinstance(key[0], str) and isinstance(key[1], str):
            norm_key = (key[0], _ascii_lower(key[1]) if key[0] == "header" else key[1])
            return norm_key in self._by_key
        return False

    def __eq__(self, other: object) -> bool:
        """Compare layer parameters by their ordered tuples."""
        if isinstance(other, LayerParameters):
            return self._items == other._items
        return NotImplemented

    def __repr__(self) -> str:
        """Return a readable representation of contained layer parameters."""
        return f"LayerParameters({list(self._items)!r})"


_EMPTY_LAYER_PARAMETERS: Final[LayerParameters] = LayerParameters()


def coerce_layer_parameters(
    parameters: LayerParameters | Sequence[ParameterKwarg] | None,
) -> LayerParameters:
    """Normalize a ``LayerParameters``, sequence of ``ParameterKwarg``, or ``None``."""
    if parameters is None:
        return _EMPTY_LAYER_PARAMETERS
    if isinstance(parameters, LayerParameters):
        return parameters
    if not parameters and isinstance(parameters, Sequence) and not isinstance(parameters, (str, bytes, bytearray)):
        return _EMPTY_LAYER_PARAMETERS
    return LayerParameters(parameters)


def merge_parameter_kwargs(base: ParameterKwarg, override: ParameterKwarg) -> ParameterKwarg:
    """Merge ``override`` (inner/consumer) over ``base`` (outer/layer) for constraint and doc fields."""
    target_cls = type(override) if type(override) is not ParameterKwarg else type(base)
    resolved_param_type = override.param_type if override.param_type is not None else base.param_type
    resolved_name = override.name if override.name is not None else base.name
    resolved_annotation = override.annotation if override.annotation is not Empty else base.annotation
    resolved_default = override.default if override.default is not Empty else base.default
    resolved_required = override.required if override.required is not None else base.required
    resolved_include = override.include_in_schema if override.include_in_schema is False else base.include_in_schema
    resolved_doc_only = override.documentation_only if override.documentation_only else base.documentation_only

    kwargs: dict[str, Any] = {
        "name": resolved_name,
        "param_type": resolved_param_type,
        "annotation": resolved_annotation,
        "default": resolved_default,
        "required": resolved_required,
        "include_in_schema": resolved_include,
        "documentation_only": resolved_doc_only,
    }
    for field in (*_CONSTRAINT_FIELDS, *_DOC_FIELDS):
        override_val = getattr(override, field)
        kwargs[field] = override_val if override_val is not None else getattr(base, field)

    if target_cls in (QueryParameter, HeaderParameter, CookieParameter, PathParameter):
        kwargs.pop("param_type", None)
    return target_cls(**kwargs)


def apply_layer_parameters(
    consumer_declarations: Sequence[ParamDeclaration],
    layer_parameters: LayerParameters | Sequence[ParameterKwarg] | None,
) -> tuple[ParamDeclaration, ...]:
    """Overlay layer parameter definitions onto consumer declarations and append typed orphan parameters."""
    layer = coerce_layer_parameters(layer_parameters)
    if not layer:
        return tuple(consumer_declarations)

    matched_keys: set[ParamKey] = set()
    result: list[ParamDeclaration] = []

    for decl in consumer_declarations:
        if decl.location == "body":
            result.append(decl)
            continue
        layer_kw = layer.get(decl.location, decl.wire_name)
        if layer_kw is None:
            result.append(decl)
            continue
        matched_keys.add(decl.param_key)
        merged_constraints = (
            merge_parameter_kwargs(layer_kw, decl.constraints) if decl.constraints is not None else layer_kw
        )
        effective_has_default = decl.has_default
        effective_default = decl.default
        if not effective_has_default and decl.default_factory is None:
            if merged_constraints.default is not Empty:
                effective_has_default = True
                effective_default = merged_constraints.default
            elif merged_constraints.required is False:
                effective_has_default = True
                effective_default = None
        result.append(
            ParamDeclaration(
                param_name=decl.param_name,
                location=decl.location,
                wire_name=decl.wire_name,
                annotation=decl.annotation,
                constraints=merged_constraints,
                media_type=decl.media_type,
                has_default=effective_has_default,
                default=effective_default,
                default_factory=decl.default_factory,
                skip_validation=decl.skip_validation,
            )
        )

    for layer_kw in layer:
        key = layer_kw.param_key
        if key is None or key in matched_keys:
            continue
        if layer_kw.documentation_only:
            continue
        if layer_kw.annotation is Empty:
            msg = (
                f"Orphan layer {key[0]} parameter {layer_kw.name!r} has no consumer and requires "
                "an explicit annotation=... or documentation_only=True"
            )
            raise ParamConflictError(msg)
        has_default = layer_kw.default is not Empty or layer_kw.required is False
        default_val = layer_kw.default if layer_kw.default is not Empty else None
        result.append(
            ParamDeclaration(
                param_name=layer_kw.name or key[1],
                location=key[0],
                wire_name=key[1],
                annotation=layer_kw.annotation,
                constraints=layer_kw,
                has_default=has_default,
                default=default_val,
            )
        )

    return tuple(result)


FromPath = Annotated[_T, _Location("path")]
FromQuery = Annotated[_T, _Location("query")]
FromHeader = Annotated[_T, _Location("header")]
FromCookie = Annotated[_T, _Location("cookie")]
RequestBody = Annotated[_T, _Location("body")]
JSONBody = Annotated[_T, _Location("body", "application/json")]
MsgPackBody = Annotated[_T, _Location("body", "application/x-msgpack")]
MultipartBody = Annotated[_T, _Location("body", "multipart/form-data")]
URLEncodedBody = Annotated[_T, _Location("body", "application/x-www-form-urlencoded")]
SkipValidation = Annotated[_T, _SkipValidation()]


class ParamDeclaration(msgspec.Struct, frozen=True, gc=False):
    """Normalized request parameter or body declaration for one consumer parameter.

    ``default`` is a static value. ``default_factory`` is set instead when the consumer is a ``msgspec.Struct``
    field that builds its default per construction; the declaration then reports ``has_default=True`` with
    ``default=None`` and an absent parameter resolves to a fresh factory result.
    """

    param_name: str
    """Local Python parameter name on the consuming callable."""
    location: ParameterLocation
    """Wire location where the parameter is read."""
    wire_name: str
    """Normalized wire parameter name (ASCII lowercase for headers, ``'body'`` for bodies)."""
    annotation: Any
    """Target Python type annotation used for decoding and validation."""
    constraints: ParameterKwarg | None = None
    """Optional merged ``ParameterKwarg`` constraint and metadata descriptor."""
    media_type: str | None = None
    """Optional explicit body media type."""
    has_default: bool = False
    """True when the parameter provides a static default, factory, or ``required=False`` fallback."""
    default: Any = None
    """Static default value when ``has_default`` is True and ``default_factory`` is None."""
    default_factory: Callable[[], Any] | None = None
    """Zero-argument factory producing fresh mutable defaults per request."""
    skip_validation: bool = False
    """True when runtime validation is bypassed via ``SkipValidation``."""
    multipart_form_part_limit: int | None = None
    """Optional maximum number of multipart parts forwarded from ``BodyKwarg``."""

    def __post_init__(self) -> None:
        """Normalize wire_name casing for headers and canonical body key."""
        if self.location == "header":
            normalized = _ascii_lower(self.wire_name)
            if normalized != self.wire_name:
                msgspec.structs.force_setattr(self, "wire_name", normalized)
        elif self.location == "body" and self.wire_name != "body":
            msgspec.structs.force_setattr(self, "wire_name", "body")

    @property
    def param_key(self) -> ParamKey:
        """Return the canonical ``(location, wire_name)`` deduplication key."""
        return (self.location, self.wire_name)


class RequestParams:
    """Startup-compiled request parameter and body extractor backed by one msgspec.Struct."""

    __slots__ = (
        "_body_plan",
        "_cookie_decls",
        "_field_keys_by_name",
        "_header_decls",
        "_path_decls",
        "_query_decls",
        "_sequence_query_keys",
        "_validated_entries",
        "body_declaration",
        "canonical_declarations",
        "declarations",
        "field_names_by_key",
        "needs_cookies",
        "needs_headers",
        "needs_path",
        "needs_query",
        "validation_struct",
    )

    declarations: tuple[ParamDeclaration, ...]
    canonical_declarations: tuple[ParamDeclaration, ...]
    field_names_by_key: MappingProxyType[ParamKey, str]
    validation_struct: type[msgspec.Struct] | None
    needs_path: bool
    needs_query: bool
    needs_headers: bool
    needs_cookies: bool
    body_declaration: ParamDeclaration | None

    def __init__(
        self,
        *,
        declarations: tuple[ParamDeclaration, ...],
        canonical_declarations: tuple[ParamDeclaration, ...],
        field_names_by_key: Mapping[ParamKey, str],
        validation_struct: type[msgspec.Struct] | None,
        body_declaration: ParamDeclaration | None,
        body_plan: TypeAdapterPlan | None,
    ) -> None:
        """Initialize the precompiled parameter extraction and validation plan."""
        self.declarations = declarations
        self.canonical_declarations = canonical_declarations
        self.field_names_by_key = MappingProxyType(dict(field_names_by_key))
        self.validation_struct = validation_struct
        self.body_declaration = body_declaration
        self._body_plan = body_plan
        self._field_keys_by_name: dict[str, ParamKey] = {
            field_name: key for key, field_name in self.field_names_by_key.items()
        }
        self._validated_entries: tuple[tuple[ParamKey, str], ...] = tuple(self.field_names_by_key.items())

        path_decls: list[tuple[ParamDeclaration, str | None]] = []
        query_decls: list[tuple[ParamDeclaration, str | None, bool]] = []
        header_decls: list[tuple[ParamDeclaration, str | None]] = []
        cookie_decls: list[tuple[ParamDeclaration, str | None]] = []
        sequence_query_keys: set[str] = set()

        for decl in canonical_declarations:
            key = decl.param_key
            field_name = self.field_names_by_key.get(key)
            if decl.location == "path":
                path_decls.append((decl, field_name))
            elif decl.location == "query":
                is_seq = _is_sequence_type(decl.annotation)
                if is_seq:
                    sequence_query_keys.add(decl.wire_name)
                query_decls.append((decl, field_name, is_seq))
            elif decl.location == "header":
                header_decls.append((decl, field_name))
            elif decl.location == "cookie":
                cookie_decls.append((decl, field_name))

        self._path_decls = tuple(path_decls)
        self._query_decls = tuple(query_decls)
        self._header_decls = tuple(header_decls)
        self._cookie_decls = tuple(cookie_decls)
        self._sequence_query_keys = frozenset(sequence_query_keys)
        self.needs_path = bool(path_decls)
        self.needs_query = bool(query_decls)
        self.needs_headers = bool(header_decls)
        self.needs_cookies = bool(cookie_decls)

    def extract_and_validate(
        self,
        request: Any,
        path_map: Mapping[str, Any] = _EMPTY_MAPPING,
    ) -> dict[ParamKey, Any]:
        """Extract all declared request inputs and validate non-body fields in one msgspec.convert call."""
        result: dict[ParamKey, Any] = {}
        if not self.canonical_declarations:
            return result

        raw: dict[str, Any] = {}

        if self.needs_path:
            resolved_path: Mapping[str, Any]
            if path_map is _EMPTY_MAPPING:
                candidate = getattr(request, "path_params", None)
                resolved_path = candidate if isinstance(candidate, Mapping) else _EMPTY_MAPPING
            else:
                resolved_path = path_map
            for decl, field_name in self._path_decls:
                if decl.wire_name in resolved_path:
                    val = resolved_path[decl.wire_name]
                    if field_name is None:
                        result[decl.param_key] = val
                    else:
                        raw[field_name] = val
                elif field_name is None:
                    result[decl.param_key] = _resolve_missing_skip_validation(decl)

        if self.needs_query:
            raw_query = getattr(request, "query", None)
            if raw_query is None:
                raw_query = getattr(request, "query_params", None)
            if self._sequence_query_keys:
                query_multi = _parse_query_multi_dict(raw_query)
                for decl, field_name, is_seq in self._query_decls:
                    values = query_multi.get(decl.wire_name)
                    if values is not None:
                        val = values if is_seq else values[-1]
                        if field_name is None:
                            result[decl.param_key] = val
                        else:
                            raw[field_name] = val
                    elif field_name is None:
                        result[decl.param_key] = _resolve_missing_skip_validation(decl)
            else:
                query_map = _parse_query_dict(raw_query)
                for decl, field_name, _is_seq in self._query_decls:
                    if decl.wire_name in query_map:
                        val = query_map[decl.wire_name]
                        if field_name is None:
                            result[decl.param_key] = val
                        else:
                            raw[field_name] = val
                    elif field_name is None:
                        result[decl.param_key] = _resolve_missing_skip_validation(decl)

        if self.needs_headers:
            headers = getattr(request, "headers", None)
            if len(self._header_decls) == 1:
                decl, field_name = self._header_decls[0]
                val = _lookup_header(headers, decl.wire_name)
                if val is not None:
                    if field_name is None:
                        result[decl.param_key] = val
                    else:
                        raw[field_name] = val
                elif field_name is None:
                    result[decl.param_key] = _resolve_missing_skip_validation(decl)
            else:
                header_map = _build_header_map(headers)
                for decl, field_name in self._header_decls:
                    if decl.wire_name in header_map:
                        val = header_map[decl.wire_name]
                        if field_name is None:
                            result[decl.param_key] = val
                        else:
                            raw[field_name] = val
                    elif field_name is None:
                        result[decl.param_key] = _resolve_missing_skip_validation(decl)

        if self.needs_cookies:
            cookie_map = _extract_cookies(request)
            for decl, field_name in self._cookie_decls:
                if decl.wire_name in cookie_map:
                    val = cookie_map[decl.wire_name]
                    if field_name is None:
                        result[decl.param_key] = val
                    else:
                        raw[field_name] = val
                elif field_name is None:
                    result[decl.param_key] = _resolve_missing_skip_validation(decl)

        if self.validation_struct is not None:
            try:
                validated_obj = msgspec.convert(raw, type=self.validation_struct, strict=False)
            except msgspec.ValidationError as exc:
                raise _build_param_validation_error(exc, self._field_keys_by_name) from exc
            for key, field_name in self._validated_entries:
                result[key] = getattr(validated_obj, field_name)

        if self.body_declaration is not None:
            result[self.body_declaration.param_key] = self._decode_body(request)

        return result

    def bind_consumer_kwargs(
        self,
        validated: Mapping[ParamKey, Any],
        consumer_declarations: Sequence[ParamDeclaration],
    ) -> dict[str, Any]:
        """Map validated ``ParamKey`` values onto a consumer's local parameter names."""
        kwargs: dict[str, Any] = {}
        for decl in consumer_declarations:
            key = decl.param_key
            if key in validated:
                kwargs[decl.param_name] = validated[key]
            elif decl.has_default:
                kwargs[decl.param_name] = decl.default if decl.default_factory is None else decl.default_factory()
        return kwargs

    def _decode_body(self, request: Any) -> Any:
        """Decode and validate the request body using the precompiled ZeroCopyCodecRegistry plan."""
        decl = self.body_declaration
        plan = self._body_plan
        if decl is None:
            return None

        target_type = decl.annotation
        if target_type is RawBody or target_type in _RAW_BUFFER_TYPES:
            raw_bytes = _extract_raw_body_bytes(request)
            if target_type is memoryview:
                bv = getattr(request, "body_view", None)
                return bv if bv is not None else memoryview(raw_bytes)
            if target_type is bytearray:
                return bytearray(raw_bytes)
            return raw_bytes

        if plan is None:
            return None

        req_ct = _lookup_header(getattr(request, "headers", None), "content-type")
        effective_media = decl.media_type or req_ct or _DEFAULT_BODY_MEDIA_TYPE

        if _is_request_body_empty(request):
            if decl.has_default:
                return decl.default if decl.default_factory is None else decl.default_factory()
            if _allows_none(target_type):
                return None

        try:
            if "x-www-form-urlencoded" in effective_media:
                raw_bytes = _extract_raw_body_bytes(request)
                form_dict = dict(parse_qsl(raw_bytes.decode("utf-8"), keep_blank_values=True))
                if decl.skip_validation or target_type is Any:
                    return form_dict
                return msgspec.convert(form_dict, type=target_type, strict=False)
            return plan.decode_request(request, format=effective_media)
        except ParamValidationError:
            raise
        except (msgspec.ValidationError, msgspec.DecodeError, ValueError, TypeError, UnicodeDecodeError) as exc:
            message = str(exc)
            raise ParamValidationError(
                message,
                errors=({"location": "body", "field": "body", "message": message},),
                status_code=400,
            ) from exc


def compile_request_params(
    declarations: Sequence[ParamDeclaration],
) -> RequestParams:
    """Merge declarations across handlers, providers, and layers into one startup validation plan."""
    all_decls = tuple(declarations)
    if len(all_decls) <= 1:
        canonical_decls = all_decls
    else:
        canonical_by_key: dict[ParamKey, ParamDeclaration] = {}
        for decl in all_decls:
            key = decl.param_key
            existing = canonical_by_key.get(key)
            if existing is None:
                canonical_by_key[key] = decl
                continue
            canonical_by_key[key] = _merge_compatible_declarations(existing, decl)
        canonical_decls = tuple(canonical_by_key.values())

    field_names_by_key: dict[ParamKey, str] = {}
    struct_fields: list[tuple[Any, ...]] = []
    body_declaration: ParamDeclaration | None = None
    body_plan: TypeAdapterPlan | None = None

    for idx, decl in enumerate(canonical_decls):
        if decl.location == "body":
            body_declaration = decl
            if decl.annotation is RawBody or decl.annotation in _RAW_BUFFER_TYPES:
                body_plan = ZeroCopyCodecRegistry.compile(bytes)
            else:
                target_type = Any if decl.skip_validation else decl.annotation
                body_plan = ZeroCopyCodecRegistry.compile(target_type)
            continue

        if decl.skip_validation:
            continue

        field_name = f"p_{idx}"
        field_names_by_key[decl.param_key] = field_name
        field_type = _build_constrained_field_type(decl.annotation, decl.constraints)

        if decl.has_default:
            if decl.default is None and decl.default_factory is None and not _allows_none(decl.annotation):
                field_type = field_type | None
            struct_fields.append(_make_struct_field(field_name, field_type, decl.default, decl.default_factory))
        elif _allows_none(decl.annotation):
            struct_fields.append((field_name, field_type, None))
        else:
            struct_fields.append((field_name, field_type))

    validation_struct: type[msgspec.Struct] | None = None
    if struct_fields:
        validation_struct = msgspec.defstruct(
            "RequestParamsStruct",
            struct_fields,
            kw_only=True,
            gc=False,
        )

    return RequestParams(
        declarations=all_decls,
        canonical_declarations=canonical_decls,
        field_names_by_key=field_names_by_key,
        validation_struct=validation_struct,
        body_declaration=body_declaration,
        body_plan=body_plan,
    )


def extract_param_declaration(
    name: str,
    raw_annotation: Any,
    *,
    has_default: bool = False,
    default: Any = None,
    default_factory: Callable[[], Any] | None = None,
    path_param_names: AbstractSet[str] = frozenset(),
    require_explicit_marker: bool = False,
) -> ParamDeclaration | None:
    """Inspect a parameter annotation and return its normalized ``ParamDeclaration``, or ``None``."""
    base_type, metadata = _unwrap_annotated(raw_annotation)

    loc_marker: _Location | None = None
    param_marker: ParameterKwarg | None = None
    body_marker: BodyKwarg | None = None
    skip_validation = False

    for item in metadata:
        if isinstance(item, Dependency):
            return None
        if isinstance(item, _SkipValidation):
            skip_validation = True
            continue
        if isinstance(item, _Location):
            if loc_marker is not None:
                if loc_marker.location != item.location:
                    msg = f"Parameter {name!r} declares conflicting locations {loc_marker.location!r} and {item.location!r}"
                    raise ParamConflictError(msg)
                if (
                    loc_marker.media_type is not None
                    and item.media_type is not None
                    and loc_marker.media_type != item.media_type
                ):
                    msg = f"Parameter {name!r} declares conflicting media types {loc_marker.media_type!r} and {item.media_type!r}"
                    raise ParamConflictError(msg)
                loc_marker = _Location(loc_marker.location, loc_marker.media_type or item.media_type)
            else:
                loc_marker = item
            continue
        if isinstance(item, ParameterKwarg):
            if param_marker is not None:
                if (
                    param_marker.param_type is not None
                    and item.param_type is not None
                    and param_marker.param_type != item.param_type
                ):
                    msg = (
                        f"Parameter {name!r} declares conflicting locations "
                        f"{param_marker.param_type!r} and {item.param_type!r}"
                    )
                    raise ParamConflictError(msg)
                if _constraint_signature(param_marker) != _constraint_signature(item):
                    msg = f"Parameter {name!r} declares conflicting ParameterKwarg constraint markers"
                    raise ParamConflictError(msg)
            else:
                param_marker = item
            continue
        if isinstance(item, BodyKwarg):
            if body_marker is not None and body_marker.media_type != item.media_type:
                msg = f"Parameter {name!r} declares conflicting Body() media types {body_marker.media_type!r} and {item.media_type!r}"
                raise ParamConflictError(msg)
            body_marker = item
            continue

    is_raw_body = base_type is RawBody
    has_explicit_marker = loc_marker is not None or param_marker is not None or body_marker is not None or is_raw_body
    if require_explicit_marker and not has_explicit_marker:
        return None

    param_marker_loc = param_marker.param_type if param_marker is not None else None
    if loc_marker is not None and body_marker is not None and loc_marker.location != "body":
        msg = f"Parameter {name!r} cannot combine location {loc_marker.location!r} with Body()"
        raise ParamConflictError(msg)
    if loc_marker is not None and param_marker_loc is not None and loc_marker.location != param_marker_loc:
        msg = f"Parameter {name!r} declares conflicting locations {loc_marker.location!r} and {param_marker_loc!r}"
        raise ParamConflictError(msg)
    if body_marker is not None and param_marker is not None:
        msg = f"Parameter {name!r} cannot combine Body() and ParameterKwarg markers"
        raise ParamConflictError(msg)
    if is_raw_body and (param_marker is not None or (loc_marker is not None and loc_marker.location != "body")):
        msg = f"RawBody parameter {name!r} cannot declare a non-body parameter location"
        raise ParamConflictError(msg)

    effective_has_default = has_default
    effective_default = default
    if param_marker is not None:
        if param_marker.default is not Empty:
            if default_factory is not None:
                msg = f"Parameter {name!r} cannot combine a default factory with ParameterKwarg default {param_marker.default!r}"
                raise ParamConflictError(msg)
            if effective_has_default and (
                effective_default != param_marker.default or type(effective_default) is not type(param_marker.default)
            ):
                msg = f"Parameter {name!r} has conflicting signature default {effective_default!r} and ParameterKwarg default {param_marker.default!r}"
                raise ParamConflictError(msg)
            effective_has_default = True
            effective_default = param_marker.default
        elif param_marker.required is False and not effective_has_default:
            effective_has_default = True
            effective_default = None

    if is_raw_body or body_marker is not None or (loc_marker is not None and loc_marker.location == "body"):
        loc_mt = loc_marker.media_type if loc_marker is not None else None
        body_mt = body_marker.media_type if body_marker is not None else None
        if loc_mt is not None and body_mt is not None and loc_mt != body_mt:
            msg = f"Body parameter {name!r} declares conflicting media types {loc_mt!r} and {body_mt!r}"
            raise ParamConflictError(msg)
        return ParamDeclaration(
            param_name=name,
            location="body",
            wire_name="body",
            annotation=base_type,
            constraints=None,
            media_type=loc_mt or body_mt,
            has_default=effective_has_default,
            default=effective_default,
            default_factory=default_factory,
            skip_validation=skip_validation,
            multipart_form_part_limit=body_marker.multipart_form_part_limit if body_marker is not None else None,
        )

    if (loc_marker is not None and loc_marker.location == "header") or param_marker_loc == "header":
        header_name = _ascii_lower(
            param_marker.name
            if (param_marker is not None and param_marker.name is not None)
            else name.replace("_", "-")
        )
        return ParamDeclaration(
            param_name=name,
            location="header",
            wire_name=header_name,
            annotation=base_type,
            constraints=param_marker,
            has_default=effective_has_default,
            default=effective_default,
            default_factory=default_factory,
            skip_validation=skip_validation,
        )

    if (loc_marker is not None and loc_marker.location == "cookie") or param_marker_loc == "cookie":
        cookie_name = param_marker.name if (param_marker is not None and param_marker.name is not None) else name
        return ParamDeclaration(
            param_name=name,
            location="cookie",
            wire_name=cookie_name,
            annotation=base_type,
            constraints=param_marker,
            has_default=effective_has_default,
            default=effective_default,
            default_factory=default_factory,
            skip_validation=skip_validation,
        )

    if (loc_marker is not None and loc_marker.location == "query") or param_marker_loc == "query":
        query_name = param_marker.name if (param_marker is not None and param_marker.name is not None) else name
        return ParamDeclaration(
            param_name=name,
            location="query",
            wire_name=query_name,
            annotation=base_type,
            constraints=param_marker,
            has_default=effective_has_default,
            default=effective_default,
            default_factory=default_factory,
            skip_validation=skip_validation,
        )

    if (
        (loc_marker is not None and loc_marker.location == "path")
        or param_marker_loc == "path"
        or name in path_param_names
    ):
        path_name = param_marker.name if (param_marker is not None and param_marker.name is not None) else name
        return ParamDeclaration(
            param_name=name,
            location="path",
            wire_name=path_name,
            annotation=base_type,
            constraints=param_marker,
            has_default=effective_has_default,
            default=effective_default,
            default_factory=default_factory,
            skip_validation=skip_validation,
        )

    if param_marker is not None:
        return ParamDeclaration(
            param_name=name,
            location="query",
            wire_name=param_marker.name if param_marker.name is not None else name,
            annotation=base_type,
            constraints=param_marker,
            has_default=effective_has_default,
            default=effective_default,
            default_factory=default_factory,
            skip_validation=skip_validation,
        )

    if _is_structured_body_type(base_type):
        return ParamDeclaration(
            param_name=name,
            location="body",
            wire_name="body",
            annotation=base_type,
            constraints=None,
            media_type=_DEFAULT_BODY_MEDIA_TYPE,
            has_default=effective_has_default,
            default=effective_default,
            default_factory=default_factory,
            skip_validation=skip_validation,
        )

    if _is_implicit_query_type(base_type):
        return ParamDeclaration(
            param_name=name,
            location="query",
            wire_name=name,
            annotation=base_type,
            constraints=None,
            has_default=effective_has_default,
            default=effective_default,
            default_factory=default_factory,
            skip_validation=skip_validation,
        )

    return None


def _ascii_lower(value: str) -> str:
    """Lowercase ASCII uppercase letters in ``value`` without locale-dependent case folding."""
    if value.isascii():
        return value.lower()
    return value.encode("utf-8").lower().decode("utf-8")


def _unwrap_annotated(raw_annotation: Any) -> tuple[Any, tuple[Any, ...]]:
    """Unwrap nested Annotated and TypeAliasType wrappers into (base_type, metadata)."""
    metadata: list[Any] = []
    cursor = raw_annotation
    seen: set[int] = set()
    while True:
        obj_id = id(cursor)
        if obj_id in seen:
            break
        seen.add(obj_id)
        if isinstance(cursor, TypeAliasType):
            cursor = cursor.__value__
            continue
        origin = get_origin(cursor)
        if origin is Annotated:
            args = get_args(cursor)
            if not args:
                break
            cursor = args[0]
            metadata.extend(args[1:])
            continue
        if isinstance(origin, TypeAliasType):
            type_params = origin.__type_params__
            type_args = get_args(cursor)
            if type_params and len(type_params) == len(type_args):
                cursor = _substitute_type_params(origin.__value__, dict(zip(type_params, type_args, strict=True)))
                continue
        break
    return cursor, tuple(metadata)


def _substitute_type_params(annotation: Any, mapping: dict[Any, Any]) -> Any:
    """Substitute PEP 695 TypeVar parameters inside a generic TypeAliasType value."""
    if annotation in mapping:
        return mapping[annotation]
    origin = get_origin(annotation)
    if origin is None:
        return annotation
    args = get_args(annotation)
    if not args:
        return annotation
    if origin is Annotated:
        new_base = _substitute_type_params(args[0], mapping)
        return Annotated[(new_base, *args[1:])]
    new_args = tuple(_substitute_type_params(arg, mapping) for arg in args)
    if origin in (Union, types.UnionType):
        result: Any = new_args[0]
        for arm in new_args[1:]:
            result = result | arm
        return result
    return origin[new_args]


def _constraint_signature(marker: ParameterKwarg | None) -> tuple[Any, ...]:
    """Extract the normalized tuple of validation constraint values from a ``ParameterKwarg``."""
    if marker is None:
        return (None,) * len(_CONSTRAINT_FIELDS)
    return tuple(getattr(marker, field) for field in _CONSTRAINT_FIELDS)


def _merge_compatible_declarations(
    existing: ParamDeclaration,
    incoming: ParamDeclaration,
) -> ParamDeclaration:
    """Verify two declarations sharing a ParamKey are compatible and return the canonical entry."""
    key = existing.param_key
    if existing.annotation != incoming.annotation:
        msg = (
            f"Conflicting annotations for {key[0]} parameter {key[1]!r}: "
            f"{existing.annotation!r} vs {incoming.annotation!r}"
        )
        raise ParamConflictError(msg)

    if _constraint_signature(existing.constraints) != _constraint_signature(incoming.constraints):
        msg = (
            f"Conflicting constraints for {key[0]} parameter {key[1]!r}: "
            f"{existing.constraints!r} vs {incoming.constraints!r}"
        )
        raise ParamConflictError(msg)

    existing_default = existing.default if existing.default_factory is None else existing.default_factory()
    incoming_default = incoming.default if incoming.default_factory is None else incoming.default_factory()
    if existing.has_default != incoming.has_default or (
        existing.has_default
        and (existing_default != incoming_default or type(existing_default) is not type(incoming_default))
    ):
        msg = (
            f"Conflicting defaults for {key[0]} parameter {key[1]!r}: "
            f"{(existing.has_default, existing_default)!r} vs {(incoming.has_default, incoming_default)!r}"
        )
        raise ParamConflictError(msg)

    if existing.skip_validation != incoming.skip_validation:
        msg = f"Conflicting SkipValidation settings for {key[0]} parameter {key[1]!r}"
        raise ParamConflictError(msg)

    if existing.location == "body":
        existing_mt = existing.media_type or _DEFAULT_BODY_MEDIA_TYPE
        incoming_mt = incoming.media_type or _DEFAULT_BODY_MEDIA_TYPE
        if existing_mt != incoming_mt:
            msg = f"Conflicting body media types: {existing_mt!r} vs {incoming_mt!r}"
            raise ParamConflictError(msg)
        if existing.media_type is None and incoming.media_type is not None:
            return incoming

    return existing


def _build_constrained_field_type(annotation: Any, marker: ParameterKwarg | None) -> Any:
    """Attach cached ``msgspec.Meta`` validation constraints onto annotation when present."""
    if marker is None:
        return annotation
    meta = marker._msgspec_meta()
    if meta is None:
        return annotation

    origin = get_origin(annotation)
    if origin in (Union, types.UnionType):
        args = get_args(annotation)
        non_none = [arg for arg in args if arg is not type(None)]
        if len(non_none) == 1 and len(non_none) < len(args):
            constrained: Any = Annotated[non_none[0], meta]
            return constrained | None
    return Annotated[annotation, meta]


def _copy_default_factory(snapshot: Any) -> Callable[[], Any]:
    """Return a zero-argument factory producing a shallow copy of a mutable default."""

    def _factory() -> Any:
        return snapshot.copy()

    return _factory


def _make_struct_field(
    field_name: str,
    field_type: Any,
    default: Any,
    default_factory: Callable[[], Any] | None = None,
) -> tuple[Any, ...]:
    """Build a msgspec.defstruct field tuple, wrapping mutable defaults in a default_factory."""
    if default_factory is not None:
        return (field_name, field_type, msgspec.field(default_factory=default_factory))
    if isinstance(default, (list, dict, set, bytearray)):
        return (field_name, field_type, msgspec.field(default_factory=_copy_default_factory(default)))
    return (field_name, field_type, default)


def _allows_none(annotation: Any) -> bool:
    """Return True when annotation is NoneType, Any, or a union including NoneType."""
    if annotation is Any or annotation is type(None):
        return True
    origin = get_origin(annotation)
    if origin in (Union, types.UnionType):
        return any(arg is type(None) for arg in get_args(annotation))
    return False


def _is_sequence_type(annotation: Any) -> bool:
    """Return True when annotation (or its non-None union arm) is a sequence collection type."""
    origin = get_origin(annotation)
    if origin in (Union, types.UnionType):
        return any(_is_sequence_type(arg) for arg in get_args(annotation) if arg is not type(None))
    return origin in _SEQUENCE_ORIGINS


def _is_structured_body_type(annotation: Any) -> bool:
    """Return True when annotation is a structured payload type decoded from request body."""
    if inspect.isclass(annotation):
        return (
            issubclass(annotation, msgspec.Struct)
            or dataclasses.is_dataclass(annotation)
            or hasattr(annotation, "__pydantic_validator__")
            or hasattr(annotation, "__attrs_attrs__")
            or hasattr(annotation, "FromString")
        )
    origin = get_origin(annotation)
    if origin in (Union, types.UnionType):
        non_none = [arg for arg in get_args(annotation) if arg is not type(None)]
        return bool(non_none) and all(_is_structured_body_type(arg) for arg in non_none)
    return False


def _is_implicit_query_type(annotation: Any) -> bool:
    """Return True when an unmarked annotation represents a scalar or query collection type."""
    if annotation in _SCALAR_QUERY_TYPES:
        return True
    if inspect.isclass(annotation) and issubclass(annotation, enum.Enum):
        return True
    origin = get_origin(annotation)
    if origin is Literal:
        return True
    if origin in (Union, types.UnionType):
        non_none = [arg for arg in get_args(annotation) if arg is not type(None)]
        return bool(non_none) and all(_is_implicit_query_type(arg) for arg in non_none)
    if origin in _SEQUENCE_ORIGINS:
        args = get_args(annotation)
        return bool(args) and all(_is_implicit_query_type(arg) for arg in args if arg is not Ellipsis)
    return False


def _resolve_missing_skip_validation(decl: ParamDeclaration) -> Any:
    """Return default/None for an absent SkipValidation parameter or raise ParamValidationError."""
    if decl.has_default:
        return decl.default if decl.default_factory is None else decl.default_factory()
    if _allows_none(decl.annotation):
        return None
    message = f"Missing required {decl.location} parameter {decl.wire_name!r}"
    raise ParamValidationError(
        message,
        errors=({"location": decl.location, "field": decl.wire_name, "message": message},),
        status_code=400,
    )


def _build_param_validation_error(
    exc: msgspec.ValidationError,
    field_keys_by_name: Mapping[str, ParamKey],
) -> ParamValidationError:
    """Convert a msgspec.ValidationError from the compiled struct into a structured ParamValidationError."""
    raw_message = str(exc)
    field_name: str | None = None
    match = _AT_FIELD_RE.search(raw_message)
    if match is not None:
        field_name = match.group(1)
    else:
        missing_match = _MISSING_FIELD_RE.search(raw_message)
        if missing_match is not None:
            field_name = missing_match.group(1)

    if field_name is not None and field_name in field_keys_by_name:
        location, wire_name = field_keys_by_name[field_name]
        clean_message = raw_message.replace(f"$.{field_name}", f"{location}.{wire_name}").replace(
            f"`{field_name}`", f"`{wire_name}`"
        )
        return ParamValidationError(
            clean_message,
            errors=({"location": location, "field": wire_name, "message": clean_message},),
            status_code=400,
        )

    return ParamValidationError(
        raw_message,
        errors=({"location": "request", "field": "", "message": raw_message},),
        status_code=400,
    )


def _parse_query_dict(raw_query: Any) -> dict[str, Any]:
    """Parse a raw query string, bytes, or mapping into a single-value dictionary."""
    if not raw_query:
        return {}
    if isinstance(raw_query, Mapping):
        return {str(k): v for k, v in raw_query.items()}
    if isinstance(raw_query, bytes):
        raw_query = raw_query.decode("utf-8", errors="replace")
    if isinstance(raw_query, str):
        qs = raw_query.lstrip("?")
        if not qs:
            return {}
        return dict(parse_qsl(qs, keep_blank_values=True))
    return {}


def _parse_query_multi_dict(raw_query: Any) -> dict[str, list[Any]]:
    """Parse a raw query string, bytes, or mapping into a multi-value dictionary."""
    if not raw_query:
        return {}
    if isinstance(raw_query, Mapping):
        out: dict[str, list[Any]] = {}
        for k, v in raw_query.items():
            key = str(k)
            if isinstance(v, list):
                out[key] = v
            elif isinstance(v, tuple):
                out[key] = list(v)
            else:
                out[key] = [v]
        return out
    if isinstance(raw_query, bytes):
        raw_query = raw_query.decode("utf-8", errors="replace")
    if isinstance(raw_query, str):
        qs = raw_query.lstrip("?")
        if not qs:
            return {}
        out = {}
        for k, v in parse_qsl(qs, keep_blank_values=True):
            out.setdefault(k, []).append(v)
        return out
    return {}


def _lookup_header(headers: Any, lower_key: str) -> str | None:
    """Case-insensitively look up a header value from a mapping or tuple sequence."""
    if headers is None:
        return None
    if isinstance(headers, Mapping):
        if lower_key in headers:
            return str(headers[lower_key])
        for k, v in headers.items():
            if _ascii_lower(str(k)) == lower_key:
                return str(v)
        return None
    getter = getattr(headers, "get", None)
    if callable(getter):
        val = getter(lower_key)
        if val is not None:
            return str(val)
    if isinstance(headers, Sequence):
        for item in headers:
            if isinstance(item, tuple | list) and len(item) == 2:
                k, v = item
                k_str = k.decode("latin1") if isinstance(k, bytes) else str(k)
                if _ascii_lower(k_str) == lower_key:
                    return v.decode("latin1") if isinstance(v, bytes) else str(v)
    return None


def _build_header_map(headers: Any) -> dict[str, str]:
    """Normalize a request header collection into a lowercase-keyed dictionary."""
    if headers is None:
        return {}
    if isinstance(headers, Mapping):
        return {_ascii_lower(str(k)): str(v) for k, v in headers.items()}
    if isinstance(headers, Headers):
        return headers.as_dict()
    if isinstance(headers, Sequence):
        out: dict[str, str] = {}
        for item in headers:
            if isinstance(item, tuple | list) and len(item) == 2:
                k, v = item
                k_str = k.decode("latin1") if isinstance(k, bytes) else str(k)
                v_str = v.decode("latin1") if isinstance(v, bytes) else str(v)
                out[_ascii_lower(k_str)] = v_str
        return out
    return {}


def _extract_cookies(request: Any) -> dict[str, str]:
    """Extract cookies from the Cookie request header and optional request.cookies mapping."""
    cookies: dict[str, str] = {}
    cookie_header = _lookup_header(getattr(request, "headers", None), "cookie")
    if cookie_header:
        for part in cookie_header.split(";"):
            if "=" in part:
                k, v = part.split("=", 1)
                cookies[k.strip()] = v.strip()
    req_cookies = getattr(request, "cookies", None)
    if isinstance(req_cookies, Mapping):
        for k, v in req_cookies.items():
            cookies[str(k)] = str(v)
    return cookies


def _extract_raw_body_bytes(request: Any) -> bytes:
    """Read raw body bytes from request.body_view, request.body, or request.read()."""
    bv = getattr(request, "body_view", None)
    if bv is not None:
        return bytes(bv)
    body = getattr(request, "body", None)
    if body is None and hasattr(request, "read"):
        body = request.read()
    if body is None:
        return b""
    if isinstance(body, bytes):
        return body
    if isinstance(body, str):
        return body.encode("utf-8")
    return bytes(body)


def _is_request_body_empty(request: Any) -> bool:
    """Return True when the request carries zero body bytes."""
    bv = getattr(request, "body_view", None)
    if bv is not None:
        return len(bv) == 0
    body = getattr(request, "body", None)
    if body is None:
        return not hasattr(request, "read")
    return len(body) == 0
