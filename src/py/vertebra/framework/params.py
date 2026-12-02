"""Unified parameter and body markers with startup one-shot msgspec.Struct validation."""

from __future__ import annotations

import dataclasses
import enum
import inspect
import re
import types
from collections.abc import Callable, Mapping, Sequence
from collections.abc import Set as AbstractSet
from datetime import date, datetime, time
from decimal import Decimal
from types import MappingProxyType
from typing import Annotated, Any, Final, Literal, TypeAliasType, TypeVar, Union, get_args, get_origin
from urllib.parse import parse_qsl
from uuid import UUID

import msgspec

from vertebra._vertebra import Headers
from vertebra.framework.di._core import Dependency
from vertebra.typing import UNSET, VertebraError
from vertebra.utils.serializers import TypeAdapterPlan, ZeroCopyCodecRegistry

__all__ = (
    "Body",
    "BodyMarker",
    "FromBody",
    "FromCookie",
    "FromHeader",
    "FromPath",
    "FromQuery",
    "JSONBody",
    "LocationMarker",
    "MsgPackBody",
    "MultipartBody",
    "ParamConflictError",
    "ParamDeclaration",
    "ParamKey",
    "ParamValidationError",
    "Parameter",
    "ParameterLocation",
    "ParameterMarker",
    "RequestParams",
    "SkipValidation",
    "SkipValidationMarker",
    "URLEncodedBody",
    "compile_request_params",
    "extract_param_declaration",
)

type ParameterLocation = Literal["path", "query", "header", "cookie", "body"]
type ParamKey = tuple[ParameterLocation, str]

_T = TypeVar("_T")

_EMPTY_MAPPING: Final[Mapping[str, Any]] = MappingProxyType({})
_DEFAULT_BODY_MEDIA_TYPE: Final[str] = "application/json"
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
_AT_FIELD_RE: Final[re.Pattern[str]] = re.compile(r"- at `\$\.([A-Za-z0-9_]+)(?:\.[^`]*)?`")
_MISSING_FIELD_RE: Final[re.Pattern[str]] = re.compile(r"Object missing required field `([A-Za-z0-9_]+)`")


class ParamConflictError(VertebraError):
    """Raised at startup when declarations for the same (location, wire_name) are incompatible."""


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


class LocationMarker(msgspec.Struct, frozen=True, gc=False):
    """Litestar v3 parameter location marker attached via ``typing.Annotated``."""

    location: ParameterLocation
    media_type: str | None = None


class SkipValidationMarker(msgspec.Struct, frozen=True, gc=False):
    """Litestar v3 marker indicating runtime validation is skipped while retaining schema type."""


class ParameterMarker(msgspec.Struct, frozen=True, gc=False):
    """Litestar v2/v3 Parameter() specification for query, header, path, and cookie constraints."""

    query: str | None = None
    header: str | None = None
    cookie: str | None = None
    title: str | None = None
    description: str | None = None
    ge: int | float | None = None
    gt: int | float | None = None
    le: int | float | None = None
    lt: int | float | None = None
    multiple_of: int | float | None = None
    min_length: int | None = None
    max_length: int | None = None
    pattern: str | None = None
    default: Any = UNSET
    required: bool = True
    include_in_schema: bool = True


class BodyMarker(msgspec.Struct, frozen=True, gc=False):
    """Litestar v2/v3 Body() specification for request payload encoding and metadata."""

    media_type: str = "application/json"
    title: str | None = None
    description: str | None = None
    include_in_schema: bool = True


def Parameter(
    *,
    query: str | None = None,
    header: str | None = None,
    cookie: str | None = None,
    title: str | None = None,
    description: str | None = None,
    ge: int | float | None = None,
    gt: int | float | None = None,
    le: int | float | None = None,
    lt: int | float | None = None,
    multiple_of: int | float | None = None,
    min_length: int | None = None,
    max_length: int | None = None,
    pattern: str | None = None,
    default: Any = UNSET,
    required: bool = True,
    include_in_schema: bool = True,
) -> ParameterMarker:
    """Construct a Litestar v2/v3 compatible Parameter constraint marker."""
    return ParameterMarker(
        query=query,
        header=header,
        cookie=cookie,
        title=title,
        description=description,
        ge=ge,
        gt=gt,
        le=le,
        lt=lt,
        multiple_of=multiple_of,
        min_length=min_length,
        max_length=max_length,
        pattern=pattern,
        default=default,
        required=required,
        include_in_schema=include_in_schema,
    )


def Body(
    *,
    media_type: str = "application/json",
    title: str | None = None,
    description: str | None = None,
    include_in_schema: bool = True,
) -> BodyMarker:
    """Construct a Litestar v2/v3 compatible Body specification marker."""
    return BodyMarker(
        media_type=media_type,
        title=title,
        description=description,
        include_in_schema=include_in_schema,
    )


FromPath = Annotated[_T, LocationMarker("path")]
FromQuery = Annotated[_T, LocationMarker("query")]
FromHeader = Annotated[_T, LocationMarker("header")]
FromCookie = Annotated[_T, LocationMarker("cookie")]
FromBody = Annotated[_T, LocationMarker("body")]
JSONBody = Annotated[_T, LocationMarker("body", "application/json")]
MsgPackBody = Annotated[_T, LocationMarker("body", "application/x-msgpack")]
MultipartBody = Annotated[_T, LocationMarker("body", "multipart/form-data")]
URLEncodedBody = Annotated[_T, LocationMarker("body", "application/x-www-form-urlencoded")]
SkipValidation = Annotated[_T, SkipValidationMarker()]


class ParamDeclaration(msgspec.Struct, frozen=True, gc=False):
    """Normalized request parameter or body declaration for one consumer parameter.

    ``default`` is a static value. ``default_factory`` is set instead when the consumer is a ``msgspec.Struct``
    field that builds its default per construction; the declaration then reports ``has_default=True`` with
    ``default=None`` and an absent parameter resolves to a fresh factory result.
    """

    param_name: str
    location: ParameterLocation
    wire_name: str
    annotation: Any
    constraints: ParameterMarker | None = None
    media_type: str | None = None
    has_default: bool = False
    default: Any = None
    default_factory: Callable[[], Any] | None = None
    skip_validation: bool = False

    def __post_init__(self) -> None:
        """Normalize wire_name casing for headers and canonical body key."""
        if self.location == "header":
            normalized = self.wire_name.lower()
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
        if decl is None or plan is None:
            return None

        target_type = decl.annotation
        if target_type in _RAW_BUFFER_TYPES:
            raw_bytes = _extract_raw_body_bytes(request)
            if target_type is memoryview:
                bv = getattr(request, "body_view", None)
                return bv if bv is not None else memoryview(raw_bytes)
            if target_type is bytearray:
                return bytearray(raw_bytes)
            return raw_bytes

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
            target_type = (
                Any if (decl.skip_validation and decl.annotation not in _RAW_BUFFER_TYPES) else decl.annotation
            )
            body_plan = ZeroCopyCodecRegistry.compile(target_type)
            continue

        if decl.skip_validation:
            continue

        field_name = f"p_{idx}"
        field_names_by_key[decl.param_key] = field_name
        field_type = _build_constrained_field_type(decl.annotation, decl.constraints)

        if decl.has_default:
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

    loc_marker: LocationMarker | None = None
    param_marker: ParameterMarker | None = None
    body_marker: BodyMarker | None = None
    skip_validation = False

    for item in metadata:
        if isinstance(item, Dependency):
            return None
        if isinstance(item, SkipValidationMarker):
            skip_validation = True
            continue
        if isinstance(item, LocationMarker):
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
                loc_marker = LocationMarker(loc_marker.location, loc_marker.media_type or item.media_type)
            else:
                loc_marker = item
            continue
        if isinstance(item, ParameterMarker):
            if param_marker is not None:
                if _constraint_signature(param_marker) != _constraint_signature(item):
                    msg = f"Parameter {name!r} declares conflicting Parameter() constraint markers"
                    raise ParamConflictError(msg)
            else:
                param_marker = item
            continue
        if isinstance(item, BodyMarker):
            if body_marker is not None and body_marker.media_type != item.media_type:
                msg = f"Parameter {name!r} declares conflicting Body() media types {body_marker.media_type!r} and {item.media_type!r}"
                raise ParamConflictError(msg)
            body_marker = item
            continue

    has_explicit_marker = loc_marker is not None or param_marker is not None or body_marker is not None
    if require_explicit_marker and not has_explicit_marker:
        return None

    param_marker_loc = _extract_param_marker_location(name, param_marker)
    if loc_marker is not None and body_marker is not None and loc_marker.location != "body":
        msg = f"Parameter {name!r} cannot combine location {loc_marker.location!r} with Body()"
        raise ParamConflictError(msg)
    if loc_marker is not None and param_marker_loc is not None and loc_marker.location != param_marker_loc:
        msg = f"Parameter {name!r} declares conflicting locations {loc_marker.location!r} and {param_marker_loc!r}"
        raise ParamConflictError(msg)
    if body_marker is not None and param_marker is not None:
        msg = f"Parameter {name!r} cannot combine Body() and Parameter() markers"
        raise ParamConflictError(msg)

    effective_has_default = has_default
    effective_default = default
    if param_marker is not None:
        if param_marker.default is not UNSET:
            if default_factory is not None:
                msg = f"Parameter {name!r} cannot combine a default factory with Parameter default {param_marker.default!r}"
                raise ParamConflictError(msg)
            if effective_has_default and (
                effective_default != param_marker.default or type(effective_default) is not type(param_marker.default)
            ):
                msg = f"Parameter {name!r} has conflicting signature default {effective_default!r} and Parameter default {param_marker.default!r}"
                raise ParamConflictError(msg)
            effective_has_default = True
            effective_default = param_marker.default
        elif param_marker.required is False and not effective_has_default:
            effective_has_default = True
            effective_default = None

    if body_marker is not None or (loc_marker is not None and loc_marker.location == "body"):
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
        )

    if (loc_marker is not None and loc_marker.location == "header") or param_marker_loc == "header":
        header_name = (
            param_marker.header
            if (param_marker is not None and param_marker.header is not None)
            else name.replace("_", "-")
        ).lower()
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
        cookie_name = param_marker.cookie if (param_marker is not None and param_marker.cookie is not None) else name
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
        query_name = param_marker.query if (param_marker is not None and param_marker.query is not None) else name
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

    if (loc_marker is not None and loc_marker.location == "path") or name in path_param_names:
        return ParamDeclaration(
            param_name=name,
            location="path",
            wire_name=name,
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
            wire_name=name,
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


def _extract_param_marker_location(name: str, marker: ParameterMarker | None) -> ParameterLocation | None:
    """Return the explicit location declared on a ParameterMarker, rejecting multi-location markers."""
    if marker is None:
        return None
    locations: list[ParameterLocation] = []
    if marker.query is not None:
        locations.append("query")
    if marker.header is not None:
        locations.append("header")
    if marker.cookie is not None:
        locations.append("cookie")
    if len(locations) > 1:
        msg = f"Parameter {name!r} specifies multiple locations in Parameter(): {', '.join(locations)}"
        raise ParamConflictError(msg)
    return locations[0] if locations else None


def _constraint_signature(marker: ParameterMarker | None) -> tuple[Any, ...]:
    """Extract the normalized tuple of validation constraint values from a ParameterMarker."""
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


def _build_constrained_field_type(annotation: Any, marker: ParameterMarker | None) -> Any:
    """Attach msgspec.Meta validation constraints onto annotation when present."""
    if marker is None:
        return annotation
    meta_kwargs: dict[str, Any] = {}
    for field in _CONSTRAINT_FIELDS:
        val = getattr(marker, field)
        if val is not None:
            meta_kwargs[field] = val
    if not meta_kwargs:
        return annotation

    meta = msgspec.Meta(**meta_kwargs)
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
            if str(k).lower() == lower_key:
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
                if k_str.lower() == lower_key:
                    return v.decode("latin1") if isinstance(v, bytes) else str(v)
    return None


def _build_header_map(headers: Any) -> dict[str, str]:
    """Normalize a request header collection into a lowercase-keyed dictionary."""
    if headers is None:
        return {}
    if isinstance(headers, Mapping):
        return {str(k).lower(): str(v) for k, v in headers.items()}
    if isinstance(headers, Headers):
        return headers.as_dict()
    if isinstance(headers, Sequence):
        out: dict[str, str] = {}
        for item in headers:
            if isinstance(item, tuple | list) and len(item) == 2:
                k, v = item
                k_str = k.decode("latin1") if isinstance(k, bytes) else str(k)
                v_str = v.decode("latin1") if isinstance(v, bytes) else str(v)
                out[k_str.lower()] = v_str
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
