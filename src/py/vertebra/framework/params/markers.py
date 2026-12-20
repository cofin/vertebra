"""Parameter, body, and validation marker definitions and errors."""

import functools
import re
import types
from collections.abc import Sequence
from typing import Annotated, Any, Final, Literal, NewType, TypeAliasType, TypeVar, Union, get_args, get_origin

import msgspec

from vertebra.typing import Empty, VertebraError
from vertebra.utils.serializers.pydantic import get_pydantic_type_adapter, get_pydantic_validator

__all__ = (
    "_SEQUENCE_ORIGINS",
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
    "MsgPackBody",
    "MultipartBody",
    "ParamConflictError",
    "ParamKey",
    "ParamValidationError",
    "ParameterKwarg",
    "ParameterLocation",
    "PathParameter",
    "QueryParameter",
    "RawBody",
    "RequestBody",
    "SkipValidation",
    "URLEncodedBody",
    "_allows_none",
    "_build_body_validation_error",
    "_constraint_signature",
    "_extract_pydantic_validation_entries",
    "_format_pydantic_loc",
    "_is_sequence_type",
    "_parse_msgspec_error",
    "_pydantic_dec_hook",
    "_strip_wrappers",
)

type ParameterLocation = Literal["path", "query", "header", "cookie", "body"]
type ParamKey = tuple[ParameterLocation, str]

RawBody = NewType("RawBody", bytes)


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
        errors: "Sequence[dict[str, Any]]" = (),
        status_code: int = 400,
    ) -> None:
        """Initialize the validation error with HTTP status code and structured error entries."""
        self.status_code = status_code
        self.errors = tuple(errors)
        super().__init__(message)


class KwargDefinition(msgspec.Struct, frozen=True, kw_only=True):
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
        return self._cached_msgspec_meta(key)

    @staticmethod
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
        meta_kwargs: dict[str, Any] = {
            field: val for field, val in zip(_CONSTRAINT_FIELDS, values, strict=True) if val is not None
        }
        if not meta_kwargs:
            return None
        return msgspec.Meta(**meta_kwargs)


class ParameterKwarg(KwargDefinition, frozen=True, kw_only=True):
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
        name: Any = self.name
        if name is not None and (not isinstance(name, str) or not name):
            msg = f"Parameter name must be a non-empty string, got {name!r}"
            raise ParamConflictError(msg)
        if self.param_type is not None and self.param_type not in _PARAM_LOCATIONS:
            msg = f"Parameter param_type must be one of {sorted(_PARAM_LOCATIONS)!r}, got {self.param_type!r}"
            raise ParamConflictError(msg)

    @property
    def canonical_name(self) -> str | None:
        """Normalized wire name with ASCII characters lowercased for headers, or None."""
        if self.name is None:
            return None
        if self.param_type == "header":
            return _ascii_lower(self.name)
        return self.name

    @property
    def param_key(self) -> ParamKey | None:
        """Canonical ``(param_type, canonical_name)`` key when both are declared, or None."""
        if self.param_type is None or self.name is None:
            return None
        return (self.param_type, _ascii_lower(self.name) if self.param_type == "header" else self.name)


class QueryParameter(ParameterKwarg, frozen=True):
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


class HeaderParameter(ParameterKwarg, frozen=True):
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


class CookieParameter(ParameterKwarg, frozen=True):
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


class PathParameter(ParameterKwarg, frozen=True):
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


class BodyKwarg(KwargDefinition, frozen=True, kw_only=True):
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
    examples: "Sequence[Any] | None" = None,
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


_T = TypeVar("_T")


class _Location(msgspec.Struct, frozen=True, gc=False):
    """Internal parameter location metadata attached via ``typing.Annotated``."""

    location: ParameterLocation
    """Wire location where the parameter is read."""
    media_type: str | None = None
    """Optional explicit body media type for ``location == 'body'``."""


class _SkipValidation(msgspec.Struct, frozen=True, gc=False):
    """Internal metadata carried by ``SkipValidation[T]`` to bypass runtime validation."""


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

_DEFAULT_BODY_MEDIA_TYPE: Final[str] = "application/json"
_PARAM_LOCATIONS: Final[frozenset[str]] = frozenset({"path", "query", "header", "cookie"})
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
_AT_SUFFIX_RE: Final[re.Pattern[str]] = re.compile(r"\s*-\s+at\s+`\$([^`]*)`\s*$")
_MISSING_FIELD_RE: Final[re.Pattern[str]] = re.compile(r"Object missing required field `([^`]+)`")


def _ascii_lower(value: str) -> str:
    """Lowercase ASCII uppercase letters in ``value`` without locale-dependent case folding."""
    if value.isascii():
        return value.lower()
    return value.encode("utf-8").lower().decode("utf-8")


def _constraint_signature(marker: ParameterKwarg | None) -> tuple[Any, ...]:
    """Extract the normalized tuple of validation constraint values from a ``ParameterKwarg``."""
    if marker is None:
        return (None,) * len(_CONSTRAINT_FIELDS)
    return tuple(getattr(marker, field) for field in _CONSTRAINT_FIELDS)


def _parse_msgspec_error(raw_message: str) -> tuple[str, str | None]:
    """Strip trailing msgspec path context and return ``(clean_message, key)``."""
    at_match = _AT_SUFFIX_RE.search(raw_message)
    if at_match is not None:
        raw_path = at_match.group(1)
        at_path = raw_path.removeprefix(".")
        clean_message = raw_message[: at_match.start()].rstrip()
    else:
        at_path = ""
        clean_message = raw_message

    missing_match = _MISSING_FIELD_RE.search(clean_message)
    if missing_match is not None:
        missing_field = missing_match.group(1)
        key = f"{at_path}.{missing_field}" if at_path else missing_field
        return clean_message, key

    return clean_message, (at_path or None)


def _format_pydantic_loc(loc: Sequence[Any], *, prefix: str | None = None) -> str | None:
    """Format a Pydantic ``ValidationError`` ``loc`` tuple into bracketed dot notation."""
    parts: list[str] = [prefix] if prefix else []
    for segment in loc:
        if isinstance(segment, int) and not isinstance(segment, bool):
            if parts:
                parts[-1] = f"{parts[-1]}[{segment}]"
            else:
                parts.append(f"[{segment}]")
        else:
            parts.append(str(segment))
    return ".".join(parts) if parts else None


def _extract_pydantic_validation_entries(
    exc: BaseException,
    *,
    source: str,
    prefix: str | None = None,
) -> tuple[dict[str, Any], ...] | None:
    """Extract structured Litestar-compatible error entries from a Pydantic ``ValidationError``."""
    if type(exc).__name__ != "ValidationError":
        return None
    errors_fn = getattr(exc, "errors", None)
    if not callable(errors_fn):
        return None
    raw_errors: Any = errors_fn()
    if not raw_errors:
        return None
    entries: list[dict[str, Any]] = []
    for item in raw_errors:
        entry: dict[str, Any] = {
            "message": str(item.get("msg", "")),
            "source": source,
        }
        key = _format_pydantic_loc(item.get("loc", ()), prefix=prefix)
        if key is not None:
            entry["key"] = key
        entries.append(entry)
    return tuple(entries) if entries else None


def _pydantic_dec_hook(target_type: type[Any], obj: Any) -> Any:
    """Decode Pydantic models, dataclasses, or custom core-schema types inside ``msgspec.convert``."""
    validator = get_pydantic_validator(target_type)
    if validator is not None:
        return validator.validate_python(obj, strict=False)
    if hasattr(target_type, "__get_pydantic_core_schema__"):
        return get_pydantic_type_adapter(target_type).validate_python(obj, strict=False)
    msg = f"Objects of type {target_type!r} are not supported"
    raise NotImplementedError(msg)


def _strip_wrappers(annotation: Any) -> Any:
    """Unwrap outer ``Annotated``, ``NewType``, and ``TypeAliasType`` layers."""
    cursor = annotation
    seen: set[int] = set()
    while True:
        obj_id = id(cursor)
        if obj_id in seen:
            return cursor
        seen.add(obj_id)
        if isinstance(cursor, NewType):
            cursor = cursor.__supertype__
            continue
        if isinstance(cursor, TypeAliasType):
            cursor = cursor.__value__
            continue
        if get_origin(cursor) is Annotated:
            args = get_args(cursor)
            if not args:
                return cursor
            cursor = args[0]
            continue
        return cursor


def _allows_none(annotation: Any) -> bool:
    """Return True when annotation is NoneType, Any, or a union including NoneType."""
    stripped = _strip_wrappers(annotation)
    if stripped is Any or stripped is type(None):
        return True
    origin = get_origin(stripped)
    if origin in (Union, types.UnionType):
        return any(_allows_none(arg) for arg in get_args(stripped))
    return False


def _is_sequence_type(annotation: Any) -> bool:
    """Return True when annotation (or its non-None union arm) is a sequence collection type."""
    stripped = _strip_wrappers(annotation)
    origin = get_origin(stripped)
    if origin in (Union, types.UnionType):
        return any(_is_sequence_type(arg) for arg in get_args(stripped) if _strip_wrappers(arg) is not type(None))
    return origin in _SEQUENCE_ORIGINS


def _build_body_validation_error(exc: BaseException) -> ParamValidationError:
    """Convert a msgspec, Pydantic, or decoding exception into a body ``ParamValidationError``."""
    pydantic_entries = _extract_pydantic_validation_entries(exc, source="body")
    if pydantic_entries:
        return ParamValidationError(
            pydantic_entries[0]["message"],
            errors=pydantic_entries,
            status_code=400,
        )
    raw_message = str(exc)
    if isinstance(exc, msgspec.ValidationError):
        clean_message, key = _parse_msgspec_error(raw_message)
    else:
        clean_message, key = raw_message, None
    entry: dict[str, Any] = {"message": clean_message, "source": "body"}
    if key is not None:
        entry["key"] = key
    return ParamValidationError(
        clean_message,
        errors=(entry,),
        status_code=400,
    )
