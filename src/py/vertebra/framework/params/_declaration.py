"""Normalized parameter declarations and annotation inspection helpers."""

import dataclasses
import enum
import inspect
import types
from collections.abc import Callable, Sequence
from datetime import date, datetime, time
from decimal import Decimal
from typing import TYPE_CHECKING, Annotated, Any, Final, Literal, NewType, TypeAliasType, Union, get_args, get_origin
from uuid import UUID

import msgspec
from msgspec.inspect import is_struct_type

from vertebra.framework.di._core import Dependency
from vertebra.framework.params._markers import (
    _DEFAULT_BODY_MEDIA_TYPE,
    BodyKwarg,
    ParamConflictError,
    ParameterKwarg,
    ParameterLocation,
    RawBody,
    _ascii_lower,
    _Location,
    _SkipValidation,
)
from vertebra.framework.params._multipart import is_multipart_upload_annotation
from vertebra.typing import Empty, EmptyType

if TYPE_CHECKING:
    from collections.abc import Set as AbstractSet

    from vertebra.framework.params._markers import ParamKey

__all__ = (
    "ParamDeclaration",
    "_allows_none",
    "_attach_merged_meta",
    "extract_param_declaration",
)


class ParamDeclaration(msgspec.Struct, frozen=True):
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
    body_kwarg: BodyKwarg | None = None
    """Optional ``BodyKwarg`` descriptor preserving schema metadata for body parameters."""

    def __post_init__(self) -> None:
        """Normalize wire_name casing for headers and canonical body key."""
        if self.location == "header":
            normalized = _ascii_lower(self.wire_name)
            if normalized != self.wire_name:
                msgspec.structs.force_setattr(self, "wire_name", normalized)
        elif self.location == "body" and self.wire_name != "body":
            msgspec.structs.force_setattr(self, "wire_name", "body")

    @property
    def param_key(self) -> "ParamKey":
        """Canonical ``(location, wire_name)`` deduplication key."""
        return (self.location, self.wire_name)


def extract_param_declaration(
    name: str,
    raw_annotation: Any,
    *,
    has_default: bool = False,
    default: Any = None,
    default_factory: Callable[[], Any] | None = None,
    path_param_names: "AbstractSet[str]" = frozenset(),
    require_explicit_marker: bool = False,
) -> ParamDeclaration | None:
    """Inspect a parameter annotation and return its normalized ``ParamDeclaration``, or ``None``."""
    base_type, metadata = _unwrap_annotated(raw_annotation)

    extracted = _extract_annotation_markers(name, metadata)
    if extracted is None:
        return None
    loc_marker, param_marker, body_marker, skip_validation, extra_meta = extracted

    if _contains_empty_type(raw_annotation):
        msg = f"Parameter {name!r} cannot use EmptyType or Empty in its type annotation"
        raise ParamConflictError(msg)
    if base_type is msgspec.UnsetType or base_type is msgspec.UNSET:
        msg = f"Parameter {name!r} cannot use msgspec.UnsetType as a top-level parameter annotation"
        raise ParamConflictError(msg)

    if extra_meta is not None:
        base_type = _attach_merged_meta(base_type, extra_meta)

    is_raw_body = base_type is RawBody
    has_explicit_marker = loc_marker is not None or param_marker is not None or body_marker is not None or is_raw_body
    if require_explicit_marker and not has_explicit_marker:
        return None

    param_marker_loc = _validate_marker_combinations(
        name,
        loc_marker=loc_marker,
        param_marker=param_marker,
        body_marker=body_marker,
        is_raw_body=is_raw_body,
    )
    effective_has_default, effective_default = _resolve_effective_default(
        name,
        param_marker,
        body_marker,
        has_default=has_default,
        default=default,
        default_factory=default_factory,
    )

    explicit_loc = loc_marker.location if loc_marker is not None else param_marker_loc
    explicit_name = param_marker.name if param_marker is not None and param_marker.name is not None else None
    location: ParameterLocation
    wire_name: str
    constraints: ParameterKwarg | None = None
    media_type: str | None = None
    multipart_form_part_limit: int | None = None

    if is_raw_body or body_marker is not None or explicit_loc == "body":
        loc_mt = loc_marker.media_type if loc_marker is not None else None
        body_mt = body_marker.media_type if body_marker is not None else None
        if loc_mt is not None and body_mt is not None and loc_mt != body_mt:
            msg = f"Body parameter {name!r} declares conflicting media types {loc_mt!r} and {body_mt!r}"
            raise ParamConflictError(msg)
        location = "body"
        wire_name = "body"
        media_type = loc_mt or body_mt
        multipart_form_part_limit = body_marker.multipart_form_part_limit if body_marker is not None else None
    elif explicit_loc == "header":
        location = "header"
        wire_name = _ascii_lower(explicit_name if explicit_name is not None else name.replace("_", "-"))
        constraints = param_marker
    elif explicit_loc is not None:
        location = explicit_loc
        wire_name = explicit_name if explicit_name is not None else name
        constraints = param_marker
    elif name in path_param_names:
        location = "path"
        wire_name = explicit_name if explicit_name is not None else name
        constraints = param_marker
    elif param_marker is not None:
        location = "query"
        wire_name = explicit_name if explicit_name is not None else name
        constraints = param_marker
    elif is_multipart_upload_annotation(base_type):
        location = "body"
        wire_name = "body"
        media_type = "multipart/form-data"
    elif _is_structured_body_type(base_type):
        location = "body"
        wire_name = "body"
        media_type = _DEFAULT_BODY_MEDIA_TYPE
    elif _is_implicit_query_type(base_type):
        location = "query"
        wire_name = name
    else:
        return None

    return ParamDeclaration(
        param_name=name,
        location=location,
        wire_name=wire_name,
        annotation=base_type,
        constraints=constraints,
        media_type=media_type,
        has_default=effective_has_default,
        default=effective_default,
        default_factory=default_factory,
        skip_validation=skip_validation,
        multipart_form_part_limit=multipart_form_part_limit,
        body_kwarg=body_marker,
    )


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
_ANNOTATED_TYPES_FIELDS: Final[tuple[str, ...]] = (
    "gt",
    "ge",
    "lt",
    "le",
    "multiple_of",
    "min_length",
    "max_length",
)
_META_LOWER_BOUND_FIELDS: Final[frozenset[str]] = frozenset({"gt", "ge", "min_length"})
_META_UPPER_BOUND_FIELDS: Final[frozenset[str]] = frozenset({"lt", "le", "max_length"})
_META_ALL_FIELDS: Final[tuple[str, ...]] = (
    "gt",
    "ge",
    "lt",
    "le",
    "multiple_of",
    "min_length",
    "max_length",
    "pattern",
    "tz",
    "title",
    "description",
    "examples",
    "extra_json_schema",
    "extra",
)


def _contains_empty_type(annotation: Any, seen: set[int] | None = None) -> bool:
    """Return True when ``annotation`` or any nested type node is ``EmptyType`` or ``Empty``."""
    if annotation is EmptyType or isinstance(annotation, EmptyType):
        return True
    if seen is None:
        seen = set()
    obj_id = id(annotation)
    if obj_id in seen:
        return False
    seen.add(obj_id)
    if isinstance(annotation, TypeAliasType):
        return _contains_empty_type(annotation.__value__, seen)
    if isinstance(annotation, NewType):
        return _contains_empty_type(annotation.__supertype__, seen)
    if isinstance(annotation, list):
        return any(_contains_empty_type(item, seen) for item in annotation)
    origin = get_origin(annotation)
    if origin is not None and _contains_empty_type(origin, seen):
        return True
    args = get_args(annotation)
    if args:
        return any(_contains_empty_type(arg, seen) for arg in args)
    return False


def _extract_annotated_types_meta(item: Any) -> msgspec.Meta | None:
    """Extract ``msgspec.Meta`` structurally from an ``annotated_types`` constraint object."""
    mro = type(item).__mro__
    if not any(cls.__module__ == "annotated_types" for cls in mro):
        return None
    if any(cls.__name__ == "GroupedMetadata" for cls in mro):
        merged: msgspec.Meta | None = None
        for sub_item in item:
            sub_meta = _extract_annotated_types_meta(sub_item)
            merged = _merge_msgspec_meta(merged, sub_meta)
        return merged
    meta_kwargs: dict[str, Any] = {}
    for field in _ANNOTATED_TYPES_FIELDS:
        value = getattr(item, field, None)
        if value is not None:
            meta_kwargs[field] = value
    if not meta_kwargs:
        return None
    return msgspec.Meta(**meta_kwargs)


def _merge_msgspec_meta(first: msgspec.Meta | None, second: msgspec.Meta | None) -> msgspec.Meta | None:
    """Merge two ``msgspec.Meta`` instances by tightening bounds and overriding metadata."""
    if first is None:
        return second
    if second is None:
        return first
    merged_kwargs: dict[str, Any] = {}
    for field in _META_ALL_FIELDS:
        v1 = getattr(first, field)
        v2 = getattr(second, field)
        if field in _META_LOWER_BOUND_FIELDS:
            value = max(v1, v2) if v1 is not None and v2 is not None else (v2 if v2 is not None else v1)
        elif field in _META_UPPER_BOUND_FIELDS:
            value = min(v1, v2) if v1 is not None and v2 is not None else (v2 if v2 is not None else v1)
        else:
            value = v2 if v2 is not None else v1
        if value is not None:
            merged_kwargs[field] = value
    if not merged_kwargs:
        return None
    return msgspec.Meta(**merged_kwargs)


def _attach_merged_meta(annotation: Any, extra_meta: msgspec.Meta | None) -> Any:
    """Fold existing ``Meta``/``annotated_types`` metadata with ``extra_meta`` into one ``Annotated`` layer."""
    cursor = annotation
    merged_meta: msgspec.Meta | None = None
    other_non_meta: list[Any] = []
    while get_origin(cursor) is Annotated:
        args = get_args(cursor)
        if not args:
            break
        cursor = args[0]
        for item in args[1:]:
            if isinstance(item, msgspec.Meta):
                merged_meta = _merge_msgspec_meta(merged_meta, item)
            else:
                at_meta = _extract_annotated_types_meta(item)
                if at_meta is not None:
                    merged_meta = _merge_msgspec_meta(merged_meta, at_meta)
                else:
                    other_non_meta.append(item)

    merged_meta = _merge_msgspec_meta(merged_meta, extra_meta)
    origin = get_origin(cursor)
    if origin in (Union, types.UnionType):
        args = get_args(cursor)
        non_none = [arg for arg in args if arg is not type(None)]
        if len(non_none) == 1 and len(non_none) < len(args):
            wrapped_arm = _attach_merged_meta(non_none[0], merged_meta)
            rebuilt = wrapped_arm | None
            if other_non_meta:
                return Annotated[(rebuilt, *other_non_meta)]
            return rebuilt

    if merged_meta is None and not other_non_meta:
        return cursor
    meta_items: list[Any] = [merged_meta, *other_non_meta] if merged_meta is not None else other_non_meta
    return Annotated[(cursor, *meta_items)]


def _strip_annotated(annotation: Any) -> Any:
    """Unwrap outer ``Annotated`` layers without modifying non-``Annotated`` types."""
    cursor = annotation
    while get_origin(cursor) is Annotated:
        args = get_args(cursor)
        if not args:
            break
        cursor = args[0]
    return cursor


def _unwrap_annotated(raw_annotation: Any) -> tuple[Any, tuple[Any, ...]]:
    """Unwrap nested Annotated, TypeAliasType, NewType (except RawBody), and normalize union arms."""
    layers: list[tuple[Any, ...]] = []
    cursor = raw_annotation
    seen: set[int] = set()
    while True:
        obj_id = id(cursor)
        if obj_id in seen:
            break
        seen.add(obj_id)
        if cursor is RawBody:
            break
        if isinstance(cursor, NewType):
            cursor = cursor.__supertype__
            continue
        if isinstance(cursor, TypeAliasType):
            cursor = cursor.__value__
            continue
        origin = get_origin(cursor)
        if origin is Annotated:
            args = get_args(cursor)
            if not args:
                break
            cursor = args[0]
            layers.append(args[1:])
            continue
        if isinstance(origin, TypeAliasType):
            type_params = origin.__type_params__
            type_args = get_args(cursor)
            if type_params and len(type_params) == len(type_args):
                cursor = _substitute_type_params(origin.__value__, dict(zip(type_params, type_args, strict=True)))
                continue
        break

    origin = get_origin(cursor)
    if origin in (Union, types.UnionType):
        arms = get_args(cursor)
        normalized_arms: list[Any] = []
        for arm in arms:
            if arm is type(None):
                normalized_arms.append(arm)
                continue
            arm_base, arm_metadata = _unwrap_annotated(arm)
            arm_meta: msgspec.Meta | None = None
            arm_other: list[Any] = []
            for item in arm_metadata:
                if isinstance(item, msgspec.Meta):
                    arm_meta = _merge_msgspec_meta(arm_meta, item)
                else:
                    at_meta = _extract_annotated_types_meta(item)
                    if at_meta is not None:
                        arm_meta = _merge_msgspec_meta(arm_meta, at_meta)
                    else:
                        arm_other.append(item)
            arm_target = Annotated[(arm_base, *arm_other)] if arm_other else arm_base
            normalized_arms.append(_attach_merged_meta(arm_target, arm_meta))
        rebuilt: Any = normalized_arms[0]
        for arm in normalized_arms[1:]:
            rebuilt = rebuilt | arm
        cursor = rebuilt

    metadata: list[Any] = []
    for layer in reversed(layers):
        metadata.extend(layer)
    return cursor, tuple(metadata)


def _extract_annotation_markers(
    name: str,
    metadata: tuple[Any, ...],
) -> tuple[_Location | None, ParameterKwarg | None, BodyKwarg | None, bool, msgspec.Meta | None] | None:
    if any(isinstance(item, Dependency) for item in metadata):
        return None

    loc_marker: _Location | None = None
    param_marker: ParameterKwarg | None = None
    body_marker: BodyKwarg | None = None
    skip_validation = False
    extra_meta: msgspec.Meta | None = None

    for item in metadata:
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
                msg = f"Parameter {name!r} declares duplicate ParameterKwarg markers"
                raise ParamConflictError(msg)
            param_marker = item
            continue
        if isinstance(item, BodyKwarg):
            if body_marker is not None:
                msg = f"Parameter {name!r} declares duplicate BodyKwarg markers"
                raise ParamConflictError(msg)
            body_marker = item
            continue
        if isinstance(item, msgspec.Meta):
            extra_meta = _merge_msgspec_meta(extra_meta, item)
            continue
        at_meta = _extract_annotated_types_meta(item)
        if at_meta is not None:
            extra_meta = _merge_msgspec_meta(extra_meta, at_meta)

    return loc_marker, param_marker, body_marker, skip_validation, extra_meta


def _validate_marker_combinations(
    name: str,
    *,
    loc_marker: _Location | None,
    param_marker: ParameterKwarg | None,
    body_marker: BodyKwarg | None,
    is_raw_body: bool,
) -> ParameterLocation | None:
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
    return param_marker_loc


def _resolve_effective_default(
    name: str,
    param_marker: ParameterKwarg | None,
    body_marker: BodyKwarg | None = None,
    *,
    has_default: bool,
    default: Any,
    default_factory: Callable[[], Any] | None,
) -> tuple[bool, Any]:
    if has_default and (default is msgspec.UNSET or default is Empty or isinstance(default, EmptyType)):
        msg = f"Parameter {name!r} cannot use sentinel {default!r} as a default value"
        raise ParamConflictError(msg)
    if body_marker is not None and body_marker.default is msgspec.UNSET:
        msg = f"Parameter {name!r} cannot use msgspec.UNSET as BodyKwarg default"
        raise ParamConflictError(msg)
    effective_has_default = has_default
    effective_default = default
    if param_marker is not None:
        if param_marker.default is msgspec.UNSET:
            msg = f"Parameter {name!r} cannot use msgspec.UNSET as ParameterKwarg default"
            raise ParamConflictError(msg)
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
    return effective_has_default, effective_default


def _substitute_type_params(annotation: Any, mapping: dict[Any, Any]) -> Any:
    """Substitute PEP 695 TypeVar parameters inside a generic TypeAliasType value."""
    if isinstance(annotation, list):
        return [_substitute_type_params(item, mapping) for item in annotation]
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
        new_base = _substitute_type_params(args[0], mapping)
        return Annotated[(new_base, *args[1:])]
    new_args = tuple(_substitute_type_params(arg, mapping) for arg in args)
    if origin in (Union, types.UnionType):
        result: Any = new_args[0]
        for arm in new_args[1:]:
            result = result | arm
        return result
    if len(new_args) == 1:
        return origin[new_args[0]]
    return origin[new_args]


def _allows_none(annotation: Any) -> bool:
    """Return True when annotation is NoneType, Any, or a union including NoneType."""
    stripped = _strip_annotated(annotation)
    if stripped is Any or stripped is type(None):
        return True
    origin = get_origin(stripped)
    if origin in (Union, types.UnionType):
        return any(_allows_none(arg) for arg in get_args(stripped))
    return False


def _is_sequence_type(annotation: Any) -> bool:
    """Return True when annotation (or its non-None union arm) is a sequence collection type."""
    stripped = _strip_annotated(annotation)
    origin = get_origin(stripped)
    if origin in (Union, types.UnionType):
        return any(_is_sequence_type(arg) for arg in get_args(stripped) if _strip_annotated(arg) is not type(None))
    return origin in _SEQUENCE_ORIGINS


def _is_structured_body_type(annotation: Any) -> bool:
    """Return True when annotation is a structured payload type decoded from request body."""
    stripped = _strip_annotated(annotation)
    if inspect.isclass(stripped):
        return (
            is_struct_type(stripped)
            or dataclasses.is_dataclass(stripped)
            or hasattr(stripped, "__pydantic_validator__")
            or hasattr(stripped, "__attrs_attrs__")
            or hasattr(stripped, "FromString")
        )
    origin = get_origin(stripped)
    if origin in (Union, types.UnionType):
        non_none = [arg for arg in get_args(stripped) if _strip_annotated(arg) is not type(None)]
        return bool(non_none) and all(_is_structured_body_type(arg) for arg in non_none)
    return False


def _is_implicit_query_type(annotation: Any) -> bool:
    """Return True when an unmarked annotation represents a scalar or query collection type."""
    stripped = _strip_annotated(annotation)
    if stripped in _SCALAR_QUERY_TYPES:
        return True
    if inspect.isclass(stripped) and issubclass(stripped, enum.Enum):
        return True
    origin = get_origin(stripped)
    if origin is Literal:
        return True
    if origin in (Union, types.UnionType):
        non_none = [arg for arg in get_args(stripped) if _strip_annotated(arg) is not type(None)]
        return bool(non_none) and all(_is_implicit_query_type(arg) for arg in non_none)
    if origin in _SEQUENCE_ORIGINS:
        args = get_args(stripped)
        return bool(args) and all(_is_implicit_query_type(arg) for arg in args if arg is not Ellipsis)
    return False
