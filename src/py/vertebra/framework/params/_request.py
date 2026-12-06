"""Startup-compiled request parameter extraction, validation, and native Request readers."""

from __future__ import annotations

import re
import types
from types import MappingProxyType
from typing import TYPE_CHECKING, Annotated, Any, Final, Union, get_args, get_origin
from urllib.parse import parse_qsl

import msgspec

from vertebra.framework.params._declaration import _allows_none, _is_sequence_type
from vertebra.framework.params._markers import (
    _DEFAULT_BODY_MEDIA_TYPE,
    ParamConflictError,
    ParamValidationError,
    RawBody,
    _constraint_signature,
)
from vertebra.utils.serializers import ZeroCopyCodecRegistry

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping, Sequence

    from vertebra._vertebra import Headers, Request
    from vertebra.framework.params._declaration import ParamDeclaration
    from vertebra.framework.params._markers import ParameterKwarg, ParamKey
    from vertebra.utils.serializers import TypeAdapterPlan

__all__ = (
    "RequestParams",
    "compile_request_params",
)

_EMPTY_MAPPING: Final[Mapping[str, Any]] = MappingProxyType({})


class RequestParams:
    """Startup-compiled request parameter and body extractor backed by one msgspec.Struct."""

    __slots__ = (
        "_body_plan",
        "_cookie_decls",
        "_field_keys_by_name",
        "_header_decls",
        "_path_decls",
        "_query_decls",
        "_query_multi_decls",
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

        path_decls: list[_CompiledParamDecl] = []
        query_raw_decls: list[_CompiledQueryMultiDecl] = []
        header_decls: list[_CompiledParamDecl] = []
        cookie_decls: list[_CompiledParamDecl] = []
        has_sequence_query = False

        for decl in canonical_declarations:
            key = decl.param_key
            field_name = self.field_names_by_key.get(key)
            if decl.location == "path":
                path_decls.append((decl.wire_name, key, field_name, decl))
            elif decl.location == "query":
                is_seq = _is_sequence_type(decl.annotation)
                if is_seq:
                    has_sequence_query = True
                query_raw_decls.append((decl.wire_name, key, field_name, decl, is_seq))
            elif decl.location == "header":
                header_decls.append((decl.wire_name, key, field_name, decl))
            elif decl.location == "cookie":
                cookie_decls.append((decl.wire_name, key, field_name, decl))

        self._path_decls: tuple[_CompiledParamDecl, ...] = tuple(path_decls)
        self._query_decls: tuple[_CompiledParamDecl, ...]
        self._query_multi_decls: tuple[_CompiledQueryMultiDecl, ...]
        if has_sequence_query:
            self._query_decls = ()
            self._query_multi_decls = tuple(query_raw_decls)
        else:
            self._query_decls = tuple(
                (wire_name, key, field_name, decl) for wire_name, key, field_name, decl, _ in query_raw_decls
            )
            self._query_multi_decls = ()
        self._header_decls: tuple[_CompiledParamDecl, ...] = tuple(header_decls)
        self._cookie_decls: tuple[_CompiledParamDecl, ...] = tuple(cookie_decls)
        self.needs_path = bool(path_decls)
        self.needs_query = bool(query_raw_decls)
        self.needs_headers = bool(header_decls)
        self.needs_cookies = bool(cookie_decls)

    def extract_and_validate(
        self,
        request: Request,
        path_map: Mapping[str, Any] = _EMPTY_MAPPING,
    ) -> dict[ParamKey, Any]:
        """Extract all declared request inputs and validate non-body fields in one msgspec.convert call."""
        result: dict[ParamKey, Any] = {}
        if not self.canonical_declarations:
            return result

        validation_struct = self.validation_struct
        raw: dict[str, Any] | None = {} if validation_struct is not None else None

        path_decls = self._path_decls
        if path_decls:
            resolved_path: Mapping[str, Any] = request.path_params if path_map is _EMPTY_MAPPING else path_map
            _assign_map(path_decls, resolved_path, raw, result)

        if self.needs_query:
            raw_query = request.query
            query_multi_decls = self._query_multi_decls
            if query_multi_decls:
                query_multi = _parse_query_multi_dict(raw_query)
                for wire_name, key, field_name, decl, is_seq in query_multi_decls:
                    values = query_multi.get(wire_name)
                    if values is not None:
                        val: Any = values if is_seq else values[-1]
                        if field_name is None:
                            result[key] = val
                        elif raw is not None:
                            raw[field_name] = val
                    elif field_name is None:
                        result[key] = _resolve_missing_skip_validation(decl)
            else:
                _assign_map(self._query_decls, _parse_query_dict(raw_query), raw, result)

        header_decls = self._header_decls
        if header_decls:
            headers = request.headers
            if len(header_decls) == 1:
                wire_name, key, field_name, decl = header_decls[0]
                header_val = _lookup_header(headers, wire_name)
                if header_val is not None:
                    if field_name is None:
                        result[key] = header_val
                    elif raw is not None:
                        raw[field_name] = header_val
                elif field_name is None:
                    result[key] = _resolve_missing_skip_validation(decl)
            else:
                _assign_map(header_decls, _build_header_map(headers), raw, result)

        cookie_decls = self._cookie_decls
        if cookie_decls:
            _assign_map(cookie_decls, _extract_cookies(request), raw, result)

        if validation_struct is not None:
            try:
                validated_obj = msgspec.convert(raw, type=validation_struct, strict=False)
            except msgspec.ValidationError as exc:
                raise _build_param_validation_error(exc, self._field_keys_by_name) from exc
            for key, field_name in self._validated_entries:
                result[key] = getattr(validated_obj, field_name)

        body_decl = self.body_declaration
        if body_decl is not None:
            result[body_decl.param_key] = self._decode_body(request)

        return result

    def bind_consumer_kwargs(
        self,
        validated: Mapping[ParamKey, Any],
        consumer_declarations: Sequence[ParamDeclaration],
    ) -> dict[str, Any]:
        """Map validated ``ParamKey`` values onto a consumer's local parameter names."""
        kwargs: dict[str, Any] = {}
        for decl in consumer_declarations:
            val = validated.get(decl.param_key, _MISSING)
            if val is not _MISSING:
                kwargs[decl.param_name] = val
            elif decl.has_default:
                kwargs[decl.param_name] = decl.default if decl.default_factory is None else decl.default_factory()
        return kwargs

    def _decode_body(self, request: Request) -> Any:
        """Decode and validate the request body using the precompiled ZeroCopyCodecRegistry plan."""
        decl = self.body_declaration
        plan = self._body_plan
        if decl is None:
            return None

        target_type = decl.annotation
        if target_type is RawBody or target_type in _RAW_BUFFER_TYPES:
            if target_type is memoryview:
                return request.body_view
            raw_bytes = _extract_raw_body_bytes(request)
            if target_type is bytearray:
                return bytearray(raw_bytes)
            return raw_bytes

        if plan is None:
            return None

        effective_media = decl.media_type or _lookup_request_content_type(request)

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


type _CompiledParamDecl = tuple[str, ParamKey, str | None, ParamDeclaration]
type _CompiledQueryMultiDecl = tuple[str, ParamKey, str | None, ParamDeclaration, bool]

_MISSING: Final[object] = object()
_RAW_BUFFER_TYPES: Final[frozenset[type[Any]]] = frozenset({bytes, bytearray, memoryview})
_AT_FIELD_RE: Final[re.Pattern[str]] = re.compile(r"- at `\$\.([A-Za-z0-9_]+)(?:\.[^`]*)?`")
_MISSING_FIELD_RE: Final[re.Pattern[str]] = re.compile(r"Object missing required field `([A-Za-z0-9_]+)`")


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


def _assign_map(
    decls: tuple[_CompiledParamDecl, ...],
    mapping: Mapping[str, Any],
    raw: dict[str, Any] | None,
    result: dict[ParamKey, Any],
) -> None:
    """Assign extracted values from one request mapping into ``raw`` or ``result``."""
    if raw is None:
        for wire_name, key, field_name, decl in decls:
            if field_name is not None:
                continue
            val = mapping.get(wire_name, _MISSING)
            if val is not _MISSING:
                result[key] = val
            else:
                result[key] = _resolve_missing_skip_validation(decl)
        return
    for wire_name, key, field_name, decl in decls:
        val = mapping.get(wire_name, _MISSING)
        if val is not _MISSING:
            if field_name is not None:
                raw[field_name] = val
            else:
                result[key] = val
        elif field_name is None:
            result[key] = _resolve_missing_skip_validation(decl)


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


def _parse_query_dict(raw_query: str | None) -> dict[str, str]:
    """Parse a raw query string into a single-value dictionary."""
    if not raw_query:
        return {}
    qs = raw_query.lstrip("?")
    if not qs:
        return {}
    return dict(parse_qsl(qs, keep_blank_values=True))


def _parse_query_multi_dict(raw_query: str | None) -> dict[str, list[str]]:
    """Parse a raw query string into a multi-value dictionary."""
    if not raw_query:
        return {}
    qs = raw_query.lstrip("?")
    if not qs:
        return {}
    out: dict[str, list[str]] = {}
    for k, v in parse_qsl(qs, keep_blank_values=True):
        out.setdefault(k, []).append(v)
    return out


def _lookup_header(headers: Headers, lower_key: str) -> str | None:
    """Case-insensitively look up a header value from a native Headers collection."""
    return headers.get(lower_key)


def _lookup_request_content_type(request: Request | None) -> str:
    """Return the request Content-Type header or the default ``application/json`` media type."""
    if request is None:
        return _DEFAULT_BODY_MEDIA_TYPE
    return request.headers.get("content-type") or _DEFAULT_BODY_MEDIA_TYPE


def _build_header_map(headers: Headers) -> dict[str, str]:
    """Normalize a native Headers collection into a lowercase-keyed dictionary."""
    return headers.as_dict()


def _extract_cookies(request: Request) -> dict[str, str]:
    """Extract cookies from the native request Cookie header."""
    cookies: dict[str, str] = {}
    cookie_header = _lookup_header(request.headers, "cookie")
    if cookie_header:
        for part in cookie_header.split(";"):
            if "=" in part:
                k, v = part.split("=", 1)
                cookies[k.strip()] = v.strip()
    return cookies


def _extract_raw_body_bytes(request: Request) -> bytes:
    """Read raw body bytes from ``request.body_view``."""
    return bytes(request.body_view)


def _is_request_body_empty(request: Request) -> bool:
    """Return True when the request carries zero body bytes."""
    return len(request.body_view) == 0
