"""Startup-compiled request parameter extraction, validation, and native Request readers."""

import operator
import re
from collections.abc import Callable, Mapping, Sequence
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Final
from urllib.parse import parse_qsl

import msgspec

from vertebra.framework.cookies import parse_cookies
from vertebra.framework.exceptions import PayloadTooLargeException
from vertebra.framework.params._multipart import compile_multipart_plan, is_multipart_upload_annotation
from vertebra.framework.params.declaration import attach_merged_meta
from vertebra.framework.params.markers import (
    DEFAULT_BODY_MEDIA_TYPE,
    ParamConflictError,
    ParamValidationError,
    RawBody,
    allows_none,
    build_body_validation_error,
    constraint_signature,
    extract_pydantic_validation_entries,
    is_sequence_type,
    parse_msgspec_error,
    pydantic_dec_hook,
)
from vertebra.utils.serializers import TypeCodecRegistry
from vertebra.utils.serializers.pydantic import is_pydantic_schema_type

if TYPE_CHECKING:
    from vertebra._vertebra import Request
    from vertebra.framework.params.declaration import ParamDeclaration
    from vertebra.framework.params.markers import ParameterKwarg, ParamKey
    from vertebra.utils.serializers import TypeCodecPlan

type TypeDecoderEntry = tuple[Callable[[Any], bool], Callable[[Any, Any], Any]]
type TypeDecodersInput = Sequence[TypeDecoderEntry] | Mapping[Any, Callable[[Any], Any]] | None

__all__ = ("RequestParams", "compile_request_params")

_EMPTY_MAPPING: Final[Mapping[str, Any]] = MappingProxyType({})
_DIRECT_HEADER_LOOKUP_LIMIT: Final[int] = 4


class RequestParams:
    """Startup-compiled request parameter and body extractor backed by one msgspec.Struct."""

    __slots__ = (
        "_body_decoder",
        "_body_plan",
        "_cookie_decls",
        "_dec_hook",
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

    declarations: "tuple[ParamDeclaration, ...]"
    canonical_declarations: "tuple[ParamDeclaration, ...]"
    field_names_by_key: "MappingProxyType[ParamKey, str]"
    validation_struct: type[msgspec.Struct] | None
    needs_path: bool
    needs_query: bool
    needs_headers: bool
    needs_cookies: bool
    body_declaration: "ParamDeclaration | None"

    def __init__(
        self,
        *,
        declarations: "tuple[ParamDeclaration, ...]",
        canonical_declarations: "tuple[ParamDeclaration, ...]",
        field_names_by_key: "Mapping[ParamKey, str]",
        validation_struct: type[msgspec.Struct] | None,
        body_declaration: "ParamDeclaration | None",
        body_plan: "TypeCodecPlan | None",
        dec_hook: Callable[[type[Any], Any], Any] | None = None,
    ) -> None:
        """Initialize the precompiled parameter extraction and validation plan."""
        self.declarations = declarations
        self.canonical_declarations = canonical_declarations
        self.field_names_by_key = MappingProxyType(dict(field_names_by_key))
        self.validation_struct = validation_struct
        self.body_declaration = body_declaration
        self._body_plan = body_plan
        self._dec_hook = dec_hook
        self._field_keys_by_name: dict[str, ParamKey] = {
            field_name: key for key, field_name in self.field_names_by_key.items()
        }
        self._validated_entries: tuple[tuple[ParamKey, str], ...] = tuple(self.field_names_by_key.items())

        path_decls: list[_CompiledParamDecl] = []
        query_raw_decls: list[_CompiledMultiDecl] = []
        header_decls: list[_CompiledMultiDecl] = []
        cookie_decls: list[_CompiledParamDecl] = []
        has_sequence_query = False

        for decl in canonical_declarations:
            key = decl.param_key
            field_name = self.field_names_by_key.get(key)
            if decl.location == "path":
                path_decls.append((decl.wire_name, key, field_name, decl))
            elif decl.location == "query":
                is_seq = is_sequence_type(decl.annotation)
                if is_seq:
                    has_sequence_query = True
                query_raw_decls.append((decl.wire_name, key, field_name, decl, is_seq))
            elif decl.location == "header":
                header_decls.append((decl.wire_name, key, field_name, decl, is_sequence_type(decl.annotation)))
            elif decl.location == "cookie":
                cookie_decls.append((decl.wire_name, key, field_name, decl))

        self._path_decls: tuple[_CompiledParamDecl, ...] = tuple(path_decls)
        self._query_decls: tuple[_CompiledParamDecl, ...]
        self._query_multi_decls: tuple[_CompiledMultiDecl, ...]
        if has_sequence_query:
            self._query_decls = ()
            self._query_multi_decls = tuple(query_raw_decls)
        else:
            self._query_decls = tuple(
                (wire_name, key, field_name, decl) for wire_name, key, field_name, decl, _ in query_raw_decls
            )
            self._query_multi_decls = ()
        self._header_decls: tuple[_CompiledMultiDecl, ...] = tuple(header_decls)
        self._cookie_decls: tuple[_CompiledParamDecl, ...] = tuple(cookie_decls)
        self.needs_path = bool(path_decls)
        self.needs_query = bool(query_raw_decls)
        self.needs_headers = bool(header_decls)
        self.needs_cookies = bool(cookie_decls)

        if body_declaration is not None:
            target_type = body_declaration.annotation
            self._body_decoder: Callable[[Request], Any] | None = _compile_body_decoder(
                body_declaration,
                body_plan,
                is_multipart_target=is_multipart_upload_annotation(target_type),
                is_static_multipart_media=bool(
                    body_declaration.media_type and "multipart/form-data" in body_declaration.media_type.lower()
                ),
                allows_none_body=allows_none(target_type),
            )
        else:
            self._body_decoder = None

    def extract_and_validate(
        self,
        request: "Request",
        path_map: "Mapping[str, Any]" = _EMPTY_MAPPING,
    ) -> "dict[ParamKey, Any]":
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
            header_dict: Mapping[str, str] | None = (
                None if len(header_decls) <= _DIRECT_HEADER_LOOKUP_LIMIT else headers.as_dict()
            )
            for wire_name, key, field_name, decl, is_seq in header_decls:
                if is_seq:
                    values = headers.get_all(wire_name)
                    header_val: Any = values or None
                elif header_dict is not None:
                    header_val = header_dict.get(wire_name)
                else:
                    header_val = headers.get_last(wire_name)
                if header_val is not None:
                    if field_name is None:
                        result[key] = header_val
                    elif raw is not None:
                        raw[field_name] = header_val
                elif field_name is None:
                    result[key] = _resolve_missing_skip_validation(decl)

        cookie_decls = self._cookie_decls
        if cookie_decls:
            _assign_map(cookie_decls, parse_cookies(request.headers.get_all("cookie")), raw, result)

        if validation_struct is not None:
            dec_hook = self._dec_hook
            try:
                if dec_hook is None:
                    validated_obj = msgspec.convert(raw, type=validation_struct, strict=False)
                else:
                    validated_obj = msgspec.convert(raw, type=validation_struct, strict=False, dec_hook=dec_hook)
            except msgspec.ValidationError as exc:
                raise _build_param_validation_error(exc, self._field_keys_by_name) from exc
            for key, field_name in self._validated_entries:
                result[key] = getattr(validated_obj, field_name)

        body_decl = self.body_declaration
        if body_decl is not None:
            result[body_decl.param_key] = self._decode_body(request)

        return result

    def compile_positional_extractor(
        self,
        param_keys: "tuple[ParamKey, ...]",
    ) -> "Callable[[Request, Mapping[str, Any]], tuple[Any, ...]] | None":
        """Compile a positional tuple extractor when all route parameters are validated via ``validation_struct``."""
        validation_struct = self.validation_struct
        if (
            not param_keys
            or validation_struct is None
            or self.body_declaration is not None
            or len(self.field_names_by_key) != len(self.canonical_declarations)
        ):
            return None

        field_names_by_key = self.field_names_by_key
        ordered_field_names: list[str] = []
        for param_key in param_keys:
            field_name = field_names_by_key.get(param_key)
            if field_name is None:
                return None
            ordered_field_names.append(field_name)

        if (
            self._dec_hook is None
            and len(param_keys) == len(self.canonical_declarations)
            and len(set(param_keys)) == len(param_keys)
        ):
            decl_by_key = {decl.param_key: decl for decl in self.canonical_declarations}
            ordered_decls = tuple(decl_by_key[param_key] for param_key in param_keys if param_key in decl_by_key)
            if len(ordered_decls) == len(param_keys) and all(
                _is_unconstrained_scalar_decl(decl) for decl in ordered_decls
            ):
                return _compile_scalar_positional_extractor(ordered_decls)

        is_single = len(ordered_field_names) == 1
        field0 = ordered_field_names[0]

        populator_tuple = _compile_raw_populators(
            self._path_decls,
            self._query_multi_decls,
            self._query_decls,
            self._header_decls,
            self._cookie_decls,
        )
        field_keys_by_name = self._field_keys_by_name
        dec_hook = self._dec_hook
        convert = msgspec.convert
        validation_error = msgspec.ValidationError

        if is_single:

            def _extract_positional_single(
                request: "Request",
                path_map: "Mapping[str, Any]" = _EMPTY_MAPPING,
            ) -> tuple[Any, ...]:
                raw: dict[str, Any] = {}
                for populate in populator_tuple:
                    populate(raw, request, path_map)
                try:
                    validated_obj = (
                        convert(raw, type=validation_struct, strict=False)
                        if dec_hook is None
                        else convert(raw, type=validation_struct, strict=False, dec_hook=dec_hook)
                    )
                except validation_error as exc:
                    raise _build_param_validation_error(exc, field_keys_by_name) from exc
                return (getattr(validated_obj, field0),)

            return _extract_positional_single

        multi_getter: Callable[[Any], tuple[Any, ...]] = operator.attrgetter(*ordered_field_names)

        def _extract_positional(
            request: "Request",
            path_map: "Mapping[str, Any]" = _EMPTY_MAPPING,
        ) -> tuple[Any, ...]:
            raw: dict[str, Any] = {}
            for populate in populator_tuple:
                populate(raw, request, path_map)
            try:
                validated_obj = (
                    convert(raw, type=validation_struct, strict=False)
                    if dec_hook is None
                    else convert(raw, type=validation_struct, strict=False, dec_hook=dec_hook)
                )
            except validation_error as exc:
                raise _build_param_validation_error(exc, field_keys_by_name) from exc
            return multi_getter(validated_obj)

        return _extract_positional

    def bind_consumer_kwargs(
        self,
        validated: "Mapping[ParamKey, Any]",
        consumer_declarations: "Sequence[ParamDeclaration]",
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

    def _decode_body(self, request: "Request") -> Any:
        """Decode and validate the request body using the precompiled decoder."""
        decoder = self._body_decoder
        if decoder is None:
            return None
        return decoder(request)


def compile_request_params(
    declarations: "Sequence[ParamDeclaration]",
    *,
    type_decoders: TypeDecodersInput = None,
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
    body_plan: TypeCodecPlan | None = None
    needs_custom_dec_hook = bool(type_decoders)

    for idx, decl in enumerate(canonical_decls):
        if decl.location == "body":
            body_declaration = decl
            if decl.annotation is RawBody or decl.annotation in _RAW_BUFFER_TYPES:
                body_plan = TypeCodecRegistry.compile(bytes)
            else:
                target_type = Any if decl.skip_validation else decl.annotation
                body_plan = TypeCodecRegistry.compile(target_type)
            continue

        if decl.skip_validation:
            continue

        if not needs_custom_dec_hook and is_pydantic_schema_type(decl.annotation):
            needs_custom_dec_hook = True

        field_name = f"p_{idx}"
        field_names_by_key[decl.param_key] = field_name
        field_type = _build_constrained_field_type(decl.annotation, decl.constraints)

        if decl.has_default:
            if decl.default is None and decl.default_factory is None and not allows_none(decl.annotation):
                field_type = field_type | None
            struct_fields.append(_make_struct_field(field_name, field_type, decl.default, decl.default_factory))
        elif allows_none(decl.annotation):
            struct_fields.append((field_name, field_type, None))
        else:
            struct_fields.append((field_name, field_type))

    validation_struct: type[msgspec.Struct] | None = None
    if struct_fields:
        validation_struct = msgspec.defstruct(
            "RequestParamsStruct",
            struct_fields,
            kw_only=True,
        )

    dec_hook = _build_dec_hook(type_decoders) if needs_custom_dec_hook else None

    return RequestParams(
        declarations=all_decls,
        canonical_declarations=canonical_decls,
        field_names_by_key=field_names_by_key,
        validation_struct=validation_struct,
        body_declaration=body_declaration,
        body_plan=body_plan,
        dec_hook=dec_hook,
    )


type _CompiledParamDecl = tuple[str, ParamKey, str | None, ParamDeclaration]
type _CompiledMultiDecl = tuple[str, ParamKey, str | None, ParamDeclaration, bool]
type _ScalarCoercer = Callable[[Any, str, str], Any]

_MISSING: Final[object] = object()
_RAW_BUFFER_TYPES: Final[frozenset[type[Any]]] = frozenset({bytes, bytearray, memoryview})
_PLAIN_SCALAR_TYPES: Final[frozenset[type[Any]]] = frozenset({str, int, float, bool})
_SYNTHETIC_FIELD_RE: Final[re.Pattern[str]] = re.compile(r"^([A-Za-z0-9_]+)(.*)$")


def _make_path_populator(
    path_fields: tuple[tuple[str, str], ...],
) -> "Callable[[dict[str, Any], Request, Mapping[str, Any]], None]":
    def _populate(raw: dict[str, Any], request: "Request", path_map: "Mapping[str, Any]") -> None:
        resolved_path: Mapping[str, Any] = path_map or request.path_params
        for wire_name, field_name in path_fields:
            val = resolved_path.get(wire_name, _MISSING)
            if val is not _MISSING:
                raw[field_name] = val

    return _populate


def _make_query_multi_populator(
    query_multi_fields: tuple[tuple[str, str, bool], ...],
) -> "Callable[[dict[str, Any], Request, Mapping[str, Any]], None]":
    def _populate(raw: dict[str, Any], request: "Request", _path_map: "Mapping[str, Any]") -> None:
        raw_query = request.query
        if raw_query:
            query_multi = _parse_query_multi_dict(raw_query)
            for wire_name, field_name, is_seq in query_multi_fields:
                values = query_multi.get(wire_name)
                if values is not None:
                    raw[field_name] = values if is_seq else values[-1]

    return _populate


def _make_query_populator(
    query_fields: tuple[tuple[str, str], ...],
) -> "Callable[[dict[str, Any], Request, Mapping[str, Any]], None]":
    def _populate(raw: dict[str, Any], request: "Request", _path_map: "Mapping[str, Any]") -> None:
        raw_query = request.query
        if raw_query:
            query_dict = _parse_query_dict(raw_query)
            for wire_name, field_name in query_fields:
                val = query_dict.get(wire_name, _MISSING)
                if val is not _MISSING:
                    raw[field_name] = val

    return _populate


def _make_header_populator(
    header_fields: tuple[tuple[str, str, bool], ...],
) -> "Callable[[dict[str, Any], Request, Mapping[str, Any]], None]":
    if len(header_fields) <= _DIRECT_HEADER_LOOKUP_LIMIT:

        def _populate_direct(raw: dict[str, Any], request: "Request", _path_map: "Mapping[str, Any]") -> None:
            headers = request.headers
            for wire_name, field_name, is_seq in header_fields:
                if is_seq:
                    values = headers.get_all(wire_name)
                    if values:
                        raw[field_name] = values
                else:
                    header_val = headers.get_last(wire_name)
                    if header_val is not None:
                        raw[field_name] = header_val

        return _populate_direct

    def _populate_dict(raw: dict[str, Any], request: "Request", _path_map: "Mapping[str, Any]") -> None:
        headers = request.headers
        header_dict = headers.as_dict()
        for wire_name, field_name, is_seq in header_fields:
            if is_seq:
                values = headers.get_all(wire_name)
                if values:
                    raw[field_name] = values
            else:
                val = header_dict.get(wire_name, _MISSING)
                if val is not _MISSING:
                    raw[field_name] = val

    return _populate_dict


def _make_cookie_populator(
    cookie_fields: tuple[tuple[str, str], ...],
) -> "Callable[[dict[str, Any], Request, Mapping[str, Any]], None]":
    def _populate(raw: dict[str, Any], request: "Request", _path_map: "Mapping[str, Any]") -> None:
        cookies = parse_cookies(request.headers.get_all("cookie"))
        if cookies:
            for wire_name, field_name in cookie_fields:
                val = cookies.get(wire_name, _MISSING)
                if val is not _MISSING:
                    raw[field_name] = val

    return _populate


def _compile_raw_populators(
    path_decls: tuple[_CompiledParamDecl, ...],
    query_multi_decls: tuple[_CompiledMultiDecl, ...],
    query_decls: tuple[_CompiledParamDecl, ...],
    header_decls: tuple[_CompiledMultiDecl, ...],
    cookie_decls: tuple[_CompiledParamDecl, ...],
) -> "tuple[Callable[[dict[str, Any], Request, Mapping[str, Any]], None], ...]":
    """Assemble only the active per-source raw-dict populator callables at compile time."""
    populators: list[Callable[[dict[str, Any], Request, Mapping[str, Any]], None]] = []
    path_fields = tuple((wire_name, field_name) for wire_name, _, field_name, _ in path_decls if field_name is not None)
    if path_fields:
        populators.append(_make_path_populator(path_fields))
    query_multi_fields = tuple(
        (wire_name, field_name, is_seq)
        for wire_name, _, field_name, _, is_seq in query_multi_decls
        if field_name is not None
    )
    if query_multi_fields:
        populators.append(_make_query_multi_populator(query_multi_fields))
    else:
        query_fields = tuple(
            (wire_name, field_name) for wire_name, _, field_name, _ in query_decls if field_name is not None
        )
        if query_fields:
            populators.append(_make_query_populator(query_fields))
    header_fields = tuple(
        (wire_name, field_name, is_seq)
        for wire_name, _, field_name, _, is_seq in header_decls
        if field_name is not None
    )
    if header_fields:
        populators.append(_make_header_populator(header_fields))
    cookie_fields = tuple(
        (wire_name, field_name) for wire_name, _, field_name, _ in cookie_decls if field_name is not None
    )
    if cookie_fields:
        populators.append(_make_cookie_populator(cookie_fields))
    return tuple(populators)


def _compile_body_decoder(
    decl: "ParamDeclaration",
    plan: "TypeCodecPlan | None",
    *,
    is_multipart_target: bool,
    is_static_multipart_media: bool,
    allows_none_body: bool,
) -> "Callable[[Request], Any]":
    """Build a direct request body decoder precomputing media type, nullability, and multipart plans."""
    target_type = decl.annotation
    if target_type is RawBody or target_type in _RAW_BUFFER_TYPES:
        if target_type is memoryview:
            return operator.attrgetter("body_view")
        if target_type is bytearray:
            return lambda request: bytearray(request.body_view)
        return lambda request: bytes(request.body_view)

    if plan is None:
        return lambda _request: None

    has_default = decl.has_default
    default_val = decl.default
    default_factory = decl.default_factory
    skip_validation = decl.skip_validation
    part_limit = decl.multipart_form_part_limit
    static_media = decl.media_type
    mp_optional = allows_none_body or (has_default and default_val is None)

    def _empty_fallback() -> Any:
        if has_default:
            return default_val if default_factory is None else default_factory()
        if allows_none_body:
            return None
        return _MISSING

    def _decode_urlencoded(request: "Request") -> Any:
        raw_bytes = bytes(request.body_view)
        form_dict = dict(parse_qsl(raw_bytes.decode("utf-8"), keep_blank_values=True))
        if skip_validation or target_type is Any:
            return form_dict
        return msgspec.convert(form_dict, type=target_type, strict=False)

    if is_multipart_target or is_static_multipart_media:
        mp_plan = compile_multipart_plan(target_type, part_limit=part_limit, optional=mp_optional)

        def _decode_multipart(request: "Request") -> Any:
            request_ct = request.headers.get("content-type") or ""
            if len(request.body_view) == 0:
                ct_lower = request_ct.lower()
                if not ("multipart/form-data" in ct_lower and "boundary=" not in ct_lower):
                    fallback = _empty_fallback()
                    if fallback is not _MISSING:
                        return fallback
            return mp_plan.decode(request, content_type=request_ct)

        return _decode_multipart

    if static_media and part_limit is None:
        static_media_lower = static_media.lower()
        is_form = "x-www-form-urlencoded" in static_media_lower

        def _decode_static(request: "Request") -> Any:
            if len(request.body_view) == 0:
                fallback = _empty_fallback()
                if fallback is not _MISSING:
                    return fallback
            try:
                if is_form:
                    return _decode_urlencoded(request)
                return plan.decode_request(request, format=static_media_lower)
            except (ParamValidationError, PayloadTooLargeException):
                raise
            except (msgspec.ValidationError, msgspec.DecodeError, ValueError, TypeError, UnicodeDecodeError) as exc:
                raise build_body_validation_error(exc) from exc

        return _decode_static

    dynamic_mp_plan = compile_multipart_plan(target_type, part_limit=part_limit, optional=mp_optional)

    def _decode_dynamic(request: "Request") -> Any:
        raw_ct = request.headers.get("content-type")
        request_ct = raw_ct or DEFAULT_BODY_MEDIA_TYPE
        effective_media = static_media or request_ct
        ct_lower = raw_ct.lower() if raw_ct else ""
        is_multipart = "multipart/form-data" in ct_lower

        if len(request.body_view) == 0:
            has_missing_boundary_ct = is_multipart and "boundary=" not in ct_lower
            if not has_missing_boundary_ct:
                fallback = _empty_fallback()
                if fallback is not _MISSING:
                    return fallback

        try:
            if is_multipart:
                return dynamic_mp_plan.decode(request, content_type=raw_ct or "")
            if "x-www-form-urlencoded" in effective_media.lower():
                return _decode_urlencoded(request)
            return plan.decode_request(request, format=effective_media.lower())
        except (ParamValidationError, PayloadTooLargeException):
            raise
        except (msgspec.ValidationError, msgspec.DecodeError, ValueError, TypeError, UnicodeDecodeError) as exc:
            raise build_body_validation_error(exc) from exc

    return _decode_dynamic


def _scalar_type_error(expected: str, val: Any, location: str, wire_name: str) -> ParamValidationError:
    """Build a msgspec-compatible ``ParamValidationError`` for an invalid scalar value."""
    got = "null" if val is None else type(val).__name__
    message = f"Expected `{expected}`, got `{got}`"
    return ParamValidationError(
        message,
        errors=({"key": wire_name, "message": message, "source": location},),
        status_code=400,
    )


def _scalar_missing_error(location: str, wire_name: str) -> ParamValidationError:
    """Build a msgspec-compatible ``ParamValidationError`` for a missing required scalar parameter."""
    message = f"Object missing required field `{wire_name}`"
    return ParamValidationError(
        message,
        errors=({"key": wire_name, "message": message, "source": location},),
        status_code=400,
    )


def _coerce_scalar_str(val: Any, location: str, wire_name: str) -> str:
    """Validate and return a string parameter value."""
    if isinstance(val, str):
        return val
    raise _scalar_type_error("str", val, location, wire_name)


def _coerce_scalar_int(val: Any, location: str, wire_name: str) -> int:
    """Validate and coerce an integer parameter value matching msgspec lax semantics."""
    if type(val) is int:
        return val
    if type(val) is str and 0 < len(val) <= 18 and val.isascii() and val.isdigit() and (len(val) == 1 or val[0] != "0"):
        return int(val)
    return _convert_numeric(val, int, location, wire_name)


def _coerce_scalar_float(val: Any, location: str, wire_name: str) -> float:
    """Use the same numeric grammar and range checks as structured extraction."""
    if type(val) is float:
        return val
    return _convert_numeric(val, float, location, wire_name)


def _convert_numeric[T: (int, float)](val: Any, target: type[T], location: str, wire_name: str) -> T:
    """Preserve msgspec diagnostics for uncommon numbers and invalid inputs."""
    try:
        return msgspec.convert(val, type=target, strict=False)
    except (ValueError, OverflowError) as exc:
        message = str(exc)
        raise ParamValidationError(
            message, errors=({"key": wire_name, "message": message, "source": location},), status_code=400
        ) from exc


def _coerce_scalar_bool(val: Any, location: str, wire_name: str) -> bool:
    """Validate and coerce a boolean parameter value matching msgspec lax semantics."""
    if type(val) is bool:
        return val
    if isinstance(val, str):
        if val in ("true", "1"):
            return True
        if val in ("false", "0"):
            return False
        low = val.lower()
        if low == "true":
            return True
        if low == "false":
            return False
    elif type(val) is int:
        if val == 1:
            return True
        if val == 0:
            return False
    raise _scalar_type_error("bool", val, location, wire_name)


_SCALAR_COERCERS: Final[dict[type[Any], _ScalarCoercer]] = {
    str: _coerce_scalar_str,
    int: _coerce_scalar_int,
    float: _coerce_scalar_float,
    bool: _coerce_scalar_bool,
}


def _is_unconstrained_scalar_decl(decl: "ParamDeclaration") -> bool:
    """Return True when ``decl`` is an unconstrained scalar path, query, or header parameter."""
    return (
        decl.location in ("path", "query", "header")
        and type(decl.annotation) is type
        and decl.annotation in _PLAIN_SCALAR_TYPES
        and (decl.constraints is None or decl.constraints._msgspec_meta() is None)
    )


def _make_scalar_resolver(decl: "ParamDeclaration") -> Callable[[Any], Any]:
    """Build a single-argument scalar coercion and default resolver for ``decl``."""
    loc = decl.location
    wire_name = decl.wire_name
    coercer = _SCALAR_COERCERS[decl.annotation]
    has_default = decl.has_default
    default_val = decl.default
    default_factory = decl.default_factory
    allow_none = has_default and default_val is None and default_factory is None

    def _resolve(val: Any) -> Any:
        if val is _MISSING:
            if has_default:
                return default_val if default_factory is None else default_factory()
            raise _scalar_missing_error(loc, wire_name)
        if val is None and allow_none:
            return None
        return coercer(val, loc, wire_name)

    return _resolve


def _compile_scalar_positional_extractor(
    decls: "tuple[ParamDeclaration, ...]",
) -> "Callable[[Request, Mapping[str, Any]], tuple[Any, ...]]":
    """Extract unconstrained scalar parameters directly, bypassing ``raw``, ``msgspec.convert``, and ``attrgetter``."""
    if len(decls) == 1:
        decl = decls[0]
        loc = decl.location
        wire_name = decl.wire_name
        resolve = _make_scalar_resolver(decl)

        if loc == "path":

            def _extract_single_path(
                request: "Request",
                path_map: "Mapping[str, Any]" = _EMPTY_MAPPING,
            ) -> tuple[Any, ...]:
                resolved_path: Mapping[str, Any] = path_map or request.path_params
                return (resolve(resolved_path.get(wire_name, _MISSING)),)

            return _extract_single_path

        if loc == "query":

            def _extract_single_query(
                request: "Request",
                _path_map: "Mapping[str, Any]" = _EMPTY_MAPPING,
            ) -> tuple[Any, ...]:
                raw_query = request.query
                return (resolve(_parse_query_dict(raw_query).get(wire_name, _MISSING) if raw_query else _MISSING),)

            return _extract_single_query

        def _extract_single_header(
            request: "Request",
            _path_map: "Mapping[str, Any]" = _EMPTY_MAPPING,
        ) -> tuple[Any, ...]:
            raw_val = request.headers.get_last(wire_name)
            return (resolve(_MISSING if raw_val is None else raw_val),)

        return _extract_single_header

    count = len(decls)
    path_specs: list[tuple[int, str, Callable[[Any], Any]]] = []
    query_specs: list[tuple[int, str, Callable[[Any], Any]]] = []
    header_specs: list[tuple[int, str, Callable[[Any], Any]]] = []
    for idx, decl in enumerate(decls):
        spec = (idx, decl.wire_name, _make_scalar_resolver(decl))
        if decl.location == "path":
            path_specs.append(spec)
        elif decl.location == "query":
            query_specs.append(spec)
        else:
            header_specs.append(spec)
    path_tuple = tuple(path_specs)
    query_tuple = tuple(query_specs)
    header_tuple = tuple(header_specs)
    use_direct_headers = len(header_tuple) <= _DIRECT_HEADER_LOOKUP_LIMIT

    def _extract_many_scalars(
        request: "Request",
        path_map: "Mapping[str, Any]" = _EMPTY_MAPPING,
    ) -> tuple[Any, ...]:
        values: list[Any] = [None] * count
        if path_tuple:
            resolved_path: Mapping[str, Any] = path_map or request.path_params
            for idx, wire_name, resolve in path_tuple:
                values[idx] = resolve(resolved_path.get(wire_name, _MISSING))
        if query_tuple:
            raw_query = request.query
            query_map: Mapping[str, Any] = _parse_query_dict(raw_query) if raw_query else _EMPTY_MAPPING
            for idx, wire_name, resolve in query_tuple:
                values[idx] = resolve(query_map.get(wire_name, _MISSING))
        if header_tuple:
            headers = request.headers
            if use_direct_headers:
                for idx, wire_name, resolve in header_tuple:
                    raw_val = headers.get_last(wire_name)
                    values[idx] = resolve(_MISSING if raw_val is None else raw_val)
            else:
                header_dict = headers.as_dict()
                for idx, wire_name, resolve in header_tuple:
                    values[idx] = resolve(header_dict.get(wire_name, _MISSING))
        return tuple(values)

    return _extract_many_scalars


def _merge_compatible_declarations(
    existing: "ParamDeclaration",
    incoming: "ParamDeclaration",
) -> "ParamDeclaration":
    """Verify two declarations sharing a ParamKey are compatible and return the canonical entry."""
    key = existing.param_key
    if existing.annotation != incoming.annotation:
        msg = (
            f"Conflicting annotations for {key[0]} parameter {key[1]!r}: "
            f"{existing.annotation!r} vs {incoming.annotation!r}"
        )
        raise ParamConflictError(msg)

    if constraint_signature(existing.constraints) != constraint_signature(incoming.constraints):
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
        existing_mt = existing.media_type or DEFAULT_BODY_MEDIA_TYPE
        incoming_mt = incoming.media_type or DEFAULT_BODY_MEDIA_TYPE
        if existing_mt != incoming_mt:
            msg = f"Conflicting body media types: {existing_mt!r} vs {incoming_mt!r}"
            raise ParamConflictError(msg)
        if (
            existing.body_kwarg is not None
            and incoming.body_kwarg is not None
            and existing.body_kwarg != incoming.body_kwarg
        ):
            msg = f"Conflicting BodyKwarg descriptors: {existing.body_kwarg!r} vs {incoming.body_kwarg!r}"
            raise ParamConflictError(msg)
        merged_media_type = existing.media_type if existing.media_type is not None else incoming.media_type
        merged_body_kwarg = existing.body_kwarg if existing.body_kwarg is not None else incoming.body_kwarg
        merged_limit = (
            existing.multipart_form_part_limit
            if existing.multipart_form_part_limit is not None
            else incoming.multipart_form_part_limit
        )
        if (
            merged_media_type == existing.media_type
            and merged_body_kwarg == existing.body_kwarg
            and merged_limit == existing.multipart_form_part_limit
        ):
            return existing
        return msgspec.structs.replace(
            existing,
            media_type=merged_media_type,
            body_kwarg=merged_body_kwarg,
            multipart_form_part_limit=merged_limit,
        )

    return existing


def _build_constrained_field_type(annotation: Any, marker: "ParameterKwarg | None") -> Any:
    """Attach cached ``msgspec.Meta`` validation constraints onto annotation when present."""
    if marker is None:
        return annotation
    return attach_merged_meta(annotation, marker._msgspec_meta())


def _build_dec_hook(type_decoders: TypeDecodersInput) -> Callable[[type[Any], Any], Any]:
    """Build a msgspec ``dec_hook`` evaluating ``type_decoders`` before Pydantic lax decoding."""
    if isinstance(type_decoders, Mapping):
        decoder_map: dict[Any, Callable[[Any], Any]] = dict(type_decoders)
        decoder_entries: tuple[TypeDecoderEntry, ...] = ()
    elif type_decoders is not None:
        decoder_map = {}
        decoder_entries = tuple(type_decoders)
    else:
        decoder_map = {}
        decoder_entries = ()

    def _dec_hook(target_type: type[Any], obj: Any) -> Any:
        if decoder_map:
            exact_decoder = decoder_map.get(target_type)
            if exact_decoder is not None:
                return exact_decoder(obj)
        if decoder_entries:
            for predicate, decoder in decoder_entries:
                if predicate(target_type):
                    return decoder(target_type, obj)

        return pydantic_dec_hook(target_type, obj)

    return _dec_hook


def _copy_default_factory(snapshot: Any) -> "Callable[[], Any]":
    """Return a zero-argument factory producing a shallow copy of a mutable default."""

    def _factory() -> Any:
        return snapshot.copy()

    return _factory


def _make_struct_field(
    field_name: str,
    field_type: Any,
    default: Any,
    default_factory: "Callable[[], Any] | None" = None,
) -> tuple[Any, ...]:
    """Build a msgspec.defstruct field tuple, wrapping mutable defaults in a default_factory."""
    if default_factory is not None:
        return (field_name, field_type, msgspec.field(default_factory=default_factory))
    if isinstance(default, (list, dict, set, bytearray)):
        return (field_name, field_type, msgspec.field(default_factory=_copy_default_factory(default)))
    return (field_name, field_type, default)


def _assign_map(
    decls: tuple[_CompiledParamDecl, ...],
    mapping: "Mapping[str, Any]",
    raw: dict[str, Any] | None,
    result: "dict[ParamKey, Any]",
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


def _resolve_missing_skip_validation(decl: "ParamDeclaration") -> Any:
    """Return default/None for an absent SkipValidation parameter or raise ParamValidationError."""
    if decl.has_default:
        return decl.default if decl.default_factory is None else decl.default_factory()
    if allows_none(decl.annotation):
        return None
    message = f"Missing required {decl.location} parameter {decl.wire_name!r}"
    raise ParamValidationError(
        message,
        errors=({"key": decl.wire_name, "message": message, "source": decl.location},),
        status_code=400,
    )


def _build_param_validation_error(
    exc: msgspec.ValidationError,
    field_keys_by_name: "Mapping[str, ParamKey]",
) -> ParamValidationError:
    """Convert a msgspec.ValidationError from the compiled struct into a structured ParamValidationError."""
    raw_message = str(exc)
    clean_message, parsed_key = parse_msgspec_error(raw_message)

    if parsed_key is not None:
        root_match = _SYNTHETIC_FIELD_RE.match(parsed_key)
        if root_match is not None:
            field_name, subpath = root_match.group(1), root_match.group(2)
            if field_name in field_keys_by_name and (not subpath or subpath[0] in ".["):
                location, wire_name = field_keys_by_name[field_name]
                resolved_key = f"{wire_name}{subpath}"
                if exc.__cause__ is not None:
                    pydantic_entries = extract_pydantic_validation_entries(
                        exc.__cause__,
                        source=location,
                        prefix=resolved_key,
                    )
                    if pydantic_entries:
                        return ParamValidationError(
                            pydantic_entries[0]["message"],
                            errors=pydantic_entries,
                            status_code=400,
                        )
                resolved_message = clean_message.replace(f"`{field_name}`", f"`{wire_name}`")
                return ParamValidationError(
                    resolved_message,
                    errors=({"key": resolved_key, "message": resolved_message, "source": location},),
                    status_code=400,
                )

    return ParamValidationError(
        clean_message,
        errors=({"message": clean_message},),
        status_code=400,
    )


def _parse_query_dict(raw_query: str | None) -> dict[str, str]:
    """Parse a raw query string into a single-value dictionary."""
    if not raw_query:
        return {}
    qs = raw_query.lstrip("?")
    if not qs:
        return {}
    if "%" in qs or "+" in qs:
        return dict(parse_qsl(qs, keep_blank_values=True))
    if "&" not in qs:
        key, _, value = qs.partition("=")
        return {key: value}
    result: dict[str, str] = {}
    for part in qs.split("&"):
        if part:
            key, _, value = part.partition("=")
            result[key] = value
    return result


def _parse_query_multi_dict(raw_query: str | None) -> dict[str, list[str]]:
    """Parse a raw query string into a multi-value dictionary."""
    if not raw_query:
        return {}
    qs = raw_query.lstrip("?")
    if not qs:
        return {}
    out: dict[str, list[str]] = {}
    if "%" in qs or "+" in qs:
        for key, value in parse_qsl(qs, keep_blank_values=True):
            out.setdefault(key, []).append(value)
        return out
    for part in qs.split("&"):
        if part:
            key, _, value = part.partition("=")
            out.setdefault(key, []).append(value)
    return out


def lookup_request_content_type(request: "Request | None") -> str:
    """Return the request Content-Type header or the default ``application/json`` media type."""
    if request is None:
        return DEFAULT_BODY_MEDIA_TYPE
    return request.headers.get("content-type") or DEFAULT_BODY_MEDIA_TYPE
