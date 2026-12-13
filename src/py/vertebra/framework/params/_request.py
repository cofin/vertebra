"""Startup-compiled request parameter extraction, validation, and native Request readers."""

import operator
import re
from collections.abc import Callable, Mapping, Sequence
from types import MappingProxyType
from typing import TYPE_CHECKING, Annotated, Any, Final, NewType, TypeAliasType, get_args, get_origin
from urllib.parse import parse_qsl

import msgspec

from vertebra.framework._exceptions import PayloadTooLargeException
from vertebra.framework.params._declaration import _allows_none, _attach_merged_meta, _is_sequence_type
from vertebra.framework.params._markers import (
    _DEFAULT_BODY_MEDIA_TYPE,
    ParamConflictError,
    ParamValidationError,
    RawBody,
    _constraint_signature,
    _parse_msgspec_error,
)
from vertebra.framework.params._multipart import decode_multipart_body, is_multipart_upload_annotation
from vertebra.framework.security._surface import _parse_cookies
from vertebra.utils.serializers import TypeCodecRegistry, get_pydantic_type_adapter

if TYPE_CHECKING:
    from vertebra._vertebra import Request
    from vertebra.framework.params._declaration import ParamDeclaration
    from vertebra.framework.params._markers import ParameterKwarg, ParamKey
    from vertebra.utils.serializers import TypeCodecPlan

type TypeDecoderEntry = tuple[Callable[[Any], bool], Callable[[Any, Any], Any]]
type TypeDecodersInput = Sequence[TypeDecoderEntry] | Mapping[Any, Callable[[Any], Any]] | None

__all__ = (
    "RequestParams",
    "compile_request_params",
)

_EMPTY_MAPPING: Final[Mapping[str, Any]] = MappingProxyType({})
_DIRECT_HEADER_LOOKUP_LIMIT: Final[int] = 4


class RequestParams:
    """Startup-compiled request parameter and body extractor backed by one msgspec.Struct."""

    __slots__ = (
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
            if len(header_decls) <= _DIRECT_HEADER_LOOKUP_LIMIT:
                for wire_name, key, field_name, decl in header_decls:
                    values = headers.get_all(wire_name)
                    if values:
                        header_val = values[-1]
                        if field_name is None:
                            result[key] = header_val
                        elif raw is not None:
                            raw[field_name] = header_val
                    elif field_name is None:
                        result[key] = _resolve_missing_skip_validation(decl)
            else:
                _assign_map(header_decls, headers.as_dict(), raw, result)

        cookie_decls = self._cookie_decls
        if cookie_decls:
            _assign_map(cookie_decls, _parse_cookies(request.headers.get_all("cookie")), raw, result)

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

        is_single = len(ordered_field_names) == 1
        field0 = ordered_field_names[0]
        getter: Callable[[Any], tuple[Any, ...]] = operator.attrgetter(*ordered_field_names)

        path_fields = tuple(
            (wire_name, field_name) for wire_name, _, field_name, _ in self._path_decls if field_name is not None
        )
        query_multi_fields = tuple(
            (wire_name, field_name, is_seq)
            for wire_name, _, field_name, _, is_seq in self._query_multi_decls
            if field_name is not None
        )
        query_fields = tuple(
            (wire_name, field_name) for wire_name, _, field_name, _ in self._query_decls if field_name is not None
        )
        header_fields = tuple(
            (wire_name, field_name) for wire_name, _, field_name, _ in self._header_decls if field_name is not None
        )
        cookie_fields = tuple(
            (wire_name, field_name) for wire_name, _, field_name, _ in self._cookie_decls if field_name is not None
        )
        use_direct_headers = len(header_fields) <= _DIRECT_HEADER_LOOKUP_LIMIT
        field_keys_by_name = self._field_keys_by_name
        dec_hook = self._dec_hook
        convert = msgspec.convert
        validation_error = msgspec.ValidationError

        def _extract_positional(
            request: "Request",
            path_map: "Mapping[str, Any]" = _EMPTY_MAPPING,
        ) -> tuple[Any, ...]:
            raw: dict[str, Any] = {}

            if path_fields:
                resolved_path: Mapping[str, Any] = path_map or request.path_params
                for wire_name, field_name in path_fields:
                    val = resolved_path.get(wire_name, _MISSING)
                    if val is not _MISSING:
                        raw[field_name] = val

            if query_multi_fields:
                raw_query = request.query
                if raw_query:
                    query_multi = _parse_query_multi_dict(raw_query)
                    for wire_name, field_name, is_seq in query_multi_fields:
                        values = query_multi.get(wire_name)
                        if values is not None:
                            raw[field_name] = values if is_seq else values[-1]
            elif query_fields:
                raw_query = request.query
                if raw_query:
                    query_dict = _parse_query_dict(raw_query)
                    for wire_name, field_name in query_fields:
                        val = query_dict.get(wire_name, _MISSING)
                        if val is not _MISSING:
                            raw[field_name] = val

            if header_fields:
                headers = request.headers
                if use_direct_headers:
                    for wire_name, field_name in header_fields:
                        values = headers.get_all(wire_name)
                        if values:
                            raw[field_name] = values[-1]
                else:
                    header_dict = headers.as_dict()
                    for wire_name, field_name in header_fields:
                        val = header_dict.get(wire_name, _MISSING)
                        if val is not _MISSING:
                            raw[field_name] = val

            if cookie_fields:
                cookies = _parse_cookies(request.headers.get_all("cookie"))
                if cookies:
                    for wire_name, field_name in cookie_fields:
                        val = cookies.get(wire_name, _MISSING)
                        if val is not _MISSING:
                            raw[field_name] = val

            try:
                if dec_hook is None:
                    validated_obj = convert(raw, type=validation_struct, strict=False)
                else:
                    validated_obj = convert(raw, type=validation_struct, strict=False, dec_hook=dec_hook)
            except validation_error as exc:
                raise _build_param_validation_error(exc, field_keys_by_name) from exc

            if is_single:
                return (getattr(validated_obj, field0),)
            return getter(validated_obj)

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
        """Decode and validate the request body using the precompiled TypeCodecRegistry plan."""
        decl = self.body_declaration
        plan = self._body_plan
        if decl is None:
            return None

        target_type = decl.annotation
        if target_type is RawBody or target_type in _RAW_BUFFER_TYPES:
            if target_type is memoryview:
                return request.body_view
            raw_bytes = bytes(request.body_view)
            if target_type is bytearray:
                return bytearray(raw_bytes)
            return raw_bytes

        if plan is None:
            return None

        effective_media = decl.media_type or _lookup_request_content_type(request)
        request_ct = _lookup_request_content_type(request)
        is_multipart = (
            "multipart/form-data" in effective_media.lower()
            or is_multipart_upload_annotation(target_type)
            or (decl.multipart_form_part_limit is not None and "multipart/form-data" in request_ct.lower())
        )

        if len(request.body_view) == 0:
            has_missing_boundary_ct = (
                is_multipart and "multipart/form-data" in request_ct.lower() and "boundary=" not in request_ct.lower()
            )
            if not has_missing_boundary_ct:
                if decl.has_default:
                    return decl.default if decl.default_factory is None else decl.default_factory()
                if _allows_none(target_type):
                    return None

        try:
            if is_multipart:
                return decode_multipart_body(
                    request,
                    target_type,
                    part_limit=decl.multipart_form_part_limit,
                    optional=_allows_none(target_type) or (decl.has_default and decl.default is None),
                )
            if "x-www-form-urlencoded" in effective_media:
                raw_bytes = bytes(request.body_view)
                form_dict = dict(parse_qsl(raw_bytes.decode("utf-8"), keep_blank_values=True))
                if decl.skip_validation or target_type is Any:
                    return form_dict
                return msgspec.convert(form_dict, type=target_type, strict=False)
            return plan.decode_request(request, format=effective_media)
        except (ParamValidationError, PayloadTooLargeException):
            raise
        except (msgspec.ValidationError, msgspec.DecodeError, ValueError, TypeError, UnicodeDecodeError) as exc:
            pydantic_entries = _extract_pydantic_validation_entries(exc, source="body")
            if pydantic_entries:
                raise ParamValidationError(
                    pydantic_entries[0]["message"],
                    errors=pydantic_entries,
                    status_code=400,
                ) from exc
            raw_message = str(exc)
            if isinstance(exc, msgspec.ValidationError):
                clean_message, key = _parse_msgspec_error(raw_message)
            else:
                clean_message, key = raw_message, None
            entry: dict[str, Any] = {"message": clean_message, "source": "body"}
            if key is not None:
                entry["key"] = key
            raise ParamValidationError(
                clean_message,
                errors=(entry,),
                status_code=400,
            ) from exc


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

        if not needs_custom_dec_hook and _contains_custom_pydantic_param_type(decl.annotation):
            needs_custom_dec_hook = True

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
type _CompiledQueryMultiDecl = tuple[str, ParamKey, str | None, ParamDeclaration, bool]

_MISSING: Final[object] = object()
_RAW_BUFFER_TYPES: Final[frozenset[type[Any]]] = frozenset({bytes, bytearray, memoryview})
_SYNTHETIC_FIELD_RE: Final[re.Pattern[str]] = re.compile(r"^([A-Za-z0-9_]+)(.*)$")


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
    return _attach_merged_meta(annotation, marker._msgspec_meta())


def _contains_custom_pydantic_param_type(annotation: Any, seen: set[int] | None = None) -> bool:
    """Return True when ``annotation`` or a nested arm/element defines a Pydantic validator or core schema."""
    if seen is None:
        seen = set()
    obj_id = id(annotation)
    if obj_id in seen:
        return False
    seen.add(obj_id)

    if isinstance(annotation, TypeAliasType):
        return _contains_custom_pydantic_param_type(annotation.__value__, seen)
    if isinstance(annotation, NewType):
        return _contains_custom_pydantic_param_type(annotation.__supertype__, seen)

    origin = get_origin(annotation)
    if origin is Annotated:
        args = get_args(annotation)
        return bool(args) and _contains_custom_pydantic_param_type(args[0], seen)
    if isinstance(origin, TypeAliasType):
        return _contains_custom_pydantic_param_type(origin.__value__, seen) or any(
            _contains_custom_pydantic_param_type(arg, seen)
            for arg in get_args(annotation)
            if arg is not type(None) and arg is not Ellipsis
        )

    if isinstance(annotation, type):
        return hasattr(annotation, "__get_pydantic_core_schema__") or hasattr(annotation, "__pydantic_validator__")

    if origin is not None:
        if isinstance(origin, type) and (
            hasattr(origin, "__get_pydantic_core_schema__") or hasattr(origin, "__pydantic_validator__")
        ):
            return True
        return any(
            _contains_custom_pydantic_param_type(arg, seen)
            for arg in get_args(annotation)
            if arg is not type(None) and arg is not Ellipsis
        )
    return False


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

        validator = getattr(target_type, "__pydantic_validator__", None)
        if validator is not None:
            return validator.validate_python(obj, strict=False)
        if hasattr(target_type, "__get_pydantic_core_schema__"):
            return get_pydantic_type_adapter(target_type).validate_python(obj, strict=False)

        msg = f"Objects of type {target_type!r} are not supported"
        raise NotImplementedError(msg)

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
    if _allows_none(decl.annotation):
        return None
    message = f"Missing required {decl.location} parameter {decl.wire_name!r}"
    raise ParamValidationError(
        message,
        errors=({"key": decl.wire_name, "message": message, "source": decl.location},),
        status_code=400,
    )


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


def _build_param_validation_error(
    exc: msgspec.ValidationError,
    field_keys_by_name: "Mapping[str, ParamKey]",
) -> ParamValidationError:
    """Convert a msgspec.ValidationError from the compiled struct into a structured ParamValidationError."""
    raw_message = str(exc)
    clean_message, parsed_key = _parse_msgspec_error(raw_message)

    if parsed_key is not None:
        root_match = _SYNTHETIC_FIELD_RE.match(parsed_key)
        if root_match is not None:
            field_name, subpath = root_match.group(1), root_match.group(2)
            if field_name in field_keys_by_name and (not subpath or subpath[0] in ".["):
                location, wire_name = field_keys_by_name[field_name]
                resolved_key = f"{wire_name}{subpath}"
                if exc.__cause__ is not None:
                    pydantic_entries = _extract_pydantic_validation_entries(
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


def _lookup_request_content_type(request: "Request | None") -> str:
    """Return the request Content-Type header or the default ``application/json`` media type."""
    if request is None:
        return _DEFAULT_BODY_MEDIA_TYPE
    return request.headers.get("content-type") or _DEFAULT_BODY_MEDIA_TYPE
