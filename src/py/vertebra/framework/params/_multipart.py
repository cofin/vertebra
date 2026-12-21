"""Native ``UploadFile`` and Rust-backed ``multipart/form-data`` request body decoding."""

import dataclasses
import io
import types
from collections.abc import Mapping, Sequence
from typing import (
    Any,
    Final,
    Literal,
    Union,
    cast,
    get_args,
    get_origin,
    get_type_hints,
)

import msgspec

from vertebra._vertebra import parse_multipart_body
from vertebra.framework.exceptions import PayloadTooLargeException
from vertebra.framework.params.markers import (
    _SEQUENCE_ORIGINS,
    ParamValidationError,
    _allows_none,
    _build_body_validation_error,
    _is_sequence_type,
    _pydantic_dec_hook,
    _strip_wrappers,
)
from vertebra.utils.module_loader import import_module
from vertebra.utils.serializers import get_pydantic_type_adapter
from vertebra.utils.serializers.pydantic import get_pydantic_validator, is_pydantic_schema_type

__all__ = (
    "UploadFile",
    "compile_multipart_plan",
    "decode_multipart_body",
    "is_multipart_upload_annotation",
)

type _MultipartTargetKind = Literal["single_file", "file_list", "file_tuple", "mapping", "model"]
_MAPPING_ORIGINS: Final[frozenset[Any]] = frozenset({dict, Mapping})
_RAW_BYTES_TYPES: Final[frozenset[Any]] = frozenset({bytes, bytearray})


class UploadFile:
    """Uploaded multipart file backed by an in-memory ``io.BytesIO`` buffer."""

    __slots__ = ("_buffer", "content_type", "filename", "headers", "size")

    _buffer: io.BytesIO
    content_type: str
    filename: str
    headers: dict[str, str]
    size: int

    def __init__(
        self,
        content: bytes,
        *,
        filename: str = "",
        content_type: str = "application/octet-stream",
        headers: dict[str, str] | None = None,
    ) -> None:
        """Initialize an uploaded file from raw bytes and part metadata."""
        self._buffer = io.BytesIO(content)
        self.filename = filename
        self.content_type = content_type
        self.headers = dict(headers) if headers is not None else {}
        self.size = len(content)

    @classmethod
    def __get_pydantic_core_schema__(cls, _source_type: Any, _handler: Any) -> Any:
        """Return a Pydantic v2 core schema validating ``UploadFile`` instances."""
        core_schema = import_module("pydantic_core").core_schema
        return core_schema.is_instance_schema(cls)

    def read(self, size: int = -1) -> bytes:
        """Read up to ``size`` bytes synchronously from the underlying buffer."""
        return self._buffer.read(size)

    async def aread(self, size: int = -1) -> bytes:
        """Read up to ``size`` bytes asynchronously from the underlying buffer."""
        return self._buffer.read(size)

    def seek(self, offset: int) -> int:
        """Seek synchronously to byte ``offset`` within the underlying buffer."""
        return self._buffer.seek(offset)

    async def aseek(self, offset: int) -> int:
        """Seek asynchronously to byte ``offset`` within the underlying buffer."""
        return self._buffer.seek(offset)

    def close(self) -> None:
        """Close the underlying buffer synchronously."""
        self._buffer.close()

    async def aclose(self) -> None:
        """Close the underlying buffer asynchronously."""
        self._buffer.close()

    def __repr__(self) -> str:
        """Return a developer-readable summary of filename, content type, and size."""
        return f"UploadFile(filename={self.filename!r}, content_type={self.content_type!r}, size={self.size})"


def is_multipart_upload_annotation(annotation: Any, seen: set[int] | None = None) -> bool:
    """Return True when ``annotation`` represents ``UploadFile`` or a container/model containing ``UploadFile``."""
    unwrapped = _strip_wrappers(annotation)
    if unwrapped is UploadFile:
        return True
    if seen is None:
        seen = set()
    obj_id = id(unwrapped)
    if obj_id in seen:
        return False
    seen.add(obj_id)

    origin = get_origin(unwrapped)
    if origin in (Union, types.UnionType):
        return any(is_multipart_upload_annotation(arg, seen) for arg in get_args(unwrapped) if arg is not type(None))
    if origin in _SEQUENCE_ORIGINS:
        args = [arg for arg in get_args(unwrapped) if arg is not Ellipsis and arg is not type(None)]
        return bool(args) and any(is_multipart_upload_annotation(arg, seen) for arg in args)
    if isinstance(unwrapped, type) and (
        hasattr(unwrapped, "__struct_fields__")
        or dataclasses.is_dataclass(unwrapped)
        or hasattr(unwrapped, "model_fields")
    ):
        field_hints = _resolve_model_field_hints(unwrapped)
        return any(is_multipart_upload_annotation(hint, seen) for hint in field_hints.values())
    return False


class _MultipartPlan(msgspec.Struct, frozen=True):
    """Startup-compiled multipart decoding plan avoiding per-request reflection."""

    target_type: Any
    non_none: Any
    kind: _MultipartTargetKind
    part_limit: int
    is_optional: bool
    mapping_passthrough: bool
    model_field_flags: dict[str, tuple[bool, bool]]
    pyd_validator: Any
    is_pydantic_schema: bool

    def decode(self, request: Any, *, content_type: str | None = None) -> Any:
        """Decode a ``multipart/form-data`` request using this precompiled plan."""
        resolved_ct = _extract_content_type(request) if content_type is None else content_type
        is_empty = _is_request_body_empty(request)
        ct_lower = resolved_ct.lower()
        has_missing_boundary_ct = "multipart/form-data" in ct_lower and "boundary=" not in ct_lower

        if is_empty and not has_missing_boundary_ct:
            return self._handle_empty()

        raw_parts = _parse_request_parts(request, resolved_ct, max_fields=self.part_limit)
        if not raw_parts:
            return self._handle_empty()

        kind = self.kind
        if kind == "single_file":
            for part in raw_parts:
                if part[4]:
                    return _part_to_upload_file(part)
            if self.is_optional:
                return None
            message = "Missing required multipart upload file"
            raise ParamValidationError(
                message,
                errors=({"source": "body", "message": message},),
                status_code=400,
            )

        if kind == "file_list":
            return [_part_to_upload_file(part) for part in raw_parts if part[4]]

        if kind == "file_tuple":
            return tuple(_part_to_upload_file(part) for part in raw_parts if part[4])

        if kind == "mapping":
            payload = _build_mapping_payload(raw_parts)
            if self.mapping_passthrough:
                return payload
            return self._convert_structured(payload)

        payload = _build_model_payload(raw_parts, self.model_field_flags)
        return self._convert_structured(payload)

    def _handle_empty(self) -> Any:
        """Resolve an empty multipart body according to target cardinality and optionality."""
        kind = self.kind
        if kind == "single_file":
            if self.is_optional:
                return None
            message = "Missing required multipart upload file"
            raise ParamValidationError(
                message,
                errors=({"source": "body", "message": message},),
                status_code=400,
            )
        if kind == "file_list":
            return []
        if kind == "file_tuple":
            return ()
        if self.is_optional:
            return None
        if kind == "mapping":
            return {}
        return self._convert_structured({})

    def _convert_structured(self, payload: dict[str, Any]) -> Any:
        """Validate and convert an assembled multipart dictionary into ``target_type``."""
        try:
            if self.pyd_validator is not None:
                return self.pyd_validator.validate_python(payload, strict=False)
            if self.is_pydantic_schema:
                return get_pydantic_type_adapter(self.target_type).validate_python(payload, strict=False)
            return msgspec.convert(payload, type=self.target_type, strict=False, dec_hook=_pydantic_dec_hook)
        except (msgspec.ValidationError, msgspec.DecodeError, ValueError, TypeError) as exc:
            raise _build_body_validation_error(exc) from exc


def compile_multipart_plan(
    target_type: Any,
    *,
    part_limit: int | None = None,
    optional: bool = False,
) -> _MultipartPlan:
    """Precompile a ``_MultipartPlan`` resolving model field hints and validators once."""
    effective_limit = part_limit if part_limit is not None else 128
    unwrapped = _strip_wrappers(target_type)
    is_optional = optional or _allows_none(unwrapped)
    non_none = _strip_none_from_union(unwrapped)
    kind = _classify_target_kind(non_none)

    mapping_passthrough = False
    model_field_flags: dict[str, tuple[bool, bool]] = {}
    pyd_validator: Any = None
    is_pydantic_schema = False

    if kind == "mapping":
        if non_none is dict or non_none is Any or get_origin(non_none) is Mapping:
            mapping_passthrough = True
        else:
            args = get_args(non_none)
            mapping_passthrough = not args or args == (str, Any)
        if not mapping_passthrough:
            pyd_validator = get_pydantic_validator(non_none)
            is_pydantic_schema = pyd_validator is None and is_pydantic_schema_type(target_type)
    elif kind == "model":
        field_hints = _resolve_model_field_hints(non_none)
        model_field_flags = {
            name: (_is_sequence_type(hint), _expects_raw_bytes(hint)) for name, hint in field_hints.items()
        }
        pyd_validator = get_pydantic_validator(non_none)
        is_pydantic_schema = pyd_validator is None and is_pydantic_schema_type(target_type)

    return _MultipartPlan(
        target_type=target_type,
        non_none=non_none,
        kind=kind,
        part_limit=effective_limit,
        is_optional=is_optional,
        mapping_passthrough=mapping_passthrough,
        model_field_flags=model_field_flags,
        pyd_validator=pyd_validator,
        is_pydantic_schema=is_pydantic_schema,
    )


def decode_multipart_body(
    request: Any,
    target_type: Any,
    *,
    part_limit: int | None = None,
    optional: bool = False,
    content_type: str | None = None,
) -> Any:
    """Decode a ``multipart/form-data`` request via Rust ``multer`` into ``target_type``."""
    return compile_multipart_plan(target_type, part_limit=part_limit, optional=optional).decode(
        request,
        content_type=content_type,
    )


def _strip_none_from_union(annotation: Any) -> Any:
    """Return the single non-None arm when ``annotation`` is ``T | None``, otherwise ``annotation``."""
    stripped = _strip_wrappers(annotation)
    origin = get_origin(stripped)
    if origin in (Union, types.UnionType):
        non_none = [_strip_wrappers(arg) for arg in get_args(stripped) if _strip_wrappers(arg) is not type(None)]
        if len(non_none) == 1:
            return non_none[0]
    return stripped


def _classify_target_kind(non_none: Any) -> _MultipartTargetKind:
    """Classify the unwrapped multipart target annotation into a decoding strategy."""
    if non_none is UploadFile:
        return "single_file"
    origin = get_origin(non_none)
    if origin in _SEQUENCE_ORIGINS:
        args = [arg for arg in get_args(non_none) if arg is not Ellipsis]
        if len(args) == 1 and _strip_wrappers(args[0]) is UploadFile:
            return "file_tuple" if origin is tuple else "file_list"
    if non_none is dict or non_none is Any or origin in _MAPPING_ORIGINS:
        return "mapping"
    return "model"


def _expects_raw_bytes(annotation: Any) -> bool:
    """Return True when ``annotation`` (or its non-None union arm) expects ``bytes`` or ``bytearray``."""
    stripped = _strip_wrappers(annotation)
    if stripped in _RAW_BYTES_TYPES:
        return True
    origin = get_origin(stripped)
    if origin in (Union, types.UnionType):
        non_none = [_strip_wrappers(arg) for arg in get_args(stripped) if _strip_wrappers(arg) is not type(None)]
        return bool(non_none) and all(arg in _RAW_BYTES_TYPES for arg in non_none)
    return False


def _resolve_model_field_hints(cls: Any) -> dict[str, Any]:
    """Return field type annotations for a ``msgspec.Struct``, dataclass, or Pydantic model."""
    if not isinstance(cls, type):
        return {}
    if hasattr(cls, "model_fields"):
        return {
            name: info.annotation
            for name, info in cls.model_fields.items()
            if getattr(info, "annotation", None) is not None
        }
    try:
        hints = get_type_hints(cls, include_extras=True)
    except (NameError, TypeError, AttributeError):
        hints = {}
    if hints:
        return hints
    if dataclasses.is_dataclass(cls):
        return {field.name: field.type for field in dataclasses.fields(cls)}
    annotations = getattr(cls, "__annotations__", None)
    if isinstance(annotations, dict):
        return dict(annotations)
    return {}


def _extract_content_type(request: Any) -> str:
    """Return the request ``Content-Type`` header value or an empty string."""
    headers = getattr(request, "headers", None)
    if headers is None:
        return ""
    if hasattr(headers, "get"):
        value = headers.get("content-type")
        if value is not None:
            return str(value)
        value = headers.get("Content-Type")
        if value is not None:
            return str(value)
    return ""


def _is_request_body_empty(request: Any) -> bool:
    """Return True when the request body buffer is empty."""
    body_view = getattr(request, "body_view", None)
    if body_view is not None:
        return len(body_view) == 0
    body = getattr(request, "body", None)
    if body is None:
        return True
    return len(body) == 0


def _extract_body_buffer(request: Any) -> bytes | memoryview:
    """Extract raw body bytes or memoryview from a pure-Python fallback ``Request``."""
    body_view = getattr(request, "body_view", None)
    if isinstance(body_view, memoryview):
        return body_view
    if isinstance(body_view, bytes):
        return body_view
    body = getattr(request, "body", None)
    if body is None:
        return b""
    if isinstance(body, (bytes, memoryview)):
        return body
    return bytes(body)


def _parse_request_parts(
    request: Any,
    content_type: str,
    *,
    max_fields: int,
) -> list[tuple[str, str | None, str | None, str | bytes, bool]]:
    """Invoke native ``Request.parse_multipart`` or ``parse_multipart_body`` and map Rust errors."""
    parse_fn = getattr(request, "parse_multipart", None)
    try:
        if callable(parse_fn):
            return cast(
                "list[tuple[str, str | None, str | None, str | bytes, bool]]",
                parse_fn(max_fields=max_fields),
            )
        body_bytes = _extract_body_buffer(request)
        return parse_multipart_body(body_bytes, content_type, max_fields=max_fields)
    except ValueError as exc:
        message = str(exc)
        if message.startswith("multipart_limit:"):
            detail = message.removeprefix("multipart_limit:").strip() or "Multipart payload exceeds limit"
            raise PayloadTooLargeException(detail=detail) from exc
        raise ParamValidationError(
            message,
            errors=({"source": "body", "message": message},),
            status_code=400,
        ) from exc


def _make_upload_file(
    raw_value: str | bytes,
    *,
    filename: str | None,
    content_type: str | None,
) -> UploadFile:
    """Wrap a parsed multipart part into an ``UploadFile`` instance."""
    raw_bytes = raw_value if isinstance(raw_value, bytes) else raw_value.encode("utf-8")
    resolved_ct = content_type or "application/octet-stream"
    headers = {"content-type": content_type} if content_type is not None else {}
    return UploadFile(
        raw_bytes,
        filename=filename or "",
        content_type=resolved_ct,
        headers=headers,
    )


def _part_to_upload_file(part: tuple[str, str | None, str | None, str | bytes, bool]) -> UploadFile:
    """Convert one parsed Rust multipart tuple into an ``UploadFile``."""
    _, filename, content_type, value, _ = part
    return _make_upload_file(value, filename=filename, content_type=content_type)


def _insert_payload_value(
    payload: dict[str, Any],
    name: str,
    item: Any,
    *,
    force_list: bool = False,
) -> None:
    """Insert a multipart field value, promoting repeated or sequence-typed fields to lists."""
    if force_list:
        existing_list = payload.get(name)
        if existing_list is None:
            payload[name] = [item]
        else:
            existing_list.append(item)
        return
    if name in payload:
        existing = payload[name]
        if isinstance(existing, list):
            existing.append(item)
        else:
            payload[name] = [existing, item]
    else:
        payload[name] = item


def _build_mapping_payload(
    raw_parts: Sequence[tuple[str, str | None, str | None, str | bytes, bool]],
) -> dict[str, Any]:
    """Assemble parsed multipart parts into a dictionary preserving repeated keys as lists."""
    payload: dict[str, Any] = {}
    for name, filename, content_type, value, is_file in raw_parts:
        item: Any = _make_upload_file(value, filename=filename, content_type=content_type) if is_file else value
        _insert_payload_value(payload, name, item)
    return payload


def _build_model_payload(
    raw_parts: Sequence[tuple[str, str | None, str | None, str | bytes, bool]],
    field_flags: Mapping[str, tuple[bool, bool]],
) -> dict[str, Any]:
    """Assemble parsed multipart parts into a dictionary honoring sequence and raw-bytes model fields."""
    payload: dict[str, Any] = {}
    for name, filename, content_type, value, is_file in raw_parts:
        flags = field_flags.get(name)
        is_seq = flags[0] if flags is not None else False
        expects_bytes = flags[1] if flags is not None else False
        item: Any
        if is_file:
            if expects_bytes:
                item = value if isinstance(value, bytes) else value.encode("utf-8")
            else:
                item = _make_upload_file(value, filename=filename, content_type=content_type)
        else:
            item = value
        _insert_payload_value(payload, name, item, force_list=is_seq)
    return payload
