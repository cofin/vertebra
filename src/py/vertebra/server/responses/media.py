"""Response media types, encoders and header normalization."""

import dataclasses
import functools
import inspect
import re
import sys
from collections.abc import AsyncIterable, Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final, TypeGuard

import msgspec

from vertebra._vertebra import ArrowCursor as RustArrowCursor
from vertebra._vertebra import (
    GrpcResponseStream,
    RawJsonResponse,
    RawMsgPackResponse,
    Response,
    TopicSubscription,
)
from vertebra.framework.exceptions import _UnrenderableMediaTypeError
from vertebra.server.routing.compiled import _is_loaded_instance
from vertebra.utils.serializers import (
    JSONSerializer,
    encode_json_bytes_with_encoders,
    encode_msgpack_bytes_with_encoders,
)

if TYPE_CHECKING:
    from vertebra.framework.queues.background import BackgroundResponse
    from vertebra.storage.streaming import StreamingStorageResponse

__all__ = (
    "_DEFAULT_CONTENT_TYPE",
    "_DEFAULT_JSON_ENCODE",
    "_DIRECT_SUBMIT_TYPES",
    "_JSON_CONTENT_TYPE_COMPACT",
    "_JSON_MEDIA_TYPE",
    "_PLAIN_RETURN_TYPES",
    "_RAW_BUFFER_TYPES",
    "_TEXT_MEDIA_TYPE",
    "ResponseContentType",
    "TypeEncoders",
    "_apply_content_type",
    "_build_response_content_type",
    "_encode_content_type_header",
    "_is_arrow_cursor",
    "_is_background_response",
    "_is_potential_special_return",
    "_is_streaming_storage_response",
    "_is_valid_response_headers",
    "_media_type_content_type",
    "_normalize_header_pairs",
    "_to_str_header_pairs",
)
_JSON_CONTENT_TYPE_COMPACT = b"\x0ccontent-type\x10\x00application/json"

_RAW_BUFFER_TYPES = (bytes, bytearray, memoryview)

_PLAIN_RETURN_TYPES: Final = (dict, list, bool, int, float, bytes, bytearray, memoryview, str, Response)

_DIRECT_SUBMIT_TYPES: Final = (
    RawJsonResponse,
    RawMsgPackResponse,
    RustArrowCursor,
    TopicSubscription,
    GrpcResponseStream,
)

_DEFAULT_JSON_ENCODE: Final = JSONSerializer.default().encode_bytes

_JSON_MEDIA_TYPE: Final = "application/json"

_JSON_MEDIA_TYPE_PATTERN: Final = re.compile(r"^application/(?:.+\+)?json")

_MSGPACK_MEDIA_TYPE: Final = "application/x-msgpack"

_MSGPACK_MEDIA_TYPES: Final[frozenset[str]] = frozenset({_MSGPACK_MEDIA_TYPE, "application/vnd.msgpack"})

_TEXT_MEDIA_TYPE: Final = "text/plain"

type TypeEncoders = Mapping[Any, Callable[[Any], Any]] | None

type BodyEncoder = Callable[[Any, TypeEncoders], bytes]


class ResponseContentType(msgspec.Struct, frozen=True):
    """Route-level ``content-type`` headers and body encoder for plain handler results."""

    raw: str | None = None
    """Header value for ``str`` and byte results; ``None`` sends no ``content-type``."""
    raw_header: bytes | None = None
    """Compact-encoded ``raw`` header for the batched raw submit path."""
    encode: BodyEncoder | None = None
    """Body encoder for results other than ``str`` and bytes; ``None`` encodes them as JSON."""
    encoded_header: bytes = _JSON_CONTENT_TYPE_COMPACT
    """Compact-encoded header for results other than ``str`` and bytes."""

    def encode_body(self, raw: Any, type_encoders: TypeEncoders) -> bytes:
        """Encode a buffered result using the route format and effective application encoders."""
        if self.encode is not None:
            return self.encode(raw, type_encoders)
        if type_encoders:
            return encode_json_bytes_with_encoders(raw, type_encoders)
        return _DEFAULT_JSON_ENCODE(raw)


_DEFAULT_CONTENT_TYPE: Final = ResponseContentType()


def _encode_content_type_header(value: str) -> bytes:
    """Encode one ``content-type`` header in the compact raw-submit layout."""
    encoded = value.encode("latin-1")
    return b"\x0ccontent-type" + len(encoded).to_bytes(2, "little") + encoded


def _build_response_content_type(raw: str, encode: BodyEncoder | None = None) -> ResponseContentType:
    """Build route content types sending ``raw`` for every result.

    Args:
        raw: ``content-type`` value for every result.
        encode: Body encoder for results other than ``str`` and bytes, or ``None`` for the default JSON encoder.

    Returns:
        The route content types with their compact headers.
    """
    header = _encode_content_type_header(raw)
    return ResponseContentType(
        raw=raw,
        raw_header=header,
        encode=encode,
        encoded_header=_JSON_CONTENT_TYPE_COMPACT if encode is None else header,
    )


def _media_type_content_type(media_type: str) -> ResponseContentType:
    """Build route content types for a ``media_type``, choosing the body encoder Litestar 2.x uses.

    ``str`` results are sent UTF-8 encoded and byte results unchanged under every media type. Other
    results are encoded as MessagePack for ``application/x-msgpack`` and ``application/vnd.msgpack``,
    and as JSON for ``application/json`` and ``+json`` types. A ``text/*`` type sends falsy results as an
    empty body, and any other combination raises ``ImproperConfigurationError``. ``text/*`` headers carry a
    UTF-8 charset.

    Args:
        media_type: Route media type without parameters, such as ``text/html``.

    Returns:
        The route content types with their compact headers and body encoder.
    """
    encode: BodyEncoder
    if media_type in _MSGPACK_MEDIA_TYPES:
        encode = _encode_msgpack_body
    elif _JSON_MEDIA_TYPE_PATTERN.match(media_type):
        encode = encode_json_bytes_with_encoders
    elif media_type.startswith("text/"):
        resolved_content_type = f"{media_type}; charset=utf-8"
        encode = functools.partial(_encode_text_body, resolved_content_type)
        return _build_response_content_type(resolved_content_type, encode)
    else:
        encode = functools.partial(_reject_body, media_type)
    return _build_response_content_type(media_type, encode)


def _encode_msgpack_body(raw: Any, type_encoders: TypeEncoders) -> bytes:
    """Encode a handler result as MessagePack."""
    return encode_msgpack_bytes_with_encoders(raw, type_encoders)


def _encode_text_body(resolved_content_type: str, raw: Any, type_encoders: TypeEncoders) -> bytes:
    """Send a falsy result under a ``text/*`` media type as an empty body.

    Raises:
        _UnrenderableMediaTypeError: If the result is truthy.
    """
    if not raw:
        return b""
    return _reject_body(resolved_content_type, raw, type_encoders)


def _reject_body(resolved_content_type: str, raw: Any, type_encoders: TypeEncoders) -> bytes:
    """Reject a result the route media type cannot encode.

    Raises:
        _UnrenderableMediaTypeError: Always.
    """
    del type_encoders
    msg = f"unsupported media_type {resolved_content_type} for content {raw!r}"
    raise _UnrenderableMediaTypeError(msg, response_content_type=resolved_content_type)


def _apply_content_type(
    raw: Any,
    request_id: int,
    status_code: int,
    content_type: ResponseContentType,
    type_encoders: TypeEncoders = None,
) -> Any:
    """Return a plain handler result as a ``Response`` carrying the route content type.

    Args:
        raw: Handler return value.
        request_id: Request identifier stamped on a built ``Response``.
        status_code: Route status code.
        content_type: Route content types.
        type_encoders: Custom JSON type encoders for JSON-encoded results.

    Returns:
        A ``Response`` for ``str``, byte, and route-encoded results, otherwise ``raw`` unchanged.
    """
    raw_value = content_type.raw
    if raw_value is None:
        return raw
    if isinstance(raw, str):
        return Response(
            status=status_code,
            body=raw.encode("utf-8"),
            headers=[("content-type", raw_value)],
            request_id=request_id,
        )
    if isinstance(raw, bytes):
        return Response(status=status_code, body=raw, headers=[("content-type", raw_value)], request_id=request_id)
    if isinstance(raw, bytearray | memoryview):
        return Response.from_buffer(status_code, raw, [("content-type", raw_value)], request_id)
    encode = content_type.encode
    if (
        encode is not None
        and not isinstance(raw, Response)
        and not inspect.isgenerator(raw)
        and not _is_potential_special_return(raw)
    ):
        return Response(
            status=status_code,
            body=encode(raw, type_encoders),
            headers=[("content-type", raw_value)],
            request_id=request_id,
        )
    return raw


def _is_background_response(raw: Any) -> TypeGuard["BackgroundResponse"]:
    """Return True when ``raw`` is a ``BackgroundResponse`` without eagerly importing queues."""
    if not isinstance(raw, msgspec.Struct):
        return False
    bg_mod = sys.modules.get("vertebra.framework.queues.background")
    if bg_mod is None:
        return False
    bg_cls = getattr(bg_mod, "BackgroundResponse", None)
    return isinstance(bg_cls, type) and isinstance(raw, bg_cls)


def _is_streaming_storage_response(raw: Any) -> TypeGuard["StreamingStorageResponse"]:
    """Return True when ``raw`` is a ``StreamingStorageResponse`` without eagerly importing storage."""
    if not isinstance(raw, msgspec.Struct):
        return False
    return _is_loaded_instance(raw, "vertebra.storage.streaming", "StreamingStorageResponse")


def _is_arrow_cursor(raw: Any) -> bool:
    """Return True when ``raw`` is a Python ``ArrowCursor`` without eagerly importing ``vertebra.db``."""
    return _is_loaded_instance(raw, "vertebra.db.arrow", "ArrowCursor")


def _is_potential_special_return(raw: Any) -> bool:
    """Return True when a handler result may be a streaming, Arrow, storage, buffered struct, background, or tuple response."""
    if raw is None or isinstance(raw, _PLAIN_RETURN_TYPES):
        return False
    if isinstance(raw, _DIRECT_SUBMIT_TYPES):
        return True
    if isinstance(raw, msgspec.Struct):
        return _is_background_response(raw) or getattr(type(raw), "to_fastpath_tuple", None) is not None
    if dataclasses.is_dataclass(raw):
        return False
    return (
        _is_arrow_cursor(raw)
        or isinstance(raw, tuple | AsyncIterable)
        or hasattr(raw, "status_code")
        or hasattr(raw, "status")
    )


def _is_valid_response_headers(headers: Any) -> bool:
    """Return True if headers is None, a Mapping, or a 2-tuple header sequence."""
    if headers is None or isinstance(headers, Mapping):
        return True
    if isinstance(headers, Sequence) and not isinstance(headers, str | bytes | bytearray | memoryview):
        return all(
            isinstance(item, tuple | list)
            and len(item) == 2
            and isinstance(item[0], str | bytes)
            and isinstance(item[1], str | bytes)
            for item in headers
        )
    return False


def _normalize_header_pairs(headers: Any) -> list[tuple[bytes, bytes]]:
    """Normalize a mapping or header tuple sequence into raw latin-1 byte pairs."""
    if headers is None:
        return []
    pairs: list[tuple[bytes, bytes]] = []
    items = headers.items() if isinstance(headers, Mapping) else headers
    for k, v in items:
        kb = k if isinstance(k, bytes) else str(k).encode("latin-1")
        vb = v if isinstance(v, bytes) else str(v).encode("latin-1")
        pairs.append((kb, vb))
    return pairs


def _to_str_header_pairs(byte_pairs: list[tuple[bytes, bytes]]) -> list[tuple[str, str]]:
    """Convert raw byte header pairs into latin-1 string pairs for native Response."""
    return [(k.decode("latin-1"), v.decode("latin-1")) for k, v in byte_pairs]
