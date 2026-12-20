"""Shared framed cache payload serialization for Flask, Django, and web extensions."""

import pickle
from typing import TYPE_CHECKING, Any, Literal, cast

from vertebra.utils.serializers import (
    decode_json,
    decode_msgpack,
    encode_json_bytes,
    encode_msgpack_bytes,
)

if TYPE_CHECKING:
    from collections.abc import Callable

__all__ = (
    "CacheSerializer",
    "decode_framed_value",
    "decode_simple_value",
    "encode_framed_value",
    "encode_simple_value",
    "validate_serializer",
)

type CacheSerializer = Literal["msgpack", "json", "pickle"]

_VALID_SERIALIZERS: frozenset[str] = frozenset({"msgpack", "json", "pickle"})
_NONE_SENTINEL = b"vtb:fc:\x00NONE"
_MSGPACK_PREFIX = b"vtb:fc:\x01"
_JSON_PREFIX = b"vtb:fc:\x02"
_PICKLE_PREFIX = b"vtb:fc:\x03"
_RESPONSE_PREFIX = b"vtb:fc:\x04"
_LEGACY_MSGPACK_PREFIX = b"vtb:mp:\x01"
_LEGACY_JSON_PREFIX = b"vtb:js:\x01"
_LEGACY_PICKLE_PREFIX = b"vtb:pk:\x01"


def validate_serializer(serializer: str) -> CacheSerializer:
    """Validate and narrow a cache serializer name to ``CacheSerializer``."""
    normalized = serializer.strip().lower()
    if normalized not in _VALID_SERIALIZERS:
        msg = f"Unsupported cache serializer {serializer!r}; expected one of 'msgpack', 'json', or 'pickle'."
        raise ValueError(msg)
    return cast("CacheSerializer", normalized)


def encode_framed_value(
    value: Any,
    serializer: CacheSerializer = "msgpack",
    *,
    allow_none_sentinel: bool = False,
    response_encoder: "Callable[[Any], bytes | None] | None" = None,
) -> bytes:
    """Encode ``value`` with ASCII integer counter bytes, optional ``None`` sentinel, and framing."""
    resolved = validate_serializer(serializer)
    if value is None and allow_none_sentinel:
        return _NONE_SENTINEL
    if isinstance(value, int) and not isinstance(value, bool):
        return str(value).encode("ascii")
    if resolved == "pickle":
        return _PICKLE_PREFIX + pickle.dumps(value, protocol=pickle.HIGHEST_PROTOCOL)
    if response_encoder is not None:
        encoded_response = response_encoder(value)
        if encoded_response is not None:
            return _RESPONSE_PREFIX + encoded_response
    if resolved == "json":
        return _JSON_PREFIX + encode_json_bytes(value)
    return _MSGPACK_PREFIX + encode_msgpack_bytes(value)


def decode_framed_value(
    raw: bytes,
    serializer: CacheSerializer = "msgpack",
    *,
    response_decoder: "Callable[[bytes], Any] | None" = None,
) -> Any:
    """Decode a framed cache payload or ASCII integer counter, rejecting unconfigured pickle payloads."""
    resolved = validate_serializer(serializer)
    if raw == _NONE_SENTINEL:
        return None
    if raw.startswith(_MSGPACK_PREFIX):
        return decode_msgpack(raw[len(_MSGPACK_PREFIX) :])
    if raw.startswith(_LEGACY_MSGPACK_PREFIX):
        return decode_msgpack(raw[len(_LEGACY_MSGPACK_PREFIX) :])
    if raw.startswith(_JSON_PREFIX):
        return decode_json(raw[len(_JSON_PREFIX) :])
    if raw.startswith(_LEGACY_JSON_PREFIX):
        return decode_json(raw[len(_LEGACY_JSON_PREFIX) :])
    if raw.startswith(_RESPONSE_PREFIX):
        if response_decoder is None:
            msg = "Cannot decode framed response payload without a response_decoder."
            raise ValueError(msg)
        return response_decoder(raw[len(_RESPONSE_PREFIX) :])
    if raw.startswith(_PICKLE_PREFIX):
        if resolved != "pickle":
            msg = "Refusing to deserialize pickle payload when cache serializer is not set to 'pickle'."
            raise ValueError(msg)
        return pickle.loads(raw[len(_PICKLE_PREFIX) :])  # noqa: S301
    if raw.startswith(_LEGACY_PICKLE_PREFIX):
        if resolved != "pickle":
            msg = "Refusing to deserialize pickle payload when cache serializer is not set to 'pickle'."
            raise ValueError(msg)
        return pickle.loads(raw[len(_LEGACY_PICKLE_PREFIX) :])  # noqa: S301
    return int(raw.decode("ascii"))


def encode_simple_value(value: Any, serializer: CacheSerializer = "json") -> bytes:
    """Encode ``value`` directly without prefix framing using ``serializer``."""
    resolved = validate_serializer(serializer)
    if resolved == "json":
        return encode_json_bytes(value)
    if resolved == "msgpack":
        return encode_msgpack_bytes(value)
    return pickle.dumps(value, protocol=pickle.HIGHEST_PROTOCOL)


def decode_simple_value(raw: Any, serializer: CacheSerializer = "json") -> Any:
    """Decode an unframed payload using ``serializer``."""
    resolved = validate_serializer(serializer)
    payload = raw if isinstance(raw, bytes) else str(raw).encode("utf-8")
    if resolved == "json":
        return decode_json(payload)
    if resolved == "msgpack":
        return decode_msgpack(payload)
    return pickle.loads(payload)  # noqa: S301
