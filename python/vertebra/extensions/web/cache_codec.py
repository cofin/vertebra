"""Shared framed cache payload serialization for Flask, Django, and web extensions."""

from typing import TYPE_CHECKING, Any, Literal, cast

import msgspec

from vertebra.utils.serializers import (
    decode_json,
    decode_msgpack,
    encode_json_bytes,
    encode_msgpack_bytes,
)

if TYPE_CHECKING:
    from collections.abc import Callable

__all__ = (
    "DJANGO_CACHE_PREFIXES",
    "FLASK_CACHE_PREFIXES",
    "CacheCodecPrefixes",
    "CacheSerializer",
    "decode_framed_value",
    "decode_simple_value",
    "encode_framed_value",
    "encode_simple_value",
    "validate_serializer",
)

type CacheSerializer = Literal["msgpack", "json"]


class CacheCodecPrefixes(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Wire-framing byte prefixes distinguishing serialized cache payloads from ASCII counters."""

    msgpack: bytes
    json: bytes
    none_sentinel: bytes | None = None
    response: bytes | None = None


DJANGO_CACHE_PREFIXES = CacheCodecPrefixes(
    msgpack=b"vtb:mp:\x01",
    json=b"vtb:js:\x01",
)
FLASK_CACHE_PREFIXES = CacheCodecPrefixes(
    msgpack=b"vtb:fc:\x01",
    json=b"vtb:fc:\x02",
    none_sentinel=b"vtb:fc:\x00NONE",
    response=b"vtb:fc:\x04",
)

_VALID_SERIALIZERS: frozenset[str] = frozenset({"msgpack", "json"})


def validate_serializer(serializer: str) -> CacheSerializer:
    """Validate and narrow a cache serializer name to ``CacheSerializer``."""
    normalized = serializer.strip().lower()
    if normalized not in _VALID_SERIALIZERS:
        msg = f"Unsupported cache serializer {serializer!r}; expected 'msgpack' or 'json'."
        raise ValueError(msg)
    return cast("CacheSerializer", normalized)


def encode_framed_value(
    value: Any,
    serializer: CacheSerializer = "msgpack",
    *,
    prefixes: CacheCodecPrefixes = FLASK_CACHE_PREFIXES,
    allow_none_sentinel: bool = False,
    response_encoder: "Callable[[Any], bytes | None] | None" = None,
) -> bytes:
    """Encode ``value`` with ASCII integer counter bytes, optional ``None`` sentinel, and framing.

    Callers must validate untrusted serializer names once with ``validate_serializer``.
    """
    if value is None and allow_none_sentinel:
        if prefixes.none_sentinel is None:
            msg = "Cannot encode None sentinel without a configured none_sentinel prefix."
            raise ValueError(msg)
        return prefixes.none_sentinel
    if isinstance(value, int) and not isinstance(value, bool):
        return str(value).encode("ascii")
    if response_encoder is not None:
        encoded_response = response_encoder(value)
        if encoded_response is not None:
            if prefixes.response is None:
                msg = "Cannot encode framed response payload without a configured response prefix."
                raise ValueError(msg)
            return prefixes.response + encoded_response
    raw_serializer: object = serializer
    if raw_serializer == "json":
        return prefixes.json + encode_json_bytes(value)
    if raw_serializer == "msgpack":
        return prefixes.msgpack + encode_msgpack_bytes(value)
    msg = f"Unsupported cache serializer {serializer!r}; expected 'msgpack' or 'json'."
    raise ValueError(msg)


def decode_framed_value(
    raw: bytes,
    serializer: CacheSerializer = "msgpack",
    *,
    prefixes: CacheCodecPrefixes = FLASK_CACHE_PREFIXES,
    response_decoder: "Callable[[bytes], Any] | None" = None,
) -> Any:
    """Decode a framed cache payload matching ``serializer``, response frame, sentinel, or ASCII counter.

    Callers must validate untrusted serializer names once with ``validate_serializer``.
    """
    if prefixes.none_sentinel is not None and raw == prefixes.none_sentinel:
        return None
    if prefixes.response is not None and raw.startswith(prefixes.response):
        if response_decoder is None:
            msg = "Cannot decode framed response payload without a response_decoder."
            raise ValueError(msg)
        return response_decoder(raw[len(prefixes.response) :])
    raw_serializer: object = serializer
    if raw_serializer == "msgpack":
        if raw.startswith(prefixes.msgpack):
            return decode_msgpack(raw[len(prefixes.msgpack) :])
        if raw.startswith(prefixes.json):
            msg = "Refusing to decode 'json' framed payload when cache serializer is set to 'msgpack'."
            raise ValueError(msg)
    elif raw_serializer == "json":
        if raw.startswith(prefixes.json):
            return decode_json(raw[len(prefixes.json) :])
        if raw.startswith(prefixes.msgpack):
            msg = "Refusing to decode 'msgpack' framed payload when cache serializer is set to 'json'."
            raise ValueError(msg)
    else:
        msg = f"Unsupported cache serializer {serializer!r}; expected 'msgpack' or 'json'."
        raise ValueError(msg)
    return int(raw.decode("ascii"))


def encode_simple_value(value: Any, serializer: CacheSerializer = "json") -> bytes:
    """Encode ``value`` directly without prefix framing using a validated ``serializer``."""
    raw_serializer: object = serializer
    if raw_serializer == "json":
        return encode_json_bytes(value)
    if raw_serializer == "msgpack":
        return encode_msgpack_bytes(value)
    msg = f"Unsupported cache serializer {serializer!r}; expected 'msgpack' or 'json'."
    raise ValueError(msg)


def decode_simple_value(raw: Any, serializer: CacheSerializer = "json") -> Any:
    """Decode an unframed payload using a validated ``serializer``."""
    if isinstance(raw, bytes):
        payload = raw
    elif isinstance(raw, (bytearray, memoryview)):
        payload = bytes(raw)
    else:
        payload = str(raw).encode("utf-8")
    raw_serializer: object = serializer
    if raw_serializer == "json":
        return decode_json(payload)
    if raw_serializer == "msgpack":
        return decode_msgpack(payload)
    msg = f"Unsupported cache serializer {serializer!r}; expected 'msgpack' or 'json'."
    raise ValueError(msg)
