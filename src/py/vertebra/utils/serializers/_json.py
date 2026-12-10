"""Private JSON serialization engine for ``vertebra.utils.serializers``.

Aligned with vtb.
"""

from __future__ import annotations

import datetime
import threading
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, overload

import msgspec
from msgspec.json import Decoder, Encoder

from vertebra.utils.serializers._schema import normalize_fallback_value

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Mapping

__all__ = (
    "JSONSerializer",
    "convert_date_to_iso",
    "convert_datetime_to_gmt_iso",
    "decode_json",
    "encode_json",
    "encode_json_bytes",
    "encode_json_bytes_with_encoders",
    "encode_json_into",
    "encode_json_sorted",
    "encode_jsonl",
    "format_json",
    "get_default_json_serializer",
)

_DEFAULT_LOCK: Final[threading.Lock] = threading.Lock()
_MAX_TYPED_DECODERS: Final[int] = 1024
_CUSTOM_ENCODER_LOCK: Final[threading.Lock] = threading.Lock()
_MAX_CUSTOM_ENCODERS: Final[int] = 256
_CUSTOM_ENCODERS: dict[tuple[tuple[Any, Callable[[Any], Any]], ...], Encoder] = {}


class JSONSerializer:
    """Msgspec-based JSON serializer."""

    __slots__ = ("_decoder", "_decoder_lock", "_encoder", "_sorted_encoder", "_typed_decoders")

    _default: ClassVar[JSONSerializer | None] = None

    def __init__(self) -> None:
        self._encoder: Final[Encoder] = Encoder(enc_hook=_normalize_supported_value)
        self._sorted_encoder: Final[Encoder] = Encoder(enc_hook=_normalize_supported_value, order="sorted")
        self._decoder: Final[Decoder[Any]] = Decoder()
        self._decoder_lock: Final[threading.Lock] = threading.Lock()
        self._typed_decoders: dict[Any, Decoder[Any]] = {}

    @classmethod
    def default(cls) -> JSONSerializer:
        """Return process-global default JSONSerializer instance."""
        if cls._default is None:
            with _DEFAULT_LOCK:
                if cls._default is None:
                    cls._default = cls()
        return cls._default

    def encode(self, data: Any, *, as_bytes: bool = False) -> str | bytes:
        """Encode Python data into JSON string or UTF-8 bytes."""
        encoded = self.encode_bytes(data)
        return encoded if as_bytes else encoded.decode("utf-8")

    def encode_bytes(self, data: Any) -> bytes:
        """Encode Python data directly into UTF-8 JSON bytes."""
        return self._encoder.encode(data)

    def encode_sorted(self, data: Any) -> bytes:
        """Encode data to UTF-8 JSON with mapping keys and struct fields in sorted order."""
        return self._sorted_encoder.encode(data)

    def encode_into(self, data: Any, buffer: bytearray, offset: int = 0) -> None:
        """Encode Python data directly into a pre-allocated ``bytearray`` at ``offset`` with zero allocation."""
        self._encoder.encode_into(data, buffer, offset)

    def encode_jsonl(self, items: Iterable[Any], *, as_bytes: bool = False) -> str | bytes:
        """Encode an iterable of records into newline-delimited JSON using a single reusable buffer."""
        buf = bytearray()
        encode_into = self._encoder.encode_into
        first = True
        for item in items:
            if not first:
                buf.append(10)
            encode_into(item, buf, len(buf))
            first = False
        return bytes(buf) if as_bytes else buf.decode("utf-8")

    def decode(self, data: str | bytes, *, decode_bytes: bool = True, type: Any = Any) -> Any:
        """Decode JSON string or bytes into Python data, optionally into a typed schema."""
        if isinstance(data, bytes) and not decode_bytes:
            return data
        raw = data if isinstance(data, bytes) else data.encode("utf-8")
        if type is Any or type is object:
            return self._decoder.decode(raw)
        try:
            decoder = self._typed_decoders.get(type)
        except TypeError:
            return Decoder(type=type).decode(raw)
        if decoder is not None:
            return decoder.decode(raw)
        with self._decoder_lock:
            current = self._typed_decoders
            decoder = current.get(type)
            if decoder is None:
                decoder = Decoder(type=type)
                updated = dict(current)
                if len(updated) >= _MAX_TYPED_DECODERS:
                    del updated[next(iter(updated))]
                updated[type] = decoder
                self._typed_decoders = updated
        return decoder.decode(raw)


def convert_datetime_to_gmt_iso(value: datetime.datetime) -> str:
    """Normalize datetime values to ISO 8601 strings."""
    if value.tzinfo is None:
        value = value.replace(tzinfo=datetime.UTC)
    return value.isoformat().replace("+00:00", "Z")


def convert_date_to_iso(value: datetime.date) -> str:
    """Normalize date values to ISO 8601 strings."""
    return value.isoformat()


def get_default_json_serializer() -> JSONSerializer:
    """Return the default msgspec-backed JSON serializer."""
    return JSONSerializer.default()


def encode_json_bytes(data: Any) -> bytes:
    """Encode Python data directly into UTF-8 JSON bytes."""
    return get_default_json_serializer().encode_bytes(data)


def _build_custom_encoder(frozen_map: Mapping[Any, Callable[[Any], Any]]) -> Encoder:
    """Build a msgspec JSON encoder from a snapshot of custom type encoders."""

    def _enc_hook(value: Any) -> Any:
        value_type = type(value)
        encoder = frozen_map.get(value_type)
        if encoder is not None:
            return encoder(value)
        for base in value_type.__mro__[1:]:
            encoder = frozen_map.get(base)
            if encoder is not None:
                return encoder(value)
        return _normalize_supported_value(value)

    return Encoder(enc_hook=_enc_hook)


def encode_json_bytes_with_encoders(
    data: Any,
    type_encoders: Mapping[Any, Callable[[Any], Any]] | None = None,
) -> bytes:
    """Encode Python data into UTF-8 JSON bytes using custom type encoders with default fallback."""
    global _CUSTOM_ENCODERS
    if not type_encoders:
        return encode_json_bytes(data)
    try:
        cache_key = tuple(type_encoders.items())
        encoder = _CUSTOM_ENCODERS.get(cache_key)
    except TypeError:
        return _build_custom_encoder(type_encoders).encode(data)
    if encoder is not None:
        return encoder.encode(data)
    with _CUSTOM_ENCODER_LOCK:
        current = _CUSTOM_ENCODERS
        encoder = current.get(cache_key)
        if encoder is None:
            frozen_map = dict(cache_key)
            encoder = _build_custom_encoder(frozen_map)
            updated = dict(current)
            if len(updated) >= _MAX_CUSTOM_ENCODERS:
                del updated[next(iter(updated))]
            updated[cache_key] = encoder
            _CUSTOM_ENCODERS = updated
    return encoder.encode(data)


def encode_json_sorted(data: Any) -> bytes:
    """Encode data to UTF-8 JSON with mapping keys and struct fields in sorted order."""
    return get_default_json_serializer().encode_sorted(data)


def encode_json_into(data: Any, buffer: bytearray, offset: int = 0) -> None:
    """Encode Python data directly into a pre-allocated ``bytearray`` at ``offset``."""
    get_default_json_serializer().encode_into(data, buffer, offset)


@overload
def encode_json(data: Any, *, as_bytes: Literal[False] = ...) -> str: ...


@overload
def encode_json(data: Any, *, as_bytes: Literal[True]) -> bytes: ...


@overload
def encode_json(data: Any, *, as_bytes: bool = ...) -> str | bytes: ...


def encode_json(data: Any, *, as_bytes: bool = False) -> str | bytes:
    """Encode Python data into JSON."""
    encoded = get_default_json_serializer().encode_bytes(data)
    return encoded if as_bytes else encoded.decode("utf-8")


@overload
def encode_jsonl(items: Iterable[Any], *, as_bytes: Literal[False] = ...) -> str: ...


@overload
def encode_jsonl(items: Iterable[Any], *, as_bytes: Literal[True]) -> bytes: ...


@overload
def encode_jsonl(items: Iterable[Any], *, as_bytes: bool = ...) -> str | bytes: ...


def encode_jsonl(items: Iterable[Any], *, as_bytes: bool = False) -> str | bytes:
    """Encode an iterable of records into newline-delimited JSON."""
    return get_default_json_serializer().encode_jsonl(items, as_bytes=as_bytes)


def decode_json(data: str | bytes, *, decode_bytes: bool = True, type: Any = Any) -> Any:
    """Decode JSON input into Python data, optionally into a typed schema."""
    return get_default_json_serializer().decode(data, decode_bytes=decode_bytes, type=type)


def format_json(value: Any, *, indent: int = 2) -> str:
    """Format Python data into a pretty-printed JSON string."""
    return msgspec.json.format(encode_json_bytes(value), indent=indent).decode("utf-8")


def _normalize_supported_value(value: Any) -> Any:
    """Convert supported non-native values into JSON-compatible objects."""
    value_type = type(value)
    if value_type is datetime.datetime or isinstance(value, datetime.datetime):
        return convert_datetime_to_gmt_iso(value)
    if value_type is datetime.date or isinstance(value, datetime.date):
        return convert_date_to_iso(value)
    return normalize_fallback_value(value, format_name="JSON")
