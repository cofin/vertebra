"""Private JSON serialization engine for ``vertebra.utils.serializers``.

Aligned with vtb.
"""

import dataclasses
import datetime
import decimal
import enum
import os
import threading
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, cast, overload

import msgspec
from msgspec.json import Decoder, Encoder

from vertebra.typing import PYDANTIC_INSTALLED
from vertebra.utils._weak_cache import CopyOnWriteBoundedCache
from vertebra.utils.serializers._schema import (
    _THREAD_ENCODER_POOL,
    DecimalFormat,
    JsonUuidFormat,
    get_thread_json_encoder,
    is_uuid_instance,
    normalize_fallback_value,
)
from vertebra.utils.serializers.pydantic import (
    _NON_PYDANTIC_FAST_TYPES,
    get_pydantic_serializer,
    get_pydantic_type_adapter,
)

if TYPE_CHECKING:
    from collections.abc import Buffer, Callable, Iterable, Mapping

    from typing_extensions import TypeForm

__all__ = (
    "JSONSerializer",
    "convert_date_to_iso",
    "convert_datetime_to_gmt_iso",
    "decode_json",
    "decode_json_lines",
    "encode_json",
    "encode_json_bytes",
    "encode_json_bytes_with_encoders",
    "encode_json_into",
    "encode_json_lines",
    "encode_json_sorted",
    "encode_jsonl",
    "format_json",
    "get_default_json_serializer",
    "to_json_builtins",
)

_DEFAULT_LOCK: Final[threading.Lock] = threading.Lock()
_MAX_TYPED_DECODERS: Final[int] = 1024
_MAX_CUSTOM_ENCODERS: Final[int] = 256


class _ThreadCustomEncoders(threading.local):
    """Per-thread cache of custom-type msgspec JSON encoders."""

    encoders: "dict[tuple[tuple[Any, Callable[[Any], Any]], ...], Encoder]"

    def __init__(self) -> None:
        self.encoders = {}


_THREAD_CUSTOM_ENCODERS: Final[_ThreadCustomEncoders] = _ThreadCustomEncoders()


class JSONSerializer:
    """Msgspec-based JSON serializer."""

    __slots__ = (
        "_bytes_enc_hook",
        "_decimal_format",
        "_decoder",
        "_typed_decoders",
        "_uuid_format",
    )

    _default: "ClassVar[JSONSerializer | None]" = None

    def __init__(
        self,
        *,
        decimal_format: DecimalFormat = "string",
        uuid_format: JsonUuidFormat = "canonical",
    ) -> None:
        self._decimal_format: Final[DecimalFormat] = decimal_format
        self._uuid_format: Final[JsonUuidFormat] = uuid_format
        self._bytes_enc_hook: Final[Callable[[Any], Any]] = (
            _normalize_json_bytes_value
            if (decimal_format == "string" and uuid_format == "canonical")
            else _normalize_supported_value
        )
        self._decoder: Final[Decoder[Any]] = Decoder()
        self._typed_decoders: Final[CopyOnWriteBoundedCache[Any, Decoder[Any]]] = CopyOnWriteBoundedCache(
            _MAX_TYPED_DECODERS,
        )

    @classmethod
    def default(cls) -> "JSONSerializer":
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
        if self._bytes_enc_hook is _normalize_json_bytes_value:
            if (
                type(data) not in _NON_PYDANTIC_FAST_TYPES
                and not isinstance(data, (msgspec.Struct, type))
                and (pydantic_ser := get_pydantic_serializer(data)) is not None
            ):
                return cast("bytes", pydantic_ser.to_json(data))
            encoder = _THREAD_ENCODER_POOL.default_json_encoder
            if encoder is None:
                encoder = Encoder(
                    enc_hook=_normalize_json_bytes_value,
                    decimal_format="string",
                    uuid_format="canonical",
                )
                _THREAD_ENCODER_POOL.default_json_encoder = encoder
            return encoder.encode(data)
        encoder = get_thread_json_encoder(
            enc_hook=self._bytes_enc_hook,
            decimal_format=self._decimal_format,
            uuid_format=self._uuid_format,
        )
        return encoder.encode(data)

    def encode_sorted(self, data: Any) -> bytes:
        """Encode data to UTF-8 JSON with mapping keys and struct fields in sorted order."""
        if (
            not isinstance(data, type)
            and dataclasses.is_dataclass(data)
            and (pydantic_ser := get_pydantic_serializer(data)) is not None
        ):
            data = pydantic_ser.to_python(data, mode="json")
        encoder = get_thread_json_encoder(
            enc_hook=_normalize_supported_value,
            decimal_format=self._decimal_format,
            uuid_format=self._uuid_format,
            order="sorted",
        )
        return encoder.encode(data)

    def encode_into(self, data: Any, buffer: bytearray, offset: int = 0) -> None:
        """Encode Python data directly into a pre-allocated ``bytearray`` at ``offset`` with zero allocation."""
        if self._bytes_enc_hook is _normalize_json_bytes_value:
            if (
                type(data) not in _NON_PYDANTIC_FAST_TYPES
                and not isinstance(data, (msgspec.Struct, type))
                and (pydantic_ser := get_pydantic_serializer(data)) is not None
            ):
                _write_bytes_into(buffer, cast("bytes", pydantic_ser.to_json(data)), offset)
                return
            encoder = _THREAD_ENCODER_POOL.default_json_encoder
            if encoder is None:
                encoder = Encoder(
                    enc_hook=_normalize_json_bytes_value,
                    decimal_format="string",
                    uuid_format="canonical",
                )
                _THREAD_ENCODER_POOL.default_json_encoder = encoder
            encoder.encode_into(data, buffer, offset)
            return
        encoder = get_thread_json_encoder(
            enc_hook=self._bytes_enc_hook,
            decimal_format=self._decimal_format,
            uuid_format=self._uuid_format,
        )
        encoder.encode_into(data, buffer, offset)

    def encode_lines(self, items: "Iterable[Any]") -> bytes:
        """Encode an iterable of records into newline-delimited JSON bytes."""
        if self._bytes_enc_hook is _normalize_json_bytes_value:
            encoder = _THREAD_ENCODER_POOL.default_json_encoder
            if encoder is None:
                encoder = Encoder(
                    enc_hook=_normalize_json_bytes_value,
                    decimal_format="string",
                    uuid_format="canonical",
                )
                _THREAD_ENCODER_POOL.default_json_encoder = encoder
            return encoder.encode_lines(items)
        encoder = get_thread_json_encoder(
            enc_hook=self._bytes_enc_hook,
            decimal_format=self._decimal_format,
            uuid_format=self._uuid_format,
        )
        return encoder.encode_lines(items)

    def encode_jsonl(self, items: "Iterable[Any]", *, as_bytes: bool = False) -> str | bytes:
        """Encode an iterable of records into newline-delimited JSON without a trailing newline."""
        encoded = self.encode_lines(items).removesuffix(b"\n")
        return encoded if as_bytes else encoded.decode("utf-8")

    def _resolve_decoder(self, target_type: Any) -> Decoder[Any]:
        """Return a cached msgspec Decoder for ``target_type``, or a fresh one when unhashable."""
        if target_type is Any or target_type is object:
            return self._decoder
        decoder = self._typed_decoders.get(target_type)
        if decoder is not None:
            return decoder
        return self._typed_decoders.get_or_compute(target_type, lambda: Decoder(type=target_type))

    @overload
    def get_decoder[T](self, target_type: "TypeForm[T]") -> "Callable[[Buffer | str], T]": ...

    @overload
    def get_decoder(self, target_type: Any = Any) -> "Callable[[Buffer | str], Any]": ...

    def get_decoder(self, target_type: Any = Any) -> "Callable[[Buffer | str], Any]":
        """Return a compiled decode callable for ``target_type``."""
        return self._resolve_decoder(target_type).decode

    @overload
    def decode[T](
        self,
        data: "Buffer | str",
        *,
        decode_bytes: Literal[True] = ...,
        type: "TypeForm[T]",
    ) -> T: ...

    @overload
    def decode(
        self,
        data: "Buffer | str",
        *,
        decode_bytes: bool = ...,
        type: Any = ...,
    ) -> Any: ...

    def decode(self, data: "Buffer | str", *, decode_bytes: bool = True, type: Any = Any) -> Any:
        """Decode JSON buffer or string into Python data, optionally into a typed schema."""
        if not decode_bytes and isinstance(data, bytes):
            return data
        return self._resolve_decoder(type).decode(data)

    @overload
    def decode_lines[T](self, data: "Buffer | str", *, type: "TypeForm[T]") -> list[T]: ...

    @overload
    def decode_lines(self, data: "Buffer | str", *, type: Any = ...) -> list[Any]: ...

    def decode_lines(self, data: "Buffer | str", *, type: Any = Any) -> list[Any]:
        """Decode newline-delimited JSON buffer or string into a list of values."""
        return self._resolve_decoder(type).decode_lines(data)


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


def _build_custom_encoder(frozen_map: "Mapping[Any, Callable[[Any], Any]]") -> Encoder:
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
        return _normalize_json_bytes_value(value)

    return Encoder(enc_hook=_enc_hook)


def encode_json_bytes_with_encoders(
    data: Any,
    type_encoders: "Mapping[Any, Callable[[Any], Any]] | None" = None,
) -> bytes:
    """Encode Python data into UTF-8 JSON bytes using custom type encoders with default fallback."""
    if not type_encoders:
        return encode_json_bytes(data)
    cache = _THREAD_CUSTOM_ENCODERS.encoders
    try:
        cache_key = tuple(type_encoders.items())
        encoder = cache.get(cache_key)
    except TypeError:
        return _build_custom_encoder(type_encoders).encode(data)
    if encoder is None:
        frozen_map = dict(cache_key)
        encoder = _build_custom_encoder(frozen_map)
        if len(cache) >= _MAX_CUSTOM_ENCODERS:
            del cache[next(iter(cache))]
        cache[cache_key] = encoder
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


def encode_json_lines(items: "Iterable[Any]") -> bytes:
    """Encode an iterable of records into newline-delimited JSON bytes."""
    return get_default_json_serializer().encode_lines(items)


@overload
def encode_jsonl(items: "Iterable[Any]", *, as_bytes: Literal[False] = ...) -> str: ...


@overload
def encode_jsonl(items: "Iterable[Any]", *, as_bytes: Literal[True]) -> bytes: ...


@overload
def encode_jsonl(items: "Iterable[Any]", *, as_bytes: bool = ...) -> str | bytes: ...


def encode_jsonl(items: "Iterable[Any]", *, as_bytes: bool = False) -> str | bytes:
    """Encode an iterable of records into newline-delimited JSON."""
    return get_default_json_serializer().encode_jsonl(items, as_bytes=as_bytes)


@overload
def decode_json[T](
    data: "Buffer | str",
    *,
    decode_bytes: Literal[True] = ...,
    type: "TypeForm[T]",
) -> T: ...


@overload
def decode_json(
    data: "Buffer | str",
    *,
    decode_bytes: bool = ...,
    type: Any = ...,
) -> Any: ...


def decode_json(data: "Buffer | str", *, decode_bytes: bool = True, type: Any = Any) -> Any:
    """Decode JSON input into Python data, optionally into a typed schema."""
    return get_default_json_serializer().decode(data, decode_bytes=decode_bytes, type=type)


@overload
def decode_json_lines[T](data: "Buffer | str", *, type: "TypeForm[T]") -> list[T]: ...


@overload
def decode_json_lines(data: "Buffer | str", *, type: Any = ...) -> list[Any]: ...


def decode_json_lines(data: "Buffer | str", *, type: Any = Any) -> list[Any]:
    """Decode newline-delimited JSON input into a list of values."""
    return get_default_json_serializer().decode_lines(data, type=type)


def to_json_builtins(data: Any) -> Any:
    """Convert Python data into JSON-compatible builtin containers and primitives."""
    if (
        not isinstance(data, type)
        and dataclasses.is_dataclass(data)
        and (pydantic_ser := get_pydantic_serializer(data)) is not None
    ):
        return pydantic_ser.to_python(data, mode="json")
    return msgspec.to_builtins(data, str_keys=True, enc_hook=_normalize_supported_value)


def format_json(value: Any, *, indent: int = 2) -> str:
    """Format Python data into a pretty-printed JSON string."""
    return msgspec.json.format(encode_json_bytes(value), indent=indent).decode("utf-8")


def _write_bytes_into(buffer: bytearray, raw: bytes, offset: int) -> None:
    """Write ``raw`` bytes into ``buffer`` at ``offset``, matching ``msgspec`` buffer semantics."""
    if offset < 0:
        buffer.extend(raw)
        return
    if offset > len(buffer):
        buffer.extend(b"\x00" * (offset - len(buffer)))
    else:
        del buffer[offset:]
    buffer.extend(raw)


def _normalize_json_bytes_value(value: Any) -> Any:
    """Convert non-native values for unordered JSON-bytes encoders, emitting ``msgspec.Raw`` for Pydantic v2."""
    value_type = type(value)
    if (
        value_type not in _NON_PYDANTIC_FAST_TYPES
        and not isinstance(value, (msgspec.Struct, type))
        and (pydantic_ser := get_pydantic_serializer(value)) is not None
    ):
        return msgspec.Raw(pydantic_ser.to_json(value))
    if (
        PYDANTIC_INSTALLED
        and hasattr(value_type, "__get_pydantic_core_schema__")
        and not isinstance(value, (datetime.datetime, datetime.date, os.PathLike, decimal.Decimal, enum.Enum))
        and not is_uuid_instance(value)
    ):
        return msgspec.Raw(get_pydantic_type_adapter(value_type).dump_json(value))
    return _normalize_supported_value(value)


def _normalize_supported_value(value: Any) -> Any:
    """Convert supported non-native values into JSON-compatible objects."""
    value_type = type(value)
    if value_type is datetime.datetime or isinstance(value, datetime.datetime):
        return convert_datetime_to_gmt_iso(value)
    if value_type is datetime.date or isinstance(value, datetime.date):
        return convert_date_to_iso(value)
    try:
        return normalize_fallback_value(value, format_name="JSON")
    except TypeError:
        if PYDANTIC_INSTALLED and hasattr(value_type, "__get_pydantic_core_schema__"):
            return get_pydantic_type_adapter(value_type).dump_python(value, mode="json")
        raise
