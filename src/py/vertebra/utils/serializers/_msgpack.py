"""MessagePack serialization engine for ``vertebra.utils.serializers``.

Aligned with vtb.
"""

import datetime
import pathlib
import threading
import uuid as _uuid_mod
from typing import TYPE_CHECKING, Any, ClassVar, Final, overload

from msgspec.msgpack import Decoder, Encoder

from vertebra.utils.serializers._schema import (
    THREAD_ENCODER_POOL,
    DecimalFormat,
    MsgPackUuidFormat,
    get_thread_msgpack_encoder,
    normalize_fallback_value,
)
from vertebra.utils.weak_cache import CopyOnWriteBoundedCache

if TYPE_CHECKING:
    from collections.abc import Buffer, Callable, Mapping

    from typing_extensions import TypeForm

__all__ = (
    "MsgPackSerializer",
    "decode_msgpack",
    "encode_msgpack_bytes",
    "encode_msgpack_bytes_with_encoders",
    "encode_msgpack_into",
    "get_default_msgpack_serializer",
    "normalize_msgpack_dec_value",
    "normalize_msgpack_enc_value",
)

_DEFAULT_LOCK: Final[threading.Lock] = threading.Lock()
_MAX_TYPED_DECODERS: Final[int] = 1024
_MAX_CUSTOM_ENCODERS: Final[int] = 256


class _ThreadCustomMsgPackEncoders(threading.local):
    """Per-thread cache of custom-type msgspec MessagePack encoders."""

    encoders: "dict[tuple[tuple[Any, Callable[[Any], Any]], ...], Encoder]"

    def __init__(self) -> None:
        self.encoders = {}


_THREAD_CUSTOM_ENCODERS: Final[_ThreadCustomMsgPackEncoders] = _ThreadCustomMsgPackEncoders()


class MsgPackSerializer:
    """Msgspec-based MessagePack serializer supporting custom hooks and typed decoding."""

    __slots__ = (
        "_decimal_format",
        "_decoder",
        "_ext_decoders",
        "_typed_decoders",
        "_uuid_format",
    )

    _default: "ClassVar[MsgPackSerializer | None]" = None

    def __init__(
        self,
        *,
        decimal_format: DecimalFormat = "string",
        uuid_format: MsgPackUuidFormat = "canonical",
    ) -> None:
        self._decimal_format: Final[DecimalFormat] = decimal_format
        self._uuid_format: Final[MsgPackUuidFormat] = uuid_format
        self._decoder: Final[Decoder[Any]] = Decoder(dec_hook=normalize_msgpack_dec_value)
        self._typed_decoders: Final[CopyOnWriteBoundedCache[Any, Decoder[Any]]] = CopyOnWriteBoundedCache(
            _MAX_TYPED_DECODERS,
        )
        self._ext_decoders: Final[CopyOnWriteBoundedCache[tuple[Any, Any], Decoder[Any]]] = CopyOnWriteBoundedCache(
            _MAX_TYPED_DECODERS,
        )

    @classmethod
    def default(cls) -> "MsgPackSerializer":
        """Return the process-global default MsgPackSerializer instance."""
        if cls._default is None:
            with _DEFAULT_LOCK:
                if cls._default is None:
                    cls._default = cls()
        return cls._default

    def encode(self, value: Any) -> bytes:
        """Encode Python data into MessagePack bytes."""
        return self.encode_bytes(value)

    def encode_bytes(self, value: Any) -> bytes:
        """Encode Python data directly into MessagePack bytes."""
        if self._decimal_format == "string" and self._uuid_format == "canonical":
            encoder = THREAD_ENCODER_POOL.default_msgpack_encoder
            if encoder is None:
                encoder = _init_default_msgpack_encoder()
            return encoder.encode(value)
        encoder = get_thread_msgpack_encoder(
            enc_hook=normalize_msgpack_enc_value,
            decimal_format=self._decimal_format,
            uuid_format=self._uuid_format,
        )
        return encoder.encode(value)

    def encode_into(self, value: Any, buffer: bytearray, offset: int = 0) -> None:
        """Encode Python data directly into a pre-allocated ``bytearray`` at ``offset``."""
        if self._decimal_format == "string" and self._uuid_format == "canonical":
            encoder = THREAD_ENCODER_POOL.default_msgpack_encoder
            if encoder is None:
                encoder = _init_default_msgpack_encoder()
            encoder.encode_into(value, buffer, offset)
            return
        encoder = get_thread_msgpack_encoder(
            enc_hook=normalize_msgpack_enc_value,
            decimal_format=self._decimal_format,
            uuid_format=self._uuid_format,
        )
        encoder.encode_into(value, buffer, offset)

    @overload
    def decode[T](
        self,
        raw: "Buffer",
        *,
        type: "TypeForm[T]",
        ext_hook: "Callable[[int, memoryview], Any] | None" = ...,
    ) -> T: ...

    @overload
    def decode(
        self,
        raw: "Buffer",
        *,
        type: Any = ...,
        ext_hook: "Callable[[int, memoryview], Any] | None" = ...,
    ) -> Any: ...

    def decode(
        self,
        raw: "Buffer",
        *,
        type: Any = Any,
        ext_hook: "Callable[[int, memoryview], Any] | None" = None,
    ) -> Any:
        """Decode MessagePack bytes into Python data, optionally into a typed schema."""
        if ext_hook is not None:
            cache_key = (type, ext_hook)
            decoder = self._ext_decoders.get(cache_key)
            if decoder is None:
                decoder = self._ext_decoders.get_or_compute(
                    cache_key,
                    lambda: Decoder(
                        type=type,
                        dec_hook=normalize_msgpack_dec_value,
                        ext_hook=ext_hook,
                    ),
                )
            return decoder.decode(raw)

        if type is Any or type is object:
            return self._decoder.decode(raw)
        decoder = self._typed_decoders.get(type)
        if decoder is None:
            decoder = self._typed_decoders.get_or_compute(
                type,
                lambda: Decoder(type=type, dec_hook=normalize_msgpack_dec_value),
            )
        return decoder.decode(raw)


def _init_default_msgpack_encoder() -> Encoder:
    """Create and cache the calling thread's default msgspec MessagePack encoder."""
    encoder = Encoder(
        enc_hook=normalize_msgpack_enc_value,
        decimal_format="string",
        uuid_format="canonical",
    )
    THREAD_ENCODER_POOL.default_msgpack_encoder = encoder
    return encoder


def _build_custom_msgpack_encoder(frozen_map: "Mapping[Any, Callable[[Any], Any]]") -> Encoder:
    """Build a msgspec MessagePack encoder from a snapshot of custom type encoders."""

    def _enc_hook(value: Any) -> Any:
        value_type = type(value)
        encoder = frozen_map.get(value_type)
        if encoder is not None:
            return encoder(value)
        for base in value_type.__mro__[1:]:
            encoder = frozen_map.get(base)
            if encoder is not None:
                return encoder(value)
        return normalize_msgpack_enc_value(value)

    return Encoder(enc_hook=_enc_hook)


def get_default_msgpack_serializer() -> MsgPackSerializer:
    """Return the default msgspec-backed MessagePack serializer."""
    return MsgPackSerializer.default()


def encode_msgpack_bytes(
    value: Any,
    *,
    enc_hook: "Callable[[Any], Any] | None" = None,
) -> bytes:
    """Encode Python data directly into MessagePack bytes."""
    if enc_hook is not None:
        return get_thread_msgpack_encoder(enc_hook=enc_hook).encode(value)
    return get_default_msgpack_serializer().encode_bytes(value)


def encode_msgpack_bytes_with_encoders(
    data: Any,
    type_encoders: "Mapping[Any, Callable[[Any], Any]] | None" = None,
) -> bytes:
    """Encode Python data into MessagePack bytes using custom type encoders with default fallback."""
    if not type_encoders:
        return encode_msgpack_bytes(data)
    cache = _THREAD_CUSTOM_ENCODERS.encoders
    try:
        cache_key = tuple(type_encoders.items())
        encoder = cache.get(cache_key)
    except TypeError:
        return _build_custom_msgpack_encoder(type_encoders).encode(data)
    if encoder is None:
        frozen_map = dict(cache_key)
        encoder = _build_custom_msgpack_encoder(frozen_map)
        if len(cache) >= _MAX_CUSTOM_ENCODERS:
            del cache[next(iter(cache))]
        cache[cache_key] = encoder
    return encoder.encode(data)


def encode_msgpack_into(value: Any, buffer: bytearray, offset: int = 0) -> None:
    """Encode Python data directly into a pre-allocated ``bytearray`` at ``offset``."""
    get_default_msgpack_serializer().encode_into(value, buffer, offset)


@overload
def decode_msgpack[T](
    raw: "Buffer",
    *,
    type: "TypeForm[T]",
    ext_hook: "Callable[[int, memoryview], Any] | None" = ...,
) -> T: ...


@overload
def decode_msgpack(
    raw: "Buffer",
    *,
    type: Any = ...,
    ext_hook: "Callable[[int, memoryview], Any] | None" = ...,
) -> Any: ...


def decode_msgpack(
    raw: "Buffer",
    *,
    type: Any = Any,
    ext_hook: "Callable[[int, memoryview], Any] | None" = None,
) -> Any:
    """Decode MessagePack bytes into Python data, optionally into a typed schema."""
    return get_default_msgpack_serializer().decode(raw, type=type, ext_hook=ext_hook)


def normalize_msgpack_enc_value(value: Any) -> Any:
    """Convert non-native values into MessagePack-compatible types."""
    return normalize_fallback_value(value, format_name="MessagePack")


def normalize_msgpack_dec_value(target_type: Any, value: Any) -> Any:
    """Decode non-native MessagePack values into target types."""
    if isinstance(target_type, type):
        if issubclass(target_type, pathlib.PurePath):
            return target_type(value)
        if issubclass(target_type, _uuid_mod.UUID) and isinstance(value, str):
            return target_type(value)
        if issubclass(target_type, datetime.datetime) and isinstance(value, str):
            return datetime.datetime.fromisoformat(value)
        if issubclass(target_type, datetime.date) and isinstance(value, str):
            return datetime.date.fromisoformat(value)
    msg = f"unsupported MessagePack decode target: {target_type!r}"
    raise TypeError(msg)
