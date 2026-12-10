"""MessagePack serialization engine for ``vertebra.utils.serializers``.

Aligned with vtb.
"""

from __future__ import annotations

import datetime
import os
import pathlib
import threading
import uuid as _uuid_mod
from typing import Any, ClassVar, Final

from msgspec.msgpack import Decoder, Encoder

from vertebra.utils.serializers._schema import normalize_fallback_value

__all__ = (
    "MsgPackSerializer",
    "decode_msgpack",
    "encode_msgpack_bytes",
    "encode_msgpack_into",
    "get_default_msgpack_serializer",
)

_DEFAULT_LOCK: Final[threading.Lock] = threading.Lock()
_MAX_TYPED_DECODERS: Final[int] = 1024


class MsgPackSerializer:
    """Msgspec-based MessagePack serializer supporting custom hooks and typed decoding."""

    __slots__ = ("_decoder", "_decoder_lock", "_encoder", "_typed_decoders")

    _default: ClassVar[MsgPackSerializer | None] = None

    def __init__(self) -> None:
        self._encoder: Final[Encoder] = Encoder(enc_hook=_normalize_msgpack_enc_value)
        self._decoder: Final[Decoder[Any]] = Decoder(dec_hook=_normalize_msgpack_dec_value)
        self._decoder_lock: Final[threading.Lock] = threading.Lock()
        self._typed_decoders: dict[Any, Decoder[Any]] = {}

    @classmethod
    def default(cls) -> MsgPackSerializer:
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
        return self._encoder.encode(value)

    def encode_into(self, value: Any, buffer: bytearray, offset: int = 0) -> None:
        """Encode Python data directly into a pre-allocated ``bytearray`` at ``offset``."""
        self._encoder.encode_into(value, buffer, offset)

    def decode(self, raw: bytes | bytearray | memoryview, *, type: Any = Any) -> Any:
        """Decode MessagePack bytes into Python data, optionally into a typed schema."""
        if type is Any or type is object:
            return self._decoder.decode(raw)
        try:
            decoder = self._typed_decoders.get(type)
        except TypeError:
            return Decoder(type=type, dec_hook=_normalize_msgpack_dec_value).decode(raw)
        if decoder is not None:
            return decoder.decode(raw)
        with self._decoder_lock:
            current = self._typed_decoders
            decoder = current.get(type)
            if decoder is None:
                decoder = Decoder(type=type, dec_hook=_normalize_msgpack_dec_value)
                updated = dict(current)
                if len(updated) >= _MAX_TYPED_DECODERS:
                    del updated[next(iter(updated))]
                updated[type] = decoder
                self._typed_decoders = updated
        return decoder.decode(raw)


def get_default_msgpack_serializer() -> MsgPackSerializer:
    """Return the default msgspec-backed MessagePack serializer."""
    return MsgPackSerializer.default()


def encode_msgpack_bytes(value: Any) -> bytes:
    """Encode Python data directly into MessagePack bytes."""
    return get_default_msgpack_serializer().encode_bytes(value)


def encode_msgpack_into(value: Any, buffer: bytearray, offset: int = 0) -> None:
    """Encode Python data directly into a pre-allocated ``bytearray`` at ``offset``."""
    get_default_msgpack_serializer().encode_into(value, buffer, offset)


def decode_msgpack(raw: bytes | bytearray | memoryview, *, type: Any = Any) -> Any:
    """Decode MessagePack bytes into Python data, optionally into a typed schema."""
    return get_default_msgpack_serializer().decode(raw, type=type)


def _normalize_msgpack_enc_value(value: Any) -> Any:
    """Convert non-native values into MessagePack-compatible types."""
    if isinstance(value, os.PathLike):
        return str(value)
    return normalize_fallback_value(value, format_name="MessagePack")


def _normalize_msgpack_dec_value(target_type: Any, value: Any) -> Any:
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
