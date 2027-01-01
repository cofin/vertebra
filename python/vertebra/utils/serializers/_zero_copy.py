"""Pluggable zero-copy codec and type adapter registry for HTTP, gRPC, and Wasm."""

import dataclasses
import inspect
import struct
import threading
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, cast

import msgspec

from vertebra._vertebra import (
    hydrate_one_vectorcall,
    hydrate_rows_vectorcall,
    instantiate_struct_vectorcall,
    orm_to_struct_vectorcall,
    pack_grpc_lpm_frame,
)
from vertebra.typing import PYDANTIC_INSTALLED
from vertebra.utils.serializers._json import init_default_json_encoder, write_bytes_into
from vertebra.utils.serializers._msgpack import normalize_msgpack_dec_value, normalize_msgpack_enc_value
from vertebra.utils.serializers._schema import THREAD_ENCODER_POOL, get_thread_json_encoder, get_thread_msgpack_encoder
from vertebra.utils.serializers.pydantic import (
    NON_PYDANTIC_FAST_TYPES,
    get_pydantic_serializer,
    get_pydantic_type_adapter,
    is_pydantic_schema_type,
)
from vertebra.utils.type_guards import is_msgspec_struct_type
from vertebra.utils.weak_cache import CopyOnWriteBoundedCache

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

__all__ = (
    "GRPC_LPM_HEADER_LEN",
    "TypeAdapterKind",
    "TypeCodecPlan",
    "TypeCodecRegistry",
    "decode_grpc_frame",
    "decode_grpc_frames",
    "encode_grpc_frame_bytes",
    "encode_grpc_frame_into",
    "encode_json_into_arena",
    "encode_msgpack_into_arena",
)

GRPC_LPM_HEADER_LEN = 5
_LPM_STRUCT = struct.Struct(">BI")

type TypeAdapterKind = Literal[
    "msgspec",
    "pydantic",
    "attrs",
    "dataclass",
    "protobuf",
    "arrow",
    "polars",
    "raw_buffer",
    "generic",
]


def encode_json_into_arena(
    value: Any,
    *,
    enc_hook: "Callable[[Any], Any] | None" = None,
    offset: int = 0,
) -> memoryview:
    """Encode value into the thread-local JSON bytearray arena at offset and return a memoryview."""
    buf = _acquire_writable_arena_buf("json_buf", offset)
    if enc_hook is None:
        if (
            type(value) not in NON_PYDANTIC_FAST_TYPES
            and not isinstance(value, (msgspec.Struct, type))
            and (pydantic_ser := get_pydantic_serializer(value)) is not None
        ):
            write_bytes_into(buf, cast("bytes", pydantic_ser.to_json(value)), offset)
            return memoryview(buf)
        enc = THREAD_ENCODER_POOL.default_json_encoder
        if enc is None:
            enc = init_default_json_encoder()
    else:
        enc = get_thread_json_encoder(enc_hook=enc_hook)
    enc.encode_into(value, buf, offset)
    return memoryview(buf)


def encode_msgpack_into_arena(
    value: Any,
    *,
    enc_hook: "Callable[[Any], Any] | None" = None,
    offset: int = 0,
) -> memoryview:
    """Encode value into the thread-local MsgPack bytearray arena at offset and return a memoryview."""
    active_hook = normalize_msgpack_enc_value if enc_hook is None else enc_hook
    buf = _acquire_writable_arena_buf("msgpack_buf", offset)
    enc = get_thread_msgpack_encoder(enc_hook=active_hook)
    enc.encode_into(value, buf, offset)
    return memoryview(buf)


def encode_grpc_frame_into(
    value: Any,
    *,
    format: str = "msgpack",
    compressed: bool = False,
    enc_hook: "Callable[[Any], Any] | None" = None,
    target_buf: bytearray | None = None,
) -> memoryview:
    """Encode value directly at offset 5 of a bytearray and stamp the 5-byte gRPC LPM header in-place."""
    buf = _acquire_writable_grpc_buf(target_buf)

    if isinstance(value, bytes | bytearray | memoryview):
        raw_mv = memoryview(value)
        payload_len = len(raw_mv)
        del buf[GRPC_LPM_HEADER_LEN:]
        buf.extend(raw_mv)
        _LPM_STRUCT.pack_into(buf, 0, int(compressed), payload_len)
        return memoryview(buf)

    serialize_to_str = getattr(value, "SerializeToString", None)
    if callable(serialize_to_str) and ("proto" in format or format == "grpc"):
        proto_bytes = cast("bytes", serialize_to_str())
        del buf[GRPC_LPM_HEADER_LEN:]
        buf.extend(proto_bytes)
        _LPM_STRUCT.pack_into(buf, 0, int(compressed), len(proto_bytes))
        return memoryview(buf)

    if (
        "json" in format
        and type(value) not in NON_PYDANTIC_FAST_TYPES
        and not isinstance(value, (msgspec.Struct, type))
        and (pydantic_ser := get_pydantic_serializer(value)) is not None
    ):
        json_bytes = cast("bytes", pydantic_ser.to_json(value))
        del buf[GRPC_LPM_HEADER_LEN:]
        buf.extend(json_bytes)
        _LPM_STRUCT.pack_into(buf, 0, int(compressed), len(json_bytes))
        return memoryview(buf)

    if "json" in format:
        active_hook = _default_zero_copy_json_enc_hook if enc_hook is None else enc_hook
        enc_json = get_thread_json_encoder(enc_hook=active_hook)
        enc_json.encode_into(value, buf, GRPC_LPM_HEADER_LEN)
    else:
        active_hook = _default_zero_copy_msgpack_enc_hook if enc_hook is None else enc_hook
        enc_mp = get_thread_msgpack_encoder(enc_hook=active_hook)
        enc_mp.encode_into(value, buf, GRPC_LPM_HEADER_LEN)

    payload_len = len(buf) - GRPC_LPM_HEADER_LEN
    _LPM_STRUCT.pack_into(buf, 0, int(compressed), payload_len)
    return memoryview(buf)


def encode_grpc_frame_bytes(
    value: Any,
    *,
    format: str = "msgpack",
    compressed: bool = False,
    enc_hook: "Callable[[Any], Any] | None" = None,
) -> bytes:
    """Encode value as a 5-byte LPM-framed gRPC message and return immutable bytes."""
    if isinstance(value, bytes | bytearray | memoryview):
        return pack_grpc_lpm_frame(value, compressed)
    mv = encode_grpc_frame_into(value, format=format, compressed=compressed, enc_hook=enc_hook)
    return bytes(mv)


def decode_grpc_frame(
    source: Any,
    *,
    target_type: Any = None,
    format: str = "msgpack",
) -> Any:
    """Decode a unary 5-byte LPM-framed gRPC message from a Request, WsgiInput, or buffer in zero copy."""
    decode_fn = getattr(source, "decode_grpc", None)
    if callable(decode_fn):
        return decode_fn(target_type, format)

    mv = memoryview(source.encode("utf-8") if isinstance(source, str) else source)
    if len(mv) >= GRPC_LPM_HEADER_LEN:
        flag, msg_len = _LPM_STRUCT.unpack_from(mv, 0)
        if flag <= 1 and GRPC_LPM_HEADER_LEN + msg_len <= len(mv):
            mv = mv[GRPC_LPM_HEADER_LEN : GRPC_LPM_HEADER_LEN + msg_len]

    plan = TypeCodecRegistry.compile(target_type)
    return plan.decode_buffer(mv, format=format)


def decode_grpc_frames(
    source: Any,
    *,
    target_type: Any = None,
    format: str = "msgpack",
) -> list[Any]:
    """Decode all concatenated 5-byte LPM gRPC frames from a Request, WsgiInput, or buffer in zero copy."""
    decode_frames_fn = getattr(source, "decode_grpc_frames", None)
    if callable(decode_frames_fn):
        return cast("list[Any]", decode_frames_fn(target_type, format))

    mv = memoryview(source.encode("utf-8") if isinstance(source, str) else source)
    if len(mv) == 0:
        return []

    plan = TypeCodecRegistry.compile(target_type)
    items: list[Any] = []
    offset = 0
    while offset + GRPC_LPM_HEADER_LEN <= len(mv):
        flag, msg_len = _LPM_STRUCT.unpack_from(mv, offset)
        if flag > 1 or offset + GRPC_LPM_HEADER_LEN + msg_len > len(mv):
            if offset == 0:
                items.append(plan.decode_buffer(mv, format=format))
            break
        frame_mv = mv[offset + GRPC_LPM_HEADER_LEN : offset + GRPC_LPM_HEADER_LEN + msg_len]
        items.append(plan.decode_buffer(frame_mv, format=format))
        offset += GRPC_LPM_HEADER_LEN + msg_len
    return items


class TypeCodecPlan(msgspec.Struct, frozen=True):
    """Pre-compiled zero-copy decode, encode, and row-hydration plan for a target type."""

    target_type: Any
    kind: TypeAdapterKind
    json_decoder: "Callable[[Any], Any]"
    msgpack_decoder: "Callable[[Any], Any]"
    json_encoder: "Callable[[Any], bytes]"
    msgpack_encoder: "Callable[[Any], bytes]"
    proto_decoder: "Callable[[Any], Any] | None" = None

    def decode_request(self, request: Any, *, format: str = "json") -> Any:
        """Decode a Request or WsgiInput directly from its PEP 3118 SHM buffer without a PyBytes copy."""
        if "grpc" in format:
            decode_grpc_fn = getattr(request, "decode_grpc", None)
            if callable(decode_grpc_fn):
                sub_fmt = "msgpack" if "msgpack" in format else ("proto" if "proto" in format else "json")
                return decode_grpc_fn(self.target_type, sub_fmt)
            raw_view = getattr(request, "body_view", None)
            if raw_view is not None:
                return decode_grpc_frame(raw_view, target_type=self.target_type, format=format)

        if self.kind == "raw_buffer":
            bv = getattr(request, "body_view", None)
            if bv is not None:
                return bv if self.target_type is memoryview else bytes(bv)
            body = getattr(request, "body", b"")
            return memoryview(body or b"") if self.target_type is memoryview else bytes(body or b"")

        if self.kind == "pydantic" and "msgpack" not in format:
            decode_pyd = getattr(request, "decode_pydantic_json", None)
            if callable(decode_pyd):
                return decode_pyd(self.target_type)

        decode_ms = getattr(request, "decode_msgspec", None)
        if callable(decode_ms) and self.kind in ("msgspec", "dataclass", "attrs", "generic"):
            return decode_ms(None if self.target_type is Any else self.target_type, format)

        bv = getattr(request, "body_view", None)
        if bv is not None:
            return self.decode_buffer(bv, format=format)
        raw_body = getattr(request, "body", None)
        if raw_body is None and hasattr(request, "read"):
            raw_body = request.read()
        return self.decode_buffer(raw_body or b"", format=format)

    def decode_buffer(self, buf: Any, *, format: str = "json") -> Any:
        """Decode a memoryview, bytes, or bytearray buffer into target_type."""
        if self.kind == "raw_buffer":
            return memoryview(buf) if self.target_type is memoryview else bytes(buf)
        if ("proto" in format or self.kind == "protobuf") and self.proto_decoder is not None:
            return self.proto_decoder(buf)
        if "msgpack" in format:
            return self.msgpack_decoder(buf)
        return self.json_decoder(buf)

    def encode(self, value: Any, *, format: str = "json") -> bytes:
        """Encode value into JSON, MsgPack, Protobuf, or gRPC LPM bytes."""
        if "grpc" in format:
            return encode_grpc_frame_bytes(value, format=format)
        if "msgpack" in format:
            return self.msgpack_encoder(value)
        return self.json_encoder(value)

    def hydrate_one(self, row: Any, columns: "Sequence[str] | tuple[str, ...] | None" = None) -> Any:
        """Hydrate a single database row or ORM instance into target_type via C-API vectorcall."""
        if self.target_type is None or self.target_type is Any or self.target_type is dict:
            return dict(zip(columns, row, strict=False)) if (columns is not None and not isinstance(row, dict)) else row
        return hydrate_one_vectorcall(self.target_type, row, columns)

    def hydrate_rows(self, rows: Any, columns: "Sequence[str] | tuple[str, ...] | None" = None) -> list[Any]:
        """Hydrate a sequence of database rows or ORM instances into list[target_type] via C-API vectorcall."""
        if self.target_type is None or self.target_type is Any or self.target_type is dict:
            if columns is not None:
                cols = tuple(columns)
                return [r if isinstance(r, dict) else dict(zip(cols, r, strict=False)) for r in rows]
            return list(rows)
        return hydrate_rows_vectorcall(self.target_type, rows, columns)

    def orm_to_struct(
        self,
        orm_obj: Any,
        fields: "Sequence[str] | tuple[str, ...] | None" = None,
        *,
        no_lazy_load: bool = False,
    ) -> Any:
        """Project an ORM model (or iterable of ORM models) into target_type via C-API vectorcall."""
        return orm_to_struct_vectorcall(self.target_type, orm_obj, fields, no_lazy_load=no_lazy_load)


class TypeCodecRegistry:
    """Thread-safe registry compiling and caching TypeCodecPlan instances per Python type."""

    _MAX_CACHE_SIZE: Final[int] = 1024
    _cache: ClassVar[CopyOnWriteBoundedCache[Any, TypeCodecPlan]] = CopyOnWriteBoundedCache(_MAX_CACHE_SIZE)

    @classmethod
    def compile(cls, target_type: Any = Any) -> TypeCodecPlan:
        """Return a cached or newly compiled TypeCodecPlan for target_type."""
        key = Any if target_type is None else target_type
        cached = cls._cache.get(key)
        if cached is not None:
            return cached
        return cls._cache.get_or_compute(key, lambda: cls._build_plan(key))

    @classmethod
    def instantiate(cls, target_cls: type[Any], *args: Any, **kwargs: Any) -> Any:
        """Instantiate target_cls via C-API PyObject_Vectorcall."""
        return instantiate_struct_vectorcall(target_cls, args or None, kwargs or None)

    @classmethod
    def _build_plan(cls, target_type: Any) -> TypeCodecPlan:
        """Inspect target_type and construct a specialized zero-copy TypeCodecPlan."""
        if target_type in (bytes, bytearray, memoryview):
            return TypeCodecPlan(
                target_type=target_type,
                kind="raw_buffer",
                json_decoder=lambda b: memoryview(b) if target_type is memoryview else bytes(b),
                msgpack_decoder=lambda b: memoryview(b) if target_type is memoryview else bytes(b),
                json_encoder=bytes,
                msgpack_encoder=bytes,
            )

        is_cls = inspect.isclass(target_type)
        json_dec: Callable[[Any], Any]
        mp_dec: Callable[[Any], Any]

        if is_msgspec_struct_type(target_type):
            json_dec = msgspec.json.Decoder(target_type).decode
            mp_dec = msgspec.msgpack.Decoder(target_type, dec_hook=normalize_msgpack_dec_value).decode
            return TypeCodecPlan(
                target_type=target_type,
                kind="msgspec",
                json_decoder=json_dec,
                msgpack_decoder=mp_dec,
                json_encoder=_encode_zero_copy_json,
                msgpack_encoder=_encode_zero_copy_msgpack,
            )

        pyd_validator = getattr(target_type, "__pydantic_validator__", None) if is_cls else None
        pyd_serializer = getattr(target_type, "__pydantic_serializer__", None) if is_cls else None
        if pyd_validator is not None and pyd_serializer is not None:
            val_json = pyd_validator.validate_json
            val_python = pyd_validator.validate_python
            to_json = pyd_serializer.to_json
            mp_raw_dec = msgspec.msgpack.decode

            def _pyd_json_dec(buf: Any, _vj: Any = val_json) -> Any:
                if isinstance(buf, bytes | bytearray | str):
                    return _vj(buf)
                return _vj(bytes(buf))

            def _pyd_mp_dec(buf: Any, _vp: Any = val_python, _md: Any = mp_raw_dec) -> Any:
                return _vp(_md(buf))

            def _pyd_mp_enc(v: Any, _ps: Any = pyd_serializer) -> bytes:
                return get_thread_msgpack_encoder(enc_hook=_default_zero_copy_msgpack_enc_hook).encode(
                    _ps.to_python(v, mode="json")
                )

            return TypeCodecPlan(
                target_type=target_type,
                kind="pydantic",
                json_decoder=_pyd_json_dec,
                msgpack_decoder=_pyd_mp_dec,
                json_encoder=to_json,
                msgpack_encoder=_pyd_mp_enc,
            )

        from_str = getattr(target_type, "FromString", None) if is_cls else None
        serialize_to_str_attr = getattr(target_type, "SerializeToString", None) if is_cls else None
        if callable(from_str) and callable(serialize_to_str_attr):

            def _proto_dec(buf: Any, _fs: Any = from_str) -> Any:
                try:
                    return _fs(buf)
                except TypeError:
                    return _fs(bytes(buf))

            return TypeCodecPlan(
                target_type=target_type,
                kind="protobuf",
                json_decoder=_proto_dec,
                msgpack_decoder=_proto_dec,
                json_encoder=lambda v: v.SerializeToString(),
                msgpack_encoder=lambda v: v.SerializeToString(),
                proto_decoder=_proto_dec,
            )

        if is_cls and hasattr(target_type, "__attrs_attrs__"):
            try:
                json_dec = msgspec.json.Decoder(target_type).decode
                mp_dec = msgspec.msgpack.Decoder(target_type, dec_hook=normalize_msgpack_dec_value).decode
            except TypeError:
                raw_j = msgspec.json.decode
                raw_m = msgspec.msgpack.decode

                def _attrs_json_dec(b: Any, _t: Any = target_type) -> Any:
                    return hydrate_one_vectorcall(_t, raw_j(b))

                def _attrs_mp_dec(b: Any, _t: Any = target_type) -> Any:
                    return hydrate_one_vectorcall(_t, raw_m(b))

                json_dec = _attrs_json_dec
                mp_dec = _attrs_mp_dec

            return TypeCodecPlan(
                target_type=target_type,
                kind="attrs",
                json_decoder=json_dec,
                msgpack_decoder=mp_dec,
                json_encoder=_encode_zero_copy_json,
                msgpack_encoder=_encode_zero_copy_msgpack,
            )

        if is_cls and dataclasses.is_dataclass(target_type):
            json_dec = msgspec.json.Decoder(target_type).decode
            mp_dec = msgspec.msgpack.Decoder(target_type, dec_hook=normalize_msgpack_dec_value).decode
            return TypeCodecPlan(
                target_type=target_type,
                kind="dataclass",
                json_decoder=json_dec,
                msgpack_decoder=mp_dec,
                json_encoder=_encode_zero_copy_json,
                msgpack_encoder=_encode_zero_copy_msgpack,
            )

        if target_type is Any:
            return TypeCodecPlan(
                target_type=Any,
                kind="generic",
                json_decoder=msgspec.json.decode,
                msgpack_decoder=msgspec.msgpack.decode,
                json_encoder=_encode_zero_copy_json,
                msgpack_encoder=_encode_zero_copy_msgpack,
            )

        if is_pydantic_schema_type(target_type):
            adapter = get_pydantic_type_adapter(target_type)
            validate_json = adapter.validate_json
            validate_python = adapter.validate_python
            dump_json = adapter.dump_json
            dump_python = adapter.dump_python
            mp_raw_dec = msgspec.msgpack.decode

            def _adapter_json_dec(buf: Any, _vj: Any = validate_json) -> Any:
                if isinstance(buf, bytes | bytearray | str):
                    return _vj(buf)
                return _vj(bytes(buf))

            def _adapter_mp_dec(buf: Any, _vp: Any = validate_python, _md: Any = mp_raw_dec) -> Any:
                return _vp(_md(buf))

            def _adapter_mp_enc(v: Any, _dp: Any = dump_python) -> bytes:
                return get_thread_msgpack_encoder(enc_hook=_default_zero_copy_msgpack_enc_hook).encode(
                    _dp(v, mode="json")
                )

            return TypeCodecPlan(
                target_type=target_type,
                kind="pydantic",
                json_decoder=_adapter_json_dec,
                msgpack_decoder=_adapter_mp_dec,
                json_encoder=dump_json,
                msgpack_encoder=_adapter_mp_enc,
            )

        try:
            json_dec = msgspec.json.Decoder(target_type).decode
            mp_dec = msgspec.msgpack.Decoder(target_type, dec_hook=normalize_msgpack_dec_value).decode
        except TypeError:

            def _generic_json_dec(b: Any, _t: Any = target_type) -> Any:
                return msgspec.convert(msgspec.json.decode(b), type=_t)

            def _generic_mp_dec(b: Any, _t: Any = target_type) -> Any:
                return msgspec.convert(msgspec.msgpack.decode(b), type=_t, dec_hook=normalize_msgpack_dec_value)

            json_dec = _generic_json_dec
            mp_dec = _generic_mp_dec

        return TypeCodecPlan(
            target_type=target_type,
            kind="generic",
            json_decoder=json_dec,
            msgpack_decoder=mp_dec,
            json_encoder=_encode_zero_copy_json,
            msgpack_encoder=_encode_zero_copy_msgpack,
        )


class _ThreadLocalArena(threading.local):
    """Per-worker-thread reusable bytearray buffers for zero-copy response and gRPC LPM encoding."""

    def __init__(self) -> None:
        self.json_buf = bytearray(4096)
        self.msgpack_buf = bytearray(4096)
        self.grpc_buf = bytearray(4096)


_ARENA = _ThreadLocalArena()


def _acquire_writable_arena_buf(
    attr_name: Literal["json_buf", "msgpack_buf", "grpc_buf"],
    offset: int,
) -> bytearray:
    """Return a writable thread-local arena bytearray, rotating in O(1) if a memoryview is held."""
    buf: bytearray = getattr(_ARENA, attr_name)
    probe_floor = max(offset, 0)
    try:
        if len(buf) > probe_floor:
            buf.pop()
        else:
            buf.append(0)
            buf.pop()
    except BufferError:
        buf = bytearray(max(4096, offset))
        setattr(_ARENA, attr_name, buf)
    if offset > 0 and len(buf) < offset:
        buf.extend(b"\x00" * (offset - len(buf)))
    return buf


def _acquire_writable_grpc_buf(target_buf: bytearray | None) -> bytearray:
    """Return a writable bytearray with at least 5 header bytes, rotating the thread-local buffer if locked."""
    if target_buf is not None:
        if len(target_buf) > GRPC_LPM_HEADER_LEN:
            target_buf.pop()
        else:
            target_buf.append(0)
            target_buf.pop()
        if len(target_buf) < GRPC_LPM_HEADER_LEN:
            target_buf.extend(b"\x00" * (GRPC_LPM_HEADER_LEN - len(target_buf)))
        return target_buf
    return _acquire_writable_arena_buf("grpc_buf", GRPC_LPM_HEADER_LEN)


def _encode_zero_copy_json(value: Any) -> bytes:
    """Encode value to JSON bytes using the calling thread's pooled encoder."""
    return get_thread_json_encoder(enc_hook=_default_zero_copy_json_enc_hook).encode(value)


def _encode_zero_copy_msgpack(value: Any) -> bytes:
    """Encode value to MessagePack bytes using the calling thread's pooled encoder."""
    return get_thread_msgpack_encoder(enc_hook=_default_zero_copy_msgpack_enc_hook).encode(value)


_NO_TABLE_ROWS: Final[object] = object()


def _extract_table_rows(val: Any) -> Any:
    """Extract row dicts from Arrow tables or Polars DataFrames, returning ``_NO_TABLE_ROWS`` otherwise."""
    to_pylist = getattr(val, "to_pylist", None)
    if callable(to_pylist):
        return to_pylist()
    to_dicts = getattr(val, "to_dicts", None)
    if callable(to_dicts):
        return to_dicts()
    return _NO_TABLE_ROWS


def _fallback_table_enc_hook(val: Any) -> Any:
    """Fallback encoder hook for Arrow tables and Polars DataFrames."""
    rows = _extract_table_rows(val)
    if rows is not _NO_TABLE_ROWS:
        return rows
    msg = f"Object of type {type(val).__name__} is not serializable"
    raise TypeError(msg)


def _default_zero_copy_json_enc_hook(val: Any) -> Any:
    """Fallback JSON encoder hook emitting ``msgspec.Raw`` for Pydantic v2 values, attrs, and table types."""
    val_type = type(val)
    if (
        val_type not in NON_PYDANTIC_FAST_TYPES
        and not isinstance(val, (msgspec.Struct, type))
        and (pydantic_ser := get_pydantic_serializer(val)) is not None
    ):
        return msgspec.Raw(pydantic_ser.to_json(val))
    if hasattr(val_type, "__get_pydantic_core_schema__") and PYDANTIC_INSTALLED:
        return msgspec.Raw(get_pydantic_type_adapter(val_type).dump_json(val))
    if (attrs_fields := getattr(val_type, "__attrs_attrs__", None)) is not None:
        return {a.name: getattr(val, a.name) for a in attrs_fields}
    return _fallback_table_enc_hook(val)


def _default_zero_copy_msgpack_enc_hook(val: Any) -> Any:
    """Fallback MessagePack encoder hook converting Pydantic v2 values without ``msgspec.Raw``, attrs, and table types."""
    val_type = type(val)
    if (
        val_type not in NON_PYDANTIC_FAST_TYPES
        and not isinstance(val, (msgspec.Struct, type))
        and (pydantic_ser := get_pydantic_serializer(val)) is not None
    ):
        return pydantic_ser.to_python(val, mode="json")
    if hasattr(val_type, "__get_pydantic_core_schema__") and PYDANTIC_INSTALLED:
        return get_pydantic_type_adapter(val_type).dump_python(val, mode="json")
    if (attrs_fields := getattr(val_type, "__attrs_attrs__", None)) is not None:
        return {a.name: getattr(val, a.name) for a in attrs_fields}
    rows = _extract_table_rows(val)
    if rows is not _NO_TABLE_ROWS:
        return rows
    return normalize_msgpack_enc_value(val)
