"""Self-contained HttpArena gRPC protobuf entry serving benchmark.BenchmarkService/GetSum."""

from typing import Final, Self

import msgspec

from vertebra.extensions.grpc import GrpcPlugin, GrpcServiceRegistry, grpc_method
from vertebra.framework.app import Vertebra

__all__ = (
    "GRPC_PACKAGE",
    "GRPC_SERVICE",
    "SumReply",
    "SumRequest",
    "app",
    "create_app",
    "create_registry",
    "decode_sum_reply",
    "decode_sum_request",
    "encode_sum_reply",
    "encode_sum_request",
    "grpc_registry",
    "registry",
)

GRPC_PACKAGE: Final[str] = "benchmark"
GRPC_SERVICE: Final[str] = "BenchmarkService"
_UINT32_MASK: Final[int] = 0xFFFFFFFF
_INT32_SIGN_BIT: Final[int] = 0x80000000
_UINT32_MOD: Final[int] = 0x100000000
_UINT64_MASK: Final[int] = 0xFFFFFFFFFFFFFFFF


def _wrap_int32(value: int) -> int:
    """Wrap an arbitrary Python integer into signed 32-bit two's-complement range."""
    u32 = value & _UINT32_MASK
    return u32 - _UINT32_MOD if (u32 & _INT32_SIGN_BIT) else u32


def _encode_varint(value: int) -> bytes:
    """Encode a non-negative integer as an unsigned protobuf base-128 varint."""
    out = bytearray()
    remaining = value
    while remaining >= 0x80:
        out.append((remaining & 0x7F) | 0x80)
        remaining >>= 7
    out.append(remaining)
    return bytes(out)


def _decode_varint(data: bytes, offset: int) -> tuple[int, int]:
    """Decode an unsigned protobuf base-128 varint starting at ``offset``."""
    result = 0
    shift = 0
    length = len(data)
    while offset < length:
        byte = data[offset]
        offset += 1
        result |= (byte & 0x7F) << shift
        if (byte & 0x80) == 0:
            return result, offset
        shift += 7
        if shift > 63:
            msg = "protobuf varint exceeds 64 bits"
            raise ValueError(msg)
    msg = "truncated protobuf varint"
    raise ValueError(msg)


def _encode_int32_field(field_number: int, value: int) -> bytes:
    """Encode a proto3 ``int32`` field using 64-bit two's-complement varint rules."""
    wrapped = _wrap_int32(value)
    if wrapped == 0:
        return b""
    tag = (field_number << 3) | 0
    return _encode_varint(tag) + _encode_varint(wrapped & _UINT64_MASK)


def _skip_field(data: bytes, offset: int, wire_type: int) -> int:
    """Advance ``offset`` past an unknown protobuf field with ``wire_type``."""
    if wire_type == 0:
        _, next_offset = _decode_varint(data, offset)
        return next_offset
    if wire_type == 1:
        if offset + 8 > len(data):
            msg = "truncated 64-bit protobuf field"
            raise ValueError(msg)
        return offset + 8
    if wire_type == 2:
        length, next_offset = _decode_varint(data, offset)
        if next_offset + length > len(data):
            msg = "truncated length-delimited protobuf field"
            raise ValueError(msg)
        return next_offset + length
    if wire_type == 5:
        if offset + 4 > len(data):
            msg = "truncated 32-bit protobuf field"
            raise ValueError(msg)
        return offset + 4
    msg = f"unsupported protobuf wire type: {wire_type}"
    raise ValueError(msg)


class SumRequest(msgspec.Struct, frozen=True, gc=False):
    """Protobuf ``benchmark.SumRequest`` carrying ``int32 a = 1`` and ``int32 b = 2``."""

    a: int = 0
    b: int = 0

    def SerializeToString(self) -> bytes:
        """Encode this request in protobuf binary wire format."""
        return encode_sum_request(self)

    @classmethod
    def FromString(cls, data: bytes) -> Self:
        """Decode a ``SumRequest`` from protobuf binary wire bytes."""
        decoded = decode_sum_request(data)
        return cls(a=decoded.a, b=decoded.b)


class SumReply(msgspec.Struct, frozen=True, gc=False):
    """Protobuf ``benchmark.SumReply`` carrying ``int32 result = 1``."""

    result: int = 0

    def SerializeToString(self) -> bytes:
        """Encode this reply in protobuf binary wire format."""
        return encode_sum_reply(self)

    @classmethod
    def FromString(cls, data: bytes) -> Self:
        """Decode a ``SumReply`` from protobuf binary wire bytes."""
        decoded = decode_sum_reply(data)
        return cls(result=decoded.result)


def encode_sum_request(req: SumRequest) -> bytes:
    """Serialize ``SumRequest`` to protobuf wire bytes."""
    return _encode_int32_field(1, req.a) + _encode_int32_field(2, req.b)


def decode_sum_request(data: bytes) -> SumRequest:
    """Deserialize ``SumRequest`` from protobuf wire bytes."""
    a = 0
    b = 0
    offset = 0
    length = len(data)
    while offset < length:
        tag, offset = _decode_varint(data, offset)
        field_number = tag >> 3
        wire_type = tag & 0x07
        if field_number == 1 and wire_type == 0:
            raw, offset = _decode_varint(data, offset)
            a = _wrap_int32(raw)
        elif field_number == 2 and wire_type == 0:
            raw, offset = _decode_varint(data, offset)
            b = _wrap_int32(raw)
        elif field_number in {1, 2}:
            msg = f"unexpected wire type {wire_type} for SumRequest field {field_number}"
            raise ValueError(msg)
        else:
            offset = _skip_field(data, offset, wire_type)
    return SumRequest(a=a, b=b)


def encode_sum_reply(reply: SumReply) -> bytes:
    """Serialize ``SumReply`` to protobuf wire bytes."""
    return _encode_int32_field(1, reply.result)


def decode_sum_reply(data: bytes) -> SumReply:
    """Deserialize ``SumReply`` from protobuf wire bytes."""
    result = 0
    offset = 0
    length = len(data)
    while offset < length:
        tag, offset = _decode_varint(data, offset)
        field_number = tag >> 3
        wire_type = tag & 0x07
        if field_number == 1 and wire_type == 0:
            raw, offset = _decode_varint(data, offset)
            result = _wrap_int32(raw)
        elif field_number == 1:
            msg = f"unexpected wire type {wire_type} for SumReply field 1"
            raise ValueError(msg)
        else:
            offset = _skip_field(data, offset, wire_type)
    return SumReply(result=result)


def create_registry() -> GrpcServiceRegistry:
    """Create the ``GrpcServiceRegistry`` serving ``/benchmark.BenchmarkService/GetSum``."""
    svc_registry = GrpcServiceRegistry()

    @grpc_method(service=GRPC_SERVICE, package=GRPC_PACKAGE, name="GetSum")
    async def get_sum(req: SumRequest) -> SumReply:
        """Add ``a`` and ``b`` wrapping overflow to signed 32-bit integer range."""
        return SumReply(result=_wrap_int32(req.a + req.b))

    svc_registry.register(get_sum)
    return svc_registry


def create_app(svc_registry: GrpcServiceRegistry | None = None) -> Vertebra:
    """Create the ``Vertebra`` app mounting the gRPC protobuf service at ``/``."""
    resolved = create_registry() if svc_registry is None else svc_registry
    return Vertebra(plugins=[GrpcPlugin(resolved, mount_prefix="/")])


grpc_registry: GrpcServiceRegistry = create_registry()
registry: GrpcServiceRegistry = grpc_registry
app: Vertebra = create_app(grpc_registry)
