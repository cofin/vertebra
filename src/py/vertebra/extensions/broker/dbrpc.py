"""Versioned binary DBRPC header codec and immutable msgspec request/response frames."""

import struct
from enum import IntEnum
from typing import Any, Final

import msgspec

from vertebra.utils.serializers import decode_msgpack, encode_msgpack_bytes, encode_msgpack_into

__all__ = (
    "DBRPC_HEADER_SIZE",
    "DBRPC_HEADER_STRUCT",
    "DBRPC_VERSION",
    "DBRPCHeader",
    "DBRPCOp",
    "DBRPCRequest",
    "DBRPCResponse",
    "decode_dbrpc_request",
    "decode_dbrpc_response",
    "encode_dbrpc_request",
    "encode_dbrpc_response",
)

DBRPC_VERSION: Final[int] = 1
DBRPC_HEADER_STRUCT: Final[struct.Struct] = struct.Struct("<HBQIQ")
DBRPC_HEADER_SIZE: Final[int] = DBRPC_HEADER_STRUCT.size


class DBRPCOp(IntEnum):
    """Wire operation discriminants matching the ``vertebra_core::dbrpc`` Rust enum."""

    EXECUTE = 1
    EXECUTE_MANY = 2
    BEGIN = 3
    COMMIT = 4
    ROLLBACK = 5
    SAVEPOINT = 6
    FETCH_CHUNK = 7
    CANCEL = 8
    CLOSE = 9


class DBRPCHeader(msgspec.Struct, frozen=True, gc=False, array_like=True):
    """Fixed 23-byte little-endian DBRPC header matching the ``vertebra_core::dbrpc`` wire layout."""

    version: int
    op: int
    request_id: int
    lease_slot: int
    lease_generation: int

    def encode(self) -> bytes:
        """Encode the header into a 23-byte little-endian buffer."""
        if self.version != DBRPC_VERSION:
            raise ValueError(f"unsupported dbrpc version: {self.version}")
        op_code = DBRPCOp(self.op)
        return DBRPC_HEADER_STRUCT.pack(
            self.version,
            int(op_code),
            self.request_id,
            self.lease_slot,
            self.lease_generation,
        )

    @classmethod
    def decode(cls, data: bytes | bytearray | memoryview) -> "DBRPCHeader":
        """Decode and validate a 23-byte little-endian header prefix."""
        view = memoryview(data)
        if len(view) < DBRPC_HEADER_SIZE:
            raise ValueError(f"truncated dbrpc header: expected {DBRPC_HEADER_SIZE} bytes, got {len(view)}")
        version, raw_op, request_id, lease_slot, lease_generation = DBRPC_HEADER_STRUCT.unpack_from(view, 0)
        if version != DBRPC_VERSION:
            raise ValueError(f"unsupported dbrpc version: {version}")
        op_code = DBRPCOp(raw_op)
        return cls(
            version=version,
            op=int(op_code),
            request_id=request_id,
            lease_slot=lease_slot,
            lease_generation=lease_generation,
        )


class DBRPCRequest(msgspec.Struct, frozen=True, array_like=True):
    """Immutable DBRPC request frame carried across shared-memory rings."""

    version: int
    op: int
    request_id: int
    lease_slot: int
    lease_generation: int
    sql: str | None = None
    params: tuple[Any, ...] | None = None
    savepoint: str | None = None
    chunk_rows: int = 0

    def header(self) -> DBRPCHeader:
        """Construct the binary :class:`DBRPCHeader` corresponding to this request."""
        return DBRPCHeader(
            version=self.version,
            op=self.op,
            request_id=self.request_id,
            lease_slot=self.lease_slot,
            lease_generation=self.lease_generation,
        )


class DBRPCResponse(msgspec.Struct, frozen=True, array_like=True):
    """Immutable DBRPC response frame carried across shared-memory rings."""

    request_id: int
    status: int
    rowcount: int = -1
    columns: tuple[str, ...] | None = None
    rows: tuple[tuple[Any, ...], ...] | None = None
    arrow_shm: str | None = None
    lastrowid: int | None = None
    error_class: str | None = None
    error_message: str | None = None


def encode_dbrpc_request(request: DBRPCRequest) -> bytes:
    """Serialize a :class:`DBRPCRequest` prefixed by its 23-byte binary header."""
    if request.version != DBRPC_VERSION:
        raise ValueError(f"unsupported dbrpc version: {request.version}")
    op_code = DBRPCOp(request.op)
    buf = bytearray(DBRPC_HEADER_SIZE)
    DBRPC_HEADER_STRUCT.pack_into(
        buf,
        0,
        request.version,
        int(op_code),
        request.request_id,
        request.lease_slot,
        request.lease_generation,
    )
    encode_msgpack_into(request, buf, DBRPC_HEADER_SIZE)
    return bytes(buf)


def decode_dbrpc_request(frame: bytes | bytearray | memoryview) -> tuple[DBRPCHeader, DBRPCRequest]:
    """Decode and validate a binary DBRPC request frame into ``(header, request)``."""
    view = memoryview(frame)
    hdr = DBRPCHeader.decode(view[:DBRPC_HEADER_SIZE])
    req = decode_msgpack(view[DBRPC_HEADER_SIZE:], type=DBRPCRequest)
    if (
        req.version != hdr.version
        or req.op != hdr.op
        or req.request_id != hdr.request_id
        or req.lease_slot != hdr.lease_slot
        or req.lease_generation != hdr.lease_generation
    ):
        raise ValueError("dbrpc header metadata does not match body payload")
    return hdr, req


def encode_dbrpc_response(response: DBRPCResponse) -> bytes:
    """Serialize a :class:`DBRPCResponse` payload."""
    return encode_msgpack_bytes(response)


def decode_dbrpc_response(frame: bytes | bytearray | memoryview) -> DBRPCResponse:
    """Deserialize a :class:`DBRPCResponse` payload."""
    return decode_msgpack(frame, type=DBRPCResponse)
