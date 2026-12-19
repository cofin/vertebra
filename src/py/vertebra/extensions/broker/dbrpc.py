"""Versioned binary DBRPC v2 header codec, immutable msgspec frames, and typed error decoding."""

import struct
from enum import IntEnum
from typing import Any, Final, NoReturn

import msgspec

from vertebra._vertebra import (
    ConnectionFailure,
    DatabaseError,
    DataError,
    IntegrityError,
    InterfaceError,
    InternalError,
    NotFoundError,
    NotSupportedError,
    OperationalError,
    PoolExhaustedError,
    ProgrammingError,
    QueryCancelledError,
    SerializationFailure,
)
from vertebra.utils.serializers import decode_msgpack, encode_msgpack_bytes, encode_msgpack_into

__all__ = (
    "DBRPC_HEADER_SIZE",
    "DBRPC_HEADER_STRUCT",
    "DBRPC_VERSION",
    "DBRPCHeader",
    "DBRPCOp",
    "DBRPCRequest",
    "DBRPCResponse",
    "checked_response",
    "decode_dbrpc_request",
    "decode_dbrpc_response",
    "encode_dbrpc_request",
    "encode_dbrpc_response",
)

DBRPC_VERSION: Final[int] = 2
DBRPC_HEADER_STRUCT: Final[struct.Struct] = struct.Struct("<HBQIQ")
DBRPC_HEADER_SIZE: Final[int] = DBRPC_HEADER_STRUCT.size

_REQUEST_FIXARRAY_PREFIX: Final[int] = 0x9A
_RESPONSE_FIXARRAY_PREFIX: Final[int] = 0x9C
_SQLSTATE_LENGTH: Final[int] = 5

_DBRPC_ERROR_CLASSES: Final[dict[str, type[DatabaseError]]] = {
    "DatabaseError": DatabaseError,
    "InterfaceError": InterfaceError,
    "DataError": DataError,
    "NotFoundError": NotFoundError,
    "OperationalError": OperationalError,
    "ConnectionFailure": ConnectionFailure,
    "PoolExhaustedError": PoolExhaustedError,
    "QueryCancelledError": QueryCancelledError,
    "SerializationFailure": SerializationFailure,
    "IntegrityError": IntegrityError,
    "InternalError": InternalError,
    "ProgrammingError": ProgrammingError,
    "NotSupportedError": NotSupportedError,
}


def _validate_sqlstate(sqlstate: str | None) -> None:
    if sqlstate is None:
        return
    if len(sqlstate) != _SQLSTATE_LENGTH or not all(("A" <= ch <= "Z") or ("0" <= ch <= "9") for ch in sqlstate):
        raise ValueError(f"malformed dbrpc sqlstate: {sqlstate!r}")


def _sanitize_error_message(message: str | None, fallback: str) -> str:
    if not message:
        return fallback
    cleaned = "".join(" " if ch in "\r\n\t" else ch for ch in message if ch >= " " or ch in "\r\n\t").strip()
    return cleaned or fallback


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
    RELEASE_SAVEPOINT = 10
    ROLLBACK_TO_SAVEPOINT = 11


class DBRPCHeader(msgspec.Struct, frozen=True, gc=False, array_like=True):
    """Fixed 23-byte little-endian DBRPC v2 header matching the ``vertebra_core::dbrpc`` wire layout."""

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
    """Immutable DBRPC v2 request frame carried across shared-memory rings."""

    version: int
    op: int
    request_id: int
    lease_slot: int
    lease_generation: int
    sql: str | None = None
    params: tuple[Any, ...] | None = None
    savepoint: str | None = None
    chunk_rows: int = 0
    named_params: dict[str, Any] | None = None

    def __post_init__(self) -> None:
        """Reject requests that provide both positional and named parameter containers."""
        if self.params is not None and self.named_params is not None:
            raise ValueError("dbrpc request cannot set both params and named_params")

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
    """Immutable DBRPC v2 response frame carried across shared-memory rings."""

    request_id: int
    status: int
    rowcount: int = -1
    columns: tuple[str, ...] | None = None
    rows: tuple[tuple[Any, ...], ...] | None = None
    arrow_shm: str | None = None
    lastrowid: int | None = None
    error_class: str | None = None
    error_message: str | None = None
    version: int = DBRPC_VERSION
    has_more: bool = False
    sqlstate: str | None = None


def encode_dbrpc_request(request: DBRPCRequest) -> bytes:
    """Serialize a :class:`DBRPCRequest` prefixed by its 23-byte binary header."""
    if request.version != DBRPC_VERSION:
        raise ValueError(f"unsupported dbrpc version: {request.version}")
    if request.params is not None and request.named_params is not None:
        raise ValueError("dbrpc request cannot set both params and named_params")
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
    """Decode and validate a binary DBRPC v2 request frame into ``(header, request)``."""
    view = memoryview(frame)
    hdr = DBRPCHeader.decode(view[:DBRPC_HEADER_SIZE])
    body = view[DBRPC_HEADER_SIZE:]
    if len(body) == 0 or body[0] != _REQUEST_FIXARRAY_PREFIX:
        raise ValueError("dbrpc request payload must be a 10-element msgpack array")
    req = decode_msgpack(body, type=DBRPCRequest)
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
    if response.version != DBRPC_VERSION:
        raise ValueError(f"unsupported dbrpc response version: {response.version}")
    _validate_sqlstate(response.sqlstate)
    return encode_msgpack_bytes(response)


def decode_dbrpc_response(
    frame: bytes | bytearray | memoryview,
    *,
    expected_request_id: int | None = None,
) -> DBRPCResponse:
    """Deserialize and validate a 12-element DBRPC v2 :class:`DBRPCResponse` payload."""
    view = memoryview(frame)
    if len(view) == 0 or view[0] != _RESPONSE_FIXARRAY_PREFIX:
        raise ValueError("dbrpc response payload must be a 12-element msgpack array")
    resp = decode_msgpack(view, type=DBRPCResponse)
    if resp.version != DBRPC_VERSION:
        raise ValueError(f"unsupported dbrpc response version: {resp.version}")
    if expected_request_id is not None and resp.request_id != expected_request_id:
        raise ValueError(f"dbrpc response request_id mismatch: expected {expected_request_id}, got {resp.request_id}")
    _validate_sqlstate(resp.sqlstate)
    return resp


def _raise_dbrpc_response_error(resp: DBRPCResponse) -> NoReturn:
    err_cls = _DBRPC_ERROR_CLASSES.get(resp.error_class or "", DatabaseError)
    fallback = resp.error_class or f"DBRPC failed with status {resp.status}"
    message = _sanitize_error_message(resp.error_message, fallback)
    exc = err_cls(message)
    exc.sqlstate = resp.sqlstate
    raise exc


def checked_response(frame: bytes | bytearray | memoryview, request_id: int) -> DBRPCResponse:
    """Decode, correlate, and raise typed :class:`DatabaseError` subclasses for DBRPC replies."""
    try:
        resp = decode_dbrpc_response(frame, expected_request_id=request_id)
    except (msgspec.MsgspecError, ValueError, TypeError) as exc:
        raise DataError(f"Malformed DBRPC response frame: {exc}") from exc
    if resp.status != 0:
        _raise_dbrpc_response_error(resp)
    return resp
