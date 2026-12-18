"""Pure gRPC status codes, exceptions, LPM framing, and status message percent-encoding."""

import enum
import gzip
import io
import struct
import zlib

__all__ = (
    "GrpcError",
    "GrpcStatus",
    "decode_lpm_frames",
    "encode_lpm_frame",
    "percent_encode_grpc_message",
)


class GrpcStatus(enum.IntEnum):
    """Canonical gRPC status codes (0..16) per the gRPC over HTTP/2 specification."""

    OK = 0
    CANCELLED = 1
    UNKNOWN = 2
    INVALID_ARGUMENT = 3
    DEADLINE_EXCEEDED = 4
    NOT_FOUND = 5
    ALREADY_EXISTS = 6
    PERMISSION_DENIED = 7
    RESOURCE_EXHAUSTED = 8
    FAILED_PRECONDITION = 9
    ABORTED = 10
    OUT_OF_RANGE = 11
    UNIMPLEMENTED = 12
    INTERNAL = 13
    UNAVAILABLE = 14
    DATA_LOSS = 15
    UNAUTHENTICATED = 16


class GrpcError(Exception):
    """Exception raised by gRPC handlers to abort an RPC with a specific GrpcStatus and message."""

    def __init__(self, status: GrpcStatus, details: str = "", *, status_details: bytes | None = None) -> None:
        """Record the status, its message, and an optional serialized ``google.rpc.Status``.

        Args:
            status: Status code sent in ``grpc-status``.
            details: Message sent in ``grpc-message``; defaults to the status name.
            status_details: Serialized ``google.rpc.Status`` sent in ``grpc-status-details-bin``.
        """
        super().__init__(details or status.name)
        self.status = status
        self.details = details or status.name
        self.status_details = status_details


def _decompress_gzip_frame(payload: bytes, max_message_bytes: int | None) -> bytes:
    """Decompress a gzip-encoded gRPC LPM payload while enforcing an optional byte limit."""
    if not payload:
        raise GrpcError(GrpcStatus.INTERNAL, "corrupt compressed gRPC frame")
    try:
        if max_message_bytes is None:
            return gzip.decompress(payload)
        with gzip.GzipFile(fileobj=io.BytesIO(payload)) as gz:
            decompressed = gz.read(max_message_bytes + 1)
    except (OSError, EOFError, zlib.error) as exc:
        raise GrpcError(GrpcStatus.INTERNAL, "corrupt compressed gRPC frame") from exc
    if len(decompressed) > max_message_bytes:
        raise GrpcError(
            GrpcStatus.RESOURCE_EXHAUSTED,
            f"gRPC decompressed frame length exceeds max_message_bytes {max_message_bytes}",
        )
    return decompressed


def encode_lpm_frame(payload: bytes, *, compressed: bool = False) -> bytes:
    """Encode a message payload with a 5-byte gRPC Length-Prefixed Message header."""
    wire_payload = gzip.compress(payload) if compressed else payload
    header = _LPM_HEADER_STRUCT.pack(1 if compressed else 0, len(wire_payload))
    return header + wire_payload


def decode_lpm_frames(
    data: bytes | bytearray | memoryview,
    *,
    max_message_bytes: int | None = None,
) -> list[bytes]:
    """Decode one or more complete 5-byte gRPC Length-Prefixed Message frames from a byte buffer."""
    view = memoryview(data)
    offset = 0
    total = len(view)
    frames: list[bytes] = []
    while offset + 5 <= total:
        compressed, length = _LPM_HEADER_STRUCT.unpack_from(view, offset)
        if compressed not in (0, 1):
            raise GrpcError(GrpcStatus.INTERNAL, f"invalid gRPC LPM compression flag: {compressed}")
        if max_message_bytes is not None and length > max_message_bytes:
            raise GrpcError(
                GrpcStatus.RESOURCE_EXHAUSTED,
                f"gRPC frame length {length} exceeds max_message_bytes {max_message_bytes}",
            )
        offset += 5
        if offset + length > total:
            raise GrpcError(GrpcStatus.INTERNAL, "truncated gRPC LPM frame")
        payload = bytes(view[offset : offset + length])
        if compressed == 1:
            payload = _decompress_gzip_frame(payload, max_message_bytes)
        frames.append(payload)
        offset += length
    if offset < total:
        raise GrpcError(GrpcStatus.INTERNAL, "incomplete gRPC LPM header")
    return frames


def percent_encode_grpc_message(message: str) -> bytes:
    """Percent-encode a gRPC status detail string per RFC 3986 for the grpc-message trailer."""
    out = bytearray()
    for byte in message.encode("utf-8"):
        if 0x20 < byte <= 0x7E and byte != 0x25:
            out.append(byte)
        else:
            out.extend(f"%{byte:02X}".encode("ascii"))
    return bytes(out)


_LPM_HEADER_STRUCT = struct.Struct(">BI")
_DEFAULT_MAX_MESSAGE_BYTES = 4 * 1024 * 1024
