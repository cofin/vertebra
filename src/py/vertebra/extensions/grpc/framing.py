"""gRPC Length-Prefixed Message (LPM) framing and status message percent-encoding."""

from __future__ import annotations

import struct

from vertebra.extensions.grpc.status import GrpcError, GrpcStatus

__all__ = (
    "decode_lpm_frames",
    "encode_lpm_frame",
    "percent_encode_grpc_message",
)


def encode_lpm_frame(payload: bytes, *, compressed: bool = False) -> bytes:
    """Encode a message payload with a 5-byte gRPC Length-Prefixed Message header."""
    header = _LPM_HEADER_STRUCT.pack(1 if compressed else 0, len(payload))
    return header + payload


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
        frames.append(bytes(view[offset : offset + length]))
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
