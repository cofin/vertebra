"""gRPC Length-Prefixed Message framing, gRPC-Web wire helpers, and status percent-encoding."""

import base64
import binascii
import struct
from collections.abc import Sequence

from vertebra.utils.grpc import (
    DEFAULT_MAX_MESSAGE_BYTES,
    GrpcError,
    GrpcStatus,
    LpmDecoder,
    decode_lpm_frames,
    encode_lpm_frame,
    percent_encode_grpc_message,
)

__all__ = (
    "DEFAULT_MAX_MESSAGE_BYTES",
    "LpmDecoder",
    "WebTextDecoder",
    "decode_lpm_frames",
    "encode_lpm_frame",
    "parse_media_type",
    "percent_encode_grpc_message",
    "web_trailers",
)

_MEDIA_PREFIXES: tuple[tuple[str, str, str], ...] = (
    ("application/grpc-web-text", "web-text", "proto"),
    ("application/grpc-web", "web-binary", "proto"),
    ("application/grpc", "native", "auto"),
)
_WEB_TRAILER_HEADER_STRUCT = struct.Struct(">BI")


def parse_media_type(value: str) -> tuple[str, str]:
    """Parse a gRPC or gRPC-Web ``content-type`` header into ``(envelope, codec)``.

    Returns:
        A pair of ``(envelope, codec)`` where ``envelope`` is one of ``"native"``,
        ``"web-text"``, or ``"web-binary"``, and ``codec`` is ``"auto"``, ``"proto"``,
        ``"msgpack"``, ``"json"``, or an unsupported ``+<suffix>`` preserved for rejection.

    Raises:
        GrpcError: With ``UNIMPLEMENTED`` when ``value`` is not a gRPC or gRPC-Web media type.
    """
    media = value.split(";", 1)[0].strip().lower()
    for prefix, envelope, default_codec in _MEDIA_PREFIXES:
        if media == prefix:
            return envelope, default_codec
        if media.startswith(f"{prefix}+"):
            suffix = media[len(prefix) + 1 :]
            if suffix:
                return envelope, suffix
            break
    raise GrpcError(GrpcStatus.UNIMPLEMENTED, f"unsupported gRPC content-type: {media}")


class WebTextDecoder:
    """Streaming Base64 decoder for ``application/grpc-web-text`` supporting concatenated padded groups."""

    __slots__ = ("_remainder",)

    def __init__(self) -> None:
        self._remainder = bytearray()

    def feed(self, data: bytes | bytearray | memoryview) -> bytes:
        """Decode all complete 4-byte Base64 quartets from ``data`` and retain 0..3 trailing bytes."""
        if not data:
            return b""
        chunk = data if isinstance(data, bytes) else bytes(data)
        combined = bytes(self._remainder) + chunk if self._remainder else chunk
        full_len = (len(combined) // 4) * 4
        self._remainder = bytearray(combined[full_len:])
        return b"" if full_len == 0 else _decode_base64_quartets(combined[:full_len])

    def finish(self) -> None:
        """Reject any leftover incomplete Base64 quartet at EOF."""
        if self._remainder:
            raise GrpcError(GrpcStatus.INVALID_ARGUMENT, "incomplete gRPC-Web base64 quartet")


def web_trailers(headers: Sequence[tuple[bytes, bytes]]) -> bytes:
    """Encode trailer headers into one uncompressed gRPC-Web ``0x80`` CRLF trailer frame.

    Raises:
        ValueError: Any header name or value contains CR or LF, or a header name contains ``:``.
    """
    lines: list[bytes] = []
    for raw_name, raw_value in headers:
        if b"\r" in raw_name or b"\n" in raw_name or b":" in raw_name:
            raise ValueError(f"invalid gRPC-Web trailer name: {raw_name!r}")
        if b"\r" in raw_value or b"\n" in raw_value:
            raise ValueError(f"gRPC-Web trailer value must not contain CR or LF: {raw_name!r}")
        lines.append(raw_name.lower() + b": " + raw_value + b"\r\n")
    payload = b"".join(lines)
    return _WEB_TRAILER_HEADER_STRUCT.pack(0x80, len(payload)) + payload


def _decode_base64_quartets(block: bytes) -> bytes:
    """Decode a 4-byte-aligned Base64 buffer including independently padded concatenated groups."""
    try:
        if b"=" not in block:
            return base64.b64decode(block, validate=True)
        out = bytearray()
        start = 0
        total = len(block)
        while start < total:
            eq_pos = block.find(b"=", start)
            end = total if eq_pos == -1 else ((eq_pos // 4) + 1) * 4
            out.extend(base64.b64decode(block[start:end], validate=True))
            start = end
        return bytes(out)
    except (binascii.Error, ValueError) as exc:
        raise GrpcError(GrpcStatus.INVALID_ARGUMENT, "invalid gRPC-Web base64 payload") from exc
