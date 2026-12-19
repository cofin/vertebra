"""Pure gRPC status codes, exceptions, LPM framing, metadata helpers, and timeout parsing."""

import base64
import binascii
import collections
import enum
import gzip
import io
import re
import struct
import zlib
from collections.abc import Iterable

__all__ = (
    "DEFAULT_MAX_MESSAGE_BYTES",
    "SUPPORTED_GRPC_ENCODINGS",
    "GrpcError",
    "GrpcStatus",
    "LpmDecoder",
    "decode_lpm_frames",
    "encode_grpc_metadata_pair",
    "encode_lpm_frame",
    "extract_grpc_encodings",
    "parse_grpc_metadata",
    "parse_grpc_timeout",
    "percent_encode_grpc_message",
    "validate_outbound_metadata",
)

DEFAULT_MAX_MESSAGE_BYTES: int = 4 * 1024 * 1024
SUPPORTED_GRPC_ENCODINGS: tuple[str, ...] = ("identity", "gzip")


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


class LpmDecoder:
    """Incremental 5-byte gRPC Length-Prefixed Message decoder with optional byte limits."""

    __slots__ = (
        "_expected_compressed",
        "_expected_length",
        "_head_offset",
        "_header_buf",
        "_inbound_encoding",
        "_max_message_bytes",
        "_payload_chunks",
        "_payload_len",
        "_pending",
    )

    def __init__(
        self,
        *,
        max_message_bytes: int | None = DEFAULT_MAX_MESSAGE_BYTES,
        inbound_encoding: str | None = None,
    ) -> None:
        """Initialize an incremental LPM decoder.

        Args:
            max_message_bytes: Maximum allowed frame size in bytes before and after
                decompression, or ``None`` to disable size enforcement.
            inbound_encoding: Negotiated ``grpc-encoding`` value when enforcing that
                compressed frames require ``"gzip"``, or ``None`` to allow gzip frames
                without header negotiation checks.

        Raises:
            ValueError: ``max_message_bytes`` is not ``None`` and is nonpositive.
        """
        if max_message_bytes is not None and (isinstance(max_message_bytes, bool) or max_message_bytes <= 0):
            msg = "max_message_bytes must be a positive integer or None"
            raise ValueError(msg)
        self._max_message_bytes = None if max_message_bytes is None else int(max_message_bytes)
        self._inbound_encoding = inbound_encoding
        self._pending: collections.deque[bytes] = collections.deque()
        self._head_offset = 0
        self._header_buf = bytearray()
        self._expected_compressed: int | None = None
        self._expected_length: int | None = None
        self._payload_chunks: list[bytes] = []
        self._payload_len = 0

    def push(self, data: bytes | bytearray | memoryview) -> None:
        """Buffer raw wire bytes for incremental frame extraction."""
        if not data:
            return
        self._pending.append(data if isinstance(data, bytes) else bytes(data))

    def pop_frame(self) -> bytes | None:
        """Decode and return the next complete frame payload, or ``None`` if incomplete."""
        expected_length = self._expected_length
        if expected_length is None:
            while len(self._header_buf) < 5 and self._pending:
                self._header_buf.extend(self._consume_pending(5 - len(self._header_buf)))
            if len(self._header_buf) < 5:
                return None
            compressed, length = _LPM_HEADER_STRUCT.unpack_from(self._header_buf, 0)
            if compressed not in (0, 1):
                raise GrpcError(GrpcStatus.INTERNAL, f"invalid gRPC LPM compression flag: {compressed}")
            if compressed == 1 and self._inbound_encoding is not None and self._inbound_encoding != "gzip":
                raise GrpcError(
                    GrpcStatus.UNIMPLEMENTED,
                    f"compressed frame received with grpc-encoding: {self._inbound_encoding}",
                )
            if self._max_message_bytes is not None and length > self._max_message_bytes:
                raise GrpcError(
                    GrpcStatus.RESOURCE_EXHAUSTED,
                    f"gRPC frame length {length} exceeds max_message_bytes {self._max_message_bytes}",
                )
            self._header_buf.clear()
            if length == 0:
                if compressed == 1:
                    return _decompress_gzip_frame(b"", self._max_message_bytes)
                return b""
            self._expected_compressed = compressed
            self._expected_length = length
            expected_length = length
            self._payload_chunks = []
            self._payload_len = 0

        remaining = expected_length - self._payload_len
        while remaining > 0 and self._pending:
            piece = self._consume_pending(remaining)
            self._payload_chunks.append(piece)
            self._payload_len += len(piece)
            remaining -= len(piece)
        if remaining > 0:
            return None

        payload = self._payload_chunks[0] if len(self._payload_chunks) == 1 else b"".join(self._payload_chunks)
        compressed_flag = self._expected_compressed
        self._expected_compressed = None
        self._expected_length = None
        self._payload_chunks = []
        self._payload_len = 0
        if compressed_flag == 1:
            return _decompress_gzip_frame(payload, self._max_message_bytes)
        return payload

    def feed(self, data: bytes | bytearray | memoryview) -> list[bytes]:
        """Feed bytes into the decoder and return all newly completed frame payloads."""
        self.push(data)
        frames: list[bytes] = []
        while (frame := self.pop_frame()) is not None:
            frames.append(frame)
        return frames

    def finish(self) -> None:
        """Verify that no trailing partial header or truncated frame remains buffered."""
        if self._expected_length is not None:
            raise GrpcError(GrpcStatus.INTERNAL, "truncated gRPC LPM frame")
        if self._header_buf or self._pending:
            raise GrpcError(GrpcStatus.INTERNAL, "incomplete gRPC LPM header")

    def _consume_pending(self, max_bytes: int) -> bytes:
        """Consume up to ``max_bytes`` from the front pending chunk without extra copies."""
        chunk = self._pending[0]
        avail = len(chunk) - self._head_offset
        take = min(avail, max_bytes)
        start = self._head_offset
        end = start + take
        if end == len(chunk):
            self._pending.popleft()
            self._head_offset = 0
            return chunk if start == 0 else chunk[start:]
        self._head_offset = end
        return chunk[start:end]


def encode_lpm_frame(payload: bytes, *, compressed: bool = False) -> bytes:
    """Encode a message payload with a 5-byte gRPC Length-Prefixed Message header."""
    wire_payload = gzip.compress(payload) if compressed else payload
    header = _LPM_HEADER_STRUCT.pack(1 if compressed else 0, len(wire_payload))
    return header + wire_payload


def decode_lpm_frames(
    data: bytes | bytearray | memoryview,
    *,
    max_message_bytes: int | None = DEFAULT_MAX_MESSAGE_BYTES,
) -> list[bytes]:
    """Decode one or more complete 5-byte gRPC Length-Prefixed Message frames from a byte buffer."""
    decoder = LpmDecoder(max_message_bytes=max_message_bytes)
    frames = decoder.feed(data)
    decoder.finish()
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


def parse_grpc_timeout(value: str) -> float:
    """Parse a ``grpc-timeout`` header value into seconds.

    Raises:
        GrpcError: With ``INVALID_ARGUMENT`` when ``value`` is not ``<1-8 digits><H|M|S|m|u|n>``.
    """
    if len(value) < 2 or len(value) > 9:
        raise GrpcError(GrpcStatus.INVALID_ARGUMENT, "invalid grpc-timeout")
    digits = value[:-1]
    unit_scale = _GRPC_TIMEOUT_UNITS.get(value[-1])
    if unit_scale is None or not digits.isascii() or not digits.isdigit():
        raise GrpcError(GrpcStatus.INVALID_ARGUMENT, "invalid grpc-timeout")
    return int(digits) * unit_scale


def extract_grpc_encodings(headers: Iterable[tuple[bytes | str, bytes | str]]) -> tuple[str, set[str]]:
    """Extract normalized inbound ``grpc-encoding`` and client ``grpc-accept-encoding`` tokens."""
    inbound_encoding = "identity"
    accept_encodings: set[str] = set()
    for raw_name, raw_value in headers:
        lowered = (raw_name.decode("latin-1") if isinstance(raw_name, bytes) else raw_name).lower()
        if lowered == "grpc-encoding":
            text = raw_value.decode("latin-1") if isinstance(raw_value, bytes) else raw_value
            inbound_encoding = text.strip().lower()
        elif lowered == "grpc-accept-encoding":
            text = raw_value.decode("latin-1") if isinstance(raw_value, bytes) else raw_value
            for token in text.split(","):
                cleaned = token.strip().lower()
                if cleaned:
                    accept_encodings.add(cleaned)
    return inbound_encoding, accept_encodings


def parse_grpc_metadata(
    headers: Iterable[tuple[bytes | str, bytes | str]],
) -> tuple[dict[str, str], tuple[tuple[str, str | bytes], ...], float | None]:
    """Parse inbound headers into last-text dict, ordered metadata items, and optional timeout.

    Comma-separated padded or unpadded base64 values on ``-bin`` headers are decoded into
    separate ``bytes`` entries in arrival order.

    Raises:
        GrpcError: With ``INVALID_ARGUMENT`` on malformed binary base64 or ``grpc-timeout``.
    """
    metadata: dict[str, str] = {}
    items: list[tuple[str, str | bytes]] = []
    timeout_seconds: float | None = None
    for raw_k, raw_v in headers:
        key = (raw_k.decode("latin-1") if isinstance(raw_k, bytes) else raw_k).lower()
        if key.endswith("-bin"):
            raw_bytes = raw_v if isinstance(raw_v, bytes) else raw_v.encode("latin-1")
            items.extend((key, decoded_bytes) for decoded_bytes in _decode_binary_metadata_value(raw_bytes))
            continue
        text_val = raw_v.decode("latin-1") if isinstance(raw_v, bytes) else raw_v
        items.append((key, text_val))
        metadata[key] = text_val
        if key == "grpc-timeout":
            timeout_seconds = parse_grpc_timeout(text_val)
    return metadata, tuple(items), timeout_seconds


def validate_outbound_metadata(name: object, value: object) -> tuple[str, str | bytes]:
    """Validate and normalize an outbound gRPC initial or trailing metadata pair.

    Raises:
        TypeError: ``name`` is not ``str`` or ``value`` is neither ``str`` nor ``bytes``.
        ValueError: ``name`` is reserved, pseudo, framing, content, or invalid, or ``value``
            violates ``-bin`` binary or printable-ASCII text rules.
    """
    if not isinstance(name, str):
        msg = f"gRPC metadata name must be str, got {type(name).__name__}"
        raise TypeError(msg)
    if not isinstance(value, str | bytes):
        msg = f"gRPC metadata value must be str or bytes, got {type(value).__name__}"
        raise TypeError(msg)
    key = name.lower()
    if not key:
        msg = "gRPC metadata name must not be empty"
        raise ValueError(msg)
    if key.startswith(":"):
        msg = f"pseudo-header metadata name is forbidden: {name!r}"
        raise ValueError(msg)
    if key.startswith("grpc-"):
        msg = f"reserved grpc- metadata name is forbidden: {name!r}"
        raise ValueError(msg)
    if key.startswith("content-") or key in _FORBIDDEN_METADATA_HEADERS:
        msg = f"reserved HTTP metadata name is forbidden: {name!r}"
        raise ValueError(msg)
    if not _METADATA_KEY_RE.fullmatch(key):
        msg = f"invalid gRPC metadata name: {name!r}"
        raise ValueError(msg)
    if key.endswith("-bin"):
        if not isinstance(value, bytes):
            msg = f"binary metadata {name!r} requires bytes"
            raise ValueError(msg)
        return key, value
    if not isinstance(value, str):
        msg = f"text metadata {name!r} requires printable ASCII str"
        raise ValueError(msg)
    if not all(0x20 <= ord(ch) <= 0x7E for ch in value):
        msg = f"text metadata {name!r} value must contain only printable ASCII characters"
        raise ValueError(msg)
    return key, value


def encode_grpc_metadata_pair(name: str, value: str | bytes) -> tuple[bytes, bytes]:
    """Encode one validated outbound metadata pair to wire header bytes once."""
    key_bytes = name.encode("ascii")
    if isinstance(value, bytes):
        return key_bytes, base64.b64encode(value).rstrip(b"=")
    return key_bytes, value.encode("ascii")


def _decode_binary_metadata_value(raw_value: bytes) -> list[bytes]:
    """Decode one or more comma-separated padded or unpadded base64 ``-bin`` values."""
    try:
        text = raw_value.decode("ascii")
    except UnicodeDecodeError as exc:
        raise GrpcError(GrpcStatus.INVALID_ARGUMENT, "invalid binary metadata encoding") from exc
    if not text.strip():
        return [b""]
    decoded_items: list[bytes] = []
    for part in text.split(","):
        token = part.strip()
        if not token:
            raise GrpcError(GrpcStatus.INVALID_ARGUMENT, "invalid empty binary metadata segment")
        if "=" in token:
            if len(token) % 4 != 0:
                raise GrpcError(GrpcStatus.INVALID_ARGUMENT, "invalid binary metadata padding")
            padded = token
        else:
            rem = len(token) % 4
            if rem == 1:
                raise GrpcError(GrpcStatus.INVALID_ARGUMENT, "invalid binary metadata length")
            padded = token + ("=" * ((4 - rem) % 4))
        try:
            decoded_items.append(base64.b64decode(padded, validate=True))
        except (binascii.Error, ValueError) as exc:
            raise GrpcError(GrpcStatus.INVALID_ARGUMENT, "invalid base64 in binary metadata") from exc
    return decoded_items


def _decompress_gzip_frame(payload: bytes, max_message_bytes: int | None) -> bytes:
    """Decompress a gzip-encoded gRPC LPM payload while enforcing an optional byte limit during inflation."""
    if not payload:
        raise GrpcError(GrpcStatus.INTERNAL, "corrupt compressed gRPC frame")
    try:
        if max_message_bytes is None:
            return gzip.decompress(payload)
        chunks: list[bytes] = []
        remaining = max_message_bytes + 1
        with gzip.GzipFile(fileobj=io.BytesIO(payload)) as gz:
            while remaining > 0:
                chunk = gz.read(min(_GZIP_INFLATE_CHUNK_BYTES, remaining))
                if not chunk:
                    break
                chunks.append(chunk)
                remaining -= len(chunk)
    except (OSError, EOFError, zlib.error) as exc:
        raise GrpcError(GrpcStatus.INTERNAL, "corrupt compressed gRPC frame") from exc
    if remaining == 0:
        raise GrpcError(
            GrpcStatus.RESOURCE_EXHAUSTED,
            f"gRPC decompressed frame length exceeds max_message_bytes {max_message_bytes}",
        )
    return chunks[0] if len(chunks) == 1 else b"".join(chunks)


_LPM_HEADER_STRUCT = struct.Struct(">BI")
_GZIP_INFLATE_CHUNK_BYTES = 65536
_METADATA_KEY_RE = re.compile(r"[a-z0-9._-]+")
_FORBIDDEN_METADATA_HEADERS: frozenset[str] = frozenset(
    {
        "connection",
        "host",
        "http2-settings",
        "keep-alive",
        "proxy-connection",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    }
)
_GRPC_TIMEOUT_UNITS: dict[str, float] = {
    "H": 3600.0,
    "M": 60.0,
    "S": 1.0,
    "m": 1e-3,
    "u": 1e-6,
    "n": 1e-9,
}
