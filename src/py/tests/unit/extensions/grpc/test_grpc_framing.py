"""Unit tests for bounded incremental LPM framing and gzip decompression."""

import gzip
import struct

import pytest

from vertebra.extensions.grpc.framing import (
    DEFAULT_MAX_MESSAGE_BYTES,
    LpmDecoder,
    decode_lpm_frames,
    encode_lpm_frame,
)
from vertebra.utils.grpc import GrpcError, GrpcStatus


def test_lpm_decoder_splits_headers_and_payloads_at_every_byte() -> None:
    """Splitting a stream of empty and nonempty frames at every byte boundary restores exact payloads."""
    payloads = [b"", b"a", b"", b"hello-world", b"", b"\x00\x01\x02\x03\x04\x05"]
    wire = b"".join(encode_lpm_frame(item) for item in payloads)

    byte_decoder = LpmDecoder()
    byte_frames: list[bytes] = []
    for idx in range(len(wire)):
        byte_frames.extend(byte_decoder.feed(wire[idx : idx + 1]))
    byte_decoder.finish()
    assert byte_frames == payloads

    for split_at in range(len(wire) + 1):
        decoder = LpmDecoder()
        out = decoder.feed(wire[:split_at])
        out.extend(decoder.feed(wire[split_at:]))
        decoder.finish()
        assert out == payloads


def test_decode_lpm_frames_accepts_bytes_like_inputs() -> None:
    """``decode_lpm_frames`` accepts ``bytes``, ``bytearray``, and ``memoryview`` inputs."""
    wire = encode_lpm_frame(b"alpha") + encode_lpm_frame(b"") + encode_lpm_frame(b"beta")
    assert decode_lpm_frames(wire) == [b"alpha", b"", b"beta"]
    assert decode_lpm_frames(bytearray(wire)) == [b"alpha", b"", b"beta"]
    assert decode_lpm_frames(memoryview(wire)) == [b"alpha", b"", b"beta"]


def test_lpm_decoder_enforces_exact_cap_plus_one_default_and_none() -> None:
    """Exact caps succeed, cap+1 fails with RESOURCE_EXHAUSTED, and None disables limits."""
    exact = encode_lpm_frame(b"x" * 16)
    assert decode_lpm_frames(exact, max_message_bytes=16) == [b"x" * 16]

    plus_one = encode_lpm_frame(b"x" * 17)
    with pytest.raises(GrpcError) as exc_info:
        decode_lpm_frames(plus_one, max_message_bytes=16)
    assert exc_info.value.status is GrpcStatus.RESOURCE_EXHAUSTED

    oversized_default = encode_lpm_frame(b"a" * (DEFAULT_MAX_MESSAGE_BYTES + 1))
    with pytest.raises(GrpcError) as default_exc:
        decode_lpm_frames(oversized_default)
    assert default_exc.value.status is GrpcStatus.RESOURCE_EXHAUSTED

    assert decode_lpm_frames(oversized_default, max_message_bytes=None) == [b"a" * (DEFAULT_MAX_MESSAGE_BYTES + 1)]


def test_lpm_decoder_rejects_declared_oversize_before_payload_arrives() -> None:
    """A 5-byte header declaring an oversized frame fails immediately before payload arrival."""
    decoder = LpmDecoder(max_message_bytes=128)
    huge_header = struct.pack(">BI", 0, 100 * 1024 * 1024)
    with pytest.raises(GrpcError) as exc_info:
        decoder.feed(huge_header)
    assert exc_info.value.status is GrpcStatus.RESOURCE_EXHAUSTED


def test_lpm_decoder_checks_gzip_expansion_during_inflation() -> None:
    """Compressed payloads enforce limits during inflation and allow unbounded None."""
    exact_payload = b"z" * 64
    exact_frame = encode_lpm_frame(exact_payload, compressed=True)
    assert decode_lpm_frames(exact_frame, max_message_bytes=64) == [exact_payload]

    plus_one_payload = b"z" * 65
    plus_one_frame = encode_lpm_frame(plus_one_payload, compressed=True)
    assert len(plus_one_frame) - 5 < 64
    with pytest.raises(GrpcError) as exc_info:
        decode_lpm_frames(plus_one_frame, max_message_bytes=64)
    assert exc_info.value.status is GrpcStatus.RESOURCE_EXHAUSTED

    large_payload = b"b" * (DEFAULT_MAX_MESSAGE_BYTES + 1024)
    large_frame = encode_lpm_frame(large_payload, compressed=True)
    assert decode_lpm_frames(large_frame, max_message_bytes=None) == [large_payload]


@pytest.mark.parametrize("bad_cap", [0, -1, -100, False, True])
def test_lpm_decoder_rejects_nonpositive_and_bool_caps(bad_cap: int) -> None:
    """Nonpositive integer caps and booleans raise ValueError."""
    with pytest.raises(ValueError, match="max_message_bytes"):
        LpmDecoder(max_message_bytes=bad_cap)
    with pytest.raises(ValueError, match="max_message_bytes"):
        decode_lpm_frames(b"", max_message_bytes=bad_cap)


@pytest.mark.parametrize(
    "bad_wire",
    [
        pytest.param(struct.pack(">BI", 2, 0), id="flag-2"),
        pytest.param(struct.pack(">BI", 0x80, 0), id="flag-0x80"),
        pytest.param(b"\x00\x00\x00", id="partial-header"),
        pytest.param(struct.pack(">BI", 0, 5) + b"abc", id="truncated-payload"),
        pytest.param(struct.pack(">BI", 1, 0), id="empty-gzip"),
        pytest.param(struct.pack(">BI", 1, 6) + b"broken", id="corrupt-gzip"),
        pytest.param(
            struct.pack(">BI", 1, len(gzip.compress(b"ok")[:-2])) + gzip.compress(b"ok")[:-2], id="short-gzip"
        ),
    ],
)
def test_lpm_decoder_maps_framing_and_gzip_errors_to_internal(bad_wire: bytes) -> None:
    """Invalid flags, header residue, truncation, and corrupt gzip all map to INTERNAL."""
    with pytest.raises(GrpcError) as exc_info:
        decode_lpm_frames(bad_wire)
    assert exc_info.value.status is GrpcStatus.INTERNAL
