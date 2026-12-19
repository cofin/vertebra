"""Unit tests for gRPC-Web media type parsing, streaming Base64 decoding, and 0x80 trailers."""

import base64
import struct

import pytest

from vertebra.extensions.grpc.framing import (
    WebTextDecoder,
    parse_media_type,
    web_trailers,
)
from vertebra.utils.grpc import GrpcError, GrpcStatus


@pytest.mark.parametrize(
    ("header", "expected"),
    [
        ("application/grpc", ("native", "auto")),
        ("application/grpc+proto", ("native", "proto")),
        ("application/grpc+msgpack", ("native", "msgpack")),
        ("application/grpc+json", ("native", "json")),
        ("  Application/gRPC+JSON ; charset=utf-8 ", ("native", "json")),
        ("application/grpc+thrift", ("native", "thrift")),
        ("application/grpc-web", ("web-binary", "proto")),
        ("application/grpc-web+proto", ("web-binary", "proto")),
        ("application/grpc-web+msgpack", ("web-binary", "msgpack")),
        ("application/grpc-web+json", ("web-binary", "json")),
        ("APPLICATION/GRPC-WEB ; charset=utf-8", ("web-binary", "proto")),
        ("application/grpc-web+cbor", ("web-binary", "cbor")),
        ("application/grpc-web-text", ("web-text", "proto")),
        ("application/grpc-web-text+proto", ("web-text", "proto")),
        ("application/grpc-web-text+msgpack", ("web-text", "msgpack")),
        ("application/grpc-web-text+json", ("web-text", "json")),
        ("Application/gRPC-Web-Text+JSON; charset=utf-8", ("web-text", "json")),
        ("application/grpc-web-text+avro", ("web-text", "avro")),
    ],
)
def test_parse_media_type_separates_envelope_and_codec(header: str, expected: tuple[str, str]) -> None:
    """Media types normalize case and parameters, default bare Web to proto, and preserve unknown suffixes."""
    assert parse_media_type(header) == expected


@pytest.mark.parametrize(
    "bad_media",
    [
        "",
        "text/plain",
        "application/json",
        "application/grpc+",
        "application/grpc-web+",
        "application/grpc-web-text+",
        "application/grpc-other",
        "application/grpcfoo",
    ],
)
def test_parse_media_type_rejects_non_grpc_media_types(bad_media: str) -> None:
    """Non-gRPC or empty-suffix media types raise GrpcError(UNIMPLEMENTED)."""
    with pytest.raises(GrpcError) as exc_info:
        parse_media_type(bad_media)
    assert exc_info.value.status is GrpcStatus.UNIMPLEMENTED


def test_web_text_decoder_handles_concatenated_padded_groups_split_at_every_position() -> None:
    """Concatenated padded Base64 chunks decode identically regardless of split boundaries."""
    parts = [b"a", b"bc", b"def", b"\x00\x01\x02\x03\x04", b"Z", b"hello-world!"]
    expected = b"".join(parts)
    concatenated = b"".join(base64.b64encode(part) for part in parts)

    byte_decoder = WebTextDecoder()
    byte_out = bytearray()
    for idx in range(len(concatenated)):
        byte_out.extend(byte_decoder.feed(concatenated[idx : idx + 1]))
    byte_decoder.finish()
    assert bytes(byte_out) == expected

    for split_at in range(len(concatenated) + 1):
        decoder = WebTextDecoder()
        out = decoder.feed(concatenated[:split_at]) + decoder.feed(concatenated[split_at:])
        decoder.finish()
        assert out == expected


@pytest.mark.parametrize("leftover", [b"Q", b"QQ", b"QQ=", b"QUJDR"])
def test_web_text_decoder_finish_rejects_incomplete_quartet(leftover: bytes) -> None:
    """Unfinished 1..3-byte Base64 leftovers fail finish() with INVALID_ARGUMENT."""
    decoder = WebTextDecoder()
    decoder.feed(leftover)
    with pytest.raises(GrpcError) as exc_info:
        decoder.finish()
    assert exc_info.value.status is GrpcStatus.INVALID_ARGUMENT


@pytest.mark.parametrize(
    "malformed",
    [
        b"====",
        b"A===",
        b"=AAA",
        b"Q=AA",
        b"QU=D",
        b"not!",
        b"A B=",
        b"AB-_",
    ],
)
def test_web_text_decoder_rejects_malformed_alphabet_and_padding(malformed: bytes) -> None:
    """Malformed Base64 characters or misplaced padding raise INVALID_ARGUMENT."""
    decoder = WebTextDecoder()
    with pytest.raises(GrpcError) as exc_info:
        decoder.feed(malformed)
    assert exc_info.value.status is GrpcStatus.INVALID_ARGUMENT


def test_web_trailers_encodes_uncompressed_0x80_crlf_frame_and_rejects_newlines() -> None:
    """web_trailers writes 0x80, big-endian length, and lowercase CRLF lines, rejecting CR/LF injection."""
    frame = web_trailers([(b"Grpc-Status", b"0"), (b"X-Custom", b"value-1")])
    expected_payload = b"grpc-status: 0\r\nx-custom: value-1\r\n"
    assert frame == struct.pack(">BI", 0x80, len(expected_payload)) + expected_payload
    assert frame[0] == 0x80

    assert web_trailers([]) == struct.pack(">BI", 0x80, 0)

    for bad_headers in [
        [(b"x-bad", b"line1\r\ninjected: 1")],
        [(b"x-bad", b"line1\ninjected")],
        [(b"x-bad", b"line1\rinjected")],
        [(b"x-bad\r\n", b"val")],
        [(b"x:bad", b"val")],
    ]:
        with pytest.raises(ValueError):
            web_trailers(bad_headers)
