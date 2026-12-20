"""Unit tests for gRPC-Web media type parsing, streaming Base64 decoding, and 0x80 trailers."""

import asyncio
import base64
import struct
from collections.abc import AsyncIterator
from typing import Any

import msgspec
import pytest
from google.protobuf import wrappers_pb2

from vertebra.extensions.grpc import (
    DEFAULT_MAX_MESSAGE_BYTES,
    GrpcPlugin,
    GrpcServiceRegistry,
    decode_lpm_frames,
    encode_lpm_frame,
    grpc_method,
)
from vertebra.extensions.grpc.framing import (
    WebTextDecoder,
    parse_media_type,
    web_trailers,
)
from vertebra.utils.grpc import GrpcError, GrpcStatus
from vertebra.utils.serializers import decode_json, decode_msgpack, encode_json_bytes, encode_msgpack_bytes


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


class _ItemReq(msgspec.Struct, gc=False):
    name: str
    qty: int = 1


class _ItemResp(msgspec.Struct, gc=False):
    label: str
    total: int


async def _dispatch_chunks(
    registry: GrpcServiceRegistry,
    *,
    path: str,
    chunks: list[bytes],
    content_type: bytes,
    extra_headers: list[tuple[bytes, bytes]] | None = None,
) -> list[dict[str, Any]]:
    headers = [(b"content-type", content_type)]
    if extra_headers:
        headers.extend(extra_headers)
    scope: dict[str, Any] = {
        "type": "http",
        "method": "POST",
        "path": path,
        "client": ("127.0.0.1", 50051),
        "headers": headers,
        "extensions": {"http.response.trailers": {}},
    }
    sent: list[dict[str, Any]] = []
    idx = 0
    waiter = asyncio.Event()

    async def receive() -> dict[str, Any]:
        nonlocal idx
        if idx < len(chunks):
            chunk = chunks[idx]
            idx += 1
            return {"type": "http.request", "body": chunk, "more_body": idx < len(chunks)}
        await waiter.wait()
        return {"type": "http.disconnect"}

    async def send(event: dict[str, Any]) -> None:
        sent.append(event)

    await registry.handle_asgi(scope, receive, send)
    return sent


def _split_web_wire(raw_wire: bytes, *, text: bool) -> tuple[list[bytes], list[dict[bytes, bytes]]]:
    if text:
        decoder = WebTextDecoder()
        raw_wire = decoder.feed(raw_wire)
        decoder.finish()
    data_frames: list[bytes] = []
    trailer_frames: list[dict[bytes, bytes]] = []
    offset = 0
    total = len(raw_wire)
    while offset < total:
        flag, length = struct.unpack_from(">BI", raw_wire, offset)
        offset += 5
        payload = raw_wire[offset : offset + length]
        offset += length
        assert len(payload) == length
        if flag == 0x80:
            parsed: dict[bytes, bytes] = {}
            for line in payload.split(b"\r\n"):
                if line:
                    k, v = line.split(b": ", 1)
                    parsed[k] = v
            trailer_frames.append(parsed)
            assert offset == total
        else:
            data_frames.extend(decode_lpm_frames(struct.pack(">BI", flag, length) + payload, max_message_bytes=None))
    return data_frames, trailer_frames


async def test_typed_json_roundtrip_for_structs_and_protobuf_across_native_and_web() -> None:
    """Typed JSON decodes/encodes both msgspec.Struct and google.protobuf messages on native and gRPC-Web."""

    @grpc_method(service="OrderService", package="vertebra.shop")
    async def place_order(req: _ItemReq) -> _ItemResp:
        return _ItemResp(label=f"order:{req.name}", total=req.qty * 10)

    @grpc_method(service="OrderService", package="vertebra.shop")
    async def echo_pb(req: wrappers_pb2.StringValue) -> wrappers_pb2.StringValue:
        return wrappers_pb2.StringValue(value=f"pb:{req.value}")

    registry = GrpcServiceRegistry()
    registry.register(place_order)
    registry.register(echo_pb)

    struct_lpm = encode_lpm_frame(encode_json_bytes(_ItemReq(name="widget", qty=4)))

    native_events = await _dispatch_chunks(
        registry,
        path="/vertebra.shop.OrderService/PlaceOrder",
        chunks=[struct_lpm],
        content_type=b"application/grpc+json",
    )
    assert dict(native_events[0]["headers"])[b"content-type"] == b"application/grpc+json"
    assert dict(native_events[-1]["headers"])[b"grpc-status"] == b"0"
    native_frames = decode_lpm_frames(
        b"".join(e.get("body", b"") for e in native_events if e["type"] == "http.response.body")
    )
    assert decode_json(native_frames[0], type=_ItemResp) == _ItemResp(label="order:widget", total=40)

    b64_req = base64.b64encode(struct_lpm)
    web_text_events = await _dispatch_chunks(
        registry,
        path="/vertebra.shop.OrderService/PlaceOrder",
        chunks=[b64_req[:3], b64_req[3:9], b64_req[9:]],
        content_type=b"application/grpc-web-text+json; charset=utf-8",
    )
    assert dict(web_text_events[0]["headers"])[b"content-type"] == b"application/grpc-web-text+json"
    assert not any(e["type"] == "http.response.trailers" for e in web_text_events)
    body_events = [e for e in web_text_events if e["type"] == "http.response.body"]
    assert body_events[-1]["more_body"] is False
    data_frames, trailers = _split_web_wire(b"".join(e["body"] for e in body_events), text=True)
    assert len(trailers) == 1
    assert trailers[0][b"grpc-status"] == b"0"
    assert decode_json(data_frames[0], type=_ItemResp) == _ItemResp(label="order:widget", total=40)

    pb_json_lpm = encode_lpm_frame(b'"hello-proto"')
    pb_events = await _dispatch_chunks(
        registry,
        path="/vertebra.shop.OrderService/EchoPb",
        chunks=[pb_json_lpm],
        content_type=b"application/grpc-web+json",
    )
    assert dict(pb_events[0]["headers"])[b"content-type"] == b"application/grpc-web+json"
    pb_body = b"".join(e["body"] for e in pb_events if e["type"] == "http.response.body")
    pb_frames, pb_trailers = _split_web_wire(pb_body, text=False)
    assert len(pb_trailers) == 1
    assert pb_trailers[0][b"grpc-status"] == b"0"
    assert decode_json(pb_frames[0]) == "pb:hello-proto"

    bare_web_proto_events = await _dispatch_chunks(
        registry,
        path="/vertebra.shop.OrderService/EchoPb",
        chunks=[encode_lpm_frame(wrappers_pb2.StringValue(value="bin").SerializeToString())],
        content_type=b"application/grpc-web",
    )
    assert dict(bare_web_proto_events[0]["headers"])[b"content-type"] == b"application/grpc-web+proto"
    bare_body = b"".join(e["body"] for e in bare_web_proto_events if e["type"] == "http.response.body")
    bare_frames, bare_trailers = _split_web_wire(bare_body, text=False)
    assert bare_trailers == [{b"grpc-status": b"0"}]
    assert wrappers_pb2.StringValue.FromString(bare_frames[0]).value == "pb:bin"


async def test_web_dispatch_rejects_malformed_payloads_incompatible_codecs_and_client_bidi_streams() -> None:
    """Malformed inputs return INVALID_ARGUMENT; unsupported codecs and Web client/bidi streams return UNIMPLEMENTED."""

    @grpc_method(service="OrderService", package="vertebra.shop")
    async def place_order(req: _ItemReq) -> _ItemResp:
        return _ItemResp(label=req.name, total=req.qty)

    @grpc_method(service="OrderService", package="vertebra.shop")
    async def echo_pb(req: wrappers_pb2.StringValue) -> wrappers_pb2.StringValue:
        return req

    @grpc_method(service="OrderService", package="vertebra.shop")
    async def upload(stream: AsyncIterator[_ItemReq]) -> _ItemResp:
        count = 0
        async for _item in stream:
            count += 1
        return _ItemResp(label="done", total=count)

    @grpc_method(service="OrderService", package="vertebra.shop")
    async def server_feed(req: _ItemReq) -> AsyncIterator[_ItemResp]:
        for idx in range(req.qty):
            yield _ItemResp(label=f"{req.name}-{idx}", total=idx)

    registry = GrpcServiceRegistry()
    registry.register(place_order)
    registry.register(echo_pb)
    registry.register(upload)
    registry.register(server_feed)

    bad_json_events = await _dispatch_chunks(
        registry,
        path="/vertebra.shop.OrderService/PlaceOrder",
        chunks=[encode_lpm_frame(b"{not-valid-json")],
        content_type=b"application/grpc-web+json",
    )
    _, bad_json_trailers = _split_web_wire(
        b"".join(e["body"] for e in bad_json_events if e["type"] == "http.response.body"),
        text=False,
    )
    assert len(bad_json_trailers) == 1
    assert bad_json_trailers[0][b"grpc-status"] == b"3"

    bad_pb_json_events = await _dispatch_chunks(
        registry,
        path="/vertebra.shop.OrderService/EchoPb",
        chunks=[encode_lpm_frame(b'{"unknownField": 1}')],
        content_type=b"application/grpc-web+json",
    )
    _, bad_pb_trailers = _split_web_wire(
        b"".join(e["body"] for e in bad_pb_json_events if e["type"] == "http.response.body"),
        text=False,
    )
    assert bad_pb_trailers[0][b"grpc-status"] == b"3"

    incompat_events = await _dispatch_chunks(
        registry,
        path="/vertebra.shop.OrderService/EchoPb",
        chunks=[encode_lpm_frame(b"")],
        content_type=b"application/grpc-web+msgpack",
    )
    _, incompat_trailers = _split_web_wire(
        b"".join(e["body"] for e in incompat_events if e["type"] == "http.response.body"),
        text=False,
    )
    assert incompat_trailers[0][b"grpc-status"] == b"12"

    unsupported_suffix_events = await _dispatch_chunks(
        registry,
        path="/vertebra.shop.OrderService/PlaceOrder",
        chunks=[encode_lpm_frame(b"")],
        content_type=b"application/grpc-web+thrift",
    )
    _, suffix_trailers = _split_web_wire(
        b"".join(e["body"] for e in unsupported_suffix_events if e["type"] == "http.response.body"),
        text=False,
    )
    assert suffix_trailers[0][b"grpc-status"] == b"12"

    client_stream_web = await _dispatch_chunks(
        registry,
        path="/vertebra.shop.OrderService/Upload",
        chunks=[encode_lpm_frame(encode_json_bytes(_ItemReq(name="a")))],
        content_type=b"application/grpc-web+json",
    )
    _, cs_trailers = _split_web_wire(
        b"".join(e["body"] for e in client_stream_web if e["type"] == "http.response.body"),
        text=False,
    )
    assert len(cs_trailers) == 1
    assert cs_trailers[0][b"grpc-status"] == b"12"

    ss_events = await _dispatch_chunks(
        registry,
        path="/vertebra.shop.OrderService/ServerFeed",
        chunks=[encode_lpm_frame(encode_msgpack_bytes(_ItemReq(name="ev", qty=2)))],
        content_type=b"application/grpc-web+msgpack",
    )
    ss_frames, ss_trailers = _split_web_wire(
        b"".join(e["body"] for e in ss_events if e["type"] == "http.response.body"),
        text=False,
    )
    assert len(ss_trailers) == 1
    assert ss_trailers[0][b"grpc-status"] == b"0"
    assert [decode_msgpack(frame, type=_ItemResp).label for frame in ss_frames] == ["ev-0", "ev-1"]


async def test_limits_before_compression_unnegotiated_flags_nullable_none_and_plugin_conflicts() -> None:
    """Response limits apply before compression, unnegotiated flag 1 is UNIMPLEMENTED, and None disables limits."""

    @grpc_method(service="LimitService", package="vertebra.limit")
    async def big_reply(req: _ItemReq) -> _ItemResp:
        if req.name == "fail":
            raise GrpcError(GrpcStatus.ABORTED, "stop")
        return _ItemResp(label="a" * req.qty, total=req.qty)

    bounded = GrpcServiceRegistry(max_message_bytes=64)
    bounded.register(big_reply)

    oversize_reply_events = await _dispatch_chunks(
        bounded,
        path="/vertebra.limit.LimitService/BigReply",
        chunks=[encode_lpm_frame(encode_json_bytes(_ItemReq(name="ok", qty=512)))],
        content_type=b"application/grpc-web+json",
        extra_headers=[(b"grpc-accept-encoding", b"gzip")],
    )
    _, oversize_trailers = _split_web_wire(
        b"".join(e["body"] for e in oversize_reply_events if e["type"] == "http.response.body"),
        text=False,
    )
    assert len(oversize_trailers) == 1
    assert oversize_trailers[0][b"grpc-status"] == b"8"

    unnegotiated_flag = await _dispatch_chunks(
        bounded,
        path="/vertebra.limit.LimitService/BigReply",
        chunks=[encode_lpm_frame(encode_json_bytes(_ItemReq(name="ok", qty=1)), compressed=True)],
        content_type=b"application/grpc-web+json",
    )
    _, unneg_trailers = _split_web_wire(
        b"".join(e["body"] for e in unnegotiated_flag if e["type"] == "http.response.body"),
        text=False,
    )
    assert unneg_trailers[0][b"grpc-status"] == b"12"

    compressed_overflow = await _dispatch_chunks(
        bounded,
        path="/vertebra.limit.LimitService/BigReply",
        chunks=[encode_lpm_frame(encode_json_bytes(_ItemReq(name="x" * 512, qty=1)), compressed=True)],
        content_type=b"application/grpc-web+json",
        extra_headers=[(b"grpc-encoding", b"gzip")],
    )
    _, overflow_trailers = _split_web_wire(
        b"".join(e["body"] for e in compressed_overflow if e["type"] == "http.response.body"),
        text=False,
    )
    assert overflow_trailers[0][b"grpc-status"] == b"8"

    unbounded_plugin = GrpcPlugin(handlers=[big_reply], max_message_bytes=None)
    assert unbounded_plugin.registry.max_message_bytes is None
    big_n = DEFAULT_MAX_MESSAGE_BYTES + 256
    big_events = await _dispatch_chunks(
        unbounded_plugin.registry,
        path="/vertebra.limit.LimitService/BigReply",
        chunks=[encode_lpm_frame(encode_msgpack_bytes(_ItemReq(name="ok", qty=big_n)))],
        content_type=b"application/grpc+msgpack",
    )
    assert dict(big_events[-1]["headers"])[b"grpc-status"] == b"0"
    big_frames = decode_lpm_frames(
        b"".join(e.get("body", b"") for e in big_events if e["type"] == "http.response.body"),
        max_message_bytes=None,
    )
    assert decode_msgpack(big_frames[0], type=_ItemResp).total == big_n

    with pytest.raises(ValueError, match="not both"):
        GrpcPlugin(GrpcServiceRegistry(), max_message_bytes=None)
    with pytest.raises(ValueError, match="max_message_bytes"):
        GrpcServiceRegistry(max_message_bytes=0)
