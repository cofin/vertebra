"""Unit tests for repeated and binary gRPC metadata, delayed start, and per-call isolation."""

import asyncio
import base64
import struct
from collections.abc import AsyncIterator
from typing import Any, cast

import msgspec
import pytest

from vertebra.extensions.grpc import (
    GrpcContext,
    GrpcError,
    GrpcServiceRegistry,
    GrpcStatus,
    encode_lpm_frame,
    grpc_method,
)
from vertebra.utils.serializers import encode_json_bytes, encode_msgpack_bytes


class _MetaReq(msgspec.Struct, gc=False):
    value: str


class _MetaResp(msgspec.Struct, gc=False):
    value: str


async def _call_asgi(
    registry: GrpcServiceRegistry,
    *,
    path: str,
    body: bytes,
    headers: list[tuple[bytes, bytes]],
) -> list[dict[str, Any]]:
    scope: dict[str, Any] = {
        "type": "http",
        "method": "POST",
        "path": path,
        "client": ("127.0.0.1", 50051),
        "headers": headers,
        "extensions": {"http.response.trailers": {}},
    }
    sent: list[dict[str, Any]] = []
    delivered = False
    waiter = asyncio.Event()

    async def receive() -> dict[str, Any]:
        nonlocal delivered
        if not delivered:
            delivered = True
            return {"type": "http.request", "body": body, "more_body": False}
        await waiter.wait()
        return {"type": "http.disconnect"}

    async def send(event: dict[str, Any]) -> None:
        sent.append(event)

    await registry.handle_asgi(scope, receive, send)
    return sent


def _parse_web_trailer_lines(raw_frame: bytes) -> list[tuple[bytes, bytes]]:
    flag, length = struct.unpack_from(">BI", raw_frame, 0)
    assert flag == 0x80
    assert len(raw_frame) == 5 + length
    payload = raw_frame[5:]
    lines: list[tuple[bytes, bytes]] = []
    for line in payload.split(b"\r\n"):
        if not line:
            continue
        name, val = line.split(b": ", 1)
        lines.append((name, val))
    return lines


async def test_repeated_and_binary_inbound_and_outbound_metadata_on_both_transports() -> None:
    """Ordered duplicates and comma-separated binary metadata survive inbound and outbound on native and Web."""
    observed: list[
        tuple[dict[str, str], tuple[tuple[str, str | bytes], ...], tuple[str | bytes, ...], tuple[str | bytes, ...]]
    ] = []

    @grpc_method(service="MetaService", package="vertebra.meta")
    async def echo_meta(req: _MetaReq, ctx: GrpcContext) -> _MetaResp:
        observed.append(
            (
                dict(ctx.metadata),
                ctx.metadata_items,
                ctx.get_all("x-dup"),
                ctx.get_all("X-Trace-Bin"),
            )
        )
        assert cast("Any", ctx).add_initial_metadata("X-Init", "first") is None
        ctx.add_initial_metadata("x-init", "second")
        ctx.add_initial_metadata("x-init-bin", b"\x01\x02")
        assert cast("Any", ctx).add_trailing_metadata("x-trail", "t1") is None
        ctx.add_trailing_metadata("x-trail", "t2")
        ctx.add_trailing_metadata("x-trail-bin", b"\xde\xad\xbe\xef")
        return _MetaResp(value=req.value)

    registry = GrpcServiceRegistry()
    registry.register(echo_meta)

    inbound_headers = [
        (b"x-dup", b"one"),
        (b"X-Dup", b"two"),
        (b"x-trace-bin", b"AQ==, AQI, AQID"),
        (b"x-trace-bin", b"BA=="),
    ]

    native_events = await _call_asgi(
        registry,
        path="/vertebra.meta.MetaService/EchoMeta",
        body=encode_lpm_frame(encode_msgpack_bytes(_MetaReq(value="native"))),
        headers=[(b"content-type", b"application/grpc+msgpack"), *inbound_headers],
    )
    meta_dict, items, dup_vals, bin_vals = observed[-1]
    assert meta_dict["x-dup"] == "two"
    assert "x-trace-bin" not in meta_dict
    assert dup_vals == ("one", "two")
    assert bin_vals == (b"\x01", b"\x01\x02", b"\x01\x02\x03", b"\x04")
    assert ("x-dup", "one") in items and ("x-dup", "two") in items
    assert ("x-trace-bin", b"\x01\x02") in items

    start_headers = native_events[0]["headers"]
    assert [(k, v) for k, v in start_headers if k == b"x-init"] == [(b"x-init", b"first"), (b"x-init", b"second")]
    init_bin_raw = dict(start_headers)[b"x-init-bin"]
    assert base64.b64decode(init_bin_raw + b"=" * (-len(init_bin_raw) % 4)) == b"\x01\x02"

    trailer_headers = native_events[-1]["headers"]
    assert [(k, v) for k, v in trailer_headers if k == b"x-trail"] == [(b"x-trail", b"t1"), (b"x-trail", b"t2")]
    trail_bin_raw = dict(trailer_headers)[b"x-trail-bin"]
    assert base64.b64decode(trail_bin_raw + b"=" * (-len(trail_bin_raw) % 4)) == b"\xde\xad\xbe\xef"

    web_events = await _call_asgi(
        registry,
        path="/vertebra.meta.MetaService/EchoMeta",
        body=encode_lpm_frame(encode_json_bytes(_MetaReq(value="web"))),
        headers=[(b"content-type", b"application/grpc-web+json"), *inbound_headers],
    )
    web_start_headers = web_events[0]["headers"]
    assert [(k, v) for k, v in web_start_headers if k == b"x-init"] == [(b"x-init", b"first"), (b"x-init", b"second")]
    web_init_bin = dict(web_start_headers)[b"x-init-bin"]
    assert base64.b64decode(web_init_bin + b"=" * (-len(web_init_bin) % 4)) == b"\x01\x02"

    body_events = [event for event in web_events if event["type"] == "http.response.body"]
    web_trailers = _parse_web_trailer_lines(body_events[-1]["body"])
    assert [(k, v) for k, v in web_trailers if k == b"x-trail"] == [(b"x-trail", b"t1"), (b"x-trail", b"t2")]
    web_trail_bin = dict(web_trailers)[b"x-trail-bin"]
    assert base64.b64decode(web_trail_bin + b"=" * (-len(web_trail_bin) % 4)) == b"\xde\xad\xbe\xef"


async def test_custom_metadata_emitted_on_empty_success_and_failure_and_rejects_late_initial() -> None:
    """Initial and trailing headers emit on empty streams and failures; late initial raises RuntimeError."""
    late_error_raised = False

    @grpc_method(service="MetaService", package="vertebra.meta")
    async def empty_stream(_req: _MetaReq, ctx: GrpcContext) -> AsyncIterator[_MetaResp]:
        ctx.add_initial_metadata("x-empty-init", "yes")
        ctx.add_trailing_metadata("x-empty-trail", "done")
        for _ in ():
            yield _MetaResp(value="")

    @grpc_method(service="MetaService", package="vertebra.meta")
    async def fail_with_meta(_req: _MetaReq, ctx: GrpcContext) -> _MetaResp:
        ctx.add_initial_metadata("x-fail-init", "before")
        ctx.add_trailing_metadata("x-fail-trail", "after")
        raise GrpcError(GrpcStatus.FAILED_PRECONDITION, "boom")

    @grpc_method(service="MetaService", package="vertebra.meta")
    async def late_initial_stream(req: _MetaReq, ctx: GrpcContext) -> AsyncIterator[_MetaResp]:
        nonlocal late_error_raised
        ctx.add_initial_metadata("x-early", "ok")
        yield _MetaResp(value=req.value)
        try:
            ctx.add_initial_metadata("x-too-late", "nope")
        except RuntimeError:
            late_error_raised = True
        ctx.add_trailing_metadata("x-still-ok", "yes")

    registry = GrpcServiceRegistry()
    registry.register(empty_stream)
    registry.register(fail_with_meta)
    registry.register(late_initial_stream)

    req_body = encode_lpm_frame(encode_msgpack_bytes(_MetaReq(value="go")))
    ct = [(b"content-type", b"application/grpc+msgpack")]

    empty_events = await _call_asgi(registry, path="/vertebra.meta.MetaService/EmptyStream", body=req_body, headers=ct)
    assert dict(empty_events[0]["headers"])[b"x-empty-init"] == b"yes"
    assert dict(empty_events[-1]["headers"])[b"x-empty-trail"] == b"done"
    assert dict(empty_events[-1]["headers"])[b"grpc-status"] == b"0"

    fail_events = await _call_asgi(registry, path="/vertebra.meta.MetaService/FailWithMeta", body=req_body, headers=ct)
    assert dict(fail_events[0]["headers"])[b"x-fail-init"] == b"before"
    assert dict(fail_events[-1]["headers"])[b"x-fail-trail"] == b"after"
    assert dict(fail_events[-1]["headers"])[b"grpc-status"] == b"9"

    late_events = await _call_asgi(
        registry, path="/vertebra.meta.MetaService/LateInitialStream", body=req_body, headers=ct
    )
    assert late_error_raised is True
    assert dict(late_events[0]["headers"])[b"x-early"] == b"ok"
    assert b"x-too-late" not in dict(late_events[0]["headers"])
    assert dict(late_events[-1]["headers"])[b"x-still-ok"] == b"yes"


@pytest.mark.parametrize(
    "bad_header",
    [
        pytest.param((b"x-bad-bin", b"not!base64"), id="bad-alphabet"),
        pytest.param((b"x-bad-bin", b"AQ="), id="bad-padding-length"),
        pytest.param((b"x-bad-bin", b"A"), id="bad-unpadded-mod-1"),
        pytest.param((b"x-bad-bin", b"AQ==,"), id="trailing-empty-segment"),
        pytest.param((b"x-bad-bin", b"\xff\xfe"), id="non-ascii"),
        pytest.param((b"grpc-timeout", b"999X"), id="bad-timeout"),
    ],
)
async def test_malformed_inbound_binary_metadata_and_timeout_return_invalid_argument(
    bad_header: tuple[bytes, bytes],
) -> None:
    """Malformed inbound binary metadata and grpc-timeout values return INVALID_ARGUMENT."""

    @grpc_method(service="MetaService", package="vertebra.meta")
    async def noop(req: _MetaReq) -> _MetaResp:
        return _MetaResp(value=req.value)

    registry = GrpcServiceRegistry()
    registry.register(noop)
    events = await _call_asgi(
        registry,
        path="/vertebra.meta.MetaService/Noop",
        body=encode_lpm_frame(encode_msgpack_bytes(_MetaReq(value="x"))),
        headers=[(b"content-type", b"application/grpc+msgpack"), bad_header],
    )
    assert dict(events[-1]["headers"])[b"grpc-status"] == b"3"


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("x-data-bin", "not-bytes"),
        ("x-text", b"not-str"),
        ("x-text", "bad\r\nline"),
        ("x-text", "bad\x00nul"),
        ("x-text", "café"),
        ("grpc-status", "0"),
        ("grpc-custom", "nope"),
        (":status", "200"),
        ("content-type", "application/grpc"),
        ("content-length", "10"),
        ("transfer-encoding", "chunked"),
        ("connection", "close"),
        ("te", "trailers"),
        ("host", "example.com"),
        ("", "empty-name"),
        ("bad name", "space-in-name"),
    ],
)
def test_outbound_metadata_validation_rejects_invalid_headers_and_values(name: str, value: str | bytes) -> None:
    """Outbound metadata rejects wrong types for -bin/text, non-ASCII, reserved, pseudo, framing, and content headers."""
    ctx = GrpcContext()
    with pytest.raises(ValueError):
        ctx.add_initial_metadata(name, value)
    with pytest.raises(ValueError):
        ctx.add_trailing_metadata(name, value)


@pytest.mark.parametrize(
    ("name", "value"),
    [
        (123, "ok"),
        (b"x-bytes-key", "ok"),
        (None, "ok"),
        ("x-text", 123),
        ("x-text", None),
        ("x-data-bin", bytearray(b"\x01")),
        ("x-data-bin", ["a"]),
    ],
)
def test_outbound_metadata_validation_raises_type_error_for_wrong_runtime_types(name: Any, value: Any) -> None:
    """Non-str metadata names and values outside str | bytes raise TypeError."""
    ctx = GrpcContext()
    with pytest.raises(TypeError):
        ctx.add_initial_metadata(name, value)
    with pytest.raises(TypeError):
        ctx.add_trailing_metadata(name, value)


async def test_concurrent_calls_isolate_per_call_metadata_lists() -> None:
    """Concurrent invocations never leak initial or trailing metadata across calls."""

    @grpc_method(service="MetaService", package="vertebra.meta")
    async def slow_meta(req: _MetaReq, ctx: GrpcContext) -> _MetaResp:
        ctx.add_initial_metadata("x-call", req.value)
        await asyncio.sleep(0.01)
        ctx.add_trailing_metadata("x-call-end", req.value)
        return _MetaResp(value=req.value)

    registry = GrpcServiceRegistry()
    registry.register(slow_meta)

    results = await asyncio.gather(
        *(
            _call_asgi(
                registry,
                path="/vertebra.meta.MetaService/SlowMeta",
                body=encode_lpm_frame(encode_msgpack_bytes(_MetaReq(value=f"call-{idx}"))),
                headers=[(b"content-type", b"application/grpc+msgpack")],
            )
            for idx in range(5)
        )
    )
    for idx, events in enumerate(results):
        expected = f"call-{idx}".encode()
        assert [v for k, v in events[0]["headers"] if k == b"x-call"] == [expected]
        assert [v for k, v in events[-1]["headers"] if k == b"x-call-end"] == [expected]
