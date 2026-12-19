"""Unit tests for gRPC interceptors inside deadlines, compression toggles, and mount prefix stripping."""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any

import msgspec
import pytest

from vertebra.extensions.grpc import (
    GrpcContext,
    GrpcError,
    GrpcMethodSpec,
    GrpcPlugin,
    GrpcServiceRegistry,
    GrpcStatus,
    decode_lpm_frames,
    encode_lpm_frame,
    grpc_method,
)
from vertebra.utils.serializers import decode_msgpack, encode_msgpack_bytes


class _PingReq(msgspec.Struct, gc=False):
    value: str
    count: int = 1


class _PingResp(msgspec.Struct, gc=False):
    value: str


async def _run_asgi(
    registry: GrpcServiceRegistry,
    *,
    path: str,
    body: bytes,
    root_path: str = "",
    headers: list[tuple[bytes, bytes]] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    req_headers = [(b"content-type", b"application/grpc+msgpack")]
    if headers:
        req_headers.extend(headers)
    scope: dict[str, Any] = {
        "type": "http",
        "method": "POST",
        "path": path,
        "root_path": root_path,
        "client": ("127.0.0.1", 50051),
        "headers": req_headers,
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
    return sent, scope


async def test_two_interceptors_wrap_streaming_in_registration_order_and_unwind_in_reverse() -> None:
    """Two interceptors record entry, streamed items, and reverse cleanup, with order frozen at creation."""
    trace: list[str] = []

    async def first(spec: GrpcMethodSpec, ctx: GrpcContext, call_next: Callable[[], Awaitable[None]]) -> None:
        trace.append(f"enter-1:{spec.method_name}")
        ctx.add_initial_metadata("x-int", "one")
        try:
            await call_next()
        finally:
            trace.append("exit-1")
            ctx.add_trailing_metadata("x-exit", "one")

    async def second(spec: GrpcMethodSpec, ctx: GrpcContext, call_next: Callable[[], Awaitable[None]]) -> None:
        trace.append(f"enter-2:{spec.method_name}")
        ctx.add_initial_metadata("x-int", "two")
        try:
            await call_next()
        finally:
            trace.append("exit-2")
            ctx.add_trailing_metadata("x-exit", "two")

    @grpc_method(service="TraceService", package="vertebra.trace")
    async def stream_items(req: _PingReq) -> AsyncIterator[_PingResp]:
        for idx in range(req.count):
            trace.append(f"yield-{idx}")
            yield _PingResp(value=f"{req.value}-{idx}")

    interceptor_list = [first, second]
    registry = GrpcServiceRegistry(interceptors=interceptor_list)
    interceptor_list.clear()
    registry.register(stream_items)

    events, _ = await _run_asgi(
        registry,
        path="/vertebra.trace.TraceService/StreamItems",
        body=encode_lpm_frame(encode_msgpack_bytes(_PingReq(value="hi", count=2))),
    )
    assert trace == [
        "enter-1:StreamItems",
        "enter-2:StreamItems",
        "yield-0",
        "yield-1",
        "exit-2",
        "exit-1",
    ]
    assert [(k, v) for k, v in events[0]["headers"] if k == b"x-int"] == [(b"x-int", b"one"), (b"x-int", b"two")]
    assert [(k, v) for k, v in events[-1]["headers"] if k == b"x-exit"] == [(b"x-exit", b"two"), (b"x-exit", b"one")]
    assert dict(events[-1]["headers"])[b"grpc-status"] == b"0"


async def test_auth_skips_interceptors_and_denial_skips_handler() -> None:
    """Unauthenticated requests skip both interceptors; interceptor denial skips downstream and handler."""
    log: list[str] = []

    async def deny_if_header(spec: GrpcMethodSpec, ctx: GrpcContext, call_next: Callable[[], Awaitable[None]]) -> None:
        log.append("int-1")
        if ctx.metadata.get("x-deny") == "1":
            raise GrpcError(GrpcStatus.PERMISSION_DENIED, "blocked by policy")
        await call_next()

    async def passthrough(spec: GrpcMethodSpec, ctx: GrpcContext, call_next: Callable[[], Awaitable[None]]) -> None:
        log.append("int-2")
        await call_next()

    @grpc_method(service="GuardService", package="vertebra.guard")
    async def ping(req: _PingReq) -> _PingResp:
        log.append("handler")
        return _PingResp(value=req.value)

    auth_registry = GrpcServiceRegistry(auth_required=True, interceptors=[deny_if_header, passthrough])
    auth_registry.register(ping)
    auth_events, _ = await _run_asgi(
        auth_registry,
        path="/vertebra.guard.GuardService/Ping",
        body=encode_lpm_frame(encode_msgpack_bytes(_PingReq(value="a"))),
    )
    assert dict(auth_events[-1]["headers"])[b"grpc-status"] == b"16"
    assert log == []

    open_registry = GrpcServiceRegistry(interceptors=[deny_if_header, passthrough])
    open_registry.register(ping)
    deny_events, _ = await _run_asgi(
        open_registry,
        path="/vertebra.guard.GuardService/Ping",
        body=encode_lpm_frame(encode_msgpack_bytes(_PingReq(value="a"))),
        headers=[(b"x-deny", b"1")],
    )
    assert dict(deny_events[-1]["headers"])[b"grpc-status"] == b"7"
    assert log == ["int-1"]


async def test_interceptor_deadline_unwinds_and_duplicate_or_missing_continuation_is_internal() -> None:
    """Deadlines unwind interceptors; duplicate or missing call_next and unexpected crashes map to INTERNAL."""
    unwound: list[str] = []

    async def unwind_tracker(spec: GrpcMethodSpec, ctx: GrpcContext, call_next: Callable[[], Awaitable[None]]) -> None:
        try:
            await call_next()
        finally:
            unwound.append("unwound")

    @grpc_method(service="OpService", package="vertebra.ops")
    async def slow_call(req: _PingReq) -> _PingResp:
        await asyncio.sleep(5)
        return _PingResp(value=req.value)

    timeout_registry = GrpcServiceRegistry(interceptors=[unwind_tracker])
    timeout_registry.register(slow_call)
    timeout_events, _ = await asyncio.wait_for(
        _run_asgi(
            timeout_registry,
            path="/vertebra.ops.OpService/SlowCall",
            body=encode_lpm_frame(encode_msgpack_bytes(_PingReq(value="t"))),
            headers=[(b"grpc-timeout", b"25m")],
        ),
        2.0,
    )
    assert dict(timeout_events[-1]["headers"])[b"grpc-status"] == b"4"
    assert unwound == ["unwound"]

    handler_calls = 0

    @grpc_method(service="OpService", package="vertebra.ops")
    async def counted(req: _PingReq) -> _PingResp:
        nonlocal handler_calls
        handler_calls += 1
        return _PingResp(value=req.value)

    async def double_next(spec: GrpcMethodSpec, ctx: GrpcContext, call_next: Callable[[], Awaitable[None]]) -> None:
        await call_next()
        await call_next()

    dup_registry = GrpcServiceRegistry(interceptors=[double_next])
    dup_registry.register(counted)
    dup_events, _ = await _run_asgi(
        dup_registry,
        path="/vertebra.ops.OpService/Counted",
        body=encode_lpm_frame(encode_msgpack_bytes(_PingReq(value="x"))),
    )
    assert handler_calls == 1
    assert dict(dup_events[-1]["headers"])[b"grpc-status"] == b"13"

    async def missing_next(spec: GrpcMethodSpec, ctx: GrpcContext, call_next: Callable[[], Awaitable[None]]) -> None:
        _ = (spec, ctx, call_next)

    miss_registry = GrpcServiceRegistry(interceptors=[missing_next])
    miss_registry.register(counted)
    handler_calls = 0
    miss_events, _ = await _run_asgi(
        miss_registry,
        path="/vertebra.ops.OpService/Counted",
        body=encode_lpm_frame(encode_msgpack_bytes(_PingReq(value="x"))),
    )
    assert handler_calls == 0
    assert dict(miss_events[-1]["headers"])[b"grpc-status"] == b"13"

    async def crash_int(spec: GrpcMethodSpec, ctx: GrpcContext, call_next: Callable[[], Awaitable[None]]) -> None:
        raise RuntimeError("secret-interceptor-token")

    crash_registry = GrpcServiceRegistry(interceptors=[crash_int])
    crash_registry.register(counted)
    crash_events, _ = await _run_asgi(
        crash_registry,
        path="/vertebra.ops.OpService/Counted",
        body=encode_lpm_frame(encode_msgpack_bytes(_PingReq(value="x"))),
    )
    crash_trailers = dict(crash_events[-1]["headers"])
    assert crash_trailers[b"grpc-status"] == b"13"
    assert crash_trailers[b"grpc-message"] == b"internal%20server%20error"


async def test_plugin_forwards_compression_toggle_interceptors_and_mount_prefix_resolution() -> None:
    """GrpcPlugin disables gzip when compression=False, strips mount_prefix safely, and rejects registry conflicts."""
    seen_interceptor = False

    async def mark(spec: GrpcMethodSpec, ctx: GrpcContext, call_next: Callable[[], Awaitable[None]]) -> None:
        nonlocal seen_interceptor
        seen_interceptor = True
        await call_next()

    @grpc_method(service="ZipService", package="vertebra.zip")
    async def echo(req: _PingReq) -> _PingResp:
        return _PingResp(value=req.value)

    plugin = GrpcPlugin(
        handlers=[echo],
        mount_prefix="/grpc",
        compression=False,
        interceptors=[mark],
    )
    assert plugin.registry.compression is False

    req_body = encode_lpm_frame(encode_msgpack_bytes(_PingReq(value="plain")))

    prefixed_events, prefixed_scope = await _run_asgi(
        plugin.registry,
        path="/grpc/vertebra.zip.ZipService/Echo",
        root_path="/grpc",
        body=req_body,
        headers=[(b"grpc-accept-encoding", b"gzip, identity")],
    )
    assert seen_interceptor is True
    assert prefixed_scope["path"] == "/grpc/vertebra.zip.ZipService/Echo"
    assert b"grpc-encoding" not in dict(prefixed_events[0]["headers"])
    raw_body = b"".join(e["body"] for e in prefixed_events if e["type"] == "http.response.body")
    assert raw_body[0] == 0
    assert decode_msgpack(decode_lpm_frames(raw_body)[0], type=_PingResp) == _PingResp(value="plain")

    relative_events, _ = await _run_asgi(
        plugin.registry,
        path="/vertebra.zip.ZipService/Echo",
        root_path="/grpc",
        body=req_body,
    )
    assert dict(relative_events[-1]["headers"])[b"grpc-status"] == b"0"

    boundary_events, _ = await _run_asgi(
        plugin.registry,
        path="/grpc2/vertebra.zip.ZipService/Echo",
        root_path="/grpc",
        body=req_body,
    )
    assert dict(boundary_events[-1]["headers"])[b"grpc-status"] == b"12"

    with pytest.raises(ValueError, match="not both"):
        GrpcPlugin(GrpcServiceRegistry(), compression=False)
    with pytest.raises(ValueError, match="not both"):
        GrpcPlugin(GrpcServiceRegistry(), interceptors=[mark])
