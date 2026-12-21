"""Unit tests for ASGI pre-yield disconnect cancellation, single receive ownership, and deadline precedence."""

import asyncio
import inspect
import logging
from collections.abc import AsyncIterator
from typing import Any

import msgspec
import pytest

import vertebra.extensions.grpc.registry as grpc_registry_mod
from vertebra.extensions.grpc import (
    GrpcServiceRegistry,
    decode_lpm_frames,
    encode_lpm_frame,
    grpc_method,
)
from vertebra.utils.serializers import decode_msgpack, encode_msgpack_bytes


class _StreamReq(msgspec.Struct, gc=False):
    value: str


class _StreamResp(msgspec.Struct, gc=False):
    value: str


class _TrackedAsyncGen:
    """Async iterator wrapper recording exact aclose() call count and producer lifecycle."""

    def __init__(self, inner: AsyncIterator[_StreamResp]) -> None:
        self._inner = inner
        self.close_calls = 0

    def __aiter__(self) -> "_TrackedAsyncGen":
        return self

    async def __anext__(self) -> _StreamResp:
        return await anext(self._inner)

    async def aclose(self) -> None:
        self.close_calls += 1
        aclose = getattr(self._inner, "aclose", None)
        if callable(aclose):
            await aclose()


async def test_asgi_server_stream_cancels_producer_before_first_yield_without_sending_status() -> None:
    """Peer disconnect before first yield cancels producer, closes generator once, and emits no status."""
    entered = asyncio.Event()
    gate = asyncio.Event()
    finally_runs = 0
    tracked_holders: list[_TrackedAsyncGen] = []

    @grpc_method(service="DiscService", package="vertebra.disc")
    async def wait_first(req: _StreamReq) -> AsyncIterator[_StreamResp]:
        async def _gen() -> AsyncIterator[_StreamResp]:
            nonlocal finally_runs
            entered.set()
            try:
                await gate.wait()
                yield _StreamResp(value=req.value)
            finally:
                finally_runs += 1

        wrapped = _TrackedAsyncGen(_gen())
        tracked_holders.append(wrapped)
        return wrapped

    registry = GrpcServiceRegistry()
    registry.register(wait_first)

    body = encode_lpm_frame(encode_msgpack_bytes(_StreamReq(value="hold")))
    disconnect_ev = asyncio.Event()
    delivered = False
    sent: list[dict[str, Any]] = []
    baseline_tasks = set(asyncio.all_tasks())

    async def receive() -> dict[str, Any]:
        nonlocal delivered
        if not delivered:
            delivered = True
            return {"type": "http.request", "body": body, "more_body": False}
        await disconnect_ev.wait()
        return {"type": "http.disconnect"}

    async def send(event: dict[str, Any]) -> None:
        sent.append(event)

    scope = {
        "type": "http",
        "method": "POST",
        "path": "/vertebra.disc.DiscService/WaitFirst",
        "headers": [(b"content-type", b"application/grpc+msgpack")],
    }
    call_task = asyncio.create_task(registry.handle_asgi(scope, receive, send))
    await asyncio.wait_for(entered.wait(), 2.0)
    disconnect_ev.set()
    await asyncio.wait_for(call_task, 2.0)

    assert finally_runs == 1
    assert tracked_holders[0].close_calls == 1
    assert sent == []
    assert set(asyncio.all_tasks()) == baseline_tasks


async def test_asgi_midstream_disconnect_and_external_cancellation_cleanup() -> None:
    """Midstream disconnect emits no trailers after close; external cancellation propagates after closing once."""
    first_sent = asyncio.Event()
    gate = asyncio.Event()
    tracked_holders: list[_TrackedAsyncGen] = []

    @grpc_method(service="DiscService", package="vertebra.disc")
    async def one_then_wait(req: _StreamReq) -> AsyncIterator[_StreamResp]:
        async def _gen() -> AsyncIterator[_StreamResp]:
            yield _StreamResp(value=f"first:{req.value}")
            await gate.wait()
            yield _StreamResp(value="second")

        wrapped = _TrackedAsyncGen(_gen())
        tracked_holders.append(wrapped)
        return wrapped

    registry = GrpcServiceRegistry()
    registry.register(one_then_wait)

    body = encode_lpm_frame(encode_msgpack_bytes(_StreamReq(value="m")))
    disconnect_ev = asyncio.Event()
    delivered = False
    sent: list[dict[str, Any]] = []

    async def receive() -> dict[str, Any]:
        nonlocal delivered
        if not delivered:
            delivered = True
            return {"type": "http.request", "body": body, "more_body": False}
        await disconnect_ev.wait()
        return {"type": "http.disconnect"}

    async def send(event: dict[str, Any]) -> None:
        sent.append(event)
        if event["type"] == "http.response.body":
            first_sent.set()

    scope = {
        "type": "http",
        "method": "POST",
        "path": "/vertebra.disc.DiscService/OneThenWait",
        "headers": [(b"content-type", b"application/grpc+msgpack")],
    }
    task = asyncio.create_task(registry.handle_asgi(scope, receive, send))
    await asyncio.wait_for(first_sent.wait(), 2.0)
    disconnect_ev.set()
    await asyncio.wait_for(task, 2.0)

    assert tracked_holders[0].close_calls == 1
    assert [e["type"] for e in sent] == ["http.response.start", "http.response.body"]

    first_sent.clear()
    delivered = False
    sent2: list[dict[str, Any]] = []
    never_disconnect = asyncio.Event()

    async def receive_open() -> dict[str, Any]:
        nonlocal delivered
        if not delivered:
            delivered = True
            return {"type": "http.request", "body": body, "more_body": False}
        await never_disconnect.wait()
        return {"type": "http.disconnect"}

    async def send2(event: dict[str, Any]) -> None:
        sent2.append(event)
        if event["type"] == "http.response.body":
            first_sent.set()

    ext_task = asyncio.create_task(registry.handle_asgi(scope, receive_open, send2))
    await asyncio.wait_for(first_sent.wait(), 2.0)
    ext_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await ext_task
    assert tracked_holders[1].close_calls == 1
    assert not any(e["type"] == "http.response.trailers" for e in sent2)


async def test_input_stream_uses_single_receive_owner_and_cancels_on_disconnect() -> None:
    """Bidi streams keep a single receive reader, never overlap calls, and cancel before first yield on disconnect."""
    active_readers = 0
    max_concurrent_readers = 0
    handler_saw_first = asyncio.Event()
    gate = asyncio.Event()
    finally_runs = 0

    @grpc_method(service="DiscService", package="vertebra.disc")
    async def bidi_wait(stream: AsyncIterator[_StreamReq]) -> AsyncIterator[_StreamResp]:
        nonlocal finally_runs
        try:
            async for item in stream:
                _ = item
                handler_saw_first.set()
                await gate.wait()
                yield _StreamResp(value="never")
        finally:
            finally_runs += 1

    registry = GrpcServiceRegistry()
    registry.register(bidi_wait)

    first_chunk = encode_lpm_frame(encode_msgpack_bytes(_StreamReq(value="one")))
    disconnect_ev = asyncio.Event()
    stage = 0
    sent: list[dict[str, Any]] = []

    async def receive() -> dict[str, Any]:
        nonlocal active_readers, max_concurrent_readers, stage
        active_readers += 1
        max_concurrent_readers = max(max_concurrent_readers, active_readers)
        try:
            if stage == 0:
                stage = 1
                return {"type": "http.request", "body": first_chunk, "more_body": True}
            await disconnect_ev.wait()
            return {"type": "http.disconnect"}
        finally:
            active_readers -= 1

    async def send(event: dict[str, Any]) -> None:
        sent.append(event)

    scope = {
        "type": "http",
        "method": "POST",
        "path": "/vertebra.disc.DiscService/BidiWait",
        "headers": [(b"content-type", b"application/grpc+msgpack")],
    }
    task = asyncio.create_task(registry.handle_asgi(scope, receive, send))
    await asyncio.wait_for(handler_saw_first.wait(), 2.0)
    disconnect_ev.set()
    await asyncio.wait_for(task, 2.0)

    assert max_concurrent_readers == 1
    assert finally_runs == 1
    assert sent == []


async def test_deadline_precedence_over_untriggered_disconnect() -> None:
    """When grpc-timeout expires before peer disconnect, DEADLINE_EXCEEDED trailers are emitted cleanly."""
    gate = asyncio.Event()

    @grpc_method(service="DiscService", package="vertebra.disc")
    async def slow_unary(req: _StreamReq) -> _StreamResp:
        await gate.wait()
        return _StreamResp(value=req.value)

    registry = GrpcServiceRegistry()
    registry.register(slow_unary)

    body = encode_lpm_frame(encode_msgpack_bytes(_StreamReq(value="slow")))
    delivered = False
    never_disconnect = asyncio.Event()
    sent: list[dict[str, Any]] = []

    async def receive() -> dict[str, Any]:
        nonlocal delivered
        if not delivered:
            delivered = True
            return {"type": "http.request", "body": body, "more_body": False}
        await never_disconnect.wait()
        return {"type": "http.disconnect"}

    async def send(event: dict[str, Any]) -> None:
        sent.append(event)

    scope = {
        "type": "http",
        "method": "POST",
        "path": "/vertebra.disc.DiscService/SlowUnary",
        "headers": [
            (b"content-type", b"application/grpc+msgpack"),
            (b"grpc-timeout", b"30m"),
        ],
    }
    await asyncio.wait_for(registry.handle_asgi(scope, receive, send), 2.0)
    assert dict(sent[-1]["headers"])[b"grpc-status"] == b"4"


async def test_failing_receive_cancels_stream_promptly_and_logs_error(caplog: pytest.LogCaptureFixture) -> None:
    """A failing ASGI receive() logs the error, cancels work_task, and exits without deadlocking."""
    finally_runs = 0

    @grpc_method(service="DiscService", package="vertebra.disc")
    async def bidi_consume(stream: AsyncIterator[_StreamReq]) -> AsyncIterator[_StreamResp]:
        nonlocal finally_runs
        try:
            async for item in stream:
                yield _StreamResp(value=item.value)
        finally:
            finally_runs += 1

    registry = GrpcServiceRegistry()
    registry.register(bidi_consume)

    sent: list[dict[str, Any]] = []

    async def failing_receive() -> dict[str, Any]:
        raise RuntimeError("receive transport boom")

    async def send(event: dict[str, Any]) -> None:
        sent.append(event)

    scope = {
        "type": "http",
        "method": "POST",
        "path": "/vertebra.disc.DiscService/BidiConsume",
        "headers": [(b"content-type", b"application/grpc+msgpack")],
    }
    with caplog.at_level(logging.ERROR, logger="vertebra.extensions.grpc.registry"):
        await asyncio.wait_for(registry.handle_asgi(scope, failing_receive, send), 2.0)

    assert finally_runs == 1
    assert sent == []
    assert any("receive transport boom" in rec.getMessage() or rec.exc_info is not None for rec in caplog.records)


async def test_server_speaks_first_bidi_stream_yields_before_client_frame() -> None:
    """Bidi handlers that yield before reading client frames never deadlock waiting on the first frame."""
    greeting_seen = asyncio.Event()

    @grpc_method(service="DiscService", package="vertebra.disc")
    async def greet_then_echo(stream: AsyncIterator[_StreamReq]) -> AsyncIterator[_StreamResp]:
        yield _StreamResp(value="hello-first")
        async for item in stream:
            yield _StreamResp(value=f"echo:{item.value}")

    registry = GrpcServiceRegistry()
    registry.register(greet_then_echo)

    client_frame = encode_lpm_frame(encode_msgpack_bytes(_StreamReq(value="world")))
    stage = 0
    never_disconnect = asyncio.Event()
    sent: list[dict[str, Any]] = []

    async def receive() -> dict[str, Any]:
        nonlocal stage
        if stage == 0:
            await asyncio.wait_for(greeting_seen.wait(), 2.0)
            stage = 1
            return {"type": "http.request", "body": client_frame, "more_body": False}
        await never_disconnect.wait()
        return {"type": "http.disconnect"}

    async def send(event: dict[str, Any]) -> None:
        sent.append(event)
        if event["type"] == "http.response.body" and event.get("body"):
            greeting_seen.set()

    scope = {
        "type": "http",
        "method": "POST",
        "path": "/vertebra.disc.DiscService/GreetThenEcho",
        "headers": [(b"content-type", b"application/grpc+msgpack")],
    }
    await asyncio.wait_for(registry.handle_asgi(scope, receive, send), 2.0)

    assert dict(sent[-1]["headers"])[b"grpc-status"] == b"0"
    raw = b"".join(e["body"] for e in sent if e["type"] == "http.response.body")
    decoded = [decode_msgpack(frame, type=_StreamResp).value for frame in decode_lpm_frames(raw)]
    assert decoded == ["hello-first", "echo:world"]


@pytest.mark.parametrize(
    ("root_path", "path"),
    [
        ("/", "/grpc/vertebra.disc.DiscService/Ping"),
        ("/custom", "/custom/vertebra.disc.DiscService/Ping"),
    ],
)
async def test_root_path_slash_preserves_mount_prefix_fallback(root_path: str, path: str) -> None:
    """ASGI root_path='/' does not suppress mount_prefix stripping while explicit root_path takes precedence."""

    @grpc_method(service="DiscService", package="vertebra.disc")
    async def ping(req: _StreamReq) -> _StreamResp:
        return _StreamResp(value=f"pong:{req.value}")

    registry = GrpcServiceRegistry(mount_prefix="/grpc")
    registry.register(ping)

    body = encode_lpm_frame(encode_msgpack_bytes(_StreamReq(value="ok")))
    delivered = False
    waiter = asyncio.Event()
    sent: list[dict[str, Any]] = []

    async def receive() -> dict[str, Any]:
        nonlocal delivered
        if not delivered:
            delivered = True
            return {"type": "http.request", "body": body, "more_body": False}
        await waiter.wait()
        return {"type": "http.disconnect"}

    async def send(event: dict[str, Any]) -> None:
        sent.append(event)

    scope = {
        "type": "http",
        "method": "POST",
        "root_path": root_path,
        "path": path,
        "headers": [(b"content-type", b"application/grpc+msgpack")],
    }
    await registry.handle_asgi(scope, receive, send)
    assert dict(sent[-1]["headers"])[b"grpc-status"] == b"0"
    raw = b"".join(e["body"] for e in sent if e["type"] == "http.response.body")
    assert decode_msgpack(decode_lpm_frames(raw)[0], type=_StreamResp).value == "pong:ok"


@pytest.mark.parametrize("extra_headers", [[], [(b"grpc-timeout", b"5S")]])
async def test_fast_unary_rpc_executes_without_spawning_tasks(
    monkeypatch: pytest.MonkeyPatch,
    extra_headers: list[tuple[bytes, bytes]],
) -> None:
    """Fast unary RPCs execute directly in the current task without spawning work or receive tasks."""

    @grpc_method(service="FastService", package="vertebra.fast")
    async def echo(req: _StreamReq) -> _StreamResp:
        return _StreamResp(value=f"fast:{req.value}")

    registry = GrpcServiceRegistry()
    registry.register(echo)

    spawned_tasks = 0
    orig_create_task = asyncio.create_task

    def _counting_create_task(*args: Any, **kwargs: Any) -> asyncio.Task[Any]:
        nonlocal spawned_tasks
        spawned_tasks += 1
        return orig_create_task(*args, **kwargs)

    monkeypatch.setattr(asyncio, "create_task", _counting_create_task)

    body = encode_lpm_frame(encode_msgpack_bytes(_StreamReq(value="hi")))
    sent: list[dict[str, Any]] = []

    async def receive() -> dict[str, Any]:
        return {"type": "http.request", "body": body, "more_body": False}

    async def send(event: dict[str, Any]) -> None:
        sent.append(event)

    scope = {
        "type": "http",
        "method": "POST",
        "path": "/vertebra.fast.FastService/Echo",
        "headers": [(b"content-type", b"application/grpc+msgpack"), *extra_headers],
    }
    await registry.handle_asgi(scope, receive, send)

    assert spawned_tasks == 0
    assert dict(sent[-1]["headers"])[b"grpc-status"] == b"0"
    raw = b"".join(e["body"] for e in sent if e["type"] == "http.response.body")
    assert decode_msgpack(decode_lpm_frames(raw)[0], type=_StreamResp).value == "fast:hi"


async def test_slow_unary_rpc_cancels_cleanly_on_disconnect() -> None:
    """Slow unary RPCs engage disconnect watching on suspension and cancel cleanly without leaking tasks."""
    entered = asyncio.Event()
    gate = asyncio.Event()
    finally_runs = 0

    @grpc_method(service="SlowService", package="vertebra.slow")
    async def slow_echo(req: _StreamReq) -> _StreamResp:
        nonlocal finally_runs
        entered.set()
        try:
            await gate.wait()
            return _StreamResp(value=req.value)
        finally:
            finally_runs += 1

    registry = GrpcServiceRegistry()
    registry.register(slow_echo)

    body = encode_lpm_frame(encode_msgpack_bytes(_StreamReq(value="wait")))
    disconnect_ev = asyncio.Event()
    delivered = False
    sent: list[dict[str, Any]] = []
    baseline_tasks = set(asyncio.all_tasks())

    async def receive() -> dict[str, Any]:
        nonlocal delivered
        if not delivered:
            delivered = True
            return {"type": "http.request", "body": body, "more_body": False}
        await disconnect_ev.wait()
        return {"type": "http.disconnect"}

    async def send(event: dict[str, Any]) -> None:
        sent.append(event)

    scope = {
        "type": "http",
        "method": "POST",
        "path": "/vertebra.slow.SlowService/SlowEcho",
        "headers": [(b"content-type", b"application/grpc+msgpack")],
    }
    call_task = asyncio.create_task(registry.handle_asgi(scope, receive, send))
    await asyncio.wait_for(entered.wait(), 2.0)
    disconnect_ev.set()
    await asyncio.wait_for(call_task, 2.0)

    assert finally_runs == 1
    assert sent == []
    assert set(asyncio.all_tasks()) == baseline_tasks


async def test_direct_driven_unary_handle_asgi_promotes_task_for_timeout_and_disconnect() -> None:
    """Direct-driven handle_asgi (current_task() is None) promotes before asyncio.timeout() and watches disconnect."""
    entered = asyncio.Event()
    gate = asyncio.Event()
    cancelled = False
    observed_initial_task: list[asyncio.Task[Any] | None] = []

    @grpc_method(service="DirectService", package="vertebra.direct")
    async def wait_with_timeout(req: _StreamReq) -> _StreamResp:
        nonlocal cancelled
        async with asyncio.timeout(5.0):
            entered.set()
            try:
                await gate.wait()
            except asyncio.CancelledError:
                cancelled = True
                raise
        return _StreamResp(value=req.value)

    registry = GrpcServiceRegistry()
    registry.register(wait_with_timeout)

    body = encode_lpm_frame(encode_msgpack_bytes(_StreamReq(value="direct")))
    disconnect_ev = asyncio.Event()
    delivered = False
    sent: list[dict[str, Any]] = []

    async def receive() -> dict[str, Any]:
        nonlocal delivered
        if not delivered:
            delivered = True
            return {"type": "http.request", "body": body, "more_body": False}
        await disconnect_ev.wait()
        return {"type": "http.disconnect"}

    async def send(event: dict[str, Any]) -> None:
        sent.append(event)

    scope = {
        "type": "http",
        "method": "POST",
        "path": "/vertebra.direct.DirectService/WaitWithTimeout",
        "headers": [(b"content-type", b"application/grpc+msgpack"), (b"grpc-timeout", b"5S")],
    }

    loop = asyncio.get_running_loop()
    promoted: asyncio.Future[asyncio.Task[None]] = loop.create_future()

    def _step_outside_task() -> None:
        observed_initial_task.append(asyncio.current_task())
        coro = registry.handle_asgi(scope, receive, send)
        try:
            first_yield = coro.send(None)
        except StopIteration:
            promoted.set_exception(AssertionError("expected promotion yield"))
            return

        async def _resume() -> None:
            await grpc_registry_mod._ResumedCoroutine(coro, first_yield)

        promoted.set_result(loop.create_task(_resume()))

    loop.call_soon(_step_outside_task)
    call_task = await asyncio.wait_for(promoted, 2.0)
    assert observed_initial_task == [None]
    await asyncio.wait_for(entered.wait(), 2.0)
    disconnect_ev.set()
    await asyncio.wait_for(call_task, 2.0)
    assert cancelled is True
    assert sent == []


async def test_unary_rpc_uncancels_when_handler_swallows_disconnect_cancellation() -> None:
    """Disconnect cancellation count is cleared in finally even when the handler swallows CancelledError."""
    entered = asyncio.Event()
    gate = asyncio.Event()
    swallowed = False

    @grpc_method(service="SwallowService", package="vertebra.swallow")
    async def swallow_cancel(req: _StreamReq) -> _StreamResp:
        nonlocal swallowed
        entered.set()
        try:
            await gate.wait()
        except asyncio.CancelledError:
            swallowed = True
        return _StreamResp(value=req.value)

    registry = GrpcServiceRegistry()
    registry.register(swallow_cancel)

    body = encode_lpm_frame(encode_msgpack_bytes(_StreamReq(value="x")))
    disconnect_ev = asyncio.Event()
    delivered = False
    sent: list[dict[str, Any]] = []

    async def receive() -> dict[str, Any]:
        nonlocal delivered
        if not delivered:
            delivered = True
            return {"type": "http.request", "body": body, "more_body": False}
        await disconnect_ev.wait()
        return {"type": "http.disconnect"}

    async def send(event: dict[str, Any]) -> None:
        sent.append(event)

    scope = {
        "type": "http",
        "method": "POST",
        "path": "/vertebra.swallow.SwallowService/SwallowCancel",
        "headers": [(b"content-type", b"application/grpc+msgpack")],
    }
    remaining_cancels: list[int] = []

    async def _runner() -> None:
        await registry.handle_asgi(scope, receive, send)
        task = asyncio.current_task()
        assert task is not None
        remaining_cancels.append(task.cancelling())

    call_task = asyncio.create_task(_runner())
    await asyncio.wait_for(entered.wait(), 2.0)
    disconnect_ev.set()
    await asyncio.wait_for(call_task, 2.0)
    assert swallowed is True
    assert remaining_cancels == [0]
    assert sent == []


async def test_run_with_deadline_closes_unawaited_coroutine_on_cancel_during_promotion() -> None:
    """_run_with_deadline closes its unawaited coroutine if cancelled while yielding with no current task."""

    async def _inner() -> int:
        return 1

    inner = _inner()
    loop = asyncio.get_running_loop()
    done: asyncio.Future[bool] = loop.create_future()

    def _drive() -> None:
        outer = grpc_registry_mod._run_with_deadline(inner, loop.time() + 5.0)
        try:
            assert asyncio.current_task() is None
            outer.send(None)
            with pytest.raises(asyncio.CancelledError):
                outer.throw(asyncio.CancelledError())
            done.set_result(True)
        except (AssertionError, RuntimeError, StopIteration, TypeError, ValueError) as exc:
            outer.close()
            done.set_exception(exc)

    loop.call_soon(_drive)
    assert await asyncio.wait_for(done, 2.0) is True
    assert inspect.getcoroutinestate(inner) == inspect.CORO_CLOSED


@pytest.mark.parametrize(
    ("codec", "decoder_attr"),
    [
        ("json", "decode_json"),
        ("msgpack", "decode_msgpack"),
    ],
)
def test_decode_message_propagates_unexpected_runtime_error(
    monkeypatch: pytest.MonkeyPatch,
    codec: str,
    decoder_attr: str,
) -> None:
    """_decode_message propagates unexpected RuntimeError instead of wrapping it as INVALID_ARGUMENT."""

    def _boom(*_args: Any, **_kwargs: Any) -> Any:
        raise RuntimeError("unexpected decoder failure")

    monkeypatch.setattr(grpc_registry_mod, decoder_attr, _boom)
    registry = GrpcServiceRegistry()
    with pytest.raises(RuntimeError, match="unexpected decoder failure"):
        registry._decode_message(b"{}", _StreamReq, codec)


@pytest.mark.parametrize("mode", ["unary", "streaming"])
async def test_asgi_disconnect_plus_external_cancel_propagates_cancelled_error(mode: str) -> None:
    """External task.cancel() concurrent with http.disconnect propagates CancelledError for unary and streaming."""
    entered = asyncio.Event()
    cancelled_in_handler = asyncio.Event()
    gate = asyncio.Event()
    release_handler = asyncio.Event()
    registry = GrpcServiceRegistry()

    if mode == "unary":

        @grpc_method(service="BothCancelService", package="vertebra.disc")
        async def hold_unary(req: _StreamReq) -> _StreamResp:
            entered.set()
            try:
                await gate.wait()
            except asyncio.CancelledError:
                cancelled_in_handler.set()
                await release_handler.wait()
                raise
            return _StreamResp(value=req.value)

        registry.register(hold_unary)
        path = "/vertebra.disc.BothCancelService/HoldUnary"
    else:

        @grpc_method(service="BothCancelService", package="vertebra.disc")
        async def hold_stream(req: _StreamReq) -> AsyncIterator[_StreamResp]:
            async def _gen() -> AsyncIterator[_StreamResp]:
                entered.set()
                try:
                    await gate.wait()
                except asyncio.CancelledError:
                    cancelled_in_handler.set()
                    await release_handler.wait()
                    raise
                yield _StreamResp(value=req.value)

            return _gen()

        registry.register(hold_stream)
        path = "/vertebra.disc.BothCancelService/HoldStream"

    body = encode_lpm_frame(encode_msgpack_bytes(_StreamReq(value="hold")))
    disconnect_ev = asyncio.Event()
    delivered = False
    sent: list[dict[str, Any]] = []

    async def receive() -> dict[str, Any]:
        nonlocal delivered
        if not delivered:
            delivered = True
            return {"type": "http.request", "body": body, "more_body": False}
        await disconnect_ev.wait()
        return {"type": "http.disconnect"}

    async def send(event: dict[str, Any]) -> None:
        sent.append(event)

    scope = {
        "type": "http",
        "method": "POST",
        "path": path,
        "headers": [(b"content-type", b"application/grpc+msgpack")],
    }
    call_task = asyncio.create_task(registry.handle_asgi(scope, receive, send))
    try:
        await asyncio.wait_for(entered.wait(), timeout=5.0)
        disconnect_ev.set()
        await asyncio.wait_for(cancelled_in_handler.wait(), timeout=5.0)
        call_task.cancel()
        release_handler.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(call_task, timeout=5.0)
    finally:
        gate.set()
        disconnect_ev.set()
        release_handler.set()
        if not call_task.done():
            call_task.cancel()
        await asyncio.gather(call_task, return_exceptions=True)
    assert sent == []


async def test_run_with_deadline_outside_task_raises_deadline_exceeded_signal() -> None:
    """_run_with_deadline driven outside an asyncio.Task delegates to a task and raises _DeadlineExceededSignal."""
    never = asyncio.Event()

    async def _hang() -> None:
        await never.wait()

    inner = _hang()
    loop = asyncio.get_running_loop()
    done: asyncio.Future[bool] = loop.create_future()
    outer = grpc_registry_mod._run_with_deadline(inner, loop.time() - 1.0)

    def _step(fut: asyncio.Future[Any] | None = None) -> None:
        if done.done():
            return
        try:
            assert asyncio.current_task() is None
            if fut is None:
                yielded = outer.send(None)
            elif fut.cancelled():
                yielded = outer.throw(asyncio.CancelledError())
            else:
                exc = fut.exception()
                yielded = outer.throw(exc) if exc is not None else outer.send(fut.result())
        except grpc_registry_mod._DeadlineExceededSignal:
            done.set_result(True)
            return
        except (
            AssertionError,
            RuntimeError,
            StopIteration,
            TimeoutError,
            TypeError,
            ValueError,
            asyncio.CancelledError,
        ) as exc:
            outer.close()
            done.set_exception(exc)
            return
        if yielded is None:
            loop.call_soon(_step)
        elif asyncio.isfuture(yielded):
            yielded.add_done_callback(_step)
        else:
            outer.close()
            done.set_exception(AssertionError(f"Unexpected yielded value: {yielded!r}"))

    loop.call_soon(_step)
    try:
        assert await asyncio.wait_for(done, timeout=5.0) is True
    finally:
        outer.close()
        never.set()
    assert inspect.getcoroutinestate(inner) == inspect.CORO_CLOSED
