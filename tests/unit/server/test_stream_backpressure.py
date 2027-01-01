"""Stream queue depth configuration, SHM backpressure pacing, and disconnect cancellation."""

import asyncio
import contextlib
import logging
from collections.abc import AsyncIterator
from typing import Any, cast

import click
import pytest

from vertebra import get
from vertebra._vertebra import (
    STREAM_FLAG_ERROR,
    STREAM_FLAG_FINAL,
    STREAM_FLAG_HEADERS_SENT,
    STREAM_FLAG_STREAMING,
    STREAM_FLAG_TRAILERS,
    Request,
    Response,
)
from vertebra.cli.launch import ServerLaunchEnv, server_options
from vertebra.framework.app import Vertebra
from vertebra.framework.middleware.pipeline import NextHandler
from vertebra.server.dispatch.batch import compile_worker_middleware_pipeline, run_worker_middleware_request
from vertebra.server.dispatch.exceptions import ExceptionDispatchContext
from vertebra.server.dispatch.handlers import compile_handler_table
from vertebra.server.responses import streaming as streaming_mod
from vertebra.server.responses.streaming import _stream_async_iterable


@pytest.mark.parametrize(
    ("depth", "expected_env"),
    [
        pytest.param(None, None, id="default-omitted"),
        pytest.param(1, "1", id="min-depth-1"),
        pytest.param(128, "128", id="custom-depth-128"),
    ],
)
def test_server_launch_env_stream_queue_depth(depth: int | None, expected_env: str | None) -> None:
    """ServerLaunchEnv propagates valid stream_queue_depth values to VERTEBRA_STREAM_QUEUE_DEPTH."""
    launch = ServerLaunchEnv(app_path="app:app", host="127.0.0.1", port=8000, stream_queue_depth=depth)
    env = launch.to_environ(base={})
    assert env.get("VERTEBRA_STREAM_QUEUE_DEPTH") == expected_env


@pytest.mark.parametrize("bad_depth", [0, -1, -64])
def test_server_launch_env_rejects_nonpositive_stream_queue_depth(bad_depth: int) -> None:
    """ServerLaunchEnv rejects stream_queue_depth values below 1."""
    with pytest.raises(ValueError, match="stream_queue_depth must be >= 1"):
        ServerLaunchEnv(app_path="app:app", host="127.0.0.1", port=8000, stream_queue_depth=bad_depth)


def test_server_options_exposes_stream_queue_depth_option() -> None:
    """The shared server_options decorator includes --stream-queue-depth."""

    @click.command()
    @server_options
    def _dummy(**kwargs: Any) -> Any:
        return kwargs["stream_queue_depth"]

    option_names = {opt.name for opt in _dummy.params}
    assert "stream_queue_depth" in option_names


async def test_stream_async_iterable_waits_for_shm_credit_before_pulling_next_item(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_stream_async_iterable awaits SHM credit before pulling the next generator item."""
    loop = asyncio.get_running_loop()
    produced: list[int] = []
    submitted: list[bytes] = []
    pending_fut: asyncio.Future[None] | None = None
    credit_budget = 2

    def fake_register(request_id: int, reg_loop: Any, task: Any) -> None:
        assert request_id == 42
        assert reg_loop is loop
        assert task is not None

    def fake_wait_credit(request_id: int, wait_loop: Any) -> asyncio.Future[None] | None:
        nonlocal pending_fut
        assert request_id == 42
        if credit_budget > 0:
            return None
        created = cast("asyncio.Future[None]", wait_loop.create_future())
        pending_fut = created
        return created

    def fake_submit(
        request_id: int,
        status: int,
        flags: int,
        headers: Any,
        body: bytes,
    ) -> None:
        nonlocal credit_budget
        if body:
            credit_budget -= 1
            submitted.append(bytes(body))

    def fake_unregister(request_id: int) -> None:
        assert request_id == 42

    monkeypatch.setattr(streaming_mod, "is_shm_transport", lambda: True)
    monkeypatch.setattr(streaming_mod, "stream_register_async", fake_register)
    monkeypatch.setattr(streaming_mod, "stream_wait_credit", fake_wait_credit)
    monkeypatch.setattr(streaming_mod, "stream_unregister", fake_unregister)
    monkeypatch.setattr(streaming_mod, "stream_is_closed", lambda _rid: False)
    monkeypatch.setattr(streaming_mod, "submit_stream_frame", fake_submit)

    async def _gen() -> AsyncIterator[bytes]:
        for idx in range(5):
            produced.append(idx)
            yield f"chunk-{idx}".encode()

    task = asyncio.create_task(
        streaming_mod._stream_async_iterable(42, 200, [(b"content-type", b"text/plain")], _gen())
    )
    await asyncio.sleep(0.02)

    assert produced == [0, 1]
    assert submitted == [b"chunk-0", b"chunk-1"]
    assert pending_fut is not None

    for expected_idx in range(2, 5):
        credit_budget = 1
        assert pending_fut is not None
        fut = pending_fut
        pending_fut = None
        if not fut.done():
            fut.set_result(None)
        await asyncio.sleep(0.01)
        assert produced == list(range(expected_idx + 1))

    if pending_fut is not None and not pending_fut.done():
        credit_budget = 1
        pending_fut.set_result(None)

    await asyncio.wait_for(task, timeout=1.0)
    assert submitted == [b"chunk-0", b"chunk-1", b"chunk-2", b"chunk-3", b"chunk-4"]


@pytest.mark.parametrize(
    ("peer_closed", "expect_error_frame"),
    [
        pytest.param(True, False, id="peer-disconnect-suppresses-error-frame"),
        pytest.param(False, True, id="server-cancel-emits-error-frame"),
    ],
)
async def test_stream_async_iterable_cancel_closes_generator_and_respects_peer_close(
    monkeypatch: pytest.MonkeyPatch,
    peer_closed: bool,
    expect_error_frame: bool,
) -> None:
    """Cancelling an SHM streaming task closes its async generator and skips error frames after disconnect."""
    closed_called = asyncio.Event()
    frames: list[int] = []

    def fake_submit(
        request_id: int,
        status: int,
        flags: int,
        headers: Any,
        body: bytes,
    ) -> None:
        frames.append(flags)

    monkeypatch.setattr(streaming_mod, "is_shm_transport", lambda: True)
    monkeypatch.setattr(streaming_mod, "stream_register_async", lambda _r, _l, _t: None)
    monkeypatch.setattr(streaming_mod, "stream_wait_credit", lambda _r, _l: None)
    monkeypatch.setattr(streaming_mod, "stream_unregister", lambda _r: None)
    monkeypatch.setattr(streaming_mod, "stream_is_closed", lambda _r: peer_closed)
    monkeypatch.setattr(streaming_mod, "submit_stream_frame", fake_submit)

    async def _gen() -> AsyncIterator[bytes]:
        try:
            yield b"first"
            await asyncio.sleep(10.0)
        finally:
            closed_called.set()

    task = asyncio.create_task(
        streaming_mod._stream_async_iterable(99, 200, [(b"content-type", b"text/plain")], _gen())
    )
    await asyncio.sleep(0.02)
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await asyncio.wait_for(task, timeout=1.0)

    assert closed_called.is_set()
    assert frames[0] == (STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT)
    has_error = any((f & STREAM_FLAG_ERROR) != 0 for f in frames)
    has_final = any((f & STREAM_FLAG_FINAL) != 0 for f in frames)
    assert has_error is expect_error_frame
    assert not has_final


async def test_cancelled_middleware_wrapped_stream_closes_async_generator() -> None:
    """Cancelling an in-flight middleware request before stream flush closes its underlying async generator."""
    entered_mw = asyncio.Event()
    closed_called = asyncio.Event()

    @get("/slow-stream")
    async def slow_stream() -> AsyncIterator[bytes]:
        async def _gen() -> AsyncIterator[bytes]:
            try:
                yield b"first"
                await asyncio.sleep(10.0)
            finally:
                closed_called.set()

        gen = _gen()
        await anext(gen)
        return gen

    app = Vertebra(route_handlers=[slow_stream])
    compiled = compile_handler_table(app._handlers)
    hid = next(iter(compiled))

    async def holding_mw(request: Request, call_next: NextHandler) -> Response:
        resp = await call_next(request)
        entered_mw.set()
        await asyncio.sleep(10.0)
        return resp

    pipeline = compile_worker_middleware_pipeline([holding_mw], compiled, ExceptionDispatchContext(), None)
    req = Request.from_parts("GET", "/slow-stream", handler_id=hid, request_id=913)
    task = asyncio.create_task(run_worker_middleware_request(pipeline, req, ExceptionDispatchContext(), lambda _: None))
    await asyncio.wait_for(entered_mw.wait(), timeout=2.0)
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await asyncio.wait_for(task, timeout=2.0)

    assert closed_called.is_set()


type Frame = tuple[int, int, int, list[tuple[bytes, bytes]] | None, bytes]


class _TrailingBody:
    """Async body iterator that exposes trailer pairs after its chunks."""

    def __init__(self, chunks: list[bytes], trailers: list[tuple[bytes, bytes]] | None) -> None:
        self._chunks = chunks
        if trailers is not None:
            self.trailers = trailers

    def __aiter__(self) -> AsyncIterator[bytes]:
        return self._generate()

    async def _generate(self) -> AsyncIterator[bytes]:
        for chunk in self._chunks:
            yield chunk


async def _collect(body: _TrailingBody) -> list[Frame]:
    frames: list[Frame] = []

    def _submit(
        request_id: int,
        status: int,
        flags: int,
        headers: list[tuple[bytes, bytes]] | None,
        chunk: bytes,
    ) -> None:
        frames.append((request_id, status, flags, headers, bytes(chunk)))

    await _stream_async_iterable(7, 200, [(b"content-type", b"text/plain")], body, stream_submitter=_submit)
    return frames


@pytest.mark.parametrize(
    ("trailers", "expected_last"),
    [
        pytest.param(None, (7, 200, STREAM_FLAG_STREAMING | STREAM_FLAG_FINAL, None, b""), id="no-trailers"),
        pytest.param(
            [(b"grpc-status", b"0"), (b"x-checksum", b"abc")],
            (
                7,
                200,
                STREAM_FLAG_STREAMING | STREAM_FLAG_TRAILERS | STREAM_FLAG_FINAL,
                [(b"grpc-status", b"0"), (b"x-checksum", b"abc")],
                b"",
            ),
            id="trailers",
        ),
        pytest.param([], (7, 200, STREAM_FLAG_STREAMING | STREAM_FLAG_FINAL, None, b""), id="empty-trailers"),
    ],
)
async def test_async_stream_final_frame_reflects_trailers(
    trailers: list[tuple[bytes, bytes]] | None,
    expected_last: Frame,
) -> None:
    frames = await _collect(_TrailingBody([b"one", b"two"], trailers))

    assert frames[0] == (
        7,
        200,
        STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT,
        [(b"content-type", b"text/plain")],
        b"",
    )
    assert [frame[4] for frame in frames[1:-1]] == [b"one", b"two"]
    assert frames[-1] == expected_last


def test_collect_sync_stream_bytes_logs_close_failure(caplog: pytest.LogCaptureFixture) -> None:
    """Raising close() on a sync stream iterator logs at DEBUG without masking the body."""

    class _BadCloseIter:
        def __init__(self) -> None:
            self._done = False

        def __iter__(self) -> "_BadCloseIter":
            return self

        def __next__(self) -> bytes:
            if self._done:
                raise StopIteration
            self._done = True
            return b"payload"

        def close(self) -> None:
            msg = "sync close boom"
            raise RuntimeError(msg)

    with caplog.at_level(logging.DEBUG, logger="vertebra.server.responses.streaming"):
        data = streaming_mod.collect_sync_stream_bytes(_BadCloseIter())

    assert data == b"payload"
    assert any(
        record.levelno == logging.DEBUG and "Failed to close sync stream" in record.getMessage()
        for record in caplog.records
    )


async def test_collect_async_stream_bytes_logs_aclose_failure(caplog: pytest.LogCaptureFixture) -> None:
    """Raising aclose() on an async stream iterator logs at DEBUG without masking the body."""

    class _BadAcloseIter:
        def __init__(self) -> None:
            self._done = False

        def __aiter__(self) -> "_BadAcloseIter":
            return self

        async def __anext__(self) -> bytes:
            if self._done:
                raise StopAsyncIteration
            self._done = True
            return b"async-payload"

        async def aclose(self) -> None:
            msg = "async close boom"
            raise RuntimeError(msg)

    with caplog.at_level(logging.DEBUG, logger="vertebra.server.responses.streaming"):
        data = await streaming_mod.collect_async_stream_bytes(_BadAcloseIter())

    assert data == b"async-payload"
    assert any(
        record.levelno == logging.DEBUG and "Failed to async-close stream" in record.getMessage()
        for record in caplog.records
    )


def test_notify_direct_error_logs_hook_failure_at_warning(caplog: pytest.LogCaptureFixture) -> None:
    """Raising on_direct_error hook logs at WARNING with exc_info instead of failing silently."""

    class _BadErrorHook:
        def __call__(self, response: Any, _request: Any) -> Any:
            return response

        def on_direct_error(self, _request: Any, _exc: BaseException) -> None:
            msg = "error hook boom"
            raise RuntimeError(msg)

    ctx = ExceptionDispatchContext(before_send=(_BadErrorHook(),))
    req = Request.from_parts("GET", "/err", request_id=77)
    with caplog.at_level(logging.WARNING, logger="vertebra.server.responses.streaming"):
        streaming_mod._notify_direct_error(ctx, req, ValueError("stream err"))

    records = [r for r in caplog.records if r.levelno == logging.WARNING and "on_direct_error hook" in r.getMessage()]
    assert len(records) == 1
    assert records[0].exc_info is not None
