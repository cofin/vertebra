"""Tests for vertebra.server.worker, vertebra.server.loops, and vertebra.server.mounts.spec."""

import asyncio
import contextlib
import gc
import os
import runpy
import signal
import struct
import sys
import threading
import time
import tracemalloc
import weakref
from collections.abc import AsyncIterator, Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any, cast

import pytest

from tests._support.http import make_request
from vertebra._vertebra import Request, Response, drive_native_batch, init_transport
from vertebra._vertebra import TestResponseSink as _ResponseSink
from vertebra.di import Provider
from vertebra.framework.app import Vertebra
from vertebra.framework.frontend.static import StaticFilesConfig, StaticFilesPlugin
from vertebra.framework.middleware import CORSConfig, NextHandler
from vertebra.framework.routing.router import get, handler_id
from vertebra.framework.telemetry import TelemetryConfig, TelemetryPlugin
from vertebra.server import responses, worker
from vertebra.server import worker as server_worker_module
from vertebra.server.dispatch.batch import (
    _WEBSOCKET_HANDLER_ID,
    _ZPAGES_HANDLER_ID,
    get_worker_executor,
    shutdown_worker_executor,
)
from vertebra.server.gil_audit import GilAuditReport
from vertebra.server.loops import _TASKZ_PROBE_TASK_NAME, EventLoopPool, LoopBackend
from vertebra.server.mounts.middleware import MiddlewareMountRunner
from vertebra.server.mounts.spec import _AsgiMountRunner, _instantiate_mount_runners
from vertebra.server.platform import ZPagesPlugin, ZPagesRegistry
from vertebra.server.protocols.asgi.ws_bridge import (
    OP_BINARY,
    OP_CLOSE,
    OP_OPEN,
    OP_TEXT,
    OUT_TEXT,
    AsgiWebSocketRegistry,
    AsgiWebSocketRequest,
)
from vertebra.server.responses import _JSON_CONTENT_TYPE_COMPACT
from vertebra.server.worker import Worker, WorkerStartupError
from vertebra.server.worker import lifespan as worker_lifespan
from vertebra.supervisor import _worker as worker_module
from vertebra.telemetry.otel import EventLoopRecorder
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import import_app
from vertebra.utils.serializers import decode_json


def test_single_loop_pool_replaces_async_runtime() -> None:
    """Verify EventLoopPool(size=1) executes single and batch coroutines cleanly without AsyncRuntime."""
    pool = EventLoopPool(size=1)

    async def add(a: int, b: int) -> int:
        await asyncio.sleep(0)
        return a + b

    try:
        future = pool.schedule(add(2, 3))
        assert future.result(timeout=2) == 5

        batch_futures = pool.schedule_batch([add(10, 20), add(30, 40)])
        assert [f.result(timeout=2) for f in batch_futures] == [30, 70]
    finally:
        pool.stop()


def test_worker_inline_event_loop_add_reader_drains_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    """Same-thread uvloop add_reader loop drains SHM batches on a single thread and honours max_batches."""
    read_fd, write_fd = os.pipe()
    os.set_blocking(read_fd, False)
    seen_threads: list[int] = []
    pending_batches: list[list[Request]] = [
        [Request.from_parts("GET", "/a", b"", request_id=990, handler_id=1)],
    ]

    async def async_route() -> bytes:
        seen_threads.append(threading.get_ident())
        return b"inline-loop"

    monkeypatch.setattr(worker.runtime, "get_request_notify_fd", lambda: read_fd)
    monkeypatch.setattr(worker.runtime, "resolve_loop_shards", lambda **_kwargs: 1)
    monkeypatch.setattr(worker.runner, "try_get_batch", lambda: pending_batches.pop(0) if pending_batches else None)
    monkeypatch.setattr(worker.runner, "cancel_and_clear_request_sleep", lambda: None)

    w = Worker({1: async_route}, max_batches=1, batch_timeout_ms=10)
    try:
        os.write(write_fd, b"\x01")
        w.run()
        assert seen_threads == [threading.get_ident()]
    finally:
        os.close(read_fd)
        os.close(write_fd)


def test_worker_process_batch_single_root_asgi_dispatches_via_fastpath_wrapper(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify Worker.run passes single_root_asgi.dispatch_app so __vertebra_fastpath__ executes."""

    class _FakeFastPath:
        def __init__(self) -> None:
            self.wrapped_app: Any = None

        async def dispatch(self, *_args: Any, **_kwargs: Any) -> None:
            return None

        def wrap_asgi(self, fallback_app: Any) -> Any:
            async def _wrapped(scope: Any, receive: Any, send: Any) -> None:
                await fallback_app(scope, receive, send)

            self.wrapped_app = _wrapped
            return _wrapped

    class _RootAsgiApp:
        def __init__(self) -> None:
            self.__vertebra_fastpath__ = _FakeFastPath()

        async def __call__(self, scope: Any, _receive: Any, send: Any) -> None:
            if scope["type"] == "lifespan":
                msg = "lifespan not supported"
                raise NotImplementedError(msg)
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"ok", "more_body": False})

    class _RequestBatchStub:
        def __len__(self) -> int:
            return 1

        def __getitem__(self, _index: int) -> Request:
            return make_request(handler_id=0)

        def has_reserved(self) -> bool:
            return False

    app = _RootAsgiApp()
    captured_apps: list[Any] = []

    def _spy_drive_asgi_batch(target_app: Any, batch_obj: Any, **_kwargs: Any) -> None:
        _ = batch_obj
        captured_apps.append(target_app)

    monkeypatch.setattr(worker.runtime, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(worker.runtime, "resolve_loop_shards", lambda **_kwargs: 1)
    monkeypatch.setattr(worker.runner, "get_batch", lambda _timeout: _RequestBatchStub())
    monkeypatch.setattr(worker.runner, "RequestBatch", _RequestBatchStub)
    monkeypatch.setattr(worker.runner, "drive_asgi_batch", _spy_drive_asgi_batch)

    w = Worker({}, mounts=[("", app, "asgi")], max_batches=1, batch_timeout_ms=10)
    w.run()

    assert app.__vertebra_fastpath__.wrapped_app is not None
    assert app.__vertebra_fastpath__.wrapped_app is not app
    assert captured_apps == [app.__vertebra_fastpath__.wrapped_app]


def test_event_loop_pool_stop_drains_tasks_and_async_generators() -> None:
    """stop() delivers task cancellation, finalizes async generators, and closes loops after threads exit."""
    pool = EventLoopPool(size=2)
    started = threading.Event()
    cancelled = threading.Event()
    finalized = threading.Event()
    generators: list[AsyncIterator[int]] = []

    async def wait_forever() -> None:
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
            raise

    async def ticker() -> AsyncIterator[int]:
        try:
            yield 1
            yield 2
        finally:
            finalized.set()

    async def start_generator() -> None:
        gen = ticker()
        generators.append(gen)
        await anext(gen)

    pool.spawn(wait_forever(), worker_index=0)
    pool.schedule(start_generator(), worker_index=1).result(timeout=2.0)
    assert started.wait(timeout=2.0)
    pool.stop()
    assert cancelled.is_set()
    assert finalized.is_set()
    assert all(loop.is_closed() for loop in pool.loops)


def test_event_loop_pool_raises_when_shard_does_not_start(monkeypatch: pytest.MonkeyPatch) -> None:
    """A shard thread that never signals readiness makes the constructor raise."""
    monkeypatch.setattr("vertebra.server.loops._SHARD_START_TIMEOUT_SECONDS", 0.05)
    monkeypatch.setattr(EventLoopPool, "_run_loop_shard", staticmethod(lambda loop, ready: None))
    with pytest.raises(RuntimeError, match="did not start"):
        EventLoopPool(size=2)


def test_asgi_mount_runner_times_out_and_cancels_task() -> None:
    """A request past batch_timeout returns 504 and its asyncio task is cancelled."""
    pool = EventLoopPool(size=2)
    cancelled = threading.Event()

    async def never_responds(scope: Any, receive: Any, send: Any) -> None:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
            raise

    try:
        runner = _AsgiMountRunner(never_responds, pool, batch_timeout=0.05)
        responses = runner([make_request(handler_id=99, request_id=7, path="/slow")])
        assert [(r.status, r.body, r.request_id) for r in responses] == [(504, b"Gateway Timeout", 7)]
        assert cancelled.wait(timeout=2.0)
    finally:
        pool.stop()


@pytest.mark.parametrize("raise_on_cancel", [False, True])
def test_asgi_mount_runner_batch_timeout_cancels_scheduled_task_without_warnings(
    raise_on_cancel: bool,
) -> None:
    """Timed-out _AsgiMountRunner batches cancel the scheduled asyncio.Task with zero unretrieved warnings."""
    pool = EventLoopPool(size=2)
    scheduled_tasks: list[asyncio.Task[Any]] = []
    loop_errors: list[dict[str, Any]] = []

    for shard_loop in pool.loops:
        shard_loop.set_exception_handler(lambda _loop, ctx: loop_errors.append(dict(ctx)))

    async def slow_asgi(scope: Any, receive: Any, send: Any) -> None:
        _ = (scope, receive, send)
        task = asyncio.current_task()
        assert task is not None
        scheduled_tasks.append(task)
        try:
            await asyncio.Event().wait()
        finally:
            if raise_on_cancel:
                raise RuntimeError("cleanup boom")

    try:
        runner = _AsgiMountRunner(slow_asgi, pool, batch_timeout=0.05)
        responses = runner([make_request(handler_id=101, request_id=19, path="/hang")])
        assert [(r.status, r.body, r.request_id) for r in responses] == [(504, b"Gateway Timeout", 19)]
        assert len(scheduled_tasks) == 1
        task = scheduled_tasks[0]
        assert task.done()
        if not raise_on_cancel:
            assert task.cancelled()
        gc.collect()
    finally:
        pool.stop()
    assert all(not task_set for task_set in pool._task_sets)
    assert loop_errors == []


async def _ok_asgi(scope: Any, receive: Any, send: Any) -> None:
    """Minimal ASGI app answering 200."""
    await send({"type": "http.response.start", "status": 200, "headers": []})
    await send({"type": "http.response.body", "body": b"ok"})


@pytest.mark.parametrize(
    ("raw", "expected"),
    [(None, 30.0), ("", 30.0), ("2.5", 2.5), ("0", None), ("none", None), ("NONE", None)],
    ids=["unset", "empty", "seconds", "zero-disables", "none-disables", "none-uppercase"],
)
def test_asgi_mount_runner_reads_batch_timeout_from_environment(
    monkeypatch: pytest.MonkeyPatch,
    raw: str | None,
    expected: float | None,
) -> None:
    """VERTEBRA_ASGI_BATCH_TIMEOUT sets the buffered mount timeout; 0 or none disables it; unset means 30 s."""
    if raw is None:
        monkeypatch.delenv("VERTEBRA_ASGI_BATCH_TIMEOUT", raising=False)
    else:
        monkeypatch.setenv("VERTEBRA_ASGI_BATCH_TIMEOUT", raw)
    pool = EventLoopPool(size=2)
    try:
        mounts = _instantiate_mount_runners([("/api", _ok_asgi, "asgi")], pool)
        runner = mounts[0][1]
        assert isinstance(runner, _AsgiMountRunner)
        assert runner.batch_timeout == expected
    finally:
        pool.stop()


@pytest.mark.parametrize("raw", ["abc", "-1"])
def test_asgi_mount_batch_timeout_rejects_invalid_values(monkeypatch: pytest.MonkeyPatch, raw: str) -> None:
    """Non-numeric or negative VERTEBRA_ASGI_BATCH_TIMEOUT values are configuration errors."""
    monkeypatch.setenv("VERTEBRA_ASGI_BATCH_TIMEOUT", raw)
    pool = EventLoopPool(size=2)
    try:
        with pytest.raises(ImproperConfigurationError, match="VERTEBRA_ASGI_BATCH_TIMEOUT"):
            _instantiate_mount_runners([("/api", _ok_asgi, "asgi")], pool)
    finally:
        pool.stop()


@pytest.mark.parametrize("failure_mode", ["startup_failed_event", "startup_exception", "startup_timeout", "rsgi_init"])
def test_worker_run_raises_worker_startup_error_on_lifespan_or_rsgi_failure(
    monkeypatch: pytest.MonkeyPatch,
    failure_mode: str,
) -> None:
    """Worker.run raises WorkerStartupError on lifespan failure, exception, timeout, or RSGI init error."""
    monkeypatch.setenv("VERTEBRA_LIFESPAN_TIMEOUT", "0.05")
    monkeypatch.setattr("vertebra.server.worker.runtime.get_request_notify_fd", lambda: -1)
    monkeypatch.setattr("vertebra.server.worker.runner.get_batch", lambda _timeout: [])

    async def failing_event_asgi(scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] == "lifespan":
            await receive()
            await send({"type": "lifespan.startup.failed", "message": "db down"})

    async def raising_asgi(scope: dict[str, Any], receive: Any, _send: Any) -> None:
        if scope["type"] == "lifespan":
            await receive()
            msg = "lifespan exploded"
            raise RuntimeError(msg)

    async def timeout_asgi(scope: dict[str, Any], receive: Any, _send: Any) -> None:
        if scope["type"] == "lifespan":
            await receive()
            await asyncio.Event().wait()

    class FailingRsgiApp:
        def __rsgi_init__(self, _loop: Any) -> None:
            msg = "rsgi init exploded"
            raise RuntimeError(msg)

        async def __rsgi__(self, _scope: Any, _proto: Any) -> None:
            return None

    mount_map: dict[str, tuple[str, Any, str]] = {
        "startup_failed_event": ("/api", failing_event_asgi, "asgi"),
        "startup_exception": ("/api", raising_asgi, "asgi"),
        "startup_timeout": ("/api", timeout_asgi, "asgi"),
        "rsgi_init": ("/rsgi", FailingRsgiApp(), "rsgi"),
    }
    prefix, mount_app, proto = mount_map[failure_mode]
    expected_stage = "rsgi_init" if failure_mode == "rsgi_init" else "lifespan"

    w = Worker({}, mounts=[(prefix, mount_app, proto)], max_batches=1)
    with pytest.raises(WorkerStartupError) as exc_info:
        w.run()

    assert exc_info.value.prefix == prefix
    assert exc_info.value.phase == expected_stage


def test_worker_run_unwinds_prior_mounts_on_later_mount_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When mount 2 fails startup, mount 1 lifespan shutdown unwinds cleanly before WorkerStartupError."""
    monkeypatch.setattr("vertebra.server.worker.runtime.get_request_notify_fd", lambda: -1)
    monkeypatch.setattr("vertebra.server.worker.runner.get_batch", lambda _timeout: [])
    events: list[str] = []

    async def first_ok_asgi(scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] != "lifespan":
            return
        msg = await receive()
        if msg["type"] == "lifespan.startup":
            events.append("m1_startup")
            await send({"type": "lifespan.startup.complete"})
        msg2 = await receive()
        if msg2["type"] == "lifespan.shutdown":
            events.append("m1_shutdown")
            await send({"type": "lifespan.shutdown.complete"})

    async def second_fail_asgi(scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] == "lifespan":
            await receive()
            events.append("m2_startup_failed")
            await send({"type": "lifespan.startup.failed", "message": "boom"})

    w = Worker({}, mounts=[("/m1", first_ok_asgi, "asgi"), ("/m2", second_fail_asgi, "asgi")], max_batches=1)
    with pytest.raises(WorkerStartupError) as exc_info:
        w.run()

    assert exc_info.value.prefix == "/m2"
    assert events == ["m1_startup", "m2_startup_failed", "m1_shutdown"]


def test_worker_run_unsupported_lifespan_mount_stays_non_fatal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Mounts that do not support the ASGI lifespan protocol do not trigger WorkerStartupError."""
    handled = threading.Event()
    stop_event = threading.Event()
    seen_paths: list[str] = []
    batches: list[list[Request]] = [
        [
            Request.from_parts(
                "GET",
                "/stateless/ping",
                b"",
                request_id=101,
                handler_id=0xFFFF_0000_0000_0000,
            )
        ]
    ]

    def fake_get_batch(_timeout: int) -> list[Request]:
        if batches:
            return batches.pop(0)
        handled.wait(timeout=2.0)
        stop_event.set()
        return []

    monkeypatch.setattr("vertebra.server.worker.runtime.get_request_notify_fd", lambda: -1)
    monkeypatch.setattr("vertebra.server.worker.runner.get_batch", fake_get_batch)

    async def stateless_asgi(scope: dict[str, Any], _receive: Any, send: Any) -> None:
        if scope["type"] == "lifespan":
            msg = "lifespan not supported"
            raise NotImplementedError(msg)
        seen_paths.append(scope["path"])
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"ok", "more_body": False})
        handled.set()

    w = Worker({}, mounts=[("/stateless", stateless_asgi, "asgi")], stop_event=stop_event, batch_timeout_ms=10)
    w.run()

    assert handled.is_set()
    assert len(seen_paths) == 1


@pytest.mark.parametrize("exit_mode", ["normal_loop_exit", "exception_exit"])
def test_worker_run_joins_worker_and_dispatch_executors_on_exit(
    monkeypatch: pytest.MonkeyPatch,
    exit_mode: str,
) -> None:
    """Worker.run calls shutdown(wait=True) for both its own executor and cached dispatch executor on exit."""
    shutdown_worker_executor(wait=True)
    worker_shutdowns: list[bool] = []
    dispatch_shutdowns: list[bool] = []
    handler_ran = threading.Event()

    class _WorkerTrackedExecutor(ThreadPoolExecutor):
        def shutdown(self, wait: bool = True, *, cancel_futures: bool = False) -> None:
            worker_shutdowns.append(wait)
            super().shutdown(wait=wait, cancel_futures=cancel_futures)

    class _DispatchTrackedExecutor(ThreadPoolExecutor):
        def shutdown(self, wait: bool = True, *, cancel_futures: bool = False) -> None:
            dispatch_shutdowns.append(wait)
            super().shutdown(wait=wait, cancel_futures=cancel_futures)

    app = Vertebra()

    @app.get("/block", sync_to_thread=True)
    def blocking_handler() -> bytes:
        get_worker_executor()
        handler_ran.set()
        return b"ok"

    route_hid = next(iter(app._handlers))
    batch_calls = 0

    def fake_get_batch(_timeout: int) -> list[Request]:
        nonlocal batch_calls
        batch_calls += 1
        if batch_calls == 1:
            return [Request.from_parts("GET", "/block", b"", request_id=1, handler_id=route_hid)]
        if exit_mode == "exception_exit":
            msg = "batch exploded"
            raise RuntimeError(msg)
        return []

    monkeypatch.setattr(worker.runtime, "ThreadPoolExecutor", _WorkerTrackedExecutor)
    monkeypatch.setattr(responses.background, "ThreadPoolExecutor", _DispatchTrackedExecutor)
    monkeypatch.setattr(worker.runtime, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(worker.runner, "get_batch", fake_get_batch)
    monkeypatch.setattr(worker.runner, "submit_response_raw", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(worker.runner, "submit_response", lambda *_args, **_kwargs: None)

    max_batches = 2 if exit_mode == "exception_exit" else 1
    w = Worker(app._handlers, max_batches=max_batches, batch_timeout_ms=10)
    try:
        if exit_mode == "exception_exit":
            with pytest.raises(RuntimeError, match="batch exploded"):
                w.run()
        else:
            w.run()
        assert handler_ran.is_set()
        assert worker_shutdowns == [True]
        assert dispatch_shutdowns == [True]
        assert responses.background._WORKER_EXECUTOR is None
    finally:
        shutdown_worker_executor(wait=True)


def test_worker_process_batch_intercepts_zpages_before_all_sync_native(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify Worker.run intercepts _ZPAGES_HANDLER_ID ahead of all_sync_native handlers."""
    called_handlers: list[int] = []

    def sync_handler() -> bytes:
        called_handlers.append(1)
        return b"ok"

    raw_submissions: list[tuple[int, int, bytes, bytes | None]] = []

    def fake_submit_response_raw(
        request_id: int,
        status: int,
        body: bytes,
        content_type: bytes | None = None,
    ) -> None:
        raw_submissions.append((request_id, status, body, content_type))

    monkeypatch.setattr(worker.runtime, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(worker.runtime, "resolve_loop_shards", lambda **_kwargs: 2)
    monkeypatch.setattr(
        worker.runner,
        "get_batch",
        lambda _timeout: [make_request(handler_id=_ZPAGES_HANDLER_ID, request_id=41, path="/statusz")],
    )
    monkeypatch.setattr(worker.runner, "submit_response_raw", fake_submit_response_raw)
    zpages = ZPagesRegistry("sync-native-zpages")
    w = Worker({1: sync_handler}, zpages=zpages, max_batches=1, batch_timeout_ms=10)
    w.run()

    assert called_handlers == []
    assert len(raw_submissions) == 1
    req_id, status, body, content_type = raw_submissions[0]
    assert req_id == 41
    assert status == 200
    assert content_type == _JSON_CONTENT_TYPE_COMPACT
    payload = decode_json(body)
    assert payload["service"] == "sync-native-zpages"


@pytest.mark.parametrize("fastpath", ["asgi", "rsgi", "wsgi"])
def test_worker_process_batch_intercepts_zpages_before_single_root_fastpaths(
    monkeypatch: pytest.MonkeyPatch,
    fastpath: str,
) -> None:
    """Verify Worker.run intercepts _ZPAGES_HANDLER_ID ahead of single_root_{asgi,rsgi,wsgi}."""

    class _FakeRequestBatch(list[Any]):
        def has_reserved(self) -> bool:
            return any(req.handler_id in worker.runner._RESERVED_HANDLER_IDS for req in list.__iter__(self))

    driver_calls: list[str] = []

    def fail_driver(name: str) -> Any:
        def _driver(*_args: Any, **_kwargs: Any) -> None:
            driver_calls.append(name)

        return _driver

    raw_submissions: list[tuple[int, int, bytes, bytes | None]] = []

    def fake_submit_response_raw(
        request_id: int,
        status: int,
        body: bytes,
        content_type: bytes | None = None,
    ) -> None:
        raw_submissions.append((request_id, status, body, content_type))

    async def asgi_mount(scope: dict[str, Any], _receive: Any, _send: Any) -> None:
        if scope["type"] == "lifespan":
            msg = "lifespan not supported"
            raise NotImplementedError(msg)

    class _RsgiMount:
        async def __rsgi__(self, _scope: Any, _proto: Any) -> None:
            return None

    def wsgi_mount(_environ: dict[str, Any], start_response: Any) -> list[bytes]:
        start_response("200 OK", [])
        return [b"ok"]

    mount_targets: dict[str, Any] = {
        "asgi": asgi_mount,
        "rsgi": _RsgiMount(),
        "wsgi": wsgi_mount,
    }

    shards = 2 if fastpath == "wsgi" else 1
    monkeypatch.setattr(worker.runtime, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(worker.runtime, "resolve_loop_shards", lambda **_kwargs: shards)
    monkeypatch.setattr(worker.runner, "RequestBatch", _FakeRequestBatch)
    monkeypatch.setattr(
        worker.runner,
        "get_batch",
        lambda _timeout: _FakeRequestBatch(
            [make_request(handler_id=_ZPAGES_HANDLER_ID, request_id=42, path="/statusz")]
        ),
    )
    monkeypatch.setattr(worker.runner, "drive_asgi_batch", fail_driver("asgi"))
    monkeypatch.setattr(worker.runner, "drive_rsgi_batch", fail_driver("rsgi"))
    monkeypatch.setattr(worker.runner, "drive_wsgi_batch", fail_driver("wsgi"))
    monkeypatch.setattr(worker.runner, "submit_response_raw", fake_submit_response_raw)

    zpages = ZPagesRegistry(f"single-root-{fastpath}")
    w = Worker({}, mounts=[("", mount_targets[fastpath], fastpath)], zpages=zpages, max_batches=1, batch_timeout_ms=10)
    w.run()

    assert driver_calls == []
    assert len(raw_submissions) == 1
    req_id, status, body, content_type = raw_submissions[0]
    assert req_id == 42
    assert status == 200
    assert content_type == _JSON_CONTENT_TYPE_COMPACT
    assert decode_json(body)["service"] == f"single-root-{fastpath}"


@pytest.mark.parametrize("fastpath", ["asgi", "rsgi", "wsgi"])
def test_worker_single_websocket_op_bypasses_single_root_fastpaths(
    monkeypatch: pytest.MonkeyPatch,
    fastpath: str,
) -> None:
    """A WebSocket operation arrives alone in its batch and reaches the bridge, never a single-root driver."""

    class _FakeRequestBatch(list[Any]):
        def has_reserved(self) -> bool:
            return any(req.handler_id in worker.runner._RESERVED_HANDLER_IDS for req in list.__iter__(self))

    async def asgi_mount(scope: dict[str, Any], _receive: Any, _send: Any) -> None:
        if scope["type"] == "lifespan":
            msg = "lifespan not supported"
            raise NotImplementedError(msg)

    class _RsgiMount:
        async def __rsgi__(self, _scope: Any, _proto: Any) -> None:
            return None

    def wsgi_mount(_environ: dict[str, Any], start_response: Any) -> list[bytes]:
        start_response("200 OK", [])
        return [b"ok"]

    mount_targets: dict[str, Any] = {"asgi": asgi_mount, "rsgi": _RsgiMount(), "wsgi": wsgi_mount}
    driver_calls: list[str] = []
    websocket_ops: list[int] = []
    monkeypatch.setattr(worker.runtime, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(worker.runtime, "resolve_loop_shards", lambda **_kwargs: 2 if fastpath == "wsgi" else 1)
    monkeypatch.setattr(worker.runner, "RequestBatch", _FakeRequestBatch)
    monkeypatch.setattr(
        worker.runner,
        "get_batch",
        lambda _timeout: _FakeRequestBatch([make_request(handler_id=_WEBSOCKET_HANDLER_ID, request_id=9, path="/ws")]),
    )
    for name in ("asgi", "rsgi", "wsgi"):
        monkeypatch.setattr(
            worker.runner, f"drive_{name}_batch", lambda *_args, _name=name, **_kwargs: driver_calls.append(_name)
        )
    monkeypatch.setattr(
        Worker, "_handle_websocket_request", lambda _self, req, _loop_pool: websocket_ops.append(req.request_id)
    )

    Worker({}, mounts=[("", mount_targets[fastpath], fastpath)], max_batches=1, batch_timeout_ms=10).run()

    assert driver_calls == []
    assert websocket_ops == [9]


def test_worker_handle_zpage_taskz_background_shard_pool_uses_async(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify /taskz on a multi-shard EventLoopPool runs asynchronously and excludes the probe task."""
    submitted = threading.Event()
    stop_event = threading.Event()
    raw_submissions: list[tuple[int, int, bytes, bytes | None]] = []

    def fake_submit_response_raw(
        request_id: int,
        status: int,
        body: bytes,
        content_type: bytes | None = None,
    ) -> None:
        raw_submissions.append((request_id, status, body, content_type))
        submitted.set()
        stop_event.set()

    batches: list[list[Request]] = [
        [make_request(handler_id=_ZPAGES_HANDLER_ID, request_id=55, path="/taskz")],
    ]

    def fake_get_batch(_timeout: int) -> list[Request]:
        if batches:
            return batches.pop(0)
        submitted.wait(timeout=2.0)
        return []

    monkeypatch.setattr(worker.runtime, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(worker.runtime, "resolve_loop_shards", lambda **_kwargs: 2)
    monkeypatch.setattr(worker.runner, "get_batch", fake_get_batch)
    monkeypatch.setattr(worker.runner, "submit_response_raw", fake_submit_response_raw)

    zpages = ZPagesRegistry("sharded-taskz")
    extra_pool = EventLoopPool(size=2)
    zpages.register_loop_pool("extra", extra_pool)
    started = threading.Event()
    release = threading.Event()

    async def active_background_job() -> None:
        started.set()
        while not release.is_set():
            await asyncio.sleep(0.01)

    try:
        extra_pool.spawn(active_background_job(), worker_index=0, name="shard-active-job")
        assert started.wait(timeout=2.0)

        w = Worker({}, zpages=zpages, stop_event=stop_event, batch_timeout_ms=10)
        w.run()
        assert submitted.is_set()
    finally:
        release.set()
        extra_pool.stop()

    assert len(raw_submissions) == 1
    req_id, status, body, content_type = raw_submissions[0]
    assert req_id == 55
    assert status == 200
    assert content_type == _JSON_CONTENT_TYPE_COMPACT
    payload = decode_json(body)
    task_names = {entry["task_name"] for entry in payload["tasks"]}
    assert "shard-active-job" in task_names
    assert _TASKZ_PROBE_TASK_NAME not in task_names


def test_worker_handle_zpage_taskz_inline_single_loop_uses_sync() -> None:
    """Verify /taskz on an inline single loop with no remote loops resolves synchronously."""
    zpages = ZPagesRegistry("inline-taskz")
    pool = EventLoopPool(size=1, inline_single_loop=True)
    zpages.register_loop_pool("worker", pool)
    try:
        assert zpages.has_remote_loops() is False
        status, body = zpages.handle_zpage("/taskz")
    finally:
        pool.stop()

    assert status == 200
    payload = decode_json(body)
    assert "worker.shard.0" in payload["loops"]


def test_worker_custom_loop_pool_name_exports_loop_telemetry_and_lazy_active_requests(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify loop_pool_name namespaces /taskz and /varz loop_telemetry with zero set_var calls during batch dispatch."""
    app = Vertebra()
    ping_ran = threading.Event()

    @app.get("/ping")
    async def ping() -> bytes:
        ping_ran.set()
        return b"pong"

    route_hid = next(iter(app._handlers))
    recorder = EventLoopRecorder(emit_otel=False)
    zpages = ZPagesRegistry("named-worker")
    set_var_calls_during_batch: list[tuple[str, Any]] = []
    in_batch = False
    orig_set_var = ZPagesRegistry.set_var

    def tracked_set_var(self: ZPagesRegistry, name: str, value: Any) -> None:
        if in_batch:
            set_var_calls_during_batch.append((name, value))
        orig_set_var(self, name, value)

    captured_taskz: dict[str, Any] = {}
    captured_varz: dict[str, Any] = {}
    stop_event = threading.Event()
    batch_calls = 0

    def fake_get_batch(_timeout: int) -> list[Request]:
        nonlocal batch_calls, in_batch
        batch_calls += 1
        if batch_calls == 1:
            in_batch = True
            return [Request.from_parts("GET", "/ping", b"", request_id=10, handler_id=route_hid)]
        ping_ran.wait(timeout=2.0)
        in_batch = False
        captured_taskz.update(zpages.get_tasks_payload())
        captured_varz.update(zpages.get_vars_payload())
        stop_event.set()
        return []

    monkeypatch.setattr(ZPagesRegistry, "set_var", tracked_set_var)
    monkeypatch.setattr(worker.runtime, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(worker.runner, "get_batch", fake_get_batch)
    monkeypatch.setattr(worker.runner, "submit_response_raw", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(worker.runner, "submit_response", lambda *_args, **_kwargs: None)

    w = Worker(
        app._handlers,
        zpages=zpages,
        loop_recorder=recorder,
        loop_pool_name="worker-2",
        stop_event=stop_event,
        batch_timeout_ms=10,
    )
    w.run()

    assert ping_ran.is_set()
    assert set_var_calls_during_batch == []
    assert "worker-2.shard.0" in captured_taskz["loops"]
    assert "loop_telemetry" in captured_varz
    assert "worker-2" in captured_varz["loop_telemetry"]
    assert captured_varz["active_requests"] == 0
    assert captured_varz["worker_state"] == "ready"
    assert zpages.get_vars_payload()["worker_state"] == "stopped"


def test_worker_handle_zpage_broken_broker_returns_500_json(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify a failing custom broker provider returns 500 JSON instead of crashing the worker."""
    raw_submissions: list[tuple[int, int, bytes, bytes | None]] = []

    def fake_submit_response_raw(
        request_id: int,
        status: int,
        body: bytes,
        content_type: bytes | None = None,
    ) -> None:
        raw_submissions.append((request_id, status, body, content_type))

    def broken_broker() -> dict[str, object]:
        msg = "broker snapshot failed"
        raise RuntimeError(msg)

    monkeypatch.setattr(worker.runtime, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(worker.runtime, "resolve_loop_shards", lambda **_kwargs: 2)
    monkeypatch.setattr(
        worker.runner,
        "get_batch",
        lambda _timeout: [make_request(handler_id=_ZPAGES_HANDLER_ID, request_id=77, path="/brokerz")],
    )
    monkeypatch.setattr(worker.runner, "submit_response_raw", fake_submit_response_raw)
    zpages = ZPagesRegistry("broken-broker")
    zpages.register_broker("bad", broken_broker)
    w = Worker({}, zpages=zpages, max_batches=1, batch_timeout_ms=10)
    w.run()

    assert raw_submissions == [
        (77, 500, b'{"error":"zpages_internal_error"}', _JSON_CONTENT_TYPE_COMPACT),
    ]


@pytest.mark.parametrize(
    ("query", "enable_heap_capture", "expected_status", "expect_active", "max_entries"),
    [
        (None, False, 200, False, 0),
        ("capture=1&top_n=3", False, 403, False, 0),
        ("capture=1&top_n=3", True, 200, True, 3),
    ],
    ids=["disabled-default", "capture-denied-when-disabled", "capture-opt-in-enabled"],
)
def test_worker_handle_zpage_heap_preserves_query_and_tracemalloc_opt_in(
    monkeypatch: pytest.MonkeyPatch,
    query: str | None,
    enable_heap_capture: bool,
    expected_status: int,
    expect_active: bool,
    max_entries: int,
) -> None:
    """Verify Worker._handle_zpage_request forwards req.query and gates heap capture by config."""
    was_tracing = tracemalloc.is_tracing()
    if was_tracing:
        tracemalloc.stop()
    try:
        raw_submissions: list[tuple[int, int, bytes, bytes | None]] = []

        def fake_submit_response_raw(
            request_id: int,
            status: int,
            body: bytes,
            content_type: bytes | None = None,
        ) -> None:
            raw_submissions.append((request_id, status, body, content_type))

        monkeypatch.setattr(worker.runtime, "get_request_notify_fd", lambda: -1)
        monkeypatch.setattr(worker.runtime, "resolve_loop_shards", lambda **_kwargs: 2)
        monkeypatch.setattr(
            worker.runner,
            "get_batch",
            lambda _timeout: [
                make_request(
                    handler_id=_ZPAGES_HANDLER_ID,
                    request_id=78,
                    path="/debug/pprof/heap",
                    query=query,
                )
            ],
        )
        monkeypatch.setattr(worker.runner, "submit_response_raw", fake_submit_response_raw)
        zpages = ZPagesRegistry("heap-worker", enable_heap_capture=enable_heap_capture)
        w = Worker({}, zpages=zpages, max_batches=1, batch_timeout_ms=10)
        w.run()

        assert len(raw_submissions) == 1
        req_id, status, body, content_type = raw_submissions[0]
        assert req_id == 78
        assert status == expected_status
        assert content_type == _JSON_CONTENT_TYPE_COMPACT
        payload = decode_json(body)
        assert payload["tracemalloc_active"] is expect_active
        assert tracemalloc.is_tracing() is expect_active
        if expected_status == 403:
            assert payload["error"] == "heap_capture_disabled"
        elif expect_active:
            assert isinstance(payload["current_bytes"], int)
            assert isinstance(payload["peak_bytes"], int)
            assert len(payload["top_allocations"]) <= max_entries
        else:
            assert payload["top_allocations"] == []
    finally:
        if tracemalloc.is_tracing() and not was_tracing:
            tracemalloc.stop()
        elif was_tracing and not tracemalloc.is_tracing():
            tracemalloc.start()


def test_worker_process_batch_all_sync_native_notifies_before_send_on_direct_submit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify all_sync_native special-return dispatch notifies before_send hooks via on_direct_submit."""

    class _DirectSubmitHook:
        def __init__(self) -> None:
            self.before_send_calls: list[int] = []
            self.direct_events: list[tuple[int, str, int]] = []

        def __call__(self, response: Any, request: Request) -> Any:
            self.before_send_calls.append(request.request_id)
            return response

        def on_direct_submit(self, request: Request, status_code: int) -> None:
            self.direct_events.append((request.request_id, request.path, status_code))

    hook = _DirectSubmitHook()

    @get("/tuple")
    def tuple_route() -> tuple[int, list[tuple[str, str]], bytes]:
        return (201, [("x-mode", "tuple")], b"created")

    @get("/stream")
    def stream_route() -> tuple[int, list[tuple[str, str]], Iterator[bytes]]:
        return (202, [("content-type", "text/plain")], iter([b"alpha", b"beta"]))

    app = Vertebra(route_handlers=[tuple_route, stream_route], before_send=[hook])
    w = Worker(app._handlers, app_obj=app, max_batches=1, batch_timeout_ms=10)

    submitted_responses: list[Response] = []
    submitted_frames: list[tuple[int, int, int, Any, bytes]] = []
    monkeypatch.setattr(worker.runtime, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(worker.runtime, "resolve_loop_shards", lambda **_kwargs: 2)
    monkeypatch.setattr(
        worker.runner,
        "get_batch",
        lambda _timeout: [
            make_request(handler_id=handler_id("GET", "/tuple"), request_id=501, path="/tuple"),
            make_request(handler_id=handler_id("GET", "/stream"), request_id=502, path="/stream"),
        ],
    )
    monkeypatch.setattr(worker.runner, "submit_response", submitted_responses.append)
    monkeypatch.setattr(worker.runner, "submit_response_raw", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(
        responses.streaming,
        "submit_stream_frame",
        lambda req_id, status, flags, headers, chunk: submitted_frames.append((req_id, status, flags, headers, chunk)),
    )

    w.run()

    assert hook.before_send_calls == []
    assert hook.direct_events == [(501, "/tuple", 201), (502, "/stream", 202)]
    assert len(submitted_responses) == 1
    assert submitted_responses[0].request_id == 501
    assert submitted_responses[0].status == 201
    assert submitted_responses[0].body == b"created"
    assert [
        chunk for req_id, status, _flags, _headers, chunk in submitted_frames if req_id == 502 and status == 202
    ] == [
        b"",
        b"alpha",
        b"beta",
        b"",
    ]


def test_worker_setup_runtime_stops_loop_pool_on_setup_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    """Worker.run stops newly created EventLoopPool shards if post-creation setup raises."""
    stopped_pools: list[EventLoopPool] = []
    orig_stop = EventLoopPool.stop

    def tracked_stop(self: EventLoopPool) -> None:
        stopped_pools.append(self)
        orig_stop(self)

    def fail_telemetry(*_args: Any, **_kwargs: Any) -> None:
        msg = "telemetry attach failed"
        raise RuntimeError(msg)

    async def async_handler() -> bytes:
        return b"ok"

    monkeypatch.setattr(EventLoopPool, "stop", tracked_stop)
    monkeypatch.setattr(EventLoopPool, "attach_recorder", fail_telemetry)
    monkeypatch.setattr(worker.runtime, "get_request_notify_fd", lambda: -1)

    w = Worker({1: async_handler}, loop_recorder=EventLoopRecorder(emit_otel=False))
    with pytest.raises(RuntimeError, match="telemetry attach failed"):
        w.run()

    assert len(stopped_pools) == 1
    assert all(loop.is_closed() for loop in stopped_pools[0].loops)


def test_worker_import_app_valid() -> None:
    app = import_app("vertebra.framework.app:Vertebra")
    assert app is Vertebra


def test_worker_import_app_invalid_format() -> None:
    with pytest.raises(ValueError, match="module:attr"):
        import_app("invalid_no_colon")


def test_worker_main_shm_transport_initialized_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """SHM workers must not initialize the native transport twice."""
    init_calls: list[str] = []
    stop_event = threading.Event()

    def fake_init_transport(*, mode: str = "inprocess", **_: object) -> None:
        init_calls.append(mode)
        if len(init_calls) > 1:
            msg = "transport initialized twice"
            raise RuntimeError(msg)

    def fake_get_batch(timeout_ms: int = 100) -> None:
        del timeout_ms
        stop_event.set()

    fake_app = SimpleNamespace(_handlers={}, mounts=[])
    orig_worker_cls = server_worker_module.Worker

    def make_worker(handlers: Any, **kwargs: Any) -> Any:
        kwargs["stop_event"] = stop_event
        return orig_worker_cls(handlers, **kwargs)

    monkeypatch.setattr(worker_module, "import_app", lambda app_path: fake_app)
    monkeypatch.setattr(server_worker_module.runner, "Worker", make_worker)
    monkeypatch.setattr(server_worker_module.runtime, "init_transport", fake_init_transport)
    monkeypatch.setattr(server_worker_module.runtime, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(server_worker_module.runner, "get_batch", fake_get_batch)
    monkeypatch.setenv("VERTEBRA_SERVER_ACTIVE", "0")
    monkeypatch.delenv("VERTEBRA_SERVER_ACTIVE")
    monkeypatch.setenv("VERTEBRA_TRANSPORT_MODE", "shm")
    monkeypatch.setenv("VERTEBRA_APP", "fake.module:app")
    monkeypatch.setenv("VERTEBRA_WORKERS", "1")

    worker_module.main()

    assert init_calls == ["shm"]


def test_worker_main_clears_executor_on_shutdown(monkeypatch: pytest.MonkeyPatch) -> None:
    """Worker lazily allocates ThreadPoolExecutor only when needed and shuts it down on exit."""
    init_calls: list[int] = []
    shutdown_calls: list[bool] = []
    stop_event = threading.Event()
    stop_event.set()

    def blocking_handler() -> bytes:
        return b"ok"

    inline_only_app = Vertebra()

    @inline_only_app.get("/fast")
    def fast_handler() -> bytes:
        return b"ok"

    threaded_app = Vertebra()
    threaded_app.get("/block", sync_to_thread=True)(blocking_handler)

    orig_worker_cls = server_worker_module.Worker

    class FakeExecutor:
        def __init__(self, *_args: object, **_kwargs: object) -> None:
            init_calls.append(1)

        def shutdown(self, *, wait: bool = False) -> None:
            shutdown_calls.append(wait)

    def make_worker(handlers: Any, **kwargs: Any) -> Any:
        kwargs["stop_event"] = stop_event
        return orig_worker_cls(handlers, **kwargs)

    monkeypatch.setattr(server_worker_module.runner, "Worker", make_worker)
    monkeypatch.setattr(server_worker_module.runtime, "init_transport", lambda **kwargs: None)
    monkeypatch.setattr(server_worker_module.runtime, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(server_worker_module.runtime, "ThreadPoolExecutor", FakeExecutor)
    monkeypatch.setenv("VERTEBRA_SERVER_ACTIVE", "0")
    monkeypatch.delenv("VERTEBRA_SERVER_ACTIVE")
    monkeypatch.setenv("VERTEBRA_TRANSPORT_MODE", "shm")
    monkeypatch.setenv("VERTEBRA_APP", "fake.module:app")
    monkeypatch.setenv("VERTEBRA_WORKERS", "1")

    monkeypatch.setattr(worker_module, "import_app", lambda app_path: inline_only_app)
    worker_module.main()
    assert init_calls == []
    assert shutdown_calls == []

    monkeypatch.setattr(worker_module, "import_app", lambda app_path: threaded_app)
    worker_module.main()
    assert len(init_calls) == 1
    assert len(shutdown_calls) == 1


def test_worker_module_executes_main_when_run_as_script(monkeypatch: pytest.MonkeyPatch) -> None:
    """Python -m vertebra.supervisor._worker must invoke main()."""
    fake_app = SimpleNamespace(_handlers={}, mounts=[])
    fake_app_module: Any = ModuleType("fake_worker_app")
    fake_app_module.app = fake_app

    run_worker_calls: list[tuple[object, dict[str, object]]] = []

    monkeypatch.setitem(sys.modules, "fake_worker_app", fake_app_module)
    monkeypatch.delitem(sys.modules, "vertebra.supervisor._worker", raising=False)
    monkeypatch.setattr(
        server_worker_module,
        "run_worker",
        lambda handlers, **kwargs: run_worker_calls.append((handlers, kwargs)),
    )
    monkeypatch.setenv("VERTEBRA_SERVER_ACTIVE", "0")
    monkeypatch.delenv("VERTEBRA_SERVER_ACTIVE")
    monkeypatch.setenv("VERTEBRA_TRANSPORT_MODE", "shm")
    monkeypatch.setenv("VERTEBRA_APP", "fake_worker_app:app")
    monkeypatch.setenv("VERTEBRA_WORKERS", "1")

    runpy.run_module("vertebra.supervisor._worker", run_name="__main__")

    assert len(run_worker_calls) == 1
    assert run_worker_calls[0][0] == {}


async def _ws_mount_asgi(scope: dict[str, Any], receive: Any, send: Any) -> None:
    if scope["type"] != "websocket":
        return
    await receive()
    await send({"type": "websocket.accept"})
    await send({"type": "websocket.send", "text": f"asgi:{scope['root_path']}{scope['path']}"})
    await receive()


class _WsMountRsgi:
    async def __rsgi__(self, scope: Any, protocol: Any) -> None:
        transport = await protocol.accept()
        await transport.send_str(f"{scope.proto}:{scope.root_path}{scope.path}")
        await transport.receive()


def _ws_mount_wsgi(environ: dict[str, Any], start_response: Any) -> list[bytes]:
    del environ
    start_response("200 OK", [("Content-Type", "text/plain")])
    return [b"wsgi"]


async def _wait_until(predicate: Callable[[], bool]) -> None:
    """Poll ``predicate`` on the loop until it holds, failing after five seconds."""
    async with asyncio.timeout(5):
        while not predicate():
            await asyncio.sleep(0.005)


async def _open_websocket(registry: AsgiWebSocketRegistry, path: str, answered: Callable[[], bool]) -> None:
    """Open a WebSocket at ``path`` through ``registry``, wait until ``answered`` holds, and close every connection."""
    raw_path = path.encode("latin-1")
    host = b"127.0.0.1"
    open_body = (
        struct.pack("<BQBHH", OP_OPEN, 1, 0, 8000, len(host)) + host + struct.pack("<I", len(raw_path)) + raw_path
    )
    await registry.handle(
        AsgiWebSocketRequest(
            request_id=7,
            path=path,
            raw_path=raw_path,
            raw_query=b"",
            headers=[],
            http_version="1.1",
            tls=False,
            client=None,
            body=open_body,
        )
    )
    await _wait_until(answered)
    await registry.close_all()


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        ("/rsgi/room", (101, "ws:/rsgi/room")),
        ("/api/ws", (101, "asgi:/api/ws")),
        ("/api/legacy/ws", (404, None)),
    ],
)
def test_worker_websocket_registry_routes_rsgi_asgi_and_blocks_wsgi_mounts(
    monkeypatch: pytest.MonkeyPatch,
    path: str,
    expected: tuple[int, str | None],
) -> None:
    """The worker WebSocket registry serves RSGI and ASGI mounts and 404s paths whose longest mount is WSGI."""
    raw_replies: list[tuple[int, int]] = []
    stream_frames: list[tuple[int, bytes]] = []
    monkeypatch.setattr(
        worker.runner, "submit_response_raw", lambda _req_id, status, _body: raw_replies.append((status, 0))
    )
    monkeypatch.setattr(
        worker.runner,
        "submit_stream_frame",
        lambda _req_id, status, _flags, _headers, body: stream_frames.append((status, bytes(body))),
    )
    pool = EventLoopPool(size=1)
    try:
        mounts = _instantiate_mount_runners(
            [
                ("/api", _ws_mount_asgi, "asgi"),
                ("/api/legacy", _ws_mount_wsgi, "wsgi"),
                ("/rsgi", _WsMountRsgi(), "rsgi"),
            ],
            pool,
        )
        registry = Worker({}, max_batches=1)._build_asgi_websocket_registry(mounts, {})
        asyncio.run(_open_websocket(registry, path, lambda: bool(raw_replies) or len(stream_frames) >= 2))
    finally:
        pool.stop()

    status, first_text = expected
    if status == 404:
        assert raw_replies == [(404, 0)]
        assert stream_frames == []
        return
    assert raw_replies == []
    assert stream_frames[0][0] == 101
    text_record = stream_frames[1][1]
    assert text_record[0] == OUT_TEXT
    assert text_record[6:].decode() == first_text


class _EventZPages(ZPagesRegistry):
    """Z-pages registry recording when a worker reports ready."""

    def __init__(self, events: list[str]) -> None:
        super().__init__()
        self._events = events

    def register_worker(self, name: str, lame_duck: Any, *, worker_id: int | None = None, state: str = "ready") -> None:
        if state == "ready":
            self._events.append(state)
        super().register_worker(name, lame_duck, worker_id=worker_id, state=state)


def _build_lifecycle_app(events: list[str], *, fail: str | None = None) -> Vertebra:
    """Build a root app with an app-scoped generator and a nested ``Vertebra`` mount, both recording hooks.

    Args:
        events: Receives ``root:*``, ``sub:*``, and ``di:*`` lifecycle events.
        fail: ``"root"`` or ``"sub"`` makes that app's startup hook raise.

    Returns:
        The root application.
    """

    def app_resource() -> Iterator[str]:
        events.append("di:enter")
        try:
            yield "resource"
        finally:
            events.append("di:exit")

    root = Vertebra(dependencies={"resource": Provider(app_resource, scope="app")})
    sub = Vertebra()

    def hooks(app: Vertebra, label: str) -> None:
        def on_start() -> None:
            events.append(f"{label}:startup")
            if fail == label:
                msg = f"{label} startup failed"
                raise RuntimeError(msg)
            if app is root:
                assert root.dependency_context is not None
                root.dependency_context.solve_sync("resource")

        app.on_startup(on_start)
        app.on_shutdown(lambda: events.append(f"{label}:shutdown"))

    hooks(root, "root")
    hooks(sub, "sub")
    root.mount("/sub", sub)
    return root


def test_worker_runs_native_app_and_nested_mount_lifespans_around_serving(monkeypatch: pytest.MonkeyPatch) -> None:
    """Root and nested ``Vertebra`` startups run before ready and their shutdowns run on drain in reverse order."""
    events: list[str] = []
    stop_event = threading.Event()

    def fake_get_batch(_timeout: int) -> list[Request]:
        events.append("serving")
        stop_event.set()
        return []

    monkeypatch.setattr(worker.runtime, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(worker.runner, "get_batch", fake_get_batch)

    app = _build_lifecycle_app(events)
    Worker(app, stop_event=stop_event, batch_timeout_ms=10, zpages=_EventZPages(events)).run()

    assert events == [
        "root:startup",
        "di:enter",
        "sub:startup",
        "ready",
        "serving",
        "sub:shutdown",
        "root:shutdown",
        "di:exit",
    ]


@pytest.mark.parametrize(
    ("fail", "prefix", "expected"),
    [
        ("root", "/", ["root:startup"]),
        ("sub", "/sub", ["root:startup", "di:enter", "sub:startup", "root:shutdown", "di:exit"]),
    ],
)
def test_worker_native_app_startup_failure_raises_and_unwinds(
    monkeypatch: pytest.MonkeyPatch,
    fail: str,
    prefix: str,
    expected: list[str],
) -> None:
    """A failing ``Vertebra`` startup raises ``WorkerStartupError`` after unwinding lifespans already started."""
    events: list[str] = []
    stop_event = threading.Event()
    stop_event.set()
    monkeypatch.setattr(worker.runtime, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(worker.runner, "get_batch", lambda _timeout: [])

    app = _build_lifecycle_app(events, fail=fail)
    with pytest.raises(WorkerStartupError) as exc_info:
        Worker(app, stop_event=stop_event, zpages=_EventZPages(events)).run()

    assert (exc_info.value.prefix, exc_info.value.phase) == (prefix, "lifespan")
    assert events == expected


def test_worker_threads_sharing_one_app_start_and_stop_it_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """Worker threads sharing one ``Vertebra`` app start it once and stop it once, even after the starter exits."""
    events: list[str] = []
    stop_event = threading.Event()
    both_serving = threading.Barrier(2)
    starter_done = threading.Event()
    starter: list[int] = []

    def fake_get_batch(_timeout: int) -> list[Request]:
        if threading.get_ident() in starter:
            both_serving.wait(timeout=5.0)
            stop_event.set()
        elif not starter_done.is_set():
            both_serving.wait(timeout=5.0)
            if not starter_done.wait(timeout=5.0):
                stop_event.set()
                msg = "starter worker did not exit within timeout"
                raise AssertionError(msg)
        return []

    real_enter_lifespan = worker_lifespan._enter_vertebra_lifespan

    def record_starter(
        target_app: Vertebra,
        *,
        loop: asyncio.AbstractEventLoop,
        owned_loop: bool = False,
    ) -> Any:
        starter.append(threading.get_ident())
        return real_enter_lifespan(target_app, loop=loop, owned_loop=owned_loop)

    monkeypatch.setattr(worker.runtime, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(worker.runner, "get_batch", fake_get_batch)
    monkeypatch.setattr(worker_lifespan, "_enter_vertebra_lifespan", record_starter)

    app = Vertebra()
    app.on_startup(lambda: events.append("startup"))
    app.on_shutdown(lambda: events.append("shutdown"))

    def run_one(index: int) -> None:
        try:
            Worker(
                {},
                app_obj=app,
                stop_event=stop_event,
                batch_timeout_ms=10,
                loop_pool_name=f"lifecycle-{index}",
            ).run()
        finally:
            if threading.get_ident() in starter:
                starter_done.set()

    with ThreadPoolExecutor(max_workers=2) as pool:
        for future in [pool.submit(run_one, index) for index in range(2)]:
            future.result(timeout=10.0)

    assert events == ["startup", "shutdown"]


@pytest.mark.parametrize("_round", range(5))
def test_worker_threads_concurrent_shutdown_with_shared_lifespan(
    monkeypatch: pytest.MonkeyPatch,
    _round: int,
) -> None:
    """Simultaneous multi-worker shutdown runs shared Vertebra and ASGI lifespans once without loop-close races."""
    del _round
    monkeypatch.setattr(worker.runtime, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(worker.runtime, "init_transport", lambda **_kwargs: None)

    events: list[str] = []
    stop_event = threading.Event()
    all_serving = threading.Barrier(4)

    def fake_get_batch(_timeout: int) -> list[Request]:
        if not stop_event.is_set():
            all_serving.wait(timeout=5.0)
            stop_event.set()
        return []

    monkeypatch.setattr(worker.runner, "get_batch", fake_get_batch)

    async def asgi_sub(scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] != "lifespan":
            return
        while True:
            message = await receive()
            if message["type"] == "lifespan.startup":
                events.append("asgi:start")
                await send({"type": "lifespan.startup.complete"})
            elif message["type"] == "lifespan.shutdown":
                events.append("asgi:stop")
                await send({"type": "lifespan.shutdown.complete"})
                return

    app = Vertebra()
    app.on_startup(lambda: events.append("root:start"))
    app.on_shutdown(lambda: events.append("root:stop"))
    app.mount("/sub", asgi_sub, protocol="asgi")

    def run_one(index: int) -> None:
        Worker(
            app,
            worker_count=4,
            stop_event=stop_event,
            batch_timeout_ms=10,
            loop_pool_name=f"concurrent-lifecycle-{index}",
        ).run()

    with ThreadPoolExecutor(max_workers=4) as pool:
        for future in [pool.submit(run_one, index) for index in range(4)]:
            future.result(timeout=10.0)

    assert events == ["root:start", "asgi:start", "asgi:stop", "root:stop"]


def test_worker_threads_concurrent_startup_failure_runs_lifespan_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """A failing shared ASGI lifespan runs once across concurrent embedded workers and unwinds cleanly."""
    monkeypatch.setattr(worker.runtime, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(worker.runtime, "init_transport", lambda **_kwargs: None)
    monkeypatch.setattr(worker.runner, "get_batch", lambda _timeout: [])

    attempts = 0
    attempts_lock = threading.Lock()
    all_workers_joined = False
    root_events: list[str] = []

    async def broken_asgi(scope: dict[str, Any], receive: Any, send: Any) -> None:
        nonlocal all_workers_joined, attempts
        if scope["type"] != "lifespan":
            return
        message = await receive()
        if message["type"] == "lifespan.startup":
            with attempts_lock:
                attempts += 1
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                with worker.lifespan._SHARED_LIFESPANS_LOCK:
                    entry = worker.lifespan._SHARED_LIFESPANS.get(id(broken_asgi))
                    if entry is not None and entry.refcount == 4:
                        all_workers_joined = True
                        break
                await asyncio.sleep(0.005)
            await send({"type": "lifespan.startup.failed", "message": "startup broken"})

    app = Vertebra()
    app.on_startup(lambda: root_events.append("root:start"))
    app.on_shutdown(lambda: root_events.append("root:stop"))
    app.mount("/broken", broken_asgi, protocol="asgi")
    start_barrier = threading.Barrier(4)
    stop_event = threading.Event()

    def run_one(index: int) -> WorkerStartupError:
        start_barrier.wait(timeout=5.0)
        with pytest.raises(WorkerStartupError) as exc_info:
            Worker(
                app,
                worker_count=4,
                stop_event=stop_event,
                batch_timeout_ms=10,
                loop_pool_name=f"failing-lifecycle-{index}",
            ).run()
        return exc_info.value

    with ThreadPoolExecutor(max_workers=4) as pool:
        errors = [future.result(timeout=10.0) for future in [pool.submit(run_one, index) for index in range(4)]]

    assert all_workers_joined
    assert attempts == 1
    assert root_events == ["root:start", "root:stop"]
    assert all((err.prefix, err.phase) == ("/broken", "lifespan") for err in errors)


@pytest.mark.parametrize("signum", [signal.SIGTERM, signal.SIGINT])
def test_worker_main_drains_and_runs_shutdown_hooks_on_signal(monkeypatch: pytest.MonkeyPatch, signum: int) -> None:
    """A shared-memory worker process stops on ``SIGTERM`` or ``SIGINT``, runs shutdown hooks, and restores handlers."""
    events: list[str] = []
    app = Vertebra()
    app.on_startup(lambda: events.append("startup"))
    app.on_shutdown(lambda: events.append("shutdown"))

    def fake_get_batch(_timeout: int) -> list[Request]:
        if "serving" not in events:
            events.append("serving")
            os.kill(os.getpid(), signum)
        return []

    monkeypatch.setattr(worker_module, "import_app", lambda _app_path: app)
    monkeypatch.setattr(server_worker_module.runtime, "init_transport", lambda **_kwargs: None)
    monkeypatch.setattr(server_worker_module.runtime, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(server_worker_module.runner, "get_batch", fake_get_batch)
    monkeypatch.setenv("VERTEBRA_SERVER_ACTIVE", "0")
    monkeypatch.delenv("VERTEBRA_SERVER_ACTIVE")
    monkeypatch.setenv("VERTEBRA_TRANSPORT_MODE", "shm")
    monkeypatch.setenv("VERTEBRA_APP", "fake.module:app")
    previous_handler = signal.getsignal(signum)

    worker_module.main()

    assert events == ["startup", "serving", "shutdown"]
    assert signal.getsignal(signum) is previous_handler


async def _tag_root(request: Request, call_next: NextHandler) -> Response:
    """Root middleware that tags every response with ``x-root``."""
    response = await call_next(request)
    response.append_header("x-root", "1")
    return response


@contextlib.contextmanager
def _started_runtime(worker_obj: Worker) -> Iterator[Any]:
    """Set up ``worker_obj``, build its mount runners, and tear everything down on exit."""
    runtime = worker_obj._setup_runtime()
    try:
        worker_obj._start_runtime_mounts(runtime)
        yield runtime
    finally:
        worker_obj._shutdown_runtime(runtime)


def _protocol_mount_root(middleware: tuple[Callable[..., Any], ...]) -> Vertebra:
    """Build a root app with ASGI, RSGI, WSGI, and ``Vertebra`` mounts and the given middleware."""
    root = Vertebra(middleware=middleware)
    root.mount("/api", _ws_mount_asgi, protocol="asgi")
    root.mount("/rsgi", _WsMountRsgi(), protocol="rsgi")
    root.mount("/legacy", _ws_mount_wsgi, protocol="wsgi")
    root.mount("/sub", Vertebra())
    return root


@pytest.fixture
def single_shard(monkeypatch: pytest.MonkeyPatch) -> None:
    """Run the worker on one background loop shard without the inline notify loop."""
    monkeypatch.setattr(worker.runtime, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(worker.runtime, "resolve_loop_shards", lambda **_kwargs: 1)


@pytest.mark.usefixtures("single_shard")
@pytest.mark.parametrize(("server_active", "wrapped"), [("1", False), ("0", True)], ids=["offloaded", "fallback"])
def test_worker_root_mount_keeps_single_root_path_when_root_middleware_is_offloaded(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    server_active: str,
    wrapped: bool,
) -> None:
    """Offloaded CORS and static files leave a root ASGI mount unwrapped on the single-root path."""
    monkeypatch.setenv("VERTEBRA_SERVER_ACTIVE", server_active)
    root = Vertebra(
        cors_config=CORSConfig(),
        plugins=[StaticFilesPlugin(StaticFilesConfig(directories=(tmp_path,)))],
    )
    root.mount("", _ws_mount_asgi, protocol="asgi")

    with _started_runtime(Worker(root)) as runtime:
        [(_prefix, runner, _protocol)] = runtime.mount_runners
        single_root = runtime.single_root_asgi

    assert isinstance(runner, MiddlewareMountRunner) is wrapped
    assert single_root is (None if wrapped else runner)


@pytest.mark.usefixtures("single_shard")
@pytest.mark.parametrize(("server_active", "expected"), [("1", True), ("0", False)], ids=["offloaded", "fallback"])
def test_worker_offloaded_root_middleware_keeps_all_sync_native(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    server_active: str,
    expected: bool,
) -> None:
    """A root whose only middleware is offloaded CORS and static files keeps the all-sync native path."""
    monkeypatch.setenv("VERTEBRA_SERVER_ACTIVE", server_active)

    @get("/ping")
    def ping() -> str:
        return "pong"

    root = Vertebra(
        route_handlers=[ping],
        cors_config=CORSConfig(),
        plugins=[StaticFilesPlugin(StaticFilesConfig(directories=(tmp_path,)))],
    )

    with _started_runtime(Worker(root)) as runtime:
        all_sync_native = runtime.all_sync_native

    assert all_sync_native is expected


@pytest.mark.usefixtures("single_shard")
def test_worker_websocket_registry_resolves_asgi_mount_under_root_middleware(monkeypatch: pytest.MonkeyPatch) -> None:
    """The WebSocket registry serves a wrapped ASGI mount's WebSocket target."""
    stream_frames: list[tuple[int, bytes]] = []
    monkeypatch.setattr(worker.runner, "submit_response_raw", lambda *_args: None)
    monkeypatch.setattr(
        worker.runner,
        "submit_stream_frame",
        lambda _req_id, status, _flags, _headers, body: stream_frames.append((status, bytes(body))),
    )
    worker_obj = Worker(_protocol_mount_root((_tag_root,)))

    with _started_runtime(worker_obj) as runtime:
        assert isinstance(runtime.mount_lookup["/api"][0], MiddlewareMountRunner)
        assert worker_obj._ws_bridge is not None
        asyncio.run(_open_websocket(worker_obj._ws_bridge, "/api/ws", lambda: len(stream_frames) >= 2))

    assert stream_frames[0][0] == 101
    assert stream_frames[1][1][6:].decode() == "asgi:/api/ws"


@pytest.mark.usefixtures("single_shard")
def test_worker_setup_runtime_calls_init_transport_without_sizing_kwargs(monkeypatch: pytest.MonkeyPatch) -> None:
    """``Worker._setup_runtime`` calls ``init_transport(mode=...)`` without dead sizing env kwargs."""
    recorded: list[dict[str, Any]] = []

    def capture_init_transport(**kwargs: Any) -> None:
        recorded.append(kwargs)

    monkeypatch.setattr(worker.runtime, "init_transport", capture_init_transport)
    monkeypatch.setenv("VERTEBRA_TRANSPORT_MODE", "inprocess")
    monkeypatch.setenv("VERTEBRA_SLOT_SIZE", "8192")
    monkeypatch.setenv("VERTEBRA_SLOTS", "128")
    monkeypatch.setenv("VERTEBRA_BATCH_SIZE", "32")

    @get("/ping")
    def ping() -> str:
        return "pong"

    worker_obj = Worker(Vertebra(route_handlers=[ping]))
    runtime = worker_obj._setup_runtime()
    try:
        assert recorded == [{"mode": "inprocess"}]
    finally:
        worker_obj._shutdown_runtime(runtime)


@pytest.mark.usefixtures("single_shard")
async def test_worker_setup_runtime_compiles_flattened_mounts_before_app_middleware_pipeline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``Worker._setup_runtime`` populates flattened mount handlers before computing async flags and root middleware."""
    monkeypatch.setattr(worker.runtime, "init_transport", lambda **_kwargs: None)

    async def sub_tag(request: Request, call_next: NextHandler) -> Response:
        response = await call_next(request)
        response.append_header("x-sub", request.path)
        return response

    @get("/ping")
    def sub_ping(request: Request) -> str:
        return request.path

    sub = Vertebra(route_handlers=[sub_ping], middleware=[sub_tag])
    root = Vertebra(middleware=[_tag_root])
    root.mount("/sub", sub)
    _routes, _mounts, flattened = root.ingress_route_table()
    flat_id = next(iter(flattened))

    worker_obj = Worker(root)
    runtime = worker_obj._setup_runtime()
    try:
        assert flat_id in runtime.compiled_handlers
        assert runtime.has_async_handlers is True
        assert runtime.app_middleware_pipeline is not None
        req = Request.from_parts("GET", "/sub/ping", request_id=99, handler_id=flat_id, app=root)
        response = await runtime.app_middleware_pipeline(req)
    finally:
        worker_obj._shutdown_runtime(runtime)

    assert response.status == 200
    assert bytes(response.body) == b"/ping"
    headers = {k.decode().lower(): v.decode() for k, v in response.headers}
    assert headers["x-root"] == "1"
    assert headers["x-sub"] == "/ping"


@pytest.mark.parametrize(
    "mode",
    [
        pytest.param("zpages", id="zpages"),
        pytest.param("telemetry-no-prop", id="telemetry-no-propagate"),
        pytest.param("telemetry-default", id="telemetry-default"),
    ],
)
@pytest.mark.usefixtures("single_shard")
def test_worker_observation_before_send_preserves_native_fastpaths(
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
) -> None:
    """Observation-only plugins preserve drive_native_batch and batched submit_batch_raw while recording metrics/spans."""

    @get("/sync-json")
    def sync_json() -> dict[str, str]:
        return {"ok": "sync"}

    @get("/sync-resp")
    def sync_resp() -> Response:
        return Response(200, b"explicit", [("traceparent", "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01")])

    @get("/async-json")
    async def async_json() -> dict[str, str]:
        return {"ok": "async"}

    zpages_plugin: ZPagesPlugin | None = None
    telemetry_plugin: TelemetryPlugin | None = None
    if mode == "zpages":
        zpages_plugin = ZPagesPlugin()
        plugins: list[Any] = [zpages_plugin]
    elif mode == "telemetry-no-prop":
        telemetry_plugin = TelemetryPlugin(TelemetryConfig(propagate_trace_headers=False, span_capacity=32))
        plugins = [telemetry_plugin]
    else:
        telemetry_plugin = TelemetryPlugin(TelemetryConfig(propagate_trace_headers=True, span_capacity=32))
        plugins = [telemetry_plugin]

    app = Vertebra(route_handlers=[sync_json, sync_resp, async_json], plugins=plugins)
    monkeypatch.setattr(worker.runtime, "init_transport", lambda **_kwargs: None)
    monkeypatch.setattr(worker.runtime, "get_request_notify_fd", lambda: -1)

    w = Worker(app, max_batches=1, batch_timeout_ms=10)
    runtime = w._setup_runtime()
    try:
        w._start_runtime_mounts(runtime)
        expect_drive_native = mode in {"zpages", "telemetry-no-prop"}
        assert runtime.can_use_drive_native is expect_drive_native

        raw_batches: list[list[Any]] = []
        raw_singles: list[tuple[Any, ...]] = []
        submitted_responses: list[Response] = []
        drive_native_calls: list[list[Any]] = []

        def fake_drive_native_batch(items: list[Any], *, loop_obj: Any = None) -> int:
            drive_native_calls.append(list(items))
            for item in items:
                coro = item[1]
                asyncio.run_coroutine_threadsafe(coro, loop_obj).result(timeout=5.0)
            return len(items)

        raw_single_done = threading.Event()

        def _record_raw_single(*args: Any) -> None:
            raw_singles.append(args)
            raw_single_done.set()

        monkeypatch.setattr(worker.runner, "submit_batch_raw", lambda items: raw_batches.append(list(items)))
        monkeypatch.setattr(worker.runner, "submit_response_raw", _record_raw_single)
        monkeypatch.setattr(worker.runner, "submit_response", submitted_responses.append)
        monkeypatch.setattr(worker.runner, "drive_native_batch", fake_drive_native_batch)

        def fail_materialize(*_args: Any, **_kwargs: Any) -> Response:
            msg = "_materialize_response must not run for plain observation-only returns"
            raise AssertionError(msg)

        monkeypatch.setattr(responses.coercion, "_materialize_response", fail_materialize)

        sync_batch = [
            make_request(handler_id=handler_id("GET", "/sync-json"), request_id=101, path="/sync-json"),
            make_request(handler_id=999999, request_id=102, path="/missing"),
            make_request(handler_id=handler_id("GET", "/sync-resp"), request_id=103, path="/sync-resp"),
        ]
        w._process_batch(
            sync_batch,
            compiled_handlers=runtime.compiled_handlers,
            mount_runners=runtime.mount_runners,
            mount_lookup=runtime.mount_lookup,
            all_sync_native=runtime.all_sync_native,
            native_only=runtime.native_only,
            can_use_drive_native=runtime.can_use_drive_native,
            loop_pool=runtime.loop_pool,
            contexts_premerged=True,
        )

        assert len(raw_batches) == 1
        assert [item[0] for item in raw_batches[0]] == [101, 102]
        assert raw_batches[0][0][1] == 200
        assert raw_batches[0][1][1] == 404
        assert len(submitted_responses) == 1
        assert submitted_responses[0].request_id == 103
        resp_hdrs = {k.lower(): v for k, v in submitted_responses[0].headers}
        assert resp_hdrs[b"traceparent"] == b"00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01"

        async_batch = [
            make_request(handler_id=handler_id("GET", "/async-json"), request_id=104, path="/async-json"),
        ]
        w._process_batch(
            async_batch,
            compiled_handlers=runtime.compiled_handlers,
            mount_runners=runtime.mount_runners,
            mount_lookup=runtime.mount_lookup,
            all_sync_native=runtime.all_sync_native,
            native_only=runtime.native_only,
            can_use_drive_native=runtime.can_use_drive_native,
            loop_pool=runtime.loop_pool,
            contexts_premerged=True,
        )

        if expect_drive_native:
            assert len(drive_native_calls) == 1
            assert raw_singles == []
        else:
            assert raw_single_done.wait(timeout=5.0)
            assert drive_native_calls == []
            assert len(raw_singles) == 1
            assert raw_singles[0][0] == 104
            assert raw_singles[0][1] == 200
            assert b"traceparent" in raw_singles[0][3]

        if zpages_plugin is not None:
            rpcz_status, rpcz_raw = w.zpages.handle_zpage("/rpcz")
            assert rpcz_status == 200
            rpcz = decode_json(rpcz_raw)
            assert rpcz["GET /sync-json"] == {"count": 1, "errors": 0}
            assert rpcz["GET /sync-resp"] == {"count": 1, "errors": 0}
            assert rpcz["GET /async-json"] == {"count": 1, "errors": 0}
            assert rpcz["unmatched"] == {"count": 1, "errors": 0}
        elif telemetry_plugin is not None:
            spans = telemetry_plugin.span_exporter.drain_spans()
            assert len(spans) == 4
            if mode == "telemetry-default":
                assert b"traceparent" in raw_batches[0][0][3]
                assert b"traceparent" in raw_batches[0][1][3]
                sync_json_span = next(span for span in spans if span.name == "GET /sync-json")
                async_json_span = next(span for span in spans if span.name == "GET /async-json")
                assert sync_json_span.span_id.encode("ascii") in raw_batches[0][0][3]
                assert async_json_span.span_id.encode("ascii") in raw_singles[0][3]
    finally:
        w._shutdown_runtime(runtime)


@pytest.mark.parametrize("fastpath", ["asgi", "rsgi", "wsgi"])
def test_worker_single_root_fastpath_uses_batch_has_reserved_without_iterating(
    monkeypatch: pytest.MonkeyPatch,
    fastpath: str,
) -> None:
    """RequestBatch.has_reserved() avoids iterating the batch on single-root ASGI/RSGI/WSGI fast paths."""
    dispatched: list[Any] = []

    class _NoIterBatch:
        def __len__(self) -> int:
            return 3

        def has_reserved(self) -> bool:
            return False

        def _bind_app(self, _app: Any) -> None:
            return None

        def __iter__(self) -> Any:
            msg = "single-root fastpath must not iterate RequestBatch when has_reserved() is False"
            raise AssertionError(msg)

        def __getitem__(self, _index: int) -> Any:
            msg = "single-root fastpath must not index RequestBatch when has_reserved() is False"
            raise AssertionError(msg)

    async def asgi_app(scope: Any, _receive: Any, send: Any) -> None:
        if scope["type"] == "lifespan":
            msg = "no lifespan"
            raise NotImplementedError(msg)
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"ok", "more_body": False})

    async def rsgi_app(_scope: Any, _proto: Any) -> None:
        return None

    def wsgi_app(_environ: Any, start_response: Any) -> list[bytes]:
        start_response("200 OK", [])
        return [b"ok"]

    targets: dict[str, Any] = {"asgi": asgi_app, "rsgi": rsgi_app, "wsgi": wsgi_app}
    monkeypatch.setattr(worker.runtime, "init_transport", lambda **_kwargs: None)
    monkeypatch.setattr(worker.runtime, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(worker.runtime, "resolve_loop_shards", lambda **_kwargs: 1)
    monkeypatch.setattr(worker.runner, "RequestBatch", _NoIterBatch)
    monkeypatch.setattr(worker.runner, "get_batch", lambda _timeout: _NoIterBatch())
    monkeypatch.setattr(worker.runner, "drive_asgi_batch", lambda *_a, **_kw: dispatched.append("asgi"))
    monkeypatch.setattr(worker.runner, "drive_rsgi_batch", lambda *_a, **_kw: dispatched.append("rsgi"))
    monkeypatch.setattr(worker.runner, "drive_wsgi_batch", lambda *_a, **_kw: dispatched.append("wsgi"))

    Worker({}, mounts=[("", targets[fastpath], fastpath)], max_batches=1, batch_timeout_ms=10).run()
    assert dispatched == [fastpath]


def test_worker_handle_websocket_request_only_materializes_headers_on_op_open() -> None:
    """Worker._handle_websocket_request calls req.headers.asgi_items() only for OP_OPEN frames."""
    captured_requests: list[Any] = []
    all_handled = threading.Event()

    class _FakeBridge:
        async def handle(self, ws_req: Any) -> None:
            captured_requests.append(ws_req)
            if len(captured_requests) == 4:
                all_handled.set()

    class _SpyHeaders:
        def __init__(self, items: list[tuple[bytes, bytes]]) -> None:
            self._items = items
            self.calls = 0

        def asgi_items(self) -> list[tuple[bytes, bytes]]:
            self.calls += 1
            return list(self._items)

    class _FakeWsNativeReq:
        def __init__(self, request_id: int, body: bytes, headers: _SpyHeaders) -> None:
            self.request_id = request_id
            self.path = "/ws"
            self.raw_path = b"/ws"
            self.raw_query = b"v=1"
            self.headers = headers
            self.http_version = "1.1"
            self.flags = 0
            self.client = ("127.0.0.1", 5555)
            self.body = body

    w = Worker({})
    w._ws_bridge = cast("Any", _FakeBridge())
    pool = EventLoopPool(size=1, inline_single_loop=False)
    try:
        open_headers = _SpyHeaders([(b"x-ws-auth", b"secret")])
        text_headers = _SpyHeaders([(b"x-should-not-read", b"1")])
        bin_headers = _SpyHeaders([(b"x-should-not-read", b"2")])
        close_headers = _SpyHeaders([(b"x-should-not-read", b"3")])

        w._handle_websocket_request(
            cast("Any", _FakeWsNativeReq(1, struct.pack("<BQ", OP_OPEN, 42), open_headers)),
            pool,
        )
        w._handle_websocket_request(
            cast("Any", _FakeWsNativeReq(2, struct.pack("<BQ", OP_TEXT, 42), text_headers)),
            pool,
        )
        w._handle_websocket_request(
            cast("Any", _FakeWsNativeReq(3, struct.pack("<BQ", OP_BINARY, 42), bin_headers)),
            pool,
        )
        w._handle_websocket_request(
            cast("Any", _FakeWsNativeReq(4, struct.pack("<BQ", OP_CLOSE, 42), close_headers)),
            pool,
        )

        assert all_handled.wait(timeout=5.0)
    finally:
        pool.stop()

    assert open_headers.calls == 1
    assert text_headers.calls == 0
    assert bin_headers.calls == 0
    assert close_headers.calls == 0
    assert len(captured_requests) == 4
    assert list(captured_requests[0].headers) == [(b"x-ws-auth", b"secret")]
    assert tuple(captured_requests[1].headers) == ()
    assert tuple(captured_requests[2].headers) == ()
    assert tuple(captured_requests[3].headers) == ()


def test_worker_explicit_loop_shards_beats_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Explicit Worker(loop_shards=...) takes precedence over VERTEBRA_LOOP_SHARDS."""
    monkeypatch.setenv("VERTEBRA_LOOP_SHARDS", "2")
    monkeypatch.setattr(server_worker_module.runtime, "init_transport", lambda **_kwargs: None)
    monkeypatch.setattr(server_worker_module.runtime, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(GilAuditReport, "audit", classmethod(lambda _cls, **_kwargs: GilAuditReport()))
    w = Worker({}, loop_shards=4)
    rt = server_worker_module.runtime.setup_worker_runtime(w)
    try:
        assert rt.loop_pool.size == 4
    finally:
        rt.loop_pool.stop()


def test_worker_none_loop_shards_uses_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Worker(loop_shards=None) falls back to VERTEBRA_LOOP_SHARDS."""
    monkeypatch.setenv("VERTEBRA_LOOP_SHARDS", "3")
    monkeypatch.setattr(server_worker_module.runtime, "init_transport", lambda **_kwargs: None)
    monkeypatch.setattr(server_worker_module.runtime, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(GilAuditReport, "audit", classmethod(lambda _cls, **_kwargs: GilAuditReport()))
    w = Worker({}, loop_shards=None)
    rt = server_worker_module.runtime.setup_worker_runtime(w)
    try:
        assert rt.loop_pool.size == 3
    finally:
        rt.loop_pool.stop()


@pytest.mark.parametrize(
    ("task_naming", "expect_patched", "expect_shard_prefix"),
    [
        (False, False, False),
        (True, True, True),
        (None, True, True),
    ],
    ids=["disabled-no-patch", "explicit-enabled", "default-preserves-naming"],
)
def test_event_loop_pool_task_naming_toggle(
    task_naming: bool | None,
    expect_patched: bool,
    expect_shard_prefix: bool,
) -> None:
    """Verify task_naming=False skips create_task patching and shard name formatting while keeping shard factory active."""
    pool = EventLoopPool(size=1, inline_single_loop=True, loop_backend=LoopBackend.ASYNCIO, task_naming=task_naming)
    try:
        loop = pool.primary_loop
        assert pool.has_active_shard_factory(0) is True
        assert ("create_task" in loop.__dict__) is expect_patched

        async def _capture_name() -> str:
            current = asyncio.current_task()
            assert current is not None
            return current.get_name()

        task_name = loop.run_until_complete(loop.create_task(_capture_name()))
        assert task_name.startswith("vertebra.loop.shard.0.task.") is expect_shard_prefix
    finally:
        pool.stop()


@pytest.mark.parametrize(
    ("task_naming", "anyio_present", "explicit_name", "expected_cr_code_reads"),
    [
        (True, False, None, 1),
        (True, True, None, 1),
        (True, False, "custom.name", 0),
        (False, False, None, 0),
        (False, True, None, 1),
    ],
    ids=[
        "naming-on-anyio-absent",
        "naming-on-anyio-present-single-read",
        "naming-on-explicit-name-zero-reads",
        "naming-off-anyio-absent-zero-reads",
        "naming-off-anyio-present-single-read",
    ],
)
def test_shard_task_factory_caches_cr_code_once_per_call(
    monkeypatch: pytest.MonkeyPatch,
    task_naming: bool,
    anyio_present: bool,
    explicit_name: str | None,
    expected_cr_code_reads: int,
) -> None:
    """Verify EventLoopPool task factory reads coro.cr_code at most once per task creation call."""
    if anyio_present:
        monkeypatch.setitem(sys.modules, "anyio", ModuleType("anyio"))
    else:
        monkeypatch.delitem(sys.modules, "anyio", raising=False)

    fake_code = compile("pass", "/fake/app/handler.py", "exec").replace(
        co_name="handler",
        co_filename="/fake/app/handler.py",
    )

    class _ProbeCoro:
        def __init__(self) -> None:
            self.reads = 0

        @property
        def cr_code(self) -> Any:
            self.reads += 1
            return fake_code

    pool = EventLoopPool(size=1, inline_single_loop=True, loop_backend=LoopBackend.ASYNCIO, task_naming=task_naming)
    try:
        factory = cast("Callable[..., Any]", pool.primary_loop.get_task_factory())
        probe = _ProbeCoro()
        with monkeypatch.context() as mp:
            mp.setattr(asyncio, "Task", lambda *_args, **_kwargs: SimpleNamespace(done=lambda: True))
            factory(pool.primary_loop, probe, name=explicit_name)
        assert probe.reads == expected_cr_code_reads
    finally:
        pool.stop()


async def test_request_task_reuse_isolates_weakrefs_names_and_done_callbacks() -> None:
    """Non-suspending handlers in one batch never leak weakref state, custom names, or done callbacks."""
    init_transport()
    loop = asyncio.get_running_loop()
    registry: weakref.WeakKeyDictionary[Any, str] = weakref.WeakKeyDictionary()
    seen_registry_hits: list[str | None] = []
    seen_names: list[str] = []
    callbacks_fired: list[int] = []

    async def _touch_weakref(req_id: int) -> bytes:
        task = asyncio.current_task()
        assert task is not None
        seen_registry_hits.append(registry.get(task))
        registry[task] = f"req-{req_id}"
        return b"ok"

    async def _touch_name(req_id: int) -> bytes:
        task = asyncio.current_task()
        assert task is not None
        seen_names.append(task.get_name())
        task.set_name(f"custom-{req_id}")
        return b"ok"

    async def _touch_callback(req_id: int) -> bytes:
        task = asyncio.current_task()
        assert task is not None

        def _record_done(_done: Any, rid: int = req_id) -> None:
            callbacks_fired.append(rid)

        task.add_done_callback(_record_done)
        return b"ok"

    async def _untouched() -> bytes:
        task = asyncio.current_task()
        assert task is not None
        seen_registry_hits.append(registry.get(task))
        seen_names.append(task.get_name())
        return b"ok"

    items = [
        (1, _touch_weakref(1), 200),
        (2, _touch_weakref(2), 200),
        (3, _touch_name(3), 200),
        (4, _touch_name(4), 200),
        (5, _touch_callback(5), 200),
        (6, _touch_callback(6), 200),
        (7, _untouched(), 200),
    ]
    with _ResponseSink() as sink:
        completed = drive_native_batch(items, loop_obj=loop)
    await asyncio.sleep(0)
    assert completed == len(items)
    assert len(sink.raw_responses) == len(items)
    assert seen_registry_hits == [None, None, None]
    assert all(not name.startswith("custom-") for name in seen_names)
    assert sorted(callbacks_fired) == [5, 6]
