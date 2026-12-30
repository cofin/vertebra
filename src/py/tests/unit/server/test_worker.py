"""Tests for vertebra.server.worker, vertebra.server.loops, and vertebra.server.mounts.spec."""

import asyncio
import contextlib
import gc
import inspect
import logging
import os
import runpy
import signal
import struct
import sys
import threading
import time
import tracemalloc
import weakref
from collections.abc import AsyncIterator, Callable, Iterator, Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any, cast

import msgspec
import pytest

from tests._support.http import make_request
from vertebra._vertebra import Request, Response, drive_native_batch, init_transport
from vertebra._vertebra import TestResponseSink as _ResponseSink
from vertebra.di import Provider
from vertebra.framework.app import Vertebra
from vertebra.framework.exceptions import HTTPException, NotFoundException
from vertebra.framework.frontend.static import StaticFilesConfig, StaticFilesPlugin
from vertebra.framework.middleware import CORSConfig, NextHandler
from vertebra.framework.problem_details import ProblemDetailsConfig, ProblemDetailsException, ProblemDetailsPlugin
from vertebra.framework.routing.router import get, handler_id
from vertebra.framework.telemetry import TelemetryConfig, TelemetryPlugin
from vertebra.server import responses, worker
from vertebra.server import worker as server_worker_module
from vertebra.server.dispatch.batch import (
    WEBSOCKET_HANDLER_ID,
    ZPAGES_HANDLER_ID,
    get_worker_executor,
    shutdown_worker_executor,
)
from vertebra.server.dispatch.exceptions import ExceptionDispatchContext, handle_exception_sync
from vertebra.server.dispatch.handlers import HandlerSpec, compile_handler_table
from vertebra.server.gil_audit import GilAuditReport
from vertebra.server.loops import TASKZ_PROBE_TASK_NAME, EventLoopPool, LoopBackend
from vertebra.server.mounts.middleware import MiddlewareMountRunner
from vertebra.server.mounts.spec import AsgiMountRunner, instantiate_mount_runners
from vertebra.server.platform import ZPagesPlugin, ZPagesRegistry
from vertebra.server.protocols.asgi.runner import AsgiRunner
from vertebra.server.protocols.asgi.ws_bridge import (
    OP_BINARY,
    OP_CLOSE,
    OP_OPEN,
    OP_TEXT,
    OUT_TEXT,
    AsgiWebSocketRegistry,
    AsgiWebSocketRequest,
)
from vertebra.server.protocols.rsgi.adapter import RsgiAdapter
from vertebra.server.responses.coercion import format_default_native_error
from vertebra.server.responses.media import JSON_CONTENT_TYPE_COMPACT
from vertebra.server.worker import Worker, WorkerStartupError
from vertebra.server.worker import lifespan as worker_lifespan
from vertebra.server.worker import runner as worker_runner_module
from vertebra.supervisor import _worker as worker_module
from vertebra.telemetry.otel import EventLoopRecorder
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.lifecycle import LameDuckController
from vertebra.utils.module_loader import import_app, import_optional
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
        runner = AsgiMountRunner(never_responds, pool, batch_timeout=0.05)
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
        runner = AsgiMountRunner(slow_asgi, pool, batch_timeout=0.05)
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
        mounts = instantiate_mount_runners([("/api", _ok_asgi, "asgi")], pool)
        runner = mounts[0][1]
        assert isinstance(runner, AsgiMountRunner)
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
            instantiate_mount_runners([("/api", _ok_asgi, "asgi")], pool)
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
        lambda _timeout: [make_request(handler_id=ZPAGES_HANDLER_ID, request_id=41, path="/statusz")],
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
    assert content_type == JSON_CONTENT_TYPE_COMPACT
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
            [make_request(handler_id=ZPAGES_HANDLER_ID, request_id=42, path="/statusz")]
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
    assert content_type == JSON_CONTENT_TYPE_COMPACT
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
        lambda _timeout: _FakeRequestBatch([make_request(handler_id=WEBSOCKET_HANDLER_ID, request_id=9, path="/ws")]),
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
        [make_request(handler_id=ZPAGES_HANDLER_ID, request_id=55, path="/taskz")],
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
    assert content_type == JSON_CONTENT_TYPE_COMPACT
    payload = decode_json(body)
    task_names = {entry["task_name"] for entry in payload["tasks"]}
    assert "shard-active-job" in task_names
    assert TASKZ_PROBE_TASK_NAME not in task_names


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
        lambda _timeout: [make_request(handler_id=ZPAGES_HANDLER_ID, request_id=77, path="/brokerz")],
    )
    monkeypatch.setattr(worker.runner, "submit_response_raw", fake_submit_response_raw)
    zpages = ZPagesRegistry("broken-broker")
    zpages.register_broker("bad", broken_broker)
    w = Worker({}, zpages=zpages, max_batches=1, batch_timeout_ms=10)
    w.run()

    assert raw_submissions == [
        (77, 500, b'{"error":"zpages_internal_error"}', JSON_CONTENT_TYPE_COMPACT),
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
                    handler_id=ZPAGES_HANDLER_ID,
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
        assert content_type == JSON_CONTENT_TYPE_COMPACT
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
        mounts = instantiate_mount_runners(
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

        monkeypatch.setattr(responses.coercion, "materialize_response", fail_materialize)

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


_EXCEPTION_LOGGER = "vertebra.server.exceptions"
_UNKNOWN_HANDLER_ID = 0xDEAD
_RICH_BOX_CHARACTERS = "╭╮╰╯│─"


class _DomainOutage(Exception):
    """Domain failure mapped to a 503 Problem Details response."""


class _WorkerExcHarness:
    """Captured Worker._process_batch output for one or more batches."""

    def __init__(self) -> None:
        self.responses: list[Any] = []
        self.raw: list[tuple[Any, ...]] = []
        self.driven: list[int] = []

    def response_for(self, request_id: int) -> Any:
        matches = [resp for resp in self.responses if resp.request_id == request_id]
        assert len(matches) == 1, f"expected one response for request {request_id}, got {len(matches)}"
        return matches[0]

    def raw_for(self, request_id: int) -> tuple[Any, ...]:
        matches = [item for item in self.raw if item[0] == request_id]
        assert len(matches) == 1, f"expected one raw item for request {request_id}, got {len(matches)}"
        return matches[0]


def _header_map(response: Any) -> dict[str, str]:
    raw = response.headers or []
    items = raw.items() if isinstance(raw, dict) else raw
    return {
        (k.decode() if isinstance(k, bytes) else k).lower(): (v.decode() if isinstance(v, bytes) else v)
        for k, v in items
    }


def _policy_records(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [record for record in caplog.records if record.name == _EXCEPTION_LOGGER]


def _app_handler_id(app: Vertebra, path: str) -> int:
    return next(hid for hid, info in app.handler_index.items() if info.path == path)


def _app_request(
    app: Vertebra,
    path: str,
    request_id: int,
    headers: list[tuple[str, str]] | None = None,
) -> Request:
    return Request.from_parts("GET", path, b"", request_id, _app_handler_id(app, path), headers)


def _has_running_loop() -> bool:
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return False
    return True


async def _drain_scheduled() -> None:
    for _ in range(5):
        await asyncio.sleep(0)


def _process_exc_batch(
    monkeypatch: pytest.MonkeyPatch,
    worker_obj: Worker,
    batch: list[Any],
    *,
    compiled: dict[int, HandlerSpec] | None = None,
    all_sync_native: bool = False,
    native_only: bool = True,
    allow_drive_native: bool = True,
) -> _WorkerExcHarness:
    """Run one batch through Worker._process_batch with submission seams captured."""
    harness = _WorkerExcHarness()
    loop_pool = EventLoopPool(size=1, inline_single_loop=True)

    def fake_submit_response_raw(request_id: int, status: int, body: Any, *rest: Any) -> None:
        harness.raw.append((request_id, status, bytes(body), *rest))

    def fake_submit_batch_raw(items: list[tuple[Any, ...]]) -> None:
        harness.raw.extend((item[0], item[1], bytes(item[2]), *item[3:]) for item in items)

    def fake_drive_native_batch(items: Sequence[tuple[Any, ...]], *, loop_obj: Any = None) -> int:
        if not allow_drive_native:
            for item in items:
                item[1].close()
            msg = "custom pipeline routes must not use drive_native_batch"
            raise AssertionError(msg)
        for item in items:
            req_id, coro, status, req, *_ = item
            harness.driven.append(req_id)
            try:
                result = loop_obj.run_until_complete(coro)
            except (HTTPException, RuntimeError, ValueError, _DomainOutage) as exc:
                result = format_default_native_error(exc, req_id, req.method, req.path)
            if isinstance(result, Response):
                if result.request_id == 0:
                    result.request_id = req_id
                harness.responses.append(result)
            else:
                harness.raw.append((req_id, status, result))
        return len(items)

    monkeypatch.setattr(worker.runner, "submit_response", harness.responses.append)
    monkeypatch.setattr(worker.runner, "submit_response_raw", fake_submit_response_raw)
    monkeypatch.setattr(worker.runner, "submit_batch_raw", fake_submit_batch_raw)
    monkeypatch.setattr(worker.runner, "drive_native_batch", fake_drive_native_batch)

    try:
        worker_obj._process_batch(
            batch,
            compiled_handlers=compiled if compiled is not None else compile_handler_table(worker_obj._handlers),
            mount_runners=[],
            mount_lookup={},
            all_sync_native=all_sync_native,
            native_only=native_only,
            loop_pool=loop_pool,
        )
        loop_pool.primary_loop.run_until_complete(_drain_scheduled())
    finally:
        loop_pool.stop()
    return harness


def _raising_invoker(_request: Any) -> Any:
    msg = "pre-invoke boom"
    raise RuntimeError(msg)


@pytest.mark.parametrize("all_sync_native", [True, False], ids=["all-sync-native", "native-only"])
def test_sync_crash_submits_500_and_logs_traceback_without_dropping_batch_items(
    all_sync_native: bool,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    @get("/ok")
    def ok() -> dict[str, bool]:
        return {"ok": True}

    @get("/boom")
    def boom() -> dict[str, bool]:
        msg = "worker boom"
        raise RuntimeError(msg)

    app = Vertebra(route_handlers=[ok, boom])
    batch = [_app_request(app, "/ok", 11), _app_request(app, "/boom", 12), _app_request(app, "/ok", 13)]
    with caplog.at_level(logging.DEBUG):
        harness = _process_exc_batch(monkeypatch, Worker(app), batch, all_sync_native=all_sync_native)

    assert sorted(item[0] for item in harness.raw) == [11, 13]
    assert decode_json(harness.raw_for(11)[2]) == {"ok": True}
    error = harness.response_for(12)
    assert error.status == 500
    assert _header_map(error)["content-type"].startswith("application/json")
    assert decode_json(error.body)["status_code"] == 500
    assert b"worker boom" not in bytes(error.body)

    records = _policy_records(caplog)
    assert len(records) == 1
    assert records[0].levelno == logging.ERROR
    assert isinstance(records[0].exc_info, tuple)
    assert records[0].exc_info[0] is RuntimeError
    message = records[0].getMessage()
    assert "GET" in message
    assert "/boom" in message
    assert "request_id=12" in message


def test_async_pre_invoke_crash_submits_500_and_logs_traceback(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    @get("/ok")
    def ok() -> bytes:
        return b"fine"

    @get("/guarded")
    async def guarded() -> dict[str, bool]:
        return {"ok": True}

    app = Vertebra(route_handlers=[ok, guarded])
    compiled = compile_handler_table(app._handlers)
    guarded_id = _app_handler_id(app, "/guarded")
    assert compiled[guarded_id].is_async
    compiled[guarded_id] = msgspec.structs.replace(compiled[guarded_id], invoker=_raising_invoker)

    batch = [_app_request(app, "/ok", 21), _app_request(app, "/guarded", 22)]
    with caplog.at_level(logging.DEBUG):
        harness = _process_exc_batch(monkeypatch, Worker(app), batch, compiled=compiled)

    assert harness.raw_for(21)[:3] == (21, 200, b"fine")
    assert harness.driven == []
    error = harness.response_for(22)
    assert error.status == 500
    assert decode_json(error.body)["status_code"] == 500

    records = _policy_records(caplog)
    assert len(records) == 1
    assert records[0].levelno == logging.ERROR
    assert records[0].exc_info is not None
    assert "/guarded" in records[0].getMessage()


def test_hook_free_async_crash_is_guarded_inside_drive_native_batch(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    async def async_ok() -> bytes:
        return b"async-ok"

    async def async_missing() -> bytes:
        raise NotFoundException(detail="gone")

    async def async_boom() -> bytes:
        msg = "native boom"
        raise RuntimeError(msg)

    worker_obj = Worker({1: async_ok, 2: async_missing, 3: async_boom})
    batch = [
        Request.from_parts("GET", "/ok", b"", 31, 1),
        Request.from_parts("GET", "/missing", b"", 32, 2),
        Request.from_parts("GET", "/boom", b"", 33, 3),
        Request.from_parts("GET", "/nowhere", b"", 34, _UNKNOWN_HANDLER_ID),
    ]
    with caplog.at_level(logging.DEBUG):
        harness = _process_exc_batch(monkeypatch, worker_obj, batch)

    assert harness.driven == [31, 32, 33]
    assert harness.raw_for(31) == (31, 200, b"async-ok")
    assert harness.raw_for(34) == (34, 404, b"not found")
    missing = harness.response_for(32)
    assert missing.status == 404
    assert decode_json(missing.body) == {"status_code": 404, "detail": "gone"}
    assert harness.response_for(33).status == 500

    records = _policy_records(caplog)
    assert len(records) == 1
    assert records[0].exc_info is not None
    message = records[0].getMessage()
    assert "/boom" in message
    assert "request_id=33" in message


def test_worker_real_drive_native_batch_maps_default_async_errors(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Real drive_native_batch maps default async 404/500 exceptions lazily without monkeypatching drive_native_batch."""
    init_transport()
    captured: list[Response] = []
    real_handle = handle_exception_sync

    def spy_handle_exception_sync(*args: Any, **kwargs: Any) -> Any:
        resp = real_handle(*args, **kwargs)
        if isinstance(resp, Response):
            captured.append(resp)
        return resp

    monkeypatch.setattr(responses.coercion, "handle_exception_sync", spy_handle_exception_sync)

    async def async_ok() -> bytes:
        return b"async-ok"

    async def async_missing() -> bytes:
        raise NotFoundException(detail="gone")

    async def async_boom() -> bytes:
        msg = "real native boom"
        raise RuntimeError(msg)

    worker_obj = Worker({1: async_ok, 2: async_missing, 3: async_boom})
    compiled = compile_handler_table(worker_obj._handlers)
    batch = [
        Request.from_parts("GET", "/ok", b"", 41, 1),
        Request.from_parts("GET", "/missing", b"", 42, 2),
        Request.from_parts("GET", "/boom", b"", 43, 3),
    ]
    loop_pool = EventLoopPool(size=1, inline_single_loop=True)
    try:
        with caplog.at_level(logging.DEBUG):
            worker_obj._process_batch(
                batch,
                compiled_handlers=compiled,
                mount_runners=[],
                mount_lookup={},
                all_sync_native=False,
                native_only=True,
                loop_pool=loop_pool,
            )
            loop_pool.primary_loop.run_until_complete(_drain_scheduled())
    finally:
        loop_pool.stop()

    by_id = {resp.request_id: resp for resp in captured}
    assert sorted(by_id) == [42, 43]
    assert by_id[42].status == 404
    assert decode_json(by_id[42].body) == {"status_code": 404, "detail": "gone"}
    assert by_id[43].status == 500
    assert decode_json(by_id[43].body) == {"status_code": 500, "detail": "Internal Server Error"}

    records = _policy_records(caplog)
    assert len(records) == 1
    assert records[0].exc_info is not None
    message = records[0].getMessage()
    assert "GET" in message
    assert "/boom" in message
    assert "request_id=43" in message


class _WorkerTag:
    """Custom payload value serialized via Worker type_encoders."""

    def __init__(self, label: str) -> None:
        self.label = label


def test_worker_async_route_with_type_encoders_bypasses_drive_native_batch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Worker routes with custom type_encoders bypass drive_native_batch so HTTPException extra uses custom encoders."""
    encoders: dict[Any, Callable[[Any], Any]] = {_WorkerTag: lambda tag: f"worker:{tag.label}"}

    @get("/tagged", type_encoders=encoders)
    async def tagged() -> dict[str, bool]:
        raise HTTPException(status_code=422, detail="invalid tag", extra={"tag": _WorkerTag("beta")})

    app = Vertebra(route_handlers=[tagged])
    harness = _process_exc_batch(
        monkeypatch,
        Worker(app),
        [_app_request(app, "/tagged", 55)],
        allow_drive_native=False,
    )
    assert harness.driven == []
    resp = harness.response_for(55)
    assert resp.status == 422
    assert decode_json(resp.body) == {
        "status_code": 422,
        "detail": "invalid tag",
        "extra": {"tag": "worker:beta"},
    }


@pytest.mark.parametrize("is_async", [False, True], ids=["sync-route", "async-route"])
def test_problem_details_plugin_end_to_end(
    is_async: bool,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    def _raise_missing() -> dict[str, bool]:
        raise NotFoundException(detail="no such widget")

    def _raise_outage() -> dict[str, bool]:
        msg = "database offline"
        raise _DomainOutage(msg)

    async def _raise_missing_async() -> dict[str, bool]:
        raise NotFoundException(detail="no such widget")

    async def _raise_outage_async() -> dict[str, bool]:
        msg = "database offline"
        raise _DomainOutage(msg)

    def _to_problem(exc: Any) -> ProblemDetailsException:
        return ProblemDetailsException(detail=str(exc), status_code=503, title="Outage")

    missing_fn: Callable[..., Any] = _raise_missing_async if is_async else _raise_missing
    outage_fn: Callable[..., Any] = _raise_outage_async if is_async else _raise_outage
    app = Vertebra(
        route_handlers=[get("/missing")(missing_fn), get("/outage")(outage_fn)],
        plugins=[
            ProblemDetailsPlugin(
                ProblemDetailsConfig(
                    enable_for_all_http_exceptions=True,
                    exception_to_problem_detail_map={_DomainOutage: _to_problem},
                )
            )
        ],
    )
    worker_obj = Worker(app)

    with caplog.at_level(logging.DEBUG):
        missing_run = _process_exc_batch(
            monkeypatch, worker_obj, [_app_request(app, "/missing", 41)], allow_drive_native=False
        )
    missing = missing_run.response_for(41)
    assert missing.status == 404
    assert _header_map(missing)["content-type"].startswith("application/problem+json")
    assert decode_json(missing.body)["status"] == 404
    assert decode_json(missing.body)["detail"] == "no such widget"
    assert _policy_records(caplog) == []

    caplog.clear()
    with caplog.at_level(logging.DEBUG):
        outage_run = _process_exc_batch(
            monkeypatch, worker_obj, [_app_request(app, "/outage", 42)], allow_drive_native=False
        )
    outage = outage_run.response_for(42)
    assert outage.status == 503
    assert _header_map(outage)["content-type"].startswith("application/problem+json")
    assert decode_json(outage.body)["status"] == 503
    assert decode_json(outage.body)["detail"] == "database offline"
    records = _policy_records(caplog)
    assert len(records) == 1
    assert records[0].exc_info is None
    assert "/outage" in records[0].getMessage()
    assert "503" in records[0].getMessage()


def test_sync_before_send_runs_inline_alongside_async_exception_handler(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    before_send_calls: list[tuple[int, bool]] = []
    after_exception_calls: list[tuple[str, str]] = []
    handler_calls: list[str] = []

    def add_hook_header(response: Any, _request: Any) -> Any:
        before_send_calls.append((response.status, _has_running_loop()))
        return Response(
            status=response.status,
            body=bytes(response.body),
            headers=[*_header_map(response).items(), ("x-hook", "1")],
            request_id=response.request_id,
        )

    def record_exception(exc: Exception, request: Any) -> None:
        after_exception_calls.append((type(exc).__name__, request.path))

    async def bad_request_handler(request: Any, exc: Exception) -> Any:
        await asyncio.sleep(0)
        handler_calls.append(request.path)
        return Response(status=400, body=b'{"custom":"bad"}', headers=[("content-type", "application/json")])

    @get("/ok")
    def ok() -> dict[str, bool]:
        return {"ok": True}

    @get("/bad")
    def bad() -> dict[str, bool]:
        raise HTTPException(detail="nope", status_code=400)

    app = Vertebra(
        route_handlers=[ok, bad],
        exception_handlers={400: bad_request_handler},
        after_exception=[record_exception],
        before_send=[add_hook_header],
    )
    batch = [_app_request(app, "/ok", 51), _app_request(app, "/bad", 52)]
    with caplog.at_level(logging.DEBUG):
        harness = _process_exc_batch(monkeypatch, Worker(app), batch, all_sync_native=True)

    assert harness.raw == []
    ok_response = harness.response_for(51)
    assert ok_response.status == 200
    assert decode_json(ok_response.body) == {"ok": True}
    assert _header_map(ok_response)["x-hook"] == "1"
    bad_response = harness.response_for(52)
    assert bad_response.status == 400
    assert bytes(bad_response.body) == b'{"custom":"bad"}'
    assert _header_map(bad_response)["x-hook"] == "1"

    assert before_send_calls == [(200, False), (400, True)]
    assert handler_calls == ["/bad"]
    assert after_exception_calls == [("HTTPException", "/bad")]
    assert _policy_records(caplog) == []


def test_debug_async_crash_negotiates_plain_text_traceback_with_real_request(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    @get("/bad-state")
    async def bad_state() -> dict[str, bool]:
        msg = "bad state"
        raise ValueError(msg)

    app = Vertebra(route_handlers=[bad_state], debug=True)
    batch = [_app_request(app, "/bad-state", 61, [("accept", "text/plain")])]
    with caplog.at_level(logging.DEBUG):
        harness = _process_exc_batch(monkeypatch, Worker(app), batch, allow_drive_native=False)

    assert harness.driven == []
    response = harness.response_for(61)
    assert response.status == 500
    assert _header_map(response)["content-type"].startswith("text/plain")
    text = bytes(response.body).decode("utf-8")
    assert "Traceback (most recent call last)" in text
    assert "ValueError: bad state" in text
    assert not any(char in text for char in _RICH_BOX_CHARACTERS)
    assert len(_policy_records(caplog)) == 1


class _ForeignApp:
    """Non-Vertebra application exposing same-named hook attributes with incompatible signatures."""

    debug = True

    def __init__(self) -> None:
        self.calls: list[str] = []
        self.exception_handlers = {404: self._record("exception_handler")}
        self.after_exception = [self._record("after_exception")]
        self.before_send = [self._record("before_send")]

    def _record(self, name: str) -> Callable[..., Any]:
        def _hook(*_args: Any, **_kwargs: Any) -> None:
            self.calls.append(name)

        return _hook


@pytest.mark.parametrize(
    "build_app_obj",
    [pytest.param(lambda: None, id="no-app"), pytest.param(_ForeignApp, id="foreign-app")],
)
def test_handler_map_worker_keeps_raw_fast_path_and_default_policy(
    build_app_obj: Callable[[], Any],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    def ok() -> bytes:
        return b"fine"

    def teapot() -> bytes:
        raise HTTPException(detail="short and stout", status_code=418)

    def boom() -> bytes:
        msg = "dict boom"
        raise RuntimeError(msg)

    app_obj = build_app_obj()
    worker_obj = Worker({1: ok, 2: teapot, 3: boom}, app_obj=app_obj)
    batch = [
        Request.from_parts("GET", "/ok", b"", 81, 1),
        Request.from_parts("GET", "/teapot", b"", 82, 2),
        Request.from_parts("GET", "/boom", b"", 83, 3),
        Request.from_parts("GET", "/nowhere", b"", 84, _UNKNOWN_HANDLER_ID),
    ]
    with caplog.at_level(logging.DEBUG):
        harness = _process_exc_batch(monkeypatch, worker_obj, batch, all_sync_native=True)

    assert harness.raw_for(81) == (81, 200, b"fine")
    assert harness.raw_for(84) == (84, 404, b"not found")
    teapot_response = harness.response_for(82)
    assert teapot_response.status == 418
    assert decode_json(teapot_response.body) == {"status_code": 418, "detail": "short and stout"}
    crash = harness.response_for(83)
    assert crash.status == 500
    assert _header_map(crash)["content-type"].startswith("application/json")
    assert b"dict boom" not in bytes(crash.body)

    records = _policy_records(caplog)
    assert len(records) == 1
    assert records[0].exc_info is not None
    assert "request_id=83" in records[0].getMessage()
    if app_obj is not None:
        assert app_obj.calls == []


def test_worker_error_handler_receives_real_request_on_sync_crash(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[tuple[str, str]] = []

    def boom() -> bytes:
        msg = "worker boom"
        raise RuntimeError(msg)

    def worker_error_handler(request: Any, exc: Exception) -> Any:
        seen.append((request.path, str(exc)))
        return Response(status=418, body=b"handled", request_id=request.request_id)

    worker_obj = Worker({1: boom}, error_handler=worker_error_handler)
    assert not hasattr(worker_obj, "_error_handler")
    assert worker_obj._exception_context.has_custom_pipeline is True
    batch = [Request.from_parts("GET", "/worker-error", b"", 91, 1)]
    harness = _process_exc_batch(monkeypatch, worker_obj, batch, all_sync_native=True)

    assert seen == [("/worker-error", "worker boom")]
    response = harness.response_for(91)
    assert response.status == 418
    assert bytes(response.body) == b"handled"


def test_worker_unmatched_handler_id_uses_mapped_404_handler(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Worker._process_batch routes unknown handler IDs through mapped 404 handlers."""

    def _sync_404(_request: Any, _exc: Exception) -> Any:
        return Response(status=404, body=b'{"custom":"sync"}', headers=[("content-type", "application/json")])

    @get("/ok")
    def ok() -> bytes:
        return b"fine"

    app = Vertebra(route_handlers=[ok], exception_handlers={404: _sync_404})
    batch = [_app_request(app, "/ok", 71), Request.from_parts("GET", "/nowhere", b"", 72, _UNKNOWN_HANDLER_ID)]
    with caplog.at_level(logging.DEBUG):
        harness = _process_exc_batch(monkeypatch, Worker(app), batch, all_sync_native=True)

    assert harness.raw_for(71)[:3] == (71, 200, b"fine")
    response = harness.response_for(72)
    assert response.status == 404
    assert _header_map(response)["content-type"].startswith("application/json")
    assert b'"sync"' in bytes(response.body).replace(b" ", b"")
    assert _policy_records(caplog) == []


def test_asgi_event_loop_pool_sharded_mount_runners() -> None:
    """Verify EventLoopPool exposes loop shards and _instantiate_mount_runners shards ASGI mounts."""
    pool = EventLoopPool(size=2)
    try:
        assert len(pool.loops) == 2

        async def _dummy_asgi(scope: Any, receive: Any, send: Any) -> None:
            _ = (scope, receive)
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"ok"})

        mounts = instantiate_mount_runners([("/api", _dummy_asgi, "asgi")], pool)
        assert len(mounts) == 1
        prefix, runner, proto = mounts[0]
        assert prefix == "/api"
        assert proto == "asgi"
        assert isinstance(runner, AsgiMountRunner)
        assert type(runner).__name__ == "AsgiMountRunner"
    finally:
        pool.stop()


def test_event_loop_pool_uses_uvloop_and_supports_inline_single_loop(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify EventLoopPool uses uvloop on POSIX when available and inline_single_loop avoids extra threads."""
    monkeypatch.delenv("VERTEBRA_LOOP", raising=False)
    uvloop_mod = import_optional("uvloop")
    inline_pool = EventLoopPool(size=1, inline_single_loop=True)
    try:
        assert inline_pool.size == 1
        assert len(inline_pool._threads) == 0
        if sys.platform != "win32" and uvloop_mod is not None:
            assert isinstance(inline_pool.primary_loop, uvloop_mod.Loop)
    finally:
        inline_pool.stop()


def test_asgi_runner_and_rsgi_adapter_spawn_batch_use_rust_drivers() -> None:
    """Verify AsgiRunner.spawn_batch and RsgiAdapter.spawn_batch execute unary batches via Rust drivers."""
    init_transport()
    asgi_seen: list[str] = []
    rsgi_seen: list[str] = []

    async def fast_asgi(scope: Any, receive: Any, send: Any) -> None:
        await receive()
        asgi_seen.append(scope["path"])
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"ok"})

    class FastRsgi:
        async def __rsgi__(self, scope: Any, protocol: Any) -> None:
            rsgi_seen.append(scope.path)
            protocol.response_bytes(200, [], b"ok")

    loop = asyncio.new_event_loop()
    try:
        runner = AsgiRunner(fast_asgi, loop=loop, mount_prefix="/v1")
        rsgi_adapter = RsgiAdapter(cast("Any", FastRsgi()), mount_prefix="/v1")
        reqs = [
            Request.from_parts("GET", "/v1/one", b"", request_id=951),
            Request.from_parts("GET", "/v1/two", b"", request_id=952),
        ]
        runner.spawn_batch(reqs)
        inline_rsgi = rsgi_adapter.spawn_batch(reqs, loop=loop)
        assert asgi_seen == ["/one", "/two"]
        assert rsgi_seen == ["/one", "/two"]
        assert inline_rsgi == 2
    finally:
        loop.close()


def test_worker_native_only_mixed_sync_async_bypasses_partition_batch(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify Worker.run native_only executes mixed sync and async routes without partition_batch."""

    def sync_ok() -> bytes:
        return b"sync-ok"

    async def async_ok() -> bytes:
        return b"async-ok"

    submitted_raw: list[Any] = []
    driven_async: list[tuple[int, int, bytes]] = []

    def fail_partition(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("partition_batch must not be called on native_only batches")

    def fake_submit_batch_raw(items: list[Any]) -> None:
        submitted_raw.extend(items)

    def fake_drive_native_batch(items: list[tuple[Any, ...]], *, loop_obj: Any = None) -> int:
        del loop_obj
        for item in items:
            req_id, coro, status = item[:3]
            result = asyncio.run(coro)
            driven_async.append((req_id, status, result))
        return len(items)

    batch = [
        Request.from_parts("GET", "/sync", b"", request_id=101, handler_id=1),
        Request.from_parts("GET", "/async", b"", request_id=102, handler_id=2),
        Request.from_parts("GET", "/missing", b"", request_id=103, handler_id=99),
    ]
    monkeypatch.setattr(worker.runtime, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(worker.runtime, "resolve_loop_shards", lambda **_kwargs: 1)
    monkeypatch.setattr(worker.runner, "get_batch", lambda _timeout: batch)
    monkeypatch.setattr(worker.runner, "partition_batch", fail_partition)
    monkeypatch.setattr(worker.runner, "submit_batch_raw", fake_submit_batch_raw)
    monkeypatch.setattr(worker.runner, "drive_native_batch", fake_drive_native_batch)

    Worker({1: sync_ok, 2: async_ok}, max_batches=1, batch_timeout_ms=10).run()

    assert submitted_raw == [(101, 200, b"sync-ok"), (103, 404, b"not found")]
    assert driven_async == [(102, 200, b"async-ok")]


def test_inline_event_loop_splits_notify_clear_and_grace_yield(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify Worker.run inline event loop skips wakeup clear on call_soon turns and arms sleep when empty."""
    clear_calls = 0
    prepare_calls = 0
    cancel_calls = 0
    processed_batches: list[int] = []
    stop_event = threading.Event()
    batches: list[Any] = [
        [Request.from_parts("GET", "/one", b"", request_id=1, handler_id=1)],
        None,
        None,
    ]
    poll_idx = 0

    async def async_dummy() -> bytes:
        return b"ok"

    def fake_try_get_batch() -> Any:
        nonlocal poll_idx
        if poll_idx < len(batches):
            item = batches[poll_idx]
            poll_idx += 1
            return item
        return None

    def fake_clear() -> None:
        nonlocal clear_calls
        clear_calls += 1

    def fake_cancel() -> None:
        nonlocal cancel_calls
        cancel_calls += 1

    def fake_prepare() -> bool:
        nonlocal prepare_calls
        prepare_calls += 1
        stop_event.set()
        return True

    r_fd, w_fd = os.pipe()
    monkeypatch.setattr(worker.runtime, "get_request_notify_fd", lambda: r_fd)
    monkeypatch.setattr(worker.runtime, "resolve_loop_shards", lambda **_kwargs: 1)
    monkeypatch.setattr(worker.runner, "try_get_batch", fake_try_get_batch)
    monkeypatch.setattr(worker.runner, "cancel_and_clear_request_sleep", fake_clear)
    monkeypatch.setattr(worker.runner, "cancel_request_sleep", fake_cancel)
    monkeypatch.setattr(worker.runner, "prepare_request_sleep", fake_prepare)
    monkeypatch.setattr(worker.runner, "submit_batch_raw", lambda items: processed_batches.append(len(items)))

    worker_obj = Worker({1: lambda: b"ok", 2: async_dummy}, max_batches=10, stop_event=stop_event, batch_timeout_ms=50)
    try:
        worker_obj.run()
    finally:
        os.close(r_fd)
        os.close(w_fd)

    assert processed_batches == [1]
    assert clear_calls == 0
    assert prepare_calls == 1
    assert cancel_calls >= 1


def test_worker_native_only_async_error_passes_request_to_custom_error_handler(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify Worker.run native_only passes the real Request to custom error_handler when an async route raises."""
    seen_paths: list[str] = []
    submitted: list[Any] = []
    stop_event = threading.Event()

    async def boom() -> bytes:
        msg = "boom"
        raise RuntimeError(msg)

    def custom_error_handler(request: Any, exc: Exception) -> Any:
        del exc
        seen_paths.append(request.path)
        return Response(status=418, body=b"handled", request_id=request.request_id)

    def fake_submit_response(resp: Any) -> None:
        submitted.append(resp)
        stop_event.set()

    pending_batches: list[list[Request]] = [
        [Request.from_parts("GET", "/failing-async", b"", request_id=77, handler_id=1)],
    ]

    def fake_get_batch(_timeout: int) -> list[Request]:
        if pending_batches:
            return pending_batches.pop(0)
        stop_event.wait(timeout=2.0)
        return []

    monkeypatch.setattr(worker.runtime, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(worker.runtime, "resolve_loop_shards", lambda **_kwargs: 1)
    monkeypatch.setattr(worker.runner, "get_batch", fake_get_batch)
    monkeypatch.setattr(worker.runner, "submit_response", fake_submit_response)

    Worker({1: boom}, error_handler=custom_error_handler, stop_event=stop_event, batch_timeout_ms=10).run()

    assert seen_paths == ["/failing-async"]
    assert len(submitted) == 1
    assert submitted[0].status == 418
    assert submitted[0].body == b"handled"


def test_inline_event_loop_on_notify_readable_clears_eventfd_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify Worker.run inline event loop invokes clear_request_notification on real reader wakeups."""
    clear_calls = 0
    processed_batches: list[int] = []
    r_fd, w_fd = os.pipe()
    os.set_blocking(r_fd, False)
    woke = False

    async def async_dummy() -> bytes:
        return b"ok"

    def fake_try_get_batch() -> Any:
        if woke:
            return [Request.from_parts("GET", "/woke", b"", request_id=2, handler_id=1)]
        return None

    def fake_clear() -> None:
        nonlocal clear_calls
        clear_calls += 1
        os.read(r_fd, 64)

    def fake_prepare() -> bool:
        nonlocal woke
        if not woke:
            woke = True
            os.write(w_fd, b"x")
        return True

    monkeypatch.setattr(worker.runtime, "get_request_notify_fd", lambda: r_fd)
    monkeypatch.setattr(worker.runtime, "resolve_loop_shards", lambda **_kwargs: 1)
    monkeypatch.setattr(worker.runner, "try_get_batch", fake_try_get_batch)
    monkeypatch.setattr(worker.runner, "cancel_and_clear_request_sleep", fake_clear)
    monkeypatch.setattr(worker.runner, "cancel_request_sleep", lambda: None)
    monkeypatch.setattr(worker.runner, "prepare_request_sleep", fake_prepare)
    monkeypatch.setattr(worker.runner, "submit_batch_raw", lambda items: processed_batches.append(len(items)))

    worker_obj = Worker({1: lambda: b"ok", 2: async_dummy}, max_batches=1, batch_timeout_ms=50)
    try:
        worker_obj.run()
    finally:
        os.close(r_fd)
        os.close(w_fd)

    assert clear_calls == 1
    assert processed_batches == [1]


def test_worker_multi_loop_pool_spawns_async_coros_without_drive_native_batch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify Worker.run with multi-shard EventLoopPool skips drive_native_batch and spawns async handlers across the pool."""
    submitted = threading.Event()
    stop_event = threading.Event()
    raw_items: list[tuple[Any, ...]] = []

    async def async_ok() -> bytes:
        await asyncio.sleep(0)
        return b"multi-loop-ok"

    def fail_drive_native(*_args: Any, **_kwargs: Any) -> int:
        msg = "drive_native_batch must not run when loop_pool.size > 1"
        raise AssertionError(msg)

    def capture_raw(req_id: int, status: int, body: Any, *rest: Any) -> None:
        raw_items.append((req_id, status, bytes(body), *rest))
        submitted.set()
        stop_event.set()

    pending_batches: list[list[Request]] = [
        [Request.from_parts("GET", "/async", b"", request_id=501, handler_id=1)],
    ]

    def fake_get_batch(_timeout: int) -> list[Request]:
        if pending_batches:
            return pending_batches.pop(0)
        submitted.wait(timeout=2.0)
        return []

    monkeypatch.setattr(worker.runtime, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(worker.runtime, "resolve_loop_shards", lambda **_kwargs: 2)
    monkeypatch.setattr(worker.runner, "get_batch", fake_get_batch)
    monkeypatch.setattr(worker.runner, "drive_native_batch", fail_drive_native)
    monkeypatch.setattr(worker.runner, "submit_response_raw", capture_raw)

    Worker({1: async_ok}, stop_event=stop_event, batch_timeout_ms=10).run()

    assert submitted.is_set()
    assert raw_items == [(501, 200, b"multi-loop-ok")]


def test_premerged_route_exception_context_skips_per_request_merge(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify Worker.run pre-merges route exception contexts once with zero per-request merges."""

    class _CustomBoom(Exception):
        pass

    def route_exc_handler(request: Any, _exc: Exception) -> Response:
        return Response(status=418, body=b"route-teapot", request_id=request.request_id)

    def base_error_handler(request: Any, _exc: Exception) -> Response:
        return Response(status=503, body=b"base-error", request_id=request.request_id)

    @get("/boom", exception_handlers={_CustomBoom: route_exc_handler})
    def boom() -> bytes:
        raise _CustomBoom

    app = Vertebra(route_handlers=[boom])
    compiled = compile_handler_table(
        app._handlers,
        exception_context=ExceptionDispatchContext(error_handler=base_error_handler),
    )
    hid = next(iter(compiled))
    merged_ctx = compiled[hid].exception_context
    assert merged_ctx is not None
    assert _CustomBoom in merged_ctx.exception_handlers
    assert merged_ctx.error_handler is base_error_handler

    orig_merge_route = ExceptionDispatchContext.merge_route
    dispatch_started = False

    def guarded_merge_route(
        self: ExceptionDispatchContext,
        route_ctx: ExceptionDispatchContext | None,
    ) -> ExceptionDispatchContext:
        if dispatch_started:
            msg = "merge_route must not run per request when contexts are pre-merged"
            raise AssertionError(msg)
        return orig_merge_route(self, route_ctx)

    def fake_get_batch(_timeout: int) -> list[Request]:
        nonlocal dispatch_started
        dispatch_started = True
        return [
            Request.from_parts("GET", "/boom", b"", request_id=11, handler_id=hid),
            Request.from_parts("GET", "/boom", b"", request_id=12, handler_id=hid),
        ]

    submitted: list[Response] = []
    monkeypatch.setattr(ExceptionDispatchContext, "merge_route", guarded_merge_route)
    monkeypatch.setattr(worker.runtime, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(worker.runtime, "resolve_loop_shards", lambda **_kwargs: 2)
    monkeypatch.setattr(worker.runner, "get_batch", fake_get_batch)
    monkeypatch.setattr(worker.runner, "submit_response", submitted.append)

    Worker(app, error_handler=base_error_handler, max_batches=1, batch_timeout_ms=10).run()

    assert [(resp.request_id, resp.status, bytes(resp.body)) for resp in submitted] == [
        (11, 418, b"route-teapot"),
        (12, 418, b"route-teapot"),
    ]


@pytest.mark.parametrize("use_drive_native", [False, True], ids=["scheduled", "drive-native"])
async def test_lame_duck_tracks_async_batch_tasks_until_completion(
    monkeypatch: pytest.MonkeyPatch,
    use_drive_native: bool,
) -> None:
    """Verify LameDuckController keeps in_flight == 1 across yielding async dispatches until completion."""
    if use_drive_native:
        init_transport()
    submitted: list[Any] = []
    monkeypatch.setattr(worker.runner, "submit_response", submitted.append)
    monkeypatch.setattr(worker.runner, "submit_response_raw", lambda *args: submitted.append(args))

    loop = asyncio.get_running_loop()
    pool = EventLoopPool(size=1, inline_single_loop=True)
    original_loop = pool._loops[0]
    pool._loops[0] = loop
    pool._close_on_exit = False
    original_loop.close()
    try:
        gate = asyncio.Event()
        started = asyncio.Event()

        async def slow_handler() -> bytes:
            started.set()
            await gate.wait()
            return b"done"

        worker_obj = Worker({1: slow_handler})
        compiled = compile_handler_table({1: slow_handler})
        req = Request.from_parts("GET", "/slow", b"", request_id=301, handler_id=1)
        before_tasks = set(asyncio.all_tasks(loop))

        worker_obj._process_batch(
            [req],
            compiled_handlers=compiled,
            mount_runners=[],
            mount_lookup={},
            all_sync_native=False,
            native_only=True,
            can_use_drive_native=use_drive_native,
            loop_pool=pool,
            contexts_premerged=True,
        )

        assert worker_obj.lame_duck.in_flight == 1
        await asyncio.wait_for(started.wait(), timeout=2.0)
        assert worker_obj.lame_duck.in_flight == 1

        spawned = [task for task in asyncio.all_tasks(loop) if task not in before_tasks]
        gate.set()
        if spawned:
            await asyncio.wait_for(asyncio.gather(*spawned), timeout=2.0)
        drained: asyncio.Future[None] = loop.create_future()
        loop.call_soon(drained.set_result, None)
        await drained
        assert worker_obj.lame_duck.in_flight == 0
    finally:
        pool.stop()


async def test_lame_duck_tracks_cancellation_unstarted_coros_and_contention() -> None:
    """Verify LameDuckController releases slots on cancellation, unstarted close/drop, and thread contention."""
    loop = asyncio.get_running_loop()
    controller = LameDuckController()
    cancel_gate = asyncio.Event()

    async def _cancellable() -> None:
        await cancel_gate.wait()

    task = asyncio.create_task(_cancellable())
    controller.track_task(task)
    assert controller.in_flight == 1
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    drained: asyncio.Future[None] = loop.create_future()
    loop.call_soon(drained.set_result, None)
    await drained
    assert controller.in_flight == 0
    controller.release_request(5)
    assert controller.in_flight == 0

    closed_coro = controller.track_coro(_cancellable())
    assert controller.in_flight == 1
    closed_coro.close()
    assert controller.in_flight == 0

    dropped_coro = controller.track_coro(_cancellable())
    assert controller.in_flight == 1
    del dropped_coro
    gc.collect()
    assert controller.in_flight == 0

    cross_shard_controller = LameDuckController()
    sweep_calls = 0
    original_sweep = cross_shard_controller._release_across_shards

    def _spy_sweep(count: int) -> None:
        nonlocal sweep_calls
        sweep_calls += 1
        original_sweep(count)

    cast("Any", cross_shard_controller)._release_across_shards = _spy_sweep
    cross_future: Future[None] = Future()
    cross_shard_controller.track_task(cross_future)
    assert cross_shard_controller.in_flight == 1
    completer = threading.Thread(target=cross_future.set_result, args=(None,))
    completer.start()
    completer.join(timeout=5.0)
    assert cross_shard_controller.in_flight == 0
    assert sweep_calls == 0

    thread_count = 8
    barrier = threading.Barrier(thread_count)

    def _contend() -> None:
        barrier.wait(timeout=5.0)
        for _ in range(200):
            controller.acquire_request(1)
            controller.release_request(1)

    with ThreadPoolExecutor(max_workers=thread_count) as executor:
        futures = [executor.submit(_contend) for _ in range(thread_count)]
        for future in futures:
            future.result(timeout=10.0)
    assert controller.in_flight == 0


def test_lame_duck_inline_drive_native_batch_uses_unwrapped_coro_and_closes_on_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Inline _drive_tracked_native_batch avoids wrapper coroutines and closes unstarted coroutines on failure."""
    pool = EventLoopPool(size=1, inline_single_loop=True)
    try:
        assert pool.has_active_shard_factory(0) is True
        worker_obj = Worker({})
        seen_coros: list[Any] = []

        async def _sample() -> bytes:
            return b"ok"

        def _fake_drive(items: list[Any], *, loop_obj: Any = None) -> int:
            _ = loop_obj
            for item in items:
                seen_coros.append(item[1])
                item[1].close()
            return len(items)

        monkeypatch.setattr(worker.runner, "drive_native_batch", _fake_drive)
        raw_coro = _sample()
        worker_obj._drive_tracked_native_batch(pool, [(1, raw_coro, 200, None)])
        assert seen_coros == [raw_coro]
        assert worker_obj.lame_duck.in_flight == 0

        def _failing_drive(_items: list[Any], *, loop_obj: Any = None) -> int:
            _ = loop_obj
            raise RuntimeError("boom")

        monkeypatch.setattr(worker.runner, "drive_native_batch", _failing_drive)
        err_coro = _sample()
        with pytest.raises(RuntimeError, match="boom"):
            worker_obj._drive_tracked_native_batch(pool, [(2, err_coro, 200, None)])
        assert inspect.getcoroutinestate(err_coro) == inspect.CORO_CLOSED
        assert worker_obj.lame_duck.in_flight == 0
    finally:
        pool.stop()


def test_lame_duck_tracked_coroutine_reentrant_close_under_locks() -> None:
    """_TrackedCoroutine.close() does not deadlock when called while holding controller and shard locks."""
    controller = LameDuckController()
    errors: list[BaseException] = []

    async def _noop() -> None:
        return None

    def _run() -> None:
        try:
            tracked = controller.track_coro(_noop())
            shard = cast("Any", tracked)._shard
            assert shard is not None
            with controller._lock, shard.lock:
                tracked.close()
            assert controller.in_flight == 0

            tracked_cross = controller.track_coro(_noop())
            cross_shard = cast("Any", tracked_cross)._shard
            assert cross_shard is not None
            other_shard = next(candidate for candidate in controller._shards if candidate is not cross_shard)
            with controller._lock, cross_shard.lock, other_shard.lock:
                cross_shard.value -= 1
                other_shard.value += 1
                tracked_cross.close()
            assert controller.in_flight == 0
        except (AssertionError, LookupError, RuntimeError, StopIteration, TypeError, ValueError) as exc:
            errors.append(exc)

    thread = threading.Thread(target=_run, daemon=True)
    thread.start()
    thread.join(timeout=5.0)
    assert not thread.is_alive()
    assert errors == []


def test_event_loop_pool_spawn_batch_closes_only_undispatched_and_inline_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """spawn_batch closes failing and later shards while leaving shard 0 open, and closes inline driver on failure."""

    async def _noop() -> None:
        return None

    pool = EventLoopPool(size=3)
    coros = [_noop() for _ in range(5)]
    try:
        shard0_calls: list[Any] = []
        shard2_calls: list[Any] = []

        def _fail_shard1(*_args: Any) -> None:
            raise RuntimeError("shard 1 closed")

        fake_loops = [
            SimpleNamespace(call_soon_threadsafe=lambda *args: shard0_calls.append(args)),
            SimpleNamespace(call_soon_threadsafe=_fail_shard1),
            SimpleNamespace(call_soon_threadsafe=lambda *args: shard2_calls.append(args)),
        ]
        with monkeypatch.context() as mp:
            mp.setattr(pool, "_loops", fake_loops)
            with pytest.raises(RuntimeError, match="shard 1 closed"):
                pool.spawn_batch(coros)

        assert len(shard0_calls) == 1
        assert shard2_calls == []
        assert inspect.getcoroutinestate(coros[0]) == inspect.CORO_CREATED
        assert inspect.getcoroutinestate(coros[3]) == inspect.CORO_CREATED
        assert inspect.getcoroutinestate(coros[1]) == inspect.CORO_CLOSED
        assert inspect.getcoroutinestate(coros[2]) == inspect.CORO_CLOSED
        assert inspect.getcoroutinestate(coros[4]) == inspect.CORO_CLOSED
    finally:
        for coro in coros:
            coro.close()
        pool.stop()

    inline_pool = EventLoopPool(size=1, inline_single_loop=True)
    items = [_noop(), _noop()]
    captured_drivers: list[Any] = []
    try:

        def _fail_create_task(coro: Any, **_kwargs: Any) -> Any:
            captured_drivers.append(coro)
            raise RuntimeError("create_task boom")

        fake_inline = SimpleNamespace(is_running=lambda: False, create_task=_fail_create_task)
        with monkeypatch.context() as mp:
            mp.setattr(inline_pool, "_loops", [fake_inline])
            with pytest.raises(RuntimeError, match="create_task boom"):
                inline_pool.spawn_batch(items)

        assert len(captured_drivers) == 1
        assert inspect.getcoroutinestate(captured_drivers[0]) == inspect.CORO_CLOSED
        assert all(inspect.getcoroutinestate(item) == inspect.CORO_CLOSED for item in items)
    finally:
        for coro in (*captured_drivers, *items):
            coro.close()
        inline_pool.stop()


def test_worker_gc_freeze_refcount(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify Worker startup freezes GC once on 0->1 and unfreezes only when the last worker exits."""
    events: list[str] = []
    fake_gc = SimpleNamespace(
        collect=lambda: events.append("collect"),
        freeze=lambda: events.append("freeze"),
        unfreeze=lambda: events.append("unfreeze"),
    )
    monkeypatch.setattr(worker_runner_module, "gc", fake_gc)
    monkeypatch.setattr(worker_runner_module, "_GC_FREEZE_WORKERS", 0)

    worker_runner_module._release_gc_freeze()
    assert events == []

    worker_runner_module._acquire_gc_freeze()
    worker_runner_module._acquire_gc_freeze()
    assert events == ["collect", "freeze"]

    worker_runner_module._release_gc_freeze()
    assert events == ["collect", "freeze"]

    worker_runner_module._release_gc_freeze()
    assert events == ["collect", "freeze", "unfreeze"]
