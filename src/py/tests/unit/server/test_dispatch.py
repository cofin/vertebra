"""Tests for vertebra.server.dispatch.batch batch partitioning, execution, guards, handler specs, and hot paths."""

import array
import asyncio
import base64
import contextvars
import datetime
import decimal
import gc
import hashlib
import inspect
import logging
import math
import sqlite3
import struct
import threading
import time
import uuid
import warnings
import weakref
from collections.abc import AsyncIterator, Callable, Iterator, Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from types import SimpleNamespace
from typing import Annotated, Any, cast

import msgspec
import pytest
from starlette.datastructures import State

import vertebra
import vertebra.framework as vertebra_framework
from tests._support.http import JWT_SECRET, dispatch_collect, hs256_token, make_request
from tests.unit.shm_test_support import unique_shm_name
from vertebra._vertebra import (
    DISCOVERY_HANDLER_ID,
    STREAM_FLAG_TRAILERS,
    AsgiScope,
    Headers,
    RawJsonResponse,
    RawMsgPackResponse,
    Request,
    Response,
    SharedCache,
    TopicSubscription,
    VectorBatchView,
    drive_asgi_batch,
    drive_native_batch,
    drive_rsgi_batch,
    init_transport,
)
from vertebra._vertebra._testing import TestResponseSink as NativeSink
from vertebra._vertebra._testing import sse_capture, sse_captured
from vertebra.di import (
    CaptiveDependencyError,
    Dependency,
    DependencyKey,
    DIContext,
    DIRegistrationError,
    DIRegistry,
    DIScopeError,
    MissingProviderError,
    Provider,
    TypeDependency,
)
from vertebra.framework.app import Vertebra
from vertebra.framework.exceptions import (
    HTTPException,
    NotAuthorizedException,
    NotFoundException,
    TooManyRequestsException,
)
from vertebra.framework.frontend.htmx import HTMXResponse
from vertebra.framework.frontend.inertia import (
    InertiaConfig,
    InertiaHttpResponse,
    InertiaPlugin,
    InertiaResponse,
    inertia,
)
from vertebra.framework.middleware.pipeline import MiddlewareCallable, NextHandler
from vertebra.framework.params import (
    FromCookie,
    FromHeader,
    FromPath,
    FromQuery,
    HeaderParameter,
    JSONBody,
    MsgPackBody,
    ParamConflictError,
    ParamValidationError,
    QueryParameter,
    RequestBody,
    SkipValidation,
)
from vertebra.framework.problem_details import ProblemDetailsConfig, ProblemDetailsPlugin
from vertebra.framework.queues.background import BackgroundResponse
from vertebra.framework.routing.response_cache import CACHE_FOREVER, ResponseCacheConfig, default_cache_key_builder
from vertebra.framework.routing.router import (
    Controller,
    ParamSpec,
    Route,
    Router,
    compile_path_extractor,
    get,
    handler_id,
    post,
)
from vertebra.framework.security import (
    JWTAuthGuard,
    PermissionDeniedError,
    Principal,
    RateLimitConfig,
    SecurityConfig,
    SecurityContext,
    SecurityPlugin,
    requires_role,
)
from vertebra.framework.stores import MemoryStore
from vertebra.server import responses
from vertebra.server import worker as worker_mod
from vertebra.server.discovery import DiscoveryDocument
from vertebra.server.dispatch import batch as _dispatch
from vertebra.server.dispatch import guards as _guards
from vertebra.server.dispatch import handlers as _handler_spec
from vertebra.server.dispatch.batch import (
    _MOUNT_HANDLER_MASK,
    BatchDispatchPlan,
    compile_flattened_mount_spec,
    compile_worker_middleware_pipeline,
    dispatch_batch,
    partition_batch,
    run_worker_middleware_request,
    shutdown_worker_executor,
    strip_mount_prefix,
)
from vertebra.server.dispatch.exceptions import ExceptionDispatchContext, handle_exception_sync
from vertebra.server.dispatch.handlers import HandlerSpec, compile_handler_spec, compile_handler_table
from vertebra.server.gil_audit import GilAuditReport
from vertebra.server.loops import EventLoopPool, get_loop_task_set
from vertebra.server.offload import JwksOffloadSpec, OffloadPlan, decode_ingress_jwt_claims
from vertebra.server.protocols.asgi.queues import AsgiSend
from vertebra.server.protocols.asgi.runner import AsgiRunner
from vertebra.server.protocols.rsgi.adapter import RsgiAdapter
from vertebra.server.protocols.wsgi.adapter import WsgiAdapter
from vertebra.server.responses import PendingStream
from vertebra.server.responses import streaming as streaming_mod
from vertebra.server.responses.background import (
    run_background_tasks_async,
    run_background_tasks_sync,
    run_or_schedule_coro,
    schedule_coros,
)
from vertebra.server.responses.coercion import submit_coerced
from vertebra.server.responses.media import is_background_response
from vertebra.server.routing.compiled import CompiledHandlerPlan, serialize_fastpath_special_result
from vertebra.server.routing.direct import PayloadTooLargeError, extract_scope_body_fast, wrap_asgi_fastpath
from vertebra.server.worker import Worker
from vertebra.server.worker.lifespan import enter_shared_lifespan
from vertebra.testing import AsyncTestClient, SyncTestClient
from vertebra.utils.concurrency import CapacityLimiter, PortalProvider, SyncLoopShardedResource, SyncPool, async_, run_
from vertebra.utils.serializers import decode_json, encode_json_bytes, encode_msgpack_bytes
from vertebra.utils.serializers._json import JSONSerializer


def test_partition_batch_sync_native_grouped() -> None:
    """Sync native handlers go to the sync_native group."""

    def sync_handler() -> dict[str, bool]:
        return {"ok": True}

    handlers = compile_handler_table({1: sync_handler})
    batch = [make_request(handler_id=1, request_id=10)]
    result = partition_batch(batch, handlers, [])

    assert len(result.sync_native) == 1
    assert result.sync_native[0][0] == 0
    assert result.sync_native[0][1] is batch[0]
    assert result.sync_native[0][2].is_async is False
    assert not result.async_native
    assert not result.mounts
    assert not result.unmatched


def test_partition_batch_async_native_grouped() -> None:
    """Async native handlers go to the async_native group."""

    async def async_handler() -> dict[str, bool]:
        return {"ok": True}

    handlers = compile_handler_table({2: async_handler})
    batch = [make_request(handler_id=2, request_id=20)]
    result = partition_batch(batch, handlers, [])

    assert len(result.async_native) == 1
    assert result.async_native[0][0] == 0
    assert result.async_native[0][2].is_async is True
    assert not result.sync_native


def test_partition_batch_mount_grouped_by_prefix() -> None:
    """Mount-encoded handler_ids route directly to their mount prefix bucket."""
    mount_runners: list[tuple[str, Any, str]] = [("/api", lambda reqs: [], "asgi")]
    batch = [
        Request.from_parts("GET", "/api/users", request_id=1, handler_id=_MOUNT_HANDLER_MASK | 0),
        Request.from_parts("GET", "/api/items", request_id=2, handler_id=_MOUNT_HANDLER_MASK | 0),
    ]
    result = partition_batch(batch, {}, mount_runners)

    assert "/api" in result.mounts
    assert len(result.mounts["/api"]) == 2
    assert not result.unmatched


def test_partition_batch_unmatched_for_404() -> None:
    """Requests matching neither native handlers nor mounts go to unmatched."""
    batch = [make_request(handler_id=999, request_id=1, path="/nowhere")]
    result = partition_batch(batch, {}, [])

    assert len(result.unmatched) == 1
    assert result.unmatched[0][0] == 0


def test_partition_batch_mixed_batch_preserves_indices() -> None:
    """A mixed batch preserves original batch indices across all groups."""

    def sync_h() -> str:
        return "sync"

    async def async_h() -> str:
        return "async"

    handlers = compile_handler_table({1: sync_h, 2: async_h})
    mounts = [("/legacy", lambda req: None, "wsgi")]
    batch = [
        Request.from_parts("GET", "/async", request_id=10, handler_id=2),
        Request.from_parts("GET", "/legacy/old", request_id=20, handler_id=_MOUNT_HANDLER_MASK | 0),
        Request.from_parts("GET", "/sync", request_id=30, handler_id=1),
        Request.from_parts("GET", "/missing", request_id=40, handler_id=999),
    ]
    result = partition_batch(batch, handlers, mounts)

    assert len(result.async_native) == 1
    assert result.async_native[0][0] == 0
    assert len(result.mounts["/legacy"]) == 1
    assert result.mounts["/legacy"][0][0] == 1
    assert len(result.sync_native) == 1
    assert result.sync_native[0][0] == 2
    assert len(result.unmatched) == 1
    assert result.unmatched[0][0] == 3


def test_dispatch_batch_sync_handlers_produce_responses() -> None:
    def h1() -> dict[str, int]:
        return {"n": 1}

    def h2() -> str:
        return "hello"

    handlers = compile_handler_table({1: h1, 2: h2})
    batch = [
        make_request(handler_id=1, request_id=100),
        make_request(handler_id=2, request_id=200),
    ]
    plan = partition_batch(batch, handlers, [])
    with NativeSink() as sink:
        dispatch_batch(plan, [], None)
        raw_calls = sink.raw_responses
    assert raw_calls == [
        (100, 200, [("content-type", "application/json")], b'{"n":1}'),
        (200, 200, [], b"hello"),
    ]


def test_dispatch_batch_async_handlers_run_concurrently() -> None:
    """Multiple async handlers in a batch run concurrently across the pool, not sequentially."""
    execution_order: list[str] = []

    async def slow_handler() -> str:
        execution_order.append("slow_start")
        await asyncio.sleep(0.03)
        execution_order.append("slow_end")
        return "slow"

    async def fast_handler() -> str:
        execution_order.append("fast_start")
        await asyncio.sleep(0)
        execution_order.append("fast_end")
        return "fast"

    handlers = compile_handler_table({1: slow_handler, 2: fast_handler})
    batch = [
        make_request(handler_id=1, request_id=10),
        make_request(handler_id=2, request_id=20),
    ]
    pool = EventLoopPool(size=2)
    try:
        plan = partition_batch(batch, handlers, [])
        results = dispatch_collect(plan, pool=pool)
        by_id = {r.request_id: r for r in results}
        assert by_id[10].body == b"slow"
        assert by_id[20].body == b"fast"
        assert execution_order.index("fast_end") < execution_order.index("slow_end")
    finally:
        pool.stop()


def test_dispatch_batch_mixed_batch_submits_all_groups() -> None:
    """A mixed batch submits responses for sync, async, and unmatched requests."""

    def sync_h() -> str:
        return "sync_val"

    async def async_h() -> str:
        await asyncio.sleep(0)
        return "async_val"

    handlers = compile_handler_table({1: sync_h, 2: async_h})
    batch = [
        make_request(handler_id=2, request_id=1),
        make_request(handler_id=999, request_id=2, path="/404"),
        make_request(handler_id=1, request_id=3),
    ]
    plan = partition_batch(batch, handlers, [])
    results = dispatch_collect(plan)
    by_id = {r.request_id: r for r in results}
    assert len(by_id) == 3
    assert by_id[1].body == b"async_val"
    assert by_id[2].status == 404
    assert by_id[3].body == b"sync_val"


def test_dispatch_batch_sync_handler_exception_returns_500() -> None:
    """An exception in one sync handler returns 500 without aborting other requests."""

    def bad() -> None:
        raise ValueError("broken")

    def good() -> str:
        return "ok"

    handlers = compile_handler_table({1: bad, 2: good})
    batch = [
        make_request(handler_id=1, request_id=10),
        make_request(handler_id=2, request_id=20),
    ]
    plan = partition_batch(batch, handlers, [])
    results = dispatch_collect(plan)
    assert results[0].status == 500
    assert results[0].request_id == 10
    assert results[1].status == 200
    assert results[1].body == b"ok"
    assert results[1].request_id == 20


def test_dispatch_batch_async_handler_exception_returns_500() -> None:
    """An exception in one async handler returns 500 without cancelling sibling coroutines."""

    async def bad_async() -> str:
        raise RuntimeError("async boom")

    async def good_async() -> str:
        await asyncio.sleep(0)
        return "survived"

    handlers = compile_handler_table({1: bad_async, 2: good_async})
    batch = [
        make_request(handler_id=1, request_id=10),
        make_request(handler_id=2, request_id=20),
    ]
    plan = partition_batch(batch, handlers, [])
    results = dispatch_collect(plan)
    by_id = {r.request_id: r for r in results}
    assert by_id[10].status == 500
    assert by_id[20].status == 200
    assert by_id[20].body == b"survived"


def test_dispatch_batch_asgi_mount_receives_batch() -> None:
    """Multiple requests to the same ASGI mount are dispatched as a single batch via spawn_batch."""
    batches_seen: list[list[int]] = []

    class MockAsgiMount:
        def spawn_batch(self, reqs: list[Any]) -> None:
            batches_seen.append([r.request_id for r in reqs])

    mounts: list[tuple[str, Any, str]] = [("/app", MockAsgiMount(), "asgi")]
    batch = [
        Request.from_parts("GET", "/app/a", request_id=1, handler_id=_MOUNT_HANDLER_MASK | 0),
        Request.from_parts("GET", "/app/b", request_id=2, handler_id=_MOUNT_HANDLER_MASK | 0),
    ]
    pool = EventLoopPool(size=1)
    try:
        plan = partition_batch(batch, {}, mounts)
        dispatch_batch(plan, mounts, pool)
        assert batches_seen == [[1, 2]]
    finally:
        pool.stop()


def test_dispatch_batch_wsgi_mount_correlates_responses() -> None:
    """The native WSGI pool may run inline or on worker threads."""

    def app(environ: dict[str, Any], start_response: Any) -> list[bytes]:
        start_response("200 OK", [])
        return [environ["PATH_INFO"].encode()]

    mounts: list[tuple[str, Any, str]] = [("/legacy", WsgiAdapter(app, mount_prefix="/legacy"), "wsgi")]
    batch = [
        Request.from_parts("GET", "/legacy/a", request_id=1, handler_id=_MOUNT_HANDLER_MASK | 0),
        Request.from_parts("GET", "/legacy/b", request_id=2, handler_id=_MOUNT_HANDLER_MASK | 0),
    ]
    results = dispatch_collect(partition_batch(batch, {}, mounts), mounts)
    assert {resp.request_id: bytes(resp.body) for resp in results} == {1: b"/a", 2: b"/b"}


def test_dispatch_batch_wsgi_mount_exception_returns_500() -> None:
    """A crashing WSGI mount returns 500 for that request."""

    def crashing_wsgi(environ: Any, start_response: Any) -> list[bytes]:
        raise RuntimeError("wsgi crash")

    mounts: list[tuple[str, Any, str]] = [("/legacy", WsgiAdapter(crashing_wsgi), "wsgi")]
    batch = [Request.from_parts("GET", "/legacy/crash", request_id=7, handler_id=_MOUNT_HANDLER_MASK | 0)]
    plan = partition_batch(batch, {}, mounts)
    results = dispatch_collect(plan, mounts)
    assert results[0].status == 500
    assert results[0].request_id == 7


def test_dispatch_batch_async_mode_spawns_and_submits_independently() -> None:
    """Fast async handlers submit before slow handlers complete."""

    async def slow_handler() -> str:
        await asyncio.sleep(0.05)
        return "slow"

    async def fast_handler() -> str:
        await asyncio.sleep(0)
        return "fast"

    handlers = compile_handler_table({1: slow_handler, 2: fast_handler})
    batch = [
        make_request(handler_id=1, request_id=10),
        make_request(handler_id=2, request_id=20),
    ]
    pool = EventLoopPool(size=1)
    try:
        plan = partition_batch(batch, handlers, [])
        with NativeSink() as collector:
            dispatch_batch(plan, [], pool)

            submitted = collector.wait_for(2)
        assert len(submitted) == 2
        assert submitted[0].request_id == 20
        assert submitted[0].body == b"fast"
        assert submitted[1].request_id == 10
        assert submitted[1].body == b"slow"
    finally:
        pool.stop()


def test_dispatch_batch_async_mode_sync_handlers_submit_immediately() -> None:
    """Sync handlers submit via the submit callback immediately."""
    submitted: list[Response] = []

    def sync_h() -> dict[str, bool]:
        return {"ok": True}

    handlers = compile_handler_table({1: sync_h})
    batch = [make_request(handler_id=1, request_id=42)]
    pool = EventLoopPool(size=1)
    try:
        plan = partition_batch(batch, handlers, [])
        with NativeSink() as sink:
            dispatch_batch(plan, [], pool)
            submitted = sink.responses
        assert len(submitted) == 1
        assert submitted[0].request_id == 42
        assert submitted[0].body == b'{"ok":true}'
    finally:
        pool.stop()


def test_dispatch_batch_async_mode_unmatched_submits_404() -> None:
    """Unmatched requests submit 404 immediately."""
    submitted: list[Response] = []
    batch = [make_request(handler_id=999, request_id=77, path="/missing")]
    pool = EventLoopPool(size=1)
    try:
        plan = partition_batch(batch, {}, [])
        with NativeSink() as sink:
            dispatch_batch(plan, [], pool)
            submitted = sink.responses
        assert len(submitted) == 1
        assert submitted[0].status == 404
        assert submitted[0].request_id == 77
    finally:
        pool.stop()


def test_dispatch_batch_async_mode_error_handler_invoked_on_exception() -> None:
    """Custom error_handler in ExceptionDispatchContext is called when an async handler raises."""

    async def failing() -> str:
        raise ValueError("bad input")

    def custom_err(request: Any, exc: Exception) -> Response:
        return Response(status=422, body=str(exc).encode(), request_id=request.request_id)

    handlers = compile_handler_table({1: failing})
    batch = [make_request(handler_id=1, request_id=55)]
    pool = EventLoopPool(size=1)
    try:
        plan = partition_batch(batch, handlers, [])
        with NativeSink() as collector:
            dispatch_batch(plan, [], pool, exception_context=ExceptionDispatchContext(error_handler=custom_err))
            submitted = collector.wait_for(1)
        assert len(submitted) == 1
        assert submitted[0].status == 422
        assert submitted[0].body == b"bad input"
        assert submitted[0].request_id == 55
    finally:
        pool.stop()


def test_dispatch_batch_returns_pre_built_response_passthrough() -> None:
    """When a handler returns a Response instance directly, it is passed through with request_id set."""

    def custom_resp() -> Response:
        return Response(status=201, body=b"created")

    handlers = compile_handler_table({1: custom_resp})
    batch = [make_request(handler_id=1, request_id=88)]
    plan = partition_batch(batch, handlers, [])
    results = dispatch_collect(plan)
    assert results[0].status == 201
    assert results[0].body == b"created"
    assert results[0].request_id == 88


class _CountingExecutor(ThreadPoolExecutor):
    """ThreadPoolExecutor test double recording submit call counts."""

    def __init__(self) -> None:
        super().__init__(max_workers=2, thread_name_prefix="test-exec")
        self.submit_calls = 0

    def submit(self, fn: Any, /, *args: Any, **kwargs: Any) -> Future[Any]:
        self.submit_calls += 1
        return super().submit(fn, *args, **kwargs)


class _NoPathAccessRequest:
    """Request test double that fails if path prefix scanning is attempted."""

    def __init__(self, handler_id: int, request_id: int) -> None:
        self.handler_id = handler_id
        self.request_id = request_id

    @property
    def path(self) -> str:
        msg = "path must not be accessed when handler_id encodes a mount index"
        raise AssertionError(msg)


def test_sync_native_batch_runs_inline_without_executor_or_double_execution() -> None:
    """Default sync native routes run inline without ThreadPoolExecutor or single-item double execution."""
    caller_tid = threading.get_ident()
    seen_tids: list[int] = []
    dict_calls = 0

    def h_bytes() -> bytes:
        seen_tids.append(threading.get_ident())
        return b"ok"

    def h_dict() -> dict[str, int]:
        nonlocal dict_calls
        dict_calls += 1
        seen_tids.append(threading.get_ident())
        return {"count": dict_calls}

    compiled = compile_handler_table({1: h_bytes, 2: h_dict})
    exec_spy = _CountingExecutor()
    pool = EventLoopPool(size=1)
    try:
        single_dict_batch = [Request.from_parts("GET", "/json", b"", request_id=901, handler_id=2)]
        single_results = dispatch_collect(
            partition_batch(single_dict_batch, compiled, []),
            pool=pool,
            executor=exec_spy,
        )
        assert dict_calls == 1
        assert exec_spy.submit_calls == 0
        assert [(resp.request_id, resp.status, resp.body) for resp in single_results] == [
            (901, 200, b'{"count":1}'),
        ]

        multi_batch = [
            Request.from_parts("GET", "/b1", b"", request_id=902, handler_id=1),
            Request.from_parts("GET", "/b2", b"", request_id=903, handler_id=1),
            Request.from_parts("GET", "/j1", b"", request_id=904, handler_id=2),
        ]
        multi_results = dispatch_collect(
            partition_batch(multi_batch, compiled, []),
            pool=pool,
            executor=exec_spy,
        )
        assert dict_calls == 2
        assert exec_spy.submit_calls == 0
        assert all(tid == caller_tid for tid in seen_tids)
        assert [(resp.request_id, resp.status, resp.body) for resp in multi_results] == [
            (902, 200, b"ok"),
            (903, 200, b"ok"),
            (904, 200, b'{"count":2}'),
        ]
    finally:
        exec_spy.shutdown(wait=True)
        pool.stop()


def test_sync_to_thread_route_executes_once_on_executor() -> None:
    """Routes decorated with sync_to_thread=True offload once to ThreadPoolExecutor while defaults stay inline."""
    app = Vertebra()
    caller_tid = threading.get_ident()
    blocking_tids: list[int] = []

    @app.get("/blocking", sync_to_thread=True)
    def blocking_route() -> bytes:
        blocking_tids.append(threading.get_ident())
        return b"blocking"

    router = Router("/v1")

    route_tids: dict[str, int] = {}

    @get("/fast")
    @get("/slow", sync_to_thread=True)
    def router_handler(request: Request) -> bytes:
        route_tids[request.path] = threading.get_ident()
        return b"router"

    router.register(router_handler)
    app.register(router)

    compiled = compile_handler_table(app._handlers)
    fast_id = next(hid for hid, info in app.handler_index.items() if info.path == "/v1/fast")
    block_id = next(hid for hid, info in app.handler_index.items() if info.path == "/blocking")
    router_id = next(hid for hid, info in app.handler_index.items() if info.path == "/v1/slow")

    assert compiled[fast_id].sync_to_thread is False
    assert compiled[block_id].sync_to_thread is True
    assert compiled[router_id].sync_to_thread is True

    exec_spy = _CountingExecutor()
    pool = EventLoopPool(size=1)
    try:
        batch = [
            make_request(handler_id=fast_id, request_id=101, path="/v1/fast"),
            make_request(handler_id=block_id, request_id=102, path="/blocking"),
            make_request(handler_id=router_id, request_id=103, path="/v1/slow"),
        ]
        plan = partition_batch(batch, compiled, [])
        with NativeSink() as collector:
            dispatch_batch(plan, [], pool, executor=exec_spy)
            submitted = collector.wait_for(3)
        assert len(submitted) == 3
        assert exec_spy.submit_calls == 2
        assert route_tids["/v1/fast"] == caller_tid
        assert route_tids["/v1/slow"] != caller_tid
        assert len(blocking_tids) == 1
        assert all(tid != caller_tid for tid in blocking_tids)
    finally:
        exec_spy.shutdown(wait=True)
        pool.stop()


def test_memoryview_and_bytearray_responses_serialize_zero_copy() -> None:
    """Handlers returning req.body_view (memoryview) or bytearray serialize directly without TypeError."""
    init_transport()

    def echo_view(req: Request) -> memoryview:
        return req.body_view

    def echo_bytearray() -> bytearray:
        return bytearray(b"mutable-bytes")

    handlers = compile_handler_table({1: echo_view, 2: echo_bytearray})
    req1 = Request.from_parts("POST", "/echo", b"zero-copy-body", request_id=910, handler_id=1)
    req2 = Request.from_parts("GET", "/ba", b"", request_id=911, handler_id=2)

    plan = partition_batch([req1, req2], handlers, [])
    with NativeSink() as sink:
        dispatch_batch(plan, [], None)
        raw_calls = sink.raw_responses
    assert raw_calls == [
        (910, 200, [], b"zero-copy-body"),
        (911, 200, [], b"mutable-bytes"),
    ]


def test_async_dispatch_unpins_request_before_await() -> None:
    """Async handlers that do not retain Request release their Request reference before suspending."""
    entered = threading.Event()
    release_gate: asyncio.Event | None = None
    loop_holder: list[asyncio.AbstractEventLoop] = []

    async def waiting_handler() -> bytes:
        nonlocal release_gate
        loop_holder.append(asyncio.get_running_loop())
        release_gate = asyncio.Event()
        entered.set()
        await release_gate.wait()
        return b"done"

    compiled = compile_handler_table({1: waiting_handler})
    pool = EventLoopPool(size=1)
    try:
        req = make_request(handler_id=1, request_id=707)
        weak_req = weakref.ref(req)
        plan = partition_batch([req], compiled, [])
        with NativeSink() as collector:
            dispatch_batch(plan, [], pool)
            del req
            del plan
            assert entered.wait(timeout=2.0)
            yielded = threading.Event()
            loop_holder[0].call_soon_threadsafe(yielded.set)
            assert yielded.wait(timeout=2.0)
            deadline = time.monotonic() + 2.0
            while weak_req() is not None and time.monotonic() < deadline:
                gc.collect()
                if weak_req() is not None:
                    time.sleep(0.01)
            assert weak_req() is None
            assert release_gate is not None
            loop_holder[0].call_soon_threadsafe(release_gate.set)
            submitted = collector.wait_for(1)
        assert len(submitted) == 1
        assert submitted[0].body == b"done"
    finally:
        pool.stop()


def test_partition_batch_o1_mount_handler_id_without_path_scan() -> None:
    """MOUNT_HANDLER_BASE-tagged IDs resolve in O(1) without reading path; unknown or out-of-range IDs are unmatched."""
    mounts = [
        ("/first", lambda reqs: reqs, "asgi"),
        ("/second", lambda reqs: reqs, "rsgi"),
    ]
    req_first = _NoPathAccessRequest(handler_id=_MOUNT_HANDLER_MASK | 0, request_id=1)
    req_second = _NoPathAccessRequest(handler_id=_MOUNT_HANDLER_MASK | 1, request_id=2)
    req_oob = Request.from_parts("GET", "/second/oob", request_id=3, handler_id=_MOUNT_HANDLER_MASK | 9)
    req_unknown = Request.from_parts("GET", "/first/items", request_id=4, handler_id=999)
    plan = partition_batch(cast("Any", [req_first, req_second, req_oob, req_unknown]), {}, mounts)
    assert [r.request_id for _i, r in plan.mounts["/first"]] == [1]
    assert [r.request_id for _i, r in plan.mounts["/second"]] == [2]
    assert [(idx, r.request_id) for idx, r in plan.unmatched] == [(2, 3), (3, 4)]


@pytest.mark.parametrize("workload", ["pure_async", "sync_to_thread"])
def test_dispatch_batch_worker_executor_lazy_init_and_reuse(
    monkeypatch: pytest.MonkeyPatch,
    workload: str,
) -> None:
    """Worker executor initializes lazily only when needed, reuses one pool across batches, and joins cleanly."""
    shutdown_worker_executor(wait=True)
    created_kwargs: list[dict[str, Any]] = []
    shutdown_waits: list[bool] = []
    seen_none_during_shutdown: list[bool] = []

    class _TrackedExecutor(ThreadPoolExecutor):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            created_kwargs.append(dict(kwargs))
            super().__init__(*args, **kwargs)

        def shutdown(self, wait: bool = True, *, cancel_futures: bool = False) -> None:
            seen_none_during_shutdown.append(responses.background._WORKER_EXECUTOR is None)
            shutdown_waits.append(wait)
            super().shutdown(wait=wait, cancel_futures=cancel_futures)

    monkeypatch.setattr(responses.background, "ThreadPoolExecutor", _TrackedExecutor)
    pool = EventLoopPool(size=1)
    try:
        if workload == "pure_async":

            async def async_route() -> bytes:
                return b"async-ok"

            compiled = compile_handler_table({1: async_route})
            with NativeSink() as collector:
                for req_id in (1, 2, 3):
                    plan = partition_batch([make_request(handler_id=1, request_id=req_id)], compiled, [])
                    dispatch_batch(plan, [], pool)

                submitted = collector.wait_for(3)
            assert len(submitted) == 3
            assert created_kwargs == []
            assert shutdown_waits == []
        else:
            app = Vertebra()

            @app.get("/work", sync_to_thread=True)
            def blocking_route() -> bytes:
                return b"sync-ok"

            compiled = compile_handler_table(app._handlers)
            with NativeSink() as sync_collector:
                handler_id = next(iter(compiled))
                for req_id in (10, 11, 12):
                    plan = partition_batch(
                        [make_request(handler_id=handler_id, request_id=req_id, path="/work")], compiled, []
                    )
                    dispatch_batch(plan, [], pool)

                submitted_sync = sync_collector.wait_for(3)
            assert len(submitted_sync) == 3
            assert len(created_kwargs) == 1
            assert created_kwargs[0]["thread_name_prefix"] == "vertebra-worker"

            shutdown_worker_executor(wait=True)
            assert shutdown_waits == [True]
            assert seen_none_during_shutdown == [True]
            shutdown_worker_executor(wait=True)
            assert shutdown_waits == [True]
    finally:
        shutdown_worker_executor(wait=True)
        pool.stop()


def _drive_native(stream: Any, via_rust: bool) -> None:
    from vertebra._vertebra import drive_native_batch

    if not via_rust:

        def sync_handler() -> Any:
            return stream

        compiled = compile_handler_table({1: sync_handler})
        req = make_request(handler_id=1, request_id=stream.request_id, path="/grpc")
        dispatch_batch(partition_batch([req], compiled, []), [], None)
        return

    async def handler() -> Any:
        return stream

    assert drive_native_batch([(stream.request_id, handler())]) == 1


@pytest.mark.parametrize("via_rust", [True, False])
def test_dispatch_treats_grpc_response_stream_as_submitted(via_rust: bool) -> None:
    """A finished ``GrpcResponseStream`` return submits nothing more."""
    from vertebra._vertebra import GrpcResponseStream

    with NativeSink() as sink:
        stream = GrpcResponseStream(4101)
        stream.reply(b"done")
        assert len(sink.stream_frames) == 2
        _drive_native(stream, via_rust)
        assert not sink.responses
        assert len(sink.stream_frames) == 2


@pytest.mark.parametrize("via_rust", [True, False])
def test_dispatch_finishes_unfinished_grpc_response_stream(via_rust: bool) -> None:
    """An unfinished ``GrpcResponseStream`` return ends with status 13 trailers."""
    from vertebra._vertebra import GrpcResponseStream

    with NativeSink() as sink:
        stream = GrpcResponseStream(4102)
        stream.send(b"partial")
        _drive_native(stream, via_rust)
        assert stream.finished
        req_id, _, flags, trailers, _ = sink.stream_frames[-1]
        assert req_id == 4102
        assert flags & STREAM_FLAG_TRAILERS
        assert dict(trailers) == {"grpc-status": "13", "grpc-message": "handler%20returned%20an%20unfinished%20stream"}


def test_request_state_mutability_and_isolation() -> None:
    """``Request.state`` lazily allocates a mutable dict isolated per request."""
    first = Request.from_parts("GET", "/first")
    second = Request.from_parts("GET", "/second")

    first_state = first.state
    assert first_state == {}
    first_state["user_id"] = "alice"
    first.state["roles"] = ["admin"]

    assert first.state is first_state
    assert first.state == {"user_id": "alice", "roles": ["admin"]}
    assert second.state == {}
    assert second.state is not first_state


def test_request_weakref_and_weak_key_dictionary() -> None:
    """``Request`` supports weak references and ``WeakKeyDictionary`` entries."""
    req = Request.from_parts("GET", "/weak")
    ref = weakref.ref(req)
    mapping: weakref.WeakKeyDictionary[Request, str] = weakref.WeakKeyDictionary()
    mapping[req] = "tracked"

    assert ref() is req
    assert mapping[req] == "tracked"

    del req
    gc.collect()

    assert ref() is None
    assert len(mapping) == 0


@pytest.mark.parametrize("warm_freelist", [False, True])
def test_request_state_cyclic_gc_collection(warm_freelist: bool) -> None:
    """Reference cycles through ``Request.state`` collect cleanly, even on freelist reuse."""
    if warm_freelist:
        seed_a = Request.from_parts("GET", "/seed-a")
        seed_b = Request.from_parts("GET", "/seed-b")
        del seed_a, seed_b

    req = Request.from_parts("GET", "/cycle")
    ref = weakref.ref(req)
    req.state["self"] = req
    req.state["nested"] = [req]

    del req
    gc.collect()

    assert ref() is None


def test_request_from_parts_generates_unique_monotonic_request_ids() -> None:
    """``Request.from_parts`` assigns unique positive monotonic IDs when omitted."""
    first = Request.from_parts("GET", "/one")
    second = Request.from_parts("GET", "/two")
    third = Request.from_parts("GET", "/three")

    assert first.request_id > 0
    assert second.request_id > first.request_id
    assert third.request_id > second.request_id


@pytest.mark.parametrize("explicit_id", [0, 1, 42, 2**63 - 1])
def test_request_from_parts_preserves_explicit_request_id(explicit_id: int) -> None:
    """Explicit ``request_id`` values, including ``0``, are preserved verbatim."""
    req = Request.from_parts("GET", "/explicit", request_id=explicit_id)
    assert req.request_id == explicit_id


def test_request_state_preserved_when_request_collected_in_external_cycle() -> None:
    """Collecting a Request held by an external cycle must not wipe a caller-held state dictionary."""

    class _CycleHolder:
        def __init__(self, request: Request) -> None:
            self.request = request
            self.self_ref: _CycleHolder | None = self

    req = Request.from_parts("GET", "/external-cycle")
    state = req.state
    state["token"] = "keep-me"
    ref = weakref.ref(req)
    holder = _CycleHolder(req)
    del req, holder
    gc.collect()

    assert ref() is None
    assert state == {"token": "keep-me"}


def test_dispatch_batch_raises_without_scheduler_for_async_handlers() -> None:
    """dispatch_batch fails fast with RuntimeError instead of dropping async coroutines when scheduler is None."""
    invoked: list[int] = []

    async def hello(request: Request) -> bytes:
        invoked.append(request.request_id)
        return b"ok"

    compiled = compile_handler_table({1: hello})
    plan = partition_batch([make_request(handler_id=1, request_id=701, path="/hello")], compiled, [])
    with pytest.raises(RuntimeError, match="EventLoopPool scheduler"):
        dispatch_batch(
            plan, [], None, exception_context=ExceptionDispatchContext(before_send=(lambda resp, _req: resp,))
        )
    with pytest.raises(RuntimeError, match="EventLoopPool scheduler"):
        dispatch_batch(plan, [], None, exception_context=ExceptionDispatchContext(debug=True))

    assert invoked == []


@pytest.mark.parametrize("use_precompiled", [True, False])
def test_dispatch_batch_middleware_pipeline_handles_mixed_native_and_mounts(use_precompiled: bool) -> None:
    """dispatch_batch runs native and unmatched requests via middleware while mounts dispatch independently."""

    def sync_handler() -> str:
        return "sync-ok"

    async def async_handler() -> str:
        await asyncio.sleep(0)
        return "async-ok"

    async def tag_middleware(request: Request, call_next: NextHandler) -> Response:
        response = await call_next(request)
        response.append_header("x-app-mw", "applied")
        return response

    def app(_env: Any, start_response: Any) -> list[bytes]:
        start_response("200 OK", [])
        return [b"mount-ok"]

    mock_wsgi_mount = WsgiAdapter(app)

    handlers = compile_handler_table({1: sync_handler, 2: async_handler})
    mounts: list[tuple[str, Any, str]] = [("/legacy", mock_wsgi_mount, "wsgi")]
    batch = [
        make_request(handler_id=1, request_id=11, path="/sync"),
        make_request(handler_id=2, request_id=12, path="/async"),
        make_request(handler_id=999, request_id=13, path="/missing"),
        Request.from_parts("GET", "/legacy/item", request_id=14, handler_id=_MOUNT_HANDLER_MASK | 0),
    ]
    plan = partition_batch(batch, handlers, mounts)
    dispatch_ctx = ExceptionDispatchContext()
    pool = EventLoopPool(size=1)
    try:
        with NativeSink() as collector:
            if use_precompiled:
                pipeline = compile_worker_middleware_pipeline(
                    [tag_middleware],
                    handlers,
                    dispatch_ctx,
                    None,
                    contexts_premerged=False,
                )
                dispatch_batch(
                    plan,
                    mounts,
                    pool,
                    exception_context=dispatch_ctx,
                    app_middleware=None,
                    app_middleware_pipeline=pipeline,
                )
            else:
                dispatch_batch(
                    plan,
                    mounts,
                    pool,
                    exception_context=dispatch_ctx,
                    app_middleware=[tag_middleware],
                    app_middleware_pipeline=None,
                )
            responses = collector.wait_for(4)
    finally:
        pool.stop()

    by_id = {resp.request_id: resp for resp in responses}
    assert by_id[11].status == 200
    assert by_id[11].body == b"sync-ok"
    assert dict(by_id[11].headers)[b"x-app-mw"] == b"applied"

    assert by_id[12].status == 200
    assert by_id[12].body == b"async-ok"
    assert dict(by_id[12].headers)[b"x-app-mw"] == b"applied"

    assert by_id[13].status == 404
    assert dict(by_id[13].headers)[b"x-app-mw"] == b"applied"

    assert by_id[14].status == 200
    assert by_id[14].body == b"mount-ok"
    assert b"x-app-mw" not in dict(by_id[14].headers)


def test_worker_process_batch_mixed_mount_reuses_precompiled_middleware_pipeline() -> None:
    """Worker._process_batch forwards app_middleware_pipeline on mixed-mount batches without recompiling."""

    def sync_handler() -> str:
        return "native-sync"

    async def async_handler() -> str:
        await asyncio.sleep(0)
        return "native-async"

    async def precompiled_mw(request: Request, call_next: NextHandler) -> Response:
        response = await call_next(request)
        response.append_header("x-mw-source", "precompiled")
        return response

    async def fallback_mw(request: Request, call_next: NextHandler) -> Response:
        response = await call_next(request)
        response.append_header("x-mw-source", "recompiled")
        return response

    def app(_env: Any, start_response: Any) -> list[bytes]:
        start_response("200 OK", [])
        return [b"mount-body"]

    mock_wsgi_mount = WsgiAdapter(app)

    handlers_map: dict[int, Any] = {1: sync_handler, 2: async_handler}
    compiled = compile_handler_table(handlers_map)
    mounts: list[tuple[str, Any, str]] = [("/mounted", mock_wsgi_mount, "wsgi")]
    mount_lookup: dict[str, tuple[Any, str]] = {"/mounted": (mock_wsgi_mount, "wsgi")}
    worker = Worker(handlers_map, mounts=mounts)
    precompiled_pipeline = compile_worker_middleware_pipeline(
        [precompiled_mw],
        compiled,
        worker._exception_context,
        None,
        contexts_premerged=False,
    )

    batch = [
        make_request(handler_id=1, request_id=21, path="/sync"),
        make_request(handler_id=2, request_id=22, path="/async"),
        make_request(handler_id=999, request_id=23, path="/not-found"),
        Request.from_parts("GET", "/mounted/check", request_id=24, handler_id=_MOUNT_HANDLER_MASK | 0),
    ]
    pool = EventLoopPool(size=1)
    try:
        with NativeSink() as collector:
            worker._process_batch(
                batch,
                compiled_handlers=compiled,
                mount_runners=mounts,
                mount_lookup=mount_lookup,
                all_sync_native=False,
                native_only=False,
                loop_pool=pool,
                app_middlewares=(fallback_mw,),
                app_middleware_pipeline=precompiled_pipeline,
            )
            responses = collector.wait_for(4)
    finally:
        pool.stop()

    by_id = {resp.request_id: resp for resp in responses}
    assert by_id[21].status == 200
    assert by_id[21].body == b"native-sync"
    assert dict(by_id[21].headers)[b"x-mw-source"] == b"precompiled"

    assert by_id[22].status == 200
    assert by_id[22].body == b"native-async"
    assert dict(by_id[22].headers)[b"x-mw-source"] == b"precompiled"

    assert by_id[23].status == 404
    assert dict(by_id[23].headers)[b"x-mw-source"] == b"precompiled"

    assert by_id[24].status == 200
    assert by_id[24].body == b"mount-body"
    assert b"x-mw-source" not in dict(by_id[24].headers)


@pytest.mark.parametrize("mode", ["app_middleware_only", "pipeline_only", "both"])
def test_dispatch_batch_raises_without_scheduler_when_middleware_configured(mode: str) -> None:
    """dispatch_batch raises RuntimeError when scheduler is None and middleware or pipeline is passed."""

    def sync_handler() -> str:
        return "ok"

    async def noop_mw(request: Request, call_next: NextHandler) -> Response:
        return await call_next(request)

    handlers = compile_handler_table({1: sync_handler})
    plan = partition_batch([make_request(handler_id=1, request_id=31, path="/ok")], handlers, [])
    pipeline = compile_worker_middleware_pipeline(
        [noop_mw],
        handlers,
        ExceptionDispatchContext(),
        None,
        contexts_premerged=False,
    )
    app_mw: list[MiddlewareCallable] | None = [noop_mw] if mode in ("app_middleware_only", "both") else None
    precompiled: NextHandler | None = pipeline if mode in ("pipeline_only", "both") else None

    with pytest.raises(RuntimeError, match="EventLoopPool scheduler"):
        dispatch_batch(
            plan,
            [],
            None,
            app_middleware=app_mw,
            app_middleware_pipeline=precompiled,
        )


def test_discovery_handler_id_batch_serves_document_and_304_etag() -> None:
    """``DISCOVERY_HANDLER_ID`` serves matching discovery documents (including 304 SHA-256 ETag) and 404s missing paths."""
    assert not hasattr(_dispatch, "requests_discovery_document")
    body = b'{"name":"demo"}'
    expected_etag = f'"{hashlib.sha256(body).hexdigest()}"'
    doc = DiscoveryDocument(path="/.well-known/agent.json", body=body)
    docs = {doc.path: doc}

    req_ok = Request.from_parts(
        "GET",
        "/.well-known//agent.json/",
        request_id=71,
        handler_id=DISCOVERY_HANDLER_ID,
    )
    req_304 = Request.from_parts(
        "GET",
        "/.well-known/agent.json",
        request_id=72,
        handler_id=DISCOVERY_HANDLER_ID,
        headers=[("if-none-match", expected_etag)],
    )
    req_missing = Request.from_parts(
        "GET",
        "/.well-known/missing.json",
        request_id=73,
        handler_id=DISCOVERY_HANDLER_ID,
    )

    plan = partition_batch([req_ok, req_304, req_missing], {}, (), discovery_documents=docs)
    assert [req.request_id for _idx, req, _doc in plan.discovery] == [71, 72]
    assert [req.request_id for _idx, req in plan.unmatched] == [73]

    with NativeSink() as sink:
        dispatch_batch(plan, ())
        submitted = sink.responses
    by_id = {resp.request_id: resp for resp in submitted}
    assert by_id[71].status == 200
    assert bytes(by_id[71].body) == body
    assert dict(by_id[71].headers)[b"ETag"] == expected_etag.encode()
    assert by_id[72].status == 304
    assert bytes(by_id[72].body) == b""
    assert by_id[73].status == 404


@pytest.mark.parametrize(
    ("path", "segments", "expected"),
    [
        pytest.param("//api/items/", 0, ("", "//api/items/"), id="root"),
        pytest.param("/api/items", 1, ("/api", "/items"), id="static"),
        pytest.param("/api//v1/items/", 1, ("/api", "//v1/items/"), id="repeated-after-prefix"),
        pytest.param("//tenants//42///items/", 2, ("/tenants/42", "///items/"), id="repeated-inside-prefix"),
        pytest.param("/api/", 1, ("/api", "/"), id="trailing-slash"),
        pytest.param("/api", 1, ("/api", "/"), id="bare-prefix"),
    ],
)
def test_split_mount_prefix_as_sent(path: str, segments: int, expected: tuple[str, str]) -> None:
    """Only the consumed prefix folds repeated slashes."""
    assert _dispatch.split_mount_prefix_as_sent(path, segments) == expected


@pytest.mark.parametrize(
    ("path", "expected_raw"),
    [
        ("/tenants/42/orders/9", b"/orders/9"),
        ("/tenants//42/orders/9/", b"/orders/9/"),
        ("/tenants//42//orders//9/", b"//orders//9/"),
    ],
)
def test_strip_mount_prefix_parameterized_and_cumulative_root_path(path: str, expected_raw: bytes) -> None:
    """``strip_mount_prefix`` counts prefix segments and records cumulative concrete ``root_path`` in ``state``."""
    child = Vertebra()
    req = Request.from_parts(
        "GET",
        f"{path}?expand=items",
        request_id=81,
        handler_id=5,
        path_params={"tenant_id": "42", "order_id": "9"},
    )
    stripped_req, cumulative = strip_mount_prefix(
        req,
        "/tenants/{tenant_id:int}",
        child,
        handler_id=9,
    )
    assert stripped_req.path == "/orders/9"
    assert stripped_req.raw_path == expected_raw
    assert stripped_req.raw_query == b"expand=items"
    assert stripped_req.path_params == {"tenant_id": "42", "order_id": "9"}
    assert stripped_req.handler_id == 9
    assert stripped_req.app is child
    assert cumulative == "/tenants/42"
    assert stripped_req.state["root_path"] == "/tenants/42"


async def test_compile_flattened_mount_spec_ancestor_middleware_and_sync_to_thread() -> None:
    """Flattened mount specs preserve ancestor middleware header mutation, sync_to_thread leaves, and parameterized mounts."""
    caller_thread_id = threading.get_ident()
    seen_threads: list[int] = []

    async def sub_mark(request: Request, call_next: NextHandler) -> Response:
        response = await call_next(request)
        response.append_header("x-sub-mw", f"{request.path}|{request.state.get('root_path', '')}")
        return response

    @get("/orders/{order_id:int}", sync_to_thread=True)
    def order_detail(request: Request, order_id: int) -> str:
        seen_threads.append(threading.get_ident())
        return f"{order_id}:{request.path}:{request.state.get('root_path', '')}"

    @get("/pure/{item_id:int}")
    def pure_leaf(item_id: int) -> dict[str, int]:
        return {"item_id": item_id}

    sub = Vertebra(route_handlers=[order_detail], middleware=[sub_mark])
    pure_sub = Vertebra(route_handlers=[pure_leaf])
    root = Vertebra()
    root.mount("/tenants/{tenant_id}", sub)
    root.mount("/pure", pure_sub)
    _routes, _mounts, flattened = root.ingress_route_table()

    entries_by_path = {entry.full_path: entry for entry in flattened.values()}
    order_entry = entries_by_path["/tenants/{tenant_id}/orders/{order_id:int}"]
    pure_entry = entries_by_path["/pure/pure/{item_id:int}"]

    order_spec = compile_flattened_mount_spec(
        order_entry,
        resolve_middlewares=lambda app: worker_mod.resolve_app_middlewares(app, rust_offload_active=False),
        build_exception_context=lambda app: worker_mod.build_exception_context(
            app, getattr(app, "error_handler", None)
        ),
    )
    pure_spec = compile_flattened_mount_spec(
        pure_entry,
        resolve_middlewares=lambda app: worker_mod.resolve_app_middlewares(app, rust_offload_active=False),
        build_exception_context=lambda app: worker_mod.build_exception_context(
            app, getattr(app, "error_handler", None)
        ),
    )

    assert not pure_spec.is_async
    pure_req = Request.from_parts(
        "GET", "/pure/pure/7", request_id=90, handler_id=pure_entry.handler_id, path_params={"item_id": "7"}
    )
    assert pure_spec.invoker(pure_req) == {"item_id": 7}

    order_req = Request.from_parts(
        "GET",
        "/tenants/42/orders/9",
        request_id=91,
        handler_id=order_entry.handler_id,
        path_params={"tenant_id": "42", "order_id": "9"},
    )
    response = await order_spec.invoker(order_req)
    assert isinstance(response, Response)
    assert response.status == 200
    assert bytes(response.body) == b"9:/orders/9:/tenants/42"
    headers = {k.decode().lower(): v.decode() for k, v in response.headers}
    assert headers["content-type"] == "text/plain; charset=utf-8"
    assert headers["x-sub-mw"] == "/orders/9|/tenants/42"
    assert seen_threads and seen_threads[0] != caller_thread_id


@pytest.mark.parametrize("with_root_pipeline", [False, True], ids=["no-root-pipeline", "with-root-pipeline"])
async def test_compile_flattened_mount_spec_streams_with_and_without_root_pipeline(
    with_root_pipeline: bool,
) -> None:
    """Flattened streaming routes deliver all 3 unbuffered chunks both with and without root ``app_middleware_pipeline``."""

    async def sub_tag(request: Request, call_next: NextHandler) -> Response:
        response = await call_next(request)
        response.append_header("x-sub-stream", request.path)
        return response

    async def root_tag(request: Request, call_next: NextHandler) -> Response:
        response = await call_next(request)
        response.append_header("x-root-stream", request.path)
        return response

    async def chunks() -> AsyncIterator[bytes]:
        for chunk in (b"one", b"two", b"three"):
            yield chunk

    @get("/stream")
    async def stream_handler() -> tuple[int, list[tuple[str, str]], AsyncIterator[bytes]]:
        return 200, [("content-type", "text/plain")], chunks()

    sub = Vertebra(route_handlers=[stream_handler], middleware=[sub_tag])
    root = Vertebra(middleware=[root_tag] if with_root_pipeline else None)
    root.mount("/sub", sub)
    _routes, _mounts, flattened = root.ingress_route_table()
    flat_id, entry = next(iter(flattened.items()))

    spec = compile_flattened_mount_spec(
        entry,
        resolve_middlewares=lambda app: worker_mod.resolve_app_middlewares(app, rust_offload_active=False),
        build_exception_context=lambda app: worker_mod.build_exception_context(
            app, getattr(app, "error_handler", None)
        ),
    )
    req = Request.from_parts("GET", "/sub/stream", request_id=92, handler_id=flat_id, app=root)

    if with_root_pipeline:
        captured_frames: list[tuple[int, int, list[tuple[bytes, bytes]], bytes]] = []
        from vertebra._vertebra import set_stream_sink

        init_transport()

        def sink(_req_id: int, status: int, flags: int, headers: list[tuple[bytes, bytes]], body: bytes) -> bool:
            captured_frames.append((status, flags, headers, body))
            return True

        set_stream_sink(sink)
        try:
            pipeline = compile_worker_middleware_pipeline(
                [root_tag],
                {flat_id: spec},
                ExceptionDispatchContext(),
                None,
            )
            submitted: list[Response] = []
            await run_worker_middleware_request(pipeline, req, ExceptionDispatchContext(), submitted.append)
        finally:
            set_stream_sink(None)

        assert submitted == []
        header_map = {k.decode().lower(): v.decode() for k, v in captured_frames[0][2]}
        assert header_map["x-sub-stream"] == "/stream"
        assert header_map["x-root-stream"] == "/sub/stream"
        assert [body for _s, _f, _h, body in captured_frames if body] == [b"one", b"two", b"three"]
    else:
        raw = await spec.invoker(req)
        assert isinstance(raw, tuple)
        status, headers, body_iter = raw
        assert status == 200
        header_map = {
            (k.decode() if isinstance(k, bytes) else k).lower(): (v.decode() if isinstance(v, bytes) else v)
            for k, v in headers
        }
        assert header_map["x-sub-stream"] == "/stream"
        collected = [chunk async for chunk in body_iter]
        assert collected == [b"one", b"two", b"three"]


async def test_compile_flattened_mount_spec_ancestor_exception_clears_pending_stream() -> None:
    """When ancestor middleware raises, ``PendingStream`` entries and background tasks are cleared before exception handling."""

    class _BoomError(Exception):
        pass

    async def explode_after_populate(request: Request, call_next: NextHandler) -> Response:
        del request, call_next
        pending = PendingStream.current()
        if pending is not None:
            pending.background_tasks.append(lambda: None)
            pending.mark(b"sentinel", Response(200, b"", None, 93))
        raise _BoomError

    def handle_boom(request: Request, exc: _BoomError) -> Response:
        del exc
        return Response(418, request.path.encode(), [("content-type", "text/plain")], request.request_id)

    @get("/boom")
    def boom_leaf() -> str:
        return "ok"

    sub = Vertebra(
        route_handlers=[boom_leaf],
        middleware=[explode_after_populate],
        exception_handlers={_BoomError: handle_boom},
    )
    root = Vertebra()
    root.mount("/sub", sub)
    _routes, _mounts, flattened = root.ingress_route_table()
    flat_id, entry = next(iter(flattened.items()))

    spec = compile_flattened_mount_spec(
        entry,
        resolve_middlewares=lambda app: worker_mod.resolve_app_middlewares(app, rust_offload_active=False),
        build_exception_context=lambda app: worker_mod.build_exception_context(
            app, getattr(app, "error_handler", None)
        ),
    )

    pending = PendingStream()
    with pending.activate():
        req = Request.from_parts("GET", "/sub/boom", request_id=93, handler_id=flat_id, app=root)
        response = await spec.invoker(req)

    assert isinstance(response, Response)
    assert response.status == 418
    assert bytes(response.body) == b"/boom"
    assert pending.background_tasks == []
    assert not pending.has_entries()


def test_raw_response_dispatch_preserves_wire_bytes() -> None:
    def json_handler() -> RawJsonResponse:
        return RawJsonResponse(b'{ "id" : 1 }', status=202, headers={"x-handler": "sync"})

    async def pack_handler() -> RawMsgPackResponse:
        return RawMsgPackResponse(b"\x81\xa2id\x01", status=201, headers={"x-handler": "async"})

    handlers = compile_handler_table({1: json_handler, 2: pack_handler})
    batch = [make_request(handler_id=i, request_id=i) for i in (1, 2)]
    sent = {response.request_id: response for response in dispatch_collect(partition_batch(batch, handlers, []))}
    assert (sent[1].status, sent[1].body) == (202, b'{ "id" : 1 }')
    assert (sent[2].status, sent[2].body) == (201, b"\x81\xa2id\x01")
    assert dict(sent[1].headers) == {b"x-handler": b"sync", b"content-type": b"application/json"}
    assert dict(sent[2].headers) == {b"x-handler": b"async", b"content-type": b"application/x-msgpack"}


@pytest.mark.parametrize("data", [(404, "message"), (400, {}, object()), (700, [], b"invalid"), (True, {}, "flag")])
def test_data_tuple_does_not_override_route_status(data: tuple[Any, ...]) -> None:
    assert responses.coercion.direct_submit_status(data, 201) == 201


async def test_middleware_awaits_mapping_subclasses_and_skips_plain_containers(monkeypatch: pytest.MonkeyPatch) -> None:
    from vertebra.server.dispatch import handlers as _handler_spec

    class Deferred(dict[str, str]):
        def __await__(self) -> Any:
            return asyncio.sleep(0, result=b"awaited").__await__()

    plain_values: tuple[object, ...] = ({}, [], "text", b"bytes", Response(200), None)
    for value in plain_values:
        assert not _handler_spec.is_middleware_awaitable(value)

    def handler() -> Any:
        return Deferred()

    async def unexpected_storage(*args: Any, **kwargs: Any) -> None:
        pytest.fail("plain response entered asynchronous storage resolution")

    monkeypatch.setattr(_dispatch, "resolve_async_storage_for_middleware", unexpected_storage)
    pipeline = compile_worker_middleware_pipeline(
        (), compile_handler_table({1: handler}), ExceptionDispatchContext(), None
    )
    assert bytes((await pipeline(make_request())).body) == b"awaited"


def _make_stream_middleware(mode: str, header_name: str, header_value: str) -> MiddlewareCallable:
    async def middleware(request: Request, call_next: NextHandler) -> Response:
        resp = await call_next(request)
        if mode == "rebuilt":
            headers = [*resp.headers, (header_name.encode(), header_value.encode())]
            return Response(resp.status, resp.body, headers, resp.request_id)
        if mode == "replaced_empty":
            return Response(202, b"", [("x-replaced", "empty")], resp.request_id)
        if mode == "replaced_body":
            return Response(202, b"replaced", [("x-replaced", "body")], resp.request_id)
        if mode == "replaced_copied_headers":
            return Response(200, b"override", list(resp.headers), resp.request_id)
        msg = "stream middleware failure"
        raise RuntimeError(msg)

    return middleware


@pytest.mark.parametrize(
    "mode",
    ["rebuilt", "replaced_empty", "replaced_body", "replaced_copied_headers", "raised"],
)
async def test_pending_stream_app_middleware_lifecycle(mode: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """App middleware rebuilding, replacing, or failing on a stream owns and closes the generator."""
    closed = False
    frames: list[tuple[int, int, list[tuple[bytes, bytes]] | None, bytes]] = []
    responses_out: list[Response] = []
    created_gens: list[Any] = []

    async def body() -> AsyncIterator[bytes]:
        nonlocal closed
        try:
            yield b"alpha-"
            yield b"beta"
        finally:
            closed = True

    def handler() -> tuple[int, list[tuple[str, str]], AsyncIterator[bytes]]:
        gen = body()
        created_gens.append(gen)
        return (200, [("x-origin", "stream")], gen)

    monkeypatch.setattr(
        streaming_mod,
        "submit_stream_frame",
        lambda _req_id, status, flags, hdrs, chunk: frames.append((status, flags, hdrs, bytes(chunk))),
    )
    pipeline = compile_worker_middleware_pipeline(
        (_make_stream_middleware(mode, "x-app-mw", "1"),),
        compile_handler_table({1: handler}),
        ExceptionDispatchContext(),
        None,
    )
    await run_worker_middleware_request(
        pipeline,
        make_request(handler_id=1, request_id=701),
        ExceptionDispatchContext(),
        responses_out.append,
    )

    assert len(created_gens) == 1
    assert created_gens[0].ag_frame is None
    if mode == "rebuilt":
        assert closed is True
        assert responses_out == []
        header_map = {k.lower(): v for k, v in (frames[0][2] or [])}
        assert header_map[b"x-app-mw"] == b"1"
        assert header_map[b"x-origin"] == b"stream"
        assert streaming_mod._STREAM_SENTINEL_HEADER not in header_map
        assert b"".join(frame[3] for frame in frames) == b"alpha-beta"
    else:
        assert frames == []
        assert len(responses_out) == 1
        sent = responses_out[0]
        header_map = {k.lower(): v for k, v in sent.headers}
        assert streaming_mod._STREAM_SENTINEL_HEADER not in header_map
        expected_status = 500 if mode == "raised" else (200 if mode == "replaced_copied_headers" else 202)
        assert sent.status == expected_status
        if mode == "replaced_empty":
            assert bytes(sent.body) == b""
        elif mode == "replaced_body":
            assert bytes(sent.body) == b"replaced"
        elif mode == "replaced_copied_headers":
            assert bytes(sent.body) == b"override"


@pytest.mark.parametrize("mode", ["rebuilt", "replaced_empty", "replaced_body", "raised"])
@pytest.mark.parametrize("with_app_mw", [False, True], ids=["standalone", "under-app-mw"])
async def test_pending_stream_route_middleware_lifecycle(
    mode: str,
    with_app_mw: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Route middleware rebuilding, replacing, or failing on a stream closes unconsumed generators."""
    closed = False
    frames: list[tuple[int, int, list[tuple[bytes, bytes]] | None, bytes]] = []
    responses_out: list[Response] = []
    created_gens: list[Any] = []

    async def body() -> AsyncIterator[bytes]:
        nonlocal closed
        try:
            yield b"route-"
            yield b"ok"
        finally:
            closed = True

    @get("/stream", middleware=[_make_stream_middleware(mode, "x-route-mw", "1")])
    def stream_route() -> tuple[int, list[tuple[str, str]], AsyncIterator[bytes]]:
        gen = body()
        created_gens.append(gen)
        return (200, [("x-origin", "route")], gen)

    spec = compile_handler_spec(stream_route)
    if with_app_mw:
        monkeypatch.setattr(
            streaming_mod,
            "submit_stream_frame",
            lambda _req_id, status, flags, hdrs, chunk: frames.append((status, flags, hdrs, bytes(chunk))),
        )
        pipeline = compile_worker_middleware_pipeline(
            (_make_stream_middleware("rebuilt", "x-app-mw", "1"),),
            {1: spec},
            ExceptionDispatchContext(),
            None,
        )
        await run_worker_middleware_request(
            pipeline,
            make_request(handler_id=1, request_id=702),
            ExceptionDispatchContext(),
            responses_out.append,
        )
        assert len(created_gens) == 1
        assert created_gens[0].ag_frame is None
        if mode == "rebuilt":
            assert closed is True
            assert responses_out == []
            header_map = {k.lower(): v for k, v in (frames[0][2] or [])}
            assert header_map[b"x-route-mw"] == b"1"
            assert header_map[b"x-app-mw"] == b"1"
            assert streaming_mod._STREAM_SENTINEL_HEADER not in header_map
            assert b"".join(frame[3] for frame in frames) == b"route-ok"
        else:
            assert frames == []
            assert len(responses_out) == 1
            assert responses_out[0].status == (500 if mode == "raised" else 202)
        return

    req = make_request(handler_id=1, request_id=702)
    if mode == "raised":
        with pytest.raises(RuntimeError, match="stream middleware failure"):
            await spec.invoker(req)
        assert len(created_gens) == 1
        assert created_gens[0].ag_frame is None
        return

    result = await spec.invoker(req)
    assert len(created_gens) == 1
    if mode == "rebuilt":
        assert isinstance(result, tuple)
        status, headers, stream_iter = result
        assert status == 200
        header_map = {k.lower(): v for k, v in headers}
        assert header_map[b"x-route-mw"] == b"1"
        assert streaming_mod._STREAM_SENTINEL_HEADER not in header_map
        chunks = [chunk async for chunk in stream_iter]
        assert chunks == [b"route-", b"ok"]
        assert closed is True
        assert created_gens[0].ag_frame is None
    else:
        assert isinstance(result, Response)
        assert result.status == 202
        assert created_gens[0].ag_frame is None
        assert bytes(result.body) == (b"" if mode == "replaced_empty" else b"replaced")


@pytest.mark.parametrize("mode", ["rebuilt", "replaced_empty", "replaced_body", "raised"])
@pytest.mark.parametrize("with_app_mw", [False, True], ids=["standalone", "under-app-mw"])
async def test_pending_stream_flattened_mount_lifecycle(
    mode: str,
    with_app_mw: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Flattened mount middleware rebuilding, replacing, or failing on a stream closes unconsumed generators."""
    closed = False
    frames: list[tuple[int, int, list[tuple[bytes, bytes]] | None, bytes]] = []
    responses_out: list[Response] = []
    created_gens: list[Any] = []

    async def body() -> AsyncIterator[bytes]:
        nonlocal closed
        try:
            yield b"flat-"
            yield b"ok"
        finally:
            closed = True

    @get("/stream")
    def stream_leaf() -> tuple[int, list[tuple[str, str]], AsyncIterator[bytes]]:
        gen = body()
        created_gens.append(gen)
        return (200, [("x-origin", "flat")], gen)

    sub = Vertebra(
        route_handlers=[stream_leaf],
        middleware=[_make_stream_middleware(mode, "x-flat-mw", "1")],
    )
    root = Vertebra()
    root.mount("/sub", sub)
    _routes, _mounts, flattened = root.ingress_route_table()
    flat_id, entry = next(iter(flattened.items()))
    spec = compile_flattened_mount_spec(
        entry,
        resolve_middlewares=lambda app: worker_mod.resolve_app_middlewares(app, rust_offload_active=False),
        build_exception_context=lambda app: worker_mod.build_exception_context(
            app, getattr(app, "error_handler", None)
        ),
    )

    if with_app_mw:
        monkeypatch.setattr(
            streaming_mod,
            "submit_stream_frame",
            lambda _req_id, status, flags, hdrs, chunk: frames.append((status, flags, hdrs, bytes(chunk))),
        )
        pipeline = compile_worker_middleware_pipeline(
            (_make_stream_middleware("rebuilt", "x-root-mw", "1"),),
            {flat_id: spec},
            ExceptionDispatchContext(),
            None,
        )
        req = Request.from_parts("GET", "/sub/stream", request_id=703, handler_id=flat_id, app=root)
        await run_worker_middleware_request(pipeline, req, ExceptionDispatchContext(), responses_out.append)
        assert len(created_gens) == 1
        assert created_gens[0].ag_frame is None
        if mode == "rebuilt":
            assert closed is True
            assert responses_out == []
            header_map = {k.lower(): v for k, v in (frames[0][2] or [])}
            assert header_map[b"x-flat-mw"] == b"1"
            assert header_map[b"x-root-mw"] == b"1"
            assert streaming_mod._STREAM_SENTINEL_HEADER not in header_map
            assert b"".join(frame[3] for frame in frames) == b"flat-ok"
        else:
            assert frames == []
            assert len(responses_out) == 1
            assert responses_out[0].status == (500 if mode == "raised" else 202)
        return

    req = Request.from_parts("GET", "/sub/stream", request_id=703, handler_id=flat_id, app=root)
    result = await spec.invoker(req)
    assert len(created_gens) == 1
    if mode == "rebuilt":
        assert isinstance(result, tuple)
        status, headers, stream_iter = result
        assert status == 200
        header_map = {k.lower(): v for k, v in headers}
        assert header_map[b"x-flat-mw"] == b"1"
        assert streaming_mod._STREAM_SENTINEL_HEADER not in header_map
        chunks = [chunk async for chunk in stream_iter]
        assert chunks == [b"flat-", b"ok"]
        assert closed is True
        assert created_gens[0].ag_frame is None
    else:
        assert isinstance(result, Response)
        assert result.status == (500 if mode == "raised" else 202)
        assert created_gens[0].ag_frame is None
        if mode == "replaced_empty":
            assert bytes(result.body) == b""
        elif mode == "replaced_body":
            assert bytes(result.body) == b"replaced"


async def test_middleware_wrapping_stream_in_background_response_preserves_stream_and_runs_tasks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Middleware wrapping a streaming sentinel in BackgroundResponse keeps the stream, headers, and background task."""
    bg_ran: list[str] = []
    frames: list[tuple[int, int, Any, bytes]] = []
    responses_out: list[Response] = []

    async def _gen() -> AsyncIterator[bytes]:
        yield b"bg-"
        yield b"stream"

    async def _wrap_bg(request: Request, call_next: NextHandler) -> Any:
        resp = await call_next(request)
        return BackgroundResponse(
            content=resp,
            background=[lambda: bg_ran.append("mw-bg")],
            status_code=201,
            headers={"x-mw-bg": "yes"},
        )

    @get("/bg-stream", middleware=[_wrap_bg])
    async def bg_stream_handler() -> Any:
        return (200, [("x-origin", "stream")], _gen())

    @get("/bg-stream")
    async def plain_stream_handler() -> Any:
        return (200, [("x-origin", "stream")], _gen())

    app = Vertebra(route_handlers=[plain_stream_handler], middleware=[_wrap_bg])
    spec = compile_handler_spec(bg_stream_handler)
    req = Request.from_parts("GET", "/bg-stream", request_id=710, handler_id=0, app=app)
    route_result = await spec.invoker(req)
    assert isinstance(route_result, BackgroundResponse)
    assert isinstance(route_result.content, tuple)
    status, headers, stream_iter = route_result.content
    assert status == 201
    hdr_map = {k.lower(): v for k, v in headers}
    assert hdr_map[b"x-mw-bg"] == b"yes"
    assert streaming_mod._STREAM_SENTINEL_HEADER not in hdr_map
    assert b"".join([chunk async for chunk in stream_iter]) == b"bg-stream"
    for fn in route_result.iter_tasks():
        fn()
    assert bg_ran == ["mw-bg"]

    bg_ran.clear()
    monkeypatch.setattr(
        streaming_mod,
        "submit_stream_frame",
        lambda _req_id, st, flags, hdrs, chunk: frames.append((st, flags, hdrs, bytes(chunk))),
    )
    plain_spec = compile_handler_spec(plain_stream_handler)
    pipeline = compile_worker_middleware_pipeline((_wrap_bg,), {0: plain_spec}, ExceptionDispatchContext(), None)
    req2 = Request.from_parts("GET", "/bg-stream", request_id=711, handler_id=0, app=app)
    await run_worker_middleware_request(pipeline, req2, ExceptionDispatchContext(), responses_out.append)
    assert responses_out == []
    assert frames and frames[0][0] == 201
    frame_hdrs = {k.lower(): v for k, v in (frames[0][2] or [])}
    assert frame_hdrs[b"x-mw-bg"] == b"yes"
    assert streaming_mod._STREAM_SENTINEL_HEADER not in frame_hdrs
    assert b"".join(frame[3] for frame in frames) == b"bg-stream"
    assert bg_ran == ["mw-bg"]


async def test_nested_mount_middleware_replacing_stream_with_background_response_abandons_cleanly() -> None:
    """Nested mount middleware returning a non-stream BackgroundResponse abandons the stream without AttributeError."""
    closed = False

    async def _gen() -> AsyncIterator[bytes]:
        nonlocal closed
        try:
            yield b"ignored"
        finally:
            closed = True

    @get("/stream")
    async def leaf_stream() -> Any:
        return (200, [("x-origin", "leaf")], _gen())

    async def _replace_with_bg(request: Request, call_next: NextHandler) -> Any:
        _ = await call_next(request)
        return BackgroundResponse(content={"replaced": True}, background=[], status_code=202)

    sub = Vertebra(route_handlers=[leaf_stream], middleware=[_replace_with_bg])
    root = Vertebra()
    root.mount("/sub", sub)
    _routes, _mounts, flattened = root.ingress_route_table()
    flat_id, entry = next(iter(flattened.items()))
    spec = compile_flattened_mount_spec(
        entry,
        resolve_middlewares=lambda app: worker_mod.resolve_app_middlewares(app, rust_offload_active=False),
        build_exception_context=lambda app: worker_mod.build_exception_context(
            app, getattr(app, "error_handler", None)
        ),
    )
    req = Request.from_parts("GET", "/sub/stream", request_id=712, handler_id=flat_id, app=root)
    result = await spec.invoker(req)
    assert isinstance(result, Response)
    assert result.status == 202
    assert closed is False
    assert streaming_mod._STREAM_SENTINEL_HEADER not in {k.lower() for k, _ in result.headers}


_EXCEPTION_LOGGER = "vertebra.server.exceptions"
_GUARD_CONTEXT_VAR: contextvars.ContextVar[str] = contextvars.ContextVar("guard_test_ctx", default="unset")
_BG_CONTEXT_VAR: contextvars.ContextVar[str] = contextvars.ContextVar("bg_test_ctx", default="unset")


def _header_map(response: Any) -> dict[str, str]:
    raw = response.headers or []
    items = raw.items() if isinstance(raw, dict) else raw
    return {
        (k.decode() if isinstance(k, bytes) else k).lower(): (v.decode() if isinstance(v, bytes) else v)
        for k, v in items
    }


def _spec_for(app: Vertebra, path: str) -> HandlerSpec:
    hid = next(hid for hid, info in app.handler_index.items() if info.path == path)
    return compile_handler_spec(app._handlers[hid])


def _single_plan(req: Request, spec: HandlerSpec) -> BatchDispatchPlan:
    if spec.is_async:
        return BatchDispatchPlan(async_native=[(0, req, spec)])
    return BatchDispatchPlan(sync_native=[(0, req, spec)])


def _collect_with_executor(
    plan: BatchDispatchPlan,
    *,
    exception_context: ExceptionDispatchContext | None = None,
    use_loop: bool = True,
) -> list[Response]:
    pool = EventLoopPool(size=1) if use_loop else None
    try:
        with ThreadPoolExecutor(max_workers=1) as executor:
            return dispatch_collect(plan, pool=pool, executor=executor, exception_context=exception_context)
    finally:
        if pool is not None:
            pool.stop()


def _add_hook_header(response: Any, _request: Any) -> Any:
    return Response(
        status=response.status,
        body=bytes(response.body),
        headers=[*_header_map(response).items(), ("x-hook", "1")],
        request_id=response.request_id,
    )


def _policy_records(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [record for record in caplog.records if record.name.startswith("vertebra")]


def _boom_sync() -> dict[str, bool]:
    msg = "boom"
    raise RuntimeError(msg)


async def _boom_async() -> dict[str, bool]:
    msg = "boom"
    raise RuntimeError(msg)


def _raising_invoker(_request: Any) -> Any:
    msg = "boom"
    raise RuntimeError(msg)


def test_guard_bindings_compile_once_without_per_request_inspection(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[str] = []

    def path_guard(request: Any) -> bool:
        seen.append(request.path)
        return True

    @get("/guarded", guards=(path_guard,))
    def guarded() -> dict[str, bool]:
        return {"ok": True}

    spec = _spec_for(Vertebra(route_handlers=[guarded]), "/guarded")

    def _forbidden(*_args: Any, **_kwargs: Any) -> Any:
        msg = "signature inspection ran per request"
        raise AssertionError(msg)

    monkeypatch.setattr(inspect, "signature", _forbidden)
    monkeypatch.setattr(_guards, "inspect_callable_bindings", _forbidden)
    monkeypatch.setattr(_handler_spec, "inspect_callable_bindings", _forbidden)

    plan = BatchDispatchPlan(sync_native=[(i, make_request(request_id=i + 1, path="/guarded"), spec) for i in range(5)])
    results = _collect_with_executor(plan, use_loop=False)

    assert [r.status for r in results] == [200] * 5
    assert seen == ["/guarded"] * 5


def test_guard_receives_request_route_and_shared_header_param() -> None:
    seen: dict[str, Any] = {}

    def record_positional(request: Any, route: Any) -> bool:
        seen["request"] = request
        seen["route"] = route
        return True

    def header_guard(x_tenant: FromHeader[int]) -> bool:
        seen["guard_tenant"] = x_tenant
        return True

    @get("/tenants", guards=(record_positional, header_guard))
    def tenants(x_tenant: FromHeader[int]) -> dict[str, int]:
        return {"tenant": x_tenant}

    spec = _spec_for(Vertebra(route_handlers=[tenants]), "/tenants")
    request = make_request(path="/tenants", headers={"x-tenant": "7"})
    results = _collect_with_executor(BatchDispatchPlan(sync_native=[(0, request, spec)]), use_loop=False)

    assert results[0].status == 200
    assert decode_json(results[0].body) == {"tenant": 7}
    assert seen["request"] is request
    assert isinstance(seen["route"], Route)
    assert seen["route"].path == "/tenants"
    assert seen["guard_tenant"] == 7


def test_guard_header_conflicting_with_handler_raises_at_startup() -> None:
    def header_guard(x_tenant: FromHeader[int]) -> bool:
        return x_tenant > 0

    @get("/conflict", guards=(header_guard,))
    def conflict(x_tenant: FromHeader[str]) -> dict[str, str]:
        return {"tenant": x_tenant}

    with pytest.raises(ParamConflictError):
        _spec_for(Vertebra(route_handlers=[conflict]), "/conflict")


def test_guard_requesting_handler_scoped_dependency_is_rejected_at_compile() -> None:
    def provide_svc() -> str:
        return "svc"

    def svc_guard(svc: Annotated[str, Dependency("svc")]) -> bool:
        return bool(svc)

    @get("/scoped", guards=(svc_guard,))
    def scoped() -> dict[str, bool]:
        return {"ok": True}

    with pytest.raises((DIScopeError, CaptiveDependencyError)):
        _spec_for(
            Vertebra(
                route_handlers=[scoped],
                dependencies={"svc": Provider(provide_svc, scope="handler", sync_to_thread=False)},
            ),
            "/scoped",
        )


@pytest.mark.parametrize(
    ("allow", "expected_status", "expected_events"),
    [
        pytest.param("yes", 200, ["open", "guard:tx", "handler:tx", "close"], id="allowed"),
        pytest.param("no", 403, ["open", "guard:tx", "close"], id="rejected"),
    ],
)
def test_guard_and_handler_share_request_scoped_generator(
    allow: str,
    expected_status: int,
    expected_events: list[str],
) -> None:
    events: list[str] = []

    def provide_tx() -> Iterator[str]:
        events.append("open")
        try:
            yield "tx"
        finally:
            events.append("close")

    def tx_guard(request: Any, tx: Annotated[str, Dependency("tx")]) -> bool:
        events.append(f"guard:{tx}")
        return bool(request.headers.get("x-allow") == "yes")

    @get("/tx", guards=(tx_guard,))
    def use_tx(tx: Annotated[str, Dependency("tx")]) -> dict[str, str]:
        events.append(f"handler:{tx}")
        return {"tx": tx}

    app = Vertebra(route_handlers=[use_tx], dependencies={"tx": Provider(provide_tx, scope="request")})
    spec = _spec_for(app, "/tx")
    request = make_request(path="/tx", headers={"x-allow": allow})
    results = _collect_with_executor(BatchDispatchPlan(sync_native=[(0, request, spec)]), use_loop=False)

    assert results[0].status == expected_status
    assert events == expected_events


def test_native_batch_keeps_flat_invoker_and_maps_bare_async_http_exception(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    @get("/missing")
    async def missing() -> dict[str, bool]:
        raise NotFoundException("gone")

    spec = _spec_for(Vertebra(route_handlers=[missing]), "/missing")
    flat = spec.invoker(make_request(path="/missing"))
    assert flat.__qualname__ == missing.__qualname__
    flat.close()

    driven: list[tuple[Any, ...]] = []

    def fake_drive_native_batch(items: Sequence[tuple[Any, ...]], *, loop_obj: Any = None) -> int:
        del loop_obj
        driven.extend(items)
        return len(items)

    monkeypatch.setattr(_dispatch, "drive_native_batch", fake_drive_native_batch)
    monkeypatch.setattr(_dispatch, "submit_batch_raw", lambda _batch: None)

    req = make_request(request_id=41, path="/missing")
    plan = BatchDispatchPlan(async_native=[(0, req, spec)])
    dispatch_batch(plan, [], None)
    assert len(driven) == 1
    req_id, coro, status_code, driven_req, *rest = driven[0]
    assert req_id == 41
    assert status_code == 200
    assert driven_req is req
    assert coro.__qualname__ == missing.__qualname__
    assert rest[0] == b"\x0ccontent-type\x10\x00application/json"
    coro.close()

    monkeypatch.undo()
    init_transport()
    captured: list[Response] = []
    real_handle = handle_exception_sync

    def spy_handle_exception_sync(*args: Any, **kwargs: Any) -> Any:
        resp = real_handle(*args, **kwargs)
        if isinstance(resp, Response):
            captured.append(resp)
        return resp

    monkeypatch.setattr(responses.coercion, "handle_exception_sync", spy_handle_exception_sync)
    real_plan = BatchDispatchPlan(async_native=[(0, make_request(request_id=41, path="/missing"), spec)])
    with caplog.at_level(logging.DEBUG):
        dispatch_batch(real_plan, [], None)

    assert len(captured) == 1
    result = captured[0]
    assert isinstance(result, Response)
    assert result.status == 404
    assert result.request_id == 41
    assert decode_json(result.body) == {"status_code": 404, "detail": "gone"}
    assert _header_map(result)["content-type"] == "application/json"
    assert _policy_records(caplog) == []


def test_static_async_route_skips_eager_error_stub_on_await_async_item(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Static single-verb routes cache error_method/error_path and avoid eager _AsyncErrorStub allocations."""

    @get("/static-ok")
    async def static_ok() -> dict[str, bool]:
        return {"ok": True}

    @get("/items/{item_id:int}")
    async def dynamic_item(item_id: int) -> dict[str, int]:
        return {"item_id": item_id}

    app = Vertebra(route_handlers=[static_ok, dynamic_item])
    static_spec = _spec_for(app, "/static-ok")
    dynamic_spec = _spec_for(app, "/items/{item_id:int}")
    assert static_spec.error_method == "GET"
    assert static_spec.error_path == "/static-ok"
    assert dynamic_spec.error_method is None
    assert dynamic_spec.error_path is None

    def fail_stub(*_args: Any, **_kwargs: Any) -> Any:
        msg = "_AsyncErrorStub must not be allocated eagerly for static routes"
        raise AssertionError(msg)

    monkeypatch.setattr(_dispatch, "AsyncErrorStub", fail_stub)
    plan = BatchDispatchPlan(async_native=[(0, make_request(request_id=71, path="/static-ok"), static_spec)])
    results = _collect_with_executor(plan)
    assert len(results) == 1
    assert results[0].status == 200
    assert decode_json(results[0].body) == {"ok": True}


class _CustomTag:
    """Custom value serialized through route or app type_encoders."""

    def __init__(self, value: str) -> None:
        self.value = value


@pytest.mark.parametrize("scope", ["app", "route"], ids=["app-encoders", "route-encoders"])
def test_async_route_with_type_encoders_bypasses_drive_native_batch(
    scope: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Async routes with custom type_encoders bypass drive_native_batch and serialize HTTPException extra payloads."""
    encoders: dict[Any, Callable[[Any], Any]] = {_CustomTag: lambda tag: f"tag:{tag.value}"}

    if scope == "route":

        @get("/encoded", type_encoders=encoders)
        async def encoded() -> dict[str, bool]:
            raise HTTPException(status_code=422, detail="bad tag", extra={"tag": _CustomTag("alpha")})

        app = Vertebra(route_handlers=[encoded])
    else:

        @get("/encoded")
        async def encoded() -> dict[str, bool]:
            raise HTTPException(status_code=422, detail="bad tag", extra={"tag": _CustomTag("alpha")})

        app = Vertebra(route_handlers=[encoded], type_encoders=encoders)

    spec = _spec_for(app, "/encoded")
    dispatch_ctx = ExceptionDispatchContext(type_encoders=encoders if scope == "app" else None)
    assert not dispatch_ctx.has_custom_pipeline
    if spec.exception_context is not None:
        assert not spec.exception_context.has_custom_pipeline

    def _forbidden_drive(*_args: Any, **_kwargs: Any) -> int:
        msg = "type_encoders routes must not use drive_native_batch"
        raise AssertionError(msg)

    monkeypatch.setattr(_dispatch, "drive_native_batch", _forbidden_drive)

    plan = BatchDispatchPlan(async_native=[(0, make_request(request_id=88, path="/encoded"), spec)])
    with pytest.raises(RuntimeError, match="EventLoopPool scheduler"):
        dispatch_batch(plan, [], None, exception_context=dispatch_ctx)

    submitted = dispatch_collect(plan, exception_context=dispatch_ctx)
    assert len(submitted) == 1
    assert submitted[0].status == 422
    assert submitted[0].request_id == 88
    assert decode_json(submitted[0].body) == {
        "status_code": 422,
        "detail": "bad tag",
        "extra": {"tag": "tag:alpha"},
    }


@pytest.mark.parametrize(
    ("plugins", "expected_content_type"),
    [
        pytest.param([], "application/json", id="default-context"),
        pytest.param(
            [ProblemDetailsPlugin(ProblemDetailsConfig(enable_for_all_http_exceptions=True))],
            "application/problem+json",
            id="problem-details",
        ),
    ],
)
def test_param_validation_error_returns_400_without_logging(
    plugins: list[Any],
    expected_content_type: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    @get("/items")
    def items(limit: Annotated[int, QueryParameter("limit", le=10)] = 5) -> dict[str, int]:
        return {"limit": limit}

    spec = _spec_for(Vertebra(route_handlers=[items], plugins=plugins), "/items")
    plan = BatchDispatchPlan(sync_native=[(0, make_request(path="/items", query="limit=99"), spec)])
    with caplog.at_level(logging.DEBUG):
        submitted = _collect_with_executor(plan)

    assert len(submitted) == 1
    assert submitted[0].status == 400
    assert _header_map(submitted[0])["content-type"].startswith(expected_content_type)
    assert decode_json(submitted[0].body)["status" if plugins else "status_code"] == 400
    assert _policy_records(caplog) == []


def _plan_async_native() -> tuple[BatchDispatchPlan, bool]:
    spec = _spec_for(Vertebra(route_handlers=[get("/boom")(_boom_async)]), "/boom")
    return BatchDispatchPlan(async_native=[(0, make_request(request_id=9, path="/boom"), spec)]), False


def _plan_sync_native() -> tuple[BatchDispatchPlan, bool]:
    spec = _spec_for(Vertebra(route_handlers=[get("/boom")(_boom_sync)]), "/boom")
    return BatchDispatchPlan(sync_native=[(0, make_request(request_id=9, path="/boom"), spec)]), False


def _plan_sync_native_batch_submit() -> tuple[BatchDispatchPlan, bool]:
    plan, _ = _plan_sync_native()
    return plan, True


def _plan_sync_thread() -> tuple[BatchDispatchPlan, bool]:
    spec = _spec_for(Vertebra(route_handlers=[get("/boom", sync_to_thread=True)(_boom_sync)]), "/boom")
    return BatchDispatchPlan(sync_thread=[(0, make_request(request_id=9, path="/boom"), spec)]), False


def _plan_async_pre_await() -> tuple[BatchDispatchPlan, bool]:
    spec = HandlerSpec(has_params=False, is_async=True, param_names=(), invoker=_raising_invoker)
    return BatchDispatchPlan(async_native=[(0, make_request(request_id=9, path="/boom"), spec)]), False


@pytest.mark.parametrize(
    "build_plan",
    [
        pytest.param(_plan_async_native, id="await-async-item"),
        pytest.param(_plan_sync_native, id="sync-native-custom-submit"),
        pytest.param(_plan_sync_native_batch_submit, id="sync-native-batch-submit"),
        pytest.param(_plan_sync_thread, id="sync-thread"),
        pytest.param(_plan_async_pre_await, id="async-native-pre-await"),
    ],
)
def test_unmapped_crash_submits_500_and_logs_once_with_request_context(
    build_plan: Callable[[], tuple[BatchDispatchPlan, bool]],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    plan, native_submit = build_plan()
    with caplog.at_level(logging.DEBUG):
        if native_submit:
            submitted: list[Any] = []
            monkeypatch.setattr(_dispatch, "submit_response", submitted.append)
            monkeypatch.setattr(_dispatch, "submit_batch_raw", lambda _batch: None)
            dispatch_batch(plan, [], None)
        else:
            submitted = _collect_with_executor(plan)

    assert len(submitted) == 1
    assert submitted[0].status == 500
    assert submitted[0].request_id == 9
    assert decode_json(bytes(submitted[0].body)) == {"status_code": 500, "detail": "Internal Server Error"}
    records = _policy_records(caplog)
    error_records = [r for r in records if r.levelno >= logging.ERROR]
    assert len(records) == 1
    assert len(error_records) == 1
    record = error_records[0]
    assert record.name == _EXCEPTION_LOGGER
    assert isinstance(record.exc_info, tuple)
    assert record.exc_info[0] is RuntimeError
    message = record.getMessage()
    assert "GET" in message
    assert "/boom" in message
    assert "request_id=9" in message


def _deny_guard() -> bool:
    return False


def _gone_sync() -> dict[str, bool]:
    raise NotFoundException("gone")


async def _gone_async() -> dict[str, bool]:
    raise NotFoundException("gone")


def _ok_sync() -> dict[str, bool]:
    return {"ok": True}


async def _ok_async() -> dict[str, bool]:
    return {"ok": True}


@pytest.mark.parametrize(
    ("handler", "guards", "bucket", "expected_status"),
    [
        pytest.param(_gone_sync, (), "sync_native", 404, id="sync-not-found"),
        pytest.param(_gone_async, (), "async_native", 404, id="async-not-found"),
        pytest.param(_ok_sync, (_deny_guard,), "sync_native", 403, id="sync-guard-rejection"),
        pytest.param(_ok_async, (_deny_guard,), "async_native", 403, id="async-guard-rejection"),
    ],
)
def test_client_errors_return_json_without_log_records(
    handler: Callable[..., Any],
    guards: tuple[Callable[..., Any], ...],
    bucket: str,
    expected_status: int,
    caplog: pytest.LogCaptureFixture,
) -> None:
    spec = _spec_for(Vertebra([Route(method="GET", path="/client", handler=handler, guards=guards)]), "/client")
    buckets: dict[str, Any] = {bucket: [(0, make_request(request_id=3, path="/client"), spec)]}
    plan = BatchDispatchPlan(**buckets)
    with caplog.at_level(logging.DEBUG):
        results = _collect_with_executor(plan)

    assert len(results) == 1
    assert results[0].status == expected_status
    assert results[0].request_id == 3
    assert decode_json(results[0].body)["status_code"] == expected_status
    assert _policy_records(caplog) == []


def test_sync_before_send_runs_inline_on_success_and_error_without_event_loop() -> None:
    async def unrelated_handler(_request: Any, _exc: Exception) -> Any:
        return {"handled": True}

    app = Vertebra(
        route_handlers=[get("/ok")(_ok_sync), get("/gone")(_gone_sync)],
        before_send=[_add_hook_header],
        exception_handlers={KeyError: unrelated_handler},
    )
    plan = BatchDispatchPlan(
        sync_native=[
            (0, make_request(request_id=1, path="/ok"), _spec_for(app, "/ok")),
            (1, make_request(request_id=2, path="/gone"), _spec_for(app, "/gone")),
        ]
    )
    submitted = _collect_with_executor(plan, use_loop=False)

    by_id = {r.request_id: r for r in submitted}
    assert by_id[1].status == 200
    assert decode_json(by_id[1].body) == {"ok": True}
    assert _header_map(by_id[1]) == {"content-type": "application/json", "x-hook": "1"}
    assert by_id[2].status == 404
    assert _header_map(by_id[2])["x-hook"] == "1"


def test_hook_free_route_keeps_raw_fast_path() -> None:
    spec = _spec_for(Vertebra(route_handlers=[get("/ok")(_ok_sync)]), "/ok")
    assert spec.exception_context is None
    with NativeSink() as sink:
        dispatch_batch(BatchDispatchPlan(sync_native=[(0, make_request(request_id=5, path="/ok"), spec)]), [], None)
        raw_calls = sink.raw_responses

    assert len(raw_calls) == 1
    assert raw_calls[0][:2] == (5, 200)
    assert decode_json(raw_calls[0][3]) == {"ok": True}


def _sync_not_found_handler(_request: Any, exc: Exception) -> Any:
    return Response(status=404, body=b'{"custom":"sync"}', headers=[("content-type", "application/json")])


async def _async_not_found_handler(_request: Any, exc: Exception) -> Any:
    return Response(status=404, body=b'{"custom":"async"}', headers=[("content-type", "application/json")])


def _problem_details_handlers() -> dict[Any, Any]:
    app = Vertebra(plugins=[ProblemDetailsPlugin(ProblemDetailsConfig(enable_for_all_http_exceptions=True))])
    return app.exception_handlers


@pytest.mark.parametrize(
    ("build_handlers", "expected_content_type", "expected_fragment"),
    [
        pytest.param(lambda: {404: _sync_not_found_handler}, "application/json", b'"sync"', id="sync-404-handler"),
        pytest.param(lambda: {404: _async_not_found_handler}, "application/json", b'"async"', id="async-404-handler"),
        pytest.param(_problem_details_handlers, "application/problem+json", b'"status":404', id="problem-details"),
    ],
)
def test_unmatched_requests_use_mapped_404_and_before_send(
    build_handlers: Callable[[], dict[Any, Any]],
    expected_content_type: str,
    expected_fragment: bytes,
    caplog: pytest.LogCaptureFixture,
) -> None:
    ctx = ExceptionDispatchContext(exception_handlers=build_handlers(), before_send=(_add_hook_header,))
    plan = BatchDispatchPlan(unmatched=[(0, make_request(request_id=77, path="/nowhere"))])
    with caplog.at_level(logging.DEBUG):
        results = _collect_with_executor(plan, exception_context=ctx)

    assert len(results) == 1
    assert results[0].status == 404
    assert results[0].request_id == 77
    headers = _header_map(results[0])
    assert headers["x-hook"] == "1"
    assert headers["content-type"].startswith(expected_content_type)
    assert expected_fragment in bytes(results[0].body).replace(b" ", b"")
    assert _policy_records(caplog) == []


def test_unmatched_requests_keep_plain_404_without_custom_pipeline() -> None:
    plan = BatchDispatchPlan(unmatched=[(0, make_request(request_id=78, path="/nowhere"))])
    results = _collect_with_executor(plan)

    assert len(results) == 1
    assert results[0].status == 404
    assert results[0].body == b"not found"


def test_debug_and_route_exception_handlers_receive_real_request(monkeypatch: pytest.MonkeyPatch) -> None:
    received: list[Any] = []

    def value_error_handler(request: Any, exc: Exception) -> Any:
        received.append(request)
        return Response(status=422, body=b'{"route":"override"}', headers=[("content-type", "application/json")])

    @get("/override", exception_handlers={ValueError: value_error_handler})
    async def override() -> dict[str, bool]:
        msg = "bad value"
        raise ValueError(msg)

    app = Vertebra(route_handlers=[override, get("/boom")(_boom_async)], debug=True)
    override_request = make_request(request_id=1, path="/override")
    crash_request = make_request(request_id=2, path="/boom", headers={"accept": "text/plain"})
    plan = BatchDispatchPlan(
        async_native=[
            (0, override_request, _spec_for(app, "/override")),
            (1, crash_request, _spec_for(app, "/boom")),
        ]
    )

    def _forbidden_drive(*_args: Any, **_kwargs: Any) -> int:
        msg = "custom pipeline routes must not use drive_native_batch"
        raise AssertionError(msg)

    submitted: list[Any] = []
    cond = threading.Condition()

    def on_submit(resp: Any) -> None:
        with cond:
            submitted.append(resp)
            cond.notify_all()

    monkeypatch.setattr(_dispatch, "drive_native_batch", _forbidden_drive)
    monkeypatch.setattr(_dispatch, "submit_response", on_submit)
    monkeypatch.setattr(_dispatch, "submit_response_raw", lambda *_args: None)
    monkeypatch.setattr(_dispatch, "submit_batch_raw", lambda _batch: None)

    pool = EventLoopPool(size=1)
    try:
        dispatch_batch(plan, [], pool)
        with cond:
            assert cond.wait_for(lambda: len(submitted) >= 2, timeout=2.0)
    finally:
        pool.stop()

    by_id = {r.request_id: r for r in submitted}
    assert received == [override_request]
    assert by_id[1].status == 422
    assert decode_json(by_id[1].body) == {"route": "override"}
    assert by_id[2].status == 500
    assert _header_map(by_id[2])["content-type"].startswith("text/plain")
    assert b"RuntimeError: boom" in by_id[2].body


def _provide_alice_context() -> SecurityContext:
    return SecurityContext(principal=Principal(subject="alice"))


def _context_guard(ctx: SecurityContext) -> bool:
    return ctx.principal is not None and ctx.principal.subject == "alice"


def _principal_guard(principal: Principal) -> bool:
    return principal.subject == "alice"


def _provide_tx() -> Iterator[str]:
    yield "tx"


def _ok_sync_with_tx(tx: Annotated[str, Dependency("tx")]) -> dict[str, str]:
    return {"tx": tx}


@pytest.mark.parametrize(
    ("handler", "dependencies"),
    [
        pytest.param(_ok_sync, None, id="sync-without-di"),
        pytest.param(_ok_sync_with_tx, {"tx": Provider(_provide_tx, scope="request")}, id="sync-request-generator"),
        pytest.param(_ok_async, None, id="async-without-di"),
    ],
)
@pytest.mark.parametrize("guard", [_context_guard, _principal_guard], ids=["security-context", "principal"])
def test_callable_guard_resolves_security_context_provider_on_every_handler_shape(
    handler: Callable[..., Any],
    dependencies: dict[DependencyKey, Provider] | None,
    guard: Callable[..., bool],
) -> None:
    app = Vertebra(
        route_handlers=[
            Route(method="GET", path="/secure", handler=handler, guards=(guard,), dependencies=dependencies or {})
        ],
        plugins=[SecurityPlugin(security_context_provider=_provide_alice_context)],
    )
    spec = _spec_for(app, "/secure")
    bucket = "async_native" if spec.is_async else "sync_native"
    buckets: dict[str, Any] = {bucket: [(0, make_request(request_id=4, path="/secure"), spec)]}

    results = _collect_with_executor(BatchDispatchPlan(**buckets))

    assert len(results) == 1
    assert results[0].status == 200


@pytest.mark.parametrize("scope", ["request", "handler"])
@pytest.mark.parametrize("is_async", [False, True], ids=["sync-handler", "async-handler"])
def test_generator_provider_swallowing_handler_error_runs_guard_and_handler_once(
    scope: str,
    is_async: bool,
    caplog: pytest.LogCaptureFixture,
) -> None:
    events: list[str] = []

    def counting_guard(request: Any) -> bool:
        events.append("guard")
        return True

    def swallowing_tx() -> Iterator[str]:
        try:
            yield "tx"
        except ValueError:
            events.append("swallowed")

    def fail_sync(tx: Annotated[str, Dependency("tx")]) -> dict[str, str]:
        events.append("handler")
        msg = "handler failed"
        raise ValueError(msg)

    async def fail_async(tx: Annotated[str, Dependency("tx")]) -> dict[str, str]:
        events.append("handler")
        msg = "handler failed"
        raise ValueError(msg)

    app = Vertebra(
        route_handlers=[get("/swallow", guards=(counting_guard,))(fail_async if is_async else fail_sync)],
        dependencies={"tx": Provider(swallowing_tx, scope=scope)},
    )
    spec = _spec_for(app, "/swallow")
    bucket = "async_native" if spec.is_async else "sync_native"
    buckets: dict[str, Any] = {bucket: [(0, make_request(request_id=5, path="/swallow"), spec)]}

    with caplog.at_level(logging.DEBUG):
        results = _collect_with_executor(BatchDispatchPlan(**buckets))

    assert events == ["guard", "handler", "swallowed"]
    assert len(results) == 1
    assert results[0].status == 500
    records = _policy_records(caplog)
    assert len(records) == 1
    assert isinstance(records[0].exc_info, tuple)
    assert records[0].exc_info[0] is ValueError


def test_sync_guard_returning_awaitable_fails_closed_without_running_handler(
    caplog: pytest.LogCaptureFixture,
) -> None:
    calls: list[str] = []

    async def deny(request: Any) -> bool:
        return False

    def plain_wrapper(request: Any) -> Any:
        return deny(request)

    @get("/wrapped", guards=(plain_wrapper,))
    def wrapped() -> dict[str, bool]:
        calls.append("handler")
        return {"ok": True}

    spec = _spec_for(Vertebra(route_handlers=[wrapped]), "/wrapped")
    plan = BatchDispatchPlan(sync_native=[(0, make_request(request_id=6, path="/wrapped"), spec)])

    with warnings.catch_warnings(record=True) as caught_warnings, caplog.at_level(logging.DEBUG):
        warnings.simplefilter("always")
        results = _collect_with_executor(plan)

    assert calls == []
    assert len(results) == 1
    assert results[0].status == 500
    assert not any(issubclass(w.category, RuntimeWarning) for w in caught_warnings)
    records = _policy_records(caplog)
    assert len(records) == 1
    assert isinstance(records[0].exc_info, tuple)
    assert records[0].exc_info[0] is TypeError


def _fragment_sync() -> HTMXResponse:
    return HTMXResponse(html="<p>saved</p>", status_code=201, reswap="outerHTML")


async def _fragment_async() -> HTMXResponse:
    return _fragment_sync()


def _page_sync() -> InertiaResponse:
    return inertia("Pages/Dashboard", {"count": 3})


async def _page_async() -> InertiaResponse:
    return _page_sync()


def _dispatch_plan(plan: BatchDispatchPlan, mode: str, monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    """Dispatch a plan through a caller submit callback or through the native batch submit."""
    if mode == "custom-submit":
        return _collect_with_executor(plan)
    submitted: list[Any] = []
    monkeypatch.setattr(_dispatch, "submit_response", submitted.append)
    dispatch_batch(plan, [], None)
    return submitted


@pytest.mark.parametrize(
    ("route", "expected_status", "expected_body_fragment"),
    [
        pytest.param("/fragment", 201, b"<p>saved</p>", id="htmx-fragment"),
        pytest.param("/page", 200, b"Pages/Dashboard", id="inertia-page"),
    ],
)
@pytest.mark.parametrize(
    ("build_plan", "mode", "route_suffix"),
    [
        pytest.param(
            lambda entries: BatchDispatchPlan(sync_native=entries), "custom-submit", "", id="sync-custom-submit"
        ),
        pytest.param(
            lambda entries: BatchDispatchPlan(sync_native=entries),
            "native-batch-submit",
            "",
            id="sync-native-batch-submit",
        ),
        pytest.param(lambda entries: BatchDispatchPlan(sync_thread=entries), "custom-submit", "", id="sync-thread"),
        pytest.param(
            lambda entries: BatchDispatchPlan(async_native=entries), "custom-submit", "-async", id="async-scheduled"
        ),
    ],
)
def test_before_send_runs_for_buffered_frontend_responses_on_every_dispatch_path(
    build_plan: Callable[[list[tuple[int, Any, HandlerSpec]]], BatchDispatchPlan],
    mode: str,
    route_suffix: str,
    route: str,
    expected_status: int,
    expected_body_fragment: bytes,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A before_send hook receives an HTMX fragment or Inertia page response and its added header is sent."""
    app = Vertebra(
        plugins=[InertiaPlugin(InertiaConfig(version="v1"))],
        route_handlers=[
            get("/fragment")(_fragment_sync),
            get("/fragment-async")(_fragment_async),
            get("/page")(_page_sync),
            get("/page-async")(_page_async),
        ],
        before_send=[_add_hook_header],
    )
    path = f"{route}{route_suffix}"
    plan = build_plan([(0, make_request(request_id=9, path=path), _spec_for(app, path))])

    results = _dispatch_plan(plan, mode, monkeypatch)

    assert len(results) == 1
    assert results[0].status == expected_status
    assert results[0].request_id == 9
    headers = _header_map(results[0])
    assert headers["content-type"] == "text/html; charset=utf-8"
    assert headers["x-hook"] == "1"
    assert expected_body_fragment in bytes(results[0].body)


@pytest.mark.parametrize("mode", ["sync-fast", "sync-scoped", "async"])
def test_guard_rejects_before_handler_body_or_param_validation(mode: str) -> None:
    """Unauthorized requests return 403 without parsing malformed handler bodies or returning 400."""
    events: list[str] = []

    def auth_guard(x_role: FromHeader[str]) -> bool:
        events.append(f"guard:{x_role}")
        return x_role == "admin"

    def provide_tx() -> Iterator[str]:
        events.append("open-tx")
        try:
            yield "tx"
        finally:
            events.append("close-tx")

    if mode == "sync-fast":

        @post("/items", guards=(auth_guard,))
        def handler(payload: JSONBody[dict[str, int]]) -> dict[str, Any]:
            events.append("handler")
            return payload

        app = Vertebra(route_handlers=[handler])
    elif mode == "sync-scoped":

        @post("/items", guards=(auth_guard,))
        def handler(payload: JSONBody[dict[str, int]], tx: Annotated[str, Dependency("tx")]) -> dict[str, Any]:
            events.append("handler")
            return {"tx": tx, **payload}

        app = Vertebra(route_handlers=[handler], dependencies={"tx": Provider(provide_tx, scope="request")})
    else:

        @post("/items", guards=(auth_guard,))
        async def handler(payload: JSONBody[dict[str, int]]) -> dict[str, Any]:
            events.append("handler")
            return payload

        app = Vertebra(route_handlers=[handler])

    spec = _spec_for(app, "/items")

    denied_req = make_request(
        request_id=1,
        method="POST",
        path="/items",
        headers={"x-role": "guest"},
        body=b"{not-valid-json",
    )
    denied_responses = _collect_with_executor(_single_plan(denied_req, spec))
    assert denied_responses[0].status == 403
    assert "handler" not in events

    events.clear()
    allowed_req = make_request(
        request_id=2,
        method="POST",
        path="/items",
        headers={"x-role": "admin"},
        body=b"{not-valid-json",
    )
    allowed_responses = _collect_with_executor(_single_plan(allowed_req, spec))
    assert allowed_responses[0].status == 400
    assert events[0] == "guard:admin"
    assert "handler" not in events


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
def test_di_context_direct_injection_in_guards_and_handlers(is_async: bool) -> None:
    """Guards and route handlers can inject DIContext directly by type annotation."""
    seen: list[str] = []

    def ctx_guard(di: DIContext) -> bool:
        seen.append(f"guard:{di.scope}")
        return di.scope == "request"

    if is_async:

        @get("/ctx", guards=(ctx_guard,))
        async def handler(di: DIContext) -> dict[str, str]:
            seen.append(f"handler:{di.scope}")
            return {"scope": di.scope}
    else:

        @get("/ctx", guards=(ctx_guard,))
        def handler(di: DIContext) -> dict[str, str]:
            seen.append(f"handler:{di.scope}")
            return {"scope": di.scope}

    spec = _spec_for(Vertebra(route_handlers=[handler]), "/ctx")
    results = _collect_with_executor(_single_plan(make_request(request_id=10, path="/ctx"), spec))
    assert results[0].status == 200
    assert decode_json(results[0].body) == {"scope": "handler"}
    assert seen == ["guard:request", "handler:handler"]


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
def test_handler_security_context_parameter_uses_guard_plan_and_fails_closed(is_async: bool) -> None:
    """Handlers declaring SecurityContext receive it from the DI security plan and guards fail closed when missing."""
    if is_async:

        @get("/whoami", guards=(_context_guard,))
        async def whoami(ctx: SecurityContext) -> dict[str, str | None]:
            return {"subject": ctx.principal.subject if ctx.principal else None}
    else:

        @get("/whoami", guards=(_context_guard,))
        def whoami(ctx: SecurityContext) -> dict[str, str | None]:
            return {"subject": ctx.principal.subject if ctx.principal else None}

    authed_app = Vertebra(
        route_handlers=[whoami],
        plugins=[SecurityPlugin(security_context_provider=_provide_alice_context)],
    )
    authed_spec = _spec_for(authed_app, "/whoami")
    authed_responses = _collect_with_executor(_single_plan(make_request(request_id=11, path="/whoami"), authed_spec))
    assert authed_responses[0].status == 200
    assert decode_json(authed_responses[0].body) == {"subject": "alice"}

    unauth_app = Vertebra(route_handlers=[whoami])
    unauth_spec = _spec_for(unauth_app, "/whoami")
    unauth_responses = _collect_with_executor(_single_plan(make_request(request_id=12, path="/whoami"), unauth_spec))
    assert unauth_responses[0].status == 403


def test_layer_parameters_reject_untyped_orphan_and_allow_absent_optional() -> None:
    """Compile rejects untyped orphan layer params, validates required orphans on 0-arg handlers, skips absent optional."""

    @get("/untyped")
    def untyped() -> dict[str, bool]:
        return {"ok": True}

    with pytest.raises(ParamConflictError):
        _spec_for(Vertebra(route_handlers=[untyped], parameters=[HeaderParameter("X-Missing-Type")]), "/untyped")

    @get("/layered")
    def layered() -> dict[str, bool]:
        return {"ok": True}

    app = Vertebra(
        route_handlers=[layered],
        parameters=[
            HeaderParameter("X-Required", annotation=str),
            QueryParameter("optional_flag", annotation=str, required=False),
        ],
    )
    spec = _spec_for(app, "/layered")
    missing_resp = _collect_with_executor(
        BatchDispatchPlan(sync_native=[(0, make_request(request_id=1, path="/layered"), spec)])
    )
    assert missing_resp[0].status == 400

    ok_req = make_request(request_id=2, path="/layered", headers={"x-required": "yes"})
    ok_resp = _collect_with_executor(BatchDispatchPlan(sync_native=[(0, ok_req, spec)]))
    assert ok_resp[0].status == 200


@pytest.mark.parametrize("threaded", [False, True])
@pytest.mark.parametrize("background", [False, True])
def test_sync_route_preserves_type_encoders(threaded: bool, background: bool) -> None:
    @get("/encoded", sync_to_thread=threaded, type_encoders={_CustomTag: lambda tag: tag.value})
    def encoded() -> Any:
        payload = {"custom": _CustomTag("ok")}
        return BackgroundResponse(content=payload, background=()) if background else payload

    spec = _spec_for(Vertebra(route_handlers=[encoded]), "/encoded")
    plan = BatchDispatchPlan()
    group = plan.sync_thread if threaded else plan.sync_native
    group.append((0, make_request(request_id=17, path="/encoded"), spec))
    (response,) = _collect_with_executor(plan, use_loop=False)
    assert response.status == 200
    assert decode_json(response.body) == {"custom": "ok"}


class _GuardCustomError(Exception):
    """Domain-specific exception raised by custom route guards."""

    def __init__(self, reason: str) -> None:
        self.reason = reason
        super().__init__(reason)


@pytest.mark.parametrize("mode", ["sync-fast", "sync-scoped", "async-scoped"])
@pytest.mark.parametrize(
    ("exc_kind", "expected_status", "expected_code"),
    [
        pytest.param("permission-denied", 403, "acl_denied", id="permission-denied"),
        pytest.param("not-authorized", 401, "token_expired", id="not-authorized"),
        pytest.param("too-many-requests", 429, "burst_limit", id="too-many-requests"),
        pytest.param("custom", 418, "custom_policy", id="custom-guard-error"),
    ],
)
def test_guard_exceptions_route_through_exception_handlers_and_before_send(
    mode: str,
    exc_kind: str,
    expected_status: int,
    expected_code: str,
) -> None:
    """Guard exceptions preserve metadata and route through exception_handlers and before_send."""

    def _raise_for_kind(kind: str) -> None:
        if kind == "permission-denied":
            raise PermissionDeniedError("denied", headers={"x-guard-hdr": "perm"}, extra={"code": "acl_denied"})
        if kind == "not-authorized":
            raise NotAuthorizedException(
                "unauth",
                headers={"www-authenticate": "Bearer"},
                extra={"code": "token_expired"},
            )
        if kind == "too-many-requests":
            raise TooManyRequestsException(
                "limited",
                headers={"retry-after": "15"},
                extra={"code": "burst_limit"},
            )
        raise _GuardCustomError("custom_policy")

    def guard_fn(kind: Annotated[str, QueryParameter("kind")]) -> bool:
        _raise_for_kind(kind)
        return True

    def provide_tx() -> Iterator[str]:
        yield "tx"

    def handle_http(request: Any, exc: HTTPException) -> Response:
        hdrs = list((exc.headers or {}).items())
        hdrs.append(("content-type", "application/json"))
        return Response(
            status=exc.status_code,
            body=encode_json_bytes({"detail": exc.detail, "extra": exc.extra, "ctx": _GUARD_CONTEXT_VAR.get()}),
            headers=hdrs,
            request_id=request.request_id,
        )

    def handle_custom(request: Any, exc: _GuardCustomError) -> Response:
        return Response(
            status=418,
            body=encode_json_bytes(
                {"detail": exc.reason, "extra": {"code": exc.reason}, "ctx": _GUARD_CONTEXT_VAR.get()}
            ),
            headers=[("content-type", "application/json")],
            request_id=request.request_id,
        )

    def hook(response: Response, _request: Any) -> Response:
        hdrs = [*_header_map(response).items(), ("x-hook", "1"), ("x-hook-ctx", _GUARD_CONTEXT_VAR.get())]
        return Response(status=response.status, body=response.body, headers=hdrs, request_id=response.request_id)

    handlers: dict[int | type[Exception], Any] = {
        PermissionDeniedError: handle_http,
        NotAuthorizedException: handle_http,
        TooManyRequestsException: handle_http,
        _GuardCustomError: handle_custom,
    }

    if mode == "sync-fast":

        @get("/guard-exc", guards=(guard_fn,), exception_handlers=handlers)
        def endpoint() -> dict[str, bool]:
            return {"ok": True}

        app = Vertebra(route_handlers=[endpoint], before_send=[hook])
    elif mode == "sync-scoped":

        @get("/guard-exc", guards=(guard_fn,), exception_handlers=handlers)
        def endpoint(tx: Annotated[str, Dependency("tx")]) -> dict[str, str]:
            return {"tx": tx}

        app = Vertebra(
            route_handlers=[endpoint],
            dependencies={"tx": Provider(provide_tx, scope="request")},
            before_send=[hook],
        )
    else:

        @get("/guard-exc", guards=(guard_fn,), exception_handlers=handlers)
        async def endpoint(tx: Annotated[str, Dependency("tx")]) -> dict[str, str]:
            return {"tx": tx}

        app = Vertebra(
            route_handlers=[endpoint],
            dependencies={"tx": Provider(provide_tx, scope="request")},
            before_send=[hook],
        )

    spec = _spec_for(app, "/guard-exc")
    token = _GUARD_CONTEXT_VAR.set(f"req-{mode}-{exc_kind}")
    try:
        (resp,) = _collect_with_executor(
            _single_plan(make_request(request_id=21, path="/guard-exc", query=f"kind={exc_kind}"), spec)
        )
    finally:
        _GUARD_CONTEXT_VAR.reset(token)

    assert resp.status == expected_status
    headers = _header_map(resp)
    assert headers["x-hook"] == "1"
    assert headers["x-hook-ctx"] == f"req-{mode}-{exc_kind}"
    body = decode_json(resp.body)
    assert body["extra"] == {"code": expected_code}
    assert body["ctx"] == f"req-{mode}-{exc_kind}"
    if exc_kind == "permission-denied":
        assert headers["x-guard-hdr"] == "perm"
    elif exc_kind == "not-authorized":
        assert headers["www-authenticate"] == "Bearer"
    elif exc_kind == "too-many-requests":
        assert headers["retry-after"] == "15"


@pytest.mark.parametrize("mode", ["sync-fast", "sync-scoped", "async-scoped"])
@pytest.mark.parametrize("di_failure", ["provider-error", "missing-param"], ids=["provider-error", "missing-param"])
def test_guard_di_parameter_errors_preserve_contextvars_and_exception_policy(
    mode: str,
    di_failure: str,
) -> None:
    """DI-injected guard errors propagate through route/app exception handlers with contextvars intact."""

    def provide_auth_token(x_token: FromHeader[str]) -> str:
        if x_token == "bad-token":
            raise TooManyRequestsException("provider rate limited", headers={"retry-after": "20"})
        return x_token

    def provide_app_gate() -> str:
        raise TooManyRequestsException("provider rate limited", headers={"retry-after": "20"})

    def di_guard(gate: Annotated[str, Dependency("gate")]) -> bool:
        return bool(gate)

    def provide_tx() -> Iterator[str]:
        yield "tx"

    observed: list[tuple[str, str]] = []

    def handle_429(request: Any, exc: TooManyRequestsException) -> Response:
        observed.append(("429", _GUARD_CONTEXT_VAR.get()))
        return Response(
            status=429,
            body=encode_json_bytes({"detail": exc.detail, "ctx": _GUARD_CONTEXT_VAR.get()}),
            headers=[*list((exc.headers or {}).items()), ("content-type", "application/json")],
            request_id=request.request_id,
        )

    def handle_validation(request: Any, exc: HTTPException) -> Response:
        observed.append(("400", _GUARD_CONTEXT_VAR.get()))
        return Response(
            status=exc.status_code,
            body=encode_json_bytes({"detail": exc.detail, "ctx": _GUARD_CONTEXT_VAR.get()}),
            headers=[("content-type", "application/json")],
            request_id=request.request_id,
        )

    def hook(response: Response, _request: Any) -> Response:
        hdrs = [*_header_map(response).items(), ("x-hook-ctx", _GUARD_CONTEXT_VAR.get())]
        return Response(status=response.status, body=response.body, headers=hdrs, request_id=response.request_id)

    handlers: dict[int | type[Exception], Any] = {
        TooManyRequestsException: handle_429,
        400: handle_validation,
    }
    if mode == "sync-fast":
        if di_failure == "missing-param":

            def param_guard(x_token: FromHeader[str]) -> bool:
                return x_token == "ok"

            @get("/guard-di", guards=(param_guard,), exception_handlers=handlers)
            def endpoint() -> dict[str, bool]:
                return {"ok": True}

            deps: dict[DependencyKey, Provider] = {}
        else:

            @get("/guard-di", guards=(di_guard,), exception_handlers=handlers)
            def endpoint() -> dict[str, bool]:
                return {"ok": True}

            deps = {"gate": Provider(provide_app_gate, scope="app", sync_to_thread=False)}
    elif mode == "sync-scoped":

        @get("/guard-di", guards=(di_guard,), exception_handlers=handlers)
        def endpoint(tx: Annotated[str, Dependency("tx")]) -> dict[str, str]:
            return {"tx": tx}

        deps = {
            "gate": Provider(provide_auth_token, scope="request", sync_to_thread=False),
            "tx": Provider(provide_tx, scope="request"),
        }
    else:

        @get("/guard-di", guards=(di_guard,), exception_handlers=handlers)
        async def endpoint(tx: Annotated[str, Dependency("tx")]) -> dict[str, str]:
            return {"tx": tx}

        deps = {
            "gate": Provider(provide_auth_token, scope="request", sync_to_thread=False),
            "tx": Provider(provide_tx, scope="request"),
        }

    app = Vertebra(route_handlers=[endpoint], dependencies=deps, before_send=[hook])
    spec = _spec_for(app, "/guard-di")
    req_headers = {"x-token": "bad-token"} if di_failure == "provider-error" else None
    req = make_request(request_id=31, path="/guard-di", headers=req_headers)
    token = _GUARD_CONTEXT_VAR.set(f"ctx-{mode}-{di_failure}")
    try:
        (resp,) = _collect_with_executor(_single_plan(req, spec))
    finally:
        _GUARD_CONTEXT_VAR.reset(token)

    expected_status = 429 if di_failure == "provider-error" else 400
    assert resp.status == expected_status
    assert _header_map(resp)["x-hook-ctx"] == f"ctx-{mode}-{di_failure}"
    assert decode_json(resp.body)["ctx"] == f"ctx-{mode}-{di_failure}"
    assert observed == [(str(expected_status), f"ctx-{mode}-{di_failure}")]


@pytest.mark.parametrize("is_async_task", [False, True], ids=["sync-bg-task", "async-bg-task"])
def test_background_tasks_preserve_and_isolate_contextvars_across_requests(is_async_task: bool) -> None:
    """ContextVars visible to a request propagate into BackgroundResponse tasks without leaking across requests."""
    seen: list[tuple[str, str]] = []

    @get("/bg-sync")
    def bg_sync(request: Request) -> BackgroundResponse:
        req_tag = request.headers.get("x-req-tag")
        if req_tag is not None:
            _BG_CONTEXT_VAR.set(req_tag)

        def sync_bg() -> None:
            seen.append(("sync", _BG_CONTEXT_VAR.get()))
            _BG_CONTEXT_VAR.set("leaked-sync")

        async def async_bg() -> None:
            await asyncio.sleep(0)
            seen.append(("async", _BG_CONTEXT_VAR.get()))
            _BG_CONTEXT_VAR.set("leaked-async")

        return BackgroundResponse(
            content={"tag": _BG_CONTEXT_VAR.get()},
            background=async_bg if is_async_task else sync_bg,
        )

    app = Vertebra(route_handlers=[bg_sync])
    with SyncTestClient(app) as client:
        first_token = _BG_CONTEXT_VAR.set("outer-clean")
        try:
            r1 = client.get("/bg-sync", headers={"x-req-tag": "req-1"})
            assert _BG_CONTEXT_VAR.get() == "req-1"
        finally:
            _BG_CONTEXT_VAR.reset(first_token)
        assert _BG_CONTEXT_VAR.get() == "unset"
        r2 = client.get("/bg-sync")
        assert _BG_CONTEXT_VAR.get() == "unset"

    assert r1.status_code == 200
    assert r2.status_code == 200
    expected_kind = "async" if is_async_task else "sync"
    assert seen == [(expected_kind, "req-1"), (expected_kind, "unset")]


@pytest.mark.parametrize("dispatch_mode", ["sync-helper", "async-helper", "pool-schedule", "inline-coro"])
def test_background_schedulers_capture_and_isolate_contextvars(dispatch_mode: str) -> None:
    """Low-level background schedulers copy contextvars at schedule time and isolate task mutations."""
    seen: list[str] = []

    def sync_task() -> None:
        seen.append(_BG_CONTEXT_VAR.get())
        _BG_CONTEXT_VAR.set("mutated-sync")

    async def async_task() -> None:
        await asyncio.sleep(0)
        seen.append(_BG_CONTEXT_VAR.get())
        _BG_CONTEXT_VAR.set("mutated-async")

    token = _BG_CONTEXT_VAR.set("captured-value")
    try:
        if dispatch_mode == "sync-helper":
            run_background_tasks_sync([sync_task, sync_task])
        elif dispatch_mode == "async-helper":
            asyncio.run(run_background_tasks_async([async_task, sync_task]))
        elif dispatch_mode == "pool-schedule":
            done = threading.Event()

            async def _signal_task() -> None:
                await async_task()
                done.set()

            pool = EventLoopPool(size=1)
            try:
                schedule_coros(pool, [_signal_task()])
                assert done.wait(timeout=2.0)
            finally:
                pool.stop()
        else:
            run_or_schedule_coro(async_task())
        assert _BG_CONTEXT_VAR.get() == "captured-value"
    finally:
        _BG_CONTEXT_VAR.reset(token)

    expected = (
        ["captured-value", "captured-value"] if dispatch_mode in ("sync-helper", "async-helper") else ["captured-value"]
    )
    assert seen == expected


def test_handler_spec_invoker_no_params() -> None:
    def h() -> str:
        return "ok"

    spec = compile_handler_spec(h)
    assert spec.invoker(make_request()) == "ok"


@pytest.mark.parametrize(
    "bad_handler",
    [
        pytest.param(lambda body: body, id="unannotated_body"),
        pytest.param(lambda req: req, id="unannotated_req"),
    ],
)
def test_compile_handler_spec_rejects_unannotated_and_any(bad_handler: Callable[..., Any]) -> None:
    with pytest.raises(DIRegistrationError):
        compile_handler_spec(bad_handler)

    def bare_any(ctx: Any) -> None:
        pass

    with pytest.raises(DIRegistrationError):
        compile_handler_spec(bare_any)


def test_compile_handler_spec_identifies_params_and_async() -> None:
    def sync_no_args() -> None:
        pass

    def sync_with_args(request: Request) -> None:
        pass

    async def async_no_args() -> None:
        pass

    async def async_with_args(request: Request, body: RequestBody[bytes]) -> None:
        pass

    assert (compile_handler_spec(sync_no_args).has_params, compile_handler_spec(sync_no_args).is_async) == (
        False,
        False,
    )
    assert (compile_handler_spec(sync_with_args).has_params, compile_handler_spec(sync_with_args).is_async) == (
        True,
        False,
    )
    assert (compile_handler_spec(async_no_args).has_params, compile_handler_spec(async_no_args).is_async) == (
        False,
        True,
    )
    assert (compile_handler_spec(async_with_args).has_params, compile_handler_spec(async_with_args).is_async) == (
        True,
        True,
    )


class _OrderInput(msgspec.Struct, frozen=True, gc=False):
    """Typed request payload for native dispatch tests."""

    sku: str
    qty: int


class _OrderOutput(msgspec.Struct, frozen=True, gc=False):
    """Typed response payload for native dispatch tests."""

    order_id: int
    sku: str
    qty: int
    tenant: str
    source: str


class _TenantService:
    """Service resolved via hierarchical DI."""

    def __init__(self, prefix: str = "acme") -> None:
        self.prefix = prefix

    def format_tenant(self, raw_tenant: str) -> str:
        return f"{self.prefix}:{raw_tenant}"


def test_shared_root_handler_uses_each_apps_dependencies() -> None:
    """Compile all apps after registration so cross-app mutation affects observable dispatch."""

    @get("/")
    def home(service: Annotated[str, Dependency("service")] = "default") -> dict[str, str]:
        return {"service": service}

    apps = (
        Vertebra(route_handlers=[home], dependencies={"service": Provider.value("one", key="service")}),
        Vertebra(route_handlers=[home], dependencies={"service": Provider.value("two", key="service")}),
        Vertebra(route_handlers=[home]),
    )
    batch = [make_request(handler_id=handler_id("GET", "/"), path="/")]
    for app, expected in zip(apps, ("one", "two", "default"), strict=True):
        compiled = compile_handler_table(app._handlers)
        replies = dispatch_collect(partition_batch(batch, compiled, []))
        assert replies[0].status == 200
        assert decode_json(replies[0].body) == {"service": expected}


def test_route_dependency_does_not_mutate_root_app_registry() -> None:
    """A route-local DI provider does not leak into the root app DIRegistry and defaults fall back safely."""

    @get("/", dependencies={_TenantService: Provider.value(_TenantService())})
    def home(service: TypeDependency[_TenantService]) -> dict[str, str]:
        return {"prefix": service.prefix}

    @get("/other")
    def other(service: TypeDependency[_TenantService | None] = None) -> dict[str, str | None]:
        return {"prefix": service.prefix if service else None}

    @get("/missing")
    def missing(service: TypeDependency[_TenantService]) -> dict[str, str]:
        return {"prefix": service.prefix}

    app = Vertebra(route_handlers=[home, other])
    compiled = compile_handler_table(app._handlers)
    batch = [make_request(handler_id=handler_id("GET", path), path=path) for path in ("/", "/other")]
    replies = dispatch_collect(partition_batch(batch, compiled, []))
    assert [decode_json(reply.body) for reply in replies] == [{"prefix": "acme"}, {"prefix": None}]
    assert _TenantService not in app.dependency_registry.providers

    app_missing = Vertebra(route_handlers=[missing])
    with pytest.raises(MissingProviderError):
        compile_handler_table(app_missing._handlers)


def test_router_and_controller_bindings_preserve_guard_order_and_dispatch() -> None:
    """Ensure nested guards short-circuit and the effective controller callable keeps its signature."""
    guard_calls: list[str] = []

    def record_guard(layer: str) -> Callable[[Request], bool]:
        def guard(request: Request) -> bool:
            guard_calls.append(layer)
            return request.headers.get("x-deny") != layer

        return guard

    @get("/{item_id:int}", status_code=202)
    def item(item_id: int, service: Annotated[str, Dependency("service")]) -> dict[str, str | int]:
        return {"id": item_id, "service": service}

    class ItemController(Controller):
        path = "/items"
        guards = (record_guard("controller"),)

        def __init__(self, service: TypeDependency[_TenantService]) -> None:
            self.service = service

        @get("/{item_id:int}", guards=(record_guard("route"),))
        def details(self, item_id: int) -> dict[str, str | int]:
            guard_calls.append("handler")
            return {"id": item_id, "service": self.service.prefix}

    app = Vertebra(
        guards=(record_guard("app"),),
        route_handlers=[
            Router(
                "/outer",
                guards=(record_guard("outer"),),
                dependencies={_TenantService: Provider.value(_TenantService("outer"))},
                route_handlers=[
                    Router("/inner", guards=(record_guard("inner"),), route_handlers=[ItemController]),
                ],
            ),
            Router(
                "/first",
                dependencies={"service": Provider.value("first", key="service", scope="request")},
                route_handlers=[item],
            ),
            Router(
                "/second",
                dependencies={"service": Provider.value("second", key="service", scope="request")},
                route_handlers=[item],
            ),
        ],
    )
    compiled = compile_handler_table(app._handlers)
    template = "/outer/inner/items/{item_id:int}"
    request = make_request(handler_id=handler_id("GET", template), path="/outer/inner/items/42")
    replies = dispatch_collect(partition_batch([request], compiled, []))
    assert decode_json(replies[0].body) == {"id": 42, "service": "outer"}
    assert guard_calls == ["app", "outer", "inner", "controller", "route", "handler"]

    guard_calls.clear()
    denied_request = make_request(
        handler_id=handler_id("GET", template),
        path="/outer/inner/items/42",
        headers={"x-deny": "inner"},
    )
    replies = dispatch_collect(partition_batch([denied_request], compiled, []))
    assert replies[0].status == 403
    assert guard_calls == ["app", "outer", "inner"]

    batch = [
        make_request(handler_id=handler_id("GET", f"/{prefix}/{{item_id:int}}"), path=f"/{prefix}/7")
        for prefix in ("first", "second")
    ]
    replies = dispatch_collect(partition_batch(batch, compiled, []))
    assert [(reply.status, decode_json(reply.body)) for reply in replies] == [
        (202, {"id": 7, "service": "first"}),
        (202, {"id": 7, "service": "second"}),
    ]


def test_native_dispatch_typed_params_json_msgpack_di_guards_and_generator_teardown() -> None:
    """Verify native dispatch with typed path/query/header/cookie, Struct bodies, DI, generators, and guards."""
    cleanup_log: list[str] = []

    def provide_sync_tx() -> Iterator[str]:
        cleanup_log.append("tx_open")
        try:
            yield "sync-tx"
        finally:
            cleanup_log.append("tx_close")

    async def provide_async_audit(request: Request) -> AsyncIterator[str]:
        cleanup_log.append(f"audit_open:{request.path}")
        try:
            yield "async-audit"
        finally:
            cleanup_log.append(f"audit_close:{request.path}")

    def provide_principal(request: Request) -> Principal:
        role = request.headers.get("x-role") or "guest"
        return Principal(subject="u-1", roles=frozenset({role}))

    class OrderController(Controller):
        path = "/orders"
        dependencies = {_TenantService: Provider.value(_TenantService("ctrl"))}

        @post("/{order_id:int}", status_code=201)
        def create_order(
            self,
            order_id: int,
            payload: _OrderInput,
            tenant_svc: TypeDependency[_TenantService],
            tx: Annotated[str, Dependency("sync_tx")],
            source: FromQuery[str] = "web",
            x_tenant: Annotated[str, HeaderParameter("x-tenant")] = "default",
            session_id: FromCookie[str] = "anon",
        ) -> _OrderOutput:
            return _OrderOutput(
                order_id=order_id,
                sku=payload.sku,
                qty=payload.qty,
                tenant=f"{tenant_svc.format_tenant(x_tenant)}:{session_id}",
                source=f"{source}:{tx}",
            )

        @post("/msgpack/{order_id:int}")
        def create_order_msgpack(
            self,
            order_id: int,
            payload: MsgPackBody[_OrderInput],
            x_trace: FromHeader[str] = "none",
        ) -> dict[str, Any]:
            return {"id": order_id, "sku": payload.sku, "qty": payload.qty, "trace": x_trace}

        @get("/async-promoted/{order_id:int}")
        def sync_handler_with_async_dep(
            self,
            order_id: int,
            audit: Annotated[str, Dependency("async_audit")],
        ) -> dict[str, Any]:
            return {"id": order_id, "audit": audit}

        @get("/admin", guards=(requires_role("admin"),))
        def admin_only(self) -> dict[str, bool]:
            return {"admin": True}

    app = Vertebra(
        route_handlers=[OrderController],
        dependencies={
            "sync_tx": Provider(provide_sync_tx, scope="request"),
            "async_audit": Provider(provide_async_audit, scope="request"),
            "principal": Provider(provide_principal, scope="request", sync_to_thread=False),
        },
    )
    compiled = compile_handler_table(app._handlers)

    create_hid = next(hid for hid, info in app.handler_index.items() if info.path == "/orders/{order_id:int}")
    msgpack_hid = next(hid for hid, info in app.handler_index.items() if info.path == "/orders/msgpack/{order_id:int}")
    promoted_hid = next(
        hid for hid, info in app.handler_index.items() if info.path == "/orders/async-promoted/{order_id:int}"
    )
    admin_hid = next(hid for hid, info in app.handler_index.items() if info.path == "/orders/admin")

    assert compiled[create_hid].is_async is False
    assert compiled[create_hid].status_code == 201
    assert compiled[promoted_hid].is_async is True

    batch = [
        make_request(
            handler_id=create_hid,
            request_id=1,
            method="POST",
            path="/orders/42",
            query="source=mobile",
            headers={"x-tenant": "eu", "Cookie": "session_id=s-99; theme=dark"},
            body=encode_json_bytes(_OrderInput(sku="SKU-7", qty=3)),
        ),
        make_request(
            handler_id=msgpack_hid,
            request_id=2,
            method="POST",
            path="/orders/msgpack/77",
            headers={"x-trace": "tr-1"},
            body=encode_msgpack_bytes(_OrderInput(sku="MP-1", qty=5)),
        ),
        make_request(
            handler_id=promoted_hid,
            request_id=3,
            method="GET",
            path="/orders/async-promoted/15",
        ),
        make_request(
            handler_id=admin_hid,
            request_id=4,
            method="GET",
            path="/orders/admin",
            headers={"x-role": "guest"},
        ),
        make_request(
            handler_id=admin_hid,
            request_id=5,
            method="GET",
            path="/orders/admin",
            headers={"x-role": "admin"},
        ),
    ]

    plan = partition_batch(batch, compiled, [])
    assert len(plan.sync_native) == 4
    assert len(plan.async_native) == 1
    results = dispatch_collect(plan)
    by_id = {r.request_id: r for r in results}
    assert by_id[1].status == 201
    assert decode_json(by_id[1].body, type=_OrderOutput) == _OrderOutput(
        order_id=42,
        sku="SKU-7",
        qty=3,
        tenant="ctrl:eu:s-99",
        source="mobile:sync-tx",
    )
    assert by_id[2].status == 200
    assert decode_json(by_id[2].body) == {"id": 77, "sku": "MP-1", "qty": 5, "trace": "tr-1"}
    assert by_id[3].status == 200
    assert decode_json(by_id[3].body) == {"id": 15, "audit": "async-audit"}
    assert by_id[4].status == 403
    assert by_id[5].status == 200
    assert decode_json(by_id[5].body) == {"admin": True}
    assert cleanup_log == [
        "tx_open",
        "tx_close",
        "audit_open:/orders/async-promoted/15",
        "audit_close:/orders/async-promoted/15",
    ]


def test_dispatch_scalar_query_default_never_uses_implicit_di() -> None:
    """Bare scalar parameters bind as query parameters even when a DI provider has the same name."""

    @get("/search")
    def search(service: str) -> dict[str, str]:
        return {"service": service}

    app = Vertebra(
        route_handlers=[search],
        dependencies={"service": Provider.value("injected-secret", key="service")},
    )
    compiled = compile_handler_table(app._handlers)
    hid = handler_id("GET", "/search")
    batch = [
        make_request(handler_id=hid, request_id=1, path="/search", query="service=from-query"),
        make_request(handler_id=hid, request_id=2, path="/search"),
    ]
    replies = dispatch_collect(partition_batch(batch, compiled, []))
    assert replies[0].status == 200
    assert decode_json(replies[0].body) == {"service": "from-query"}
    assert replies[1].status == 400


def test_dispatch_shared_provider_and_handler_request_param_and_conflict() -> None:
    """Provider and handler share one validated RequestParams header value; conflicting types fail at compile time."""

    def provide_tenant_label(x_tenant: FromHeader[str]) -> str:
        return f"prov:{x_tenant}"

    @get("/tenant")
    def tenant_route(
        label: Annotated[str, Dependency("tenant_label")],
        tenant: Annotated[str, HeaderParameter("X-Tenant")],
    ) -> dict[str, str]:
        return {"label": label, "tenant": tenant}

    app = Vertebra(
        route_handlers=[tenant_route],
        dependencies={"tenant_label": Provider(provide_tenant_label, scope="request", sync_to_thread=False)},
    )
    compiled = compile_handler_table(app._handlers)
    hid = handler_id("GET", "/tenant")
    req = make_request(handler_id=hid, request_id=1, path="/tenant", headers={"X-Tenant": "acme"})
    replies = dispatch_collect(partition_batch([req], compiled, []))
    assert replies[0].status == 200
    assert decode_json(replies[0].body) == {"label": "prov:acme", "tenant": "acme"}

    @get("/tenant-conflict")
    def conflicting_route(
        label: Annotated[str, Dependency("tenant_label")],
        tenant: Annotated[int, HeaderParameter("X-Tenant")],
    ) -> dict[str, Any]:
        return {"label": label, "tenant": tenant}

    conflict_app = Vertebra(
        route_handlers=[conflicting_route],
        dependencies={"tenant_label": Provider(provide_tenant_label, scope="request", sync_to_thread=False)},
    )
    with pytest.raises(ParamConflictError):
        compile_handler_table(conflict_app._handlers)


def test_dispatch_guard_generator_teardown_on_deny_and_unauthenticated_seed() -> None:
    """Denying guard tears down request-scoped generator Principal; unauthenticated seed avoids DIScopeError."""
    teardown_events: list[str] = []

    def provide_principal_gen(request: Request) -> Iterator[Principal]:
        teardown_events.append("enter")
        try:
            role = request.headers.get("x-role") or "guest"
            yield Principal(subject="u-gen", roles=frozenset({role}))
        finally:
            teardown_events.append("exit")

    @get("/guarded", guards=(requires_role("admin"),))
    def guarded() -> dict[str, bool]:
        return {"ok": True}

    app = Vertebra(
        route_handlers=[guarded],
        dependencies={Principal: Provider(provide_principal_gen, scope="request")},
    )
    compiled = compile_handler_table(app._handlers)
    hid = handler_id("GET", "/guarded")
    denied_req = make_request(handler_id=hid, request_id=1, path="/guarded", headers={"x-role": "guest"})
    replies = dispatch_collect(partition_batch([denied_req], compiled, []))
    assert replies[0].status == 403
    assert teardown_events == ["enter", "exit"]

    observed_contexts: list[SecurityContext] = []

    def capture_security_context(sec_ctx: SecurityContext) -> bool:
        observed_contexts.append(sec_ctx)
        return True

    @get("/guarded-unauth", guards=(capture_security_context, requires_role("admin")))
    def guarded_unauth(tag: Annotated[str, Dependency("tag")]) -> dict[str, str]:
        return {"tag": tag}

    unauth_app = Vertebra(
        route_handlers=[guarded, guarded_unauth],
        dependencies={"tag": Provider.value("ok", key="tag", scope="request")},
    )
    unauth_compiled = compile_handler_table(unauth_app._handlers)
    unauth_di_req = make_request(
        handler_id=handler_id("GET", "/guarded-unauth"),
        request_id=2,
        path="/guarded-unauth",
    )
    unauth_req = make_request(handler_id=hid, request_id=3, path="/guarded")
    unauth_replies = dispatch_collect(partition_batch([unauth_di_req, unauth_req], unauth_compiled, []))
    assert observed_contexts == [SecurityContext(principal=None)]
    assert [reply.status for reply in unauth_replies] == [403, 403]


def test_dispatch_one_shot_struct_validation_and_400_on_constraint_failure() -> None:
    """One-shot RequestParams validates path, constrained query, header, cookie, and JSON body together."""

    @post("/items/{item_id:int}")
    def update_item(
        item_id: int,
        payload: JSONBody[_OrderInput],
        limit: Annotated[int, QueryParameter("limit", ge=1, le=50)] = 10,
        x_trace: FromHeader[str] = "none",
        session: FromCookie[str] = "anon",
    ) -> dict[str, Any]:
        return {
            "id": item_id,
            "sku": payload.sku,
            "qty": payload.qty,
            "limit": limit,
            "trace": x_trace,
            "session": session,
        }

    app = Vertebra(route_handlers=[update_item])
    compiled = compile_handler_table(app._handlers)
    hid = handler_id("POST", "/items/{item_id:int}")
    body = encode_json_bytes(_OrderInput(sku="K1", qty=2))
    batch = [
        make_request(
            handler_id=hid,
            request_id=1,
            method="POST",
            path="/items/9",
            query="limit=25",
            headers={"x-trace": "t-1", "Cookie": "session=s-7"},
            body=body,
        ),
        make_request(
            handler_id=hid,
            request_id=2,
            method="POST",
            path="/items/9",
            query="limit=99",
            headers={"x-trace": "t-1", "Cookie": "session=s-7"},
            body=body,
        ),
    ]
    replies = dispatch_collect(partition_batch(batch, compiled, []))
    assert replies[0].status == 200
    assert decode_json(replies[0].body) == {
        "id": 9,
        "sku": "K1",
        "qty": 2,
        "limit": 25,
        "trace": "t-1",
        "session": "s-7",
    }
    assert replies[1].status == 400


def test_dispatch_sync_fast_path_vs_provider_async_and_sync_to_thread_promotion() -> None:
    """Pure sync DI stays synchronous; async DI and sync_to_thread providers promote to async DI."""

    def provide_sync() -> str:
        return "sync-val"

    def provide_threaded() -> str:
        return "threaded-val"

    async def provide_async() -> str:
        return "async-val"

    @get("/sync-inline")
    def sync_inline_route(val: Annotated[str, Dependency("sync_dep")]) -> dict[str, str]:
        return {"val": val}

    @get("/sync", sync_to_thread=True)
    def sync_route(val: Annotated[str, Dependency("sync_dep")]) -> dict[str, str]:
        return {"val": val}

    @get("/threaded", sync_to_thread=True)
    def threaded_route(val: Annotated[str, Dependency("threaded_dep")]) -> dict[str, str]:
        return {"val": val}

    @get("/async", sync_to_thread=True)
    def async_route(val: Annotated[str, Dependency("async_dep")]) -> dict[str, str]:
        return {"val": val}

    app = Vertebra(
        route_handlers=[sync_inline_route, sync_route, threaded_route, async_route],
        dependencies={
            "sync_dep": Provider(provide_sync, scope="request", sync_to_thread=False),
            "threaded_dep": Provider(provide_threaded, scope="request", sync_to_thread=True),
            "async_dep": Provider(provide_async, scope="request"),
        },
    )
    compiled = compile_handler_table(app._handlers)
    sync_inline_hid = handler_id("GET", "/sync-inline")
    sync_hid = handler_id("GET", "/sync")
    threaded_hid = handler_id("GET", "/threaded")
    async_hid = handler_id("GET", "/async")

    assert compiled[sync_inline_hid].is_async is False
    assert compiled[sync_inline_hid].sync_to_thread is False
    assert compiled[sync_hid].is_async is False
    assert compiled[sync_hid].sync_to_thread is True
    assert compiled[threaded_hid].is_async is True
    assert compiled[threaded_hid].sync_to_thread is False
    assert compiled[async_hid].is_async is True
    assert compiled[async_hid].sync_to_thread is False

    batch = [
        make_request(handler_id=sync_inline_hid, request_id=1, path="/sync-inline"),
        make_request(handler_id=sync_hid, request_id=2, path="/sync"),
        make_request(handler_id=threaded_hid, request_id=3, path="/threaded"),
        make_request(handler_id=async_hid, request_id=4, path="/async"),
    ]
    plan = partition_batch(batch, compiled, [])
    assert len(plan.sync_native) == 1
    assert len(plan.sync_thread) == 1
    assert len(plan.async_native) == 2
    replies = dispatch_collect(plan)
    by_id = {r.request_id: r for r in replies}
    assert [decode_json(by_id[req_id].body) for req_id in (1, 2, 3, 4)] == [
        {"val": "sync-val"},
        {"val": "sync-val"},
        {"val": "threaded-val"},
        {"val": "async-val"},
    ]


class _PathParamsStubRequest:
    """Minimal request double for verifying zero-copy path_params identity reuse."""

    def __init__(self, path: str, path_params: dict[str, str]) -> None:
        self.path = path
        self.path_params = path_params


def _make_routed_request(
    *,
    handler_id: int = 1,
    request_id: int = 1,
    method: str = "GET",
    path: str = "/test",
    headers: dict[str, str] | None = None,
    query: str | None = None,
    path_params: dict[str, str] | None = None,
) -> Request:
    """Build a native Request carrying explicit path_params via Request.from_parts."""
    full_path = f"{path}?{query}" if query else path
    header_pairs = list(headers.items()) if headers else None
    return Request.from_parts(
        method,
        full_path,
        request_id=request_id,
        handler_id=handler_id,
        headers=header_pairs,
        path_params=path_params,
    )


def test_flat_invoker_positional_single_multi_and_sequence_query() -> None:
    """Compiled flat invokers execute single-param, multi-param, and sequence query handlers with exact errors."""

    @get("/single")
    def single(limit: FromQuery[int]) -> dict[str, int]:
        return {"limit": limit}

    @get("/items/{item_id:int}")
    def typed_multi(
        item_id: FromPath[int],
        q: FromQuery[str] = "all",
        x_tenant: FromHeader[str] = "public",
    ) -> dict[str, Any]:
        return {"item_id": item_id, "q": q, "tenant": x_tenant}

    @get("/raw/{item_id}")
    def untyped_int(item_id: FromPath[int]) -> dict[str, int]:
        return {"item_id": item_id}

    @get("/search")
    def search(tags: FromQuery[list[str]], page: FromQuery[int] = 1) -> dict[str, Any]:
        return {"tags": tags, "page": page}

    app = Vertebra(route_handlers=[single, typed_multi, untyped_int, search])
    compiled = compile_handler_table(app._handlers)

    single_hid = handler_id("GET", "/single")
    multi_hid = handler_id("GET", "/items/{item_id:int}")
    raw_hid = handler_id("GET", "/raw/{item_id}")
    search_hid = handler_id("GET", "/search")

    with pytest.raises(ParamValidationError):
        compiled[single_hid].invoker(make_request(handler_id=single_hid, path="/single", query="limit=bad"))

    with pytest.raises(NotFoundException):
        compiled[multi_hid].invoker(
            _make_routed_request(handler_id=multi_hid, path="/items/not-int", path_params={"item_id": "not-int"})
        )

    with pytest.raises(ParamValidationError):
        compiled[raw_hid].invoker(
            _make_routed_request(handler_id=raw_hid, path="/raw/not-int", path_params={"item_id": "not-int"})
        )

    with pytest.raises(ParamValidationError):
        compiled[search_hid].invoker(make_request(handler_id=search_hid, path="/search", query="tags=a&page=bad"))

    batch = [
        make_request(handler_id=single_hid, request_id=1, path="/single", query="limit=15"),
        _make_routed_request(
            handler_id=multi_hid,
            request_id=2,
            path="/items/7",
            query="q=open",
            headers={"X-Tenant": "acme"},
            path_params={"item_id": "7"},
        ),
        _make_routed_request(handler_id=raw_hid, request_id=3, path="/raw/42", path_params={"item_id": "42"}),
        make_request(
            handler_id=search_hid,
            request_id=4,
            path="/search",
            query="tags=py&tags=rs&page=2&page=3",
        ),
        _make_routed_request(handler_id=multi_hid, request_id=5, path="/items/bad", path_params={"item_id": "bad"}),
        _make_routed_request(handler_id=raw_hid, request_id=6, path="/raw/bad", path_params={"item_id": "bad"}),
    ]
    replies = {r.request_id: r for r in dispatch_collect(partition_batch(batch, compiled, []))}

    assert replies[1].status == 200
    assert decode_json(replies[1].body) == {"limit": 15}
    assert replies[2].status == 200
    assert decode_json(replies[2].body) == {"item_id": 7, "q": "open", "tenant": "acme"}
    assert replies[3].status == 200
    assert decode_json(replies[3].body) == {"item_id": 42}
    assert replies[4].status == 200
    assert decode_json(replies[4].body) == {"tags": ["py", "rs"], "page": 3}
    assert replies[5].status == 404
    assert replies[6].status == 400


def test_flat_invoker_zero_arg_handler_with_layer_parameters_and_fallbacks() -> None:
    """0-arg handlers with layer parameters and handlers mixing Request/Body/SkipValidation remain intact."""

    @get("/ping")
    def ping() -> dict[str, bool]:
        return {"ok": True}

    @post("/mixed")
    def mixed(
        request: Request,
        payload: JSONBody[_OrderInput],
        note: SkipValidation[FromQuery[str]] = "none",
    ) -> dict[str, Any]:
        return {"method": request.method, "sku": payload.sku, "qty": payload.qty, "note": note}

    router = Router(path="/api", route_handlers=[ping], parameters=[HeaderParameter("X-Api-Key", annotation=str)])
    app = Vertebra(route_handlers=[router, mixed])
    compiled = compile_handler_table(app._handlers)

    ping_hid = handler_id("GET", "/api/ping")
    mixed_hid = handler_id("POST", "/mixed")

    with pytest.raises(ParamValidationError):
        compiled[ping_hid].invoker(make_request(handler_id=ping_hid, path="/api/ping"))

    batch = [
        make_request(
            handler_id=ping_hid,
            request_id=1,
            path="/api/ping",
            headers={"X-Api-Key": "test-token-placeholder"},
        ),
        make_request(handler_id=ping_hid, request_id=2, path="/api/ping"),
        make_request(
            handler_id=mixed_hid,
            request_id=3,
            method="POST",
            path="/mixed",
            query="note=hello",
            body=encode_json_bytes({"sku": "ABC", "qty": 3}),
        ),
    ]
    replies = {r.request_id: r for r in dispatch_collect(partition_batch(batch, compiled, []))}

    assert replies[1].status == 200
    assert decode_json(replies[1].body) == {"ok": True}
    assert replies[2].status == 400
    assert replies[3].status == 200
    assert decode_json(replies[3].body) == {"method": "POST", "sku": "ABC", "qty": 3, "note": "hello"}


@pytest.mark.parametrize(
    ("segments", "path", "populated_params", "expected_from_path"),
    [
        (
            ("items", ParamSpec(name="item_id", param_type="str")),
            "/items/from-path",
            {"item_id": "from-router"},
            {"item_id": "from-path"},
        ),
        (
            ("orgs", ParamSpec(name="org_id", param_type="str"), "items", ParamSpec(name="item_id", param_type="str")),
            "/orgs/acme/items/99",
            {"org_id": "router-org", "item_id": "router-item"},
            {"org_id": "acme", "item_id": "99"},
        ),
    ],
    ids=["single_untyped_segment", "multi_untyped_segments"],
)
def test_compile_path_extractor_untyped_reuses_path_params_and_falls_back(
    segments: tuple[str | ParamSpec, ...],
    path: str,
    populated_params: dict[str, str],
    expected_from_path: dict[str, str],
) -> None:
    """Untyped path templates return request.path_params directly when complete and fall back to request.path."""
    extractor = compile_path_extractor(segments)

    stub = _PathParamsStubRequest(path="/unrelated", path_params=dict(populated_params))
    reused = extractor(cast("Request", stub))
    assert reused is stub.path_params

    populated_req = _make_routed_request(path="/unrelated", path_params=populated_params)
    assert extractor(populated_req) == populated_params

    synthetic_req = make_request(path=path)
    assert extractor(synthetic_req) == expected_from_path

    if len(populated_params) > 1:
        partial_req = _make_routed_request(path=path, path_params={"org_id": "only-one"})
        assert extractor(partial_req) == expected_from_path

    bad_req = make_request(path="/wrong/prefix")
    with pytest.raises(NotFoundException):
        extractor(bad_req)


class _CycleCarrier:
    """Weakref-capable callable used to form reference cycles through compiled server structs."""

    def __init__(self) -> None:
        self.target: Any = None

    def __call__(self, *_args: Any, **_kwargs: Any) -> Any:
        return self.target


class _FastpathTupleStruct(msgspec.Struct, frozen=True):
    """Struct exposing ``to_fastpath_tuple`` for fastpath special-result dispatch tests."""

    payload: bytes

    def to_fastpath_tuple(self) -> tuple[int, list[tuple[bytes, bytes]], bytes]:
        return (201, [(b"content-type", b"text/plain")], self.payload)


class _PlainStruct(msgspec.Struct, frozen=True):
    """Plain struct without ``to_fastpath_tuple``."""

    value: str


@pytest.mark.parametrize(
    "factory",
    [
        pytest.param(
            lambda carrier: CompiledHandlerPlan(
                fn=carrier,
                is_async=False,
                status_code=200,
                media_type="application/json",
                path_param_names=(),
                query_params=(),
                body_param=None,
                body_type=Any,
                json_headers=(),
                text_headers=(),
                raw_bytes_headers=(),
            ),
            id="compiled_handler_plan_cycle",
        ),
        pytest.param(
            lambda carrier: HandlerSpec(
                has_params=False,
                is_async=False,
                param_names=(),
                invoker=carrier,
            ),
            id="handler_spec_cycle",
        ),
    ],
)
def test_server_struct_reference_cycle_is_collected(factory: Callable[[_CycleCarrier], Any]) -> None:
    """Reference cycles passing through CompiledHandlerPlan or HandlerSpec are collected by gc.collect()."""
    carrier = _CycleCarrier()
    holder = factory(carrier)
    carrier.target = holder
    ref = weakref.ref(carrier)
    del holder
    del carrier
    gc.collect()
    assert ref() is None


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param(
            _FastpathTupleStruct(payload=b"ok"),
            (201, [(b"content-type", b"text/plain")], b"ok"),
            id="struct_with_fastpath_tuple",
        ),
        pytest.param(_PlainStruct(value="plain"), None, id="plain_struct"),
        pytest.param({"value": "plain"}, None, id="dict_non_struct"),
        pytest.param(None, None, id="none"),
    ],
)
def test_serialize_fastpath_special_result_uses_is_struct(
    value: Any,
    expected: tuple[int, list[tuple[bytes, bytes]], bytes] | None,
) -> None:
    """serialize_fastpath_special_result identifies fastpath structs via msgspec.inspect.is_struct."""
    assert serialize_fastpath_special_result(value) == expected


class _SessionProbe:
    """Expose request teardown results without opening a database connection."""

    def __init__(self, *, enabled: bool = True) -> None:
        self.enabled = enabled
        self.observed: list[tuple[int | None, BaseException | None]] = []

    def route_requires_session_teardown(
        self, registry: DIRegistry | None, direct_keys: Sequence[DependencyKey], *, has_di_context: bool = False
    ) -> bool:
        return self.enabled and (has_di_context or "session" in direct_keys)

    def session(self, ctx: DIContext) -> str:
        ctx.add_teardown(self.record)
        return ctx.scope

    def record(self, ctx: DIContext, exc: BaseException | None) -> None:
        self.observed.append((ctx.response_status, exc))


class _StatusPayload(msgspec.Struct, frozen=True, gc=False):
    status: int


@dataclass(frozen=True)
class _StatusCodePayload:
    status_code: int


@pytest.mark.parametrize("is_async", [False, True])
@pytest.mark.parametrize(
    ("result", "expected"),
    [
        ({"ok": True}, 201),
        (_StatusPayload(status=500), 201),
        (_StatusCodePayload(status_code=404), 201),
        (Response(status=400, body=b"bad"), 400),
        (BackgroundResponse(content=Response(status=400), background=()), 400),
        ((409, [], b"conflict"), 409),
        (RawJsonResponse(b"{}"), 201),
        (RawMsgPackResponse(b"\x80", status=202), 202),
    ],
)
def test_flagged_route_records_response_status_before_request_scope_exit(
    is_async: bool, result: Any, expected: int
) -> None:
    """Teardown sees the status sent to the client, including route defaults."""
    probe = _SessionProbe()

    def sync_handler(session: Annotated[str, Dependency("session")]) -> Any:
        return result

    async def async_handler(session: Annotated[str, Dependency("session")]) -> Any:
        return result

    handler = get("/", status_code=201)(async_handler if is_async else sync_handler)
    app = Vertebra(
        route_handlers=[handler],
        state={"sqlspec_plugin": probe},
        dependencies={"session": Provider(probe.session, scope="request", sync_to_thread=False)},
    )
    compiled = compile_handler_table(app._handlers)
    hid = handler_id("GET", "/")
    (response,) = dispatch_collect(partition_batch([make_request(handler_id=hid)], compiled, []))
    assert response.status == expected
    assert probe.observed == [(expected, None)]


@pytest.mark.parametrize("is_async", [False, True])
@pytest.mark.parametrize("guarded", [False, True])
@pytest.mark.parametrize("scope", ["request", "handler"])
def test_scoped_route_records_response_status_for_dynamic_session(is_async: bool, guarded: bool, scope: str) -> None:
    """A handler solving a session dynamically needs status even across nested scopes."""
    probe = _SessionProbe()

    def service() -> str:
        return scope

    def guard() -> bool:
        return True

    def sync_handler(ctx: DIContext, value: Annotated[str, Dependency("service")], count: FromQuery[int] = 1) -> str:
        session = ctx.solve_sync("session")
        assert isinstance(session, str)
        assert value == scope
        return session * count

    async def async_handler(
        ctx: DIContext, value: Annotated[str, Dependency("service")], count: FromQuery[int] = 1
    ) -> str:
        session = ctx.solve_sync("session")
        assert isinstance(session, str)
        assert value == scope
        return session * count

    handler = get("/", guards=(guard,) if guarded else (), status_code=202)(async_handler if is_async else sync_handler)
    app = Vertebra(
        route_handlers=[handler],
        state={"sqlspec_plugin": probe},
        dependencies={
            "service": Provider(service, scope=scope, sync_to_thread=False),
            "session": Provider(probe.session, scope="request", sync_to_thread=False),
        },
    )
    compiled = compile_handler_table(app._handlers)
    req = make_request(handler_id=handler_id("GET", "/"), query="count=2")
    (response,) = dispatch_collect(partition_batch([req], compiled, []))
    assert (response.status, response.body) == (202, b"requestrequest")
    assert probe.observed == [(202, None)]


@pytest.mark.parametrize("direct", [True, False])
@pytest.mark.parametrize("mode", ["ok", "disabled", "denied", "error"])
def test_context_aware_guard_owns_a_live_request_scope(direct: bool, mode: str) -> None:
    """A guard may be the only consumer of a session, before a rejection or handler error."""
    probe = _SessionProbe(enabled=mode != "disabled")
    called = False

    def context_guard(ctx: DIContext) -> bool:
        return ctx.solve_sync("session") == "request" and mode != "denied"

    def dependent_guard(session: Annotated[str, Dependency("session")]) -> bool:
        return session == "request" and mode != "denied"

    @get("/", guards=(context_guard if direct else dependent_guard,), status_code=202)
    def handler() -> str:
        nonlocal called
        called = True
        if mode == "error":
            raise NotFoundException
        return "ok"

    app = Vertebra(
        route_handlers=[handler],
        state={"sqlspec_plugin": probe},
        dependencies={"session": Provider(probe.session, scope="request", sync_to_thread=False)},
    )
    compiled = compile_handler_table(app._handlers)
    req = make_request(handler_id=handler_id("GET", "/"))
    (response,) = dispatch_collect(partition_batch([req], compiled, []))
    assert called is (mode != "denied")
    assert response.status == {"denied": 403, "error": 404}.get(mode, 202)
    ((observed, error),) = probe.observed
    assert observed == (202 if mode == "ok" else None)
    assert (error is not None) is (mode in {"denied", "error"})


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
def test_uncached_route_keeps_unwrapped_handler_spec_invoker(is_async: bool) -> None:
    """Uncached routes (cache=False) compile identically without any cache wrapper or store allocation."""

    def sync_plain(name: FromQuery[str] = "world") -> dict[str, str]:
        return {"hello": name}

    async def async_plain(name: FromQuery[str] = "world") -> dict[str, str]:
        return {"hello": name}

    app = Vertebra()
    decorator = app.get("/uncached", cache=False)
    registered_handler = decorator(async_plain if is_async else sync_plain)
    uncached_spec = compile_handler_spec(app._handlers[handler_id("GET", "/uncached")])
    bare_spec = compile_handler_spec(async_plain if is_async else sync_plain)

    assert "response_cache" not in app.stores
    assert not hasattr(registered_handler, "__vertebra_response_cache__")
    assert uncached_spec.invoker.__name__ == bare_spec.invoker.__name__
    assert uncached_spec.is_async is is_async

    cached_app = Vertebra()
    cached_app.get("/cached", cache=True)(async_plain if is_async else sync_plain)
    cached_spec = compile_handler_spec(cached_app._handlers[handler_id("GET", "/cached")])
    expected_name = "_invoke_cached_async" if is_async else "_invoke_cached_sync"
    assert cached_spec.invoker.__name__ == expected_name
    assert cached_spec.is_async is is_async


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize(
    ("cache_setting", "use_custom_builder"),
    [
        (True, False),
        (30, False),
        (CACHE_FOREVER, False),
        ("callable", False),
        (True, True),
    ],
    ids=["default-bool", "int-30", "forever", "callable-ttl", "custom-key-builder"],
)
def test_compiled_response_cache_hits_and_ttl_via_sync_test_client(
    is_async: bool,
    cache_setting: Any,
    use_custom_builder: bool,
) -> None:
    """SyncTestClient caches sync and async routes in app.stores and skips re-invocation on hits."""
    calls = 0

    def ttl_for_request(_request: Any) -> int:
        return 15

    def custom_key(request: Any) -> str:
        return f"custom:{request.method}:{request.path}"

    effective_cache: Any = ttl_for_request if cache_setting == "callable" else cache_setting
    key_builder = custom_key if use_custom_builder else None

    def sync_handler() -> dict[str, Any]:
        nonlocal calls
        calls += 1
        return {"count": calls}

    async def async_handler() -> dict[str, Any]:
        nonlocal calls
        calls += 1
        return {"count": calls}

    app = Vertebra(response_cache_config=ResponseCacheConfig(default_expiration=45))
    app.get("/items", cache=effective_cache, cache_key_builder=key_builder)(async_handler if is_async else sync_handler)

    with SyncTestClient(app) as client:
        first = client.get("/items")
        second = client.get("/items")

    assert first.status_code == 200
    assert second.status_code == 200
    assert first.json() == {"count": 1}
    assert second.json() == {"count": 1}
    assert calls == 1

    store = app.stores["response_cache"]
    entries = list(store._entries.items())
    assert len(entries) == 1
    raw_key, (_payload, expires_at) = entries[0]
    stored_key = raw_key.removeprefix("vertebra:")
    if use_custom_builder:
        assert stored_key == "custom:GET:/items"
    else:
        assert stored_key.startswith("v2:")
    if cache_setting == CACHE_FOREVER:
        assert expires_at is None
    else:
        assert expires_at is not None


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize(
    ("cache_setting", "use_custom_builder"),
    [
        (True, False),
        (30, False),
        (CACHE_FOREVER, False),
        ("callable", False),
        (True, True),
    ],
    ids=["default-bool", "int-30", "forever", "callable-ttl", "custom-key-builder"],
)
async def test_compiled_response_cache_hits_and_ttl_via_async_test_client(
    is_async: bool,
    cache_setting: Any,
    use_custom_builder: bool,
) -> None:
    """AsyncTestClient caches sync and async routes in app.stores and honors TTL policies."""
    calls = 0

    def ttl_for_request(_request: Any) -> int:
        return 15

    def custom_key(request: Any) -> str:
        return f"custom:{request.method}:{request.path}"

    effective_cache: Any = ttl_for_request if cache_setting == "callable" else cache_setting
    key_builder = custom_key if use_custom_builder else None

    def sync_handler() -> dict[str, Any]:
        nonlocal calls
        calls += 1
        return {"count": calls}

    async def async_handler() -> dict[str, Any]:
        nonlocal calls
        calls += 1
        return {"count": calls}

    app = Vertebra(response_cache_config=ResponseCacheConfig(default_expiration=45))
    app.get("/items", cache=effective_cache, cache_key_builder=key_builder)(async_handler if is_async else sync_handler)

    async with AsyncTestClient(app) as client:
        first = await client.get("/items")
        second = await client.get("/items")

    assert first.status_code == 200
    assert second.status_code == 200
    assert first.json() == {"count": 1}
    assert second.json() == {"count": 1}
    assert calls == 1

    store = app.stores["response_cache"]
    keys = list(store._entries.keys())
    assert len(keys) == 1
    stored_key = keys[0].removeprefix("vertebra:")
    if use_custom_builder:
        assert stored_key == "custom:GET:/items"
    else:
        assert stored_key.startswith("v2:")
    ttl_remaining = await store.expires_in(stored_key)
    if cache_setting == CACHE_FOREVER:
        assert ttl_remaining is None
    else:
        assert ttl_remaining is not None and ttl_remaining > 0


def test_compiled_response_cache_key_isolation_and_query_canonicalization() -> None:
    """Distinct hosts, schemes, and paths do not collide, while reordered queries share a cache entry."""
    calls = 0

    app = Vertebra()

    @app.get("/a/b", cache=True)
    def path_a_b(c: FromQuery[str] = "") -> dict[str, Any]:
        nonlocal calls
        calls += 1
        return {"route": "a/b", "c": c, "call": calls}

    @app.get("/a", cache=True)
    def path_a(
        request: Request,
        b: FromQuery[str] = "",
        a: FromQuery[str] = "",
    ) -> dict[str, Any]:
        nonlocal calls
        calls += 1
        return {
            "route": "a",
            "a": a,
            "b": b,
            "host": request.headers.get("host"),
            "scheme": request.scheme,
            "call": calls,
        }

    with SyncTestClient(app, base_url="http://alpha.example") as alpha_http:
        r1 = alpha_http.get("/a?b=2&a=1")
        r2 = alpha_http.get("/a?a=1&b=2")
        assert r1.json()["call"] == 1
        assert r2.json()["call"] == 1

        r_host = alpha_http.get("/a?a=1&b=2", headers={"Host": "beta.example"})
        assert r_host.json()["call"] == 2
        assert r_host.json()["host"] == "beta.example"

        r_ab = alpha_http.get("/a/b?c=1")
        assert r_ab.json()["call"] == 3
        r_a_delim = alpha_http.get("/a?b=c=1")
        assert r_a_delim.json()["call"] == 4

    with SyncTestClient(app, base_url="https://alpha.example") as alpha_https:
        r_https = alpha_https.get("/a?a=1&b=2")
        assert r_https.json()["call"] == 5
        assert r_https.json()["scheme"] == "https"


class StreamingResponse:
    """Minimal StreamingResponse stand-in exposing status_code and body_iterator."""

    def __init__(self, body_iterator: Any, *, status_code: int = 200) -> None:
        self.status_code = status_code
        self.headers: list[tuple[str, str]] = [("content-type", "text/plain")]
        self.body_iterator = body_iterator


class EventStream:
    """Minimal EventStream stand-in exposing status and stream."""

    def __init__(self, stream: Any, *, status: int = 200) -> None:
        self.status = status
        self.headers: list[tuple[str, str]] = [("content-type", "text/event-stream")]
        self.stream = stream


class FileResponse:
    """Minimal FileResponse stand-in verifying no caching or attribute buffering occurs."""

    def __init__(self, path: str, *, status_code: int = 200) -> None:
        self.path = path
        self.status_code = status_code


@pytest.mark.parametrize(
    "case",
    [
        "set-cookie-mixed-case",
        "set-cookie-multiple",
        "status-400",
        "status-503",
        "exception",
        "sync-generator",
        "async-generator",
        "streaming-response",
        "event-stream",
        "zero-ttl",
    ],
)
async def test_compiled_response_cache_skips_uncacheable_responses(case: str) -> None:
    """Responses with Set-Cookie, errors, streams, or zero TTL bypass caching cleanly."""
    calls = 0

    def build_sync_result() -> Any:
        nonlocal calls
        calls += 1
        if case == "set-cookie-mixed-case":
            return Response(
                status=200, body=f"c-{calls}".encode(), headers=[("Set-Cookie", "sid=test-token-placeholder")]
            )
        if case == "set-cookie-multiple":
            return Response(
                status=200,
                body=f"c-{calls}".encode(),
                headers=[("SET-COOKIE", "a=1"), ("set-cookie", "b=2")],
            )
        if case == "status-400":
            return Response(status=400, body=f"err-{calls}".encode())
        if case == "status-503":
            return Response(status=503, body=f"err-{calls}".encode())
        if case == "exception":
            raise NotFoundException(detail=f"missing-{calls}")
        if case == "sync-generator":

            def gen() -> Iterator[bytes]:
                yield f"chunk-{calls}".encode()

            return gen()
        if case == "streaming-response":

            def stream_gen() -> Iterator[bytes]:
                yield f"stream-{calls}".encode()

            return StreamingResponse(stream_gen())
        if case == "event-stream":

            async def sse_gen() -> AsyncIterator[bytes]:
                yield f"data: {calls}\n\n".encode()

            return EventStream(sse_gen())
        return {"call": calls}

    async def async_gen_handler() -> AsyncIterator[bytes]:
        nonlocal calls
        calls += 1
        yield f"async-{calls}".encode()

    app = Vertebra()
    ttl_setting: Any = 0 if case == "zero-ttl" else True
    if case == "async-generator":
        app.get("/target", cache=ttl_setting)(async_gen_handler)
    else:
        app.get("/target", cache=ttl_setting)(build_sync_result)

    async with AsyncTestClient(app) as client:
        first = await client.get("/target")
        second = await client.get("/target")

    assert calls == 2
    assert app.stores["response_cache"]._entries == {}
    if case in {"set-cookie-mixed-case", "set-cookie-multiple"}:
        assert first.status_code == 200
        assert first.text == "c-1"
        assert second.text == "c-2"
    elif case == "status-400":
        assert (first.status_code, second.status_code) == (400, 400)
        assert (first.text, second.text) == ("err-1", "err-2")
    elif case == "status-503":
        assert (first.status_code, second.status_code) == (503, 503)
    elif case == "exception":
        assert (first.status_code, second.status_code) == (404, 404)
    elif case == "sync-generator":
        assert (first.text, second.text) == ("chunk-1", "chunk-2")
    elif case == "async-generator":
        assert (first.text, second.text) == ("async-1", "async-2")
    elif case == "streaming-response":
        assert (first.text, second.text) == ("stream-1", "stream-2")
    elif case == "event-stream":
        assert (first.text, second.text) == ("data: 1\n\n", "data: 2\n\n")
    else:
        assert (first.json(), second.json()) == ({"call": 1}, {"call": 2})


def test_compiled_response_cache_skips_file_response_without_materializing() -> None:
    """FileResponse objects pass through _invoke_cached_sync without caching or coercion."""
    calls = 0
    app = Vertebra()

    @app.get("/file", cache=True)
    def file_route() -> Any:
        nonlocal calls
        calls += 1
        return FileResponse(f"/tmp/file-{calls}.txt")

    spec = compile_handler_spec(app._handlers[handler_id("GET", "/file")])
    req = make_request(handler_id=handler_id("GET", "/file"), path="/file")
    first = spec.invoker(req)
    second = spec.invoker(req)

    assert isinstance(first, FileResponse)
    assert isinstance(second, FileResponse)
    assert first.path == "/tmp/file-1.txt"
    assert second.path == "/tmp/file-2.txt"
    assert calls == 2
    assert app.stores["response_cache"]._entries == {}


@pytest.mark.parametrize(
    "corrupt_payload",
    [b"\xc1\xff\xfe", encode_msgpack_bytes([999]), encode_msgpack_bytes([50, [], b"bad-status"])],
    ids=["invalid-msgpack", "wrong-tuple-arity", "invalid-http-status"],
)
def test_compiled_response_cache_corrupt_bytes_fail_open_sync(corrupt_payload: bytes) -> None:
    """Corrupt or incompatible cached bytes fail open on the sync MemoryStore fast path."""
    calls = 0

    app = Vertebra()

    @app.get("/items", cache=True)
    def sync_handler() -> dict[str, int]:
        nonlocal calls
        calls += 1
        return {"fresh": calls}

    store = app.stores["response_cache"]
    probe_req = Request.from_parts("GET", "/items", headers=[("Host", "testserver")])
    cache_key = default_cache_key_builder(probe_req)
    store._cache._state.set(cache_key, corrupt_payload, 60.0)

    with SyncTestClient(app) as client:
        first = client.get("/items")
        second = client.get("/items")

    assert first.status_code == 200
    assert second.status_code == 200
    assert first.json() == {"fresh": 1}
    assert second.json() == {"fresh": 1}
    assert calls == 1


@pytest.mark.parametrize(
    "corrupt_payload",
    [b"\xc1\xff\xfe", encode_msgpack_bytes([999]), encode_msgpack_bytes([50, [], b"bad-status"])],
    ids=["invalid-msgpack", "wrong-tuple-arity", "invalid-http-status"],
)
async def test_compiled_response_cache_corrupt_bytes_fail_open_async(corrupt_payload: bytes) -> None:
    """Corrupt or incompatible cached bytes fail open on the async cache path and recompute."""
    calls = 0

    app = Vertebra()

    @app.get("/items", cache=True)
    async def async_handler() -> dict[str, int]:
        nonlocal calls
        calls += 1
        return {"fresh": calls}

    store = app.stores["response_cache"]
    probe_req = Request.from_parts("GET", "/items", headers=[("Host", "testserver")])
    cache_key = default_cache_key_builder(probe_req)
    await store.set(cache_key, corrupt_payload, expires_in=60)

    async with AsyncTestClient(app) as client:
        first = await client.get("/items")
        second = await client.get("/items")

    assert first.status_code == 200
    assert second.status_code == 200
    assert first.json() == {"fresh": 1}
    assert second.json() == {"fresh": 1}
    assert calls == 1


class _AsyncOnlyMemoryStore(MemoryStore):
    """Subclass overriding get/set/delete to force the async response-cache path."""

    async def get(self, key: str, renew_for: Any = None) -> bytes | None:
        return await super().get(key, renew_for=renew_for)

    async def set(self, key: str, value: str | bytes, expires_in: Any = None) -> None:
        await super().set(key, value, expires_in=expires_in)

    async def delete(self, key: str) -> None:
        await super().delete(key)


@pytest.mark.parametrize("is_async", [False, True], ids=["sync-handler", "async-handler"])
@pytest.mark.parametrize("guard_is_async", [False, True], ids=["sync-guard", "async-guard"])
@pytest.mark.parametrize("use_async_store", [False, True], ids=["memory-store", "async-store"])
async def test_compiled_response_cache_runs_guards_before_cache_hit(
    is_async: bool,
    guard_is_async: bool,
    use_async_store: bool,
) -> None:
    """Route guards run before cache lookups, share request DI on misses, and skip handler DI on hits."""
    guard_calls = 0
    handler_calls = 0
    shared_dep_calls = 0
    handler_only_dep_calls = 0

    def provide_shared(request: Request) -> str:
        nonlocal shared_dep_calls
        shared_dep_calls += 1
        return f"shared:{request.headers.get('x-allow')}:{shared_dep_calls}"

    def provide_handler_only() -> str:
        nonlocal handler_only_dep_calls
        handler_only_dep_calls += 1
        return f"handler-dep:{handler_only_dep_calls}"

    def sync_guard(
        request: Request,
        shared: Annotated[str, Dependency("shared")],
    ) -> bool:
        nonlocal guard_calls
        guard_calls += 1
        return request.headers.get("x-allow") == "yes" and shared.startswith("shared:yes:")

    async def async_guard(
        request: Request,
        shared: Annotated[str, Dependency("shared")],
    ) -> bool:
        nonlocal guard_calls
        guard_calls += 1
        return request.headers.get("x-allow") == "yes" and shared.startswith("shared:yes:")

    def sync_handler(
        shared: Annotated[str, Dependency("shared")],
        extra: Annotated[str, Dependency("handler_only")],
    ) -> dict[str, Any]:
        nonlocal handler_calls
        handler_calls += 1
        return {"count": handler_calls, "shared": shared, "extra": extra}

    async def async_handler(
        shared: Annotated[str, Dependency("shared")],
        extra: Annotated[str, Dependency("handler_only")],
    ) -> dict[str, Any]:
        nonlocal handler_calls
        handler_calls += 1
        return {"count": handler_calls, "shared": shared, "extra": extra}

    stores = {"response_cache": _AsyncOnlyMemoryStore()} if use_async_store else None
    app = Vertebra(
        stores=stores,
        dependencies={
            "shared": Provider(provide_shared, scope="request", sync_to_thread=False),
            "handler_only": Provider(provide_handler_only, scope="request", sync_to_thread=False),
        },
    )
    app.get(
        "/secret",
        cache=True,
        guards=[async_guard if guard_is_async else sync_guard],
    )(async_handler if is_async else sync_handler)

    async with AsyncTestClient(app) as client:
        warmed = await client.get("/secret", headers={"x-allow": "yes"})
        denied = await client.get("/secret", headers={"x-allow": "no"})
        hit = await client.get("/secret", headers={"x-allow": "yes"})

    assert warmed.status_code == 200
    assert warmed.json() == {"count": 1, "shared": "shared:yes:1", "extra": "handler-dep:1"}
    assert denied.status_code == 403
    assert "handler-dep" not in denied.text
    assert hit.status_code == 200
    assert hit.json() == {"count": 1, "shared": "shared:yes:1", "extra": "handler-dep:1"}
    assert guard_calls == 3
    assert handler_calls == 1
    assert shared_dep_calls == 3
    assert handler_only_dep_calls == 1


@pytest.mark.parametrize("is_async", [False, True], ids=["sync-handler", "async-handler"])
def test_compiled_response_cache_enforces_security_plugin_guards_on_cache_hit(is_async: bool) -> None:
    """SecurityPlugin auth policy, role guards, and rate limits run before returning cached responses."""
    handler_calls = 0

    def sync_admin_view() -> dict[str, Any]:
        nonlocal handler_calls
        handler_calls += 1
        return {"secret": "classified", "calls": handler_calls}

    async def async_admin_view() -> dict[str, Any]:
        nonlocal handler_calls
        handler_calls += 1
        return {"secret": "classified", "calls": handler_calls}

    plugin = SecurityPlugin(
        SecurityConfig(
            require_default=True,
            rate_limit=RateLimitConfig(requests_per_window=2, window_seconds=60),
        ),
        jwt_auth=JWTAuthGuard(secret=JWT_SECRET),
    )
    app = Vertebra(plugins=[plugin])
    app.get("/admin/report", cache=True, guards=[requires_role("admin")])(
        async_admin_view if is_async else sync_admin_view
    )

    admin_token = hs256_token({"sub": "admin-1", "roles": ["admin"]})
    viewer_token = hs256_token({"sub": "viewer-1", "roles": ["viewer"]})

    with SyncTestClient(app) as client:
        first = client.get(
            "/admin/report",
            headers={"authorization": f"Bearer {admin_token}", "x-forwarded-for": "198.51.100.1"},
        )
        unauth = client.get(
            "/admin/report",
            headers={"x-forwarded-for": "198.51.100.2"},
        )
        forbidden = client.get(
            "/admin/report",
            headers={"authorization": f"Bearer {viewer_token}", "x-forwarded-for": "198.51.100.3"},
        )
        cached = client.get(
            "/admin/report",
            headers={"authorization": f"Bearer {admin_token}", "x-forwarded-for": "198.51.100.1"},
        )
        throttled = client.get(
            "/admin/report",
            headers={"authorization": f"Bearer {admin_token}", "x-forwarded-for": "198.51.100.1"},
        )

    assert first.status_code == 200
    assert first.json() == {"secret": "classified", "calls": 1}
    assert unauth.status_code == 401
    assert "classified" not in unauth.text
    assert forbidden.status_code == 403
    assert "classified" not in forbidden.text
    assert cached.status_code == 200
    assert cached.json() == {"secret": "classified", "calls": 1}
    assert throttled.status_code == 429
    assert "classified" not in throttled.text
    assert handler_calls == 1


@pytest.mark.parametrize("is_async", [False, True], ids=["sync-handler", "async-handler"])
def test_compiled_response_cache_runs_route_and_router_middleware_before_cache_hit(is_async: bool) -> None:
    """Router and route middleware run before guards and cache lookups on both misses and hits."""
    events: list[str] = []
    mw_seq = 0
    handler_calls = 0

    async def router_mw(request: Request, call_next: NextHandler) -> Response:
        events.append("router_mw:before")
        if request.headers.get("x-block-router") == "1":
            events.append("router_mw:blocked")
            return Response(status=403, body=b"blocked-by-router-mw")
        resp = await call_next(request)
        events.append("router_mw:after")
        return resp

    async def route_mw(request: Request, call_next: NextHandler) -> Response:
        nonlocal mw_seq
        mw_seq += 1
        seq = mw_seq
        events.append(f"route_mw:before:{seq}")
        if request.headers.get("x-block-route") == "1":
            events.append(f"route_mw:blocked:{seq}")
            return Response(status=403, body=b"blocked-by-route-mw")
        resp = await call_next(request)
        resp.append_header("x-route-mw-seq", str(seq))
        events.append(f"route_mw:after:{seq}")
        return resp

    def check_guard(request: Request) -> bool:
        events.append("guard")
        return request.headers.get("x-guard") == "ok"

    def sync_item() -> dict[str, Any]:
        nonlocal handler_calls
        handler_calls += 1
        events.append("handler")
        return {"value": "cached-data", "calls": handler_calls}

    async def async_item() -> dict[str, Any]:
        nonlocal handler_calls
        handler_calls += 1
        events.append("handler")
        return {"value": "cached-data", "calls": handler_calls}

    route_decorator = get(
        "/item",
        cache=True,
        guards=[check_guard],
        middleware=[route_mw],
    )
    router = Router(
        "/api",
        route_handlers=[route_decorator(async_item if is_async else sync_item)],
        middleware=[router_mw],
    )
    app = Vertebra(route_handlers=[router])

    with SyncTestClient(app) as client:
        first = client.get("/api/item", headers={"x-guard": "ok"})
        blocked_router = client.get("/api/item", headers={"x-guard": "ok", "x-block-router": "1"})
        blocked_route = client.get("/api/item", headers={"x-guard": "ok", "x-block-route": "1"})
        blocked_guard = client.get("/api/item", headers={"x-guard": "deny"})
        second = client.get("/api/item", headers={"x-guard": "ok"})

    assert first.status_code == 200
    assert first.json() == {"value": "cached-data", "calls": 1}
    assert first.headers["x-route-mw-seq"] == "1"

    assert blocked_router.status_code == 403
    assert blocked_router.text == "blocked-by-router-mw"

    assert blocked_route.status_code == 403
    assert blocked_route.text == "blocked-by-route-mw"

    assert blocked_guard.status_code == 403
    assert "cached-data" not in blocked_guard.text

    assert second.status_code == 200
    assert second.json() == {"value": "cached-data", "calls": 1}
    assert second.headers["x-route-mw-seq"] == "4"
    assert handler_calls == 1
    assert events == [
        "router_mw:before",
        "route_mw:before:1",
        "guard",
        "handler",
        "route_mw:after:1",
        "router_mw:after",
        "router_mw:before",
        "router_mw:blocked",
        "router_mw:before",
        "route_mw:before:2",
        "route_mw:blocked:2",
        "router_mw:after",
        "router_mw:before",
        "route_mw:before:3",
        "guard",
        "route_mw:after:3",
        "router_mw:after",
        "router_mw:before",
        "route_mw:before:4",
        "guard",
        "route_mw:after:4",
        "router_mw:after",
    ]


@pytest.mark.parametrize("is_async", [False, True], ids=["sync-handler", "async-handler"])
@pytest.mark.parametrize("use_async_store", [False, True], ids=["memory-store", "async-store"])
async def test_compiled_response_cache_skips_store_write_when_request_di_teardown_fails(
    is_async: bool,
    use_async_store: bool,
) -> None:
    """A failing request-scoped DI teardown must not leave a 200 response cached."""
    calls = 0

    def failing_teardown() -> Iterator[str]:
        try:
            yield "ok"
        finally:
            msg = "commit failed"
            raise RuntimeError(msg)

    def allow_guard(_request: Request) -> bool:
        return True

    def sync_handler(token: Annotated[str, Dependency("tx")]) -> dict[str, Any]:
        nonlocal calls
        calls += 1
        return {"token": token, "calls": calls}

    async def async_handler(token: Annotated[str, Dependency("tx")]) -> dict[str, Any]:
        nonlocal calls
        calls += 1
        return {"token": token, "calls": calls}

    stores = {"response_cache": _AsyncOnlyMemoryStore()} if use_async_store else None
    app = Vertebra(
        stores=stores,
        dependencies={"tx": Provider(failing_teardown, scope="request")},
    )
    app.get("/tx", cache=True, guards=[allow_guard])(async_handler if is_async else sync_handler)

    async with AsyncTestClient(app) as client:
        first = await client.get("/tx")
        second = await client.get("/tx")

    assert first.status_code == 500
    assert second.status_code == 500
    assert calls == 2
    assert app.stores["response_cache"]._entries == {}


@pytest.mark.parametrize("guard_uses_req_scope", [False, True], ids=["stateless-guard", "di-guard"])
async def test_compiled_response_cache_sync_to_thread_preserves_thread_affinity_on_async_store(
    guard_uses_req_scope: bool,
) -> None:
    """Guarded cached sync_to_thread routes keep request DI setup, handler, and teardown on one thread."""
    guard_calls = 0
    db_opens = 0
    handler_calls = 0
    observed_threads: list[tuple[int, int, int]] = []

    def open_sqlite() -> Iterator[tuple[sqlite3.Connection, int]]:
        nonlocal db_opens
        db_opens += 1
        open_tid = threading.get_ident()
        conn = sqlite3.connect(":memory:")
        try:
            conn.execute("CREATE TABLE t (v TEXT)")
            conn.execute("INSERT INTO t VALUES ('ok')")
            yield conn, open_tid
        finally:
            close_tid = threading.get_ident()
            conn.close()
            observed_threads.append((open_tid, close_tid, open_tid))

    def stateless_guard(request: Request) -> bool:
        nonlocal guard_calls
        guard_calls += 1
        return request.headers.get("x-ok") == "1"

    def di_guard(
        request: Request,
        db: Annotated[tuple[sqlite3.Connection, int], Dependency("sqlite_conn")],
    ) -> bool:
        nonlocal guard_calls
        guard_calls += 1
        conn, _ = db
        row = conn.execute("SELECT v FROM t").fetchone()
        return request.headers.get("x-ok") == "1" and row == ("ok",)

    def sync_query(db: Annotated[tuple[sqlite3.Connection, int], Dependency("sqlite_conn")]) -> dict[str, Any]:
        nonlocal handler_calls
        handler_calls += 1
        conn, open_tid = db
        handler_tid = threading.get_ident()
        assert handler_tid == open_tid
        row = conn.execute("SELECT v FROM t").fetchone()
        return {"value": row[0], "calls": handler_calls}

    app = Vertebra(
        stores={"response_cache": _AsyncOnlyMemoryStore()},
        dependencies={"sqlite_conn": Provider(open_sqlite, scope="request")},
    )
    app.get(
        "/db",
        cache=True,
        sync_to_thread=True,
        guards=[di_guard if guard_uses_req_scope else stateless_guard],
    )(sync_query)

    async with AsyncTestClient(app) as client:
        first = await client.get("/db", headers={"x-ok": "1"})
        denied = await client.get("/db", headers={"x-ok": "0"})
        hit = await client.get("/db", headers={"x-ok": "1"})

    assert first.status_code == 200
    assert first.json() == {"value": "ok", "calls": 1}
    assert denied.status_code == 403
    assert hit.status_code == 200
    assert hit.json() == {"value": "ok", "calls": 1}
    assert guard_calls == 3
    assert handler_calls == 1
    assert all(open_tid == close_tid for open_tid, close_tid, _ in observed_threads)
    assert db_opens == (3 if guard_uses_req_scope else 1)


def test_jwks_offload_spec_serialization_and_decode_ingress_jwt_claims() -> None:
    """Verify JwksOffloadSpec offload JSON schema and base64url ingress claims header decoding."""
    spec = JwksOffloadSpec(
        jwks_uri="https://issuer.example/.well-known/jwks.json",
        issuers=("https://issuer.example",),
        audiences=("vertebra-api",),
        algorithms=("RS256", "ES256"),
        cache_ttl_secs=120,
        refresh_cooldown_secs=5,
        leeway_secs=30,
        protected_prefixes=("/api",),
        exclude_paths=("/healthz", "/readyz"),
        claims_header="x-vertebra-jwt-claims",
        subject_header="x-vertebra-jwt-sub",
        required=True,
    )
    plan = OffloadPlan(jwks=spec)
    decoded_plan = decode_json(plan.to_server_config_json())
    assert decoded_plan["jwks"] == {
        "jwks_uri": "https://issuer.example/.well-known/jwks.json",
        "static_jwks_json": None,
        "issuers": ["https://issuer.example"],
        "audiences": ["vertebra-api"],
        "algorithms": ["RS256", "ES256"],
        "cache_ttl_secs": 120,
        "refresh_cooldown_secs": 5,
        "leeway_secs": 30,
        "protected_prefixes": ["/api"],
        "exclude_paths": ["/healthz", "/readyz"],
        "claims_header": "x-vertebra-jwt-claims",
        "subject_header": "x-vertebra-jwt-sub",
        "required": True,
    }

    claims_payload = {"sub": "user-99", "iss": "https://issuer.example", "roles": ["admin"]}
    encoded = base64.urlsafe_b64encode(encode_json_bytes(claims_payload)).rstrip(b"=").decode("ascii")

    assert decode_ingress_jwt_claims({"X-Vertebra-Jwt-Claims": encoded}) == claims_payload
    assert decode_ingress_jwt_claims([(b"x-vertebra-jwt-claims", encoded.encode("ascii"))]) == claims_payload
    assert (
        decode_ingress_jwt_claims([(b"x-custom-claims", encoded.encode("ascii"))], header_name="X-Custom-Claims")
        == claims_payload
    )
    assert decode_ingress_jwt_claims({}) is None
    assert decode_ingress_jwt_claims({"x-vertebra-jwt-claims": "not-valid-b64!!!"}) is None
    non_dict = base64.urlsafe_b64encode(b"[1,2,3]").rstrip(b"=").decode("ascii")
    assert decode_ingress_jwt_claims({"x-vertebra-jwt-claims": non_dict}) is None


@pytest.mark.parametrize(
    "state_key",
    ["sqlspec_plugin", "alchemy_plugin", "custom_session_plugin", "session_teardown_plugins"],
)
def test_route_captures_response_status_queries_all_session_teardown_plugins(state_key: str) -> None:
    """_route_captures_response_status queries sqlspec_plugin, alchemy_plugin, and any session-teardown plugin."""
    probe = _SessionProbe()
    disabled_probe = _SessionProbe(enabled=False)

    @get("/with-session", status_code=201)
    def with_session(session: Annotated[str, Dependency("session")]) -> str:
        return session

    @get("/without-session", status_code=200)
    def without_session() -> str:
        return "plain"

    state_payload: dict[str, Any] = {"sqlspec_plugin": disabled_probe}
    if state_key == "session_teardown_plugins":
        state_payload[state_key] = [probe]
    else:
        state_payload[state_key] = probe

    app = Vertebra(
        route_handlers=[with_session, without_session],
        state=state_payload,
        dependencies={"session": Provider(probe.session, scope="request", sync_to_thread=False)},
    )
    compiled = compile_handler_table(app._handlers)
    req_with = make_request(handler_id=handler_id("GET", "/with-session"))
    req_without = make_request(handler_id=handler_id("GET", "/without-session"))
    results = dispatch_collect(partition_batch([req_with, req_without], compiled, []))
    assert [r.status for r in results] == [201, 200]
    assert probe.observed == [(201, None)]


def test_sync_fast_zero_dep_and_single_arg_specialization() -> None:
    """Zero-dep and 1-arg sync fast paths return identical results and preserve error semantics."""
    app_calls = 0
    req_calls = 0

    def make_app_val() -> str:
        nonlocal app_calls
        app_calls += 1
        return f"app-{app_calls}"

    def make_req_val(x_hdr: FromHeader[str] = "default") -> str:
        nonlocal req_calls
        req_calls += 1
        return f"req-{x_hdr}-{req_calls}"

    @get("/zero")
    def zero_arg() -> str:
        return "zero"

    @get("/req-only")
    def req_only(request: Request) -> str:
        return request.path

    @get("/app-di")
    def single_app_di(val: Annotated[str, Dependency("app_val")]) -> str:
        return val

    @get("/req-di")
    def single_req_di(val: Annotated[str, Dependency("req_val")]) -> str:
        return val

    @get("/multi")
    def multi_arg(
        app_v: Annotated[str, Dependency("app_val")],
        req_v: Annotated[str, Dependency("req_val")],
    ) -> str:
        return f"{app_v}+{req_v}"

    app = Vertebra(
        route_handlers=[zero_arg, req_only, single_app_di, single_req_di, multi_arg],
        dependencies={
            "app_val": Provider(make_app_val, scope="app", sync_to_thread=False),
            "req_val": Provider(make_req_val, scope="request", sync_to_thread=False),
        },
    )
    compiled = compile_handler_table(app._handlers)
    assert compiled[handler_id("GET", "/zero")].invoker(make_request(path="/zero")) == "zero"
    assert compiled[handler_id("GET", "/req-only")].invoker(make_request(path="/req-only")) == "/req-only"
    assert compiled[handler_id("GET", "/app-di")].invoker(make_request(path="/app-di")) == "app-1"
    assert compiled[handler_id("GET", "/app-di")].invoker(make_request(path="/app-di")) == "app-1"
    assert (
        compiled[handler_id("GET", "/req-di")].invoker(make_request(path="/req-di", headers={"x-hdr": "hi"}))
        == "req-hi-1"
    )
    assert (
        compiled[handler_id("GET", "/multi")].invoker(make_request(path="/multi", headers={"x-hdr": "yo"}))
        == "app-1+req-yo-2"
    )
    assert app_calls == 1
    assert req_calls == 2


def test_portal_and_sync_tools_loop_sharding() -> None:
    """Verify Portal concurrent submission, LoopShardedResource, CapacityLimiter, and SyncPool."""
    with PortalProvider() as portal:

        async def _double(x: int) -> int:
            await asyncio.sleep(0)
            return x * 2

        assert portal.call(_double, 21) == 42

    sync_fn = run_(lambda x: asyncio.sleep(0, result=x + 10))
    assert sync_fn(5) == 15

    sharded: SyncLoopShardedResource[list[int]] = SyncLoopShardedResource(lambda: [1, 2, 3])
    limiter = CapacityLimiter(4)

    async def _check_loop_affinity(expected_len: int) -> int:
        async with limiter:
            items = sharded.get()
            items.append(4)
            return len(items) if len(items) == expected_len else -1

    loop1 = asyncio.new_event_loop()
    loop2 = asyncio.new_event_loop()
    try:
        assert loop1.run_until_complete(_check_loop_affinity(4)) == 4
        assert loop2.run_until_complete(_check_loop_affinity(4)) == 4
    finally:
        loop1.close()
        loop2.close()

    pool = SyncPool(max_workers=2)
    try:
        fut = pool.submit(lambda a, b: a + b, 19, 23)
        assert fut.result(timeout=5.0) == 42
    finally:
        pool.shutdown()

    def _triple(v: int) -> int:
        return v * 3

    async def _run_sync_to_async() -> int:
        wrapped = async_(_triple)
        return int(await wrapped(7))

    assert asyncio.run(_run_sync_to_async()) == 21


def test_gil_audit_and_strict_enforcement() -> None:
    """Verify GilAuditReport detects simulated GIL re-enablement and honours strict mode."""
    assert isinstance(GilAuditReport.is_free_threaded_build(), bool)
    ext_snap = GilAuditReport.snapshot_extensions()
    assert isinstance(ext_snap, frozenset)
    assert isinstance(GilAuditReport.detect_unsafe_modules(), tuple)

    report = GilAuditReport.audit(before_extensions=ext_snap, gil_enabled_before=True, strict=False)
    assert isinstance(report, GilAuditReport)
    assert not report.gil_reenabled_on_import
    assert report.quarantine_unsafe_modules(4) == 4

    with pytest.raises(RuntimeError, match="CPython GIL was silently re-enabled"):
        GilAuditReport.audit(
            before_extensions=frozenset(),
            gil_enabled_before=False,
            gil_enabled_after=True,
            strict=True,
        )


def test_pep810_lazy_modules_declared_on_packages() -> None:
    """Verify vertebra and vertebra.framework declare PEP 810 __lazy_modules__."""
    top_lazy = getattr(vertebra, "__lazy_modules__", None)
    fw_lazy = getattr(vertebra_framework, "__lazy_modules__", None)
    assert isinstance(top_lazy, list | tuple)
    assert "vertebra.framework" in top_lazy
    assert isinstance(fw_lazy, list | tuple)
    assert "vertebra.framework.openapi" in fw_lazy


async def test_extract_scope_body_fast_enforces_max_body_size_and_maps_to_413() -> None:
    """Verify oversized streaming and prebuffered request bodies abort immediately with 413."""
    receive_calls = 0
    chunks = [
        {"type": "http.request", "body": b"0123456789", "more_body": True},
        {"type": "http.request", "body": b"abcdef0123", "more_body": True},
        {"type": "http.request", "body": b"unreachable-third-chunk", "more_body": False},
    ]

    async def chunked_receive() -> dict[str, Any]:
        nonlocal receive_calls
        msg = chunks[receive_calls]
        receive_calls += 1
        return msg

    with pytest.raises(PayloadTooLargeError) as exc_info:
        await extract_scope_body_fast({}, chunked_receive, method="POST", max_body_size=16)
    assert exc_info.value.status_code == 413
    assert receive_calls == 2

    fallback_called = False

    class OversizedBypass:
        async def dispatch(self, scope: Any, receive: Any, send: Any) -> Any:
            del send
            body = await extract_scope_body_fast(scope, receive, method="POST", max_body_size=8)
            return 200, [(b"content-type", b"text/plain")], body

    async def fallback_app(scope: Any, receive: Any, send: Any) -> None:
        nonlocal fallback_called
        del scope, receive, send
        fallback_called = True

    wrapped = wrap_asgi_fastpath(OversizedBypass(), fallback_app)

    async def oversized_stream() -> dict[str, Any]:
        return {"type": "http.request", "body": b"0123456789ab", "more_body": False}

    send = AsgiSend(request_id=413)
    await wrapped({"type": "http", "method": "POST", "path": "/upload"}, oversized_stream, send)
    assert fallback_called is False
    assert send.response.status == 413
    assert send.response.body == b"Payload Too Large"


async def test_wrap_asgi_fastpath_invokes_prebuffered_body_supplier_once() -> None:
    """Verify wrap_asgi_fastpath caches scope['_vertebra_body_bytes'] and calls body_bytes() at most once."""
    supplier_calls = 0

    class CountingScope(dict[str, Any]):
        def body_bytes(self) -> bytes:
            nonlocal supplier_calls
            supplier_calls += 1
            return b'{"hello":"world"}'

    class EchoBypass:
        async def dispatch(self, scope: Any, receive: Any, send: Any) -> Any:
            del send
            first = await extract_scope_body_fast(scope, receive, method="POST")
            second = await extract_scope_body_fast(scope, receive, method="POST")
            assert first == second
            return 200, [(b"content-type", b"application/json")], first

    async def unused_fallback(scope: Any, receive: Any, send: Any) -> None:
        del scope, receive, send
        raise AssertionError("fallback must not run")

    async def unused_receive() -> dict[str, Any]:
        raise AssertionError("receive must not run when body is prebuffered")

    wrapped = wrap_asgi_fastpath(EchoBypass(), unused_fallback)
    scope = CountingScope({"type": "http", "method": "POST", "path": "/echo"})
    send = AsgiSend(request_id=501)
    await wrapped(scope, unused_receive, send)

    assert supplier_calls == 1
    assert scope["_vertebra_body_bytes"] == b'{"hello":"world"}'
    assert send.response.status == 200
    assert send.response.body == b'{"hello":"world"}'


def test_request_body_and_asgi_scope_bitmask_slot_lifecycle() -> None:
    """Verify Request.body reads directly from BatchSnapshot and AsgiScope bitmask overwrite/delete/drop is safe."""
    empty_req = Request.from_parts("GET", "/empty", b"", request_id=1)
    assert empty_req.body is None

    payload_req = Request.from_parts("POST", "/echo", b"hello-world", request_id=2)
    assert payload_req.body == b"hello-world"
    assert payload_req.body == b"hello-world"

    scope = AsgiScope.from_parts(method="POST", path="/items", root_path="/api")
    assert scope["method"] == "POST"
    assert scope["path"] == "/items"
    assert scope["root_path"] == "/api"
    scope["app"] = {"first": 1}
    assert scope["app"] == {"first": 1}
    scope["app"] = {"second": 2}
    assert scope["app"] == {"second": 2}
    del scope["app"]
    assert "app" not in scope
    scope["app"] = {"third": 3}
    assert scope["app"] == {"third": 3}
    scope["custom_extra"] = "extra-val"
    assert scope["custom_extra"] == "extra-val"
    del scope


def test_compile_handler_spec_specializes_simple_extractors() -> None:
    """Verify typed Request fast path, RequestParams body/header extractors, and reserved-kwarg rejection."""

    def body_handler(body: RequestBody[bytes]) -> bytes:
        return body

    def request_handler(req: Request) -> Request:
        return req

    def multi_handler(req: Request, body: RequestBody[bytes], x_id: FromHeader[int]) -> tuple[str, str, bytes, int]:
        return req.method, req.path, body, x_id

    def any_handler(req: Any) -> Any:
        return req

    req = Request.from_parts("POST", "/echo", b"abc", headers=[("x-id", "7")])
    empty_req = Request.from_parts("GET", "/empty", b"")

    req_spec = compile_handler_spec(request_handler)
    assert req_spec.invoker is request_handler
    assert req_spec.invoker(req) is req

    body_spec = compile_handler_spec(body_handler)
    assert body_spec.invoker(req) == b"abc"
    assert body_spec.invoker(empty_req) == b""

    multi_spec = compile_handler_spec(multi_handler)
    assert multi_spec.invoker(req) == ("POST", "/echo", b"abc", 7)

    with pytest.raises(DIRegistrationError):
        compile_handler_spec(lambda body: body)
    with pytest.raises(DIRegistrationError):
        compile_handler_spec(any_handler)


def test_asgi_scope_setdefault_pop_and_async_one_arg_extractor() -> None:
    """Verify AsgiScope setdefault/pop slot updates and async 1-arg body coercion."""
    scope = AsgiScope.from_parts(method="GET", path="/items")
    state = scope.setdefault("state", {"ready": True})
    assert state == {"ready": True}
    assert scope.pop("state") == {"ready": True}
    assert "state" not in scope
    existing_extensions = scope.setdefault("extensions", {"custom": {}})
    assert isinstance(existing_extensions, dict)
    assert existing_extensions == scope["extensions"]
    del scope["extensions"]
    assert scope.setdefault("extensions", {"custom": {}}) == {"custom": {}}

    async def echo_body(body: RequestBody[bytes]) -> bytes:
        return body

    class BytearrayReq:
        body = bytearray(b"mut-bytes")
        body_view = memoryview(body)

    spec = compile_handler_spec(echo_body)
    assert spec.is_async is True
    assert asyncio.run(spec.invoker(cast("Request", BytearrayReq()))) == b"mut-bytes"


@pytest.mark.parametrize(
    ("raw_factory", "expected_status", "expected_headers"),
    [
        (lambda sub: sub, 200, []),
        (lambda sub: (201, {"x-mode": "hub"}, sub), 201, [(b"x-mode", b"hub")]),
        (lambda sub: (200, [("x-a", "1")], sub), 200, [(b"x-a", b"1")]),
    ],
)
def test_dispatch_submits_topic_subscription_marker(
    raw_factory: Any, expected_status: int, expected_headers: list[tuple[bytes, bytes]]
) -> None:
    """A native handler returning a marker, alone or as a tuple body, completes with one attach frame."""

    def handler() -> Any:
        return raw_factory(TopicSubscription("mcp:s"))

    compiled = compile_handler_table({1: handler})
    req = Request.from_parts("GET", "/events", b"", request_id=42, handler_id=1)
    init_transport()
    sse_capture()
    try:
        dispatch_batch(partition_batch([req], compiled, []), [])
        frames = sse_captured()
        assert [frame["op"] for frame in frames] == ["attach"]
        assert (frames[0]["request_id"], frames[0]["status"]) == (42, expected_status)
        assert frames[0]["headers"] == expected_headers
        assert frames[0]["topic"] == "mcp:s"
    finally:
        sse_capture(False)


def test_marker_does_not_enter_stream_iteration() -> None:
    """A marker never becomes a progressive stream: no data frame is submitted."""

    def handler() -> Any:
        return (200, None, TopicSubscription("t"))

    compiled = compile_handler_table({1: handler})
    req = Request.from_parts("GET", "/events", b"", request_id=3, handler_id=1)
    init_transport()
    sse_capture()
    try:
        dispatch_batch(partition_batch([req], compiled, []), [])
        frames = sse_captured()
        assert frames
        assert all(frame["op"] == "attach" for frame in frames)
    finally:
        sse_capture(False)


class _OrderStatus(msgspec.Struct, frozen=True, gc=False):
    """Plain JSON payload carrying a status field, like the buffered response structs."""

    order_id: int
    status: str = "shipped"


@pytest.mark.parametrize(
    ("raw", "expected_status", "expected_content_type", "expected_body"),
    [
        pytest.param(
            HTMXResponse(html="<p>saved</p>", status_code=201),
            201,
            "text/html; charset=utf-8",
            b"<p>saved</p>",
            id="htmx-fragment",
        ),
        pytest.param(
            InertiaHttpResponse(
                status=200,
                headers={"Content-Type": "application/json", "X-Inertia": "true"},
                body=b'{"component":"Pages/Home"}',
            ),
            200,
            "application/json",
            b'{"component":"Pages/Home"}',
            id="inertia-page",
        ),
    ],
)
def test_native_batch_submits_buffered_frontend_response_structs(
    raw: Any,
    expected_status: int,
    expected_content_type: str,
    expected_body: bytes,
) -> None:
    """A native handler returning an HTMX fragment or Inertia page completes with its own status, headers, and body."""

    def handler() -> Any:
        return raw

    compiled = compile_handler_table({1: handler})
    req = Request.from_parts("GET", "/page", b"", request_id=7, handler_id=1)
    with NativeSink() as sink:
        dispatch_batch(partition_batch([req], compiled, []), [], None)
        submitted = sink.responses

    assert [(resp.request_id, resp.status, bytes(resp.body)) for resp in submitted] == [
        (7, expected_status, expected_body)
    ]
    assert _header_map(submitted[0])["content-type"] == expected_content_type


def test_native_batch_leaves_plain_struct_for_json_encoding() -> None:
    """A plain msgspec.Struct return is encoded as JSON by dispatch_batch rather than treated as a special response."""

    def handler() -> _OrderStatus:
        return _OrderStatus(order_id=3)

    compiled = compile_handler_table({1: handler})
    req = Request.from_parts("GET", "/order", b"", request_id=7, handler_id=1)
    with NativeSink() as sink:
        dispatch_batch(partition_batch([req], compiled, []), [], None)
        submitted = sink.responses

    assert len(submitted) == 1
    assert submitted[0].request_id == 7
    assert submitted[0].status == 200
    assert msgspec.json.decode(bytes(submitted[0].body)) == {"order_id": 3, "status": "shipped"}


class _OrderStatusWithCode(msgspec.Struct, frozen=True, gc=False):
    """Plain JSON struct carrying both status and status_code data fields."""

    order_id: int
    status: str = "shipped"
    status_code: int = 200


class _RichStructPayload(msgspec.Struct, frozen=True, gc=False):
    """Plain JSON struct carrying datetime, UUID, and Decimal fields."""

    created_at: datetime.datetime
    item_id: uuid.UUID
    amount: decimal.Decimal


class _UnrelatedIterTasksStruct(msgspec.Struct, frozen=True, gc=False):
    """User struct defining iter_tasks that is not a BackgroundResponse."""

    label: str

    def iter_tasks(self) -> tuple[Any, ...]:
        return ()


class _CustomBackgroundResponse(BackgroundResponse, frozen=True, kw_only=True):
    """User subclass of BackgroundResponse verifying subclass routing."""


@pytest.mark.parametrize(
    ("case_name", "payload", "expect_special_probe"),
    [
        pytest.param(
            "plain-struct-with-status-and-status-code",
            _OrderStatusWithCode(order_id=17, status="ready", status_code=200),
            False,
            id="plain-status-struct",
        ),
        pytest.param(
            "rich-struct-datetime-uuid-decimal",
            _RichStructPayload(
                created_at=datetime.datetime(2026, 5, 1, 12, 30, 0, tzinfo=datetime.UTC),
                item_id=uuid.UUID("12345678-1234-5678-1234-567812345678"),
                amount=decimal.Decimal("19.95"),
            ),
            False,
            id="rich-enc-hook-struct",
        ),
        pytest.param(
            "unrelated-struct-with-iter-tasks",
            _UnrelatedIterTasksStruct(label="not-background"),
            True,
            id="unrelated-iter-tasks-struct",
        ),
    ],
)
async def test_drive_native_batch_struct_fastpath_and_direct_encoder(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    case_name: str,
    payload: msgspec.Struct,
    expect_special_probe: bool,
) -> None:
    """Plain msgspec.Struct returns bypass special-return probing and match JSONSerializer.default().encode_bytes."""
    init_transport()
    loop = asyncio.get_running_loop()
    probed: list[Any] = []

    def spy_is_bg(raw: Any) -> bool:
        probed.append(raw)
        return is_background_response(raw)

    monkeypatch.setattr(_dispatch, "is_background_response", spy_is_bg)

    async def handler() -> msgspec.Struct:
        return payload

    with caplog.at_level(logging.ERROR, logger="vertebra.server"):
        inline = drive_native_batch([(801, handler(), 200)], loop_obj=loop)

    assert inline == 1, case_name
    assert [r for r in caplog.records if r.name == "vertebra.server" and r.levelno >= logging.ERROR] == []
    assert probed == ([payload] if expect_special_probe else [])

    direct_encoded = JSONSerializer.default().encode_bytes(payload)
    assert direct_encoded == encode_json_bytes(payload)
    decoded = decode_json(direct_encoded)
    if isinstance(payload, _OrderStatusWithCode):
        assert decoded == {"order_id": 17, "status": "ready", "status_code": 200}
    elif isinstance(payload, _RichStructPayload):
        assert decoded == {
            "created_at": "2026-05-01T12:30:00Z",
            "item_id": "12345678-1234-5678-1234-567812345678",
            "amount": "19.95",
        }
    else:
        assert decoded == {"label": "not-background"}


async def test_drive_native_batch_propagates_encoder_type_error(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Unserializable return values propagate TypeError through the bound JSONSerializer encoder."""
    init_transport()
    loop = asyncio.get_running_loop()

    async def bad_handler() -> Any:
        return object()

    with caplog.at_level(logging.ERROR, logger="vertebra.server"):
        inline = drive_native_batch([(802, bad_handler(), 200)], loop_obj=loop)

    assert inline == 1
    records = [r for r in caplog.records if r.name == "vertebra.server" and r.levelno == logging.ERROR]
    assert len(records) == 1
    assert isinstance(records[0].exc_info, tuple)
    assert records[0].exc_info[0] is TypeError


async def test_drive_native_batch_routes_inertia_struct_special_return(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """drive_native_batch finalizes InertiaHttpResponse through to_fastpath_tuple."""
    init_transport()
    loop = asyncio.get_running_loop()
    submitted: list[Response] = []
    probed: list[Any] = []

    def spy_is_bg(raw: Any) -> bool:
        probed.append(raw)
        return is_background_response(raw)

    monkeypatch.setattr(_dispatch, "is_background_response", spy_is_bg)
    monkeypatch.setattr(_dispatch, "submit_response", submitted.append)

    page = InertiaHttpResponse(
        status=201,
        headers={"Content-Type": "application/json", "X-Inertia": "true"},
        body=b'{"component":"Pages/Dashboard"}',
    )

    async def handler() -> InertiaHttpResponse:
        return page

    inline = drive_native_batch([(803, handler(), 200)], loop_obj=loop)

    assert inline == 1
    assert probed == [page]
    assert len(submitted) == 1
    assert submitted[0].request_id == 803
    assert submitted[0].status == 201
    assert bytes(submitted[0].body) == b'{"component":"Pages/Dashboard"}'
    headers = _header_map(submitted[0])
    assert headers["x-inertia"] == "true"
    assert headers["content-type"] == "application/json"


@pytest.mark.parametrize(
    ("response_cls", "is_async_task"),
    [
        pytest.param(BackgroundResponse, False, id="base-sync-task"),
        pytest.param(BackgroundResponse, True, id="base-async-task"),
        pytest.param(_CustomBackgroundResponse, False, id="subclass-sync-task"),
        pytest.param(_CustomBackgroundResponse, True, id="subclass-async-task"),
    ],
)
async def test_drive_native_batch_routes_background_response_and_subclass(
    monkeypatch: pytest.MonkeyPatch,
    response_cls: type[BackgroundResponse],
    is_async_task: bool,
) -> None:
    """BackgroundResponse and subclasses route through special-return submission and run deferred tasks."""
    init_transport()
    loop = asyncio.get_running_loop()
    events: list[str] = []
    submitted: list[Response] = []
    probed: list[Any] = []

    def spy_is_bg(raw: Any) -> bool:
        probed.append(raw)
        return is_background_response(raw)

    def capture_submit(response: Response) -> None:
        events.append(f"submit:{response.request_id}")
        submitted.append(response)

    monkeypatch.setattr(_dispatch, "is_background_response", spy_is_bg)
    monkeypatch.setattr(_dispatch, "submit_response", capture_submit)

    def sync_bg() -> None:
        events.append("bg:sync")

    async def async_bg() -> None:
        await asyncio.sleep(0)
        events.append("bg:async")

    task_fn: Any = async_bg if is_async_task else sync_bg
    payload = response_cls(
        content={"kind": response_cls.__name__},
        background=task_fn,
        status_code=202,
        headers={"X-Bg": "ok"},
    )

    async def handler() -> BackgroundResponse:
        return payload

    before = asyncio.all_tasks()
    inline = drive_native_batch([(804, handler(), 200)], loop_obj=loop)
    spawned = asyncio.all_tasks() - before
    if spawned:
        await asyncio.gather(*spawned)

    assert inline == (0 if is_async_task else 1)
    assert probed == [payload]
    assert events == ["submit:804", "bg:async" if is_async_task else "bg:sync"]
    assert len(submitted) == 1
    assert submitted[0].request_id == 804
    assert submitted[0].status == 202
    assert msgspec.json.decode(bytes(submitted[0].body)) == {"kind": response_cls.__name__}
    assert _header_map(submitted[0])["x-bg"] == "ok"


async def test_wrap_asgi_fastpath_replay_delegates_disconnect_and_respects_unlimited_body() -> None:
    """_replay_receive delegates to upstream receive() after buffered replay and skips 10 MiB cap when unlimited."""
    disconnect_calls = 0
    messages = [{"type": "http.request", "body": b"hello", "more_body": False}]
    idx = 0

    async def upstream_receive() -> dict[str, Any]:
        nonlocal disconnect_calls, idx
        if idx < len(messages):
            msg = messages[idx]
            idx += 1
            return msg
        disconnect_calls += 1
        return {"type": "http.disconnect"}

    class _FallbackBypass:
        def __init__(self) -> None:
            self._app = SimpleNamespace(request_max_body_size=None)

        async def dispatch(self, scope: Any, receive: Any, send: Any) -> None:
            del scope, send
            await receive()

    seen_after_body: list[str] = []

    async def fallback_app(scope: Any, receive: Any, send: Any) -> None:
        if scope["type"] != "http":
            seen_after_body.append(scope["type"])
            return
        first = await receive()
        assert first["body"] == b"hello"
        second = await receive()
        seen_after_body.append(second["type"])
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"ok", "more_body": False})

    wrapped = wrap_asgi_fastpath(_FallbackBypass(), fallback_app)
    send = AsgiSend(request_id=1)
    await wrapped({"type": "lifespan"}, upstream_receive, send)
    await wrapped({"type": "http", "method": "POST", "path": "/echo"}, upstream_receive, send)
    assert seen_after_body == ["lifespan", "http.disconnect"]
    assert disconnect_calls == 1

    big_payload = b"x" * (11 * 1024 * 1024)
    big_scope = AsgiScope.from_parts(method="POST", path="/upload", body=big_payload)
    big_send = AsgiSend(request_id=2)

    async def accept_big(scope: Any, receive: Any, send: Any) -> None:
        del scope, receive
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"accepted", "more_body": False})

    wrapped_big = wrap_asgi_fastpath(_FallbackBypass(), accept_big)
    await wrapped_big(big_scope, upstream_receive, big_send)
    assert big_send.response.status == 200

    async def dummy_asgi(scope: Any, receive: Any, send: Any) -> None:
        del scope, receive, send

    runner = AsgiRunner(dummy_asgi, mount_prefix="/api")
    non_matching = runner._build_scope(Request.from_parts("GET", "/api2/users", b"", request_id=1))
    assert non_matching["path"] == "/api2/users"
    assert non_matching["raw_path"] == b"/api2/users"
    matching = runner._build_scope(Request.from_parts("GET", "/api/users", b"", request_id=2))
    assert matching["path"] == "/users"
    assert matching["raw_path"] == b"/users"

    seen_rsgi_paths: list[str] = []

    async def rsgi_app(scope: Any, protocol: Any) -> None:
        seen_rsgi_paths.append(scope.path)
        protocol.write_bytes(200, [], b"ok")

    rsgi_adapter = RsgiAdapter(rsgi_app, mount_prefix="/api")
    await rsgi_adapter.run_single(Request.from_parts("GET", "/api2/items", b"", request_id=1))
    await rsgi_adapter.run_single(Request.from_parts("GET", "/api/items", b"", request_id=2))
    assert seen_rsgi_paths == ["/api2/items", "/items"]


async def test_asgi_runner_uses_dispatch_async_and_starlette_state_and_shared_lifespan() -> None:
    """AsgiRunner handles Starlette State without .get(), prefers dispatch_async, and shares lifespan across threads."""
    finalized: list[Any] = []

    class _Plugin:
        def ensure_finalized(self, app: Any) -> None:
            finalized.append(app)

    class _DualFastpath:
        def dispatch(self, _request: Any) -> Any:
            raise AssertionError("sync dispatch must not be called by AsgiRunner")

        async def dispatch_async(self, scope: Any, receive: Any, send: Any, *, body: bytes | None = None) -> Any:
            del scope, receive, send
            return 200, [(b"content-type", b"text/plain")], body or b"async-ok"

        def wrap_asgi(self, fallback_app: Any) -> Any:
            return wrap_asgi_fastpath(self, fallback_app)

    class _App:
        def __init__(self) -> None:
            self.state = State()
            self.state.vertebra_plugin = _Plugin()
            self.__vertebra_fastpath__ = _DualFastpath()

        async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
            del scope, receive, send

    app = _App()
    runner = AsgiRunner(app)
    assert finalized == [app]
    resp = await runner.run_single(Request.from_parts("GET", "/", b"hi", request_id=1))
    assert resp.status == 200
    assert resp.body == b"hi"

    events: list[str] = []
    barrier = threading.Barrier(2)

    async def lifespan_app(scope: Any, receive: Any, send: Any) -> None:
        if scope["type"] == "lifespan":
            while True:
                msg = await receive()
                if msg["type"] == "lifespan.startup":
                    events.append("startup")
                    await send({"type": "lifespan.startup.complete"})
                elif msg["type"] == "lifespan.shutdown":
                    events.append("shutdown")
                    await send({"type": "lifespan.shutdown.complete"})
                    return

    loop = asyncio.new_event_loop()
    loop_thread = threading.Thread(target=loop.run_forever, daemon=True)
    loop_thread.start()
    try:

        def _worker() -> None:
            with enter_shared_lifespan(lifespan_app, loop=loop):
                barrier.wait(timeout=5)

        with ThreadPoolExecutor(max_workers=2) as pool:
            f1 = pool.submit(_worker)
            f2 = pool.submit(_worker)
            f1.result(timeout=5)
            f2.result(timeout=5)
    finally:
        loop.call_soon_threadsafe(loop.stop)
        loop_thread.join(timeout=5)
        loop.close()

    assert events == ["startup", "shutdown"]


def test_dispatch_batch_async_mode_rsgi_mount_uses_spawn_batch() -> None:
    """Verify RSGI mount async dispatch submits the response on the selected event loop."""
    init_transport()
    rsgi_paths: list[str] = []
    native_done = threading.Event()

    class SampleRsgi:
        async def __rsgi__(self, scope: Any, protocol: Any) -> None:
            rsgi_paths.append(scope.path)
            protocol.write_bytes(200, [], f"rsgi:{scope.path}".encode())
            if scope.path == "/native":
                native_done.set()

    adapter = RsgiAdapter(cast("Any", SampleRsgi()), mount_prefix="/rsgi")
    mounts = [("/rsgi", adapter, "rsgi")]
    pool = EventLoopPool(size=1)
    try:
        native_req = Request.from_parts("GET", "/rsgi/native", b"", request_id=601, handler_id=_MOUNT_HANDLER_MASK | 0)
        plan = partition_batch([native_req], {}, mounts)
        dispatch_batch(plan, mounts, pool)
        assert native_done.wait(timeout=2.0)
        assert rsgi_paths == ["/native"]

        custom_req = Request.from_parts("GET", "/rsgi/custom", b"", request_id=602, handler_id=_MOUNT_HANDLER_MASK | 0)
        plan2 = partition_batch([custom_req], {}, mounts)
        with NativeSink() as sink:
            dispatch_batch(plan2, mounts, pool)
            submitted = sink.wait_for(1)
        assert len(submitted) == 1
        assert submitted[0].request_id == 602
        assert bytes(submitted[0].body) == b"rsgi:/custom"
    finally:
        pool.stop()


def test_per_loop_stream_task_tracking_across_sharded_pool_and_external_loop() -> None:
    """Verify background stream tasks track on per-loop slots without process-global sets."""
    assert not hasattr(_dispatch, "_BACKGROUND_STREAM_TASKS")
    assert not hasattr(_dispatch, "_CONTEXT_CACHE")

    pool = EventLoopPool(size=2)
    try:
        release = threading.Event()
        started = [threading.Event(), threading.Event()]
        seen_in_shard = [False, False]
        frames: list[tuple[int, bytes]] = []
        finished = [threading.Event(), threading.Event()]

        async def _stream(shard_idx: int) -> AsyncIterator[bytes]:
            await asyncio.sleep(0)
            current = asyncio.current_task()
            assert current is not None
            seen_in_shard[shard_idx] = current in pool._task_sets[shard_idx]
            started[shard_idx].set()
            while not release.is_set():
                await asyncio.sleep(0.005)
            yield f"chunk-{shard_idx}".encode()

        def _capture_frame(req_id: int, _status: int, _flags: int, _headers: Any, chunk: bytes) -> None:
            if chunk:
                frames.append((req_id, bytes(chunk)))

        def _spawn_on_shard(shard_idx: int) -> None:
            submit_coerced(
                _stream(shard_idx),
                100 + shard_idx,
                lambda _resp: None,
                stream_submitter=_capture_frame,
                on_complete=finished[shard_idx].set,
            )

        for idx in (0, 1):
            pool.get_loop(idx).call_soon_threadsafe(_spawn_on_shard, idx)

        assert started[0].wait(timeout=2.0)
        assert started[1].wait(timeout=2.0)
        assert seen_in_shard == [True, True]
        assert pool._task_sets[0] is not pool._task_sets[1]

        release.set()
        assert finished[0].wait(timeout=2.0)
        assert finished[1].wait(timeout=2.0)
        assert sorted(frames) == [(100, b"chunk-0"), (101, b"chunk-1")]
        for idx in (0, 1):
            pool.schedule(asyncio.sleep(0), worker_index=idx).result(timeout=2.0)
        assert all(len(task_set) == 0 for task_set in pool._task_sets)
    finally:
        pool.stop()

    ext_loop = asyncio.new_event_loop()
    try:
        ext_seen = False
        ext_done = asyncio.Event()
        ext_chunks: list[bytes] = []

        async def _ext_stream() -> AsyncIterator[bytes]:
            nonlocal ext_seen
            current = asyncio.current_task()
            assert current is not None
            ext_seen = current in get_loop_task_set(ext_loop)
            await asyncio.sleep(0)
            yield b"ext-ok"

        async def _drive_external() -> None:
            submit_coerced(
                _ext_stream(),
                200,
                lambda _resp: None,
                stream_submitter=lambda _rid, _st, _fl, _hd, chunk: ext_chunks.append(bytes(chunk)) if chunk else None,
                on_complete=ext_done.set,
            )
            await asyncio.wait_for(ext_done.wait(), timeout=2.0)
            await asyncio.sleep(0)

        ext_loop.run_until_complete(_drive_external())
        assert ext_seen is True
        assert ext_chunks == [b"ext-ok"]
        assert len(get_loop_task_set(ext_loop)) == 0
    finally:
        ext_loop.close()


def test_specialized_scoped_invokers_enforce_guards_and_close_scopes() -> None:
    """Verify specialized sync and async scoped invokers preserve names, guard checks, and scope teardown."""
    events: list[str] = []

    def provide_req_gen() -> Iterator[str]:
        events.append("sync_req_open")
        try:
            yield "req-val"
        finally:
            events.append("sync_req_close")

    def provide_handler_gen() -> Iterator[str]:
        events.append("sync_handler_open")
        try:
            yield "handler-val"
        finally:
            events.append("sync_handler_close")

    async def provide_async_req() -> AsyncIterator[str]:
        events.append("async_req_open")
        try:
            yield "async-req"
        finally:
            events.append("async_req_close")

    def allow_header(request: Request) -> bool:
        return request.headers.get("x-allow") == "1"

    @get("/sync-unguarded")
    def sync_unguarded(val: Annotated[str, Dependency("req_gen")]) -> str:
        return val

    @get("/sync-guarded", guards=(allow_header,))
    def sync_guarded(
        req_val: Annotated[str, Dependency("req_gen")],
        handler_val: Annotated[str, Dependency("handler_gen")],
    ) -> tuple[str, str]:
        return req_val, handler_val

    @get("/async-unguarded")
    async def async_unguarded(val: Annotated[str, Dependency("async_req")]) -> str:
        return val

    @get("/async-guarded", guards=(allow_header,))
    async def async_guarded(val: Annotated[str, Dependency("async_req")]) -> str:
        return val

    app = Vertebra(
        route_handlers=[sync_unguarded, sync_guarded, async_unguarded, async_guarded],
        dependencies={
            "req_gen": Provider(provide_req_gen, scope="request"),
            "handler_gen": Provider(provide_handler_gen, scope="handler"),
            "async_req": Provider(provide_async_req, scope="request"),
        },
    )
    compiled = compile_handler_table(app._handlers)
    by_path = {info.path: compiled[hid] for hid, info in app.handler_index.items()}

    assert by_path["/sync-unguarded"].invoker.__name__ == "_invoke_sync_scoped"
    assert by_path["/sync-guarded"].invoker.__name__ == "_invoke_sync_scoped"
    assert by_path["/async-unguarded"].invoker.__name__ == "_invoke_compiled_async"
    assert by_path["/async-guarded"].invoker.__name__ == "_invoke_compiled_async"

    ok_req = Request.from_parts("GET", "/ok", b"", headers=[("x-allow", "1")])
    deny_req = Request.from_parts("GET", "/deny", b"", headers=[("x-allow", "0")])

    assert by_path["/sync-unguarded"].invoker(ok_req) == "req-val"
    assert events == ["sync_req_open", "sync_req_close"]
    events.clear()

    assert by_path["/sync-guarded"].invoker(ok_req) == ("req-val", "handler-val")
    assert events == ["sync_req_open", "sync_handler_open", "sync_handler_close", "sync_req_close"]
    events.clear()

    with pytest.raises(PermissionDeniedError):
        by_path["/sync-guarded"].invoker(deny_req)
    assert events == []

    assert asyncio.run(by_path["/async-unguarded"].invoker(ok_req)) == "async-req"
    assert events == ["async_req_open", "async_req_close"]
    events.clear()

    assert asyncio.run(by_path["/async-guarded"].invoker(ok_req)) == "async-req"
    assert events == ["async_req_open", "async_req_close"]
    events.clear()

    with pytest.raises(PermissionDeniedError):
        asyncio.run(by_path["/async-guarded"].invoker(deny_req))
    assert events == []


def test_headers_get_last_and_multithreaded_path_params_tls() -> None:
    """Verify Headers.get_last last-wins lookup and thread-local path_params across worker threads."""
    headers = Headers.from_pairs(
        [
            ("X-Forwarded-For", "10.0.0.1"),
            ("Content-Type", "application/json"),
            ("x-forwarded-for", "10.0.0.2"),
            ("X-FORWARDED-FOR", "10.0.0.3"),
        ]
    )
    assert headers.get_last("x-forwarded-for") == "10.0.0.3"
    assert headers.get_last("x-forwarded-for") == headers.get_all("x-forwarded-for")[-1]
    assert headers.get_last("CONTENT-TYPE") == "application/json"
    assert headers.get_last("x-missing") is None

    thread_count = 6
    barrier = threading.Barrier(thread_count)

    def _worker(tid: int) -> dict[str, str]:
        barrier.wait(timeout=5.0)
        req = Request.from_parts(
            "GET",
            f"/orgs/acme/users/{tid}",
            path_params={"org_id": "acme", "user_id": str(tid)},
        )
        first = req.path_params
        second = req.path_params
        assert first == second == {"org_id": "acme", "user_id": str(tid)}
        return second

    with ThreadPoolExecutor(max_workers=thread_count) as executor:
        results = [future.result(timeout=10.0) for future in [executor.submit(_worker, i) for i in range(thread_count)]]
    assert [r["user_id"] for r in results] == [str(i) for i in range(thread_count)]


@pytest.mark.parametrize("source_kind", ["array", "memoryview", "list"])
def test_vector_batch_view_from_flat_f32_sources(source_kind: str) -> None:
    """Verify VectorBatchView.from_flat_f32 accepts PEP 3118 float32 buffers and Python lists."""
    vals = [3.0, 4.0, 0.0, 5.0]
    sources: dict[str, Any] = {
        "array": array.array("f", vals),
        "memoryview": memoryview(struct.pack("=4f", *vals)).cast("f"),
        "list": vals,
    }
    batch = VectorBatchView.from_flat_f32(sources[source_kind], 2, 2)
    assert batch.count == 2
    assert batch.dimensions == 2
    assert batch.to_list() == [[3.0, 4.0], [0.0, 5.0]]


@pytest.mark.parametrize("buffer_kind", ["bytes", "bytearray", "memoryview-u8", "array-f32", "memoryview-f32"])
def test_vector_batch_view_from_f32_bytes_sources(buffer_kind: str) -> None:
    """Verify VectorBatchView.from_f32_bytes accepts contiguous byte and native float32 buffers."""
    vals = [3.0, 4.0, 0.0, 5.0]
    raw_bytes = struct.pack("<4f", *vals)
    sources: dict[str, Any] = {
        "bytes": raw_bytes,
        "bytearray": bytearray(raw_bytes),
        "memoryview-u8": memoryview(raw_bytes),
        "array-f32": array.array("f", vals),
        "memoryview-f32": memoryview(struct.pack("=4f", *vals)).cast("f"),
    }
    bytes_batch = VectorBatchView.from_f32_bytes(sources[buffer_kind], 2, 2)
    assert bytes_batch.to_list() == [[3.0, 4.0], [0.0, 5.0]]


def test_vector_batch_view_zero_copy_buffer_and_bytes_ingestion() -> None:
    """Verify VectorBatchView normalization, SHM allocation, and invalid buffer rejection."""
    vals = [3.0, 4.0, 0.0, 5.0]
    arr = array.array("f", vals)
    raw_bytes = struct.pack("<4f", *vals)

    norm_batch = VectorBatchView.from_flat_f32(arr, 2, 2, normalize=True)
    assert math.isclose(norm_batch[0].norm(), 1.0, rel_tol=1e-5)
    assert math.isclose(norm_batch[1].norm(), 1.0, rel_tol=1e-5)

    norm_bytes_batch = VectorBatchView.from_f32_bytes(raw_bytes, 2, 2, normalize=True)
    assert math.isclose(norm_bytes_batch[0].norm(), 1.0, rel_tol=1e-5)

    shm_batch = VectorBatchView.from_f32_bytes(raw_bytes, 2, 2, shm=True)
    assert shm_batch.to_list() == [[3.0, 4.0], [0.0, 5.0]]

    with pytest.raises(ValueError, match="expected 16 bytes"):
        VectorBatchView.from_f32_bytes(raw_bytes[:-4], 2, 2)

    with pytest.raises(BufferError):
        VectorBatchView.from_f32_bytes(array.array("d", vals), 2, 2)


def test_shared_cache_inline_arena_miss_and_expired_paths() -> None:
    """Verify SharedCache.get inline fast path, arena overflow path, misses, expiry, and has_key."""
    cache_name = unique_shm_name("scache")
    cache = SharedCache(cache_name, capacity_bytes=262_144, max_entries=64, max_value_bytes=8192, arena_bytes=131_072)
    try:
        inline_payload = b"i" * 856
        arena_payload = b"a" * 2048

        assert cache.get("missing") is None
        assert cache.has_key("missing") is False

        assert cache.set("inline", inline_payload) is True
        assert cache.has_key("inline") is True
        assert cache.get("inline") == inline_payload
        assert cache.get(b"inline") == inline_payload

        assert cache.set("arena", arena_payload) is True
        assert cache.has_key("arena") is True
        assert cache.get("arena") == arena_payload

        assert cache.set("short_ttl", b"ephemeral", ttl=0.02) is True
        time.sleep(0.05)
        assert cache.get("short_ttl") is None
        assert cache.has_key("short_ttl") is False
    finally:
        cache.unlink()


async def test_drive_native_batch_isolates_contextvars_and_background_tasks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Native batch stepping isolates sibling ContextVars, preserves post-await values, and keeps sync bg tasks inside."""
    init_transport()
    loop = asyncio.get_running_loop()
    req_var: contextvars.ContextVar[str] = contextvars.ContextVar("vtb_native_req_var", default="ambient")
    seen: list[tuple[str, str]] = []
    bg_seen: list[str] = []

    monkeypatch.setattr(_dispatch, "submit_response", lambda _resp: None)

    def sync_bg() -> None:
        bg_seen.append(req_var.get())

    async def first() -> BackgroundResponse:
        seen.append(("first_before", req_var.get()))
        req_var.set("req-1")
        return BackgroundResponse(content=b"one", background=sync_bg)

    async def second() -> bytes:
        seen.append(("second_before", req_var.get()))
        req_var.set("req-2")
        await asyncio.sleep(0)
        seen.append(("second_after", req_var.get()))
        return b"two"

    async def third() -> bytes:
        seen.append(("third_before", req_var.get()))
        return b"three"

    before = asyncio.all_tasks()
    with NativeSink():
        inline = drive_native_batch([(901, first(), 200), (902, second(), 200), (903, third(), 200)], loop_obj=loop)
        spawned = asyncio.all_tasks() - before
        if spawned:
            await asyncio.gather(*spawned)

    assert inline == 2
    assert req_var.get() == "ambient"
    assert bg_seen == ["req-1"]
    assert ("first_before", "ambient") in seen
    assert ("second_before", "ambient") in seen
    assert ("second_after", "req-2") in seen
    assert ("third_before", "ambient") in seen


async def test_drive_asgi_and_rsgi_isolate_sync_middleware_and_handlers() -> None:
    """Sync ASGI middleware __call__ and sync RSGI callables do not leak ContextVar values across requests."""
    init_transport()
    loop = asyncio.get_running_loop()
    req_var: contextvars.ContextVar[str] = contextvars.ContextVar("vtb_proto_req_var", default="ambient")
    asgi_seen: list[tuple[str, str]] = []

    class SyncMiddlewareAsgi:
        def __call__(self, scope: Any, _receive: Any, send: Any) -> Any:
            path = str(scope["path"])
            asgi_seen.append(("enter", f"{path}:{req_var.get()}"))
            req_var.set(f"asgi:{path}")

            async def _inner() -> None:
                asgi_seen.append(("coro_pre", f"{path}:{req_var.get()}"))
                if path == "/slow":
                    await asyncio.sleep(0)
                    asgi_seen.append(("coro_post", f"{path}:{req_var.get()}"))
                await send({"type": "http.response.start", "status": 200, "headers": []})
                await send({"type": "http.response.body", "body": b"ok"})

            return _inner()

    rsgi_seen: list[str] = []

    class SyncRsgiApp:
        def __rsgi__(self, scope: Any, protocol: Any) -> Any:
            path = str(scope.path)
            rsgi_seen.append(f"{path}:{req_var.get()}")
            req_var.set(f"rsgi:{path}")
            if path == "/r-slow":

                async def _slow_rsgi() -> None:
                    await asyncio.sleep(0)
                    rsgi_seen.append(f"{path}:post:{req_var.get()}")
                    protocol.write_bytes(200, [], b"ok")

                return _slow_rsgi()
            if path == "/r-err":
                msg = "boom after context mutation"
                raise RuntimeError(msg)
            protocol.write_bytes(200, [], b"ok")
            return None

    asgi_reqs = [
        Request.from_parts("GET", "/a", b"", request_id=911),
        Request.from_parts("GET", "/slow", b"", request_id=912),
        Request.from_parts("GET", "/b", b"", request_id=913),
    ]
    rsgi_reqs = [
        Request.from_parts("GET", "/r1", b"", request_id=921),
        Request.from_parts("GET", "/r-slow", b"", request_id=922),
        Request.from_parts("GET", "/r-err", b"", request_id=923),
        Request.from_parts("GET", "/r2", b"", request_id=924),
    ]

    before = asyncio.all_tasks()
    with NativeSink():
        drive_asgi_batch(SyncMiddlewareAsgi(), asgi_reqs, loop_obj=loop)
        drive_rsgi_batch(SyncRsgiApp(), rsgi_reqs, loop_obj=loop)
        spawned = asyncio.all_tasks() - before
        if spawned:
            await asyncio.gather(*spawned)

    assert req_var.get() == "ambient"
    assert ("enter", "/a:ambient") in asgi_seen
    assert ("coro_pre", "/a:asgi:/a") in asgi_seen
    assert ("enter", "/slow:ambient") in asgi_seen
    assert ("coro_post", "/slow:asgi:/slow") in asgi_seen
    assert ("enter", "/b:ambient") in asgi_seen
    assert "/r1:ambient" in rsgi_seen
    assert "/r-slow:ambient" in rsgi_seen
    assert "/r-slow:post:rsgi:/r-slow" in rsgi_seen
    assert "/r-err:ambient" in rsgi_seen
    assert "/r2:ambient" in rsgi_seen


@pytest.mark.parametrize("factory_kind", ["two-arg", "eager-start"])
def test_drive_native_batch_supports_two_arg_task_factory_and_eager_start(factory_kind: str) -> None:
    """drive_native_batch preserves per-request context alongside custom loop task factories."""
    init_transport()
    req_var: contextvars.ContextVar[str] = contextvars.ContextVar(f"vtb_factory_{factory_kind}", default="ambient")
    observed: list[str] = []

    async def _run() -> None:
        loop = asyncio.get_running_loop()
        if factory_kind == "two-arg":
            loop.set_task_factory(lambda lp, coro: asyncio.Task(coro, loop=lp))
        else:
            loop.set_task_factory(lambda lp, coro, **kw: asyncio.Task(coro, loop=lp, eager_start=True, **kw))

        async def _handler(tag: str) -> bytes:
            req_var.set(tag)
            await asyncio.sleep(0)
            observed.append(req_var.get())
            return b"ok"

        before = asyncio.all_tasks()
        with NativeSink():
            drive_native_batch([(931, _handler("one"), 200), (932, _handler("two"), 200)], loop_obj=loop)
            spawned = asyncio.all_tasks() - before
            await asyncio.gather(*spawned)

    asyncio.run(_run())
    assert sorted(observed) == ["one", "two"]


async def test_drive_native_batch_stream_coro_preserves_request_context(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Deferred StreamCoro returned by special-return dispatch keeps handler context without leaking."""
    init_transport()
    loop = asyncio.get_running_loop()
    req_var: contextvars.ContextVar[str] = contextvars.ContextVar("vtb_stream_req_var", default="ambient")
    stream_seen: list[str] = []
    sibling_seen: list[str] = []

    monkeypatch.setattr(_dispatch, "submit_response", lambda _resp: None)

    async def _async_bg() -> None:
        stream_seen.append(f"pre:{req_var.get()}")
        await asyncio.sleep(0)
        stream_seen.append(f"post:{req_var.get()}")

    async def _streaming_handler() -> BackgroundResponse:
        req_var.set("stream-owner")
        return BackgroundResponse(content=b"ok", background=_async_bg)

    async def _sibling() -> bytes:
        sibling_seen.append(req_var.get())
        return b"ok"

    before = asyncio.all_tasks()
    with NativeSink():
        inline = drive_native_batch([(941, _streaming_handler(), 200), (942, _sibling(), 200)], loop_obj=loop)
        spawned = asyncio.all_tasks() - before
        await asyncio.gather(*spawned)

    assert inline == 1
    assert req_var.get() == "ambient"
    assert stream_seen == ["pre:stream-owner", "post:stream-owner"]
    assert sibling_seen == ["ambient"]
