"""Tests for vertebra.server._dispatch batch partitioning, execution, and Request lifecycle."""

import asyncio
import gc
import hashlib
import threading
import weakref
from collections.abc import AsyncIterator, Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from typing import Any, cast

import pytest

from tests.unit.server._server_doubles import _dispatch_collect, _make_request, _SubmitCollector
from vertebra._vertebra import RawJsonResponse, RawMsgPackResponse, Request, Response, init_transport
from vertebra.framework._app import Vertebra
from vertebra.framework._router import Router, get
from vertebra.framework.middleware._types import MiddlewareCallable, NextHandler
from vertebra.server import _dispatch, _responses
from vertebra.server import worker as worker_mod
from vertebra.server._discovery import DiscoveryDocument
from vertebra.server._dispatch import (
    _MOUNT_HANDLER_MASK,
    _WORKER_MW_BG_TASKS,
    _WORKER_MW_SPECIAL,
    DISCOVERY_HANDLER_ID,
    _compile_worker_middleware_pipeline,
    _run_worker_middleware_request,
    compile_flattened_mount_spec,
    dispatch_batch,
    partition_batch,
    shutdown_worker_executor,
    strip_mount_prefix,
)
from vertebra.server._exception_policy import ExceptionDispatchContext
from vertebra.server._handler_spec import compile_handler_table
from vertebra.server._loops import EventLoopPool
from vertebra.server._responses import _JSON_CONTENT_TYPE_COMPACT
from vertebra.server.worker import Worker


def test_partition_batch_sync_native_grouped() -> None:
    """Sync native handlers go to the sync_native group."""

    def sync_handler() -> dict[str, bool]:
        return {"ok": True}

    handlers = compile_handler_table({1: sync_handler})
    batch = [_make_request(handler_id=1, request_id=10)]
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
    batch = [_make_request(handler_id=2, request_id=20)]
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
    batch = [_make_request(handler_id=999, request_id=1, path="/nowhere")]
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
        _make_request(handler_id=1, request_id=100),
        _make_request(handler_id=2, request_id=200),
    ]
    raw_items: list[tuple[int, int, bytes, bytes | None]] = []

    def capture_raw(req_id: int, status: int, body: Any, headers: bytes | None = None) -> None:
        raw_items.append((req_id, status, bytes(body), headers))

    plan = partition_batch(batch, handlers, [])
    dispatch_batch(plan, [], None, submit=lambda _r: None, submit_raw=capture_raw)
    assert raw_items == [
        (100, 200, b'{"n":1}', _JSON_CONTENT_TYPE_COMPACT),
        (200, 200, b"hello", None),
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
        _make_request(handler_id=1, request_id=10),
        _make_request(handler_id=2, request_id=20),
    ]
    pool = EventLoopPool(size=2)
    try:
        plan = partition_batch(batch, handlers, [])
        results = _dispatch_collect(plan, pool=pool)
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
        _make_request(handler_id=2, request_id=1),
        _make_request(handler_id=999, request_id=2, path="/404"),
        _make_request(handler_id=1, request_id=3),
    ]
    plan = partition_batch(batch, handlers, [])
    results = _dispatch_collect(plan)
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
        _make_request(handler_id=1, request_id=10),
        _make_request(handler_id=2, request_id=20),
    ]
    plan = partition_batch(batch, handlers, [])
    results = _dispatch_collect(plan)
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
        _make_request(handler_id=1, request_id=10),
        _make_request(handler_id=2, request_id=20),
    ]
    plan = partition_batch(batch, handlers, [])
    results = _dispatch_collect(plan)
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
        dispatch_batch(plan, mounts, pool, submit=lambda _r: None)
        assert batches_seen == [[1, 2]]
    finally:
        pool.stop()


def test_dispatch_batch_wsgi_mount_runs_concurrently() -> None:
    """Multiple WSGI requests run via ThreadPoolExecutor when an executor is supplied."""
    caller_tid = threading.get_ident()
    threads_seen: set[int] = set()

    def mock_wsgi_adapter(req: Any) -> Response:
        threads_seen.add(threading.get_ident())
        return Response(status=200, body=b"wsgi-ok", request_id=req.request_id)

    mounts: list[tuple[str, Any, str]] = [("/legacy", mock_wsgi_adapter, "wsgi")]
    batch = [
        Request.from_parts("GET", "/legacy/a", request_id=1, handler_id=_MOUNT_HANDLER_MASK | 0),
        Request.from_parts("GET", "/legacy/b", request_id=2, handler_id=_MOUNT_HANDLER_MASK | 0),
    ]
    with ThreadPoolExecutor(max_workers=2) as executor:
        plan = partition_batch(batch, {}, mounts)
        results = _dispatch_collect(plan, mounts, executor=executor)
    by_id = {r.request_id: r for r in results}
    assert by_id[1].body == b"wsgi-ok"
    assert by_id[2].body == b"wsgi-ok"
    assert all(tid != caller_tid for tid in threads_seen)


def test_dispatch_batch_wsgi_mount_exception_returns_500() -> None:
    """A crashing WSGI mount returns 500 for that request."""

    def crashing_wsgi(req: Any) -> Response:
        raise RuntimeError("wsgi crash")

    mounts: list[tuple[str, Any, str]] = [("/legacy", crashing_wsgi, "wsgi")]
    batch = [Request.from_parts("GET", "/legacy/crash", request_id=7, handler_id=_MOUNT_HANDLER_MASK | 0)]
    plan = partition_batch(batch, {}, mounts)
    results = _dispatch_collect(plan, mounts)
    assert results[0].status == 500
    assert results[0].request_id == 7


def test_dispatch_batch_async_mode_spawns_and_submits_independently() -> None:
    """Fast async handlers submit before slow handlers complete."""
    collector = _SubmitCollector()

    async def slow_handler() -> str:
        await asyncio.sleep(0.05)
        return "slow"

    async def fast_handler() -> str:
        await asyncio.sleep(0)
        return "fast"

    handlers = compile_handler_table({1: slow_handler, 2: fast_handler})
    batch = [
        _make_request(handler_id=1, request_id=10),
        _make_request(handler_id=2, request_id=20),
    ]
    pool = EventLoopPool(size=1)
    try:
        plan = partition_batch(batch, handlers, [])
        dispatch_batch(
            plan,
            [],
            pool,
            submit=collector.append,
        )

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
    batch = [_make_request(handler_id=1, request_id=42)]
    pool = EventLoopPool(size=1)
    try:
        plan = partition_batch(batch, handlers, [])
        dispatch_batch(
            plan,
            [],
            pool,
            submit=submitted.append,
        )
        assert len(submitted) == 1
        assert submitted[0].request_id == 42
        assert submitted[0].body == b'{"ok":true}'
    finally:
        pool.stop()


def test_dispatch_batch_async_mode_unmatched_submits_404() -> None:
    """Unmatched requests submit 404 immediately."""
    submitted: list[Response] = []
    batch = [_make_request(handler_id=999, request_id=77, path="/missing")]
    pool = EventLoopPool(size=1)
    try:
        plan = partition_batch(batch, {}, [])
        dispatch_batch(
            plan,
            [],
            pool,
            submit=submitted.append,
        )
        assert len(submitted) == 1
        assert submitted[0].status == 404
        assert submitted[0].request_id == 77
    finally:
        pool.stop()


def test_dispatch_batch_async_mode_error_handler_invoked_on_exception() -> None:
    """Custom error_handler in ExceptionDispatchContext is called when an async handler raises."""
    collector = _SubmitCollector()

    async def failing() -> str:
        raise ValueError("bad input")

    def custom_err(request: Any, exc: Exception) -> Response:
        return Response(status=422, body=str(exc).encode(), request_id=request.request_id)

    handlers = compile_handler_table({1: failing})
    batch = [_make_request(handler_id=1, request_id=55)]
    pool = EventLoopPool(size=1)
    try:
        plan = partition_batch(batch, handlers, [])
        dispatch_batch(
            plan,
            [],
            pool,
            submit=collector.append,
            exception_context=ExceptionDispatchContext(error_handler=custom_err),
        )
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
    batch = [_make_request(handler_id=1, request_id=88)]
    plan = partition_batch(batch, handlers, [])
    results = _dispatch_collect(plan)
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
        single_results = _dispatch_collect(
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
        multi_results = _dispatch_collect(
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

    collector = _SubmitCollector()
    exec_spy = _CountingExecutor()
    pool = EventLoopPool(size=1)
    try:
        batch = [
            _make_request(handler_id=fast_id, request_id=101, path="/v1/fast"),
            _make_request(handler_id=block_id, request_id=102, path="/blocking"),
            _make_request(handler_id=router_id, request_id=103, path="/v1/slow"),
        ]
        plan = partition_batch(batch, compiled, [])
        dispatch_batch(
            plan,
            [],
            pool,
            submit=collector.append,
            executor=exec_spy,
        )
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

    raw_calls: list[tuple[int, int, bytes]] = []

    def capture_raw(req_id: int, status: int, body: Any, headers: Any = None) -> None:
        del headers
        raw_calls.append((req_id, status, bytes(body)))

    plan = partition_batch([req1, req2], handlers, [])
    dispatch_batch(
        plan,
        [],
        None,
        submit_raw=capture_raw,
    )
    assert raw_calls == [
        (910, 200, b"zero-copy-body"),
        (911, 200, b"mutable-bytes"),
    ]


def test_async_dispatch_unpins_request_before_await() -> None:
    """Async handlers that do not retain Request release their Request reference before suspending."""
    entered = threading.Event()
    release_gate: asyncio.Event | None = None
    loop_holder: list[asyncio.AbstractEventLoop] = []
    collector = _SubmitCollector()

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
        req = _make_request(handler_id=1, request_id=707)
        weak_req = weakref.ref(req)
        plan = partition_batch([req], compiled, [])
        dispatch_batch(
            plan,
            [],
            pool,
            submit=collector.append,
        )
        del req
        del plan
        assert entered.wait(timeout=2.0)
        gc.collect()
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
            seen_none_during_shutdown.append(_responses._WORKER_EXECUTOR is None)
            shutdown_waits.append(wait)
            super().shutdown(wait=wait, cancel_futures=cancel_futures)

    monkeypatch.setattr(_responses, "ThreadPoolExecutor", _TrackedExecutor)
    pool = EventLoopPool(size=1)
    try:
        if workload == "pure_async":
            collector = _SubmitCollector()

            async def async_route() -> bytes:
                return b"async-ok"

            compiled = compile_handler_table({1: async_route})
            for req_id in (1, 2, 3):
                plan = partition_batch([_make_request(handler_id=1, request_id=req_id)], compiled, [])
                dispatch_batch(
                    plan,
                    [],
                    pool,
                    submit=collector.append,
                )

            submitted = collector.wait_for(3)
            assert len(submitted) == 3
            assert created_kwargs == []
            assert shutdown_waits == []
        else:
            sync_collector = _SubmitCollector()
            app = Vertebra()

            @app.get("/work", sync_to_thread=True)
            def blocking_route() -> bytes:
                return b"sync-ok"

            compiled = compile_handler_table(app._handlers)
            handler_id = next(iter(compiled))
            for req_id in (10, 11, 12):
                plan = partition_batch(
                    [_make_request(handler_id=handler_id, request_id=req_id, path="/work")], compiled, []
                )
                dispatch_batch(
                    plan,
                    [],
                    pool,
                    submit=sync_collector.append,
                )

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


@pytest.fixture
def grpc_frames() -> Iterator[list[tuple[int, dict[bytes, bytes], bytes]]]:
    """Capture embedded stream frames as ``(flags, headers, body)``."""
    from vertebra._vertebra import _set_stream_sink

    init_transport()
    frames: list[tuple[int, dict[bytes, bytes], bytes]] = []

    def sink(_req_id: int, _status: int, flags: int, headers: list[tuple[bytes, bytes]], body: bytes) -> bool:
        frames.append((flags, dict(headers), body))
        return True

    _set_stream_sink(sink)
    yield frames
    _set_stream_sink(None)


def _drive_native(stream: Any, via_rust: bool) -> list[Response]:
    from vertebra._vertebra import drive_native_batch

    if not via_rust:

        def sync_handler() -> Any:
            return stream

        compiled = compile_handler_table({1: sync_handler})
        req = _make_request(handler_id=1, request_id=stream.request_id, path="/grpc")
        submitted: list[Response] = []
        dispatch_batch(partition_batch([req], compiled, []), [], None, submit=submitted.append)
        return submitted

    async def handler() -> Any:
        return stream

    assert drive_native_batch([(stream.request_id, handler())]) == 1
    return []


@pytest.mark.parametrize("via_rust", [True, False])
def test_dispatch_treats_grpc_response_stream_as_submitted(
    grpc_frames: list[tuple[int, dict[bytes, bytes], bytes]], via_rust: bool
) -> None:
    """A finished ``GrpcResponseStream`` return submits nothing more."""
    from vertebra._vertebra import GrpcResponseStream

    stream = GrpcResponseStream(4101)
    stream.reply(b"done")
    assert len(grpc_frames) == 2
    assert _drive_native(stream, via_rust) == []
    assert len(grpc_frames) == 2


@pytest.mark.parametrize("via_rust", [True, False])
def test_dispatch_finishes_unfinished_grpc_response_stream(
    grpc_frames: list[tuple[int, dict[bytes, bytes], bytes]], via_rust: bool
) -> None:
    """An unfinished ``GrpcResponseStream`` return ends with status 13 trailers."""
    from vertebra._vertebra import STREAM_FLAG_TRAILERS, GrpcResponseStream

    stream = GrpcResponseStream(4102)
    stream.send(b"partial")
    _drive_native(stream, via_rust)
    assert stream.finished
    flags, trailers, _body = grpc_frames[-1]
    assert flags & STREAM_FLAG_TRAILERS
    assert trailers == {b"grpc-status": b"13", b"grpc-message": b"handler%20returned%20an%20unfinished%20stream"}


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
    plan = partition_batch([_make_request(handler_id=1, request_id=701, path="/hello")], compiled, [])
    submitted: list[Response] = []

    with pytest.raises(RuntimeError, match="EventLoopPool scheduler"):
        dispatch_batch(plan, [], None, submit=submitted.append)

    with pytest.raises(RuntimeError, match="EventLoopPool scheduler"):
        dispatch_batch(plan, [], None, exception_context=ExceptionDispatchContext(debug=True))

    assert invoked == []
    assert submitted == []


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

    def mock_wsgi_mount(req: Request) -> Response:
        return Response(status=200, body=b"mount-ok", request_id=req.request_id)

    handlers = compile_handler_table({1: sync_handler, 2: async_handler})
    mounts: list[tuple[str, Any, str]] = [("/legacy", mock_wsgi_mount, "wsgi")]
    batch = [
        _make_request(handler_id=1, request_id=11, path="/sync"),
        _make_request(handler_id=2, request_id=12, path="/async"),
        _make_request(handler_id=999, request_id=13, path="/missing"),
        Request.from_parts("GET", "/legacy/item", request_id=14, handler_id=_MOUNT_HANDLER_MASK | 0),
    ]
    plan = partition_batch(batch, handlers, mounts)
    dispatch_ctx = ExceptionDispatchContext()
    collector = _SubmitCollector()
    pool = EventLoopPool(size=1)
    try:
        if use_precompiled:
            pipeline = _compile_worker_middleware_pipeline(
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
                submit=collector.append,
                exception_context=dispatch_ctx,
                app_middleware=None,
                app_middleware_pipeline=pipeline,
            )
        else:
            dispatch_batch(
                plan,
                mounts,
                pool,
                submit=collector.append,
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


def test_worker_process_batch_mixed_mount_reuses_precompiled_middleware_pipeline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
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

    def mock_wsgi_mount(req: Request) -> Response:
        return Response(status=200, body=b"mount-body", request_id=req.request_id)

    handlers_map: dict[int, Any] = {1: sync_handler, 2: async_handler}
    compiled = compile_handler_table(handlers_map)
    mounts: list[tuple[str, Any, str]] = [("/mounted", mock_wsgi_mount, "wsgi")]
    mount_lookup: dict[str, tuple[Any, str]] = {"/mounted": (mock_wsgi_mount, "wsgi")}
    worker = Worker(handlers_map, mounts=mounts)
    precompiled_pipeline = _compile_worker_middleware_pipeline(
        [precompiled_mw],
        compiled,
        worker._exception_context,
        None,
        contexts_premerged=False,
    )

    batch = [
        _make_request(handler_id=1, request_id=21, path="/sync"),
        _make_request(handler_id=2, request_id=22, path="/async"),
        _make_request(handler_id=999, request_id=23, path="/not-found"),
        Request.from_parts("GET", "/mounted/check", request_id=24, handler_id=_MOUNT_HANDLER_MASK | 0),
    ]
    collector = _SubmitCollector()
    monkeypatch.setattr(worker_mod, "submit_response", collector.append)
    pool = EventLoopPool(size=1)
    try:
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
    plan = partition_batch([_make_request(handler_id=1, request_id=31, path="/ok")], handlers, [])
    pipeline = _compile_worker_middleware_pipeline(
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

    submitted: list[Response] = []
    dispatch_batch(plan, (), submit=submitted.append)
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


@pytest.mark.anyio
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
        resolve_middlewares=lambda app: worker_mod._resolve_app_middlewares(app, rust_offload_active=False),
        build_exception_context=lambda app: worker_mod._build_exception_context(
            app, getattr(app, "error_handler", None)
        ),
    )
    pure_spec = compile_flattened_mount_spec(
        pure_entry,
        resolve_middlewares=lambda app: worker_mod._resolve_app_middlewares(app, rust_offload_active=False),
        build_exception_context=lambda app: worker_mod._build_exception_context(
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


@pytest.mark.anyio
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
        resolve_middlewares=lambda app: worker_mod._resolve_app_middlewares(app, rust_offload_active=False),
        build_exception_context=lambda app: worker_mod._build_exception_context(
            app, getattr(app, "error_handler", None)
        ),
    )
    req = Request.from_parts("GET", "/sub/stream", request_id=92, handler_id=flat_id, app=root)

    if with_root_pipeline:
        captured_frames: list[tuple[int, int, list[tuple[bytes, bytes]], bytes]] = []
        from vertebra._vertebra import _set_stream_sink

        init_transport()

        def sink(_req_id: int, status: int, flags: int, headers: list[tuple[bytes, bytes]], body: bytes) -> bool:
            captured_frames.append((status, flags, headers, body))
            return True

        _set_stream_sink(sink)
        try:
            pipeline = _compile_worker_middleware_pipeline(
                [root_tag],
                {flat_id: spec},
                ExceptionDispatchContext(),
                None,
            )
            submitted: list[Response] = []
            await _run_worker_middleware_request(pipeline, req, ExceptionDispatchContext(), submitted.append)
        finally:
            _set_stream_sink(None)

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


@pytest.mark.anyio
async def test_compile_flattened_mount_spec_ancestor_exception_clears_worker_mw_contextvars() -> None:
    """When ancestor middleware raises, ``_WORKER_MW_SPECIAL`` and ``_WORKER_MW_BG_TASKS`` are cleared before exception handling."""

    class _BoomError(Exception):
        pass

    async def explode_after_populate(request: Request, call_next: NextHandler) -> Response:
        del request, call_next
        bg = _WORKER_MW_BG_TASKS.get()
        sp = _WORKER_MW_SPECIAL.get()
        if bg is not None:
            bg.append(lambda: None)
        if sp is not None:
            sp.append((Response(200, b"", None, 93), b"sentinel", 200))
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
        resolve_middlewares=lambda app: worker_mod._resolve_app_middlewares(app, rust_offload_active=False),
        build_exception_context=lambda app: worker_mod._build_exception_context(
            app, getattr(app, "error_handler", None)
        ),
    )

    bg_tasks: list[Any] = []
    special_slot: list[tuple[Response, Any, int]] = []
    bg_tok = _WORKER_MW_BG_TASKS.set(bg_tasks)
    sp_tok = _WORKER_MW_SPECIAL.set(special_slot)
    try:
        req = Request.from_parts("GET", "/sub/boom", request_id=93, handler_id=flat_id, app=root)
        response = await spec.invoker(req)
    finally:
        _WORKER_MW_SPECIAL.reset(sp_tok)
        _WORKER_MW_BG_TASKS.reset(bg_tok)

    assert isinstance(response, Response)
    assert response.status == 418
    assert bytes(response.body) == b"/boom"
    assert bg_tasks == []
    assert special_slot == []


def test_raw_response_dispatch_preserves_wire_bytes() -> None:
    def json_handler() -> RawJsonResponse:
        return RawJsonResponse(b'{ "id" : 1 }', status=202, headers={"x-handler": "sync"})

    async def pack_handler() -> RawMsgPackResponse:
        return RawMsgPackResponse(b"\x81\xa2id\x01", status=201, headers={"x-handler": "async"})

    handlers = compile_handler_table({1: json_handler, 2: pack_handler})
    batch = [_make_request(handler_id=i, request_id=i) for i in (1, 2)]
    sent = {response.request_id: response for response in _dispatch_collect(partition_batch(batch, handlers, []))}
    assert (sent[1].status, sent[1].body) == (202, b'{ "id" : 1 }')
    assert (sent[2].status, sent[2].body) == (201, b"\x81\xa2id\x01")
    assert dict(sent[1].headers) == {b"x-handler": b"sync", b"content-type": b"application/json"}
    assert dict(sent[2].headers) == {b"x-handler": b"async", b"content-type": b"application/x-msgpack"}


@pytest.mark.parametrize("data", [(404, "message"), (400, {}, object()), (700, [], b"invalid"), (True, {}, "flag")])
def test_data_tuple_does_not_override_route_status(data: tuple[Any, ...]) -> None:
    assert _responses._direct_submit_status(data, 201) == 201
