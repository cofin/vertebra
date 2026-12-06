"""Tests for vertebra.server._dispatch, vertebra.server._loops, and vertebra.server.worker."""

import asyncio
import gc
import inspect
import os
import threading
import weakref
from collections.abc import AsyncIterator, Callable, Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from pathlib import Path
from typing import Annotated, Any, cast

import msgspec
import pytest

from vertebra._vertebra import Request, Response, init_transport
from vertebra.framework._app import Vertebra
from vertebra.framework._router import Controller, Router, get, handler_id, post
from vertebra.framework.di import (
    Dependency,
    DIContext,
    DIRegistrationError,
    MissingProviderError,
    Provider,
    TypeDependency,
)
from vertebra.framework.params import (
    FromCookie,
    FromHeader,
    FromQuery,
    HeaderParameter,
    JSONBody,
    MsgPackBody,
    ParamConflictError,
    QueryParameter,
    RequestBody,
)
from vertebra.framework.security import Principal, SecurityContext, requires_role
from vertebra.server import _dispatch, _guards, _responses, worker
from vertebra.server._asgi._runner import AsgiRunner
from vertebra.server._dispatch import (
    _MOUNT_HANDLER_MASK,
    _ZPAGES_HANDLER_ID,
    BatchDispatchPlan,
    dispatch_batch,
    get_worker_executor,
    partition_batch,
    shutdown_worker_executor,
)
from vertebra.server._exception_policy import ExceptionDispatchContext
from vertebra.server._gil_audit import is_free_threaded
from vertebra.server._handler_spec import compile_handler_spec, compile_handler_table
from vertebra.server._loops import _TASKZ_PROBE_TASK_NAME, EventLoopPool
from vertebra.server._mounts import _AsgiMountRunner, _instantiate_mount_runners
from vertebra.server._responses import _JSON_CONTENT_TYPE_COMPACT
from vertebra.server.platform import ZPagesRegistry
from vertebra.server.worker import Worker, WorkerStartupError, run_worker
from vertebra.telemetry.otel import EventLoopRecorder
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json, encode_json_bytes, encode_msgpack_bytes


def _make_request(
    handler_id: int = 1,
    request_id: int = 1,
    method: str = "GET",
    path: str = "/test",
    body: bytes | None = None,
    headers: dict[str, str] | None = None,
    query: str | None = None,
) -> Request:
    """Build a native Request via Request.from_parts for dispatch and worker tests."""
    full_path = f"{path}?{query}" if query else path
    header_pairs = list(headers.items()) if headers else None
    return Request.from_parts(
        method,
        full_path,
        body=body,
        request_id=request_id,
        handler_id=handler_id,
        headers=header_pairs,
    )


class _SubmitCollector:
    """Thread-safe submission collector using a condition variable instead of polling."""

    def __init__(self) -> None:
        self.items: list[Response] = []
        self._cond = threading.Condition()

    def append(self, response: Response) -> None:
        with self._cond:
            self.items.append(response)
            self._cond.notify_all()

    def wait_for(self, count: int, timeout: float = 2.0) -> list[Response]:
        with self._cond:
            if not self._cond.wait_for(lambda: len(self.items) >= count, timeout=timeout):
                msg = f"Timed out waiting for {count} submissions; got {len(self.items)}"
                raise TimeoutError(msg)
            return self.items


def _dispatch_collect(
    plan: BatchDispatchPlan,
    mounts: list[tuple[str, Any, str]] | None = None,
    *,
    pool: EventLoopPool | None = None,
    executor: ThreadPoolExecutor | None = None,
    exception_context: ExceptionDispatchContext | None = None,
) -> list[Response]:
    """Dispatch a plan asynchronously and wait for every expected response via _SubmitCollector."""
    expected = (
        len(plan.sync_native)
        + len(plan.sync_thread)
        + len(plan.async_native)
        + sum(len(entries) for entries in plan.mounts.values())
        + len(plan.unmatched)
    )
    collector = _SubmitCollector()
    needs_pool = bool(plan.async_native) or any(
        proto == "rsgi" for prefix, _adapter, proto in (mounts or ()) if prefix in plan.mounts
    )
    owned_pool = EventLoopPool(size=1) if (pool is None and needs_pool) else None
    active_pool = pool if pool is not None else owned_pool
    try:
        dispatch_batch(
            plan,
            mounts or [],
            active_pool,
            submit=collector.append,
            executor=executor,
            exception_context=exception_context,
        )
        return collector.wait_for(expected) if expected else []
    finally:
        if owned_pool is not None:
            owned_pool.stop()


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


def test_worker_and_dispatch_split_ownership() -> None:
    """Verify Worker/run_worker live in worker.py, dispatch in _dispatch.py, and legacy modules are gone."""
    server_dir = Path(worker.__file__).resolve().parent
    assert not (server_dir / "_native.py").exists()
    assert not (server_dir / "_runtime_tuning.py").exists()
    assert not hasattr(worker, "_HANDLER_LOOP")
    assert not hasattr(_dispatch, "_HANDLER_LOOP")
    assert Worker is not None
    assert callable(run_worker)
    assert callable(partition_batch)
    assert callable(dispatch_batch)
    assert BatchDispatchPlan is not None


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


def test_handler_spec_arg_resolver_no_params() -> None:
    def h() -> None:
        pass

    spec = compile_handler_spec(h)
    assert spec.arg_resolver is not None
    assert spec.arg_resolver(_make_request()) == ()


def test_handler_spec_arg_resolver_request_param() -> None:
    def h(request: Request) -> None:
        pass

    req = _make_request()
    spec = compile_handler_spec(h)
    assert spec.invoker is h
    assert spec.arg_resolver is not None
    assert spec.arg_resolver(req) == (req,)


def test_handler_spec_arg_resolver_body_and_request_params() -> None:
    def h(req: Request, body: RequestBody[bytes]) -> None:
        pass

    req = _make_request(method="POST", body=b"payload")
    spec = compile_handler_spec(h)
    assert spec.arg_resolver is not None
    assert spec.arg_resolver(req) == (req, b"payload")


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


def test_run_worker_exists_and_is_callable() -> None:
    assert callable(run_worker)


def test_is_free_threaded_returns_bool() -> None:
    result = is_free_threaded()
    assert isinstance(result, bool)


def test_run_worker_accepts_mounts_parameter() -> None:
    sig = inspect.signature(run_worker)
    assert "mounts" in sig.parameters
    assert sig.parameters["mounts"].default is None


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
    init_transport()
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
    w = Worker({1: h_bytes, 2: h_dict})
    try:
        single_dict_batch = [Request.from_parts("GET", "/json", b"", request_id=901, handler_id=2)]
        w._process_batch(
            single_dict_batch,
            compiled_handlers=compiled,
            mount_runners=[],
            mount_lookup={},
            all_sync_native=True,
            loop_pool=pool,
            executor=exec_spy,
        )
        assert dict_calls == 1
        assert exec_spy.submit_calls == 0

        multi_batch = [
            Request.from_parts("GET", "/b1", b"", request_id=902, handler_id=1),
            Request.from_parts("GET", "/b2", b"", request_id=903, handler_id=1),
            Request.from_parts("GET", "/j1", b"", request_id=904, handler_id=2),
        ]
        w._process_batch(
            multi_batch,
            compiled_handlers=compiled,
            mount_runners=[],
            mount_lookup={},
            all_sync_native=True,
            loop_pool=pool,
            executor=exec_spy,
        )
        assert dict_calls == 2
        assert exec_spy.submit_calls == 0
        assert all(tid == caller_tid for tid in seen_tids)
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


def test_worker_inline_event_loop_add_reader_drains_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    """Same-thread uvloop add_reader loop drains SHM batches on a single thread and honours max_batches."""
    init_transport()
    read_fd, write_fd = os.pipe()
    os.set_blocking(read_fd, False)
    seen_threads: list[int] = []
    pending_batches: list[list[Request]] = [
        [Request.from_parts("GET", "/a", b"", request_id=990, handler_id=1)],
    ]

    async def async_route() -> bytes:
        seen_threads.append(threading.get_ident())
        return b"inline-loop"

    monkeypatch.setattr(worker, "try_get_batch", lambda: pending_batches.pop(0) if pending_batches else None)
    monkeypatch.setattr(worker, "clear_request_notification", lambda: None)

    pool = EventLoopPool(size=1, inline_single_loop=True)
    w = Worker({1: async_route}, max_batches=1, batch_timeout_ms=10)
    compiled = compile_handler_table({1: async_route})
    try:
        os.write(write_fd, b"\x01")
        w._run_inline_event_loop(
            notify_fd=read_fd,
            timeout_sec=0.01,
            compiled_handlers=compiled,
            mount_runners=[],
            mount_lookup={},
            all_sync_native=False,
            single_root_asgi=None,
            single_root_rsgi=None,
            loop_pool=pool,
            executor=None,
        )
        assert seen_threads == [threading.get_ident()]
    finally:
        pool.stop()
        os.close(read_fd)
        os.close(write_fd)


def test_worker_process_batch_single_root_asgi_dispatches_via_fastpath_wrapper(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify Worker._process_batch passes single_root_asgi.dispatch_app so __vertebra_fastpath__ executes."""

    class _FakeFastPath:
        async def dispatch(self, *_args: Any, **_kwargs: Any) -> None:
            return None

        def wrap_asgi(self, fallback_app: Any) -> Any:
            async def _wrapped(scope: Any, receive: Any, send: Any) -> None:
                await fallback_app(scope, receive, send)

            return _wrapped

    class _RootAsgiApp:
        def __init__(self) -> None:
            self.__vertebra_fastpath__ = _FakeFastPath()

        async def __call__(self, _scope: Any, _receive: Any, send: Any) -> None:
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"ok", "more_body": False})

    class _RequestBatchStub:
        def __len__(self) -> int:
            return 1

        def __getitem__(self, _index: int) -> Request:
            return _make_request(handler_id=0)

    app = _RootAsgiApp()
    asgi_runner = AsgiRunner(app)
    captured_apps: list[Any] = []

    def _spy_drive_asgi_batch(target_app: Any, batch_obj: Any, **_kwargs: Any) -> None:
        _ = batch_obj
        captured_apps.append(target_app)

    monkeypatch.setattr(worker, "RequestBatch", _RequestBatchStub)
    monkeypatch.setattr(worker, "drive_asgi_batch", _spy_drive_asgi_batch)

    pool = EventLoopPool(size=1)
    w = Worker({}, mounts=[("/", asgi_runner, "asgi")])
    try:
        assert asgi_runner.dispatch_app is not app
        w._process_batch(
            _RequestBatchStub(),
            compiled_handlers={},
            mount_runners=[("/", asgi_runner, "asgi")],
            mount_lookup={"/": (asgi_runner, "asgi")},
            all_sync_native=False,
            single_root_asgi=asgi_runner,
            single_root_rsgi=None,
            loop_pool=pool,
            executor=None,
        )
        assert captured_apps == [asgi_runner.dispatch_app]
    finally:
        asgi_runner.close()
        pool.stop()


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
    batch = [_make_request(handler_id=handler_id("GET", "/"), path="/")]
    for app, expected in zip(apps, ("one", "two", "default"), strict=True):
        compiled = compile_handler_table(app._handlers)
        replies = _dispatch_collect(partition_batch(batch, compiled, []))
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
    batch = [_make_request(handler_id=handler_id("GET", path), path=path) for path in ("/", "/other")]
    replies = _dispatch_collect(partition_batch(batch, compiled, []))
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
    request = _make_request(handler_id=handler_id("GET", template), path="/outer/inner/items/42")
    replies = _dispatch_collect(partition_batch([request], compiled, []))
    assert decode_json(replies[0].body) == {"id": 42, "service": "outer"}
    assert guard_calls == ["app", "outer", "inner", "controller", "route", "handler"]

    guard_calls.clear()
    denied_request = _make_request(
        handler_id=handler_id("GET", template),
        path="/outer/inner/items/42",
        headers={"x-deny": "inner"},
    )
    replies = _dispatch_collect(partition_batch([denied_request], compiled, []))
    assert replies[0].status == 403
    assert guard_calls == ["app", "outer", "inner"]

    batch = [
        _make_request(handler_id=handler_id("GET", f"/{prefix}/{{item_id:int}}"), path=f"/{prefix}/7")
        for prefix in ("first", "second")
    ]
    replies = _dispatch_collect(partition_batch(batch, compiled, []))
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
            "principal": Provider(provide_principal, scope="request"),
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
        _make_request(
            handler_id=create_hid,
            request_id=1,
            method="POST",
            path="/orders/42",
            query="source=mobile",
            headers={"x-tenant": "eu", "Cookie": "session_id=s-99; theme=dark"},
            body=encode_json_bytes(_OrderInput(sku="SKU-7", qty=3)),
        ),
        _make_request(
            handler_id=msgpack_hid,
            request_id=2,
            method="POST",
            path="/orders/msgpack/77",
            headers={"x-trace": "tr-1"},
            body=encode_msgpack_bytes(_OrderInput(sku="MP-1", qty=5)),
        ),
        _make_request(
            handler_id=promoted_hid,
            request_id=3,
            method="GET",
            path="/orders/async-promoted/15",
        ),
        _make_request(
            handler_id=admin_hid,
            request_id=4,
            method="GET",
            path="/orders/admin",
            headers={"x-role": "guest"},
        ),
        _make_request(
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
    results = _dispatch_collect(plan)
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
        _make_request(handler_id=hid, request_id=1, path="/search", query="service=from-query"),
        _make_request(handler_id=hid, request_id=2, path="/search"),
    ]
    replies = _dispatch_collect(partition_batch(batch, compiled, []))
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
        dependencies={"tenant_label": Provider(provide_tenant_label, scope="request")},
    )
    compiled = compile_handler_table(app._handlers)
    hid = handler_id("GET", "/tenant")
    req = _make_request(handler_id=hid, request_id=1, path="/tenant", headers={"X-Tenant": "acme"})
    replies = _dispatch_collect(partition_batch([req], compiled, []))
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
        dependencies={"tenant_label": Provider(provide_tenant_label, scope="request")},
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
    denied_req = _make_request(handler_id=hid, request_id=1, path="/guarded", headers={"x-role": "guest"})
    replies = _dispatch_collect(partition_batch([denied_req], compiled, []))
    assert replies[0].status == 403
    assert teardown_events == ["enter", "exit"]

    unauth_app = Vertebra(route_handlers=[guarded])
    unauth_compiled = compile_handler_table(unauth_app._handlers)
    unauth_req = _make_request(handler_id=hid, request_id=2, path="/guarded")
    with DIContext(
        unauth_app.dependency_registry,
        "request",
        parent=unauth_app.dependency_context,
        seeds={Request: unauth_req},
        allow_lazy_seeds=True,
    ) as req_ctx:
        resolved = _guards._resolve_security_context_sync(req_ctx)
        assert resolved == SecurityContext(principal=None)
    unauth_replies = _dispatch_collect(partition_batch([unauth_req], unauth_compiled, []))
    assert unauth_replies[0].status == 403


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
        _make_request(
            handler_id=hid,
            request_id=1,
            method="POST",
            path="/items/9",
            query="limit=25",
            headers={"x-trace": "t-1", "Cookie": "session=s-7"},
            body=body,
        ),
        _make_request(
            handler_id=hid,
            request_id=2,
            method="POST",
            path="/items/9",
            query="limit=99",
            headers={"x-trace": "t-1", "Cookie": "session=s-7"},
            body=body,
        ),
    ]
    replies = _dispatch_collect(partition_batch(batch, compiled, []))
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
            "sync_dep": Provider(provide_sync, scope="request"),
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
        _make_request(handler_id=sync_inline_hid, request_id=1, path="/sync-inline"),
        _make_request(handler_id=sync_hid, request_id=2, path="/sync"),
        _make_request(handler_id=threaded_hid, request_id=3, path="/threaded"),
        _make_request(handler_id=async_hid, request_id=4, path="/async"),
    ]
    plan = partition_batch(batch, compiled, [])
    assert len(plan.sync_native) == 1
    assert len(plan.sync_thread) == 1
    assert len(plan.async_native) == 2
    replies = _dispatch_collect(plan)
    by_id = {r.request_id: r for r in replies}
    assert [decode_json(by_id[req_id].body) for req_id in (1, 2, 3, 4)] == [
        {"val": "sync-val"},
        {"val": "sync-val"},
        {"val": "threaded-val"},
        {"val": "async-val"},
    ]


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
    monkeypatch.setattr("vertebra.server._loops._SHARD_START_TIMEOUT_SECONDS", 0.05)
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
        responses = runner([_make_request(handler_id=99, request_id=7, path="/slow")])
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
        responses = runner([_make_request(handler_id=101, request_id=19, path="/hang")])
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
    monkeypatch.setattr("vertebra.server.worker.get_request_notify_fd", lambda: -1)
    monkeypatch.setattr("vertebra.server.worker.get_batch", lambda _timeout: [])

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
    monkeypatch.setattr("vertebra.server.worker.get_request_notify_fd", lambda: -1)
    monkeypatch.setattr("vertebra.server.worker.get_batch", lambda _timeout: [])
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
    monkeypatch.setattr("vertebra.server.worker.get_request_notify_fd", lambda: -1)
    monkeypatch.setattr("vertebra.server.worker.get_batch", lambda _timeout: [object()])
    monkeypatch.setattr(Worker, "_process_batch", lambda *_args, **_kwargs: None)

    async def stateless_asgi(scope: dict[str, Any], _receive: Any, _send: Any) -> None:
        if scope["type"] == "lifespan":
            msg = "lifespan not supported"
            raise NotImplementedError(msg)

    w = Worker({}, mounts=[("/stateless", stateless_asgi, "asgi")], max_batches=1)
    w.run()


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


@pytest.mark.parametrize("exit_mode", ["normal_loop_exit", "exception_exit"])
def test_worker_run_joins_worker_and_dispatch_executors_on_exit(
    monkeypatch: pytest.MonkeyPatch,
    exit_mode: str,
) -> None:
    """Worker.run calls shutdown(wait=True) for both its own executor and cached dispatch executor on exit."""
    shutdown_worker_executor(wait=True)
    worker_shutdowns: list[bool] = []
    dispatch_shutdowns: list[bool] = []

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
        return b"ok"

    monkeypatch.setattr(worker, "ThreadPoolExecutor", _WorkerTrackedExecutor)
    monkeypatch.setattr(_responses, "ThreadPoolExecutor", _DispatchTrackedExecutor)
    monkeypatch.setattr(worker, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(worker, "get_batch", lambda _timeout: [object()])

    def fake_process_batch(*_args: Any, **_kwargs: Any) -> None:
        get_worker_executor()
        if exit_mode == "exception_exit":
            msg = "batch exploded"
            raise RuntimeError(msg)

    monkeypatch.setattr(Worker, "_process_batch", fake_process_batch)

    w = Worker(app._handlers, max_batches=1, batch_timeout_ms=10)
    try:
        if exit_mode == "exception_exit":
            with pytest.raises(RuntimeError, match="batch exploded"):
                w.run()
        else:
            w.run()
        assert worker_shutdowns == [True]
        assert dispatch_shutdowns == [True]
        assert _responses._WORKER_EXECUTOR is None
    finally:
        shutdown_worker_executor(wait=True)


def test_zpages_handler_id_distinct_from_mount_mask() -> None:
    """Verify _ZPAGES_HANDLER_ID matches Rust ZPAGES_HANDLER_ID and never collides with mount masks."""
    assert _ZPAGES_HANDLER_ID == 0xFFFE_0000_0000_0001
    assert (_ZPAGES_HANDLER_ID & _MOUNT_HANDLER_MASK) != _MOUNT_HANDLER_MASK


def test_worker_process_batch_intercepts_zpages_before_all_sync_native(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify Worker._process_batch intercepts _ZPAGES_HANDLER_ID ahead of all_sync_native handlers."""
    called_handlers: list[int] = []

    def sync_handler() -> bytes:
        called_handlers.append(1)
        return b"ok"

    compiled = compile_handler_table({1: sync_handler})
    raw_submissions: list[tuple[int, int, bytes, bytes | None]] = []

    def fake_submit_response_raw(
        request_id: int,
        status: int,
        body: bytes,
        content_type: bytes | None = None,
    ) -> None:
        raw_submissions.append((request_id, status, body, content_type))

    monkeypatch.setattr(worker, "submit_response_raw", fake_submit_response_raw)
    zpages = ZPagesRegistry("sync-native-zpages")
    w = Worker({1: sync_handler}, zpages=zpages)
    pool = EventLoopPool(size=1, inline_single_loop=True)
    try:
        w._process_batch(
            [_make_request(handler_id=_ZPAGES_HANDLER_ID, request_id=41, path="/statusz")],
            compiled_handlers=compiled,
            mount_runners=[],
            mount_lookup={},
            all_sync_native=True,
            loop_pool=pool,
        )
    finally:
        pool.stop()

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
    """Verify Worker._process_batch intercepts _ZPAGES_HANDLER_ID ahead of single_root_{asgi,rsgi,wsgi}."""

    class _FakeRequestBatch(list[Any]):
        pass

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

    monkeypatch.setattr(worker, "RequestBatch", _FakeRequestBatch)
    monkeypatch.setattr(worker, "drive_asgi_batch", fail_driver("asgi"))
    monkeypatch.setattr(worker, "drive_rsgi_batch", fail_driver("rsgi"))
    monkeypatch.setattr(worker, "drive_wsgi_batch", fail_driver("wsgi"))
    monkeypatch.setattr(worker, "submit_response_raw", fake_submit_response_raw)

    zpages = ZPagesRegistry(f"single-root-{fastpath}")
    w = Worker({}, zpages=zpages)
    pool = EventLoopPool(size=1, inline_single_loop=True)
    sentinel_adapter: Any = object()
    try:
        w._process_batch(
            _FakeRequestBatch([_make_request(handler_id=_ZPAGES_HANDLER_ID, request_id=42, path="/statusz")]),
            compiled_handlers={},
            mount_runners=[],
            mount_lookup={},
            all_sync_native=False,
            loop_pool=pool,
            single_root_asgi=sentinel_adapter if fastpath == "asgi" else None,
            single_root_rsgi=sentinel_adapter if fastpath == "rsgi" else None,
            single_root_wsgi=sentinel_adapter if fastpath == "wsgi" else None,
        )
    finally:
        pool.stop()

    assert driver_calls == []
    assert len(raw_submissions) == 1
    req_id, status, body, content_type = raw_submissions[0]
    assert req_id == 42
    assert status == 200
    assert content_type == _JSON_CONTENT_TYPE_COMPACT
    assert decode_json(body)["service"] == f"single-root-{fastpath}"


def test_worker_handle_zpage_taskz_background_shard_pool_uses_async(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify /taskz on a multi-shard EventLoopPool runs asynchronously and excludes the probe task."""
    submitted = threading.Event()
    raw_submissions: list[tuple[int, int, bytes, bytes | None]] = []

    def fake_submit_response_raw(
        request_id: int,
        status: int,
        body: bytes,
        content_type: bytes | None = None,
    ) -> None:
        raw_submissions.append((request_id, status, body, content_type))
        submitted.set()

    monkeypatch.setattr(worker, "submit_response_raw", fake_submit_response_raw)
    zpages = ZPagesRegistry("sharded-taskz")
    w = Worker({}, zpages=zpages)
    pool = EventLoopPool(size=2)
    zpages.register_loop_pool("worker", pool)
    started = threading.Event()
    release = threading.Event()

    async def active_background_job() -> None:
        started.set()
        while not release.is_set():
            await asyncio.sleep(0.01)

    try:
        pool.spawn(active_background_job(), worker_index=0, name="shard-active-job")
        assert started.wait(timeout=2.0)

        w._handle_zpage_request(
            _make_request(handler_id=_ZPAGES_HANDLER_ID, request_id=55, path="/taskz"),
            pool,
        )
        assert submitted.wait(timeout=2.0)
    finally:
        release.set()
        pool.stop()

    assert len(raw_submissions) == 1
    req_id, status, body, content_type = raw_submissions[0]
    assert req_id == 55
    assert status == 200
    assert content_type == _JSON_CONTENT_TYPE_COMPACT
    payload = decode_json(body)
    task_names = {entry["task_name"] for entry in payload["tasks"]}
    assert "shard-active-job" in task_names
    assert _TASKZ_PROBE_TASK_NAME not in task_names


def test_worker_handle_zpage_taskz_inline_single_loop_uses_sync(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify /taskz on an inline single loop with no remote loops submits synchronously."""
    raw_submissions: list[tuple[int, int, bytes, bytes | None]] = []

    def fake_submit_response_raw(
        request_id: int,
        status: int,
        body: bytes,
        content_type: bytes | None = None,
    ) -> None:
        raw_submissions.append((request_id, status, body, content_type))

    monkeypatch.setattr(worker, "submit_response_raw", fake_submit_response_raw)
    zpages = ZPagesRegistry("inline-taskz")
    w = Worker({}, zpages=zpages)
    pool = EventLoopPool(size=1, inline_single_loop=True)
    zpages.register_loop_pool("worker", pool)
    try:
        w._handle_zpage_request(
            _make_request(handler_id=_ZPAGES_HANDLER_ID, request_id=56, path="/taskz"),
            pool,
        )
    finally:
        pool.stop()

    assert len(raw_submissions) == 1
    req_id, status, body, content_type = raw_submissions[0]
    assert req_id == 56
    assert status == 200
    assert content_type == _JSON_CONTENT_TYPE_COMPACT
    payload = decode_json(body)
    assert "worker.shard.0" in payload["loops"]


def test_worker_custom_loop_pool_name_exports_loop_telemetry_and_lazy_active_requests(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify loop_pool_name namespaces /taskz and /varz loop_telemetry with zero set_var calls in _process_batch."""
    app = Vertebra()

    @app.get("/ping")
    async def ping() -> bytes:
        return b"pong"

    recorder = EventLoopRecorder(emit_otel=False)
    zpages = ZPagesRegistry("named-worker")
    set_var_calls_during_batch: list[tuple[str, Any]] = []
    in_batch = False
    orig_set_var = ZPagesRegistry.set_var

    def tracked_set_var(self: ZPagesRegistry, name: str, value: Any) -> None:
        if in_batch:
            set_var_calls_during_batch.append((name, value))
        orig_set_var(self, name, value)

    monkeypatch.setattr(ZPagesRegistry, "set_var", tracked_set_var)
    monkeypatch.setattr(worker, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(
        worker,
        "get_batch",
        lambda _timeout: [_make_request(handler_id=1, request_id=10, path="/ping")],
    )
    monkeypatch.setattr(worker, "submit_response_raw", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(worker, "submit_response", lambda *_args, **_kwargs: None)

    captured_taskz: dict[str, Any] = {}
    captured_varz: dict[str, Any] = {}
    orig_process_batch = Worker._process_batch

    def wrapped_process_batch(self: Worker, batch: Any, **kwargs: Any) -> None:
        nonlocal in_batch
        in_batch = True
        try:
            orig_process_batch(self, batch, **kwargs)
        finally:
            in_batch = False
        captured_taskz.update(zpages.get_tasks_payload())
        captured_varz.update(zpages.get_vars_payload())

    monkeypatch.setattr(Worker, "_process_batch", wrapped_process_batch)

    w = Worker(
        app._handlers,
        zpages=zpages,
        loop_recorder=recorder,
        loop_pool_name="worker-2",
        max_batches=1,
        batch_timeout_ms=10,
    )
    w.run()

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

    monkeypatch.setattr(worker, "submit_response_raw", fake_submit_response_raw)
    zpages = ZPagesRegistry("broken-broker")
    zpages.register_broker("bad", broken_broker)
    w = Worker({}, zpages=zpages)
    pool = EventLoopPool(size=1, inline_single_loop=True)
    try:
        w._handle_zpage_request(
            _make_request(handler_id=_ZPAGES_HANDLER_ID, request_id=77, path="/brokerz"),
            pool,
        )
    finally:
        pool.stop()

    assert raw_submissions == [
        (77, 500, b'{"error":"zpages_internal_error"}', _JSON_CONTENT_TYPE_COMPACT),
    ]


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


def _drive_native(stream: Any, via_rust: bool) -> object:
    from vertebra._vertebra import drive_native_batch

    if not via_rust:
        return _dispatch._try_submit_native_special_return(stream, stream.request_id)

    async def handler() -> Any:
        return stream

    return drive_native_batch([(stream.request_id, handler())])


@pytest.mark.parametrize("via_rust", [True, False])
def test_dispatch_treats_grpc_response_stream_as_submitted(
    grpc_frames: list[tuple[int, dict[bytes, bytes], bytes]], via_rust: bool
) -> None:
    """A finished ``GrpcResponseStream`` return submits nothing more."""
    from vertebra._vertebra import GrpcResponseStream

    stream = GrpcResponseStream(4101)
    stream.reply(b"done")
    assert len(grpc_frames) == 2
    assert _drive_native(stream, via_rust) == 1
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
    w = Worker(app._handlers, app_obj=app)
    compiled = compile_handler_table(app._handlers, exception_context=w._exception_context)

    submitted_responses: list[Response] = []
    submitted_frames: list[tuple[int, int, int, Any, bytes]] = []
    monkeypatch.setattr(worker, "submit_response", submitted_responses.append)
    monkeypatch.setattr(worker, "submit_response_raw", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(
        _responses,
        "submit_stream_frame",
        lambda req_id, status, flags, headers, chunk: submitted_frames.append((req_id, status, flags, headers, chunk)),
    )

    pool = EventLoopPool(size=1, inline_single_loop=True)
    try:
        w._process_batch(
            [
                _make_request(handler_id=handler_id("GET", "/tuple"), request_id=501, path="/tuple"),
                _make_request(handler_id=handler_id("GET", "/stream"), request_id=502, path="/stream"),
            ],
            compiled_handlers=compiled,
            mount_runners=[],
            mount_lookup={},
            all_sync_native=True,
            loop_pool=pool,
            contexts_premerged=True,
        )
    finally:
        pool.stop()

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


def test_worker_setup_runtime_stops_loop_pool_on_setup_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    """Worker._setup_runtime stops newly created EventLoopPool shards if post-creation setup raises."""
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
    monkeypatch.setattr(worker, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(Worker, "_attach_loop_telemetry", fail_telemetry)

    w = Worker({1: async_handler})
    with pytest.raises(RuntimeError, match="telemetry attach failed"):
        w._setup_runtime()

    assert len(stopped_pools) == 1
    assert all(loop.is_closed() for loop in stopped_pools[0].loops)
