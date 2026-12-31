"""Micro-benchmarks for Vertebra hot-path primitives and imports."""

import argparse
import asyncio
import hashlib
import importlib
import math
import os
import platform
import statistics
import struct
import subprocess
import sys
import tempfile
import threading
import time
import tracemalloc
from collections.abc import Awaitable, Callable, Coroutine
from pathlib import Path
from typing import Annotated, Any, Final, Protocol, cast

import msgspec

from tools.benchmarks.provider_stream import benchmark_provider_stream
from vertebra._vertebra import LeaseBroker, Request, Response, init_transport
from vertebra._vertebra._testing import TestResponseSink
from vertebra.cache import SyncCacheStore
from vertebra.di import Dependency, Provider
from vertebra.extensions.starlette.fastpath import DirectRouteDispatcher as StarletteDirectRouteDispatcher
from vertebra.framework.app import Vertebra
from vertebra.framework.params import HeaderParameter, PathParameter, QueryParameter
from vertebra.framework.realtime.live import LiveState, LiveStateRoom
from vertebra.framework.routing.router import get
from vertebra.framework.security import Principal, SecurityContext, SecurityPlugin
from vertebra.server.dispatch.batch import dispatch_batch, partition_batch
from vertebra.server.dispatch.handlers import compile_handler_table
from vertebra.server.loops import EventLoopPool
from vertebra.server.protocols.asgi.runner import AsgiRunner
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import decode_json, encode_json_bytes, format_json

_STARLETTE_APPLICATIONS = import_optional("starlette.applications")
_STARLETTE_RESPONSES = import_optional("starlette.responses")
_STARLETTE_ROUTING = import_optional("starlette.routing")


class MicroBenchSample(msgspec.Struct, frozen=True, gc=False):
    """Measured performance metrics for a single micro-benchmark."""

    name: str
    iterations: int
    median_ns: float
    p99_ns: float
    ops_per_sec: float
    peak_memory_kib: float | None = None


class ArrowPipelineBenchResult(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Throughput and peak-memory comparison for direct streaming vs buffered Arrow writes."""

    format_hint: str
    rows: int
    payload_bytes: int
    direct: MicroBenchSample
    buffered: MicroBenchSample


class ArrowIpcWorkloadBenchResult(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Open and full-iteration latency metrics for one Arrow IPC stream workload."""

    workload: str
    batches: int
    rows_per_batch: int
    columns: int
    payload_bytes: int
    open_sample: MicroBenchSample
    iterate_sample: MicroBenchSample


class ArrowIpcBenchResult(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Combined Arrow IPC stream benchmarks across tiny-batch and large-batch shapes."""

    tiny_batches: ArrowIpcWorkloadBenchResult
    large_batches: ArrowIpcWorkloadBenchResult


class AsyncBridgeProbeSample(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Per-operation async bridge metrics for one backend, workload, and concurrency mode.

    ``wall_ns`` and ``cpu_ns`` store mean nanoseconds per operation measured across ``iterations``.
    ``cpu_ns`` uses ``time.thread_time_ns()`` on the event-loop thread.
    """

    backend: str
    workload: str
    mode: str
    status: str = "ok"
    iterations: int = 0
    wall_ns: float | None = None
    cpu_ns: float | None = None
    ops_per_sec: float | None = None
    thread_count: int | None = None
    vtb_rt_thread_count: int | None = None
    fd_count: int | None = None
    eventpoll_count: int | None = None
    eventfd_count: int | None = None
    detail: str | None = None


class AsyncBridgeProbeResult(msgspec.Struct, frozen=True, kw_only=True):
    """Aggregated async bridge probe output across isolated loop-backend subprocesses."""

    timestamp: str
    python_version: str
    platform: str
    iterations: int
    backend_status: dict[str, str]
    backend_loop_class: dict[str, str]
    samples: list[AsyncBridgeProbeSample]


class MicroBenchSuiteResult(msgspec.Struct, frozen=True, gc=False):
    """Aggregated suite result containing all micro samples and import timings."""

    samples: dict[str, MicroBenchSample]
    import_ms: dict[str, float]
    timestamp: str
    arrow_storage: ArrowPipelineBenchResult | None = None
    arrow_ipc: ArrowIpcBenchResult | None = None


def _time_callable(
    fn: Callable[[], None],
    *,
    iterations: int = 1000,
    rounds: int = 5,
    warmup_rounds: int = 2,
) -> tuple[float, float, float]:
    """Execute warmup and timed rounds for a callable, returning median_ns, p99_ns, and ops_per_sec."""
    for _ in range(warmup_rounds):
        for _ in range(iterations):
            fn()

    round_durations_ns: list[float] = []
    for _ in range(rounds):
        start = time.perf_counter_ns()
        for _ in range(iterations):
            fn()
        elapsed = time.perf_counter_ns() - start
        round_durations_ns.append(elapsed / iterations)

    sorted_durations = sorted(round_durations_ns)
    median_ns = statistics.median(sorted_durations)
    p99_idx = max(0, math.ceil(len(sorted_durations) * 0.99) - 1)
    p99_ns = sorted_durations[p99_idx]
    ops_per_sec = 1_000_000_000.0 / median_ns if median_ns > 0 else 0.0

    return median_ns, p99_ns, ops_per_sec


def benchmark_request_headers_materialization(iterations: int = 2000) -> MicroBenchSample:
    """Benchmark Request.headers materialization on a 16-header native request."""
    pairs = [(f"x-custom-header-{i}", f"custom-header-value-{i}") for i in range(16)]

    def run() -> None:
        req = Request.from_parts("GET", "/benchmark/headers", headers=pairs)
        _ = req.headers

    median_ns, p99_ns, ops_per_sec = _time_callable(run, iterations=iterations)
    return MicroBenchSample(
        name="request_headers_materialization",
        iterations=iterations,
        median_ns=median_ns,
        p99_ns=p99_ns,
        ops_per_sec=ops_per_sec,
    )


def benchmark_asgi_scope_build_and_copy(iterations: int = 2000) -> MicroBenchSample:
    """Benchmark AsgiScope construction, key lookup, and dict(scope) copy."""
    pairs = [(f"header-{i}", f"value-{i}") for i in range(8)]
    req = Request.from_parts("GET", "/api/v1/users", headers=pairs)

    def run() -> None:
        scope = req.asgi_scope()
        _ = scope["method"]
        _ = scope["path"]
        _ = scope["headers"]
        _ = dict(scope)

    median_ns, p99_ns, ops_per_sec = _time_callable(run, iterations=iterations)
    return MicroBenchSample(
        name="asgi_scope_build_and_copy",
        iterations=iterations,
        median_ns=median_ns,
        p99_ns=p99_ns,
        ops_per_sec=ops_per_sec,
    )


def benchmark_wsgi_environ_items(iterations: int = 2000) -> MicroBenchSample:
    """Benchmark WsgiEnviron construction and .items() materialization."""
    pairs = [(f"header-{i}", f"value-{i}") for i in range(8)]
    req = Request.from_parts("POST", "/wsgi/submit", headers=pairs)

    def run() -> None:
        environ = req.wsgi_environ()
        _ = environ.items()

    median_ns, p99_ns, ops_per_sec = _time_callable(run, iterations=iterations)
    return MicroBenchSample(
        name="wsgi_environ_items",
        iterations=iterations,
        median_ns=median_ns,
        p99_ns=p99_ns,
        ops_per_sec=ops_per_sec,
    )


def benchmark_rsgi_scope_build(iterations: int = 2000) -> MicroBenchSample:
    """Benchmark RsgiScope construction and attribute reads."""
    pairs = [(f"header-{i}", f"value-{i}") for i in range(8)]
    req = Request.from_parts("GET", "/rsgi/stream", headers=pairs)

    def run() -> None:
        scope = req.rsgi_scope()
        _ = (scope.proto, scope.method, scope.path, scope.headers)

    median_ns, p99_ns, ops_per_sec = _time_callable(run, iterations=iterations)
    return MicroBenchSample(
        name="rsgi_scope_build",
        iterations=iterations,
        median_ns=median_ns,
        p99_ns=p99_ns,
        ops_per_sec=ops_per_sec,
    )


def benchmark_response_construct(iterations: int = 2000) -> MicroBenchSample:
    """Benchmark Response construction and to_bytes() serialization."""
    headers = [("content-type", "application/json"), ("cache-control", "no-cache")]
    body = b'{"status":"ok","message":"benchmark response payload"}'

    def run() -> None:
        resp = Response(status=200, headers=headers, body=body)
        _ = resp.to_bytes()

    median_ns, p99_ns, ops_per_sec = _time_callable(run, iterations=iterations)
    return MicroBenchSample(
        name="response_construct",
        iterations=iterations,
        median_ns=median_ns,
        p99_ns=p99_ns,
        ops_per_sec=ops_per_sec,
    )


def benchmark_serializers_msgpack_json(iterations: int = 2000) -> MicroBenchSample:
    """Benchmark encode_json_bytes / decode_json round-trip on a 1 KiB payload."""
    payload = {
        "status": "success",
        "entity_id": 12345678,
        "metadata": {
            "region": "us-east-1",
            "tier": "production",
            "cluster_nodes": [f"node-{i}.internal" for i in range(12)],
        },
        "description": "a" * 500,
    }

    def run() -> None:
        encoded = encode_json_bytes(payload)
        _ = decode_json(encoded)

    median_ns, p99_ns, ops_per_sec = _time_callable(run, iterations=iterations)
    return MicroBenchSample(
        name="serializers_msgpack_json",
        iterations=iterations,
        median_ns=median_ns,
        p99_ns=p99_ns,
        ops_per_sec=ops_per_sec,
    )


def benchmark_asgi_dispatch_batch(iterations: int = 2000) -> MicroBenchSample:
    """Benchmark AsgiRunner batch execution across 8 native ASGI requests."""
    requests = [
        Request.from_parts("GET", f"/api/v1/items/{i}", headers=[("accept", "application/json")]) for i in range(8)
    ]

    async def asgi_app(
        scope: Any,
        receive: Callable[[], Awaitable[dict[str, Any]]],
        send: Callable[[dict[str, Any]], Awaitable[None]],
    ) -> None:
        del scope, receive
        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": [(b"content-type", b"application/json")],
            }
        )
        await send(
            {
                "type": "http.response.body",
                "body": b'{"ok":true}',
                "more_body": False,
            }
        )

    runner = AsgiRunner(asgi_app)
    try:

        def run() -> None:
            _ = runner(requests)

        median_ns, p99_ns, ops_per_sec = _time_callable(run, iterations=iterations)
    finally:
        runner.close()

    return MicroBenchSample(
        name="asgi_dispatch_batch",
        iterations=iterations,
        median_ns=median_ns,
        p99_ns=p99_ns,
        ops_per_sec=ops_per_sec,
    )


def benchmark_dispatch_compiled_batch(iterations: int = 2000) -> MicroBenchSample:
    """Benchmark native sync batch dispatch using the native batch submit fast path over 8 requests."""
    init_transport()

    @get("/bench/sync/{item_id}")
    def sync_item() -> dict[str, Any]:
        return {"ok": True, "kind": "sync"}

    app = Vertebra(route_handlers=[sync_item])
    compiled_handlers = compile_handler_table(app._handlers)
    hid = next(iter(compiled_handlers))
    requests = [
        Request.from_parts(
            "GET",
            f"/bench/sync/{i}",
            request_id=i + 1,
            handler_id=hid,
            headers=[("accept", "application/json")],
        )
        for i in range(8)
    ]

    def run() -> None:
        plan = partition_batch(requests, compiled_handlers, ())
        dispatch_batch(plan, (), None)

    median_ns, p99_ns, ops_per_sec = _time_callable(run, iterations=iterations)
    return MicroBenchSample(
        name="dispatch_compiled_batch",
        iterations=iterations,
        median_ns=median_ns,
        p99_ns=p99_ns,
        ops_per_sec=ops_per_sec,
    )


def benchmark_dispatch_compiled_async_batch(iterations: int = 2000) -> MicroBenchSample:
    """Measure dispatch and native response collection for eight guarded async requests."""

    def allow_guard(_request: Request) -> bool:
        return True

    @get("/bench/async", guards=(allow_guard,))
    async def async_item() -> dict[str, Any]:
        return {"ok": True, "kind": "async"}

    app = Vertebra(route_handlers=[async_item])
    compiled_handlers = compile_handler_table(app._handlers)
    hid = next(iter(compiled_handlers))
    spec = compiled_handlers[hid]
    if spec.invoker.__name__ != "_invoke_compiled_async":
        msg = f"Expected _invoke_compiled_async invoker, got {spec.invoker.__name__!r}"
        raise RuntimeError(msg)

    requests = [
        Request.from_parts(
            "GET",
            "/bench/async",
            request_id=i + 1,
            handler_id=hid,
            headers=[("accept", "application/json")],
        )
        for i in range(8)
    ]
    pool = EventLoopPool(size=1)
    try:
        with TestResponseSink() as sink:

            def run() -> None:
                sink.clear()
                plan = partition_batch(requests, compiled_handlers, ())
                dispatch_batch(plan, (), pool)
                sink.wait_for(len(requests), timeout=5.0)

            median_ns, p99_ns, ops_per_sec = _time_callable(run, iterations=iterations)
    finally:
        pool.stop()

    return MicroBenchSample(
        name="dispatch_compiled_async_batch",
        iterations=iterations,
        median_ns=median_ns,
        p99_ns=p99_ns,
        ops_per_sec=ops_per_sec,
    )


def benchmark_params_extract_invoke(iterations: int = 2000) -> MicroBenchSample:
    """Benchmark compiled HandlerSpec invocation extracting path, query, and header parameters."""

    @get("/bench/items/{item_id}")
    def get_item(
        item_id: Annotated[int, PathParameter("item_id")],
        limit: Annotated[int, QueryParameter("limit")] = 10,
        x_tenant: Annotated[str, HeaderParameter("x-tenant")] = "default",
    ) -> dict[str, Any]:
        return {"item_id": item_id, "limit": limit, "tenant": x_tenant}

    app = Vertebra(route_handlers=[get_item])
    compiled_handlers = compile_handler_table(app._handlers)
    hid = next(iter(compiled_handlers))
    invoker = compiled_handlers[hid].invoker
    req = Request.from_parts(
        "GET",
        "/bench/items/42?limit=25",
        request_id=1,
        handler_id=hid,
        headers=[("x-tenant", "acme")],
        path_params={"item_id": "42"},
    )
    if invoker(req) != {"item_id": 42, "limit": 25, "tenant": "acme"}:
        msg = "params_extract_invoke returned unexpected payload"
        raise RuntimeError(msg)

    def run() -> None:
        _ = invoker(req)

    median_ns, p99_ns, ops_per_sec = _time_callable(run, iterations=iterations)
    return MicroBenchSample(
        name="params_extract_invoke",
        iterations=iterations,
        median_ns=median_ns,
        p99_ns=p99_ns,
        ops_per_sec=ops_per_sec,
    )


def benchmark_di_guard_invoke(iterations: int = 2000) -> MicroBenchSample:
    """Benchmark compiled HandlerSpec invocation with one guard and one request-scoped DI provider."""

    def provide_security_context() -> SecurityContext:
        return SecurityContext(principal=Principal(subject="bench-user"))

    def context_guard(ctx: SecurityContext) -> bool:
        return ctx.principal is not None and ctx.principal.subject == "bench-user"

    def provide_tenant(request: Request) -> str:
        return request.headers.get("x-tenant") or "default"

    @get("/bench/secure", guards=(context_guard,))
    def secure_endpoint(tenant: Annotated[str, Dependency("tenant")]) -> dict[str, str]:
        return {"tenant": tenant}

    app = Vertebra(
        route_handlers=[secure_endpoint],
        dependencies={"tenant": Provider(provide_tenant, scope="request", sync_to_thread=False)},
        plugins=[SecurityPlugin(security_context_provider=provide_security_context)],
    )
    compiled_handlers = compile_handler_table(app._handlers)
    hid = next(iter(compiled_handlers))
    invoker = compiled_handlers[hid].invoker
    req = Request.from_parts(
        "GET",
        "/bench/secure",
        request_id=1,
        handler_id=hid,
        headers=[("x-tenant", "acme")],
    )
    if invoker(req) != {"tenant": "acme"}:
        msg = "di_guard_invoke returned unexpected payload"
        raise RuntimeError(msg)

    def run() -> None:
        _ = invoker(req)

    median_ns, p99_ns, ops_per_sec = _time_callable(run, iterations=iterations)
    return MicroBenchSample(
        name="di_guard_invoke",
        iterations=iterations,
        median_ns=median_ns,
        p99_ns=p99_ns,
        ops_per_sec=ops_per_sec,
    )


def benchmark_host_fastpath_dispatch(iterations: int = 2000) -> MicroBenchSample:
    """Benchmark Starlette DirectRouteDispatcher.dispatch using Request.asgi_scope() on an opted-in route."""
    if _STARLETTE_APPLICATIONS is None or _STARLETTE_RESPONSES is None or _STARLETTE_ROUTING is None:
        msg = "starlette optional dependency is unavailable for host_fastpath_dispatch"
        raise RuntimeError(msg)

    starlette_cls = _STARLETTE_APPLICATIONS.Starlette
    route_cls = _STARLETTE_ROUTING.Route
    json_response_cls = _STARLETTE_RESPONSES.JSONResponse

    async def get_item(request: Any) -> Any:
        return json_response_cls({"item_id": request.path_params["item_id"], "ok": True})

    app = starlette_cls(routes=[route_cls("/items/{item_id}", get_item, methods=["GET"])])
    fastpath = StarletteDirectRouteDispatcher.from_app(app)
    req = Request.from_parts("GET", "/items/42", headers=[("accept", "application/json")])

    async def noop_receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def noop_send(_message: dict[str, Any]) -> None:
        return None

    loop = asyncio.new_event_loop()
    try:
        probe = loop.run_until_complete(fastpath.dispatch(req.asgi_scope(), noop_receive, noop_send))
        if probe is None or probe[0] != 200:
            msg = f"Starlette DirectRouteDispatcher.dispatch returned unexpected outcome: {probe!r}"
            raise RuntimeError(msg)

        def run() -> None:
            _ = loop.run_until_complete(fastpath.dispatch(req.asgi_scope(), noop_receive, noop_send))

        median_ns, p99_ns, ops_per_sec = _time_callable(run, iterations=iterations)
    finally:
        loop.close()

    return MicroBenchSample(
        name="host_fastpath_dispatch",
        iterations=iterations,
        median_ns=median_ns,
        p99_ns=p99_ns,
        ops_per_sec=ops_per_sec,
    )


def benchmark_host_fastpath_dispatch_prebuilt_scope(iterations: int = 2000) -> MicroBenchSample:
    """Benchmark Starlette DirectRouteDispatcher.dispatch reusing a pre-built AsgiScope."""
    if _STARLETTE_APPLICATIONS is None or _STARLETTE_RESPONSES is None or _STARLETTE_ROUTING is None:
        msg = "starlette optional dependency is unavailable for host_fastpath_dispatch_prebuilt_scope"
        raise RuntimeError(msg)

    starlette_cls = _STARLETTE_APPLICATIONS.Starlette
    route_cls = _STARLETTE_ROUTING.Route
    json_response_cls = _STARLETTE_RESPONSES.JSONResponse

    async def get_item(request: Any) -> Any:
        return json_response_cls({"item_id": request.path_params["item_id"], "ok": True})

    app = starlette_cls(routes=[route_cls("/items/{item_id}", get_item, methods=["GET"])])
    fastpath = StarletteDirectRouteDispatcher.from_app(app)
    req = Request.from_parts("GET", "/items/42", headers=[("accept", "application/json")])
    scope = req.asgi_scope()

    async def noop_receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def noop_send(_message: dict[str, Any]) -> None:
        return None

    loop = asyncio.new_event_loop()
    try:
        probe = loop.run_until_complete(fastpath.dispatch(scope, noop_receive, noop_send))
        if probe is None or probe[0] != 200:
            msg = f"Starlette DirectRouteDispatcher.dispatch returned unexpected outcome: {probe!r}"
            raise RuntimeError(msg)

        def run() -> None:
            _ = loop.run_until_complete(fastpath.dispatch(scope, noop_receive, noop_send))

        median_ns, p99_ns, ops_per_sec = _time_callable(run, iterations=iterations)
    finally:
        loop.close()

    return MicroBenchSample(
        name="host_fastpath_dispatch_prebuilt_scope",
        iterations=iterations,
        median_ns=median_ns,
        p99_ns=p99_ns,
        ops_per_sec=ops_per_sec,
    )


def benchmark_cache_memory_get_set(iterations: int = 2000) -> MicroBenchSample:
    """Benchmark SyncCacheStore in-memory set, get hit, and get miss cycle."""
    store = SyncCacheStore("memory://", capacity=256)
    payload = b'{"status":"cached","count":42}'
    try:
        store.set("bench:hit", payload, ttl=60.0)
        if store.get("bench:hit") != payload or store.get("bench:miss") is not None:
            msg = "SyncCacheStore memory hit/miss cycle returned unexpected result"
            raise RuntimeError(msg)

        def run() -> None:
            store.set("bench:hit", payload, ttl=60.0)
            _ = store.get("bench:hit")
            _ = store.get("bench:miss")

        median_ns, p99_ns, ops_per_sec = _time_callable(run, iterations=iterations)
    finally:
        store.close()

    return MicroBenchSample(
        name="cache_memory_get_set",
        iterations=iterations,
        median_ns=median_ns,
        p99_ns=p99_ns,
        ops_per_sec=ops_per_sec,
    )


def benchmark_broker_lease_checkout(iterations: int = 2000) -> MicroBenchSample:
    """Benchmark LeaseBroker shared-memory lease acquire and release checkout cycle."""
    broker = LeaseBroker(pool_size=8, max_overflow=4, stmt_capacity=16)
    worker_pid = os.getpid()
    try:
        probe = broker.acquire(worker_pid)
        if probe is None or not broker.release(probe.slot_index, probe.generation):
            msg = "LeaseBroker acquire/release checkout failed"
            raise RuntimeError(msg)

        def run() -> None:
            grant = broker.acquire(worker_pid)
            if grant is not None:
                broker.release(grant.slot_index, grant.generation)

        median_ns, p99_ns, ops_per_sec = _time_callable(run, iterations=iterations)
    finally:
        broker.unlink()

    return MicroBenchSample(
        name="broker_lease_checkout",
        iterations=iterations,
        median_ns=median_ns,
        p99_ns=p99_ns,
        ops_per_sec=ops_per_sec,
    )


class _BenchBoard(LiveState):
    """Single-counter LiveState used by the room broadcast micro-benchmarks."""

    count: int = 0


def _drive_ready[T](coro: Coroutine[Any, Any, T]) -> T:
    """Run a coroutine that never suspends to completion without an event loop.

    Raises:
        RuntimeError: If the coroutine suspends.
    """
    try:
        coro.send(None)
    except StopIteration as stop:
        result: T = stop.value
        return result
    coro.close()
    msg = "coroutine suspended during micro-benchmark"
    raise RuntimeError(msg)


async def _sink(channel: str, payload: bytes) -> None:
    """Discard a published LiveStateRoom frame without awaiting."""


def _bench_live_room_broadcast(room: LiveStateRoom, state: _BenchBoard, name: str, iterations: int) -> MicroBenchSample:
    """Time one counter mutation plus ``broadcast_pending`` on a prepared room."""
    state.count += 1
    if len(_drive_ready(room.broadcast_pending())) != 1:
        msg = f"{name} broadcast did not return exactly one frame"
        raise RuntimeError(msg)

    def run() -> None:
        state.count += 1
        _drive_ready(room.broadcast_pending())

    median_ns, p99_ns, ops_per_sec = _time_callable(run, iterations=iterations)
    return MicroBenchSample(
        name=name,
        iterations=iterations,
        median_ns=median_ns,
        p99_ns=p99_ns,
        ops_per_sec=ops_per_sec,
    )


def benchmark_live_room_broadcast_unprojected(iterations: int = 2000) -> MicroBenchSample:
    """Benchmark one field mutation plus broadcast_pending on an unprojected LiveStateRoom."""
    state = _BenchBoard()
    room = LiveStateRoom("bench", state, publish_fn=_sink)
    return _bench_live_room_broadcast(room, state, "live_room_broadcast_unprojected", iterations)


def benchmark_live_room_broadcast_projected(iterations: int = 2000) -> MicroBenchSample:
    """Benchmark one field mutation plus broadcast_pending across four projected visibility groups."""
    state = _BenchBoard()
    room = LiveStateRoom("bench", state, publish_fn=_sink, project_delta=lambda frame, _principal: frame)
    for index in range(4):
        room.attach_viewer(Principal(subject=f"viewer-{index}"))
    return _bench_live_room_broadcast(room, state, "live_room_broadcast_projected", iterations)


def _measure_peak_memory_kib(fn: Callable[[], None]) -> float:
    """Measure peak Python heap growth in KiB across a single execution of ``fn``."""
    already_tracing = tracemalloc.is_tracing()
    baseline_bytes = 0
    if already_tracing:
        baseline_bytes, _ = tracemalloc.get_traced_memory()
        tracemalloc.reset_peak()
    else:
        tracemalloc.start()
    try:
        fn()
        _, peak_bytes = tracemalloc.get_traced_memory()
    finally:
        if not already_tracing:
            tracemalloc.stop()
    return max(0.0, (peak_bytes - baseline_bytes) / 1024.0)


def _arrow_bench_extension(format_hint: str) -> str:
    """Return the storage key suffix matching ``format_hint``."""
    lowered = format_hint.strip().lower()
    if lowered == "parquet":
        return "parquet"
    if lowered == "csv":
        return "csv"
    return "ipc"


def _default_arrow_bench_table(pa: Any) -> Any:
    """Build a multi-batch ~25 MiB Arrow table exceeding the 8 MiB multipart buffer."""
    batch = pa.record_batch(
        [
            pa.array(range(256), type=pa.int64()),
            pa.array(["x" * 4096] * 256, type=pa.string()),
        ],
        names=["id", "payload"],
    )
    return pa.Table.from_batches([batch] * 24)


def benchmark_arrow_storage_pipeline(
    *,
    table: Any | None = None,
    format_hint: str = "parquet",
    iterations: int = 4,
    rounds: int = 3,
    warmup_rounds: int = 1,
    compression: str | None = None,
    write_options: dict[str, Any] | None = None,
) -> ArrowPipelineBenchResult | None:
    """Compare direct streaming ``SyncStoragePipeline.write_arrow`` against buffered ``encode_arrow_payload`` writes.

    Returns ``None`` cleanly when optional ``pyarrow``, ``sqlspec``, or native storage extras are unavailable.
    """
    pa = import_optional("pyarrow")
    if pa is None:
        return None
    if format_hint == "parquet" and import_optional("pyarrow.parquet") is None:
        return None
    if format_hint == "csv" and import_optional("pyarrow.csv") is None:
        return None
    pipeline_mod = import_optional("sqlspec.storage.pipeline")
    payload_mod = import_optional("sqlspec.storage._arrow_payload")
    native_storage = import_optional("vertebra.storage._native")
    if pipeline_mod is None or payload_mod is None or native_storage is None:
        return None
    sqlspec_storage = import_optional("vertebra.extensions.sqlspec.storage")
    if sqlspec_storage is None:
        return None

    bench_table = _default_arrow_bench_table(pa) if table is None else table
    ext = _arrow_bench_extension(format_hint)
    resolved_write_options: dict[str, Any] | None
    if write_options is not None:
        resolved_write_options = dict(write_options)
    elif format_hint == "parquet":
        resolved_write_options = {"row_group_size": 256, "use_dictionary": False}
    else:
        resolved_write_options = None

    with tempfile.TemporaryDirectory(prefix="vtb-arrow-bench-") as tmp_dir:
        registry = sqlspec_storage.ObjectStoreRegistry()
        sqlspec_storage.register_storage_alias(
            "bench",
            Path(tmp_dir).as_uri(),
            registry=registry,
            backend="vertebra",
        )
        backend = registry.get("bench")
        pipeline = pipeline_mod.SyncStoragePipeline(registry=registry)
        encode_arrow_payload = payload_mod.encode_arrow_payload
        direct_dest = f"alias://bench/direct.{ext}"
        buffered_key = f"buffered.{ext}"

        def run_direct() -> None:
            pipeline.write_arrow(
                bench_table,
                direct_dest,
                format_hint=format_hint,
                compression=compression,
                write_options=resolved_write_options,
                overwrite=True,
            )

        def run_buffered() -> None:
            payload = encode_arrow_payload(
                bench_table,
                format_hint,
                compression=compression,
                write_options=resolved_write_options,
            )
            backend.write_bytes_sync(buffered_key, payload, overwrite=True)

        direct_median_ns, direct_p99_ns, direct_ops = _time_callable(
            run_direct,
            iterations=iterations,
            rounds=rounds,
            warmup_rounds=warmup_rounds,
        )
        buffered_median_ns, buffered_p99_ns, buffered_ops = _time_callable(
            run_buffered,
            iterations=iterations,
            rounds=rounds,
            warmup_rounds=warmup_rounds,
        )

        if warmup_rounds == 0:
            run_direct()
            run_buffered()

        direct_peak_kib = _measure_peak_memory_kib(run_direct)
        buffered_peak_kib = _measure_peak_memory_kib(run_buffered)
        meta = backend.get_metadata_sync(f"direct.{ext}")
        payload_bytes = int(meta["size"])

    return ArrowPipelineBenchResult(
        format_hint=format_hint,
        rows=int(bench_table.num_rows),
        payload_bytes=payload_bytes,
        direct=MicroBenchSample(
            name="arrow_pipeline_direct_stream",
            iterations=iterations,
            median_ns=direct_median_ns,
            p99_ns=direct_p99_ns,
            ops_per_sec=direct_ops,
            peak_memory_kib=direct_peak_kib,
        ),
        buffered=MicroBenchSample(
            name="arrow_pipeline_buffered_bytes",
            iterations=iterations,
            median_ns=buffered_median_ns,
            p99_ns=buffered_p99_ns,
            ops_per_sec=buffered_ops,
            peak_memory_kib=buffered_peak_kib,
        ),
    )


def measure_import_statement_ms(statement: str, rounds: int = 5) -> float:
    """Measure warm subprocess import statement latency in milliseconds."""
    subprocess.run([sys.executable, "-c", statement], check=True)

    durations: list[float] = []
    for _ in range(rounds):
        start = time.perf_counter_ns()
        subprocess.run([sys.executable, "-c", statement], check=True)
        durations.append((time.perf_counter_ns() - start) / 1_000_000.0)

    return float(statistics.median(durations))


def measure_import_time_ms(module_name: str, rounds: int = 5) -> float:
    """Measure warm subprocess import time in milliseconds."""
    return measure_import_statement_ms(f"import {module_name}", rounds=rounds)


def benchmark_arrow_ipc_stream(
    *,
    tiny_batches: int = 2000,
    tiny_rows_per_batch: int = 8,
    large_batches: int = 20,
    large_rows_per_batch: int = 50_000,
    columns: int = 20,
    iterations: int = 5,
    rounds: int = 5,
    warmup_rounds: int = 1,
) -> ArrowIpcBenchResult | None:
    """Benchmark SHM ArrowCursor stream open and single-pass iteration across tiny and large batches."""
    pa = import_optional("pyarrow")
    native = import_optional("vertebra._vertebra")
    if pa is None or native is None:
        return None

    arrow_cursor_cls = native.ArrowCursor
    pid_hex = f"{os.getpid() & 0xFFFFF:x}"
    workloads = (
        ("tiny_2000x8x20", tiny_batches, tiny_rows_per_batch, 0),
        ("large_20x50000x20", large_batches, large_rows_per_batch, 1),
    )
    results: list[ArrowIpcWorkloadBenchResult] = []

    for workload_name, batches, rows_per_batch, idx in workloads:
        payload = _build_arrow_ipc_workload_bytes(
            pa,
            batches=batches,
            rows_per_batch=rows_per_batch,
            columns=columns,
        )
        segment_name = f"/vtb-ipc-{pid_hex}-{idx}"
        cursor = arrow_cursor_cls.write_ipc_to_shm(segment_name, payload)
        try:

            def run_open(target: Any = cursor) -> None:
                _ = target.__arrow_c_stream__()

            def run_iterate(target: Any = cursor, pa_mod: Any = pa) -> None:
                reader = pa_mod.RecordBatchReader.from_stream(target)
                for _batch in reader:
                    pass

            open_median, open_p99, open_ops = _time_callable(
                run_open,
                iterations=iterations,
                rounds=rounds,
                warmup_rounds=warmup_rounds,
            )
            iter_median, iter_p99, iter_ops = _time_callable(
                run_iterate,
                iterations=iterations,
                rounds=rounds,
                warmup_rounds=warmup_rounds,
            )
            results.append(
                ArrowIpcWorkloadBenchResult(
                    workload=workload_name,
                    batches=batches,
                    rows_per_batch=rows_per_batch,
                    columns=columns,
                    payload_bytes=len(payload),
                    open_sample=MicroBenchSample(
                        name=f"arrow_ipc_{workload_name}_open",
                        iterations=iterations,
                        median_ns=open_median,
                        p99_ns=open_p99,
                        ops_per_sec=open_ops,
                    ),
                    iterate_sample=MicroBenchSample(
                        name=f"arrow_ipc_{workload_name}_iterate",
                        iterations=iterations,
                        median_ns=iter_median,
                        p99_ns=iter_p99,
                        ops_per_sec=iter_ops,
                    ),
                )
            )
        finally:
            cursor.release()

    return ArrowIpcBenchResult(
        tiny_batches=results[0],
        large_batches=results[1],
    )


def benchmark_provider_stream_openai_chat(iterations: int = 2000) -> MicroBenchSample:
    """Loop-thread CPU per token for the ``openai_chat`` provider seam in ``blast`` mode.

    Runs three streams of 20,000 tokens, or 200 tokens for smoke runs below 100 iterations, and
    reports the median and slowest per-token cost.
    """
    tokens = 20_000 if iterations >= 100 else 200
    per_token_ns = sorted(
        benchmark_provider_stream(tokens=tokens, mode="blast", seam="provider", dialect="openai_chat").cpu_us_per_token
        * 1000.0
        for _ in range(3)
    )
    median_ns = statistics.median(per_token_ns)
    return MicroBenchSample(
        name="provider_stream_openai_chat",
        iterations=iterations,
        median_ns=median_ns,
        p99_ns=per_token_ns[-1],
        ops_per_sec=1_000_000_000.0 / median_ns if median_ns > 0 else 0.0,
    )


def run_all_micro_benchmarks(*, iterations: int = 2000) -> MicroBenchSuiteResult:
    """Execute all registered micro-benchmarks and import measurements."""
    samples: dict[str, MicroBenchSample] = {}

    benchmarks = (
        benchmark_request_headers_materialization,
        benchmark_asgi_scope_build_and_copy,
        benchmark_asgi_dispatch_batch,
        benchmark_dispatch_compiled_batch,
        benchmark_dispatch_compiled_async_batch,
        benchmark_params_extract_invoke,
        benchmark_di_guard_invoke,
        benchmark_host_fastpath_dispatch,
        benchmark_host_fastpath_dispatch_prebuilt_scope,
        benchmark_cache_memory_get_set,
        benchmark_broker_lease_checkout,
        benchmark_wsgi_environ_items,
        benchmark_rsgi_scope_build,
        benchmark_response_construct,
        benchmark_serializers_msgpack_json,
        benchmark_provider_stream_openai_chat,
        benchmark_live_room_broadcast_unprojected,
        benchmark_live_room_broadcast_projected,
    )

    for bench in benchmarks:
        sample = bench(iterations=iterations)
        samples[sample.name] = sample

    arrow_iterations = 1 if iterations < 10 else min(iterations, 4)
    arrow_rounds = 2 if iterations < 10 else 3
    arrow_storage = benchmark_arrow_storage_pipeline(
        iterations=arrow_iterations,
        rounds=arrow_rounds,
    )
    if iterations < 10:
        arrow_ipc = benchmark_arrow_ipc_stream(
            tiny_batches=8,
            large_batches=2,
            large_rows_per_batch=32,
            iterations=1,
            rounds=1,
            warmup_rounds=0,
        )
    else:
        arrow_ipc = benchmark_arrow_ipc_stream(
            iterations=arrow_iterations,
            rounds=arrow_rounds,
        )

    import_timings: dict[str, float] = {
        "import_vertebra_ms": measure_import_time_ms("vertebra"),
        "import_vertebra_framework_ms": measure_import_time_ms("vertebra.framework"),
        "import_vertebra_app_ms": measure_import_statement_ms("from vertebra import Vertebra, get"),
    }

    return MicroBenchSuiteResult(
        samples=samples,
        import_ms=import_timings,
        timestamp=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        arrow_storage=arrow_storage,
        arrow_ipc=arrow_ipc,
    )


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for running micro-benchmarks."""
    parser = argparse.ArgumentParser(description="Vertebra micro-benchmarks runner")
    parser.add_argument("--iterations", type=int, default=1000, help="Iterations per round")
    parser.add_argument("--json", action="store_true", help="Emit raw JSON")
    parser.add_argument(
        "--arrow-ipc-only",
        action="store_true",
        help="Run only the Arrow IPC stream open and iteration micro-benchmarks",
    )
    parser.add_argument(
        "--async-bridge-only",
        action="store_true",
        help="Run only the isolated per-backend async bridge probe suite",
    )
    parser.add_argument(
        "--loop-backends",
        type=str,
        default=",".join(_ASYNC_BRIDGE_BACKENDS),
        help="Comma-separated subset of asyncio,uvloop,zuvloop,rloop",
    )
    parser.add_argument(
        "--backend-timeout-s",
        type=float,
        default=30.0,
        help="Per-backend subprocess timeout in seconds",
    )
    parser.add_argument(
        "--async-bridge-worker",
        type=str,
        default=None,
        help=argparse.SUPPRESS,
    )
    parser.add_argument(
        "--require-release",
        action="store_true",
        help="Verify probed native extensions match release cdylibs before running",
    )
    parser.add_argument(
        "--output",
        type=str,
        default=None,
        help="Optional path to write JSON output (used with --async-bridge-only)",
    )
    args = parser.parse_args(argv)

    if args.require_release and args.async_bridge_worker is None:
        try:
            _verify_release_extensions(Path(__file__).resolve().parents[2])
        except RuntimeError as exc:
            sys.stderr.write(f"{exc}\n")
            return 2

    if args.async_bridge_worker is not None:
        worker_payload = _run_async_bridge_worker(args.async_bridge_worker, iterations=args.iterations)
        sys.stdout.write(format_json(msgspec.to_builtins(worker_payload)) + "\n")
        return 0

    if args.async_bridge_only:
        return _run_async_bridge_cli(args)

    if args.arrow_ipc_only:
        timestamp = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        arrow_ipc = benchmark_arrow_ipc_stream()
        if args.json:
            payload = {
                "timestamp": timestamp,
                "arrow_ipc": msgspec.to_builtins(arrow_ipc) if arrow_ipc is not None else None,
            }
            sys.stdout.write(format_json(payload, indent=2) + "\n")
        else:
            sys.stdout.write(f"=== Arrow IPC Stream Benchmarks ({timestamp}) ===\n")
            _write_arrow_ipc_summary(arrow_ipc)
        return 0

    suite = run_all_micro_benchmarks(iterations=args.iterations)

    if args.json:
        raw_dict = {
            "timestamp": suite.timestamp,
            "samples": {k: msgspec.to_builtins(v) for k, v in suite.samples.items()},
            "arrow_storage": msgspec.to_builtins(suite.arrow_storage) if suite.arrow_storage is not None else None,
            "arrow_ipc": msgspec.to_builtins(suite.arrow_ipc) if suite.arrow_ipc is not None else None,
            "import_ms": suite.import_ms,
        }
        sys.stdout.write(format_json(raw_dict, indent=2) + "\n")
    else:
        sys.stdout.write(f"=== Vertebra Micro-Benchmarks ({suite.timestamp}) ===\n\n")
        sys.stdout.write(f"{'Benchmark':<35} {'Ops/sec':>12} {'Median (ns)':>14} {'p99 (ns)':>12}\n")
        sys.stdout.write("-" * 75 + "\n")
        for sample in suite.samples.values():
            sys.stdout.write(
                f"{sample.name:<35} {sample.ops_per_sec:>12.0f} {sample.median_ns:>14.1f} {sample.p99_ns:>12.1f}\n"
            )
        sys.stdout.write("\n=== Arrow Storage Pipeline (Direct Streaming vs Buffered) ===\n")
        if suite.arrow_storage is None:
            sys.stdout.write("skipped (optional pyarrow/sqlspec/storage extras unavailable)\n")
        else:
            arrow = suite.arrow_storage
            sys.stdout.write(
                f"format={arrow.format_hint} rows={arrow.rows} payload={arrow.payload_bytes / 1024.0:.1f} KiB\n"
            )
            sys.stdout.write(
                f"{'Benchmark':<35} {'Ops/sec':>12} {'Median (ns)':>14} {'p99 (ns)':>12} {'Peak (KiB)':>12}\n"
            )
            sys.stdout.write("-" * 89 + "\n")
            for sample in (arrow.direct, arrow.buffered):
                peak_kib = 0.0 if sample.peak_memory_kib is None else sample.peak_memory_kib
                sys.stdout.write(
                    f"{sample.name:<35} {sample.ops_per_sec:>12.2f} "
                    f"{sample.median_ns:>14.1f} {sample.p99_ns:>12.1f} {peak_kib:>12.1f}\n"
                )
        sys.stdout.write("\n=== Arrow IPC Stream (Open vs Full Iteration) ===\n")
        _write_arrow_ipc_summary(suite.arrow_ipc)
        sys.stdout.write("\n=== Subprocess Warm Import Latencies ===\n")
        for mod, ms in suite.import_ms.items():
            sys.stdout.write(f"{mod:<35} {ms:>8.2f} ms\n")

    return 0


def _build_arrow_ipc_workload_bytes(
    pa: Any,
    *,
    batches: int,
    rows_per_batch: int,
    columns: int,
) -> bytes:
    """Serialize a multi-batch Arrow IPC stream with cycling scalar column types."""
    column_types = (pa.int64(), pa.float64(), pa.string(), pa.bool_(), pa.binary())
    fields = [pa.field(f"col_{i}", column_types[i % len(column_types)]) for i in range(columns)]
    schema = pa.schema(fields)
    arrays: list[Any] = []
    for i in range(columns):
        kind = i % len(column_types)
        if kind == 0:
            arrays.append(pa.array(range(rows_per_batch), type=pa.int64()))
        elif kind == 1:
            arrays.append(pa.array([float(r) * 0.5 for r in range(rows_per_batch)], type=pa.float64()))
        elif kind == 2:
            arrays.append(pa.array([f"val-{r % 64}" for r in range(rows_per_batch)], type=pa.string()))
        elif kind == 3:
            arrays.append(pa.array([(r & 1) == 0 for r in range(rows_per_batch)], type=pa.bool_()))
        else:
            arrays.append(pa.array([b"payload-bytes" for _ in range(rows_per_batch)], type=pa.binary()))
    batch = pa.RecordBatch.from_arrays(arrays, schema=schema)
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, schema) as writer:
        for _ in range(batches):
            writer.write_batch(batch)
    return bytes(sink.getvalue().to_pybytes())


def _write_arrow_ipc_summary(arrow_ipc: ArrowIpcBenchResult | None) -> None:
    """Render Arrow IPC benchmark results in plain text."""
    if arrow_ipc is None:
        sys.stdout.write("skipped (optional pyarrow or vertebra._vertebra unavailable)\n")
        return
    sys.stdout.write(f"{'Benchmark':<38} {'Ops/sec':>10} {'Median (ms)':>13} {'p99 (ms)':>11}\n")
    sys.stdout.write("-" * 76 + "\n")
    for workload in (arrow_ipc.tiny_batches, arrow_ipc.large_batches):
        sys.stdout.write(
            f"workload={workload.workload} batches={workload.batches} "
            f"rows_per_batch={workload.rows_per_batch} cols={workload.columns} "
            f"payload={workload.payload_bytes / 1024.0:.1f} KiB\n"
        )
        for sample in (workload.open_sample, workload.iterate_sample):
            sys.stdout.write(
                f"{sample.name:<38} {sample.ops_per_sec:>10.2f} "
                f"{sample.median_ns / 1_000_000.0:>13.3f} {sample.p99_ns / 1_000_000.0:>11.3f}\n"
            )


_ASYNC_BRIDGE_BACKENDS: Final[tuple[str, ...]] = ("asyncio", "uvloop", "zuvloop", "rloop")
_ASYNC_BRIDGE_MODES: Final[tuple[tuple[str, int], ...]] = (("seq", 1), ("burst64", 64))
_ASYNC_BRIDGE_WORKLOADS: Final[tuple[str, ...]] = (
    "future_call_soon",
    "run_in_executor_int",
    "storage_head_memory",
    "sqlite_select_1",
    "mixed_storage_sqlite",
    "duckdb_select_1",
    "mixed_storage_sqlite_duckdb",
)
_REQUIRED_RELEASE_EXTENSIONS: Final[tuple[tuple[str, str], ...]] = (
    ("vertebra._vertebra", "_vertebra"),
    ("vertebra.storage._native", "_storage"),
    ("vertebra.db.adapters.sqlite._native", "_sqlite"),
)
_OPTIONAL_RELEASE_EXTENSIONS: Final[tuple[tuple[str, str], ...]] = (("vertebra.db.adapters.duckdb._native", "_duckdb"),)


def _sha256_file(path: Path) -> str:
    """Compute the hexadecimal SHA-256 digest of a file."""
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def _find_release_cdylib(release_dir: Path, lib_stem: str) -> Path | None:
    """Locate the release cdylib matching ``lib_stem`` inside ``release_dir``."""
    candidates = [f"lib{lib_stem}{ext}" for ext in (".so", ".dylib", ".dll")]
    if sys.platform == "win32":
        candidates.append(f"{lib_stem}.dll")
    for name in candidates:
        candidate = release_dir / name
        if candidate.is_file():
            return candidate
    return None


def _read_elf_build_id(path: Path) -> bytes | None:
    """Read the GNU ELF build ID note from a 64-bit little-endian ELF binary."""
    with path.open("rb") as handle:
        header = handle.read(64)
        if len(header) < 64 or header[:6] != b"\x7fELF\x02\x01":
            return None
        phoff = struct.unpack_from("<Q", header, 32)[0]
        phentsize, phnum = struct.unpack_from("<HH", header, 54)
        if phentsize < 56 or phnum == 0:
            return None
        handle.seek(phoff)
        ph_table = handle.read(phentsize * phnum)
        for idx in range(phnum):
            offset = idx * phentsize
            if offset + 56 > len(ph_table):
                break
            p_type, _flags, p_offset, _vaddr, _paddr, p_filesz = struct.unpack_from("<IIQQQQ", ph_table, offset)
            if p_type != 4 or p_filesz == 0 or p_filesz > 1_048_576:
                continue
            handle.seek(p_offset)
            note_bytes = handle.read(p_filesz)
            pos = 0
            while pos + 12 <= len(note_bytes):
                namesz, descsz, ntype = struct.unpack_from("<III", note_bytes, pos)
                pos += 12
                name_end = pos + namesz
                desc_start = (name_end + 3) & ~3
                desc_end = desc_start + descsz
                if desc_end > len(note_bytes):
                    break
                if ntype == 3 and note_bytes[pos:name_end] == b"GNU\x00" and descsz > 0:
                    return note_bytes[desc_start:desc_end]
                pos = (desc_end + 3) & ~3
    return None


class _HasModuleFile(Protocol):
    """Structural protocol for imported modules exposing ``__file__``."""

    @property
    def __file__(self) -> str | os.PathLike[str] | None: ...


def _run_async_bridge_cli(args: argparse.Namespace) -> int:
    """Execute ``--async-bridge-only`` and render or save the JSON report."""
    backends = _parse_loop_backends(args.loop_backends)
    result = run_async_bridge_probes(
        backends=backends,
        iterations=args.iterations,
        timeout_s=args.backend_timeout_s,
    )
    encoded = format_json(msgspec.to_builtins(result), indent=2) + "\n"
    if args.output:
        out_path = Path(args.output)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(encoded, encoding="utf-8")
    if args.json:
        sys.stdout.write(encoded)
    else:
        _write_async_bridge_summary(result)
    return 0


def _verify_single_release_extension(
    module_name: str,
    lib_stem: str,
    module: _HasModuleFile,
    release_dir: Path,
) -> None:
    """Verify one imported native extension matches its release cdylib."""
    raw_file = module.__file__
    if not raw_file:
        msg = f"Release check failed for {module_name}: module has no __file__ (expected under {release_dir})"
        raise RuntimeError(msg)
    loaded_path = Path(str(raw_file))
    if not loaded_path.is_file():
        msg = f"Release check failed for {module_name}: loaded path {loaded_path} does not exist"
        raise RuntimeError(msg)
    expected_path = _find_release_cdylib(release_dir, lib_stem)
    if expected_path is None:
        expected_glob = release_dir / f"lib{lib_stem}.*"
        msg = (
            f"Release check failed for {module_name}: missing release cdylib at {expected_glob} (loaded {loaded_path})"
        )
        raise RuntimeError(msg)
    loaded_size = loaded_path.stat().st_size
    expected_size = expected_path.stat().st_size
    if sys.platform == "darwin":
        tolerance = max(262_144, int(expected_size * 0.05))
        if abs(loaded_size - expected_size) > tolerance:
            msg = (
                f"Release check failed for {module_name}: loaded {loaded_path} ({loaded_size} bytes) "
                f"does not match release {expected_path} ({expected_size} bytes)"
            )
            raise RuntimeError(msg)
        return
    if loaded_size == expected_size and _sha256_file(loaded_path) == _sha256_file(expected_path):
        return
    if sys.platform.startswith("linux"):
        loaded_id = _read_elf_build_id(loaded_path)
        expected_id = _read_elf_build_id(expected_path)
        if loaded_id is not None and loaded_id == expected_id:
            return
    msg = (
        f"Release check failed for {module_name}: loaded {loaded_path} ({loaded_size} bytes) "
        f"does not match release {expected_path} ({expected_size} bytes)"
    )
    raise RuntimeError(msg)


def _verify_release_extensions(repo_root: Path, *, target_dir: Path | None = None) -> None:
    """Verify probed native extensions match their compiled release cdylibs."""
    env_target = os.environ.get("CARGO_TARGET_DIR", "").strip()
    effective_target_dir = (
        target_dir
        if target_dir is not None
        else (Path(env_target) if env_target else repo_root / "src" / "rs" / "target")
    )
    release_dir = effective_target_dir / "release"
    for module_name, lib_stem in _REQUIRED_RELEASE_EXTENSIONS:
        module = importlib.import_module(module_name)
        _verify_single_release_extension(module_name, lib_stem, module, release_dir)
    for module_name, lib_stem in _OPTIONAL_RELEASE_EXTENSIONS:
        optional_module = import_optional(module_name)
        if optional_module is not None:
            _verify_single_release_extension(module_name, lib_stem, optional_module, release_dir)


def _parse_loop_backends(raw: str) -> tuple[str, ...]:
    """Parse and validate the comma-separated loop backend CLI option."""
    allowed = set(_ASYNC_BRIDGE_BACKENDS)
    parsed: list[str] = []
    for token in raw.split(","):
        cleaned = token.strip().lower()
        if not cleaned:
            continue
        if cleaned not in allowed:
            msg = f"Unsupported loop backend {cleaned!r}; choose from {', '.join(_ASYNC_BRIDGE_BACKENDS)}"
            raise SystemExit(msg)
        if cleaned not in parsed:
            parsed.append(cleaned)
    return tuple(parsed) if parsed else _ASYNC_BRIDGE_BACKENDS


def _inspect_process_counters() -> tuple[int, int | None, int | None, int | None, int | None]:
    """Return thread, ``vtb-`` thread, fd, eventpoll, and eventfd counts."""
    if not sys.platform.startswith("linux"):
        return (threading.active_count(), None, None, None, None)
    task_dir = Path("/proc/self/task")
    thread_count = 0
    vtb_count = 0
    for entry in task_dir.iterdir():
        thread_count += 1
        try:
            comm = (entry / "comm").read_text(encoding="utf-8", errors="replace").strip()
        except OSError:
            continue
        if comm.startswith("vtb-"):
            vtb_count += 1
    fd_dir = Path("/proc/self/fd")
    fd_count = 0
    eventpoll_count = 0
    eventfd_count = 0
    for entry in fd_dir.iterdir():
        fd_count += 1
        try:
            target = str(entry.readlink())
        except OSError:
            continue
        if target == "anon_inode:[eventpoll]":
            eventpoll_count += 1
        elif target == "anon_inode:[eventfd]":
            eventfd_count += 1
    return (thread_count, vtb_count, fd_count, eventpoll_count, eventfd_count)


def _resolve_backend_loop_factory(backend: str) -> Callable[[], asyncio.AbstractEventLoop] | None:
    """Return the loop factory callable for ``backend``, or ``None`` if unavailable."""
    if backend == "asyncio":
        return asyncio.new_event_loop
    module = import_optional(backend)
    if module is None:
        return None
    factory = getattr(module, "new_event_loop", None)
    if not callable(factory):
        return None
    return cast("Callable[[], asyncio.AbstractEventLoop]", factory)


def _make_unavailable_samples(backend: str, status: str, detail: str) -> list[AsyncBridgeProbeSample]:
    """Build placeholder samples for every workload and mode of a skipped or timed-out backend."""
    return [
        AsyncBridgeProbeSample(
            backend=backend,
            workload=workload,
            mode=mode,
            status=status,
            detail=detail,
        )
        for workload in _ASYNC_BRIDGE_WORKLOADS
        for mode, _ in _ASYNC_BRIDGE_MODES
    ]


async def _measure_async_workload(
    backend: str,
    workload: str,
    mode: str,
    concurrency: int,
    iterations: int,
    op: Callable[[], Awaitable[Any]],
) -> AsyncBridgeProbeSample:
    """Warm up and measure one async workload at the requested concurrency."""
    warmup_ops = min(16, max(1, iterations))
    if concurrency == 1:
        for _ in range(warmup_ops):
            await op()
        total_ops = max(1, iterations)
        t0 = time.perf_counter_ns()
        c0 = time.thread_time_ns()
        for _ in range(total_ops):
            await op()
        c1 = time.thread_time_ns()
        t1 = time.perf_counter_ns()
    else:
        await asyncio.gather(*(op() for _ in range(min(concurrency, warmup_ops))))
        batches = max(1, (iterations + concurrency - 1) // concurrency)
        total_ops = batches * concurrency
        t0 = time.perf_counter_ns()
        c0 = time.thread_time_ns()
        for _ in range(batches):
            await asyncio.gather(*(op() for _ in range(concurrency)))
        c1 = time.thread_time_ns()
        t1 = time.perf_counter_ns()
    wall_ns = (t1 - t0) / total_ops
    cpu_ns = (c1 - c0) / total_ops
    ops_per_sec = 1_000_000_000.0 / wall_ns if wall_ns > 0 else 0.0
    thread_count, vtb_count, fd_count, eventpoll_count, eventfd_count = _inspect_process_counters()
    return AsyncBridgeProbeSample(
        backend=backend,
        workload=workload,
        mode=mode,
        status="ok",
        iterations=total_ops,
        wall_ns=wall_ns,
        cpu_ns=cpu_ns,
        ops_per_sec=ops_per_sec,
        thread_count=thread_count,
        vtb_rt_thread_count=vtb_count,
        fd_count=fd_count,
        eventpoll_count=eventpoll_count,
        eventfd_count=eventfd_count,
    )


def _return_one() -> int:
    return 1


async def _run_async_bridge_suite_on_loop(
    backend: str,
    iterations: int,
) -> tuple[str, list[AsyncBridgeProbeSample]]:
    """Run all 7 async bridge workloads inside the active event loop."""
    loop = asyncio.get_running_loop()
    loop_class = f"{type(loop).__module__}.{type(loop).__qualname__}"

    store: Any = None
    sqlite_client: Any = None
    duckdb_client: Any = None
    store_checked = False
    sqlite_checked = False
    duckdb_checked = False

    async def _ensure_store() -> Any:
        nonlocal store, store_checked
        if not store_checked:
            store_checked = True
            storage_mod = import_optional("vertebra.storage._native")
            if storage_mod is not None:
                store = storage_mod.AsyncObjectStore("memory://")
                await store.put("probe", b"x")
        return store

    def _ensure_sqlite() -> Any:
        nonlocal sqlite_client, sqlite_checked
        if not sqlite_checked:
            sqlite_checked = True
            sqlite_mod = import_optional("vertebra.db.adapters.sqlite._native")
            if sqlite_mod is not None:
                sqlite_client = sqlite_mod.AsyncSQLiteClient(":memory:")
        return sqlite_client

    def _ensure_duckdb() -> Any:
        nonlocal duckdb_client, duckdb_checked
        if not duckdb_checked:
            duckdb_checked = True
            duckdb_mod = import_optional("vertebra.db.adapters.duckdb._native")
            if duckdb_mod is not None:
                duckdb_client = duckdb_mod.AsyncDuckDBClient(":memory:")
        return duckdb_client

    def future_call_soon() -> Awaitable[int]:
        fut: asyncio.Future[int] = loop.create_future()
        loop.call_soon(fut.set_result, 1)
        return fut

    def run_in_executor_int() -> Awaitable[int]:
        return loop.run_in_executor(None, _return_one)

    async def _resolve_op(workload: str) -> Callable[[], Awaitable[Any]] | None:
        if workload == "future_call_soon":
            return future_call_soon
        if workload == "run_in_executor_int":
            return run_in_executor_int
        if workload == "storage_head_memory":
            active_store = await _ensure_store()
            return (lambda: active_store.head("probe")) if active_store is not None else None
        if workload == "sqlite_select_1":
            active_sqlite = _ensure_sqlite()
            return (lambda: active_sqlite.fetch_value("SELECT 1")) if active_sqlite is not None else None
        if workload == "mixed_storage_sqlite":
            active_store = await _ensure_store()
            active_sqlite = _ensure_sqlite()
            if active_store is None or active_sqlite is None:
                return None

            async def _mixed_two() -> Any:
                await active_store.head("probe")
                return await active_sqlite.fetch_value("SELECT 1")

            return _mixed_two
        if workload == "duckdb_select_1":
            active_duckdb = _ensure_duckdb()
            return (lambda: active_duckdb.fetch_value("SELECT 1")) if active_duckdb is not None else None
        active_store = await _ensure_store()
        active_sqlite = _ensure_sqlite()
        active_duckdb = _ensure_duckdb()
        if active_store is None or active_sqlite is None or active_duckdb is None:
            return None

        async def _mixed_three() -> Any:
            await active_store.head("probe")
            await active_sqlite.fetch_value("SELECT 1")
            return await active_duckdb.fetch_value("SELECT 1")

        return _mixed_three

    try:
        samples: list[AsyncBridgeProbeSample] = []
        for workload in _ASYNC_BRIDGE_WORKLOADS:
            op = await _resolve_op(workload)
            if op is None:
                for mode, _ in _ASYNC_BRIDGE_MODES:
                    samples.append(
                        AsyncBridgeProbeSample(
                            backend=backend,
                            workload=workload,
                            mode=mode,
                            status="skipped",
                            detail="required native extension unavailable",
                        )
                    )
                continue
            for mode, concurrency in _ASYNC_BRIDGE_MODES:
                samples.append(await _measure_async_workload(backend, workload, mode, concurrency, iterations, op))
        return loop_class, samples
    finally:
        if duckdb_client is not None:
            await duckdb_client.close()
        if sqlite_client is not None:
            await sqlite_client.close()


def _run_async_bridge_worker(backend: str, *, iterations: int) -> AsyncBridgeProbeResult:
    """Execute one backend inside an isolated subprocess."""
    timestamp = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    factory = _resolve_backend_loop_factory(backend)
    if factory is None:
        return AsyncBridgeProbeResult(
            timestamp=timestamp,
            python_version=platform.python_version(),
            platform=sys.platform,
            iterations=iterations,
            backend_status={backend: "skipped"},
            backend_loop_class={},
            samples=_make_unavailable_samples(backend, "skipped", f"{backend} is not installed"),
        )
    loop_class, samples = asyncio.run(
        _run_async_bridge_suite_on_loop(backend, iterations),
        loop_factory=factory,
    )
    return AsyncBridgeProbeResult(
        timestamp=timestamp,
        python_version=platform.python_version(),
        platform=sys.platform,
        iterations=iterations,
        backend_status={backend: "ok"},
        backend_loop_class={backend: loop_class},
        samples=samples,
    )


def run_async_bridge_probes(
    *,
    backends: tuple[str, ...] = _ASYNC_BRIDGE_BACKENDS,
    iterations: int = 1000,
    timeout_s: float = 30.0,
) -> AsyncBridgeProbeResult:
    """Run async bridge probes for each requested backend in its own subprocess."""
    repo_root = Path(__file__).resolve().parents[2]
    backend_status: dict[str, str] = {}
    backend_loop_class: dict[str, str] = {}
    samples: list[AsyncBridgeProbeSample] = []
    for backend in backends:
        cmd = [
            sys.executable,
            "-m",
            "tools.benchmarks.micro",
            "--async-bridge-worker",
            backend,
            "--iterations",
            str(iterations),
        ]
        try:
            proc = subprocess.run(
                cmd,
                cwd=repo_root,
                capture_output=True,
                text=True,
                timeout=timeout_s,
                check=False,
            )
        except subprocess.TimeoutExpired:
            backend_status[backend] = "timeout"
            samples.extend(_make_unavailable_samples(backend, "timeout", f"exceeded {timeout_s}s timeout"))
            continue
        if proc.returncode != 0 or not proc.stdout.strip():
            detail = (proc.stderr or proc.stdout or f"exit code {proc.returncode}").strip()
            backend_status[backend] = "error"
            samples.extend(_make_unavailable_samples(backend, "error", detail))
            continue
        parsed = decode_json(proc.stdout.encode("utf-8"), type=AsyncBridgeProbeResult)
        backend_status.update(parsed.backend_status)
        backend_loop_class.update(parsed.backend_loop_class)
        samples.extend(parsed.samples)
    return AsyncBridgeProbeResult(
        timestamp=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        python_version=platform.python_version(),
        platform=sys.platform,
        iterations=iterations,
        backend_status=backend_status,
        backend_loop_class=backend_loop_class,
        samples=samples,
    )


def _write_async_bridge_summary(result: AsyncBridgeProbeResult) -> None:
    """Render async bridge probe results as a compact table."""
    sys.stdout.write(f"=== Async Bridge Probes ({result.timestamp}, Python {result.python_version}) ===\n")
    sys.stdout.write(
        f"{'Backend':<10} {'Workload':<29} {'Mode':<8} {'Status':<8} "
        f"{'Wall (ns)':>11} {'CPU (ns)':>11} {'Thr':>4} {'Vtb':>4} {'FD':>4} {'EP':>3} {'EFD':>3}\n"
    )
    sys.stdout.write("-" * 104 + "\n")
    for sample in result.samples:
        wall = f"{sample.wall_ns:>11.1f}" if sample.wall_ns is not None else f"{'-':>11}"
        cpu = f"{sample.cpu_ns:>11.1f}" if sample.cpu_ns is not None else f"{'-':>11}"
        thr = f"{sample.thread_count:>4}" if sample.thread_count is not None else f"{'-':>4}"
        vtb = f"{sample.vtb_rt_thread_count:>4}" if sample.vtb_rt_thread_count is not None else f"{'-':>4}"
        fds = f"{sample.fd_count:>4}" if sample.fd_count is not None else f"{'-':>4}"
        ep = f"{sample.eventpoll_count:>3}" if sample.eventpoll_count is not None else f"{'-':>3}"
        efd = f"{sample.eventfd_count:>3}" if sample.eventfd_count is not None else f"{'-':>3}"
        sys.stdout.write(
            f"{sample.backend:<10} {sample.workload:<29} {sample.mode:<8} {sample.status:<8} "
            f"{wall} {cpu} {thr} {vtb} {fds} {ep} {efd}\n"
        )


if __name__ == "__main__":
    raise SystemExit(main())
