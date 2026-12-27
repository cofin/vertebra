"""Unit tests for server hot-path dispatch and free-threaded sharding."""

import array
import asyncio
import datetime
import decimal
import gc
import importlib
import importlib.util
import inspect
import logging
import math
import os
import socket
import struct
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextvars import ContextVar
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import msgspec
import pytest
from advanced_alchemy.types.file_object import FileObject

import vertebra
import vertebra.framework as vertebra_framework
import vertebra.server.worker as worker_mod
from tests.unit.shm_test_support import unique_shm_name
from vertebra._vertebra import (
    AsgiScope,
    Headers,
    Request,
    Response,
    SharedCache,
    VectorBatchView,
    drive_asgi_batch,
    drive_native_batch,
    drive_rsgi_batch,
    init_transport,
)
from vertebra._vertebra import TestResponseSink as NativeSink
from vertebra.di import DIRegistrationError
from vertebra.framework.frontend.htmx import HTMXResponse
from vertebra.framework.frontend.inertia import InertiaHttpResponse
from vertebra.framework.params import FromHeader, RequestBody
from vertebra.framework.queues.background import BackgroundResponse
from vertebra.server.dispatch import batch as _dispatch
from vertebra.server.dispatch.batch import dispatch_batch, partition_batch
from vertebra.server.dispatch.handlers import compile_handler_spec, compile_handler_table
from vertebra.server.gil_audit import GilAuditReport
from vertebra.server.loops import EventLoopPool
from vertebra.server.mounts.spec import _AsgiMountRunner, _instantiate_mount_runners
from vertebra.server.platform import SHMAllocationPolicy
from vertebra.server.protocols.asgi.queues import AsgiSend
from vertebra.server.protocols.asgi.runner import AsgiRunner
from vertebra.server.protocols.rsgi.adapter import RsgiAdapter
from vertebra.server.responses import _is_background_response
from vertebra.server.routing.direct import (
    PayloadTooLargeError,
    extract_scope_body_fast,
    wrap_asgi_fastpath,
)
from vertebra.server.worker import Worker
from vertebra.storage import AsyncObjectStore
from vertebra.utils.concurrency import (
    CapacityLimiter,
    PortalProvider,
    SyncLoopShardedResource,
    SyncPool,
    async_,
    run_,
)
from vertebra.utils.lifecycle import LameDuckController
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import decode_json, encode_json_bytes
from vertebra.utils.serializers._json import JSONSerializer


def _load_alchemy_storage_module() -> Any:
    """Load vertebra.extensions.alchemy.storage directly or via standard import."""
    try:
        return importlib.import_module("vertebra.extensions.alchemy.storage")
    except ImportError:
        storage_path = Path(__file__).resolve().parents[3] / "vertebra" / "extensions" / "alchemy" / "storage.py"
        spec = importlib.util.spec_from_file_location(
            "vertebra_alchemy_storage_isolated",
            storage_path,
        )
        assert spec is not None and spec.loader is not None
        mod = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = mod
        spec.loader.exec_module(mod)
        return mod


async def test_storage_and_alchemy_native_async_roundtrip(tmp_path: Path) -> None:
    """AsyncObjectStore and the Advanced Alchemy ObjectStoreBackend round-trip file payloads through native async I/O."""
    alchemy_storage_mod = _load_alchemy_storage_module()

    store = AsyncObjectStore("memory://")
    sample_file = tmp_path / "sample.bin"
    sample_file.write_bytes(b"zero-copy-payload-12345")

    put_res = await store.put_file("uploads/sample.bin", sample_file)
    assert put_res.size == 23

    view = await store.get_view("uploads/sample.bin")
    assert isinstance(view, memoryview)
    assert bytes(view) == b"zero-copy-payload-12345"

    backend = alchemy_storage_mod.ObjectStoreBackend(key="stage1_hotpath", store=store, prefix="attachments")
    attachment = FileObject(backend=backend, filename="doc.bin")
    saved = await backend.save_object_async(attachment, sample_file)
    assert saved.size == 23
    assert await backend.get_content_async("doc.bin") == b"zero-copy-payload-12345"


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


def test_shm_allocation_policy_and_scm_rights() -> None:
    """Verify SHMAllocationPolicy allocates anonymous SHM fds and transfers them via SCM_RIGHTS."""
    policy = SHMAllocationPolicy(prefer_memfd=True)
    fd, backend = policy.allocate_anonymous_shm_fd("ring-test", 4096)
    try:
        assert fd >= 0
        assert backend in {"memfd", "tmpfile"}
        sock_a, sock_b = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            SHMAllocationPolicy.send_fd(sock_a, fd)
            received_fd = SHMAllocationPolicy.recv_fd(sock_b)
            try:
                assert os.fstat(received_fd).st_size == 4096
            finally:
                os.close(received_fd)
        finally:
            sock_a.close()
            sock_b.close()
    finally:
        os.close(fd)


def test_asgi_event_loop_pool_sharded_mount_runners() -> None:
    """Verify EventLoopPool exposes loop shards and _instantiate_mount_runners shards ASGI mounts."""
    pool = EventLoopPool(size=2)
    try:
        assert len(pool.loops) == 2

        async def _dummy_asgi(scope: Any, receive: Any, send: Any) -> None:
            _ = (scope, receive)
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"ok"})

        mounts = _instantiate_mount_runners([("/api", _dummy_asgi, "asgi")], pool)
        assert len(mounts) == 1
        prefix, runner, proto = mounts[0]
        assert prefix == "/api"
        assert proto == "asgi"
        assert isinstance(runner, _AsgiMountRunner)
        assert type(runner).__name__ == "_AsgiMountRunner"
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
    stream_idx = 0

    async def oversized_stream() -> dict[str, Any]:
        nonlocal stream_idx
        stream_idx += 1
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


def test_worker_native_only_mixed_sync_async_bypasses_partition_batch(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify Worker.run native_only executes mixed sync and async routes without partition_batch."""
    import vertebra.server.worker as worker_mod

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
    monkeypatch.setattr(worker_mod.runtime, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(worker_mod.runtime, "resolve_loop_shards", lambda **_kwargs: 1)
    monkeypatch.setattr(worker_mod.runner, "get_batch", lambda _timeout: batch)
    monkeypatch.setattr(worker_mod.runner, "partition_batch", fail_partition)
    monkeypatch.setattr(worker_mod.runner, "submit_batch_raw", fake_submit_batch_raw)
    monkeypatch.setattr(worker_mod.runner, "drive_native_batch", fake_drive_native_batch)

    worker = Worker({1: sync_ok, 2: async_ok}, max_batches=1, batch_timeout_ms=10)
    worker.run()

    assert submitted_raw == [(101, 200, b"sync-ok"), (103, 404, b"not found")]
    assert driven_async == [(102, 200, b"async-ok")]


def test_inline_event_loop_splits_notify_clear_and_grace_yield(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify Worker.run inline event loop skips wakeup clear on call_soon turns and arms sleep when empty."""
    import vertebra.server.worker as worker_mod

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
    monkeypatch.setattr(worker_mod.runtime, "get_request_notify_fd", lambda: r_fd)
    monkeypatch.setattr(worker_mod.runtime, "resolve_loop_shards", lambda **_kwargs: 1)
    monkeypatch.setattr(worker_mod.runner, "try_get_batch", fake_try_get_batch)
    monkeypatch.setattr(worker_mod.runner, "cancel_and_clear_request_sleep", fake_clear)
    monkeypatch.setattr(worker_mod.runner, "cancel_request_sleep", fake_cancel)
    monkeypatch.setattr(worker_mod.runner, "prepare_request_sleep", fake_prepare)
    monkeypatch.setattr(worker_mod.runner, "submit_batch_raw", lambda items: processed_batches.append(len(items)))

    worker = Worker({1: lambda: b"ok", 2: async_dummy}, max_batches=10, stop_event=stop_event, batch_timeout_ms=50)
    try:
        worker.run()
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
    import vertebra.server.worker as worker_mod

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

    monkeypatch.setattr(worker_mod.runtime, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(worker_mod.runtime, "resolve_loop_shards", lambda **_kwargs: 1)
    monkeypatch.setattr(worker_mod.runner, "get_batch", fake_get_batch)
    monkeypatch.setattr(worker_mod.runner, "submit_response", fake_submit_response)

    worker = Worker({1: boom}, error_handler=custom_error_handler, stop_event=stop_event, batch_timeout_ms=10)
    worker.run()

    assert seen_paths == ["/failing-async"]
    assert len(submitted) == 1
    assert submitted[0].status == 418
    assert submitted[0].body == b"handled"


def test_inline_event_loop_on_notify_readable_clears_eventfd_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify Worker.run inline event loop invokes clear_request_notification on real reader wakeups."""
    import vertebra.server.worker as worker_mod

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

    monkeypatch.setattr(worker_mod.runtime, "get_request_notify_fd", lambda: r_fd)
    monkeypatch.setattr(worker_mod.runtime, "resolve_loop_shards", lambda **_kwargs: 1)
    monkeypatch.setattr(worker_mod.runner, "try_get_batch", fake_try_get_batch)
    monkeypatch.setattr(worker_mod.runner, "cancel_and_clear_request_sleep", fake_clear)
    monkeypatch.setattr(worker_mod.runner, "cancel_request_sleep", lambda: None)
    monkeypatch.setattr(worker_mod.runner, "prepare_request_sleep", fake_prepare)
    monkeypatch.setattr(worker_mod.runner, "submit_batch_raw", lambda items: processed_batches.append(len(items)))

    worker = Worker({1: lambda: b"ok", 2: async_dummy}, max_batches=1, batch_timeout_ms=50)
    try:
        worker.run()
    finally:
        os.close(r_fd)
        os.close(w_fd)

    assert clear_calls == 1
    assert processed_batches == [1]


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
    assert asyncio.run(spec.invoker(BytearrayReq())) == b"mut-bytes"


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
    from vertebra._vertebra import TopicSubscription, _sse_capture, _sse_captured

    def handler() -> Any:
        return raw_factory(TopicSubscription("mcp:s"))

    compiled = compile_handler_table({1: handler})
    req = Request.from_parts("GET", "/events", b"", request_id=42, handler_id=1)
    init_transport()
    _sse_capture()
    try:
        dispatch_batch(partition_batch([req], compiled, []), [])
        frames = _sse_captured()
        assert [frame["op"] for frame in frames] == ["attach"]
        assert (frames[0]["request_id"], frames[0]["status"]) == (42, expected_status)
        assert frames[0]["headers"] == expected_headers
        assert frames[0]["topic"] == "mcp:s"
    finally:
        _sse_capture(False)


def test_marker_does_not_enter_stream_iteration() -> None:
    """A marker never becomes a progressive stream: no data frame is submitted."""
    from vertebra._vertebra import TopicSubscription, _sse_capture, _sse_captured

    def handler() -> Any:
        return (200, None, TopicSubscription("t"))

    compiled = compile_handler_table({1: handler})
    req = Request.from_parts("GET", "/events", b"", request_id=3, handler_id=1)
    init_transport()
    _sse_capture()
    try:
        dispatch_batch(partition_batch([req], compiled, []), [])
        frames = _sse_captured()
        assert frames
        assert all(frame["op"] == "attach" for frame in frames)
    finally:
        _sse_capture(False)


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
    headers = {name.decode("latin-1").lower(): value.decode("latin-1") for name, value in submitted[0].headers}
    assert headers["content-type"] == expected_content_type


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
        return _is_background_response(raw)

    monkeypatch.setattr(_dispatch, "_is_background_response", spy_is_bg)

    async def handler() -> msgspec.Struct:
        return payload

    with caplog.at_level(logging.ERROR, logger="vertebra.server"):
        inline = drive_native_batch([(801, handler(), 200)], loop_obj=loop)

    assert inline == 1, case_name
    assert [r for r in caplog.records if r.name == "vertebra.server" and r.levelno >= logging.ERROR] == []
    if expect_special_probe:
        assert probed == [payload]
    else:
        assert probed == []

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
        return _is_background_response(raw)

    monkeypatch.setattr(_dispatch, "_is_background_response", spy_is_bg)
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
    headers = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in submitted[0].headers}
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
        return _is_background_response(raw)

    def capture_submit(response: Response) -> None:
        events.append(f"submit:{response.request_id}")
        submitted.append(response)

    monkeypatch.setattr(_dispatch, "_is_background_response", spy_is_bg)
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
    headers = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in submitted[0].headers}
    assert headers["x-bg"] == "ok"


async def test_wrap_asgi_fastpath_replay_delegates_disconnect_and_respects_unlimited_body() -> None:
    """_replay_receive delegates to upstream receive() after buffered replay and skips 10 MiB cap when unlimited."""
    from types import SimpleNamespace

    from vertebra.server.protocols.asgi.runner import AsgiRunner
    from vertebra.server.protocols.rsgi.adapter import RsgiAdapter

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
        protocol.response_bytes(200, [], b"ok")

    rsgi_adapter = RsgiAdapter(rsgi_app, mount_prefix="/api")
    await rsgi_adapter.run_single(Request.from_parts("GET", "/api2/items", b"", request_id=1))
    await rsgi_adapter.run_single(Request.from_parts("GET", "/api/items", b"", request_id=2))
    assert seen_rsgi_paths == ["/api2/items", "/items"]


async def test_asgi_runner_uses_dispatch_async_and_starlette_state_and_shared_lifespan() -> None:
    """AsgiRunner handles Starlette State without .get(), prefers dispatch_async, and shares lifespan across threads."""
    import concurrent.futures
    import threading

    from starlette.datastructures import State

    from vertebra.server.protocols.asgi.runner import AsgiRunner
    from vertebra.server.worker.lifespan import _enter_shared_lifespan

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
            with _enter_shared_lifespan(lifespan_app, loop=loop):
                barrier.wait(timeout=5)

        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            f1 = pool.submit(_worker)
            f2 = pool.submit(_worker)
            f1.result(timeout=5)
            f2.result(timeout=5)
    finally:
        loop.call_soon_threadsafe(loop.stop)
        loop_thread.join(timeout=5)
        loop.close()

    assert events == ["startup", "shutdown"]


def test_worker_multi_loop_pool_spawns_async_coros_without_drive_native_batch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify Worker.run with multi-shard EventLoopPool skips drive_native_batch and spawns async handlers across the pool."""
    import vertebra.server.worker as worker_mod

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

    monkeypatch.setattr(worker_mod.runtime, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(worker_mod.runtime, "resolve_loop_shards", lambda **_kwargs: 2)
    monkeypatch.setattr(worker_mod.runner, "get_batch", fake_get_batch)
    monkeypatch.setattr(worker_mod.runner, "drive_native_batch", fail_drive_native)
    monkeypatch.setattr(worker_mod.runner, "submit_response_raw", capture_raw)

    worker = Worker({1: async_ok}, stop_event=stop_event, batch_timeout_ms=10)
    worker.run()

    assert submitted.is_set()
    assert raw_items == [(501, 200, b"multi-loop-ok")]


def test_dispatch_batch_async_mode_rsgi_mount_uses_spawn_batch() -> None:
    """Verify RSGI mount async dispatch submits the response on the selected event loop."""
    import threading

    from vertebra.server.dispatch.batch import _MOUNT_HANDLER_MASK, dispatch_batch, partition_batch

    init_transport()
    rsgi_paths: list[str] = []
    native_done = threading.Event()

    class SampleRsgi:
        async def __rsgi__(self, scope: Any, protocol: Any) -> None:
            rsgi_paths.append(scope.path)
            protocol.response_bytes(200, [], f"rsgi:{scope.path}".encode())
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
    import threading
    from collections.abc import AsyncIterator

    from vertebra.server.loops import get_loop_task_set
    from vertebra.server.responses import _submit_coerced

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
            _submit_coerced(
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
            _submit_coerced(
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


def test_premerged_route_exception_context_skips_per_request_merge(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify Worker.run pre-merges route exception contexts once with zero per-request merges."""
    import vertebra.server.worker as worker_mod
    from vertebra.framework.app import Vertebra
    from vertebra.framework.routing.router import get
    from vertebra.server.dispatch.exceptions import ExceptionDispatchContext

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
    monkeypatch.setattr(worker_mod.runtime, "get_request_notify_fd", lambda: -1)
    monkeypatch.setattr(worker_mod.runtime, "resolve_loop_shards", lambda **_kwargs: 2)
    monkeypatch.setattr(worker_mod.runner, "get_batch", fake_get_batch)
    monkeypatch.setattr(worker_mod.runner, "submit_response", submitted.append)

    worker = Worker(app, error_handler=base_error_handler, max_batches=1, batch_timeout_ms=10)
    worker.run()

    assert [(resp.request_id, resp.status, bytes(resp.body)) for resp in submitted] == [
        (11, 418, b"route-teapot"),
        (12, 418, b"route-teapot"),
    ]


def test_specialized_scoped_invokers_enforce_guards_and_close_scopes() -> None:
    """Verify specialized sync and async scoped invokers preserve names, guard checks, and scope teardown."""
    from collections.abc import AsyncIterator, Iterator
    from typing import Annotated

    from vertebra.di import Dependency, Provider
    from vertebra.framework.app import Vertebra
    from vertebra.framework.routing.router import get
    from vertebra.framework.security import PermissionDeniedError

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


def test_worker_handle_sigterm_is_lock_free_and_defers_zpages_update() -> None:
    """Verify handle_sigterm does not acquire zpages._lock and defers draining state to worker loop ticks."""
    validated: list[bool] = []

    class TrackingShmPolicy(SHMAllocationPolicy, frozen=True):
        def validate_environment(self) -> bool:
            result = super().validate_environment()
            validated.append(result)
            return result

    stop_event = threading.Event()
    worker = Worker({}, shm_policy=TrackingShmPolicy(), stop_event=stop_event)

    with worker.zpages._lock:
        worker.handle_sigterm()
        assert worker.lame_duck.is_lame_duck is True
        assert validated == []
        assert stop_event.is_set() is False

    assert worker._should_stop(0) is True
    assert validated == [True]
    assert stop_event.is_set() is True
    _, varz_body = worker.zpages.handle_zpage("/varz")
    assert decode_json(varz_body)["worker_state"] == "draining"


@pytest.mark.parametrize("use_drive_native", [False, True], ids=["scheduled", "drive-native"])
async def test_lame_duck_tracks_async_batch_tasks_until_completion(
    monkeypatch: pytest.MonkeyPatch,
    use_drive_native: bool,
) -> None:
    """Verify LameDuckController keeps in_flight == 1 across yielding async dispatches until completion."""
    if use_drive_native:
        init_transport()
    submitted: list[Any] = []
    monkeypatch.setattr(worker_mod.runner, "submit_response", submitted.append)
    monkeypatch.setattr(worker_mod.runner, "submit_response_raw", lambda *args: submitted.append(args))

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

        worker = Worker({1: slow_handler})
        compiled = compile_handler_table({1: slow_handler})
        req = Request.from_parts("GET", "/slow", b"", request_id=301, handler_id=1)
        before_tasks = set(asyncio.all_tasks(loop))

        worker._process_batch(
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

        assert worker.lame_duck.in_flight == 1
        await asyncio.wait_for(started.wait(), timeout=2.0)
        assert worker.lame_duck.in_flight == 1

        spawned = [task for task in asyncio.all_tasks(loop) if task not in before_tasks]
        gate.set()
        if spawned:
            await asyncio.wait_for(asyncio.gather(*spawned), timeout=2.0)
        drained: asyncio.Future[None] = loop.create_future()
        loop.call_soon(drained.set_result, None)
        await drained
        assert worker.lame_duck.in_flight == 0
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
        worker = Worker({})
        seen_coros: list[Any] = []
        hook_active: list[bool] = []

        async def _sample() -> bytes:
            return b"ok"

        def _fake_drive(items: list[Any], *, loop_obj: Any = None) -> int:
            _ = loop_obj
            hook_active.append(pool._stepped_task_hooks[0] is not None)
            for item in items:
                seen_coros.append(item[1])
                item[1].close()
            return len(items)

        monkeypatch.setattr(worker_mod.runner, "drive_native_batch", _fake_drive)
        raw_coro = _sample()
        worker._drive_tracked_native_batch(pool, [(1, raw_coro, 200, None)])
        assert seen_coros == [raw_coro]
        assert hook_active == [True]
        assert pool._stepped_task_hooks[0] is None
        assert worker.lame_duck.in_flight == 0

        def _failing_drive(_items: list[Any], *, loop_obj: Any = None) -> int:
            _ = loop_obj
            raise RuntimeError("boom")

        monkeypatch.setattr(worker_mod.runner, "drive_native_batch", _failing_drive)
        err_coro = _sample()
        with pytest.raises(RuntimeError, match="boom"):
            worker._drive_tracked_native_batch(pool, [(2, err_coro, 200, None)])
        assert inspect.getcoroutinestate(err_coro) == inspect.CORO_CLOSED
        assert pool._stepped_task_hooks[0] is None
        assert worker.lame_duck.in_flight == 0
    finally:
        pool.stop()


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


async def test_drive_native_batch_isolates_contextvars_and_background_tasks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Native batch stepping isolates sibling ContextVars, preserves post-await values, and keeps sync bg tasks inside."""
    init_transport()
    loop = asyncio.get_running_loop()
    req_var: ContextVar[str] = ContextVar("vtb_native_req_var", default="ambient")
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
    req_var: ContextVar[str] = ContextVar("vtb_proto_req_var", default="ambient")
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
                    protocol.response_bytes(200, [], b"ok")

                return _slow_rsgi()
            if path == "/r-err":
                msg = "boom after context mutation"
                raise RuntimeError(msg)
            protocol.response_bytes(200, [], b"ok")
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
def test_spawn_stepped_coroutine_supports_two_arg_task_factory_and_eager_start(factory_kind: str) -> None:
    """spawn_stepped_coroutine works with both legacy 2-arg task factories and eager_start=True."""
    init_transport()
    req_var: ContextVar[str] = ContextVar(f"vtb_factory_{factory_kind}", default="ambient")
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
    req_var: ContextVar[str] = ContextVar("vtb_stream_req_var", default="ambient")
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
