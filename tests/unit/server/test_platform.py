"""Unit tests for Vertebra platform z-pages, health probes, lame-duck handling, and worker loop telemetry."""

import asyncio
import contextlib
import http.client
import os
import signal
import socket
import subprocess
import sys
import sysconfig
import textwrap
import threading
import time
import tracemalloc
from collections.abc import Generator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import msgspec
import pytest
from click.testing import CliRunner

import vertebra.server.platform as platform_module
from vertebra._vertebra import Request
from vertebra.cli.run import run
from vertebra.framework import Vertebra
from vertebra.server.dispatch.batch import _MOUNT_HANDLER_MASK, ZPAGES_HANDLER_ID
from vertebra.server.lanes import LaneConfig, LaneMetrics, WorkerRunner
from vertebra.server.loops import EventLoopPool, LoopBackend
from vertebra.server.platform import (
    CgroupQuota,
    HealthProbeServer,
    LameDuckController,
    SHMAllocationPolicy,
    ZPagesConfig,
    ZPagesPlugin,
    ZPagesRegistry,
)
from vertebra.server.worker import Worker, run_worker
from vertebra.supervisor._supervisor import EmbeddedPythonRuntime, _wait_or_force_stop, find_server_binary
from vertebra.telemetry import EventLoopMetricSample, EventLoopRecorder
from vertebra.utils.serializers import decode_json


def test_worker_sigterm_enters_lame_duck_and_validates_shm_policy() -> None:
    """Verify Worker.handle_sigterm validates SHMAllocationPolicy, enters lame-duck mode, and updates zPages."""
    validated_calls: list[bool] = []

    class TrackingShmPolicy(SHMAllocationPolicy, frozen=True):
        def validate_environment(self) -> bool:
            res = super().validate_environment()
            validated_calls.append(res)
            return res

    policy = TrackingShmPolicy(prefer_memfd=True)
    lame_duck = LameDuckController()
    zpages = ZPagesRegistry("vertebra-worker", lame_duck=lame_duck)
    stop_event = threading.Event()

    worker = Worker(
        {},
        shm_policy=policy,
        lame_duck=lame_duck,
        zpages=zpages,
        stop_event=stop_event,
    )
    lame_duck_before = lame_duck.is_lame_duck
    assert not lame_duck_before
    code_before, _ = zpages.handle_zpage("/healthz")
    assert code_before == 200

    worker.handle_sigterm()
    assert lame_duck.is_lame_duck is True
    assert validated_calls == []
    assert stop_event.is_set() is False

    with zpages._lock:
        worker.handle_sigterm()
        assert lame_duck.is_lame_duck is True
        assert validated_calls == []
        assert stop_event.is_set() is False

    assert worker._should_stop(0) is True
    assert validated_calls == [True]
    assert stop_event.is_set() is True
    code_after, body_after = zpages.handle_zpage("/healthz")
    assert code_after == 503
    assert msgspec.json.decode(body_after)["status"] == "lame_duck"
    _, varz_body = zpages.handle_zpage("/varz")
    assert msgspec.json.decode(varz_body)["worker_state"] == "draining"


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


async def _http_get_json(host: str, port: int, path: str) -> tuple[int, dict[str, Any]]:
    """Issue a minimal HTTP/1.1 GET over loopback and decode its JSON payload."""
    reader, writer = await asyncio.open_connection(host, port)
    try:
        request = f"GET {path} HTTP/1.1\r\nHost: {host}:{port}\r\nConnection: close\r\n\r\n"
        writer.write(request.encode("ascii"))
        await writer.drain()
        raw = await asyncio.wait_for(reader.read(), timeout=5.0)
    finally:
        writer.close()
        with contextlib.suppress(OSError):
            await writer.wait_closed()
    head, body = raw.split(b"\r\n\r\n", 1)
    status_code = int(head.split(b"\r\n", 1)[0].split(b" ")[1])
    parsed = decode_json(body)
    assert isinstance(parsed, dict)
    return status_code, parsed


@pytest.mark.parametrize("endpoint", ["/taskz", "/debug/zpages/tasks"])
@pytest.mark.parametrize("pool_mode", ["inline", "multi_shard"])
def test_zpages_and_health_probe_server_serve_taskz_across_inline_and_sharded_pools(
    endpoint: str,
    pool_mode: str,
) -> None:
    """Verify ZPagesRegistry and HealthProbeServer serve /taskz and /debug/zpages/tasks across inline and sharded pools."""
    zpages = ZPagesRegistry("vertebra-taskz-test")
    stopped_loop = asyncio.new_event_loop()
    closed_loop = asyncio.new_event_loop()
    closed_loop.close()
    zpages.register_event_loop("stopped_extra", stopped_loop, shard_id=98)
    zpages.register_event_loop("closed_extra", closed_loop, shard_id=99)

    try:
        if pool_mode == "multi_shard":
            pool = EventLoopPool(size=2, loop_backend=LoopBackend.ASYNCIO)
            zpages.register_loop_pool("http", pool)
            started = threading.Event()
            shard_loop: asyncio.AbstractEventLoop | None = None
            release_event: asyncio.Event | None = None

            async def _shard_worker() -> str:
                nonlocal shard_loop, release_event
                shard_loop = asyncio.get_running_loop()
                release_event = asyncio.Event()
                started.set()
                await asyncio.wait_for(release_event.wait(), timeout=5.0)
                current = asyncio.current_task()
                return current.get_name() if current is not None else ""

            try:
                first_fut = pool.schedule(_shard_worker(), worker_index=0)
                assert started.wait(timeout=5.0)
                assert shard_loop is not None and release_event is not None

                sync_code, sync_raw = zpages.handle_zpage(endpoint)
                assert sync_code == 200
                sync_payload = decode_json(sync_raw)
                assert sync_payload["status"] == "ok"
                assert sync_payload["service"] == "vertebra-taskz-test"
                assert "stopped_extra" not in sync_payload["loops"]
                assert "closed_extra" not in sync_payload["loops"]
                assert sync_payload["loops"]["http.shard.1"] == []
                shard0_tasks = sync_payload["loops"]["http.shard.0"]
                assert len(shard0_tasks) == 1
                assert shard0_tasks[0]["task_name"] == "vertebra.loop.shard.0.task.1"
                assert shard0_tasks[0]["shard_id"] == 0
                assert "_shard_worker" in shard0_tasks[0]["coro_qualname"]
                assert shard0_tasks[0]["call_graph"]

                async def _probe_http() -> tuple[int, dict[str, Any]]:
                    probe_server = HealthProbeServer(zpages, host="127.0.0.1", port=0)
                    await probe_server.start()
                    try:
                        return await _http_get_json("127.0.0.1", probe_server.bound_port, endpoint)
                    finally:
                        await probe_server.stop()

                http_code, http_payload = asyncio.run(_probe_http())
                assert http_code == 200
                assert http_payload["status"] == "ok"
                assert http_payload["total_tasks"] == 1
                assert http_payload["loops"]["http.shard.1"] == []
                assert http_payload["loops"]["http.shard.0"][0]["task_name"] == "vertebra.loop.shard.0.task.1"

                async def _second_name() -> str:
                    current = asyncio.current_task()
                    return current.get_name() if current is not None else ""

                second_name = pool.schedule(_second_name(), worker_index=0).result(timeout=5.0)
                assert second_name == "vertebra.loop.shard.0.task.2"

                shard_loop.call_soon_threadsafe(release_event.set)
                assert first_fut.result(timeout=5.0) == "vertebra.loop.shard.0.task.1"
            finally:
                if shard_loop is not None and release_event is not None and not shard_loop.is_closed():
                    with contextlib.suppress(RuntimeError):
                        shard_loop.call_soon_threadsafe(release_event.set)
                pool.stop()

            after_stop = zpages.get_tasks_payload()
            assert after_stop["loops"] == {}
            assert after_stop["total_tasks"] == 0
            return

        inline_pool = EventLoopPool(size=1, inline_single_loop=True, loop_backend=LoopBackend.ASYNCIO)
        zpages.register_loop_pool("inline", inline_pool)
        try:

            async def _exercise_inline() -> None:
                gate = asyncio.Event()

                async def _inline_bg() -> None:
                    await gate.wait()

                inline_pool.spawn(_inline_bg())
                await asyncio.sleep(0)

                sync_code, sync_raw = zpages.handle_zpage(endpoint)
                assert sync_code == 200
                sync_payload = decode_json(sync_raw)
                assert "inline.shard.0" in sync_payload["loops"]
                inline_names = {item["task_name"] for item in sync_payload["loops"]["inline.shard.0"]}
                assert "vertebra.loop.shard.0.task.1" in inline_names

                probe_server = HealthProbeServer(zpages, host="127.0.0.1", port=0)
                await probe_server.start()
                try:
                    http_code, http_payload = await _http_get_json(
                        "127.0.0.1",
                        probe_server.bound_port,
                        endpoint,
                    )
                finally:
                    await probe_server.stop()

                assert http_code == 200
                assert http_payload["status"] == "ok"
                http_names = {item["task_name"] for item in http_payload["loops"]["inline.shard.0"]}
                assert "vertebra.loop.shard.0.task.1" in http_names

                gate.set()
                await asyncio.sleep(0)

            driver = inline_pool.primary_loop.create_task(_exercise_inline(), name="vertebra.test.inline_driver")
            inline_pool.primary_loop.run_until_complete(driver)
        finally:
            inline_pool.stop()

        after_inline_stop = zpages.get_tasks_payload()
        assert after_inline_stop["loops"] == {}
        assert after_inline_stop["total_tasks"] == 0
    finally:
        if not stopped_loop.is_closed():
            stopped_loop.close()


class _WorkerSignalingRecorder(EventLoopRecorder):
    """Recorder signaling the first recorded sample; tracks every instance the worker constructs."""

    __slots__ = ("first_sample",)

    created: "list[_WorkerSignalingRecorder]" = []

    def __init__(self, max_samples: int = 1024, *, emit_otel: bool = False) -> None:
        super().__init__(max_samples, emit_otel=emit_otel)
        self.first_sample = threading.Event()
        type(self).created.append(self)

    def record(self, sample: EventLoopMetricSample) -> None:
        super().record(sample)
        self.first_sample.set()


async def _async_worker_route() -> bytes:
    return b"ok"


@pytest.fixture
def worker_loop_harness(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """Run `Worker.run` on a threaded one-shard pool with a controllable batch source and recorder class."""
    state: dict[str, Any] = {"stop_event": threading.Event(), "zpages": ZPagesRegistry("loop-telemetry-test")}
    attach_calls: list[float] = []
    original_attach = EventLoopPool.attach_recorder

    def _spy_attach(self: EventLoopPool, recorder: EventLoopRecorder, *, interval_seconds: float = 1.0) -> None:
        attach_calls.append(interval_seconds)
        original_attach(self, recorder, interval_seconds=min(interval_seconds, 0.005))

    def _fake_get_batch(_timeout: int) -> list[Any]:
        created = _WorkerSignalingRecorder.created
        recorder = state.get("explicit_recorder") or (created[0] if created else None)
        state["sampled"] = recorder.first_sample.wait(timeout=5.0) if attach_calls and recorder is not None else False
        state["taskz_loops"] = sorted(state["zpages"].get_tasks_payload()["loops"])
        state["stop_event"].set()
        return []

    monkeypatch.setattr(_WorkerSignalingRecorder, "created", [])
    monkeypatch.setattr("vertebra.server.worker.runtime.EventLoopRecorder", _WorkerSignalingRecorder)
    monkeypatch.setattr(EventLoopPool, "attach_recorder", _spy_attach)
    monkeypatch.setattr("vertebra.server.worker.runtime.get_request_notify_fd", lambda: -1)
    monkeypatch.setattr("vertebra.server.worker.runner.get_batch", _fake_get_batch)
    monkeypatch.setenv("VERTEBRA_LOOP_SHARDS", "1")
    monkeypatch.delenv("VERTEBRA_LOOP_TELEMETRY", raising=False)
    monkeypatch.delenv("VERTEBRA_LOOP_TELEMETRY_INTERVAL", raising=False)
    state["attach_calls"] = attach_calls
    return state


@pytest.mark.parametrize(
    ("env_value", "enabled"),
    [("1", True), ("true", True), (" TRUE ", True), (None, False), ("", False), ("0", False), ("false", False)],
    ids=["one", "true", "padded-upper-true", "unset", "empty", "zero", "false"],
)
def test_worker_run_attaches_loop_recorder_only_when_loop_telemetry_env_enabled(
    monkeypatch: pytest.MonkeyPatch,
    worker_loop_harness: dict[str, Any],
    env_value: str | None,
    enabled: bool,
) -> None:
    """VERTEBRA_LOOP_TELEMETRY=1/true attaches a sampling recorder; the worker pool is always listed in /taskz."""
    if env_value is not None:
        monkeypatch.setenv("VERTEBRA_LOOP_TELEMETRY", env_value)
    worker = Worker(
        {1: _async_worker_route},
        zpages=worker_loop_harness["zpages"],
        stop_event=worker_loop_harness["stop_event"],
        batch_timeout_ms=10,
    )

    worker.run()

    assert worker_loop_harness["taskz_loops"] == ["worker.shard.0"]
    assert worker_loop_harness["sampled"] is enabled
    assert worker_loop_harness["attach_calls"] == ([1.0] if enabled else [])
    assert len(_WorkerSignalingRecorder.created) == (1 if enabled else 0)
    if enabled:
        recorder = worker.loop_recorder
        assert recorder is not None
        assert recorder is _WorkerSignalingRecorder.created[0]
        assert set(recorder.latest_by_shard()) == {0}
    else:
        assert worker.loop_recorder is None
    assert worker_loop_harness["zpages"].get_tasks_payload()["loops"] == {}


@pytest.mark.parametrize(
    ("raw_interval", "expected"),
    [("0.25", 0.25), ("2", 2.0), (None, 1.0), ("abc", 1.0), ("0", 1.0), ("-3", 1.0), ("nan", 1.0), ("inf", 1.0)],
)
def test_worker_loop_telemetry_interval_env_falls_back_to_one_second(
    monkeypatch: pytest.MonkeyPatch,
    worker_loop_harness: dict[str, Any],
    raw_interval: str | None,
    expected: float,
) -> None:
    """VERTEBRA_LOOP_TELEMETRY_INTERVAL sets the sampling interval; invalid values use the 1.0 second default."""
    monkeypatch.setenv("VERTEBRA_LOOP_TELEMETRY", "1")
    if raw_interval is not None:
        monkeypatch.setenv("VERTEBRA_LOOP_TELEMETRY_INTERVAL", raw_interval)

    Worker(
        {1: _async_worker_route},
        zpages=worker_loop_harness["zpages"],
        stop_event=worker_loop_harness["stop_event"],
        batch_timeout_ms=10,
    ).run()

    assert worker_loop_harness["attach_calls"] == [expected]
    assert worker_loop_harness["sampled"] is True


@pytest.mark.parametrize("otel_available", [False, True], ids=["otel-missing", "otel-importable"])
def test_worker_loop_recorder_emit_otel_follows_opentelemetry_metrics_availability(
    monkeypatch: pytest.MonkeyPatch,
    worker_loop_harness: dict[str, Any],
    otel_available: bool,
) -> None:
    """The env-created recorder emits OTel metrics only when opentelemetry.metrics is importable."""
    probed: list[str] = []

    def _fake_import_optional(name: str) -> Any:
        probed.append(name)
        return SimpleNamespace() if otel_available else None

    monkeypatch.setenv("VERTEBRA_LOOP_TELEMETRY", "1")
    monkeypatch.setattr("vertebra.server.worker.runtime.import_optional", _fake_import_optional)
    worker = Worker(
        {1: _async_worker_route},
        zpages=worker_loop_harness["zpages"],
        stop_event=worker_loop_harness["stop_event"],
        batch_timeout_ms=10,
    )

    worker.run()

    assert probed == ["opentelemetry.metrics"]
    assert worker.loop_recorder is not None
    assert worker.loop_recorder.emit_otel is otel_available


def test_run_worker_attaches_explicit_loop_recorder_without_env(worker_loop_harness: dict[str, Any]) -> None:
    """run_worker(loop_recorder=...) samples into the caller's recorder even when the env switch is unset."""
    recorder = _WorkerSignalingRecorder()
    worker_loop_harness["explicit_recorder"] = recorder

    run_worker(
        {1: _async_worker_route},
        zpages=worker_loop_harness["zpages"],
        stop_event=worker_loop_harness["stop_event"],
        batch_timeout_ms=10,
        loop_recorder=recorder,
    )

    assert worker_loop_harness["attach_calls"] == [1.0]
    assert worker_loop_harness["sampled"] is True
    assert worker_loop_harness["taskz_loops"] == ["worker.shard.0"]
    assert _WorkerSignalingRecorder.created == [recorder]
    assert set(recorder.latest_by_shard()) == {0}


def test_worker_skips_loop_sampling_when_inline_loop_never_runs_continuously(
    monkeypatch: pytest.MonkeyPatch,
    worker_loop_harness: dict[str, Any],
) -> None:
    """A sync-only worker drives its inline loop on demand, so no lag sampler is attached to it."""
    monkeypatch.setenv("VERTEBRA_LOOP_TELEMETRY", "1")
    worker = Worker(
        {},
        zpages=worker_loop_harness["zpages"],
        stop_event=worker_loop_harness["stop_event"],
        batch_timeout_ms=10,
    )

    worker.run()

    assert worker_loop_harness["attach_calls"] == []
    assert worker.loop_recorder is not None
    assert worker.loop_recorder.samples() == []
    assert worker_loop_harness["taskz_loops"] == ["worker.shard.0"]


def test_zpages_varz_omits_loop_telemetry_when_no_recorder_registered() -> None:
    """Verify /varz omits loop_telemetry when no EventLoopRecorder is registered."""
    zpages = ZPagesRegistry("vertebra-varz-plain")
    zpages.set_var("worker_state", "ready")

    status, raw = zpages.handle_zpage("/varz")

    assert status == 200
    decoded = decode_json(raw)
    assert decoded == {"worker_state": "ready"}
    assert "loop_telemetry" not in decoded


@pytest.mark.parametrize("record_samples", [False, True], ids=["empty-recorder", "populated-recorder"])
def test_zpages_varz_exports_loop_telemetry_shards_and_histogram(record_samples: bool) -> None:
    """Verify /varz exports per-shard latest samples and lag_histogram when a recorder is registered."""
    zpages = ZPagesRegistry("vertebra-varz-loop")
    recorder = EventLoopRecorder(max_samples=16, emit_otel=False)
    if record_samples:
        recorder.record(
            EventLoopMetricSample(
                shard_id=0,
                backend="asyncio",
                lag_ms=1.5,
                active_tasks=3,
                pending_callbacks=1,
                unhandled_exceptions=0,
                recorded_at_ns=1000,
            )
        )
        recorder.record(
            EventLoopMetricSample(
                shard_id=1,
                backend="asyncio",
                lag_ms=4.5,
                active_tasks=7,
                pending_callbacks=2,
                unhandled_exceptions=1,
                recorded_at_ns=2000,
            )
        )
    zpages.register_loop_recorder("worker-0", recorder)

    status, raw = zpages.handle_zpage("/varz")

    assert status == 200
    decoded = decode_json(raw)
    entry = decoded["loop_telemetry"]["worker-0"]
    if not record_samples:
        assert entry["shards"] == {}
        assert entry["lag_histogram"] == {
            "count": 0,
            "min_ms": 0.0,
            "max_ms": 0.0,
            "sum_ms": 0.0,
            "p50_ms": 0.0,
            "p90_ms": 0.0,
            "p99_ms": 0.0,
        }
        return

    assert entry["shards"]["0"] == {
        "shard_id": 0,
        "backend": "asyncio",
        "lag_ms": 1.5,
        "active_tasks": 3,
        "pending_callbacks": 1,
        "unhandled_exceptions": 0,
        "recorded_at_ns": 1000,
    }
    assert entry["shards"]["1"] == {
        "shard_id": 1,
        "backend": "asyncio",
        "lag_ms": 4.5,
        "active_tasks": 7,
        "pending_callbacks": 2,
        "unhandled_exceptions": 1,
        "recorded_at_ns": 2000,
    }
    hist = entry["lag_histogram"]
    assert hist["count"] == 2
    assert hist["min_ms"] == pytest.approx(1.5)
    assert hist["max_ms"] == pytest.approx(4.5)
    assert hist["sum_ms"] == pytest.approx(6.0)
    assert 1.5 <= hist["p50_ms"] <= 4.5
    assert 1.5 <= hist["p90_ms"] <= 4.5
    assert 1.5 <= hist["p99_ms"] <= 4.5


@pytest.mark.parametrize(
    ("worker_specs", "expected_state", "expected_active"),
    [
        ([("worker-0", 0, 2, "ready")], "ready", 2),
        ([("worker-0", 0, 2, "ready"), ("worker-1", 1, 3, "draining")], "ready", 5),
        ([("worker-0", 0, 1, "draining"), ("worker-1", 1, 0, "stopped")], "draining", 1),
        ([("worker-0", 0, 0, "stopped"), ("worker-1", 1, 0, "stopped")], "stopped", 0),
    ],
    ids=["single-ready", "multi-ready-and-draining", "multi-draining-and-stopped", "multi-all-stopped"],
)
def test_zpages_varz_lazy_worker_aggregation(
    worker_specs: list[tuple[str, int, int, str]],
    expected_state: str,
    expected_active: int,
) -> None:
    """Verify ZPagesRegistry lazily aggregates worker active_requests and lifecycle state in /varz."""
    zpages = ZPagesRegistry("vertebra-workers")
    for name, wid, in_flight, state in worker_specs:
        ld = LameDuckController()
        if in_flight:
            ld.acquire_request(in_flight)
        zpages.register_worker(name, ld, worker_id=wid, state="ready")
        if state != "ready":
            zpages.set_worker_state(name, state)

    status, raw = zpages.handle_zpage("/varz")

    assert status == 200
    decoded = decode_json(raw)
    assert decoded["active_requests"] == expected_active
    assert decoded["worker_state"] == expected_state
    if len(worker_specs) == 1:
        assert decoded["worker_id"] == worker_specs[0][1]
        assert "workers" not in decoded
    else:
        for name, wid, in_flight, state in worker_specs:
            assert decoded["workers"][name] == {
                "worker_id": wid,
                "state": state,
                "active_requests": in_flight,
            }


@pytest.mark.parametrize("pool_mode", ["inline", "background"], ids=["inline-single", "background-sharded"])
def test_zpages_has_remote_loops_distinguishes_inline_and_background_pools(pool_mode: str) -> None:
    """Verify has_remote_loops returns False for inline/same loops and True for running background shard loops."""
    zpages = ZPagesRegistry("vertebra-remote-loops")
    assert zpages.has_remote_loops() is False

    if pool_mode == "inline":
        inline_pool = EventLoopPool(size=1, inline_single_loop=True, loop_backend=LoopBackend.ASYNCIO)
        zpages.register_loop_pool("inline", inline_pool)
        try:
            assert zpages.has_remote_loops() is False

            async def _check_inside_inline() -> bool:
                return zpages.has_remote_loops(caller_loop=asyncio.get_running_loop())

            assert inline_pool.primary_loop.run_until_complete(_check_inside_inline()) is False
        finally:
            inline_pool.stop()
        return

    bg_pool = EventLoopPool(size=2, loop_backend=LoopBackend.ASYNCIO)
    zpages.register_loop_pool("bg", bg_pool)
    try:
        assert zpages.has_remote_loops() is True
    finally:
        bg_pool.stop()
    assert zpages.has_remote_loops() is False


def test_zpages_thread_safe_concurrent_mutations_and_varz_reads() -> None:
    """Verify concurrent multi-thread mutations and /varz reads on a shared ZPagesRegistry raise zero errors."""
    zpages = ZPagesRegistry("vertebra-concurrent")
    thread_count = 4
    barrier = threading.Barrier(thread_count)

    def _worker_thread(tid: int) -> None:
        ld = LameDuckController()
        ld.acquire_request(tid + 1)
        recorder = EventLoopRecorder(max_samples=16, emit_otel=False)
        barrier.wait(timeout=5.0)
        worker_name = f"worker-{tid}"
        zpages.register_worker(worker_name, ld, worker_id=tid, state="ready")
        zpages.register_loop_recorder(worker_name, recorder)
        for step in range(40):
            zpages.set_var(f"var_{tid}", step)
            zpages.record_rpc(f"svc/method_{tid}", ok=(step % 2 == 0))
            recorder.record(
                EventLoopMetricSample(
                    shard_id=0,
                    backend="asyncio",
                    lag_ms=float(step) * 0.25,
                    active_tasks=step,
                    recorded_at_ns=step + 1,
                )
            )
            code, body = zpages.handle_zpage("/varz")
            assert code == 200
            assert isinstance(decode_json(body), dict)

    with ThreadPoolExecutor(max_workers=thread_count) as executor:
        futures = [executor.submit(_worker_thread, tid) for tid in range(thread_count)]
        for fut in futures:
            fut.result(timeout=15.0)

    code, raw = zpages.handle_zpage("/varz")
    assert code == 200
    decoded = decode_json(raw)
    assert decoded["active_requests"] == sum(range(1, thread_count + 1))
    assert decoded["worker_state"] == "ready"
    assert set(decoded["workers"].keys()) == {f"worker-{tid}" for tid in range(thread_count)}
    assert set(decoded["loop_telemetry"].keys()) == {f"worker-{tid}" for tid in range(thread_count)}
    for tid in range(thread_count):
        assert decoded[f"var_{tid}"] == 39
    rpcz_code, rpcz_raw = zpages.handle_zpage("/rpcz")
    assert rpcz_code == 200
    rpcz_decoded = decode_json(rpcz_raw)
    for tid in range(thread_count):
        assert rpcz_decoded[f"svc/method_{tid}"] == {"count": 40, "errors": 20}


_LIVE_ZPAGES_APP_MODULE = textwrap.dedent(
    """\
    from vertebra.framework.app import Vertebra

    app = Vertebra()


    @app.get("/taskz")
    async def user_taskz() -> dict[str, bool]:
        return {"user_route": True}


    @app.get("/ping")
    async def ping() -> dict[str, bool]:
        return {"ok": True}
    """
)


def _reserve_loopback_port() -> int:
    """Reserve and release an ephemeral 127.0.0.1 TCP port."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _http_request_sync(
    host: str,
    port: int,
    method: str,
    path: str,
    headers: dict[str, str] | None = None,
) -> tuple[int, dict[str, str], bytes]:
    """Send an HTTP/1.1 request over loopback and return status, lowercased headers, and body bytes."""
    conn = http.client.HTTPConnection(host, port, timeout=5.0)
    try:
        conn.request(method, path, headers=headers or {})
        resp = conn.getresponse()
        body = resp.read()
        resp_headers = {key.lower(): value for key, value in resp.getheaders()}
        return resp.status, resp_headers, body
    finally:
        conn.close()


def _require_binary_for_this_interpreter(binary_path: str) -> None:
    """Fail with the fix when `vertebra-server` embeds another CPython than the one running the tests."""
    tool = {"darwin": ["otool", "-L"], "linux": ["ldd"]}.get(sys.platform)
    if tool is None:
        return
    try:
        linked = subprocess.run([*tool, binary_path], capture_output=True, text=True, check=False, timeout=10).stdout
    except (OSError, subprocess.SubprocessError):
        return
    abi_suffix = "t" if sysconfig.get_config_var("Py_GIL_DISABLED") else ""
    expected = f"{sys.version_info.major}.{sys.version_info.minor}{abi_suffix}"
    versions = {
        part.removeprefix("libpython").removesuffix(".dylib").split(".so")[0]
        for line in linked.splitlines()
        for part in line.replace("/", " ").split()
        if part.startswith("libpython")
    }
    versions |= {
        line.split("/Versions/")[1].split("/")[0]
        for line in linked.splitlines()
        if "Python.framework/Versions/" in line
    }
    versions |= {
        ver if ver.endswith("t") else f"{ver}t"
        for line in linked.splitlines()
        if "PythonT.framework/Versions/" in line
        for ver in (line.split("/Versions/")[1].split("/")[0],)
    }
    if versions and expected not in versions:
        pytest.fail(
            f"{binary_path} embeds Python {', '.join(sorted(versions))} but the tests run on {expected}; "
            "rebuild it with `make dev`, which exports PYO3_PYTHON from .venv, or export "
            f"PYO3_PYTHON={sys.executable} before running cargo at the repository root"
        )


@contextlib.contextmanager
def _live_embedded_zpages_server(
    tmp_path: Path,
    *,
    extra_env: dict[str, str] | None = None,
) -> Generator[tuple[str, int]]:
    """Launch a live Embedded vertebra-server subprocess on loopback and tear it down via SIGTERM."""
    try:
        binary_path = find_server_binary()
    except SystemExit:
        pytest.skip("vertebra-server binary not built yet")
    _require_binary_for_this_interpreter(binary_path)

    repo_root = Path(__file__).resolve().parents[3]
    module_name = "live_zpages_app"
    (tmp_path / f"{module_name}.py").write_text(_LIVE_ZPAGES_APP_MODULE, encoding="utf-8")

    port = _reserve_loopback_port()
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("VERTEBRA_ZPAGES_", "VERTEBRA_LOOP_TELEMETRY"))
    }
    env["VERTEBRA_APP"] = f"{module_name}:app"
    env["VERTEBRA_TOPOLOGY"] = "embedded"
    env["VERTEBRA_WORKERS"] = "1"
    env["VERTEBRA_THREADS"] = "1"
    env["VERTEBRA_HOST"] = "127.0.0.1"
    env["VERTEBRA_PORT"] = str(port)
    EmbeddedPythonRuntime.detect().apply(env)
    py_paths = [str(tmp_path), str(repo_root / "python")]
    if existing_pythonpath := env.get("PYTHONPATH"):
        py_paths.append(existing_pythonpath)
    env["PYTHONPATH"] = os.pathsep.join(py_paths)
    if extra_env:
        env.update(extra_env)

    proc = subprocess.Popen(
        [binary_path],
        cwd=str(repo_root),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    try:
        deadline = time.monotonic() + 15.0
        last_error: str | None = None
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                stdout_text, stderr_text = proc.communicate(timeout=2.0)
                raise AssertionError(
                    f"vertebra-server exited prematurely with code {proc.returncode}\n"
                    f"stdout:\n{stdout_text}\nstderr:\n{stderr_text}"
                )
            try:
                status, _, _ = _http_request_sync("127.0.0.1", port, "GET", "/healthz")
                if status == 200:
                    ping_status, _, _ = _http_request_sync("127.0.0.1", port, "GET", "/ping")
                    if ping_status == 200:
                        break
                    last_error = f"unexpected /ping status {ping_status}"
                else:
                    last_error = f"unexpected /healthz status {status}"
            except OSError as exc:
                last_error = repr(exc)
            time.sleep(0.01)
        else:
            raise AssertionError(f"vertebra-server did not become healthy on 127.0.0.1:{port}: {last_error}")

        yield ("127.0.0.1", port)
    finally:
        if proc.poll() is None:
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.killpg(proc.pid, signal.SIGTERM)
            try:
                proc.wait(timeout=5.0)
            except subprocess.TimeoutExpired:
                with contextlib.suppress(ProcessLookupError, PermissionError):
                    os.killpg(proc.pid, signal.SIGKILL)
                proc.wait(timeout=2.0)
        if proc.stdout is not None:
            proc.stdout.close()
        if proc.stderr is not None:
            proc.stderr.close()


def test_live_embedded_server_zpages_disabled_preserves_user_taskz_route(tmp_path: Path) -> None:
    """Verify GET /taskz reaches the user application route when VERTEBRA_ZPAGES_ENABLED is unset."""
    with _live_embedded_zpages_server(tmp_path) as (host, port):
        ping_status, _, ping_body = _http_request_sync(host, port, "GET", "/ping")
        assert ping_status == 200
        assert decode_json(ping_body) == {"ok": True}

        status, _, body = _http_request_sync(host, port, "GET", "/taskz")
        assert status == 200
        assert decode_json(body) == {"user_route": True}


def test_live_embedded_server_zpages_loopback_taskz_statusz_varz_head_and_post(tmp_path: Path) -> None:
    """Verify live Embedded HTTP z-pages serve /taskz, /debug/zpages/tasks, /statusz, /varz, HEAD, and POST 405."""
    extra_env = {
        "VERTEBRA_ZPAGES_ENABLED": "1",
        "VERTEBRA_LOOP_TELEMETRY": "1",
        "VERTEBRA_LOOP_TELEMETRY_INTERVAL": "0.01",
    }
    with _live_embedded_zpages_server(tmp_path, extra_env=extra_env) as (host, port):
        for endpoint in ("/taskz", "/debug/zpages/tasks"):
            status, headers, body = _http_request_sync(host, port, "GET", endpoint)
            assert status == 200
            assert headers["content-type"].startswith("application/json")
            assert headers["cache-control"] == "no-store"
            payload = decode_json(body)
            assert payload["status"] == "ok"
            assert payload["service"] == "vertebra-server"
            assert "worker-0.shard.0" in payload["loops"]

        statusz_code, _, statusz_body = _http_request_sync(host, port, "GET", "/statusz")
        assert statusz_code == 200
        assert decode_json(statusz_body)["service"] == "vertebra-server"

        deadline = time.monotonic() + 5.0
        varz_payload: dict[str, Any] = {}
        while time.monotonic() < deadline:
            varz_code, _, varz_body = _http_request_sync(host, port, "GET", "/varz")
            assert varz_code == 200
            varz_payload = decode_json(varz_body)
            shards = varz_payload.get("loop_telemetry", {}).get("worker-0", {}).get("shards", {})
            if "0" in shards:
                break
            time.sleep(0.01)
        assert "0" in varz_payload.get("loop_telemetry", {}).get("worker-0", {}).get("shards", {})

        head_code, head_headers, head_body = _http_request_sync(host, port, "HEAD", "/taskz")
        assert head_code == 200
        assert head_headers["content-type"].startswith("application/json")
        assert head_headers["cache-control"] == "no-store"
        assert head_body == b""

        post_code, post_headers, _ = _http_request_sync(host, port, "POST", "/taskz")
        assert post_code == 405
        assert post_headers["allow"] == "GET, HEAD"


def test_live_embedded_server_zpages_bearer_token_guard(tmp_path: Path) -> None:
    """Verify live Embedded HTTP z-pages enforce VERTEBRA_ZPAGES_TOKEN Bearer authentication."""
    extra_env = {
        "VERTEBRA_ZPAGES_ENABLED": "1",
        "VERTEBRA_ZPAGES_TOKEN": "live-zpages-secret",
    }
    with _live_embedded_zpages_server(tmp_path, extra_env=extra_env) as (host, port):
        missing_code, missing_headers, _ = _http_request_sync(host, port, "GET", "/taskz")
        assert missing_code == 401
        assert missing_headers["www-authenticate"] == 'Bearer realm="vertebra-zpages"'

        wrong_code, wrong_headers, _ = _http_request_sync(
            host,
            port,
            "GET",
            "/taskz",
            headers={"Authorization": "Bearer wrong-zpages-token"},
        )
        assert wrong_code == 401
        assert wrong_headers["www-authenticate"] == 'Bearer realm="vertebra-zpages"'

        ok_code, _, ok_body = _http_request_sync(
            host,
            port,
            "GET",
            "/taskz",
            headers={"Authorization": "Bearer live-zpages-secret"},
        )
        assert ok_code == 200
        ok_payload = decode_json(ok_body)
        assert "worker-0.shard.0" in ok_payload["loops"]


class _RecordingAdapter:
    """Platform adapter double remembering every registry it configured."""

    name = "recording"
    configured: "list[tuple[_RecordingAdapter, ZPagesRegistry]]" = []

    def configure_server(self, zpages: ZPagesRegistry, quota: CgroupQuota) -> None:
        assert quota.effective_workers >= 1
        type(self).configured.append((self, zpages))


class _RecordingAdapterEntryPoint:
    """Entry-point double counting how often its adapter class is loaded."""

    def __init__(self) -> None:
        self.loads = 0

    def load(self) -> type[_RecordingAdapter]:
        self.loads += 1
        return _RecordingAdapter


def test_platform_adapter_discovery_scans_entry_points_once_across_plugin_inits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two ZPagesPlugin initialisations scan and load adapter entry points once and configure separate adapters."""
    entry_point = _RecordingAdapterEntryPoint()
    scanned_groups: list[str] = []

    def scan_entry_points(*, group: str) -> list[_RecordingAdapterEntryPoint]:
        scanned_groups.append(group)
        return [entry_point]

    monkeypatch.setattr(platform_module, "entry_points", scan_entry_points)
    monkeypatch.setattr(ZPagesRegistry, "_loaded_adapter_plugins", {})
    monkeypatch.setattr(_RecordingAdapter, "configured", [])
    plugins = [ZPagesPlugin(ZPagesConfig(service_name=name)) for name in ("orders-api", "billing-api")]

    apps = [Vertebra(plugins=[plugin]) for plugin in plugins]

    assert [app.state["zpages"] for app in apps] == [plugin.registry for plugin in plugins]
    assert scanned_groups == ["vertebra.platform_adapters"]
    assert entry_point.loads == 1
    adapters = [adapter for adapter, _registry in _RecordingAdapter.configured]
    assert [registry for _adapter, registry in _RecordingAdapter.configured] == [plugin.registry for plugin in plugins]
    assert adapters[0] is not adapters[1]


def test_zpages_handler_id_distinct_from_mount_mask() -> None:
    """Verify _ZPAGES_HANDLER_ID matches Rust ZPAGES_HANDLER_ID and never collides with mount masks."""
    assert ZPAGES_HANDLER_ID == 0xFFFE_0000_0000_0001
    assert (ZPAGES_HANDLER_ID & _MOUNT_HANDLER_MASK) != _MOUNT_HANDLER_MASK


_DRAINING_SERVER = """\
import signal
import sys
import time

signal.signal(signal.SIGTERM, signal.SIG_IGN)
signal.signal(signal.SIGINT, {on_sigint})
print("ready", flush=True)
time.sleep({lifetime})
"""


@pytest.mark.skipif(os.name != "posix", reason="POSIX signal escalation")
@pytest.mark.parametrize(
    ("on_sigint", "lifetime", "expected"),
    [
        ("lambda *_: sys.exit(130)", 0, 0),
        ("lambda *_: sys.exit(130)", 30, 130),
        ("signal.SIG_IGN", 30, -signal.SIGKILL),
    ],
    ids=["drains-in-time", "exits-on-sigint", "killed"],
)
def test_wait_or_force_stop_escalates_from_sigint_to_sigkill(on_sigint: str, lifetime: int, expected: int) -> None:
    """A server still draining after the timeout gets ``SIGINT`` and then ``SIGKILL``, never another ``SIGTERM``."""
    source = _DRAINING_SERVER.format(on_sigint=on_sigint, lifetime=lifetime)
    proc = subprocess.Popen([sys.executable, "-c", source], stdout=subprocess.PIPE)
    assert proc.stdout is not None
    assert proc.stdout.readline() == b"ready\n"

    timeout_s = 1.0 if expected == 0 else 0.15
    force_timeout_s = 1.0 if expected == 130 else 0.15
    assert _wait_or_force_stop(proc, timeout_s, force_timeout_s=force_timeout_s) == expected
    proc.stdout.close()


@pytest.mark.parametrize(
    ("path", "query", "pre_start", "enable_heap_capture", "expected_status", "expect_active", "max_entries"),
    [
        ("/debug/pprof/heap", "", False, False, 200, False, 0),
        ("/debug/pprof/heap?capture=1&top_n=3", "", False, False, 403, False, 0),
        ("/debug/pprof/heap", "capture=true&limit=4", False, False, 403, False, 0),
        ("/debug/pprof/heap?capture=1&top_n=3", "", False, True, 200, True, 3),
        ("/debug/pprof/heap", "capture=true&limit=4", False, True, 200, True, 4),
        ("/debug/pprof/heap", "top_n=5", True, False, 200, True, 5),
        ("/debug/pprof/heap", "top_n=invalid", False, True, 200, True, 20),
    ],
    ids=[
        "inactive-default",
        "query-inline-capture-denied",
        "query-arg-capture-denied",
        "query-inline-capture-allowed",
        "query-arg-capture-allowed",
        "already-tracing",
        "registry-enabled",
    ],
)
def test_zpages_heap_payload_tracemalloc_opt_in_and_zero_overhead(
    path: str,
    query: str,
    pre_start: bool,
    enable_heap_capture: bool,
    expected_status: int,
    expect_active: bool,
    max_entries: int,
) -> None:
    """Verify /debug/pprof/heap keeps tracemalloc off unless enable_heap_capture is enabled."""
    was_tracing = tracemalloc.is_tracing()
    if was_tracing:
        tracemalloc.stop()
    try:
        if pre_start:
            tracemalloc.start()
        zpages = ZPagesRegistry("heap-test", enable_heap_capture=enable_heap_capture)
        allocations = [bytearray(4096) for _ in range(16)]
        status, raw = zpages.handle_zpage(path, query=query) if query else zpages.handle_zpage(path)
        assert status == expected_status
        payload = decode_json(raw)
        assert payload["service"] == "heap-test"
        assert payload["tracemalloc_active"] is expect_active
        assert len(allocations) == 16

        if expected_status == 403:
            assert payload["error"] == "heap_capture_disabled"
            assert tracemalloc.is_tracing() is False
            return

        assert payload["status"] == "ok"
        assert isinstance(payload["gc_count"], list)
        assert len(payload["gc_count"]) == 3
        assert isinstance(payload["allocated_blocks"], int)
        assert payload["allocated_blocks"] > 0

        if expect_active:
            assert tracemalloc.is_tracing() is True
            assert isinstance(payload["current_bytes"], int)
            assert isinstance(payload["peak_bytes"], int)
            assert payload["peak_bytes"] >= payload["current_bytes"] >= 0
            top = payload["top_allocations"]
            assert isinstance(top, list)
            assert len(top) <= max_entries
            for entry in top:
                assert isinstance(entry["size_bytes"], int)
                assert isinstance(entry["count"], int)
                assert isinstance(entry["traceback"], list)
                for frame_ref in entry["traceback"]:
                    assert "/" not in frame_ref
                    assert "\\" not in frame_ref
        else:
            assert tracemalloc.is_tracing() is False
            assert payload["current_bytes"] is None
            assert payload["peak_bytes"] is None
            assert payload["top_allocations"] == []
    finally:
        if tracemalloc.is_tracing() and not was_tracing:
            tracemalloc.stop()
        elif was_tracing and not tracemalloc.is_tracing():
            tracemalloc.start()


class _RunnerStub:
    """Minimal WorkerRunner stand-in exposing lane configs and counters."""

    def __init__(self, lanes: dict[str, LaneConfig], metrics: dict[str, LaneMetrics]) -> None:
        self.lanes = lanes
        self.metrics = metrics


async def test_health_probe_prometheus_metrics_renders_lanes_and_backlog() -> None:
    """HealthProbeServer.render_prometheus_metrics formats lane counters, concurrency, and queue backlog."""
    lame_duck = LameDuckController()
    zpages = ZPagesRegistry("vertebra-worker", lame_duck=lame_duck)
    runner = _RunnerStub(
        lanes={
            "default": LaneConfig(queue_name="default", concurrency=8),
            'etl"quoted': LaneConfig(queue_name='etl"quoted', concurrency=2),
        },
        metrics={
            "default": LaneMetrics(queue_name="default", in_flight=3, processed_total=42, failed_total=1),
            'etl"quoted': LaneMetrics(queue_name='etl"quoted', in_flight=0, processed_total=7, failed_total=0),
        },
    )

    async def backlog_provider() -> dict[str, int]:
        return {"default": 12, "etl": 5}

    probe = HealthProbeServer(zpages, worker_runner=runner, metrics_provider=backlog_provider)
    output = await probe.render_prometheus_metrics()

    assert "# TYPE vertebra_worker_ready gauge\nvertebra_worker_ready 1" in output
    assert 'vertebra_worker_lane_in_flight{lane="default"} 3' in output
    assert 'vertebra_worker_lane_completed_total{lane="default"} 42' in output
    assert 'vertebra_worker_lane_failed_total{lane="default"} 1' in output
    assert 'vertebra_worker_lane_concurrency{lane="default"} 8' in output
    assert 'vertebra_worker_lane_completed_total{lane="etl\\"quoted"} 7' in output
    assert 'vertebra_worker_queue_backlog{queue="default"} 12' in output
    assert 'vertebra_worker_queue_backlog{queue="etl"} 5' in output

    lame_duck.enter_lame_duck()
    draining_output = await probe.render_prometheus_metrics()
    assert "vertebra_worker_ready 0" in draining_output


async def test_health_probe_prometheus_metrics_with_sync_provider_and_real_runner() -> None:
    """HealthProbeServer supports synchronous metrics_provider callbacks and real WorkerRunner instances."""
    zpages = ZPagesRegistry("vertebra-worker")
    runner = WorkerRunner([LaneConfig(queue_name="io", concurrency=4)])
    probe = HealthProbeServer(zpages, worker_runner=runner, metrics_provider=lambda: {"io": 9})
    output = await probe.render_prometheus_metrics()
    assert 'vertebra_worker_lane_concurrency{lane="io"} 4' in output
    assert 'vertebra_worker_queue_backlog{queue="io"} 9' in output


@pytest.mark.parametrize(
    ("extra_args", "expected_probe"),
    [
        ([], ("127.0.0.1", 8000)),
        (["--health-port", "9100"], ("127.0.0.1", 9100)),
        (["--health-host", "0.0.0.0", "--health-port", "9101"], ("0.0.0.0", 9101)),
        (["--health-host", "0.0.0.0"], ("0.0.0.0", 8000)),
    ],
)
def test_run_worker_only_cli_wires_health_probe_options(
    monkeypatch: pytest.MonkeyPatch,
    extra_args: list[str],
    expected_probe: tuple[str, int],
) -> None:
    """Vtb run --worker-only forwards --health-host and --health-port to execute_worker_cli."""
    captured: dict[str, Any] = {}

    def fake_execute(app_path: str, **kwargs: Any) -> int:
        captured["app_path"] = app_path
        captured.update(kwargs)
        return 0

    monkeypatch.setattr("vertebra.cli.workers.execute_worker_cli", fake_execute)

    result = CliRunner().invoke(run, ["demo:app", "--worker-only", "--no-banner", *extra_args])
    assert result.exit_code == 0, result.output
    assert captured["health_probe"] == expected_probe


def test_zpages_sharded_rpc_counters_and_observation_tracker_under_concurrency() -> None:
    """Sharded ZPagesRegistry.record_rpc aggregates exact counts across threads and tracker supports on_direct_submit."""
    zpages = ZPagesRegistry("rpcz-stress")
    workers = 8
    per_worker = 250
    barrier = threading.Barrier(workers)

    def _record(worker_id: int) -> None:
        barrier.wait(timeout=5.0)
        for idx in range(per_worker):
            zpages.record_rpc("GET /orders", ok=(idx % 5 != 0))
            zpages.record_rpc(f"GET /worker-{worker_id}", ok=True)

    with ThreadPoolExecutor(max_workers=workers) as pool:
        futs = [pool.submit(_record, wid) for wid in range(workers)]
        for fut in futs:
            fut.result(timeout=10.0)

    status, raw = zpages.handle_zpage("/rpcz")
    assert status == 200
    snapshot = decode_json(raw)
    assert snapshot["GET /orders"] == {
        "count": workers * per_worker,
        "errors": workers * (per_worker // 5),
    }
    for wid in range(workers):
        assert snapshot[f"GET /worker-{wid}"] == {"count": per_worker, "errors": 0}

    plugin = ZPagesPlugin(ZPagesConfig(discover_platform_adapters=False))
    app = Vertebra(plugins=[plugin])

    @app.get("/ping")
    def ping() -> dict[str, bool]:
        return {"ok": True}

    tracker: Any = plugin._make_rpc_tracker()
    ping_id = next(info.handler_id for info in app.handler_index.values() if info.path == "/ping")
    req = Request.from_parts("GET", "/ping", b"", handler_id=ping_id)
    tracker.on_direct_submit(req, 200)
    tracker.on_direct_submit(req, 503)
    unmatched = Request.from_parts("GET", "/missing", b"", handler_id=0)
    tracker.on_direct_submit(unmatched, 404)

    _, plugin_raw = plugin.registry.handle_zpage("/rpcz")
    plugin_rpcz = decode_json(plugin_raw)
    assert plugin_rpcz["GET /ping"] == {"count": 2, "errors": 1}
    assert plugin_rpcz["unmatched"] == {"count": 1, "errors": 0}


def test_zpages_record_rpc_spreads_page_aligned_thread_ids(monkeypatch: pytest.MonkeyPatch) -> None:
    """ZPagesRegistry.record_rpc distributes 8 MiB-aligned glibc-like thread IDs across multiple shards."""
    zpages = ZPagesRegistry("rpcz-spread")
    current_ident = [0]
    monkeypatch.setattr(threading, "get_ident", lambda: current_ident[0])

    for idx in range(32):
        current_ident[0] = 0x7F00_0000_0000 + idx * 0x80_0000
        zpages.record_rpc("GET /aligned", ok=True)

    populated = sum(1 for _lock, stats in zpages._rpc_shards if stats)
    assert populated >= 8
    _, raw = zpages.handle_zpage("/rpcz")
    assert decode_json(raw)["GET /aligned"] == {"count": 32, "errors": 0}
