"""Unit tests for Vertebra OpenTelemetry trace context, span ring, pool, and event-loop recorders."""

import asyncio
import gc
import sys
import threading
import weakref
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any

import msgspec
import pytest

import vertebra.telemetry.otel as otel_module
from vertebra.build.codegen._ir import ObjectType
from vertebra.framework.telemetry import TelemetryConfig
from vertebra.server.platform import CgroupQuota, LameDuckController, ZPagesRegistry
from vertebra.telemetry import (
    EventLoopMetricSample,
    EventLoopRecorder,
    GenAiMetricSample,
    GenAiRecorder,
    GenAiUsage,
    SpanData,
    SpanExporter,
    SqlTracePropagator,
    TraceContext,
)
from vertebra.telemetry.otel import DbPoolMetricSample, DbPoolRecorder
from vertebra.testing._capture import _CapturedDirectResult
from vertebra.utils.module_loader import reset_dependency_cache
from vertebra.utils.serializers import decode_json, encode_json_bytes


def test_span_ring_genai_metrics_cgroup_and_zpages(tmp_path: Path) -> None:
    """Verify SpanExporter, GenAiRecorder, cgroup v2 quota reader, and z-pages."""
    ring = SpanExporter(capacity=2)
    ring.record_span(
        SpanData(
            name="GET /orders",
            trace_id="4bf92f3577b34da6a3ce929d0e0e4736",
            span_id="00f067aa0ba902b7",
            parent_span_id=None,
            start_ns=100,
            duration_ns=500,
        )
    )
    assert len(ring.drain_spans()) == 1

    genai = GenAiRecorder()
    sample = genai.record_generation(
        model="gemini-2.5-pro",
        input_tokens=120,
        output_tokens=45,
        duration_seconds=0.42,
    )
    assert isinstance(sample, GenAiMetricSample)
    assert sample.input_tokens == 120
    assert len(genai.samples) == 1

    trace_sample = TraceContext(trace_id="4bf92f3577b34da6a3ce929d0e0e4736", span_id="00f067aa0ba902b7")
    usage_sample = GenAiUsage(input_tokens=10, output_tokens=5)
    pool_sample = DbPoolMetricSample(
        pool_name="primary",
        active_leases=2,
        primary_in_use=2,
        overflow_in_use=0,
        max_capacity=8,
        waiting_threads=0,
        total_timeouts=0,
        total_reclaimed=0,
        statement_cache_hits=10,
        statement_cache_misses=1,
        quarantined=1,
        total_quarantined=3,
        total_disposed=2,
    )
    span_sample = SpanData(
        name="GET /orders",
        trace_id="4bf92f3577b34da6a3ce929d0e0e4736",
        span_id="00f067aa0ba902b7",
        parent_span_id=None,
        start_ns=100,
        duration_ns=500,
    )
    decoded_pool = decode_json(encode_json_bytes(pool_sample))
    assert decoded_pool["pool_name"] == "primary"
    assert decoded_pool["active_leases"] == 2
    assert decoded_pool["primary_in_use"] == 2
    assert decoded_pool["overflow_in_use"] == 0
    assert decoded_pool["max_capacity"] == 8
    assert decoded_pool["total_reclaimed"] == 0
    assert decoded_pool["quarantined"] == 1
    assert decoded_pool["total_quarantined"] == 3
    assert decoded_pool["total_disposed"] == 2
    decoded_trace = decode_json(encode_json_bytes(trace_sample))
    assert decoded_trace["trace_id"] == "4bf92f3577b34da6a3ce929d0e0e4736"
    assert decoded_trace["span_id"] == "00f067aa0ba902b7"
    decoded_usage = decode_json(encode_json_bytes(usage_sample))
    assert decoded_usage["input_tokens"] == 10
    assert decoded_usage["output_tokens"] == 5
    decoded_genai = decode_json(encode_json_bytes(sample))
    assert decoded_genai["model"] == "gemini-2.5-pro"
    assert decoded_genai["input_tokens"] == 120
    assert decoded_genai["output_tokens"] == 45
    decoded_span = decode_json(encode_json_bytes(span_sample))
    assert decoded_span["name"] == "GET /orders"
    assert decoded_span["duration_ns"] == 500
    assert isinstance(hash(trace_sample), int)
    assert isinstance(hash(usage_sample), int)

    cpu_max = tmp_path / "cpu.max"
    mem_max = tmp_path / "memory.max"
    cpu_max.write_text("250000 100000\n", encoding="utf-8")
    mem_max.write_text("1073741824\n", encoding="utf-8")
    quota = CgroupQuota.detect(cpu_max_path=cpu_max, memory_max_path=mem_max)
    assert quota.cpu_quota_cores == 2.5
    assert quota.effective_workers == 3
    assert quota.memory_max_bytes == 1073741824

    lame_duck = LameDuckController()
    zpages = ZPagesRegistry("vertebra-api", lame_duck=lame_duck)
    assert isinstance(ZPagesRegistry.discover_adapters(), list)
    zpages.set_var("workers", quota.effective_workers)
    zpages.record_rpc("OrdersService/GetOrder", ok=True)

    code_ok, _ = zpages.handle_zpage("/healthz")
    assert code_ok == 200
    lame_duck.enter_lame_duck()
    code_drain, body_drain = zpages.handle_zpage("/healthz")
    assert code_drain == 503
    assert msgspec.json.decode(body_drain)["status"] == "lame_duck"


@pytest.mark.parametrize("recorder_kind", ["span", "genai", "db_pool"])
def test_telemetry_recorders_conserve_items_under_concurrent_record_and_drain(recorder_kind: str) -> None:
    """Verify SpanExporter, GenAiRecorder, and DbPoolRecorder lose or duplicate zero items under concurrency."""
    writer_count = 4
    items_per_writer = 200
    total_expected = writer_count * items_per_writer
    barrier = threading.Barrier(writer_count + 1)
    drained_ids: list[str] = []

    if recorder_kind == "span":
        exporter = SpanExporter(capacity=2048)

        def _write_span(worker_id: int) -> None:
            barrier.wait(timeout=5.0)
            for idx in range(items_per_writer):
                exporter.record_span(
                    SpanData(
                        name=f"w{worker_id}:{idx}",
                        trace_id="4bf92f3577b34da6a3ce929d0e0e4736",
                        span_id="00f067aa0ba902b7",
                    )
                )

        def _drain_span() -> list[str]:
            return [item.name for item in exporter.drain_spans()]

        writer_fn = _write_span
        drain_fn = _drain_span
    elif recorder_kind == "genai":
        genai_rec = GenAiRecorder(max_samples=2048)

        def _write_genai(worker_id: int) -> None:
            barrier.wait(timeout=5.0)
            for idx in range(items_per_writer):
                genai_rec.record_generation(
                    model=f"w{worker_id}:{idx}",
                    input_tokens=1,
                    output_tokens=1,
                    duration_seconds=0.01,
                    usd_cost=0.0,
                )

        def _drain_genai() -> list[str]:
            return [item.model for item in genai_rec.drain()]

        writer_fn = _write_genai
        drain_fn = _drain_genai
    else:
        pool_rec = DbPoolRecorder()

        def _write_pool(worker_id: int) -> None:
            barrier.wait(timeout=5.0)
            for idx in range(items_per_writer):
                pool_rec.record_sample(
                    DbPoolMetricSample(
                        pool_name=f"w{worker_id}:{idx}",
                        active_leases=1,
                        primary_in_use=1,
                        overflow_in_use=0,
                        max_capacity=4,
                        waiting_threads=0,
                        total_timeouts=0,
                        total_reclaimed=0,
                        statement_cache_hits=0,
                        statement_cache_misses=0,
                    )
                )

        def _drain_pool() -> list[str]:
            return [item.pool_name for item in pool_rec.drain_samples()]

        writer_fn = _write_pool
        drain_fn = _drain_pool

    done_writing = threading.Event()

    def _drainer() -> None:
        barrier.wait(timeout=5.0)
        while not done_writing.is_set():
            drained_ids.extend(drain_fn())
        drained_ids.extend(drain_fn())

    with ThreadPoolExecutor(max_workers=writer_count + 1) as executor:
        drainer_fut = executor.submit(_drainer)
        writer_futs = [executor.submit(writer_fn, wid) for wid in range(writer_count)]
        for fut in writer_futs:
            fut.result(timeout=10.0)
        done_writing.set()
        drainer_fut.result(timeout=10.0)

    assert len(drained_ids) == total_expected
    assert len(set(drained_ids)) == total_expected


@pytest.mark.parametrize("max_samples", [4, 10])
def test_event_loop_recorder_ring_bounding_percentiles_and_latest_by_shard(max_samples: int) -> None:
    """Verify EventLoopRecorder ring bounding, lag_histogram percentiles, latest_by_shard, and thread safety."""
    recorder = EventLoopRecorder(max_samples=max_samples)
    assert recorder.samples() == []
    assert recorder.latest_by_shard() == {}
    empty_hist = recorder.lag_histogram()
    assert empty_hist.count == 0
    assert empty_hist.sum == 0.0
    assert empty_hist.p50 == 0.0
    assert empty_hist.p99 == 0.0

    total_items = max_samples + 6
    for idx in range(total_items):
        sample = EventLoopMetricSample(
            shard_id=idx % 2,
            backend="uvloop",
            lag_ms=float(idx + 1),
            active_tasks=idx + 2,
            pending_callbacks=idx % 3,
            unhandled_exceptions=1 if idx == total_items - 1 else 0,
            recorded_at_ns=1_000_000 + idx,
        )
        recorder.record(sample)

    retained = recorder.samples()
    assert len(retained) == max_samples
    assert retained[0].lag_ms == float(total_items - max_samples + 1)
    assert retained[-1].lag_ms == float(total_items)

    decoded_sample = decode_json(encode_json_bytes(retained[-1]))
    assert decoded_sample["backend"] == "uvloop"
    assert decoded_sample["unhandled_exceptions"] == 1
    assert decoded_sample["recorded_at_ns"] == 1_000_000 + total_items - 1

    latest = recorder.latest_by_shard()
    assert set(latest.keys()) == {0, 1}
    assert latest[(total_items - 1) % 2].lag_ms == float(total_items)
    assert latest[(total_items - 2) % 2].lag_ms == float(total_items - 1)
    latest.clear()
    assert len(recorder.latest_by_shard()) == 2

    hist = recorder.lag_histogram()
    assert hist.count == total_items
    assert hist.min == 1.0
    assert hist.max == float(total_items)
    assert hist.sum == float(sum(range(1, total_items + 1)))
    assert hist.p50 > 0.0
    assert hist.p90 >= hist.p50
    assert hist.p99 >= hist.p90
    assert any(bucket.count > 0 for bucket in hist.buckets)
    decoded_hist = decode_json(encode_json_bytes(hist))
    assert decoded_hist["count"] == total_items

    concurrent_recorder = EventLoopRecorder(max_samples=512)
    barrier = threading.Barrier(4)

    def _writer(shard_id: int) -> None:
        barrier.wait(timeout=5.0)
        for step in range(50):
            concurrent_recorder.record(
                EventLoopMetricSample(
                    shard_id=shard_id,
                    backend="asyncio",
                    lag_ms=0.5 + step * 0.1,
                    active_tasks=step,
                    recorded_at_ns=step + 1,
                )
            )

    with ThreadPoolExecutor(max_workers=4) as executor:
        futures = [executor.submit(_writer, sid) for sid in range(4)]
        for fut in futures:
            fut.result(timeout=10.0)
    assert concurrent_recorder.lag_histogram().count == 200
    assert set(concurrent_recorder.latest_by_shard()) == {0, 1, 2, 3}


@pytest.mark.parametrize("mode", ["gauge", "up_down_counter", "absent", "disabled"])
def test_event_loop_recorder_otel_meter_bridge_and_absent_fallback(
    mode: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify optional opentelemetry.metrics emission and zero-overhead fallback when absent or disabled."""
    histogram_records: list[tuple[float, dict[str, Any]]] = []
    task_records: list[tuple[str, int, dict[str, Any]]] = []
    meter_requests: list[str] = []

    class _StubHistogram:
        def record(self, value: float, attributes: dict[str, Any] | None = None) -> None:
            histogram_records.append((value, dict(attributes or {})))

    class _StubGauge:
        def set(self, value: int, attributes: dict[str, Any] | None = None) -> None:
            task_records.append(("set", value, dict(attributes or {})))

    class _StubUpDownCounter:
        def add(self, value: int, attributes: dict[str, Any] | None = None) -> None:
            task_records.append(("add", value, dict(attributes or {})))

    if mode == "absent":
        monkeypatch.setitem(sys.modules, "opentelemetry", None)
        monkeypatch.setitem(sys.modules, "opentelemetry.metrics", None)
        reset_dependency_cache("opentelemetry")
        reset_dependency_cache("opentelemetry.metrics")
    else:

        class _StubOtelPackage(ModuleType):
            metrics: Any

        class _StubMetricsModule(ModuleType):
            get_meter: Any

        otel_pkg = _StubOtelPackage("opentelemetry")
        metrics_mod = _StubMetricsModule("opentelemetry.metrics")

        def _get_meter(name: str) -> Any:
            if mode == "disabled":
                raise AssertionError("get_meter must not be called when emit_otel=False")
            meter_requests.append(name)
            if mode == "gauge":
                return SimpleNamespace(
                    create_histogram=lambda *_a, **_kw: _StubHistogram(),
                    create_gauge=lambda *_a, **_kw: _StubGauge(),
                )
            return SimpleNamespace(
                create_histogram=lambda *_a, **_kw: _StubHistogram(),
                create_up_down_counter=lambda *_a, **_kw: _StubUpDownCounter(),
            )

        metrics_mod.get_meter = _get_meter
        otel_pkg.metrics = metrics_mod
        monkeypatch.setitem(sys.modules, "opentelemetry", otel_pkg)
        monkeypatch.setitem(sys.modules, "opentelemetry.metrics", metrics_mod)
        reset_dependency_cache("opentelemetry")
        reset_dependency_cache("opentelemetry.metrics")

    try:
        recorder = EventLoopRecorder(
            max_samples=16,
            emit_otel=(mode != "disabled"),
            meter_name="vertebra.test.loop",
        )
        recorder.record(
            EventLoopMetricSample(
                shard_id=0,
                backend="zuvloop",
                lag_ms=1.5,
                active_tasks=5,
                recorded_at_ns=100,
            )
        )
        recorder.record(
            EventLoopMetricSample(
                shard_id=0,
                backend="zuvloop",
                lag_ms=3.25,
                active_tasks=2,
                recorded_at_ns=200,
            )
        )

        assert len(recorder.samples()) == 2
        if mode == "gauge":
            assert meter_requests == ["vertebra.test.loop"]
            assert histogram_records == [
                (1.5, {"shard_id": 0, "backend": "zuvloop"}),
                (3.25, {"shard_id": 0, "backend": "zuvloop"}),
            ]
            assert task_records == [
                ("set", 5, {"shard_id": 0, "backend": "zuvloop"}),
                ("set", 2, {"shard_id": 0, "backend": "zuvloop"}),
            ]
        elif mode == "up_down_counter":
            assert meter_requests == ["vertebra.test.loop"]
            assert task_records == [
                ("add", 5, {"shard_id": 0, "backend": "zuvloop"}),
                ("add", -3, {"shard_id": 0, "backend": "zuvloop"}),
            ]
        else:
            assert meter_requests == []
            assert histogram_records == []
            assert task_records == []
    finally:
        reset_dependency_cache("opentelemetry")
        reset_dependency_cache("opentelemetry.metrics")


@pytest.mark.parametrize(
    ("py_version", "loop_kind", "expected"),
    [
        ((3, 14, 0), "stdlib", False),
        ((3, 13, 0), "zuvloop_attrs", False),
        ((3, 14, 0), "zuvloop_attrs", True),
        ((3, 15, 0), "zuvloop_hook", True),
        ((3, 14, 0), "none", False),
    ],
)
def test_event_loop_recorder_configure_zuvloop(
    py_version: tuple[int, int, int],
    loop_kind: str,
    expected: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify configure_zuvloop returns False on stdlib or <3.14 loops and True on supported zuvloop loops."""
    monkeypatch.setattr(sys, "version_info", py_version)
    recorder = EventLoopRecorder(meter_name="vertebra.zuvloop.test")

    if loop_kind == "stdlib":
        stdlib_loop = asyncio.new_event_loop()
        try:
            original_slow = stdlib_loop.slow_callback_duration
            assert recorder.configure_zuvloop(stdlib_loop, metrics_interval_ms=250, slow_callback_ms=50.0) is False
            assert stdlib_loop.slow_callback_duration == original_slow
        finally:
            stdlib_loop.close()
        return

    if loop_kind == "none":
        assert recorder.configure_zuvloop(None) is False
        return

    if loop_kind == "zuvloop_attrs":

        class _StubZuvLoop:
            __module__ = "zuvloop"

            def __init__(self) -> None:
                self.metrics_interval = 10.0
                self.slow_callback_cpu_time_enabled = False
                self.slow_callback_duration = 0.1

        stub_loop = _StubZuvLoop()
        result = recorder.configure_zuvloop(stub_loop, metrics_interval_ms=250, slow_callback_ms=50.0)
        assert result is expected
        if expected:
            assert stub_loop.metrics_interval == pytest.approx(0.25)
            assert stub_loop.slow_callback_cpu_time_enabled is True
            assert stub_loop.slow_callback_duration == pytest.approx(0.05)
        else:
            assert stub_loop.metrics_interval == 10.0
        return

    hook_calls: list[dict[str, Any]] = []
    registered_callbacks: list[Callable[[EventLoopMetricSample], None]] = []

    class _HookedZuvLoop:
        __module__ = "zuvloop._loop"

        def __init__(self) -> None:
            self.slow_callback_duration = 0.1

        def configure_telemetry(
            self,
            *,
            metrics_interval_ms: int,
            slow_callback_ms: float,
            meter_name: str,
        ) -> None:
            hook_calls.append(
                {
                    "metrics_interval_ms": metrics_interval_ms,
                    "slow_callback_ms": slow_callback_ms,
                    "meter_name": meter_name,
                }
            )

        def set_metrics_callback(self, callback: Callable[[EventLoopMetricSample], None]) -> None:
            registered_callbacks.append(callback)

    hooked_loop = _HookedZuvLoop()
    assert recorder.configure_zuvloop(hooked_loop, metrics_interval_ms=500, slow_callback_ms=75.0) is True
    assert hook_calls == [
        {
            "metrics_interval_ms": 500,
            "slow_callback_ms": 75.0,
            "meter_name": "vertebra.zuvloop.test",
        }
    ]
    assert len(registered_callbacks) == 1
    registered_callbacks[0](
        EventLoopMetricSample(
            shard_id=2,
            backend="zuvloop",
            lag_ms=0.75,
            active_tasks=3,
            recorded_at_ns=999,
        )
    )
    assert recorder.latest_by_shard()[2].lag_ms == pytest.approx(0.75)


def test_trace_context_generate_splits_one_entropy_read_into_both_ids(monkeypatch: pytest.MonkeyPatch) -> None:
    """TraceContext.generate calls native new_trace_ids once and formats a valid W3C traceparent."""
    calls = 0
    expected_trace = bytes(range(16)).hex()
    expected_span = bytes(range(16, 24)).hex()

    def fake_new_trace_ids() -> tuple[str, str]:
        nonlocal calls
        calls += 1
        return expected_trace, expected_span

    monkeypatch.setattr(otel_module, "new_trace_ids", fake_new_trace_ids)

    generated = TraceContext.generate(sampled=False)

    assert calls == 1
    assert generated == TraceContext(trace_id=expected_trace, span_id=expected_span, trace_flags=0)
    assert TraceContext.parse(generated.format()) == generated


@pytest.mark.parametrize(
    ("struct_cls", "expected_gc"),
    [
        (SpanData, True),
        (TelemetryConfig, True),
        (ObjectType, True),
        (_CapturedDirectResult, True),
        (TraceContext, False),
    ],
)
def test_audited_telemetry_build_and_testing_struct_gc_config(
    struct_cls: type[msgspec.Struct],
    expected_gc: bool,
) -> None:
    """Verify cyclic-capable structs track GC while flat primitive TraceContext retains gc=False."""
    assert struct_cls.__struct_config__.gc is expected_gc


def test_cyclic_span_data_attributes_collect_under_gc() -> None:
    """Verify a reference cycle through SpanData.attributes is reclaimed by gc.collect()."""

    class _CycleSentinel:
        pass

    sentinel = _CycleSentinel()
    attrs: dict[str, Any] = {"sentinel": sentinel}
    span = SpanData(
        name="GET /cycle",
        trace_id="4bf92f3577b34da6a3ce929d0e0e4736",
        span_id="00f067aa0ba902b7",
        attributes=attrs,
    )
    attrs["self_span"] = span
    assert gc.is_tracked(span) is True
    ref = weakref.ref(sentinel)
    del span
    del attrs
    del sentinel
    gc.collect()
    assert ref() is None


def test_genai_recorder_is_bounded_and_drains() -> None:
    """Verify GenAiRecorder bounds retained samples via deque maxlen and drains atomically."""
    from vertebra.telemetry import GenAiRecorder

    recorder = GenAiRecorder(max_samples=8)
    for idx in range(20):
        recorder.record_generation(
            model=f"gemini-model-{idx}",
            input_tokens=10 + idx,
            output_tokens=5 + idx,
            duration_seconds=0.1,
        )

    assert len(recorder.samples) == 8
    assert recorder.samples[0].model == "gemini-model-12"
    assert recorder.samples[-1].model == "gemini-model-19"

    drained = recorder.drain()
    assert len(drained) == 8
    assert drained[0].model == "gemini-model-12"
    assert len(recorder.samples) == 0


class DummyOracleConn:
    """In-memory stub for python-oracledb Thin connection attributes."""

    def __init__(self) -> None:
        self.module: str | None = None
        self.action: str | None = None
        self.ecid: str | None = None
        self.client_identifier: str | None = None


def test_zero_rtt_oracle_and_postgres_sqlcommenter_and_sanitizer() -> None:
    """Verify Oracle zero-RTT attribute piggybacking, Postgres sqlcommenter, and SQL sanitization."""
    trace = TraceContext(
        trace_id="4bf92f3577b34da6a3ce929d0e0e4736",
        span_id="00f067aa0ba902b7",
        trace_flags=1,
    )
    conn = DummyOracleConn()
    applied = SqlTracePropagator.apply_oracle_trace(
        conn,
        trace,
        module="VertebraAPI",
        action="orders.list",
        client_identifier="tenant-42",
    )
    assert applied["ecid"] == "4bf92f3577b34da6a3ce929d0e0e4736:00f067aa0ba902b7"
    assert conn.module == "VertebraAPI"
    assert conn.action == "orders.list"
    assert conn.ecid == "4bf92f3577b34da6a3ce929d0e0e4736:00f067aa0ba902b7"
    assert conn.client_identifier == "tenant-42"

    commented = SqlTracePropagator.append_sqlcommenter(
        "SELECT id FROM orders WHERE status = $1;",
        trace,
        route="/orders",
    )
    assert commented.endswith(
        "/*db_driver='vertebra-pg',route='%2Forders',traceparent='00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01'*/;"
    )

    sanitized = SqlTracePropagator.sanitize_sql("SELECT * FROM items WHERE id IN (10, 20, 30, 40)")
    assert sanitized == "SELECT * FROM items WHERE id IN (?)"


def test_span_buffer_cyclic_gc_collection() -> None:
    """Verify a reference cycle stored in native SpanBuffer is reclaimed by gc.collect()."""
    from vertebra._vertebra import SpanBuffer

    class _CycleNode:
        buf: Any

    node = _CycleNode()
    buf = SpanBuffer(capacity=4)
    node.buf = buf
    buf.push(node)
    ref = weakref.ref(node)
    del buf
    del node
    gc.collect()
    assert ref() is None


def test_trace_context_uses_native_trace_and_span_id_generators(monkeypatch: pytest.MonkeyPatch) -> None:
    """TraceContext.generate and new_child produce valid W3C hex IDs via native _vertebra generators."""
    root = TraceContext.generate()
    assert len(root.trace_id) == 32
    assert len(root.span_id) == 16
    assert int(root.trace_id, 16) > 0
    assert int(root.span_id, 16) > 0

    child = root.new_child()
    assert child.trace_id == root.trace_id
    assert len(child.span_id) == 16
    assert child.span_id != root.span_id

    monkeypatch.setattr(otel_module, "new_trace_ids", lambda: ("a" * 32, "b" * 16))
    monkeypatch.setattr(otel_module, "new_span_id", lambda: "c" * 16)
    stub_root = TraceContext.generate(sampled=False)
    assert stub_root.trace_id == "a" * 32
    assert stub_root.span_id == "b" * 16
    assert stub_root.trace_flags == 0
    assert stub_root.new_child().span_id == "c" * 16


def test_db_pool_recorder_is_bounded_with_deque_maxlen() -> None:
    """DbPoolRecorder retains at most max_samples newest entries and preserves default construction."""
    default_rec = DbPoolRecorder()
    assert default_rec.max_samples == 1024

    bounded = DbPoolRecorder(max_samples=3)
    assert bounded.max_samples == 3
    for idx in range(5):
        bounded.record_sample(
            DbPoolMetricSample(
                pool_name=f"pool-{idx}",
                active_leases=idx,
                primary_in_use=idx,
                overflow_in_use=0,
                max_capacity=8,
                waiting_threads=0,
                total_timeouts=0,
                total_reclaimed=0,
                statement_cache_hits=0,
                statement_cache_misses=0,
            )
        )
    assert [sample.pool_name for sample in bounded.samples] == ["pool-2", "pool-3", "pool-4"]
    drained = bounded.drain_samples()
    assert [sample.pool_name for sample in drained] == ["pool-2", "pool-3", "pool-4"]
    assert bounded.samples == ()
