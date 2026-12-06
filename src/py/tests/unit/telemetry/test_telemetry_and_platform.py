"""Unit tests for Vertebra non-blocking logger, zero-RTT DB trace propagation, and platform z-pages."""

from __future__ import annotations

import ast
import asyncio
import contextlib
import http.client
import importlib
import logging
import os
import signal
import socket
import subprocess
import sys
import sysconfig
import textwrap
import threading
import time
from collections.abc import AsyncIterator, Callable, Iterator
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Annotated, Any

import msgspec
import pytest

import vertebra
import vertebra.server.platform as platform_module
import vertebra.telemetry as telemetry_pkg
import vertebra.telemetry.otel as otel_module
import vertebra.telemetry.plugin as telemetry_plugin_module
from vertebra._vertebra import Request as NativeRequest
from vertebra._vertebra import Response as NativeResponse
from vertebra.framework import HTTPException, Vertebra
from vertebra.framework._app import _make_handler_id
from vertebra.framework.di import Dependency, TypeDependency
from vertebra.server._dispatch import (
    BatchDispatchPlan,
    _await_async_item,
    _materialize_response,
    _run_before_send_sync,
    compile_handler_spec,
    dispatch_batch,
    partition_batch,
)
from vertebra.server._exception_policy import apply_before_send_sync
from vertebra.server._loops import EventLoopPool, LoopBackend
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
from vertebra.supervisor._supervisor import EmbeddedPythonRuntime, find_server_binary
from vertebra.telemetry import (
    EventLoopMetricSample,
    EventLoopRecorder,
    GenAiMetricSample,
    GenAiRecorder,
    GenAiUsage,
    LoggingConfig,
    LogHandler,
    LogSink,
    OpenSpanInfo,
    SpanData,
    SpanExporter,
    SqlTracePropagator,
    TelemetryConfig,
    TelemetryPlugin,
    TraceContext,
)
from vertebra.telemetry.otel import (
    DbPoolMetricSample,
    DbPoolRecorder,
)
from vertebra.typing import MissingDependencyError
from vertebra.utils.module_loader import reset_dependency_cache
from vertebra.utils.serializers import decode_json, encode_json_bytes


class DummyOracleConn:
    """In-memory stub for python-oracledb Thin connection attributes."""

    def __init__(self) -> None:
        self.module: str | None = None
        self.action: str | None = None
        self.ecid: str | None = None
        self.client_identifier: str | None = None


def test_w3c_traceparent_and_non_blocking_rust_log_handler() -> None:
    """Verify W3C traceparent parsing and non-blocking msgspec JSON log emission."""
    raw = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
    parsed = TraceContext.parse(raw)
    assert parsed is not None
    assert parsed.is_sampled
    assert parsed.format() == raw

    TraceContext.set_current(parsed)
    assert TraceContext.current() == parsed
    sink = LogSink(capacity=4, overflow_policy="drop_oldest")
    handler = LogHandler(sink, trace_context_getter=TraceContext.current)
    logger = logging.getLogger("vertebra.test.stage10")
    logger.setLevel(logging.INFO)
    logger.addHandler(handler)
    try:
        logger.info("request completed")
    finally:
        logger.removeHandler(handler)
        TraceContext.set_current(None)

    drained = sink.drain()
    assert len(drained) == 1
    decoded = msgspec.json.decode(drained[0])
    assert decoded["message"] == "request completed"
    assert decoded["trace_id"] == "4bf92f3577b34da6a3ce929d0e0e4736"
    assert decoded["span_id"] == "00f067aa0ba902b7"


@pytest.mark.parametrize(
    ("formatter", "expected_prefix"),
    [
        pytest.param(None, "Traceback (most recent call last):", id="no-formatter"),
        pytest.param(logging.Formatter("%(message)s"), "Traceback (most recent call last):", id="stdlib-formatter"),
    ],
)
def test_log_handler_emits_exception_traceback_and_stack_info(
    formatter: logging.Formatter | None, expected_prefix: str
) -> None:
    """Verify LogHandler payloads carry plain tracebacks and stack info."""
    sink = LogSink(capacity=4, overflow_policy="drop_oldest")
    handler = LogHandler(sink, trace_context_getter=lambda: None)
    if formatter is not None:
        handler.setFormatter(formatter)
    logger = logging.getLogger("vertebra.test.log_handler_tracebacks")
    logger.setLevel(logging.INFO)
    logger.propagate = False
    logger.addHandler(handler)
    try:
        try:
            msg = "boom"
            raise ValueError(msg)
        except ValueError:
            logger.exception("request failed", stack_info=True)
        logger.info("request completed")
    finally:
        logger.removeHandler(handler)
        logger.propagate = True

    records = [line for chunk in sink.drain() for line in chunk.splitlines()]
    assert len(records) == 2
    failed = msgspec.json.decode(records[0])
    assert failed["message"] == "request failed"
    assert failed["exception"].startswith(expected_prefix)
    assert failed["exception"].endswith("ValueError: boom")
    assert failed["stack_info"].startswith("Stack (most recent call last):")
    assert "test_log_handler_emits_exception_traceback_and_stack_info" in failed["stack_info"]
    completed = msgspec.json.decode(records[1])
    assert "exception" not in completed
    assert "stack_info" not in completed


@pytest.mark.parametrize(
    ("section", "expected_log_format", "expected_json_format"),
    [
        pytest.param(None, "auto", True, id="no-pyproject"),
        pytest.param("[tool.other]\nname = 1\n", "auto", True, id="absent-section"),
        pytest.param('[tool.vertebra.logging]\nlevel = "debug"\n', "auto", True, id="section-without-format"),
        pytest.param('[tool.vertebra.logging]\nformat = "plain"\n', "plain", True, id="explicit-format"),
        pytest.param(
            '[tool.vertebra.logging]\nformat = "json"\njson_format = false\n', "json", False, id="format-wins"
        ),
        pytest.param("[tool.vertebra.logging]\njson_format = true\n", "json", True, id="json-format-true"),
        pytest.param("[tool.vertebra.logging]\njson_format = false\n", "plain", False, id="json-format-false"),
    ],
)
def test_logging_config_from_pyproject_log_format(
    tmp_path: Path, section: str | None, expected_log_format: str, expected_json_format: bool
) -> None:
    """Verify LoggingConfig.from_pyproject resolves log_format without regressing defaults."""
    pyproject = tmp_path / "pyproject.toml"
    if section is not None:
        pyproject.write_text(section, encoding="utf-8")
    cfg = LoggingConfig.from_pyproject(pyproject)
    assert cfg.log_format == expected_log_format
    assert cfg.json_format is expected_json_format
    assert cfg.queue_capacity == 8192
    assert cfg.overflow_policy == "drop_oldest"
    assert cfg.access_log_enabled is True
    assert LoggingConfig().log_format == "auto"


def test_structlog_zero_round_trip_bytes_sink(tmp_path: Path) -> None:
    """Verify structlog processor emits msgspec bytes directly to LogSink."""
    pyproject = tmp_path / "pyproject.toml"
    pyproject.write_text(
        '[tool.vertebra.logging]\nlevel = "debug"\nqueue_capacity = 2048\n',
        encoding="utf-8",
    )
    cfg = LoggingConfig.from_pyproject(pyproject)
    assert cfg.level == "DEBUG"
    assert cfg.queue_capacity == 2048

    formatter = LoggingConfig.extract_litestar_formatter(
        SimpleNamespace(formatters={"standard": {"format": "%(levelname)s:%(message)s"}})
    )
    assert formatter is not None
    assert "INFO:boot" in formatter({"level": "INFO", "message": "boot"})

    sink = LogSink(capacity=8)
    processor = sink.build_structlog_processor(lambda: ("4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7"))
    write_fn = sink.build_structlog_sink()
    for seq in range(32):
        encoded_bytes = processor(None, "info", {"event": "db.connected", "seq": seq})
        assert isinstance(encoded_bytes, bytes)
        assert write_fn(encoded_bytes)
        drained = sink.drain()
        assert len(drained) >= 1
        record = msgspec.json.decode(drained[0])
        assert record["event"] == "db.connected"
        assert record["seq"] == seq
        assert record["trace_id"] == "4bf92f3577b34da6a3ce929d0e0e4736"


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


def test_genai_recorder_is_bounded_and_drains() -> None:
    """Verify GenAiRecorder bounds retained samples via deque maxlen and drains atomically."""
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
    assert not lame_duck.is_lame_duck
    code_before, _ = zpages.handle_zpage("/healthz")
    assert code_before == 200

    worker.handle_sigterm()
    assert validated_calls == [True]
    assert lame_duck.is_lame_duck is True
    assert stop_event.is_set() is True
    code_after, body_after = zpages.handle_zpage("/healthz")
    assert code_after == 503
    assert msgspec.json.decode(body_after)["status"] == "lame_duck"
    _, varz_body = zpages.handle_zpage("/varz")
    assert msgspec.json.decode(varz_body)["worker_state"] == "draining"


@pytest.mark.parametrize("recorder_kind", ["span", "genai", "db_pool"])
def test_telemetry_recorders_conserve_items_under_concurrent_record_and_drain(recorder_kind: str) -> None:
    """Verify SpanExporter, GenAiRecorder, and DbPoolRecorder lose or duplicate zero items under concurrency."""
    writer_count = 4
    items_per_writer = 200
    total_expected = writer_count * items_per_writer
    barrier = threading.Barrier(writer_count + 1)
    drained_ids: list[str] = []
    errors: list[BaseException] = []

    if recorder_kind == "span":
        exporter = SpanExporter(capacity=2048)

        def _write_span(worker_id: int) -> None:
            try:
                barrier.wait(timeout=5.0)
                for idx in range(items_per_writer):
                    exporter.record_span(
                        SpanData(
                            name=f"w{worker_id}:{idx}",
                            trace_id="4bf92f3577b34da6a3ce929d0e0e4736",
                            span_id="00f067aa0ba902b7",
                        )
                    )
            except BaseException as exc:
                errors.append(exc)

        def _drain_span() -> list[str]:
            return [item.name for item in exporter.drain_spans()]

        writer_fn = _write_span
        drain_fn = _drain_span
    elif recorder_kind == "genai":
        genai_rec = GenAiRecorder(max_samples=2048)

        def _write_genai(worker_id: int) -> None:
            try:
                barrier.wait(timeout=5.0)
                for idx in range(items_per_writer):
                    genai_rec.record_generation(
                        model=f"w{worker_id}:{idx}",
                        input_tokens=1,
                        output_tokens=1,
                        duration_seconds=0.01,
                        usd_cost=0.0,
                    )
            except BaseException as exc:
                errors.append(exc)

        def _drain_genai() -> list[str]:
            return [item.model for item in genai_rec.drain()]

        writer_fn = _write_genai
        drain_fn = _drain_genai
    else:
        pool_rec = DbPoolRecorder()

        def _write_pool(worker_id: int) -> None:
            try:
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
            except BaseException as exc:
                errors.append(exc)

        def _drain_pool() -> list[str]:
            return [item.pool_name for item in pool_rec.drain_samples()]

        writer_fn = _write_pool
        drain_fn = _drain_pool

    done_writing = threading.Event()

    def _drainer() -> None:
        try:
            barrier.wait(timeout=5.0)
            while not done_writing.is_set():
                drained_ids.extend(drain_fn())
            drained_ids.extend(drain_fn())
        except BaseException as exc:
            errors.append(exc)

    writers = [threading.Thread(target=writer_fn, args=(wid,)) for wid in range(writer_count)]
    drainer = threading.Thread(target=_drainer)
    drainer.start()
    for t in writers:
        t.start()
    for t in writers:
        t.join(timeout=10.0)
    done_writing.set()
    drainer.join(timeout=10.0)

    assert not errors
    assert len(drained_ids) == total_expected
    assert len(set(drained_ids)) == total_expected


def test_genai_module_places_tuple_dunder_all_at_module_top() -> None:
    """Verify telemetry/genai.py defines __all__ as a tuple ahead of functions and classes."""
    repo_root = Path(__file__).resolve().parents[5]
    genai_path = repo_root / "src" / "py" / "vertebra" / "telemetry" / "genai.py"
    tree = ast.parse(genai_path.read_text(encoding="utf-8"), filename=str(genai_path))

    all_assign_line: int | None = None
    first_def_line: int | None = None
    for stmt in tree.body:
        if isinstance(stmt, ast.Assign) and any(
            isinstance(target, ast.Name) and target.id == "__all__" for target in stmt.targets
        ):
            assert isinstance(stmt.value, ast.Tuple)
            all_assign_line = stmt.lineno
        elif isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)) and first_def_line is None:
            first_def_line = stmt.lineno

    assert all_assign_line is not None
    assert first_def_line is not None
    assert all_assign_line < first_def_line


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
    errors: list[BaseException] = []

    def _writer(shard_id: int) -> None:
        try:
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
        except BaseException as exc:
            errors.append(exc)

    threads = [threading.Thread(target=_writer, args=(sid,)) for sid in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=10.0)
    assert not errors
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


@pytest.mark.parametrize(
    ("export_name", "expected_submodule"),
    [
        ("EventLoopMetricSample", "vertebra.telemetry.otel"),
        ("EventLoopRecorder", "vertebra.telemetry.otel"),
    ],
)
def test_telemetry_package_lazy_exports_resolve_without_eager_optional_imports(
    export_name: str,
    expected_submodule: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify vertebra.telemetry lazily exports EventLoopMetricSample and EventLoopRecorder without eager imports."""
    assert export_name in telemetry_pkg.__all__
    assert set(telemetry_pkg.__all__).issubset(set(dir(telemetry_pkg)))
    for public_name in telemetry_pkg.__all__:
        assert getattr(telemetry_pkg, public_name) is not None

    for mod_name in (
        "vertebra.telemetry",
        "vertebra.telemetry.db_propagation",
        "vertebra.telemetry.genai",
        "vertebra.telemetry.logger",
        "vertebra.telemetry.otel",
    ):
        monkeypatch.delitem(sys.modules, mod_name, raising=False)
    monkeypatch.delattr(vertebra, "telemetry", raising=False)
    monkeypatch.setitem(sys.modules, "opentelemetry", None)
    monkeypatch.setitem(sys.modules, "opentelemetry.metrics", None)
    reset_dependency_cache("opentelemetry")
    reset_dependency_cache("opentelemetry.metrics")

    try:
        fresh_pkg = importlib.import_module("vertebra.telemetry")
        assert expected_submodule not in sys.modules
        assert sys.modules["opentelemetry"] is None
        assert export_name in fresh_pkg.__all__
        assert export_name in dir(fresh_pkg)

        resolved = getattr(fresh_pkg, export_name)
        assert expected_submodule in sys.modules
        assert resolved.__module__ == expected_submodule
    finally:
        reset_dependency_cache("opentelemetry")
        reset_dependency_cache("opentelemetry.metrics")


class _WorkerSignalingRecorder(EventLoopRecorder):
    """Recorder signaling the first recorded sample; tracks every instance the worker constructs."""

    __slots__ = ("first_sample",)

    created: list[_WorkerSignalingRecorder] = []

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
    monkeypatch.setattr("vertebra.server.worker.EventLoopRecorder", _WorkerSignalingRecorder)
    monkeypatch.setattr(EventLoopPool, "attach_recorder", _spy_attach)
    monkeypatch.setattr("vertebra.server.worker.get_request_notify_fd", lambda: -1)
    monkeypatch.setattr("vertebra.server.worker.get_batch", _fake_get_batch)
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
    monkeypatch.setattr("vertebra.server.worker.import_optional", _fake_import_optional)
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
    errors: list[BaseException] = []

    def _worker_thread(tid: int) -> None:
        try:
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
        except BaseException as exc:
            errors.append(exc)

    threads = [threading.Thread(target=_worker_thread, args=(tid,)) for tid in range(thread_count)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=15.0)
        assert not thread.is_alive()

    assert not errors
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
    from vertebra.framework._app import Vertebra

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
            f"PYO3_PYTHON={sys.executable} before running cargo under src/rs"
        )


@contextlib.contextmanager
def _live_embedded_zpages_server(
    tmp_path: Path,
    *,
    extra_env: dict[str, str] | None = None,
) -> Iterator[tuple[str, int]]:
    """Launch a live Embedded vertebra-server subprocess on loopback and tear it down via SIGTERM."""
    try:
        binary_path = find_server_binary()
    except SystemExit:
        pytest.skip("vertebra-server binary not built yet")
    _require_binary_for_this_interpreter(binary_path)

    repo_root = Path(__file__).resolve().parents[5]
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
    py_paths = [str(tmp_path), str(repo_root / "src" / "py")]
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
            time.sleep(0.05)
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
            time.sleep(0.02)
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


@pytest.mark.anyio
async def test_zpages_plugin_and_telemetry_plugin_end_to_end_wiring() -> None:
    """ZPagesPlugin and TelemetryPlugin wire DI, automatic /rpcz & span recording, traceparent headers, and Worker adoption."""
    zpages_plugin = ZPagesPlugin(
        ZPagesConfig(
            service_name="billing-api",
            vars={"region": "us-central1"},
            mount_routes=True,
            discover_platform_adapters=False,
        )
    )
    telemetry_plugin = TelemetryPlugin(
        TelemetryConfig(
            service_name="billing-api",
            span_capacity=32,
        )
    )
    app = Vertebra(plugins=[zpages_plugin, telemetry_plugin])

    @app.get("/orders")
    def list_orders(
        trace: TypeDependency[TraceContext],
        zpages: TypeDependency[ZPagesRegistry],
        exporter: TypeDependency[SpanExporter],
    ) -> dict[str, Any]:
        zpages.set_var("last_trace", trace.trace_id)
        return {"trace_id": trace.trace_id, "span_id": trace.span_id, "capacity": exporter.capacity}

    assert app.plugins.get(ZPagesPlugin) is zpages_plugin
    assert app.plugins.get(TelemetryPlugin) is telemetry_plugin
    assert app.dependency_context is not None
    assert app.dependency_context.solve_sync(ZPagesRegistry) is zpages_plugin.registry
    assert app.dependency_context.solve_sync(LameDuckController) is zpages_plugin.lame_duck
    assert app.dependency_context.solve_sync(SpanExporter) is telemetry_plugin.span_exporter
    assert app.dependency_context.solve_sync(GenAiRecorder) is telemetry_plugin.genai_recorder
    assert app.dependency_context.solve_sync(DbPoolRecorder) is telemetry_plugin.db_pool_recorder

    inbound_traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
    orders_id = next(info.handler_id for info in app.handler_index.values() if info.path == "/orders")
    orders_spec = compile_handler_spec(app._handlers[orders_id])
    orders_req = NativeRequest.from_parts(
        "GET",
        "/orders",
        b"",
        handler_id=orders_id,
        headers=[("traceparent", inbound_traceparent)],
    )
    orders_raw = orders_spec.invoker(orders_req)
    assert orders_spec.exception_context is not None
    orders_resp = _run_before_send_sync(
        _materialize_response(orders_raw, 1, NativeResponse, orders_spec.status_code),
        orders_req,
        orders_spec.exception_context,
        NativeResponse,
    )
    header_map = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in orders_resp.headers}
    assert orders_resp.status == 200
    assert "traceparent" in header_map
    assert "4bf92f3577b34da6a3ce929d0e0e4736" in header_map["traceparent"]
    payload = decode_json(bytes(orders_resp.body))
    assert payload["trace_id"] == "4bf92f3577b34da6a3ce929d0e0e4736"
    assert payload["span_id"] in header_map["traceparent"]
    assert TraceContext.current() is None

    spans = telemetry_plugin.span_exporter.drain_spans()
    assert len(spans) == 1
    assert spans[0].name == "GET /orders"
    assert spans[0].span_id == payload["span_id"]
    assert spans[0].parent_span_id == "00f067aa0ba902b7"
    assert spans[0].status_code == 200
    assert spans[0].attributes["http.status_code"] == 200

    rpcz_id = next(info.handler_id for info in app.handler_index.values() if info.path == "/rpcz")
    rpcz_spec = compile_handler_spec(app._handlers[rpcz_id])
    rpcz_status, _, rpcz_body = rpcz_spec.invoker(NativeRequest.from_parts("GET", "/rpcz", b""))
    assert rpcz_status == 200
    rpcz_doc = decode_json(rpcz_body)
    assert "GET /orders" in rpcz_doc
    assert rpcz_doc["GET /orders"]["count"] == 1

    varz_id = next(info.handler_id for info in app.handler_index.values() if info.path == "/varz")
    varz_spec = compile_handler_spec(app._handlers[varz_id])
    _, _, varz_body = varz_spec.invoker(NativeRequest.from_parts("GET", "/varz", b""))
    varz_doc = decode_json(varz_body)
    assert varz_doc["region"] == "us-central1"
    assert varz_doc["last_trace"] == "4bf92f3577b34da6a3ce929d0e0e4736"

    worker = Worker(app)
    assert worker.zpages is zpages_plugin.registry
    assert worker.lame_duck is zpages_plugin.lame_duck
    await app.shutdown()


_INBOUND_TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
_INBOUND_SPAN_ID = "00f067aa0ba902b7"
_INBOUND_TRACEPARENT = f"00-{_INBOUND_TRACE_ID}-{_INBOUND_SPAN_ID}-01"
_SKIPPED_TRACEPARENT = f"00-{'a' * 32}-{'1' * 16}-01"
_LATER_TRACEPARENT = f"00-{'b' * 32}-{'2' * 16}-01"
_USER_ROUTE = "/users/{uid:int}"


class _OrderBody(msgspec.Struct):
    """Request body with one integer field, used to make validation reject a request."""

    quantity: int


class _ManualClock:
    """Nanosecond clock double that moves only when a test advances it."""

    def __init__(self, now_ns: int = 1_000_000_000) -> None:
        self.now_ns = now_ns

    def __call__(self) -> int:
        return self.now_ns

    def advance(self, delta_ns: int) -> None:
        self.now_ns += delta_ns


class _RecordingAdapter:
    """Platform adapter double remembering every registry it configured."""

    name = "recording"
    configured: list[tuple[_RecordingAdapter, ZPagesRegistry]] = []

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


def _route_request(
    method: str,
    path: str,
    template: str | None = None,
    *,
    body: bytes = b"",
    request_id: int = 1,
    headers: list[tuple[str, str]] | None = None,
    path_params: dict[str, str] | None = None,
) -> NativeRequest:
    """Build the request the router hands to the handler registered for ``template``."""
    return NativeRequest.from_parts(
        method,
        path,
        body,
        request_id=request_id,
        handler_id=_make_handler_id(method, template or path),
        headers=headers,
        path_params=path_params,
    )


def _unrouted_request(
    path: str,
    *,
    request_id: int = 1,
    headers: list[tuple[str, str]] | None = None,
) -> NativeRequest:
    """Build a request that matched no route, as the router reports it with handler id zero."""
    return NativeRequest.from_parts("GET", path, b"", request_id=request_id, handler_id=0, headers=headers)


def _materialize(app: Vertebra, request: NativeRequest) -> NativeResponse:
    """Run guards and the handler ``request`` matched and return its response before any before_send hook."""
    spec = compile_handler_spec(app._handlers[request.handler_id])
    response: NativeResponse = _materialize_response(
        spec.invoker(request), request.request_id, NativeResponse, spec.status_code
    )
    return response


def _run_hooks(app: Vertebra, request: NativeRequest, response: NativeResponse) -> NativeResponse:
    """Run the application before_send hooks for ``request`` and return the response to send."""
    sent: NativeResponse = apply_before_send_sync(response, request, app.before_send, vr_cls=NativeResponse)
    return sent


def _serve(app: Vertebra, request: NativeRequest) -> NativeResponse:
    """Dispatch ``request`` through guards, its handler, the exception policy, and the before_send hooks."""
    spec = compile_handler_spec(app._handlers[request.handler_id])
    captured: list[NativeResponse] = []
    dispatch_batch(
        BatchDispatchPlan(sync_native=[(0, request, spec)]),
        [],
        vr_cls=NativeResponse,
        submit=captured.append,
    )
    return captured[0]


def _leave_span_open_at(
    app: Vertebra,
    target: NativeRequest,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Dispatch a GET /export request whose response skips before_send under ``id(target)``.

    Free-threaded Python disables the native ``Request`` freelist, so allocator reuse of a
    dropped request's address is not guaranteed. Aliasing ``id`` only for the skipped request
    inside ``vertebra.telemetry.plugin`` reproduces the address collision deterministically.
    """
    skipped = _route_request("GET", "/export", request_id=7, headers=[("traceparent", _SKIPPED_TRACEPARENT)])
    target_address = id(target)
    real_id = id
    aliased = False

    def _aliased_id(obj: object) -> int:
        nonlocal aliased
        if obj is skipped:
            aliased = True
            return target_address
        return real_id(obj)

    with monkeypatch.context() as patch:
        patch.setattr(telemetry_plugin_module, "id", _aliased_id, raising=False)
        assert _materialize(app, skipped).status == 200
    assert aliased


def _header_values(response: NativeResponse, name: str) -> list[str]:
    """Return every value ``response`` carries for the header ``name``, compared case-insensitively."""
    return [value.decode("latin-1") for key, value in response.headers if key.decode("latin-1").lower() == name]


def _rpcz(plugin: ZPagesPlugin) -> dict[str, dict[str, int]]:
    """Return the decoded /rpcz document of ``plugin``."""
    status, body = plugin.registry.handle_zpage("/rpcz")
    assert status == 200
    document: dict[str, dict[str, int]] = decode_json(body)
    return document


@pytest.mark.parametrize(
    ("handler_status", "expected_errors"),
    [pytest.param(200, 0, id="success"), pytest.param(503, 1, id="server-error")],
)
def test_route_without_trace_dependency_gets_child_span_traceparent_and_rpcz_counts(
    handler_status: int, expected_errors: int
) -> None:
    """A route that never injects TraceContext gets a child span covering its handler, a traceparent header, and /rpcz counts."""
    clock = _ManualClock()
    zpages_plugin = ZPagesPlugin(ZPagesConfig(service_name="billing-api", discover_platform_adapters=False))
    telemetry_plugin = TelemetryPlugin(TelemetryConfig(service_name="billing-api", span_capacity=8), clock_ns=clock)
    app = Vertebra(plugins=[zpages_plugin, telemetry_plugin])

    @app.get("/plain")
    def plain() -> NativeResponse:
        clock.advance(250_000_000)
        return NativeResponse(status=handler_status, body=b"body", headers=[("content-type", "text/plain")])

    started_ns = clock.now_ns
    response = _serve(app, _route_request("GET", "/plain", headers=[("traceparent", _INBOUND_TRACEPARENT)]))

    spans = telemetry_plugin.span_exporter.drain_spans()
    assert [
        (span.name, span.trace_id, span.parent_span_id, span.status_code, span.start_ns, span.duration_ns)
        for span in spans
    ] == [("GET /plain", _INBOUND_TRACE_ID, _INBOUND_SPAN_ID, handler_status, started_ns, 250_000_000)]
    assert spans[0].span_id != _INBOUND_SPAN_ID
    assert response.status == handler_status
    assert _header_values(response, "traceparent") == [f"00-{_INBOUND_TRACE_ID}-{spans[0].span_id}-01"]
    assert _rpcz(zpages_plugin) == {"GET /plain": {"count": 1, "errors": expected_errors}}


@pytest.mark.parametrize(
    ("request_hooks", "expected_spans"),
    [pytest.param(True, 1, id="span-hooks-on"), pytest.param(False, 0, id="span-hooks-off")],
)
def test_named_trace_context_dependency_is_the_typed_trace_context(request_hooks: bool, expected_spans: int) -> None:
    """A handler taking TraceContext and the named trace_context key receives one object, the one its span records."""
    telemetry_plugin = TelemetryPlugin(
        TelemetryConfig(span_capacity=8, record_http_spans=request_hooks, propagate_trace_headers=request_hooks)
    )
    app = Vertebra(plugins=[telemetry_plugin])

    @app.get("/both")
    def both(
        typed: TypeDependency[TraceContext],
        named: Annotated[TraceContext, Dependency("trace_context")],
    ) -> dict[str, Any]:
        return {
            "same": typed is named,
            "current": TraceContext.current() is typed,
            "trace_id": named.trace_id,
            "span_id": named.span_id,
        }

    response = _serve(app, _route_request("GET", "/both", headers=[("traceparent", _INBOUND_TRACEPARENT)]))

    payload = decode_json(bytes(response.body))
    spans = telemetry_plugin.span_exporter.drain_spans()
    assert {key: payload[key] for key in ("same", "current", "trace_id")} == {
        "same": True,
        "current": True,
        "trace_id": _INBOUND_TRACE_ID,
    }
    assert [(span.span_id, span.parent_span_id) for span in spans] == [
        (payload["span_id"], _INBOUND_SPAN_ID)
    ] * expected_spans
    assert (
        _header_values(response, "traceparent") == [f"00-{_INBOUND_TRACE_ID}-{payload['span_id']}-01"] * expected_spans
    )
    assert TraceContext.current() is None


@pytest.mark.parametrize(
    ("exclude_paths", "path", "expected_spans"),
    [
        pytest.param((), "/healthz", 1, id="nothing-excluded"),
        pytest.param(("/healthz",), "/healthz", 0, id="exact-match"),
        pytest.param(("/healthz/",), "/healthz", 0, id="configured-trailing-slash"),
        pytest.param(("/healthz",), "/work", 1, id="other-path-still-traced"),
    ],
)
def test_excluded_paths_record_no_span_or_trace_header(
    exclude_paths: tuple[str, ...],
    path: str,
    expected_spans: int,
) -> None:
    """A request to a path in `TelemetryConfig.exclude_paths` opens no span and gets no `traceparent` header."""
    telemetry_plugin = TelemetryPlugin(TelemetryConfig(span_capacity=8, exclude_paths=exclude_paths))
    app = Vertebra(plugins=[telemetry_plugin])

    @app.get("/healthz")
    def healthz() -> bytes:
        return b"ok"

    @app.get("/work")
    def work() -> bytes:
        return b"done"

    response = _serve(app, _route_request("GET", path))

    assert response.status == 200
    assert len(telemetry_plugin.span_exporter.drain_spans()) == expected_spans
    assert len(_header_values(response, "traceparent")) == expected_spans
    assert len(telemetry_plugin._open_spans) == 0


def test_unmatched_request_ignores_span_left_open_at_a_reused_request_address(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A request whose response skipped before_send does not lend its trace to a later unmatched request at its address."""
    clock = _ManualClock()
    telemetry_plugin = TelemetryPlugin(TelemetryConfig(span_capacity=8), clock_ns=clock)
    app = Vertebra(plugins=[telemetry_plugin])

    @app.get("/export")
    def export() -> bytes:
        return b"chunk"

    later = _unrouted_request("/missing", request_id=7, headers=[("traceparent", _LATER_TRACEPARENT)])
    _leave_span_open_at(app, later, monkeypatch)
    clock.advance(5_000)

    sent = _run_hooks(app, later, NativeResponse(404, b"not found"))

    spans = telemetry_plugin.span_exporter.drain_spans()
    assert [(span.name, span.trace_id, span.parent_span_id, span.status_code, span.duration_ns) for span in spans] == [
        ("GET", "b" * 32, "2" * 16, 404, 0)
    ]
    assert _header_values(sent, "traceparent") == [f"00-{'b' * 32}-{spans[0].span_id}-01"]


def test_request_rejected_before_guards_ignores_span_left_open_at_a_reused_request_address(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A matched request that fails validation before its guards run does not close a span another request left at its address."""
    clock = _ManualClock()
    telemetry_plugin = TelemetryPlugin(TelemetryConfig(span_capacity=8), clock_ns=clock)
    app = Vertebra(plugins=[telemetry_plugin])

    @app.get("/export")
    def export() -> bytes:
        return b"chunk"

    @app.post("/orders")
    def create_order(data: _OrderBody, trace: TypeDependency[TraceContext]) -> dict[str, Any]:
        return {"quantity": data.quantity, "trace_id": trace.trace_id}

    later = _route_request(
        "POST",
        "/orders",
        body=b'{"quantity": "many"}',
        request_id=8,
        headers=[("traceparent", _LATER_TRACEPARENT)],
    )
    _leave_span_open_at(app, later, monkeypatch)
    clock.advance(5_000)

    sent = _serve(app, later)

    spans = telemetry_plugin.span_exporter.drain_spans()
    assert sent.status == 400
    assert [(span.name, span.trace_id, span.parent_span_id, span.status_code, span.duration_ns) for span in spans] == [
        ("POST /orders", "b" * 32, "2" * 16, 400, 0)
    ]
    assert _header_values(sent, "traceparent") == [f"00-{'b' * 32}-{spans[0].span_id}-01"]


@pytest.mark.parametrize(
    ("capacity", "opened", "expected_tracked"),
    [
        pytest.param(3, 3, [True, True, True], id="at-capacity"),
        pytest.param(2, 5, [False, False, False, True, True], id="oldest-dropped"),
        pytest.param(1, 2, [False, True], id="single-slot"),
    ],
)
def test_open_spans_beyond_capacity_drop_oldest_first(capacity: int, opened: int, expected_tracked: list[bool]) -> None:
    """Spans opened while every earlier response is still pending are kept only up to open_span_capacity."""
    clock = _ManualClock()
    telemetry_plugin = TelemetryPlugin(
        TelemetryConfig(span_capacity=16, open_span_capacity=capacity),
        clock_ns=clock,
    )
    app = Vertebra(plugins=[telemetry_plugin])

    @app.get("/export")
    def export() -> bytes:
        return b"chunk"

    requests = [_route_request("GET", "/export") for _ in range(opened)]
    pending = [_materialize(app, request) for request in requests]
    clock.advance(7_000)
    sent = [_run_hooks(app, request, response) for request, response in zip(requests, pending, strict=True)]

    assert [response.status for response in sent] == [200] * opened
    durations = [span.duration_ns for span in telemetry_plugin.span_exporter.drain_spans()]
    assert durations == [7_000 if tracked else 0 for tracked in expected_tracked]


@pytest.mark.parametrize(
    ("handler_headers", "keeps_handler_value"),
    [
        pytest.param({"content-type": "text/html"}, False, id="header-added"),
        pytest.param({"TraceParent": _INBOUND_TRACEPARENT}, True, id="existing-header-kept"),
    ],
)
def test_traceparent_propagation_keeps_response_object_and_existing_header(
    handler_headers: dict[str, str], keeps_handler_value: bool
) -> None:
    """Propagation adds traceparent to the response object it was given and never replaces one the handler set."""
    telemetry_plugin = TelemetryPlugin(TelemetryConfig(span_capacity=8))
    app = Vertebra(plugins=[telemetry_plugin])

    @app.get("/page")
    def page() -> tuple[int, dict[str, str], bytes]:
        return 200, handler_headers, b"<p>page</p>"

    request = _route_request("GET", "/page")
    materialized = _materialize(app, request)
    sent = _run_hooks(app, request, materialized)

    spans = telemetry_plugin.span_exporter.drain_spans()
    generated = f"00-{spans[0].trace_id}-{spans[0].span_id}-01"
    assert sent is materialized
    assert bytes(sent.body) == b"<p>page</p>"
    assert _header_values(sent, "traceparent") == [_INBOUND_TRACEPARENT if keeps_handler_value else generated]


@pytest.mark.parametrize(
    ("headers", "expected_names"),
    [
        pytest.param([("content-type", "text/plain")], ["content-type", "traceparent"], id="text-pairs"),
        pytest.param([(b"content-type", b"text/plain")], [b"content-type", b"traceparent"], id="byte-pairs"),
        pytest.param([("Traceparent", _INBOUND_TRACEPARENT)], ["Traceparent"], id="existing-header-kept"),
    ],
)
def test_traceparent_propagation_appends_to_mutable_header_list_of_non_native_response(
    headers: list[tuple[Any, Any]], expected_names: list[Any]
) -> None:
    """A response that is not the native type gets traceparent appended to its own header list, once."""
    telemetry_plugin = TelemetryPlugin(TelemetryConfig(span_capacity=8))
    app = Vertebra(plugins=[telemetry_plugin])
    response = SimpleNamespace(status=200, headers=headers)
    (hook,) = app.before_send

    assert hook(response, _unrouted_request("/missing")) is None

    assert response.headers is headers
    assert [name for name, _value in headers] == expected_names


def test_parameterised_route_yields_one_rpcz_key_and_one_span_name_for_many_urls() -> None:
    """Distinct URLs of one parameterised route share one /rpcz key and one span name; the URL stays in http.target."""
    zpages_plugin = ZPagesPlugin(ZPagesConfig(discover_platform_adapters=False))
    telemetry_plugin = TelemetryPlugin(TelemetryConfig(span_capacity=64))
    app = Vertebra(plugins=[zpages_plugin, telemetry_plugin])

    @app.get(_USER_ROUTE)
    def read_user(uid: int) -> dict[str, int]:
        return {"uid": uid}

    user_ids = [str(uid) for uid in range(40)]
    responses = [
        _serve(app, _route_request("GET", f"/users/{uid}", _USER_ROUTE, path_params={"uid": uid})) for uid in user_ids
    ]

    spans = telemetry_plugin.span_exporter.drain_spans()
    assert [decode_json(bytes(response.body)) for response in responses] == [{"uid": int(uid)} for uid in user_ids]
    assert {span.name for span in spans} == {f"GET {_USER_ROUTE}"}
    assert {span.attributes["http.route"] for span in spans} == {_USER_ROUTE}
    assert [span.attributes["http.target"] for span in spans] == [f"/users/{uid}" for uid in user_ids]
    assert _rpcz(zpages_plugin) == {f"GET {_USER_ROUTE}": {"count": 40, "errors": 0}}


def test_unmatched_requests_share_one_rpcz_key_and_method_span_name() -> None:
    """Requests that matched no route are counted under one /rpcz key and named by HTTP method alone."""
    zpages_plugin = ZPagesPlugin(ZPagesConfig(discover_platform_adapters=False))
    telemetry_plugin = TelemetryPlugin(TelemetryConfig(span_capacity=64))
    app = Vertebra(plugins=[zpages_plugin, telemetry_plugin])
    paths = [f"/probe/{index}" for index in range(40)]

    sent = [_run_hooks(app, _unrouted_request(path), NativeResponse(404, b"not found")) for path in paths]

    spans = telemetry_plugin.span_exporter.drain_spans()
    assert [response.status for response in sent] == [404] * 40
    assert {span.name for span in spans} == {"GET"}
    assert [span.attributes["http.target"] for span in spans] == paths
    assert [span for span in spans if "http.route" in span.attributes] == []
    assert _rpcz(zpages_plugin) == {"unmatched": {"count": 40, "errors": 0}}


def test_handler_id_counted_unmatched_is_labelled_once_its_route_is_registered() -> None:
    """A handler id seen before its route exists counts as unmatched, then takes the route label after registration."""
    zpages_plugin = ZPagesPlugin(ZPagesConfig(discover_platform_adapters=False))
    app = Vertebra(plugins=[zpages_plugin])
    early = [_run_hooks(app, _route_request("GET", "/late"), NativeResponse(200, b"early")) for _ in range(2)]

    @app.get("/late")
    def late() -> dict[str, str]:
        return {"status": "registered"}

    served = _serve(app, _route_request("GET", "/late"))

    assert [response.status for response in [*early, served]] == [200, 200, 200]
    assert _rpcz(zpages_plugin) == {
        "unmatched": {"count": 2, "errors": 0},
        "GET /late": {"count": 1, "errors": 0},
    }


def test_route_labels_cover_every_application_sharing_one_plugin() -> None:
    """Routes added to either of two applications built with one ZPagesPlugin keep their own /rpcz labels."""
    zpages_plugin = ZPagesPlugin(ZPagesConfig(discover_platform_adapters=False))
    first_app = Vertebra(plugins=[zpages_plugin])
    second_app = Vertebra(plugins=[zpages_plugin])

    @first_app.get("/first")
    def first() -> dict[str, str]:
        return {"app": "first"}

    @second_app.get("/second")
    def second() -> dict[str, str]:
        return {"app": "second"}

    served = [_serve(first_app, _route_request("GET", "/first")), _serve(second_app, _route_request("GET", "/second"))]

    assert [decode_json(bytes(response.body)) for response in served] == [{"app": "first"}, {"app": "second"}]
    assert _rpcz(zpages_plugin) == {
        "GET /first": {"count": 1, "errors": 0},
        "GET /second": {"count": 1, "errors": 0},
    }


def test_plugins_registered_on_a_built_application_cover_its_existing_routes() -> None:
    """Telemetry and Z-Pages plugins registered after a route exists still time, trace, and label that route."""
    clock = _ManualClock()
    app = Vertebra()

    @app.get("/early")
    def early() -> dict[str, str]:
        clock.advance(500)
        return {"status": "ok"}

    zpages_plugin = ZPagesPlugin(ZPagesConfig(discover_platform_adapters=False))
    telemetry_plugin = TelemetryPlugin(TelemetryConfig(span_capacity=8), clock_ns=clock)
    app.register(zpages_plugin)
    app.register(telemetry_plugin)

    response = _serve(app, _route_request("GET", "/early"))

    spans = telemetry_plugin.span_exporter.drain_spans()
    assert [(span.name, span.duration_ns) for span in spans] == [("GET /early", 500)]
    assert _header_values(response, "traceparent") == [f"00-{spans[0].trace_id}-{spans[0].span_id}-01"]
    assert _rpcz(zpages_plugin) == {"GET /early": {"count": 1, "errors": 0}}


def test_trace_context_generate_splits_one_entropy_read_into_both_ids(monkeypatch: pytest.MonkeyPatch) -> None:
    """TraceContext.generate reads operating-system entropy once and splits it into the trace id and span id."""
    reads: list[int] = []

    def read_entropy(size: int) -> bytes:
        reads.append(size)
        return bytes(range(size))

    monkeypatch.setattr(otel_module, "os", SimpleNamespace(urandom=read_entropy))

    generated = TraceContext.generate(sampled=False)

    assert reads == [24]
    assert generated == TraceContext(trace_id=bytes(range(16)).hex(), span_id=bytes(range(16, 24)).hex(), trace_flags=0)
    assert TraceContext.parse(generated.format()) == generated


@pytest.mark.anyio
async def test_telemetry_logging_handler_follows_started_applications(monkeypatch: pytest.MonkeyPatch) -> None:
    """One LogHandler is attached while any application sharing the plugin is started, then removed and closed."""
    root = logging.getLogger()
    monkeypatch.setattr(root, "level", root.level)
    closed: list[LogHandler] = []
    close_handler = LogHandler.close

    def record_close(handler: LogHandler) -> None:
        closed.append(handler)
        close_handler(handler)

    monkeypatch.setattr(LogHandler, "close", record_close)
    preexisting = list(root.handlers)

    def attached() -> list[logging.Handler]:
        return [handler for handler in root.handlers if handler not in preexisting]

    telemetry_plugin = TelemetryPlugin(TelemetryConfig(configure_logging=True))
    first_app = Vertebra(plugins=[telemetry_plugin])
    second_app = Vertebra(plugins=[telemetry_plugin])
    never_started = Vertebra(plugins=[telemetry_plugin])
    assert attached() == []
    assert telemetry_plugin.log_handler is None

    await first_app.startup()
    await second_app.startup()
    handler = telemetry_plugin.log_handler
    assert isinstance(handler, LogHandler)
    assert attached() == [handler]

    await never_started.shutdown()
    await first_app.shutdown()
    assert attached() == [handler]
    assert closed == []

    await second_app.shutdown()
    assert attached() == []
    assert closed == [handler]
    assert telemetry_plugin.log_handler is None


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


@pytest.mark.parametrize("mode", ["callback", "subclass"])
def test_open_span_eviction_hook_runs_outside_lock_before_new_span_insert(mode: str) -> None:
    """Capacity eviction invokes ``on_open_span_evicted`` outside the lock before inserting the new span."""
    clock = _ManualClock()
    events: list[tuple[int, OpenSpanInfo, bool, int]] = []
    plugin_ref: list[TelemetryPlugin] = []

    def record_eviction(key: int, span: OpenSpanInfo) -> None:
        plugin = plugin_ref[0]
        events.append((key, span, plugin._open_spans_lock.locked(), len(plugin._open_spans)))

    if mode == "callback":
        plugin = TelemetryPlugin(
            TelemetryConfig(span_capacity=8, open_span_capacity=1),
            clock_ns=clock,
            on_open_span_evicted=record_eviction,
        )
    else:

        class _RecordingPlugin(TelemetryPlugin):
            def on_open_span_evicted(self, key: int, span: OpenSpanInfo) -> None:
                record_eviction(key, span)

        plugin = _RecordingPlugin(
            TelemetryConfig(span_capacity=8, open_span_capacity=1),
            clock_ns=clock,
        )

    plugin_ref.append(plugin)
    app = Vertebra(plugins=[plugin])

    @app.get("/stream")
    def stream() -> bytes:
        return b"chunk"

    req1 = _route_request("GET", "/stream", request_id=101, headers=[("traceparent", _INBOUND_TRACEPARENT)])
    start1 = clock.now_ns
    assert _materialize(app, req1).status == 200
    assert events == []

    clock.advance(2_500)
    req2 = _route_request("GET", "/stream", request_id=102, headers=[("traceparent", _LATER_TRACEPARENT)])
    assert _materialize(app, req2).status == 200

    assert len(events) == 1
    evicted_key, evicted_info, lock_held, open_count_during_hook = events[0]
    assert evicted_key == id(req1)
    assert isinstance(evicted_info, OpenSpanInfo)
    assert evicted_info.request_id == 101
    assert evicted_info.context.trace_id == _INBOUND_TRACE_ID
    assert evicted_info.parent_span_id == _INBOUND_SPAN_ID
    assert evicted_info.start_ns == start1
    assert lock_held is False
    assert open_count_during_hook == 0
    assert list(plugin._open_spans.keys()) == [id(req2)]


def test_open_span_eviction_hook_fires_on_same_key_replacement_and_isolates_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Same-key replacement invokes the eviction hook before new span activation and isolates hook errors."""
    clock = _ManualClock()
    seen: list[tuple[int, int, bool, bool]] = []
    plugin_ref: list[TelemetryPlugin] = []

    def failing_hook(key: int, span: OpenSpanInfo) -> None:
        plugin = plugin_ref[0]
        seen.append((key, span.request_id, plugin._open_spans_lock.locked(), key in plugin._open_spans))
        raise RuntimeError("eviction hook error")

    plugin = TelemetryPlugin(
        TelemetryConfig(span_capacity=8, open_span_capacity=4),
        clock_ns=clock,
        on_open_span_evicted=failing_hook,
    )
    plugin_ref.append(plugin)
    app = Vertebra(plugins=[plugin])

    @app.get("/export")
    def export() -> bytes:
        return b"chunk"

    later = _route_request("GET", "/export", request_id=9, headers=[("traceparent", _LATER_TRACEPARENT)])
    _leave_span_open_at(app, later, monkeypatch)
    clock.advance(4_000)

    sent = _serve(app, later)

    assert sent.status == 200
    assert seen == [(id(later), 7, False, False)]
    spans = plugin.span_exporter.drain_spans()
    assert len(spans) == 1
    assert spans[0].trace_id == "b" * 32


@pytest.mark.anyio
async def test_open_span_eviction_hook_flushes_remaining_spans_on_shutdown() -> None:
    """Application shutdown evicts every remaining open span in FIFO order outside the lock."""
    clock = _ManualClock()
    evicted: list[tuple[int, int, bool]] = []
    plugin_ref: list[TelemetryPlugin] = []

    def on_evicted(key: int, span: OpenSpanInfo) -> None:
        evicted.append((key, span.request_id, plugin_ref[0]._open_spans_lock.locked()))

    plugin = TelemetryPlugin(
        TelemetryConfig(span_capacity=8, open_span_capacity=4),
        clock_ns=clock,
        on_open_span_evicted=on_evicted,
    )
    plugin_ref.append(plugin)
    app = Vertebra(plugins=[plugin])

    @app.get("/pending")
    def pending() -> bytes:
        return b"ok"

    req1 = _route_request("GET", "/pending", request_id=201)
    req2 = _route_request("GET", "/pending", request_id=202)
    assert _materialize(app, req1).status == 200
    assert _materialize(app, req2).status == 200
    assert evicted == []

    await app.shutdown()

    assert evicted == [(id(req1), 201, False), (id(req2), 202, False)]
    assert len(plugin._open_spans) == 0


def test_telemetry_plugin_default_does_not_import_opentelemetry() -> None:
    """Default ``TelemetryPlugin`` construction never imports ``opentelemetry``."""
    script = (
        "import sys; "
        "from vertebra.telemetry import OpenSpanInfo, TelemetryConfig, TelemetryPlugin; "
        "p = TelemetryPlugin(TelemetryConfig()); "
        "assert 'opentelemetry' not in sys.modules; "
        "assert 'opentelemetry.trace' not in sys.modules; "
        "assert p.config.emit_otel is False"
    )
    proc = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=False)
    assert proc.returncode == 0, proc.stderr


def test_telemetry_plugin_otel_raises_missing_dependency_when_absent(monkeypatch: pytest.MonkeyPatch) -> None:
    """Enabling OpenTelemetry without ``opentelemetry-api`` installed raises ``MissingDependencyError``."""
    monkeypatch.setitem(sys.modules, "opentelemetry.trace", None)
    reset_dependency_cache()
    try:
        with pytest.raises(MissingDependencyError) as exc_info:
            TelemetryPlugin(emit_otel=True)
        assert exc_info.value.install_package == "vertebra-core[opentelemetry]"
    finally:
        monkeypatch.undo()
        reset_dependency_cache()


def _collect_otel_metrics(reader: Any) -> dict[str, list[Any]]:
    """Extract exported OpenTelemetry metric data points keyed by instrument name."""
    data = reader.get_metrics_data()
    if data is None:
        return {}
    by_name: dict[str, list[Any]] = {}
    for resource_metrics in data.resource_metrics:
        for scope_metrics in resource_metrics.scope_metrics:
            for metric in scope_metrics.metrics:
                by_name.setdefault(metric.name, []).extend(metric.data.data_points)
    return by_name


def test_telemetry_plugin_otel_emits_correlated_server_spans_child_spans_and_metrics() -> None:
    """``TelemetryPlugin`` correlates OTel spans, child spans, ``traceparent``, ``SpanExporter``, and HTTP metrics."""
    otel_trace = pytest.importorskip("opentelemetry.trace")
    sdk_metrics = pytest.importorskip("opentelemetry.sdk.metrics")
    sdk_metrics_export = pytest.importorskip("opentelemetry.sdk.metrics.export")
    sdk_trace = pytest.importorskip("opentelemetry.sdk.trace")
    sdk_trace_export = pytest.importorskip("opentelemetry.sdk.trace.export")
    sdk_trace_in_mem = pytest.importorskip("opentelemetry.sdk.trace.export.in_memory_span_exporter")

    span_sink = sdk_trace_in_mem.InMemorySpanExporter()
    tracer_provider = sdk_trace.TracerProvider()
    tracer_provider.add_span_processor(sdk_trace_export.SimpleSpanProcessor(span_sink))
    metric_reader = sdk_metrics_export.InMemoryMetricReader()
    meter_provider = sdk_metrics.MeterProvider(metric_readers=[metric_reader])

    clock = _ManualClock()
    plugin = TelemetryPlugin(
        TelemetryConfig(service_name="orders-api", span_capacity=8),
        clock_ns=clock,
        tracer_provider=tracer_provider,
        meter_provider=meter_provider,
    )
    app = Vertebra(plugins=[plugin])
    observed_in_handler: dict[str, str] = {}

    @app.get("/items/{item_id}")
    def get_item(item_id: str, trace_ctx: TypeDependency[TraceContext]) -> dict[str, str]:
        current_otel = otel_trace.get_current_span().get_span_context()
        observed_in_handler["trace_id"] = f"{current_otel.trace_id:032x}"
        observed_in_handler["span_id"] = f"{current_otel.span_id:016x}"
        observed_in_handler["di_trace_id"] = trace_ctx.trace_id
        observed_in_handler["di_span_id"] = trace_ctx.span_id
        app_tracer = tracer_provider.get_tracer("orders.handler")
        with app_tracer.start_as_current_span("db.fetch_item"):
            clock.advance(150_000_000)
        return {"item_id": item_id}

    started_ns = clock.now_ns
    request = _route_request(
        "GET",
        "/items/42",
        template="/items/{item_id}",
        path_params={"item_id": "42"},
        headers=[("traceparent", _INBOUND_TRACEPARENT)],
    )
    response = _serve(app, request)

    assert response.status == 200
    assert not otel_trace.get_current_span().get_span_context().is_valid

    native_spans = plugin.span_exporter.drain_spans()
    assert len(native_spans) == 1
    native_span = native_spans[0]
    assert native_span.name == "GET /items/{item_id}"
    assert native_span.trace_id == _INBOUND_TRACE_ID
    assert native_span.parent_span_id == _INBOUND_SPAN_ID
    assert native_span.attributes == {
        "service.name": "orders-api",
        "http.method": "GET",
        "http.target": "/items/42",
        "http.status_code": 200,
        "http.route": "/items/{item_id}",
    }

    otel_spans = span_sink.get_finished_spans()
    assert [span.name for span in otel_spans] == ["db.fetch_item", "GET /items/{item_id}"]
    child_span, server_span = otel_spans
    assert server_span.kind == otel_trace.SpanKind.SERVER
    assert f"{server_span.context.trace_id:032x}" == native_span.trace_id
    assert f"{server_span.context.span_id:016x}" == native_span.span_id
    assert server_span.parent is not None
    assert f"{server_span.parent.span_id:016x}" == _INBOUND_SPAN_ID
    assert server_span.start_time == started_ns
    assert server_span.end_time == started_ns + 150_000_000
    assert dict(server_span.attributes) == {
        "http.request.method": "GET",
        "http.response.status_code": 200,
        "url.path": "/items/42",
        "http.route": "/items/{item_id}",
    }
    assert server_span.status.status_code == otel_trace.StatusCode.UNSET

    assert child_span.parent is not None
    assert child_span.parent.span_id == server_span.context.span_id
    assert child_span.context.trace_id == server_span.context.trace_id
    assert observed_in_handler == {
        "trace_id": native_span.trace_id,
        "span_id": native_span.span_id,
        "di_trace_id": native_span.trace_id,
        "di_span_id": native_span.span_id,
    }
    assert _header_values(response, "traceparent") == [f"00-{native_span.trace_id}-{native_span.span_id}-01"]

    exported_metrics = _collect_otel_metrics(metric_reader)
    active_points = exported_metrics["http.server.active_requests"]
    assert len(active_points) == 1
    assert active_points[0].value == 0
    assert dict(active_points[0].attributes) == {"http.request.method": "GET"}

    duration_points = exported_metrics["http.server.request.duration"]
    assert len(duration_points) == 1
    assert duration_points[0].count == 1
    assert duration_points[0].sum == pytest.approx(0.15)
    assert dict(duration_points[0].attributes) == {
        "http.request.method": "GET",
        "http.response.status_code": 200,
        "http.route": "/items/{item_id}",
    }


@pytest.mark.parametrize(
    ("exc_factory", "expected_status", "expected_error_status", "expected_error_type"),
    [
        pytest.param(
            lambda: RuntimeError("database offline"),
            500,
            True,
            "RuntimeError",
            id="unhandled-500",
        ),
        pytest.param(
            lambda: HTTPException(status_code=404, detail="missing"),
            404,
            False,
            "HTTPException",
            id="http-404",
        ),
    ],
)
def test_telemetry_plugin_otel_records_exceptions_and_error_status_for_5xx(
    exc_factory: Callable[[], Exception],
    expected_status: int,
    expected_error_status: bool,
    expected_error_type: str,
) -> None:
    """Unhandled exceptions record OTel exception events and set ``StatusCode.ERROR`` only on 5xx responses."""
    otel_trace = pytest.importorskip("opentelemetry.trace")
    sdk_trace = pytest.importorskip("opentelemetry.sdk.trace")
    sdk_trace_export = pytest.importorskip("opentelemetry.sdk.trace.export")
    sdk_trace_in_mem = pytest.importorskip("opentelemetry.sdk.trace.export.in_memory_span_exporter")

    span_sink = sdk_trace_in_mem.InMemorySpanExporter()
    tracer_provider = sdk_trace.TracerProvider()
    tracer_provider.add_span_processor(sdk_trace_export.SimpleSpanProcessor(span_sink))

    plugin = TelemetryPlugin(TelemetryConfig(span_capacity=8), tracer_provider=tracer_provider)
    app = Vertebra(plugins=[plugin])

    @app.get("/boom")
    def boom() -> dict[str, str]:
        raise exc_factory()

    response = _serve(app, _route_request("GET", "/boom"))

    assert response.status == expected_status
    otel_spans = span_sink.get_finished_spans()
    assert len(otel_spans) == 1
    server_span = otel_spans[0]
    expected_code = otel_trace.StatusCode.ERROR if expected_error_status else otel_trace.StatusCode.UNSET
    assert server_span.status.status_code == expected_code
    assert server_span.attributes["error.type"] == expected_error_type
    assert [event.name for event in server_span.events] == ["exception"]


@pytest.mark.anyio
async def test_telemetry_plugin_otel_eviction_and_shutdown_end_spans_and_decrement_active_requests() -> None:
    """Eviction and shutdown end OTel spans and decrement ``http.server.active_requests`` before starting the next span."""
    sdk_metrics = pytest.importorskip("opentelemetry.sdk.metrics")
    sdk_metrics_export = pytest.importorskip("opentelemetry.sdk.metrics.export")
    sdk_trace = pytest.importorskip("opentelemetry.sdk.trace")
    sdk_trace_export = pytest.importorskip("opentelemetry.sdk.trace.export")
    sdk_trace_in_mem = pytest.importorskip("opentelemetry.sdk.trace.export.in_memory_span_exporter")

    span_sink = sdk_trace_in_mem.InMemorySpanExporter()
    tracer_provider = sdk_trace.TracerProvider()
    tracer_provider.add_span_processor(sdk_trace_export.SimpleSpanProcessor(span_sink))
    metric_reader = sdk_metrics_export.InMemoryMetricReader()
    meter_provider = sdk_metrics.MeterProvider(metric_readers=[metric_reader])

    clock = _ManualClock()
    eviction_snapshots: list[tuple[int, int, int]] = []

    def on_evicted(_key: int, span: OpenSpanInfo) -> None:
        metrics_now = _collect_otel_metrics(metric_reader)
        active_val = metrics_now["http.server.active_requests"][0].value
        eviction_snapshots.append((span.request_id, len(span_sink.get_finished_spans()), active_val))

    plugin = TelemetryPlugin(
        TelemetryConfig(span_capacity=8, open_span_capacity=1),
        clock_ns=clock,
        on_open_span_evicted=on_evicted,
        tracer_provider=tracer_provider,
        meter_provider=meter_provider,
    )
    app = Vertebra(plugins=[plugin])

    @app.get("/sse")
    def sse() -> bytes:
        return b"event"

    req1 = _route_request("GET", "/sse", request_id=301)
    assert _materialize(app, req1).status == 200
    assert len(span_sink.get_finished_spans()) == 0
    assert _collect_otel_metrics(metric_reader)["http.server.active_requests"][0].value == 1

    clock.advance(5_000)
    evict_time = clock.now_ns
    req2 = _route_request("GET", "/sse", request_id=302)
    assert _materialize(app, req2).status == 200

    assert eviction_snapshots == [(301, 1, 0)]
    assert _collect_otel_metrics(metric_reader)["http.server.active_requests"][0].value == 1
    assert span_sink.get_finished_spans()[0].end_time == evict_time
    assert span_sink.get_finished_spans()[0].attributes.get("vertebra.span.evicted") is True

    clock.advance(3_000)
    shutdown_time = clock.now_ns
    await app.shutdown()

    assert eviction_snapshots == [(301, 1, 0), (302, 2, 0)]
    assert _collect_otel_metrics(metric_reader)["http.server.active_requests"][0].value == 0
    assert span_sink.get_finished_spans()[1].end_time == shutdown_time
    assert span_sink.get_finished_spans()[1].attributes.get("vertebra.span.evicted") is True


def test_telemetry_plugin_otel_skips_proxy_tracer_provider(monkeypatch: pytest.MonkeyPatch) -> None:
    """Placeholder ``ProxyTracerProvider`` is skipped without failing native span recording or propagation."""
    otel_trace = pytest.importorskip("opentelemetry.trace")
    monkeypatch.setattr(otel_trace, "_TRACER_PROVIDER", None, raising=False)

    plugin = TelemetryPlugin(
        TelemetryConfig(span_capacity=8, emit_otel=True),
        tracer_provider=otel_trace.ProxyTracerProvider(),
    )
    assert plugin._otel is not None
    assert plugin._otel.provider_ready() is False

    app = Vertebra(plugins=[plugin])

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    response = _serve(app, _route_request("GET", "/health"))
    assert response.status == 200
    spans = plugin.span_exporter.drain_spans()
    assert len(spans) == 1
    assert _header_values(response, "traceparent") == [f"00-{spans[0].trace_id}-{spans[0].span_id}-01"]


@pytest.mark.anyio
async def test_telemetry_plugin_streaming_direct_submit_closes_span_and_active_requests() -> None:
    """Verify streaming direct-submit responses close open spans and decrement active_requests without eviction."""
    sdk_metrics = pytest.importorskip("opentelemetry.sdk.metrics")
    sdk_metrics_export = pytest.importorskip("opentelemetry.sdk.metrics.export")
    sdk_trace = pytest.importorskip("opentelemetry.sdk.trace")
    sdk_trace_export = pytest.importorskip("opentelemetry.sdk.trace.export")
    sdk_trace_in_mem = pytest.importorskip("opentelemetry.sdk.trace.export.in_memory_span_exporter")

    span_sink = sdk_trace_in_mem.InMemorySpanExporter()
    tracer_provider = sdk_trace.TracerProvider()
    tracer_provider.add_span_processor(sdk_trace_export.SimpleSpanProcessor(span_sink))
    metric_reader = sdk_metrics_export.InMemoryMetricReader()
    meter_provider = sdk_metrics.MeterProvider(metric_readers=[metric_reader])

    evictions: list[int] = []
    plugin = TelemetryPlugin(
        TelemetryConfig(span_capacity=16, open_span_capacity=4),
        on_open_span_evicted=lambda _k, info: evictions.append(info.request_id),
        tracer_provider=tracer_provider,
        meter_provider=meter_provider,
    )
    app = Vertebra(plugins=[plugin])

    @app.get("/stream-sync")
    def stream_sync() -> tuple[int, list[tuple[str, str]], bytes]:
        return (201, [("content-type", "text/plain")], b"sync-tuple")

    @app.get("/stream-async")
    async def stream_async() -> AsyncIterator[bytes]:
        async def _gen() -> AsyncIterator[bytes]:
            yield b"a"
            yield b"b"

        return _gen()

    compiled = {hid: compile_handler_spec(handler) for hid, handler in app._handlers.items()}
    submitted: list[Any] = []
    stream_frames: list[Any] = []

    req_sync = _route_request("GET", "/stream-sync", request_id=401)
    dispatch_batch(
        partition_batch([req_sync], compiled, []),
        [],
        submit=submitted.append,
    )
    assert evictions == []
    assert len(plugin._open_spans) == 0
    assert _collect_otel_metrics(metric_reader)["http.server.active_requests"][0].value == 0

    req_async = _route_request("GET", "/stream-async", request_id=402)
    spec_async = compiled[req_async.handler_id]
    coro = spec_async.invoker(req_async)

    await _await_async_item(
        coro,
        req_async.request_id,
        req_async,
        None,
        NativeResponse,
        submitted.append,
        None,
        spec_async.status_code,
        stream_submitter=lambda *args: stream_frames.append(args),
        exception_context=spec_async.exception_context,
    )

    assert evictions == []
    assert len(plugin._open_spans) == 0
    assert _collect_otel_metrics(metric_reader)["http.server.active_requests"][0].value == 0
    finished = span_sink.get_finished_spans()
    assert len(finished) == 2
    assert finished[0].attributes.get("vertebra.span.evicted") is None
    assert finished[1].attributes.get("vertebra.span.evicted") is None
